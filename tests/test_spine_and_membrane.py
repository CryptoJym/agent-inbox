"""End-to-end tests for Layer 1: M* coordination spine (hubd) and optional containment membrane (gated)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from agent_inbox.spine import core, gated, hubd


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _http_json(url: str, method: str = "GET", body: dict | None = None, token: str | None = None, timeout: float = 5.0):
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _ssh_sign(key_path: Path, namespace: str, message: str) -> str:
    p = subprocess.run(
        ["ssh-keygen", "-Y", "sign", "-f", str(key_path), "-n", namespace],
        input=message.encode("utf-8"),
        capture_output=True,
        check=True,
    )
    return p.stdout.decode("utf-8")


class TestSpineAndMembrane(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="agent-inbox-spine-test-"))
        self.hub_db = self.tmp / "hub.db"
        self.gate_db = self.tmp / "gate.db"

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_log_hash_chain_triggers_and_idempotency(self) -> None:
        hub = core.connect(str(self.hub_db), "hub.sql")
        try:
            sid, _tok = core.session_start(hub, "workstation-1", unit="unit-a")
            seq1, h1, d1, _, _ = core.log_append_idempotent(hub, sid, "note", "first", dedup_key="k1")
            seq2, h2, d2, _, _ = core.log_append_idempotent(hub, sid, "note", "first", dedup_key="k1")
            self.assertEqual(seq1, 1)
            self.assertEqual((seq1, h1), (seq2, h2))
            self.assertFalse(d1)
            self.assertTrue(d2)

            ok, head = core.log_verify(hub)
            self.assertTrue(ok)
            self.assertEqual(head, 1)

            with self.assertRaises(sqlite3.IntegrityError):
                hub.execute("DELETE FROM log WHERE seq=1")
            with self.assertRaises(sqlite3.IntegrityError):
                hub.execute("UPDATE log SET body='tampered' WHERE seq=1")
        finally:
            hub.close()

    def test_lease_fencing_and_expiry(self) -> None:
        hub = core.connect(str(self.hub_db), "hub.sql")
        try:
            s1, _ = core.session_start(hub, "node-a", unit="u1")
            s2, _ = core.session_start(hub, "node-b", unit="u2")
            t0 = 1_700_000_000_000
            g1 = core.lease_acquire(hub, "area:billing", s1, 5_000, now=t0)
            self.assertEqual(g1, 1)
            # Another session cannot steal live lease
            self.assertIsNone(core.lease_acquire(hub, "area:billing", s2, 5_000, now=t0 + 1_000))
            # After expiry, gen strictly increments
            g2 = core.lease_acquire(hub, "area:billing", s2, 5_000, now=t0 + 6_000)
            self.assertEqual(g2, 2)
            self.assertFalse(core.lease_valid(hub, "area:billing", s1, g1, t0 + 6_000))
            self.assertTrue(core.lease_valid(hub, "area:billing", s2, g2, t0 + 6_000))
        finally:
            hub.close()

    def test_refusal_hold_blocks_outage_failover(self) -> None:
        hub = core.connect(str(self.hub_db), "hub.sql")
        gate = core.connect(str(self.gate_db), "gate.sql")
        try:
            self.assertEqual(core.classify_provider_event("503", "service overloaded"), "outage")
            self.assertEqual(core.classify_provider_event("policy_refusal", "not authorized"), "refusal")

            t0 = 1_700_000_000_000
            s_out, _ = core.session_start(hub, "node-a", unit="outage-lane", model="m-a", now=t0)
            fo = core.outage_failover(gate, hub, s_out, "node-b", "m-b", resource="area:deploy", now=t0 + 500)
            self.assertTrue(fo["failover_allowed"])
            self.assertEqual(fo["gen"], 1)

            s_ref, _ = core.session_start(hub, "node-a", unit="refusal-lane", model="m-a", now=t0)
            core.refusal_hold(gate, hub, f"root:{s_ref}", "policy refusal", source="m-a", now=t0 + 100)
            with self.assertRaises(core.Refused):
                core.outage_failover(gate, hub, s_ref, "node-b", "m-b", now=t0 + 200)
        finally:
            gate.close()
            hub.close()

    def test_signed_redaction_class_h_release_and_coverage_dark(self) -> None:
        if not shutil.which("ssh-keygen"):
            self.skipTest("ssh-keygen not available")
        key_path = self.tmp / "operator_ed25519"
        subprocess.run(["ssh-keygen", "-t", "ed25519", "-N", "", "-f", str(key_path)], check=True, capture_output=True)
        pub = (self.tmp / "operator_ed25519.pub").read_text(encoding="utf-8").strip()

        policy = {
            "version": 1,
            "release_keys": {"operator": pub},
            "audit_keys": {"operator": pub},
            "sinks": [
                {"sink": "pay.out", "class": "H", "custody": True, "dedupe": "key", "target": "to", "units": "cents"},
                {"sink": "internal.*", "class": "F", "dedupe": "key", "target": "to"},
                {"sink": "closed.*", "class": "X"},
                {"sink": "*", "class": "W", "window_s": 60, "dedupe": "none"},
            ],
        }
        hub = core.connect(str(self.hub_db), "hub.sql")
        gate = core.connect(str(self.gate_db), "gate.sql")
        try:
            t0 = 1_700_000_000_000
            sid, tok = core.session_start(hub, "node-a", unit="u-sec", now=t0)
            seq, _ = core.log_append(hub, sid, "note", "accidental secret text", now=t0)
            body_hash = hub.execute("SELECT body_hash FROM log WHERE seq=?", (seq,)).fetchone()["body_hash"]
            rsig = _ssh_sign(key_path, "membrane-redact", f"redact|{seq}|{body_hash}")
            core.log_redact(hub, policy, sid, seq, "secret redacted", rsig, now=t0 + 10)
            self.assertIsNone(hub.execute("SELECT body FROM log WHERE seq=?", (seq,)).fetchone()["body"])
            ok, _ = core.log_verify(hub)
            self.assertTrue(ok)

            # Without watermark, custody sink fails closed (COVERAGE DARK)
            e_dark = core.effect_request(gate, hub, policy, tok, "pay-dark", "pay.out", {"to": "acct-1", "cents": 100}, now=t0)
            self.assertEqual(e_dark["state"], "DENIED")
            self.assertIn("COVERAGE DARK", e_dark["reason"])

            # Signed fresh watermark opens custody sink for Class H release
            wsig = _ssh_sign(key_path, "membrane-watermark", f"watermark|pay.out|{t0}")
            core.watermark_record(gate, policy, "pay.out", t0, sig=wsig, now=t0)
            e_ok = core.effect_request(gate, hub, policy, tok, "pay-1", "pay.out", {"to": "acct-1", "cents": 100}, now=t0 + 100)
            self.assertEqual(e_ok["state"], "PENDING")
            # Cannot release without human signature
            self.assertEqual(core.release_one(gate, hub, policy, gated.default_send, "pay-1", now=t0 + 200), "PENDING")
            hsig = _ssh_sign(key_path, "membrane-release", f"pay-1|{e_ok['payload_hash']}")
            core.effect_sign(gate, policy, "pay-1", hsig)
            self.assertEqual(core.release_one(gate, hub, policy, gated.default_send, "pay-1", now=t0 + 300), "CONFIRMED")
        finally:
            gate.close()
            hub.close()

    def test_hubd_refuses_loopback_without_flag_and_serves_events(self) -> None:
        with self.assertRaises(ValueError):
            hubd.HubServer("127.0.0.1", _free_port(), str(self.hub_db), allow_loopback=False)

        port = _free_port()
        srv = hubd.HubServer("127.0.0.1", port, str(self.hub_db), peers={"127.0.0.1": "test-node"}, allow_loopback=True)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            base = f"http://127.0.0.1:{port}"
            code, health = _http_json(f"{base}/health")
            self.assertEqual(code, 200)
            self.assertTrue(health["ok"])

            code, sess = _http_json(f"{base}/sessions", "POST", {"kind": "agent", "unit": "demo"})
            self.assertEqual(code, 201)
            self.assertEqual(sess["principal"], "test-node")
            tok = sess["token"]

            code, entry = _http_json(f"{base}/log", "POST", {"kind": "inbox.test", "body": {"hello": "world"}}, token=tok)
            self.assertEqual(code, 201)
            self.assertEqual(entry["seq"], 1)

            code, evs = _http_json(f"{base}/events?since=0&kind=inbox.&format=json&timeout=1")
            self.assertEqual(code, 200)
            self.assertEqual(len(evs["events"]), 1)
            self.assertEqual(evs["events"][0]["data"]["hello"], "world")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_confidence_sequence_and_overlay_strictness(self) -> None:
        cs = core.confidence_sequence([(1, 0)] * 26 + [(1, 1)] * 14, j=1)
        self.assertEqual(cs["decision"], "PROMOTE")
        policy = {
            "version": 1,
            "sinks": [{"sink": "mail.person", "class": "W", "window_s": 600, "cap_day": 20}],
            "overlay": [{"sink": "mail.person", "class": "F", "window_s": 10, "cap_day": 100}],
        }
        # Overlay attempting to weaken class/window/cap must lose on every dimension
        rule = core.rule_for(policy, "mail.person")
        self.assertEqual(rule["class"], "W")
        self.assertEqual(rule["window_s"], 600)
        self.assertEqual(rule["cap_day"], 20)


if __name__ == "__main__":
    unittest.main()

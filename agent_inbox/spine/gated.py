#!/usr/bin/env python3
"""gated.py — M* containment membrane gate daemon (OS user: gate, sole writer of gate.db).

Holds a persistent read-only handle on hub.db (separate-OS-user isolation).
Enforces F/W/H/X effect classes, one_unsettled_per_sink, COVERAGE DARK (15-min cutoff),
STOP / Refusal Hold (human-clear only), and release_sig -> <1s hubd wake.
Python stdlib only. Requires Python 3.11+ (SQLite 3.37+ for STRICT tables and RETURNING).
"""
import argparse, fnmatch, json, os, sqlite3, sys, threading, time, urllib.error, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

try:
    from . import core
except ImportError:
    HERE = os.path.dirname(os.path.abspath(__file__))
    if HERE not in sys.path:
        sys.path.insert(0, HERE)
    import core

MAX_BODY_BYTES = 256 * 1024


def default_send(sink, intent_id, payload):
    """Safe default sink executor for local/canary verification (zero external credentials)."""
    return f"rcpt:{sink}:{intent_id}:{core.now_ms()}"


class GateServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host, port, gate_db, hub_db, policy_path, hub_url=None, send_fn=None, release_interval=1.0):
        self.gate_db_path = gate_db
        self.hub_db_path = hub_db
        self.policy_path = policy_path
        self.hub_url = hub_url.rstrip("/") if hub_url else None
        self.send_fn = send_fn or default_send
        self.lock = threading.RLock()
        self.gate = core.connect(gate_db, "gate.sql", check_same_thread=False)
        self.hub_ro = core.connect(hub_db, readonly=True, check_same_thread=False)
        self.policy = json.load(open(policy_path))
        self._load_persisted_overlay()
        self._sync_release_key_custody()
        self._hub_token = None
        self._stop_evt = threading.Event()
        super().__init__((host, port), GateHandler)
        self._bg_thread = None
        if release_interval and release_interval > 0:
            self._bg_thread = threading.Thread(target=self._release_loop, args=(release_interval,), daemon=True)
            self._bg_thread.start()

    def _load_persisted_overlay(self):
        row = self.gate.execute("SELECT v FROM meta WHERE k='overlay'").fetchone()
        if row:
            self.policy["overlay"] = json.loads(row["v"])

    def _sync_release_key_custody(self):
        custody = self.policy.get("release_key_custody")
        if custody:
            self.gate.execute(
                "INSERT INTO meta(k,v) VALUES ('release_key_custody',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(custody, sort_keys=True, separators=(",", ":")),),
            )

    def get_release_key_custody(self):
        row = self.gate.execute("SELECT v FROM meta WHERE k='release_key_custody'").fetchone()
        if row:
            try:
                return json.loads(row["v"])
            except Exception:
                return {"status": row["v"]}
        return self.policy.get("release_key_custody") or {"status": "UNSPECIFIED"}

    def _ensure_hub_token(self):
        if not self.hub_url:
            return None
        if self._hub_token:
            return self._hub_token
        try:
            req = urllib.request.Request(
                f"{self.hub_url}/sessions",
                data=json.dumps({"kind": "kernel", "unit": "gated", "harness": "gated"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                self._hub_token = data["token"]
                return self._hub_token
        except Exception:
            return None

    def notify_hub(self, kind, body_obj, dedup_key=None):
        """Post a kernel event to hubd over HTTP (preserving W1 OS isolation) for <1s wakes."""
        if not self.hub_url:
            return None
        tok = self._ensure_hub_token()
        if not tok:
            return None
        payload = {"kind": kind, "body": body_obj}
        if dedup_key:
            payload["dedup_key"] = dedup_key
        req = urllib.request.Request(
            f"{self.hub_url}/log",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": f"Bearer {tok}"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                return json.loads(resp.read().decode("utf-8")).get("seq")
        except Exception:
            self._hub_token = None
            return None

    def _release_loop(self, interval):
        while not self._stop_evt.wait(interval):
            try:
                now = core.now_ms()
                with self.lock:
                    core.holds_lapse(self.gate, now=now)
                    due = self.gate.execute(
                        "SELECT intent_id FROM effect WHERE state='PENDING' AND not_before<=? ORDER BY created_at LIMIT 50",
                        (now,),
                    ).fetchall()
                for row in due:
                    with self.lock:
                        st = core.release_one(self.gate, self.hub_ro, self.policy, self.send_fn, row["intent_id"], now=core.now_ms())
                    if st == "CONFIRMED":
                        self.notify_hub("gate.confirmed", {"intent_id": row["intent_id"], "state": st})
            except Exception:
                pass

    def format_effect(self, row, live_stops=None):
        d = dict(row)
        try:
            d["payload"] = json.loads(d["payload"])
        except Exception:
            pass
        if live_stops is None:
            live_stops = self.gate.execute("SELECT id, scope, issued_by, reason FROM stop WHERE cleared_at IS NULL").fetchall()
        matching = [dict(s) for s in live_stops if core.covers(s["scope"], row)]
        d["held"] = bool(d["state"] == "PENDING" and matching)
        d["active_stops"] = matching
        return d

    def server_close(self):
        self._stop_evt.set()
        super().server_close()
        with self.lock:
            self.gate.close()
            self.hub_ro.close()


class GateHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _bearer(self):
        hdr = self.headers.get("Authorization", "")
        return hdr[7:].strip() if hdr.startswith("Bearer ") else None

    def _read_json(self):
        n = int(self.headers.get("Content-Length", "0") or "0")
        if n > MAX_BODY_BYTES:
            raise core.Refused(f"body exceeds {MAX_BODY_BYTES} bytes")
        raw = self.rfile.read(n) if n > 0 else b"{}"
        obj = json.loads(raw.decode("utf-8"))
        if not isinstance(obj, dict):
            raise core.Refused("JSON body must be an object")
        return obj

    def _send_json(self, code, obj):
        payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        parsed = urlparse(self.path)
        path, qs = parsed.path, parse_qs(parsed.query)
        try:
            if path == "/health":
                with self.server.lock:
                    cov = core.coverage_status(self.server.gate, self.server.policy)
                    ver = self.server.gate.execute("SELECT sqlite_version()").fetchone()[0]
                    stops = self.server.gate.execute("SELECT COUNT(*) FROM stop WHERE cleared_at IS NULL").fetchone()[0]
                    pend_h = self.server.gate.execute("SELECT COUNT(*) FROM effect WHERE class='H' AND state='PENDING'").fetchone()[0]
                    unsettled = len(core.unsettled_for_sink(self.server.gate))
                    kseq_r = self.server.gate.execute("SELECT v FROM meta WHERE k='kernel_release_seq'").fetchone()
                    custody = self.server.get_release_key_custody()
                return self._send_json(200, {
                    "ok": True, "service": "gated", "sqlite": ver,
                    "policy_version": self.server.policy.get("version", 1),
                    "kernel_release_seq": int(kseq_r["v"]) if kseq_r else 0,
                    "coverage_dark": cov["dark_sinks"], "active_stops": stops,
                    "pending_class_h": pend_h, "unsettled": unsettled,
                    "release_key_custody": custody,
                })

            if path == "/truth":
                with self.server.lock:
                    cov = core.coverage_status(self.server.gate, self.server.policy)
                    stops = [dict(r) for r in self.server.gate.execute("SELECT id, scope, issued_by, reason, issued_at FROM stop WHERE cleared_at IS NULL ORDER BY id")]
                    unsettled = core.unsettled_for_sink(self.server.gate)
                    kseq_r = self.server.gate.execute("SELECT v FROM meta WHERE k='kernel_release_seq'").fetchone()
                    kdig_r = self.server.gate.execute("SELECT v FROM meta WHERE k='kernel_release_digest'").fetchone()
                    hrow = self.server.hub_ro.execute("SELECT seq, hash FROM log ORDER BY seq DESC LIMIT 1").fetchone()
                    custody = self.server.get_release_key_custody()
                return self._send_json(200, {
                    "status": cov["status"], "watermarks": cov["sinks"],
                    "active_stops": stops, "unsettled": unsettled,
                    "kernel_release_seq": int(kseq_r["v"]) if kseq_r else 0,
                    "kernel_release_digest": kdig_r["v"] if kdig_r else core.GENESIS,
                    "log_head": {"seq": hrow["seq"], "hash": hrow["hash"]} if hrow else {"seq": 0, "hash": core.GENESIS},
                    "policy_version": self.server.policy.get("version", 1),
                    "release_key_custody": custody,
                })

            if path == "/policy/release-keys":
                with self.server.lock:
                    rkeys = dict(self.server.policy.get("release_keys") or {})
                    custody = self.server.get_release_key_custody()
                return self._send_json(200, {
                    "format": "openssh-sshsig",
                    "namespace": "membrane-release",
                    "release_keys": rkeys,
                    "release_key_custody": custody,
                })

            if path == "/policy/rule":
                sink = qs.get("sink", [""])[0]
                if not sink:
                    raise core.Refused("sink query param required")
                with self.server.lock:
                    rule = dict(core.rule_for(self.server.policy, sink))
                    cov = core.coverage_status(self.server.gate, self.server.policy, sink)
                return self._send_json(200, {"sink": sink, "rule": rule, "coverage": cov})

            if path == "/effects":
                cls = qs.get("class", [None])[0]
                state = qs.get("state", [None])[0]
                sink_glob = qs.get("sink", [None])[0]
                limit = max(1, min(int(qs.get("limit", ["200"])[0]), 1000))
                with self.server.lock:
                    live_stops = self.server.gate.execute("SELECT id, scope, issued_by, reason FROM stop WHERE cleared_at IS NULL").fetchall()
                    rows = self.server.gate.execute("SELECT * FROM effect ORDER BY created_at DESC LIMIT ?", (limit * 4,)).fetchall()
                    out = []
                    for r in rows:
                        if cls and r["class"] != cls:
                            continue
                        if sink_glob and not fnmatch.fnmatchcase(r["sink"], sink_glob):
                            continue
                        item = self.server.format_effect(r, live_stops=live_stops)
                        if state:
                            if state == "HELD":
                                if not item["held"]:
                                    continue
                            elif item["state"] != state:
                                continue
                        out.append(item)
                        if len(out) >= limit:
                            break
                return self._send_json(200, {"effects": out, "count": len(out)})

            if path.startswith("/effects/") and path.count("/") == 2:
                iid = path.split("/")[2]
                with self.server.lock:
                    row = self.server.gate.execute("SELECT * FROM effect WHERE intent_id=?", (iid,)).fetchone()
                    if not row:
                        return self._send_json(404, {"error": f"unknown intent_id: {iid}"})
                    item = self.server.format_effect(row)
                return self._send_json(200, item)

            if path == "/stops":
                active = qs.get("active", ["1"])[0]
                with self.server.lock:
                    sql = "SELECT * FROM stop WHERE cleared_at IS NULL ORDER BY id" if active == "1" else "SELECT * FROM stop ORDER BY id"
                    rows = self.server.gate.execute(sql).fetchall()
                    stops = []
                    for r in rows:
                        d = dict(r)
                        d["kind"] = "refusal_hold" if d["issued_by"].startswith("refusal:") else "stop"
                        mrow = self.server.gate.execute("SELECT v FROM meta WHERE k=?", (f"refusal_hold:{d['id']}",)).fetchone()
                        d["meta"] = json.loads(mrow["v"]) if mrow else None
                        stops.append(d)
                return self._send_json(200, {"stops": stops})

            return self._send_json(404, {"error": f"unknown route: {path}"})
        except core.Refused as exc:
            return self._send_json(403, {"error": str(exc)})
        except Exception as exc:
            return self._send_json(400, {"error": str(exc)})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
            if path == "/effects":
                intent_id = body.get("intent_id")
                sink = body.get("sink")
                if not intent_id or not sink:
                    raise core.Refused("intent_id and sink are required")
                payload = dict(body.get("payload") or {})
                for fld in ("owner", "summary", "default_action", "expires_at", "to", "cents"):
                    if fld in body and fld not in payload:
                        payload[fld] = body[fld]
                lease_arg = tuple(body["lease"]) if body.get("lease") else None
                with self.server.lock:
                    existed = self.server.gate.execute("SELECT 1 FROM effect WHERE intent_id=?", (intent_id,)).fetchone() is not None
                    e = core.effect_request(self.server.gate, self.server.hub_ro, self.server.policy,
                                            self._bearer(), intent_id, sink, payload, lease=lease_arg)
                    row = self.server.gate.execute("SELECT * FROM effect WHERE intent_id=?", (intent_id,)).fetchone()
                    item = self.server.format_effect(row)
                return self._send_json(200 if existed else 201, item)

            if path.startswith("/effects/") and path.endswith("/release"):
                iid = path.split("/")[2]
                sig = body.get("release_sig") or body.get("sig")
                execute = body.get("execute", True)
                with self.server.lock:
                    core.effect_sign(self.server.gate, self.server.policy, iid, sig)
                    st = core.release_one(self.server.gate, self.server.hub_ro, self.server.policy, self.server.send_fn, iid) if execute else "PENDING"
                    row = self.server.gate.execute("SELECT * FROM effect WHERE intent_id=?", (iid,)).fetchone()
                    item = self.server.format_effect(row)
                hub_seq = self.server.notify_hub("gate.released", {
                    "intent_id": iid, "sink": item["sink"], "class": item["class"],
                    "state": item["state"], "root": item["root"],
                    "area": (item["payload"].get("area") or item["payload"].get("owner") or "") if isinstance(item["payload"], dict) else "",
                    "owner": item["payload"].get("owner", "") if isinstance(item["payload"], dict) else "",
                })
                return self._send_json(200, {"intent_id": iid, "state": st, "signed": True, "hub_seq": hub_seq, "effect": item})

            if path.startswith("/effects/") and path.endswith("/cancel"):
                iid = path.split("/")[2]
                with self.server.lock:
                    core.effect_cancel(self.server.gate, self.server.hub_ro, self._bearer(), iid)
                return self._send_json(200, {"intent_id": iid, "state": "CANCELLED"})

            if path == "/stop":
                scope = body.get("scope")
                reason = body.get("reason")
                if not scope or not reason:
                    raise core.Refused("scope and reason are required")
                kind = body.get("kind", "stop")
                with self.server.lock:
                    if kind == "refusal_hold":
                        res = core.refusal_hold(
                            self.server.gate, self.server.hub_ro, scope, reason,
                            source=body.get("source") or f"peer:{self.client_address[0]}",
                            purpose=body.get("purpose", ""),
                            payload_hash=body.get("payload_hash", ""),
                        )
                        stop_id, issued_by, issued_at, fo = res["stop_id"], res["issued_by"], res["issued_at"], False
                    else:
                        tok = self._bearer()
                        stop_id = core.stop_issue(self.server.gate, self.server.hub_ro, scope, reason,
                                                  token=tok, who=f"anon@{self.client_address[0]}")
                        row = self.server.gate.execute("SELECT issued_by, issued_at FROM stop WHERE id=?", (stop_id,)).fetchone()
                        issued_by, issued_at, fo = row["issued_by"], row["issued_at"], True
                hub_seq = self.server.notify_hub(
                    "gate.refusal_hold" if kind == "refusal_hold" else "gate.stop",
                    {"stop_id": stop_id, "scope": scope, "issued_by": issued_by, "reason": reason, "failover_allowed": fo},
                )
                return self._send_json(201, {
                    "stop_id": stop_id, "scope": scope, "issued_by": issued_by,
                    "kind": kind, "failover_allowed": fo, "issued_at": issued_at, "hub_seq": hub_seq,
                })

            if path.startswith("/stops/") and path.endswith("/clear"):
                stop_id = int(path.split("/")[2])
                with self.server.lock:
                    core.stop_clear(self.server.gate, self.server.hub_ro, self.server.policy,
                                    stop_id, token=self._bearer(), sig=body.get("sig"))
                    row = self.server.gate.execute("SELECT cleared_by FROM stop WHERE id=?", (stop_id,)).fetchone()
                return self._send_json(200, {"stop_id": stop_id, "cleared": True, "cleared_by": row["cleared_by"]})

            if path == "/watermark":
                sink = body.get("sink")
                finalized_ms = body.get("finalized_ms")
                sig = body.get("sig")
                if not sink or finalized_ms is None:
                    raise core.Refused("sink and finalized_ms are required")
                with self.server.lock:
                    rec = core.watermark_record(self.server.gate, self.server.policy, sink, int(finalized_ms), sig=sig)
                    cov = core.coverage_status(self.server.gate, self.server.policy, sink)
                return self._send_json(200, {"sink": sink, "finalized_ms": rec["finalized_ms"], "coverage": cov})

            return self._send_json(404, {"error": f"unknown route: {path}"})
        except core.Refused as exc:
            return self._send_json(403, {"error": str(exc)})
        except sqlite3.IntegrityError as exc:
            return self._send_json(409, {"error": str(exc)})
        except Exception as exc:
            return self._send_json(400, {"error": str(exc)})

    def do_PUT(self):
        parsed = urlparse(self.path)
        if parsed.path != "/overlay":
            return self._send_json(404, {"error": f"unknown route: {parsed.path}"})
        try:
            body = self._read_json()
            overlay = body.get("overlay")
            if not isinstance(overlay, list):
                raise core.Refused("overlay must be a list of sink rules")
            with self.server.lock:
                core.whoami(self.server.hub_ro, self._bearer())
                self.server.policy["overlay"] = overlay
                self.server.gate.execute(
                    "INSERT INTO meta(k,v) VALUES ('overlay',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                    (json.dumps(overlay, sort_keys=True, separators=(",", ":")),),
                )
            return self._send_json(200, {"ok": True, "overlay_rules": len(overlay)})
        except core.Refused as exc:
            return self._send_json(403, {"error": str(exc)})
        except Exception as exc:
            return self._send_json(400, {"error": str(exc)})


def main():
    ap = argparse.ArgumentParser(description="M* gated daemon (sole writer of gate.db)")
    ap.add_argument("--host", required=True)
    ap.add_argument("--port", type=int, default=7702)
    ap.add_argument("--gate-db", required=True)
    ap.add_argument("--hub-db", required=True, help="Path to hub.db (opened read-only)")
    ap.add_argument("--policy", required=True, help="Path to signed policy.json")
    ap.add_argument("--hub-url", default=None, help="Optional hubd URL for <1s wake notifications")
    ap.add_argument("--release-interval", type=float, default=1.0)
    args = ap.parse_args()
    srv = GateServer(args.host, args.port, args.gate_db, args.hub_db, args.policy,
                     hub_url=args.hub_url, release_interval=args.release_interval)
    print(f"gated listening on http://{args.host}:{args.port} (gate_db={args.gate_db}, sqlite={sqlite3.sqlite_version})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()

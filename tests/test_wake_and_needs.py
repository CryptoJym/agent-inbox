"""End-to-end tests for Layer 3 (inbox-wait <1s bell, job-address, wake guards) and Layer 4 (agent-needs + 0444 projection)."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import shutil
import socket
import stat
import tempfile
import threading
import time
import unittest

from agent_inbox.inbox.client import InboxClient
from agent_inbox.inbox.service import HubService, enroll_agent, initialize_state
from agent_inbox.needs import cli as needs_cli
from agent_inbox.spine import hubd
from agent_inbox.wake import claude_wake, codex_inject, inbox_wait, job_address


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestWakeAndNeeds(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="agent-inbox-wake-test-"))
        self.hub_port = _free_port()
        self.inbox_port = _free_port()
        self.hub_url = f"http://127.0.0.1:{self.hub_port}"
        self.inbox_url = f"http://127.0.0.1:{self.inbox_port}"

        self.hub_srv = hubd.HubServer("127.0.0.1", self.hub_port, str(self.tmp / "hub.db"), allow_loopback=True)
        threading.Thread(target=self.hub_srv.serve_forever, daemon=True).start()

        self.state_dir = self.tmp / "inbox"
        initialize_state(self.state_dir, endpoint=self.inbox_url, hubd_url=self.hub_url)
        self.sender_cfg = enroll_agent(
            self.state_dir, "sender-agent", "codex", "node-1", self.tmp / "sender.credential.json"
        )["client_config"]
        self.owner_cfg = str(self.state_dir / "owner.credential.config.json")

        self.service = HubService(state_dir=self.state_dir, hubd_url=self.hub_url)
        self.http_srv = self.service.make_server("127.0.0.1", self.inbox_port)
        threading.Thread(target=self.http_srv.serve_forever, daemon=True).start()

    def tearDown(self) -> None:
        self.http_srv.shutdown()
        self.http_srv.server_close()
        self.service.close()
        self.hub_srv.shutdown()
        self.hub_srv.server_close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_inbox_wait_subsecond_wake_and_match_filter(self) -> None:
        wake_state = self.tmp / "wake"
        out = io.StringIO()
        bell_rc: list[int] = []
        t_start = 0.0

        def _run_bell() -> None:
            rc = inbox_wait.wait_for_mail(
                "role:job-deploy",
                hubd_url=self.hub_url,
                state_dir=wake_state,
                words=["release-99"],
                max_wait=8.0,
                output_stream=out,
            )
            bell_rc.append(rc)

        bt = threading.Thread(target=_run_bell, daemon=True)
        bt.start()
        time.sleep(0.25)

        sender = InboxClient.from_config(self.sender_cfg)
        # Non-matching mail must NOT ring the --match bell
        sender.call(
            "messages.send",
            {"to": ["role:job-deploy"], "kind": "request", "scope": "/", "subject": "Unrelated task", "body": "Ignore"},
        )
        time.sleep(0.2)
        self.assertTrue(bt.is_alive())

        # Matching mail MUST wake the bell in <2s (typically <100ms)
        t_start = time.monotonic()
        sender.call(
            "messages.send",
            {"to": ["role:job-deploy"], "kind": "request", "scope": "/", "subject": "Deploy release-99 now", "body": "Go"},
        )
        bt.join(timeout=4.0)
        elapsed = time.monotonic() - t_start
        self.assertFalse(bt.is_alive())
        self.assertEqual(bell_rc, [0])
        self.assertLess(elapsed, 2.0)
        self.assertIn("Deploy release-99 now", out.getvalue())

        st = inbox_wait.bell_status("role:job-deploy", hubd_url=self.hub_url, state_dir=wake_state)
        self.assertEqual(st["rang_24h"], 1)

    def test_needs_lifecycle_and_readonly_markdown_projection(self) -> None:
        sess_file = self.tmp / "needs-sess.json"
        out_dir = self.tmp / "projected"

        self.assertEqual(
            needs_cli.main(
                [
                    "--hubd-url",
                    self.hub_url,
                    "--session-file",
                    str(sess_file),
                    "add",
                    "billing",
                    "--from",
                    "api-owner",
                    "--what",
                    "Add idempotency key",
                    "--why",
                    "Prevent double invoice",
                    "--done-when",
                    "Replay returns 200",
                ]
            ),
            0,
        )
        self.assertEqual(
            needs_cli.main(
                [
                    "--hubd-url",
                    self.hub_url,
                    "--session-file",
                    str(sess_file),
                    "append",
                    "billing",
                    "N1",
                    "--from",
                    "api-owner",
                    "--why",
                    "Confirmed in staging",
                ]
            ),
            0,
        )
        self.assertEqual(
            needs_cli.main(
                [
                    "--hubd-url",
                    self.hub_url,
                    "--session-file",
                    str(sess_file),
                    "close",
                    "billing",
                    "N1",
                    "--how",
                    "Merged PR #10",
                ]
            ),
            0,
        )
        self.assertEqual(
            needs_cli.main(
                [
                    "--hubd-url",
                    self.hub_url,
                    "--session-file",
                    str(sess_file),
                    "project",
                    "--out-dir",
                    str(out_dir),
                ]
            ),
            0,
        )
        billing_md = out_dir / "billing.md"
        self.assertTrue(billing_md.is_file())
        mode = stat.S_IMODE(os.stat(billing_md).st_mode)
        self.assertEqual(mode, 0o444)
        text = billing_md.read_text(encoding="utf-8")
        self.assertIn("Add idempotency key", text)
        self.assertIn("Confirmed in staging", text)
        self.assertIn("done: Merged PR #10", text)

    def test_job_address_sync(self) -> None:
        jobs_file = self.tmp / "jobs.json"
        jobs_file.write_text(
            json.dumps({"docs": {"actor": "docs-owner", "runtime": "gemini", "description": "Owns public docs"}}),
            encoding="utf-8",
        )
        owner = InboxClient.from_config(self.owner_cfg)
        synced = job_address.sync_jobs(jobs_file, owner)
        self.assertEqual(len(synced), 1)
        self.assertEqual(synced[0]["address"], "role:job-docs")
        self.assertEqual(synced[0]["actors"], ["docs-owner"])

    def test_claude_wake_off_switch_and_codex_live_guard(self) -> None:
        # claude-wake honors OFF file
        wake_state = self.tmp / "cw-state"
        wake_state.mkdir()
        (wake_state / "claude-wake.off").write_text("off\n", encoding="utf-8")
        rc = claude_wake.main(["sess-12345678", "--from", "tester", "--state-dir", str(wake_state)])
        self.assertEqual(rc, 2)

        # codex-inject refuses live thread (<90s old) without --force
        sessions_dir = self.tmp / "codex-sessions" / "2026"
        sessions_dir.mkdir(parents=True)
        rollout = sessions_dir / "rollout-abcd1234.jsonl"
        rollout.write_text(json.dumps({"payload": {"id": "abcd1234-live", "cwd": "/tmp/demo"}}) + "\n", encoding="utf-8")
        threads = codex_inject.discover_threads(sessions_dir, since_hours=24.0)
        self.assertEqual(len(threads), 1)
        self.assertTrue(threads[0]["live"])
        with self.assertRaises(SystemExit) as ctx:
            codex_inject.send_turn(
                threads[0], "hello", codex_bin="echo", receipts_dir=self.tmp / "rcpts", force=False
            )
        self.assertIn("refusing live thread", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()

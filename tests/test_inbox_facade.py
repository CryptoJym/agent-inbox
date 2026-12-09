"""End-to-end tests for Layer 2: agent-inbox facade, HTTP auth, role routing, 409 refusal, MCP stdio, CLI EX_TEMPFAIL, and quiet hours."""

from __future__ import annotations

import datetime as dt
import io
import json
from pathlib import Path
import shutil
import socket
import tempfile
import threading
import unittest

from agent_inbox.inbox import cli as inbox_cli
from agent_inbox.inbox import mcp_server, quiet_hours
from agent_inbox.inbox.client import InboxClient, RemoteHubError
from agent_inbox.inbox.errors import HubError
from agent_inbox.inbox.service import HubService, enroll_agent, initialize_state
from agent_inbox.spine import hubd


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestInboxFacade(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="agent-inbox-facade-test-"))
        self.hub_port = _free_port()
        self.inbox_port = _free_port()
        self.hub_url = f"http://127.0.0.1:{self.hub_port}"
        self.inbox_url = f"http://127.0.0.1:{self.inbox_port}"

        self.hub_srv = hubd.HubServer("127.0.0.1", self.hub_port, str(self.tmp / "hub.db"), allow_loopback=True)
        threading.Thread(target=self.hub_srv.serve_forever, daemon=True).start()

        self.state_dir = self.tmp / "inbox"
        initialize_state(self.state_dir, endpoint=self.inbox_url, hubd_url=self.hub_url)

        (self.state_dir / "role_mailboxes.json").write_text(
            json.dumps(
                {
                    "roles": [
                        {"address": "role:claude", "runtime": "claude-code", "enabled": True, "actors": []},
                        {"address": "role:job-billing", "runtime": "claude-code", "enabled": True, "actors": ["billing-owner"]},
                        {"address": "role:job-deploy", "runtime": "codex", "enabled": True, "actors": ["deploy-owner"]},
                    ]
                }
            ),
            encoding="utf-8",
        )
        (self.state_dir / "area_routes.json").write_text(
            json.dumps({"routes": [{"area": "billing", "address": "role:job-billing"}]}),
            encoding="utf-8",
        )

        self.billing_cfg = enroll_agent(
            self.state_dir, "billing-owner", "claude-code", "node-1", self.tmp / "billing.credential.json"
        )["client_config"]
        self.deploy_cfg = enroll_agent(
            self.state_dir, "deploy-owner", "codex", "node-1", self.tmp / "deploy.credential.json"
        )["client_config"]
        self.chat_cfg = enroll_agent(
            self.state_dir, "session-chat-abc123", "claude-code", "node-1", self.tmp / "chat.credential.json"
        )["client_config"]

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

    def test_wildcard_bind_forbidden(self) -> None:
        with self.assertRaises(HubError) as ctx:
            self.service.make_server("0.0.0.0", _free_port())
        self.assertEqual(ctx.exception.code, "invalid_host")

    def test_area_route_shared_role_refusal_and_passed_on_custody(self) -> None:
        chat = InboxClient.from_config(self.chat_cfg)
        billing = InboxClient.from_config(self.billing_cfg)

        # 1. Request to shared role:claude mentioning 'billing' auto-routes to role:job-billing
        sent = chat.call(
            "messages.send",
            {
                "to": ["role:claude"],
                "kind": "request",
                "scope": "/billing",
                "subject": "Fix billing invoice retry",
                "body": "Duplicate invoice on timeout.",
            },
        )
        self.assertEqual(sent["message"]["to"], ["role:job-billing"])
        self.assertEqual(sent["role_routing"]["area_routes"][0]["area"], "billing")

        # Dedicated owner receives & acks -> work_acceptance is not_asserted
        polled = billing.call("messages.poll", {})
        self.assertEqual(polled["pending_count"], 1)
        ack = billing.call("messages.ack", {"message_id": sent["message"]["id"], "state": "acknowledged"})
        self.assertEqual(ack["delivery"]["work_acceptance"], "not_asserted")

        # 2. Request from session-* to shared role:claude with NO area match -> refused 409 naming closest role:job-deploy
        with self.assertRaises(RemoteHubError) as ctx:
            chat.call(
                "messages.send",
                {
                    "to": ["role:claude"],
                    "kind": "request",
                    "scope": "/ops",
                    "subject": "Need deploy check before release",
                    "body": "Please verify.",
                },
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "shared_role_needs_reader")
        self.assertIn("role:job-deploy", ctx.exception.details["closest"])

        # 3. Explicit any_holder: true lets it through, and ack marks work_acceptance='passed_on'
        forced = chat.call(
            "messages.send",
            {
                "to": ["role:claude"],
                "kind": "request",
                "scope": "/ops",
                "subject": "Quick ping for anyone holding claude",
                "body": "Any holder can answer.",
                "any_holder": True,
            },
        )
        self.assertEqual(forced["message"]["to"], ["role:claude"])
        passed = chat.call("messages.ack", {"message_id": forced["message"]["id"], "state": "acknowledged"})
        self.assertEqual(passed["delivery"]["work_acceptance"], "passed_on")

        # 4. File off-switch disables refusal live without daemon restart
        off = self.state_dir / "shared-role-refusal.off"
        off.write_text("off\n", encoding="utf-8")
        try:
            allowed = chat.call(
                "messages.send",
                {
                    "to": ["role:claude"],
                    "kind": "request",
                    "scope": "/ops",
                    "subject": "Unrouted request with off switch",
                    "body": "Passes while off switch exists.",
                },
            )
            self.assertEqual(allowed["message"]["to"], ["role:claude"])
        finally:
            off.unlink(missing_ok=True)

    def test_assignments_version_conflict_and_compact_list(self) -> None:
        deploy = InboxClient.from_config(self.deploy_cfg)
        a1 = deploy.call(
            "assignments.assign",
            {"work_id": "W-100", "assignee": "role:job-deploy", "scope": "/deploy", "summary": "Release v0.1"},
        )["assignment"]
        self.assertEqual(a1["version"], 1)

        with self.assertRaises(RemoteHubError) as ctx:
            deploy.call(
                "assignments.reassign",
                {
                    "work_id": "W-100",
                    "assignee": "role:job-billing",
                    "scope": "/deploy",
                    "summary": "Transfer",
                    "expected_version": 99,
                },
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "version_conflict")

        a2 = deploy.call(
            "assignments.reassign",
            {
                "work_id": "W-100",
                "assignee": "role:job-billing",
                "scope": "/deploy",
                "summary": "Transfer",
                "expected_version": 1,
            },
        )["assignment"]
        self.assertEqual(a2["version"], 2)

        compact = deploy.call("assignments.list", {"assignee": "role:job-billing", "history": False})
        self.assertEqual(compact["count"], 1)
        self.assertNotIn("history", compact["assignments"][0])
        self.assertEqual(compact["assignments"][0]["history_count"], 2)

    def test_idempotency_conflict_and_cli_ex_tempfail(self) -> None:
        billing = InboxClient.from_config(self.billing_cfg)
        r1 = billing.call(
            "messages.send",
            {"to": ["role:job-deploy"], "kind": "information", "scope": "/", "subject": "Ping", "body": "v1"},
            request_id="req-fixed-1",
        )
        r2 = billing.call(
            "messages.send",
            {"to": ["role:job-deploy"], "kind": "information", "scope": "/", "subject": "Ping", "body": "v1"},
            request_id="req-fixed-1",
        )
        self.assertEqual(r1["message"]["id"], r2["message"]["id"])

        with self.assertRaises(RemoteHubError) as ctx:
            billing.call(
                "messages.send",
                {"to": ["role:job-deploy"], "kind": "information", "scope": "/", "subject": "Different", "body": "v2"},
                request_id="req-fixed-1",
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "request_conflict")

        # Point a client config at a closed port -> CLI exits 75 EX_TEMPFAIL and leaves outbox empty
        dead_port = _free_port()
        dead_cfg = self.tmp / "dead.credential.config.json"
        cfg_data = json.loads(Path(self.billing_cfg).read_text(encoding="utf-8"))
        cfg_data["endpoint"] = f"http://127.0.0.1:{dead_port}"
        dead_cfg.write_text(json.dumps(cfg_data), encoding="utf-8")

        buf = io.StringIO()
        old_stdout = inbox_cli.sys.stdout
        inbox_cli.sys.stdout = buf
        try:
            rc = inbox_cli.main(
                [
                    "call",
                    "--config",
                    str(dead_cfg),
                    "--operation",
                    "messages.send",
                    "--params",
                    '{"to":["role:job-deploy"],"kind":"information","scope":"/","subject":"Test","body":"hi"}',
                    "--retry-delays",
                    "0.05,0.05",
                ]
            )
        finally:
            inbox_cli.sys.stdout = old_stdout
        self.assertEqual(rc, inbox_cli.EX_TEMPFAIL)
        out = json.loads(buf.getvalue().strip())
        self.assertEqual(out["error"]["code"], "unconfirmed")
        self.assertTrue(out["request_id"])

    def test_mcp_stdio_protocol(self) -> None:
        client = InboxClient.from_config(self.deploy_cfg)
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "inbox_checkpoint", "arguments": {}}},
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "messages.send",
                    "arguments": {
                        "to": ["role:job-billing"],
                        "kind": "information",
                        "scope": "/",
                        "subject": "MCP hello",
                        "body": "Sent via stdio MCP",
                    },
                },
            },
        ]
        inp = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
        out = io.StringIO()
        rc = mcp_server.run_stdio(client, inp, out)
        self.assertEqual(rc, 0)
        resps = [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]
        self.assertEqual(len(resps), 4)
        self.assertEqual(resps[0]["result"]["serverInfo"]["name"], "agent-inbox")
        tool_names = {t["name"] for t in resps[1]["result"]["tools"]}
        self.assertIn("inbox_call", tool_names)
        self.assertIn("messages.send", tool_names)
        self.assertIn("role:job-deploy", resps[2]["result"]["structuredContent"]["roles"])
        self.assertEqual(resps[3]["result"]["structuredContent"]["message"]["to"], ["role:job-billing"])

    def test_quiet_hours_and_urgent_bypass(self) -> None:
        pol = {
            "enabled": True,
            "timezone": "UTC",
            "quiet_start_hour": 22,
            "quiet_end_hour": 6,
            "apply_to_all": True,
            "urgent_rules": {
                "urgent_senders": ["owner"],
                "subject_prefixes": ["[URGENT]"],
                "non_urgent_wakeable_sender_prefixes": ["cron-"],
            },
        }
        late_night = dt.datetime(2026, 12, 9, 2, 0, tzinfo=dt.timezone.utc)
        midday = dt.datetime(2026, 12, 9, 14, 0, tzinfo=dt.timezone.utc)
        self.assertTrue(quiet_hours.in_quiet_hours(late_night, policy=pol)[0])
        self.assertFalse(quiet_hours.in_quiet_hours(midday, policy=pol)[0])
        self.assertTrue(quiet_hours.is_urgent_message({"sender": "peer", "subject": "Hi", "wakeable": True}, policy=pol))
        self.assertFalse(quiet_hours.is_urgent_message({"sender": "cron-sweep", "subject": "Digest", "wakeable": True}, policy=pol))
        self.assertTrue(quiet_hours.is_urgent_message({"sender": "cron-sweep", "subject": "[URGENT] Down", "wakeable": True}, policy=pol))


if __name__ == "__main__":
    unittest.main()

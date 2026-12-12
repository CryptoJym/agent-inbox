"""Check the public guides and runtime samples with standard-library tools."""

import contextlib
import io
import json
from pathlib import Path
import re
import runpy
import shlex
import subprocess
import tomllib
import unittest
from unittest.mock import patch
from urllib.parse import unquote, urlsplit

from agent_inbox.inbox import cli
from agent_inbox.inbox.client import InboxClient

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"
GUIDES = sorted(
    [*ROOT.glob("*.md"), *(ROOT / "docs").glob("*.md"), *EXAMPLES.rglob("*.md"), *EXAMPLES.rglob("*.mdc")]
)


def blocks(text, language):
    return re.findall(rf"^```{language}\n(.*?)^```", text, re.MULTILINE | re.DOTALL)


class Documentation(unittest.TestCase):
    def test_local_links_and_headings(self):
        for source in GUIDES:
            prose = re.sub(r"^```.*?^```", "", source.read_text(), flags=re.MULTILINE | re.DOTALL)
            for href in re.findall(r"\[[^\]]+\]\(([^)\s]+)\)", prose):
                link = urlsplit(href)
                if link.scheme or link.netloc:
                    continue
                with self.subTest(guide=source.name, href=href):
                    target = (source.parent / unquote(link.path)).resolve() if link.path else source
                    self.assertTrue(target.is_relative_to(ROOT) and target.exists(), target)
                    if link.fragment:
                        headings = re.findall(r"^#+ (.+)$", target.read_text(), re.MULTILINE)
                        slugs = [re.sub(r"[^\w -]", "", h.lower()).replace(" ", "-") for h in headings]
                        self.assertIn(unquote(link.fragment), slugs)

    def test_code_samples_parse(self):
        for source in GUIDES:
            text = source.read_text()
            for example in blocks(text, "json"):
                with self.subTest(guide=source.name, language="json"):
                    json.loads(example)
            for example in blocks(text, "bash"):
                with self.subTest(guide=source.name, language="bash"):
                    subprocess.run(["bash", "-n"], input=example, text=True, check=True)
                    for line in example.splitlines():
                        if line.startswith('{"jsonrpc"'):
                            self.assertEqual(json.loads(line)["method"], "tools/call")

    def test_example_configs_and_job_addresses(self):
        configs = {p: json.loads(p.read_text()) for p in EXAMPLES.rglob("*.json")}
        roles = {r["address"]: r for r in configs[EXAMPLES / "roles.example.json"]["roles"]}
        for route in configs[EXAMPLES / "area_routes.example.json"]["routes"]:
            self.assertIn(route["address"], roles)
        for job, spec in configs[EXAMPLES / "jobs.example.json"].items():
            self.assertEqual(roles[f"role:job-{job}"]["actors"], [spec["actor"]])
        bridges = [cfg["mcpServers"]["agent-inbox"] for cfg in configs.values() if "mcpServers" in cfg]
        codex = tomllib.loads((EXAMPLES / "codex/config.example.toml").read_text())
        bridges.append(codex["mcp_servers"]["agent-inbox"])
        for bridge in bridges:
            self.assertEqual(bridge["command"], "agent-inbox")
            args = cli.build_parser().parse_args(bridge["args"])
            self.assertEqual(args.command, "stdio")
            self.assertTrue(args.config.endswith(".credential.config.json"))

    def test_hooks_use_fresh_compact_reads_and_omit_message_text(self):
        hook = EXAMPLES / "cursor/inbox-cursor-hook.py"
        hook_main = runpy.run_path(str(hook))["main"]
        claude = json.loads((EXAMPLES / "claude-code/hooks.example.json").read_text())
        command = claude["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
        self.assertEqual(shlex.split(command), ["python3", "$INBOX_PENDING_HOOK", "--plain"])
        for options in ([], ["--plain"]):
            with self.subTest(options=options), patch.dict("os.environ", INBOX_CLIENT_CONFIG="example"):
                with patch.object(InboxClient, "from_config") as connect:
                    read = connect.return_value.call
                    for state in ("OK", "PARTIAL"):
                        read.return_value = {
                            "schema": "inbox-pending/v1",
                            "state": state,
                            "counts": {"pending": 20} if state == "OK" else None,
                            "messages": [
                                {"id": "msg_demo", "subject": "hidden subject", "body": "hidden text"}
                            ],
                        }
                        output = io.StringIO()
                        with contextlib.redirect_stdout(output), patch("sys.argv", [str(hook), *options]):
                            self.assertEqual(hook_main(), 0)
                        read.assert_called_with(
                            "messages.list",
                            {
                                "view": "pending_metadata",
                                "compact": True,
                                "reconcile": True,
                                "limit": 6,
                            },
                        )
                        raw = output.getvalue()
                        context = raw if options else json.loads(raw)["additional_context"]
                        self.assertNotIn("hidden", raw)
                        if state == "OK":
                            self.assertIn("20 pending", context)
                            self.assertIn("msg_demo", context)
                        else:
                            self.assertIn("unconfirmed", context)
                            self.assertNotIn("msg_demo", context)

    def test_hooks_keep_empty_or_unavailable_inbox_quiet(self):
        hook = EXAMPLES / "cursor/inbox-cursor-hook.py"
        hook_main = runpy.run_path(str(hook))["main"]
        empty = {"schema": "inbox-pending/v1", "state": "OK", "counts": {"pending": 0}}
        for options in ([], ["--plain"]):
            with self.subTest(options=options), patch.dict("os.environ", INBOX_CLIENT_CONFIG="example"):
                with patch.object(InboxClient, "from_config") as connect:
                    read = connect.return_value.call
                    read.side_effect = [empty, ConnectionError("unavailable")]
                    for _ in range(2):
                        output = io.StringIO()
                        with contextlib.redirect_stdout(output), patch("sys.argv", [str(hook), *options]):
                            self.assertEqual(hook_main(), 0)
                        self.assertEqual(output.getvalue(), "" if options else "{}\n")
                    self.assertEqual(read.call_count, 2)

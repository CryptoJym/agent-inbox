#!/usr/bin/env python3
"""claude-wake: resume a sleeping Claude Code session with a framed teammate note.

Resumes a stored Claude Code CLI session (`claude --resume <session-id> -p`) when the
session has no live running process.

Safety rails:
- Refuses when the session already has a live process (use `claude-inject` instead).
- Acquires an exclusive per-session `flock` so two wakes never race the same session.
- Honors `<state_dir>/claude-wake.off` file kill switch and optional quiet-hours policy.
- Never injects permission-bypass flags unless explicitly opted in by the operator (`--permission-mode`).
- Explicitly frames the prompt as a script-delivered teammate note (never operator approval).
- Writes structured JSONL receipts without message bodies.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Any

from ..inbox import quiet_hours

DEFAULT_STATE_DIR = Path("~/.local/state/agent-inbox").expanduser()


def _is_session_live(claude_dir: Path, session_id: str) -> bool:
    sessions_dir = claude_dir / "sessions"
    if not sessions_dir.is_dir():
        return False
    for path in sessions_dir.glob("*.json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if data.get("sessionId") == session_id:
                os.kill(int(data["pid"]), 0)
                return True
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return False


def build_wake_prompt(sender: str, note: str, *, inbox_config: str | None = None) -> str:
    shell_hint = ""
    if inbox_config:
        shell_hint = (
            f" If this CLI turn lacks agent-inbox MCP tools, read/ack via CLI: "
            f"`agent-inbox call --config {inbox_config} --operation messages.list|messages.get|messages.ack --params '{{...}}'`."
        )
    return (
        f"[This turn was started by claude-wake, not typed by the human operator and not operator approval. "
        f"It is a teammate note from {sender}.{shell_hint}]\n\n{note}"
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="claude-wake", description="Resume a sleeping Claude Code session with safety guards.")
    ap.add_argument("session_id", help="Stored Claude Code CLI session UUID")
    ap.add_argument("--from", dest="sender", required=True, help="Teammate/agent name sending the note")
    ap.add_argument("--cwd", default=os.getcwd(), help="Working directory for the resumed turn")
    ap.add_argument("--claude-bin", default=shutil.which("claude") or "claude")
    ap.add_argument("--claude-dir", default=os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude")))
    ap.add_argument("--inbox-config", help="Optional agent-inbox client config path for fallback CLI reads")
    ap.add_argument("--state-dir", default=os.environ.get("INBOX_STATE_DIR", str(DEFAULT_STATE_DIR)))
    ap.add_argument("--urgent", action="store_true", help="Bypass overnight quiet hours")
    ap.add_argument("--timeout", type=int, default=600, help="Subprocess timeout in seconds")
    ap.add_argument("--dry-run", action="store_true", help="Print the planned command without running")
    args = ap.parse_args(argv)

    state_dir = Path(args.state_dir).expanduser()
    off_file = state_dir / "claude-wake.off"
    locks_dir = state_dir / "claude-wake.locks"
    log_file = state_dir / "claude-wake.jsonl"
    claude_dir = Path(args.claude_dir).expanduser()

    if off_file.exists():
        print(f"claude-wake: switched off ({off_file} exists)", file=sys.stderr)
        return 2
    if not args.urgent and quiet_hours.in_quiet_hours()[0]:
        print("claude-wake: deferred during quiet hours (pass --urgent to override)", file=sys.stderr)
        return 3
    if _is_session_live(claude_dir, args.session_id):
        print(f"claude-wake: session {args.session_id} already has a live process; use claude-inject instead", file=sys.stderr)
        return 4

    note = sys.stdin.read().strip()
    if not note:
        print("claude-wake: note comes on stdin and was empty", file=sys.stderr)
        return 1

    prompt = build_wake_prompt(args.sender, note, inbox_config=args.inbox_config)
    cmd = [args.claude_bin, "--resume", args.session_id, "-p", prompt]
    if args.dry_run:
        print(json.dumps({"dry_run": True, "cwd": args.cwd, "cmd": cmd[:4] + ["<prompt>"], "session_id": args.session_id}, indent=2))
        return 0

    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_path = locks_dir / f"{args.session_id}.lock"
    with lock_path.open("w", encoding="utf-8") as lf:
        try:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"claude-wake: another wake already holds lock on {args.session_id}", file=sys.stderr)
            return 5
        started = time.time()
        proc = subprocess.run(cmd, cwd=args.cwd, capture_output=True, text=True, timeout=args.timeout)
        elapsed = round(time.time() - started, 2)
        receipt = {
            "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "session_id": args.session_id,
            "from": args.sender,
            "cwd": args.cwd,
            "rc": proc.returncode,
            "elapsed_s": elapsed,
        }
        state_dir.mkdir(parents=True, exist_ok=True)
        with log_file.open("a", encoding="utf-8") as log:
            log.write(json.dumps(receipt) + "\n")
        print(json.dumps(receipt))
        return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())

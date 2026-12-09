#!/usr/bin/env python3
"""claude-inject: send a wakeable teammate note to a live Claude Code chat via agent-inbox.

Usage:
    claude-inject --list
    claude-inject "Chat name" --config /path/to/sender.credential.config.json < note.txt
    claude-inject <8-char-session-prefix> --config ... < note.txt

Sends urgent (`wakeable: true`) mail through agent-inbox as your own identity so the
target chat receives it as a teammate note (never as operator approval) and replies back
through the inbox.

Off switch: touch <state_dir>/claude-inject.off
Receipts (no bodies): <state_dir>/claude-inject.jsonl
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from typing import Any
import uuid

from ..inbox.client import InboxClient

DEFAULT_STATE_DIR = Path("~/.local/state/agent-inbox").expanduser()


def live_claude_sessions(claude_dir: Path, parent_actor: str = "claude-desktop") -> list[dict[str, Any]]:
    """Discover currently running Claude Code desktop/CLI sessions with live PIDs."""
    sessions_dir = claude_dir / "sessions"
    if not sessions_dir.is_dir():
        return []
    found: list[dict[str, Any]] = []
    for path in sorted(sessions_dir.glob("*.json")):
        try:
            session = json.loads(path.read_text(encoding="utf-8"))
            os.kill(int(session["pid"]), 0)
        except (OSError, ValueError, KeyError, TypeError):
            continue
        sid = str(session.get("sessionId") or "").strip()
        if not sid:
            continue
        address = "session-" + hashlib.sha256(f"{parent_actor}:claude-code:{sid}".encode()).hexdigest()[:32]
        found.append(
            {
                "session": sid,
                "name": str(session.get("name") or ""),
                "entrypoint": str(session.get("entrypoint") or ""),
                "pid": int(session["pid"]),
                "address": address,
            }
        )
    return found


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="claude-inject", description="Send a wakeable inbox note to a live Claude Code session.")
    ap.add_argument("chat", nargs="?", help="Chat name or 8+ character session ID prefix")
    ap.add_argument("--list", action="store_true", help="List live Claude Code sessions")
    ap.add_argument("--config", help="Sender's agent-inbox client config JSON")
    ap.add_argument("--claude-dir", default=os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude")))
    ap.add_argument("--parent-actor", default="claude-desktop", help="Parent actor namespace used for session address hashing")
    ap.add_argument("--target", help="Explicit agent-inbox recipient (e.g. role:job-...) instead of hashed session address")
    ap.add_argument("--kind", default="information", choices=["information", "request", "result"])
    ap.add_argument("--subject")
    ap.add_argument("--state-dir", default=os.environ.get("INBOX_STATE_DIR", str(DEFAULT_STATE_DIR)))
    args = ap.parse_args(argv)

    state_dir = Path(args.state_dir).expanduser()
    off_file = state_dir / "claude-inject.off"
    log_file = state_dir / "claude-inject.jsonl"

    chats = live_claude_sessions(Path(args.claude_dir).expanduser(), parent_actor=args.parent_actor)
    if args.list:
        for c in chats:
            print(f"{c['session'][:8]}  {c['address']}  pid={c['pid']}  {c['name']}")
        return 0
    if off_file.exists():
        print(f"claude-inject: switched off ({off_file} exists)", file=sys.stderr)
        return 2
    if not args.config:
        ap.error("--config is required to send")

    recipient = args.target
    chat_meta: dict[str, Any] = {"session": "explicit", "name": args.target or ""}
    if not recipient:
        if not args.chat:
            ap.error("name a chat (or pass --target role:...) or use --list")
        want = args.chat.strip()
        matches = [
            c
            for c in chats
            if c["name"].casefold() == want.casefold() or (len(want) >= 8 and c["session"].startswith(want.lower()))
        ]
        if len(matches) != 1:
            for c in matches:
                print(f"  {c['session'][:8]}  {c['name']}", file=sys.stderr)
            print(f"claude-inject: {len(matches)} live chats match {want!r}; use --list and a session prefix", file=sys.stderr)
            return 1
        chat_meta = matches[0]
        recipient = chat_meta["address"]

    text = sys.stdin.read().strip()
    if not text:
        print("claude-inject: note body comes on stdin and was empty", file=sys.stderr)
        return 1

    client = InboxClient.from_config(args.config)
    sender = str(client.config.get("agent_id") or Path(args.config).stem)
    result = client.call(
        "messages.send",
        {
            "to": [recipient],
            "kind": args.kind,
            "scope": "/",
            "wakeable": True,
            "subject": args.subject or f"Teammate note via claude-inject from {sender}",
            "body": text,
        },
        request_id="claude-inject-" + uuid.uuid4().hex[:16],
    )
    msg = result.get("message", result)
    states = sorted({d.get("state") for d in msg.get("deliveries", []) if isinstance(d, dict)} - {None})
    receipt = {
        "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "sender": sender,
        "chat": str(chat_meta["session"])[:8],
        "name": chat_meta["name"],
        "address": recipient,
        "message_id": msg.get("id"),
        "kind": args.kind,
        "delivery": states,
    }
    state_dir.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(receipt) + "\n")
    print(json.dumps(receipt))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

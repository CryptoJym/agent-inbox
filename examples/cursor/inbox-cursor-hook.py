#!/usr/bin/env python3
"""Fail-open Cursor hook: surfaces pending agent-inbox metadata as additional_context.

Any error prints `{}` and exits 0 so an unreachable inbox never blocks an editor turn.
Set `INBOX_CLIENT_CONFIG` to your enrolled Cursor agent credential config JSON.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys

try:
    from agent_inbox.inbox.client import InboxClient
except ImportError:
    print("{}")
    raise SystemExit(0)

MAX_CONTEXT_BYTES = 16_384


def main() -> int:
    cfg_path = os.environ.get("INBOX_CLIENT_CONFIG", "")
    if not cfg_path or not Path(cfg_path).expanduser().is_file():
        print("{}")
        return 0
    try:
        client = InboxClient.from_config(cfg_path, timeout=3.0)
        res = client.call("messages.list", {"view": "pending_metadata", "limit": 10})
        msgs = res.get("messages") or []
        if not msgs:
            print("{}")
            return 0
        lines = ["Pending agent-inbox messages (read via messages.get, then ack via messages.ack):"]
        for m in msgs:
            lines.append(f"- {m.get('id')} [{m.get('kind')}] from {m.get('from')}: {m.get('subject')}")
        text = "\n".join(lines)[:MAX_CONTEXT_BYTES]
        print(json.dumps({"additional_context": text}))
    except Exception:
        print("{}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

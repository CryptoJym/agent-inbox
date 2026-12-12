#!/usr/bin/env python3
"""Return pending IDs for an editor hook, or a plain summary for UserPromptSubmit.

Set INBOX_CLIENT_CONFIG to the enrolled client's config. An unavailable server
or local setup leaves the host turn running. No message is polled or acknowledged.
"""

from __future__ import annotations

import json
import os
import sys


def summary() -> str:
    from agent_inbox.inbox.client import InboxClient

    client = InboxClient.from_config(os.environ["INBOX_CLIENT_CONFIG"], timeout=3.0)
    page = client.call(
        "messages.list",
        {"view": "pending_metadata", "compact": True, "reconcile": True, "limit": 6},
    )
    # Older servers can ignore compact mode. Never forward raw response data.
    if page.get("schema") != "inbox-pending/v1" or page.get("state") != "OK":
        return "Inbox status is unconfirmed. Check inbox_checkpoint on reconnect."
    count = int(page["counts"]["pending"])
    if count == 0:
        return ""
    ids = [str(row["id"]) for row in page["messages"][:6]]
    return (
        f"Inbox has {count} pending. First IDs are {', '.join(ids)}. "
        "Read with messages.get and reconcile=true. Check current ownership on delayed work. "
        "Acknowledge after incorporating each message."
    )


def main() -> int:
    try:
        text = summary()
    except Exception:
        text = ""
    if "--plain" in sys.argv[1:]:
        if text:
            print(text)
    else:
        print(json.dumps({"additional_context": text} if text else {}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

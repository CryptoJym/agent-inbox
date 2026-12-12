"""Read optional local procedure changes without sending documents to the log."""

from __future__ import annotations

import json
from pathlib import Path

from .client import ClientError, InboxClient
from .receipts import digest

NOTICE_LIMIT = 6


def _matches(scope: dict, client: InboxClient) -> bool:
    # No match on unrecognized audiences. Every named dimension must match.
    if not isinstance(scope, dict):
        raise ValueError("Invalid procedure scope")
    audience = {
        "agents": client.config.get("agent_id"),
        "runtimes": client.config.get("runtime"),
        "machines": client.config.get("machine"),
    }
    criteria = scope.keys() - {"global"}
    if not criteria:
        return scope.get("global") is True
    for field in criteria:
        terms = scope[field]
        if field not in audience:
            return False
        if not isinstance(terms, list) or not all(isinstance(term, str) for term in terms):
            raise ValueError("Invalid audience")
        if audience[field] not in terms:
            return False
    return True


class ProcedureWatch:
    """Per-connection cursors live only for this stdio process."""

    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser()
        self.seen: dict[InboxClient, dict[str, str]] = {}
        self.unavailable: set[InboxClient] = set()

    def _read(self, client: InboxClient) -> tuple[str, dict]:
        try:
            packet = json.loads(self.path.read_bytes())
            document = packet["document"]
            checksum = digest(document)
            if (
                packet["schema"] != "scoped-instruction-publication/v1"
                or checksum != packet["document_sha256"]
                or not isinstance(document["rulings"], list)
            ):
                raise ValueError("Invalid procedure document")
            selected = {}
            active = set()
            for row in document["rulings"]:
                if row["status"] != "active":
                    continue
                key = row["id"]
                if not isinstance(key, str) or not key or key in active:
                    raise ValueError("Missing or duplicate procedure ID")
                active.add(key)
                instruction = row["instruction"]
                if _matches(instruction["scope"], client):
                    if not isinstance(instruction["text"], str):
                        raise ValueError("Invalid procedure text")
                    selected[key] = instruction
            return checksum, selected
        except (OSError, TypeError, ValueError, KeyError, RecursionError) as error:
            raise ClientError(
                "procedures_unavailable", "Cannot verify the local procedure publication"
            ) from error

    def get(self, client: InboxClient, key: str) -> dict:
        checksum, rows = self._read(client)
        if not isinstance(key, str) or key not in rows:
            raise ClientError("not_found", "No active procedure for this connection with that ID")
        return {
            "id": key,
            "text": rows[key]["text"],
            "scope": rows[key]["scope"],
            "document_sha256": checksum,
            "source": "local_publication",
        }

    def changes(self, client: InboxClient) -> dict | None:
        try:
            checksum, rows = self._read(client)
        except ClientError:
            self.unavailable.add(client)
            return {"state": "unavailable"}
        current = {key: digest(value) for key, value in rows.items()}
        before = self.seen.get(client, {})
        changed = sorted(key for key in before.keys() | current.keys() if before.get(key) != current.get(key))
        recovered = client in self.unavailable
        self.unavailable.discard(client)
        if not changed and not recovered and client in self.seen:
            return None
        state = "recovered" if recovered else "changed" if client in self.seen else "initial"
        shown = changed[:NOTICE_LIMIT]
        # Advance only the IDs in this notice. Changes after a failed read and
        # batches larger than one notice are still visible on the next call.
        checkpoint = dict(before)
        for key in shown:
            if key in current:
                checkpoint[key] = current[key]
            else:
                checkpoint.pop(key, None)
        self.seen[client] = checkpoint
        return {
            "state": state,
            "document_sha256": checksum,
            "verification": "checksum_only",
            "updated": [key for key in shown if key in current],
            "no_longer_active": [key for key in shown if key not in current],
            "remaining": len(changed) - len(shown),
            "fetch_tool": "inbox_procedure",
        }

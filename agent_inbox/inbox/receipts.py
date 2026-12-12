"""Immutable request identities and readback checks for the event log."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any

from .errors import HubError


def digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Request:
    actor: str
    operation: str
    request_id: str | None
    params_hash: str

    @property
    def key(self) -> str:
        # Hash a tuple because ':' is legal in both actor and request names.
        return digest([self.actor, self.request_id])

    def marker(self) -> dict[str, str]:
        return {"key": self.key, "operation": self.operation, "params_hash": self.params_hash}

    def check(self, marker: dict[str, str]) -> None:
        if marker != self.marker():
            raise HubError("request_conflict", "request_id already used for different content", 409)


def event_data(event: dict[str, Any]) -> dict[str, Any] | None:
    data = event.get("data")
    if not isinstance(data, dict):
        try:
            data = json.loads(event.get("body") or "null")
        except (TypeError, ValueError):
            return None
    return data if isinstance(data, dict) else None


def check_duplicate(kind: str, proposed: dict, committed: dict) -> None:
    """A natural resource key (e.g. assignment version) can have a different winner."""
    stored = committed.get("_request")
    incoming = proposed.get("_request")
    if stored and incoming and stored["key"] == incoming["key"]:
        if stored != incoming:
            raise HubError("request_conflict", "request_id already used for different content", 409)
        return
    if kind == "inbox.assignment":
        raise HubError("version_conflict", "Another writer committed this assignment version", 409)

    # Events written before request fingerprints were introduced. Compare all
    # reproducible fields, including actor and destination, before returning an ID.
    generated = {
        "inbox.message": {"message_id", "created_at"},
        "inbox.discovery": {"id", "created_at"},
        "inbox.ack": {"acked_at"},
        "inbox.agent": {"ts"},
        "inbox.grant": {"created_at", "revoked_at"},
        "inbox.role": {"updated_at"},
    }[kind]

    def intent(row: dict) -> dict:
        result = {k: v for k, v in row.items() if k not in generated and k != "_request"}
        if kind == "inbox.message":
            routes = result.pop("role_routing", {}).get("area_routes", [])
            result["routes"] = [{k: v for k, v in r.items() if k != "routed_at"} for r in routes]
        if kind == "inbox.grant":
            result.setdefault("delegable", False)
            result.setdefault("parent_grant_id", None)
            result.setdefault("expires_at", None)
        return result

    if intent(proposed) != intent(committed):
        raise HubError("request_conflict", "The committed event has different content", 409)

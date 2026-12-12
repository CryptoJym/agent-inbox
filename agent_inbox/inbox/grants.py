"""Reconstruct grant provenance from the shared log and optional migration records.

The facade's transport still uses its own bearer authentication. Provenance
explains an instruction on a trusted spine. It does not confer work ownership.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path

from .errors import HubError

MAX_CHAIN = 32


def contains(scope: str, target: str) -> bool:
    """Compare complete path segments. /a and /aa do not overlap."""
    for path in (scope, target):
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or "//" in path
            or any(part in (".", "..") for part in path.split("/"))
        ):
            return False
    return (target.rstrip("/") + "/").startswith(scope.rstrip("/") + "/")


def _allows(actions: list[str], action: str) -> bool:
    return any(a in ("*", action) or (a.endswith(".*") and action.startswith(a[:-1])) for a in actions)


def _expiration(row: dict) -> datetime:
    value = row.get("expires_at")
    if value is None:
        return datetime.max.replace(tzinfo=timezone.utc)
    when = datetime.fromisoformat(value)
    if when.tzinfo is None:
        raise ValueError("Missing timezone")
    return when


class GrantEvidence:
    def __init__(self, owner: str, state_dir: Path | None):
        self.owner = owner
        self.by_id: dict[str, dict] = {}
        self.by_grantee: dict[str, set[str]] = defaultdict(set)
        self.seed = None
        path = state_dir / "grants_seed.json" if state_dir else None
        if path and path.is_file():
            archive = json.loads(path.read_bytes())
            if archive.get("schema") != "agent-inbox-grants-seed/v1" or archive.get("owner_actor") != owner:
                raise ValueError("Grant archive does not match this installation")
            self.seed = archive["seed_grant_id"]
            for row in archive["grants"]:
                key = row.get("grant_id") or row.get("id")
                if not key or key in self.by_id:
                    raise ValueError("Missing or duplicate archived grant ID")
                self.record(dict(row, grant_id=key))
            if not self.seed or self.seed not in self.by_id:
                raise ValueError("Grant archive has no recorded root")
        self.archived_ids = frozenset(self.by_id)

    def archived_receipt(self, payload: dict) -> dict:
        saved = self.by_id[payload["grant_id"]]
        fields = ("issuer", "grantee", "scope", "actions", "delegable", "parent_grant_id", "expires_at")
        if any(saved.get(k) != payload.get(k) for k in fields):
            raise HubError("request_conflict", "Grant ID has different archived content", 409)
        return {"grant": dict(saved), "hub_seq": None, "deduped": True, "source": "archive"}

    def record(self, row: dict) -> None:
        gid = row["grant_id"]
        if gid in self.by_id:
            if row.get("revoked_at"):
                self.by_id[gid] = dict(self.by_id[gid], revoked_at=row["revoked_at"])
            return
        self.by_id[gid] = row
        if isinstance(row.get("grantee"), str):
            self.by_grantee[row["grantee"]].add(gid)

    def _chain(self, key: str, now: datetime) -> list[dict]:
        chain = []
        seen = set()
        for _ in range(MAX_CHAIN):
            row = self.by_id.get(key)
            if not row or key in seen or row.get("revoked_at"):
                return []
            seen.add(key)
            actions = row.get("actions")
            if (
                not isinstance(actions, list)
                or not actions
                or not all(isinstance(a, str) and a for a in actions)
                or not contains("/", row.get("scope"))
                or _expiration(row) <= now
            ):
                return []
            if chain:
                child = chain[-1]
                if (
                    row.get("grantee") != child["issuer"]
                    or row.get("delegable") is not True
                    or not contains(row["scope"], child["scope"])
                    or not all(_allows(actions, a) for a in child["actions"])
                    or _expiration(row) < _expiration(child)
                ):
                    return []
            chain.append(row)
            if row.get("parent_grant_id") is None:
                if row.get("issuer") != self.owner:
                    return []
                if self.seed and (
                    key != self.seed
                    or row.get("grantee") != self.owner
                    or row["scope"] != "/"
                    or actions != ["*"]
                    or row.get("delegable") is not True
                ):
                    return []
                return list(reversed(chain))
            key = row["parent_grant_id"]
        return []

    def matching(self, actor: str, action: str, scope: str) -> list[dict]:
        evidence = []
        now = datetime.now(timezone.utc)
        for key in sorted(self.by_grantee.get(actor, ())):
            try:
                chain = self._chain(key, now)
            except (KeyError, TypeError, ValueError):
                continue
            if not chain:
                continue
            row = chain[-1]
            if contains(row["scope"], scope) and _allows(row["actions"], action):
                evidence.append({"grant_id": key, "chain": chain})
        return evidence

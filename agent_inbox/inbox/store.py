"""Thin agent-inbox facade backed by M* hubd (hub.db + /events).

Replaces monolithic polling SQLite mailboxes with an in-memory projection hydrated from
hubd's append-only hash-chained event log and kept hot via zero-token HTTP long-poll.

Built-in refinements from multi-agent production:
- Stable role mailboxes for known single destinations. An explicit session
  address stays exact when no unique enabled role exists.
- Area routing (`area_routes.json`): new requests/notes to a shared lease role whose
  subject or scope names a configured area route directly to that area's single-reader
  job address (`role:job-<slug>`), with a file off-switch (`area-routes.off`).
- Lease-role refusal (`409 shared_role_needs_reader`): a new request or instruction from
  a chat session (`session-*`) to a shared lease role with no area match is refused at
  send time, returning the closest single-reader addresses by name overlap (unless
  `any_holder: true` or `shared-role-refusal.off` is set).
- Transport vs. work custody: acknowledging mail delivered via a shared lease role marks
  `work_acceptance: "passed_on"` (a receipt handed on, not work accepted).
- Idempotent mutations: `request_id` maps to `hubd` `dedup_key` and rejects mismatched
  payload reuse with `409 request_conflict`.
"""

from __future__ import annotations

from collections import OrderedDict
import datetime as dt
import copy
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request
import uuid

from .errors import HubError
from .grants import GrantEvidence
from .receipts import Request, check_duplicate, digest, event_data

DEFAULT_HUBD_URL = "http://127.0.0.1:7701"
DEFAULT_ROLES_FILE = "role_mailboxes.json"
DEFAULT_AREA_ROUTES_FILE = "area_routes.json"
JOB_PREFIX = "role:job-"
MAX_RECEIPT_CACHE = 2048


def _iso_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _version(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)) or not str(value).isascii() or not str(value).isdigit():
        raise HubError("invalid_input", "Expected a nonnegative integer version", 400)
    return int(value)


def closest_by_name(addresses: list[str], text: str) -> list[str]:
    """Return single-reader role addresses where >=50% of the address's words appear in text."""
    said = set(re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).split())
    stop_words = {"job", "s", "the", "and", "to", "of", "a"}
    words = {
        a: set(a.split(":", 1)[1].split("-")) - stop_words
        for a in addresses
        if ":" in a
    }
    share = {a: (len(ws & said) / len(ws) if ws else 0.0) for a, ws in words.items()}
    ranked = sorted(addresses, key=lambda a: (-share.get(a, 0.0), -len(words.get(a, set()) & said), a))
    return [a for a in ranked if share.get(a, 0.0) >= 0.5][:5]


def named_area(text: str, routes: list[tuple[str, str]]) -> tuple[str, str] | None:
    """Return the first `(area, address)` whose area matches a whole word or path segment."""
    low = re.sub(r"\s+", "-", (text or "").lower())
    for area, address in routes:
        if re.search(r"(?<![a-z0-9])" + re.escape(area) + r"(?![a-z0-9])", low):
            return area, address
    return None


class HubdFacadeStore:
    """Thin agent-inbox Store hydrated from and persisted to `hubd`."""

    _OPERATIONS = frozenset(
        {
            "agents.register",
            "agents.list",
            "agents.heartbeat",
            "messages.send",
            "messages.poll",
            "messages.ack",
            "messages.list",
            "messages.get",
            "messages.authority_snapshot",
            "discoveries.publish",
            "discoveries.search",
            "grants.issue",
            "grants.revoke",
            "grants.list",
            "grants.get",
            "assignments.assign",
            "assignments.reassign",
            "assignments.release",
            "assignments.list",
            "assignments.get",
            "roles.checkpoint",
            "roles.list",
            "roles.get",
            "roles.attach",
            "roles.release",
            "roles.configure",
            "owner.snapshot",
            "authorize",
        }
    )

    _MUTATIONS = frozenset(
        {
            "agents.register",
            "agents.heartbeat",
            "messages.send",
            "messages.poll",
            "messages.ack",
            "discoveries.publish",
            "grants.issue",
            "grants.revoke",
            "assignments.assign",
            "assignments.reassign",
            "assignments.release",
            "roles.configure",
            "roles.attach",
            "roles.release",
        }
    )

    def __init__(
        self,
        *,
        hubd_url: str | None = None,
        state_dir: str | os.PathLike[str] | None = None,
        owner_actor: str = "owner",
        timeout: float = 5.0,
        start_tail: bool = True,
    ) -> None:
        self.hubd_url = (hubd_url or os.environ.get("INBOX_HUBD_URL") or DEFAULT_HUBD_URL).rstrip("/")
        self.state_dir = Path(state_dir).expanduser() if state_dir is not None else None
        self.owner_actor = owner_actor
        self.timeout = float(timeout)

        self._lock = threading.RLock()
        self._closed = False
        self._stop_evt = threading.Event()
        self._hub_token: str | None = None
        self._hub_sid: str | None = None
        self._cursor: int = 0
        self._observed_head = 0
        self._last_read = 0.0
        self._read_failure: str | None = None
        self._instruction_ids: list[str] = []
        self._result_ids: dict[str, list[str]] = {}
        # A log pointer per request survives eviction of the bounded response cache.
        self._request_index: dict[str, tuple[int, str]] = {}
        self._legacy_keys: dict[str, str] = {}

        self._roles: dict[str, dict[str, Any]] = {}
        self._actor_to_roles: dict[str, set[str]] = {}
        self._short_to_role: dict[str, str] = {}
        self._agents: dict[str, dict[str, Any]] = {}
        self._messages: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._deliveries: dict[tuple[str, str], dict[str, Any]] = {}
        self._discoveries: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._assignments: dict[str, dict[str, Any]] = {}
        self._evidence = GrantEvidence(owner_actor, self.state_dir)
        self._grants = self._evidence.by_id
        self._receipts: OrderedDict[str, tuple[Request, dict[str, Any]]] = OrderedDict()

        self._load_roles_seed()
        self._sync_from_hub()
        self._tail_thread: threading.Thread | None = None
        if start_tail:
            self._tail_thread = threading.Thread(
                target=self._tail_events_loop,
                name="inbox-hubd-tail",
                daemon=True,
            )
            self._tail_thread.start()

    # ---- Role & routing helpers -----------------------------------------

    def _index_role(self, row: dict[str, Any]) -> None:
        addr = str(row.get("address") or "").strip()
        if not addr:
            return
        entry = {
            "address": addr,
            "runtime": str(row.get("runtime") or "any"),
            "enabled": bool(row.get("enabled", True)),
            "actors": [str(a).strip() for a in (row.get("actors") or []) if str(a).strip()],
            "parents": [str(a).strip() for a in (row.get("parents") or []) if str(a).strip()],
            "holder": row.get("holder"),
            "description": str(row.get("description") or ""),
        }
        self._roles[addr] = entry
        if not entry["enabled"]:
            return
        if addr.startswith("role:"):
            short = addr[5:].strip().lower()
            if short:
                self._short_to_role[short] = addr
        for actor_id in entry["actors"] + entry["parents"]:
            self._actor_to_roles.setdefault(actor_id, set()).add(addr)

    def _rebuild_role_indexes(self) -> None:
        self._actor_to_roles.clear()
        self._short_to_role.clear()
        for addr, entry in list(self._roles.items()):
            if not entry["enabled"]:
                continue
            if addr.startswith("role:"):
                short = addr[5:].strip().lower()
                if short:
                    self._short_to_role[short] = addr
            for actor_id in list(entry.get("actors") or []) + list(entry.get("parents") or []):
                self._actor_to_roles.setdefault(actor_id, set()).add(addr)

    def _load_roles_seed(self) -> None:
        if self.state_dir is None:
            return
        path = self.state_dir / DEFAULT_ROLES_FILE
        if not path.is_file():
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        for row in data.get("roles") or []:
            if isinstance(row, dict):
                self._index_role(row)
        for ag in data.get("durable_agents") or []:
            if not isinstance(ag, dict):
                continue
            aid = str(ag.get("agent_id") or "").strip()
            if aid and not aid.startswith("session-"):
                self._agents[aid] = {
                    "agent_id": aid,
                    "runtime": str(ag.get("runtime") or "unknown"),
                    "machine": str(ag.get("machine") or "local"),
                    "display_name": str(ag.get("display_name") or aid),
                    "status": str(ag.get("status") or "active"),
                    "capabilities": list(ag.get("capabilities") or []),
                    "last_seen_at": _iso_now(),
                }

    def _is_lease_role(self, role: dict[str, Any]) -> bool:
        """A shared lease role has no explicit single-reader actors and is not a `role:job-*` address."""
        addr = str(role.get("address") or "")
        return not addr.startswith(JOB_PREFIX) and not list(role.get("actors") or [])

    def _load_area_routes(self) -> list[tuple[str, str]]:
        """Read `area_routes.json` on each send (no restart); disabled if `area-routes.off` exists."""
        if self.state_dir is None:
            return []
        if (self.state_dir / "area-routes.off").exists():
            return []
        path = self.state_dir / DEFAULT_AREA_ROUTES_FILE
        if not path.is_file():
            return []
        try:
            routes = json.loads(path.read_text(encoding="utf-8")).get("routes") or []
        except (OSError, ValueError):
            return []
        return [
            (str(r["area"]).strip().lower(), str(r["address"]).strip())
            for r in routes
            if isinstance(r, dict) and r.get("area") and r.get("address")
        ]

    def _apply_area_route(
        self,
        actor: str,
        recipients: list[str],
        kind: str,
        subject: str,
        scope: str,
        reply_to: str | None,
    ) -> tuple[list[str], list[dict[str, str]]]:
        """Move requests/notes sent to a shared lease role to the named area's job address."""
        if kind not in ("request", "information") or reply_to is not None:
            return recipients, []
        routes = self._load_area_routes()
        found = named_area(f"{subject} {scope}", routes) if routes else None
        if not found:
            return recipients, []
        area, target_addr = found
        job = self._roles.get(target_addr)
        job_actors = list(job.get("actors") or []) if job else []
        if (
            job is None
            or not job.get("enabled", True)
            or target_addr in recipients
            or actor in job_actors
            or any(a in recipients for a in job_actors)
        ):
            return recipients, []
        out: list[str] = []
        moves: list[dict[str, str]] = []
        for rcpt in recipients:
            role = self._roles.get(rcpt) if rcpt.startswith("role:") else None
            if role is not None and role.get("enabled", True) and self._is_lease_role(role) and not moves:
                moves.append({"requested": rcpt, "address": target_addr, "area": area, "routed_at": _iso_now()})
                out.append(target_addr)
            else:
                out.append(rcpt)
        return out, moves

    def _check_shared_role_refusal(
        self,
        actor: str,
        recipients: list[str],
        kind: str,
        subject: str,
        scope: str,
        reply_to: str | None,
        any_holder: bool,
    ) -> None:
        """Refuse new requests/instructions from a chat session to an ambiguous shared lease role."""
        if kind not in ("request", "instruction") or reply_to is not None or any_holder:
            return
        if not str(actor).startswith("session-"):
            return
        if self.state_dir is not None and (self.state_dir / "shared-role-refusal.off").exists():
            return
        shared = [
            self._roles[r]
            for r in recipients
            if r in self._roles and self._roles[r].get("enabled", True) and self._is_lease_role(self._roles[r])
        ]
        if not shared:
            return
        role = shared[0]
        name = role["address"]
        single = sorted(
            addr for addr, r in self._roles.items() if r.get("enabled", True) and not self._is_lease_role(r)
        )
        close = closest_by_name(single, f"{subject} {scope}")
        holder = role.get("holder") or "whichever session took a turn last"
        hint_close = f"Closest by name to your subject: {', '.join(close)}. " if close else ""
        hint_all = f"Single-reader addresses: {', '.join(single)}. " if single else ""
        message = (
            f"{name} is a shared lease role with no single reader (currently held by {holder}), "
            f"so a new {kind} there can land on an unrelated session. {hint_close}{hint_all}"
            f"Send to a specific role:job-* address, use to_current_owner with work_id, "
            f"or resend with any_holder: true if any holder will do."
        )
        if self.state_dir is not None:
            try:
                log_path = self.state_dir / "shared-role-refusals.jsonl"
                with log_path.open("a", encoding="utf-8") as f:
                    f.write(
                        json.dumps(
                            {
                                "at": _iso_now(),
                                "actor": actor,
                                "address": name,
                                "kind": kind,
                                "subject": " ".join(str(subject or "").split())[:120],
                                "closest": close,
                            }
                        )
                        + "\n"
                    )
            except OSError:
                pass
        raise HubError(
            "shared_role_needs_reader",
            message,
            409,
            details={"address": name, "closest": close, "single_reader_addresses": single},
        )

    def _canonical_recipient(self, target: str) -> str:
        """Preserve exact session IDs when there is no unique active role."""
        t = str(target or "").strip()
        if not t:
            raise HubError("invalid_input", "recipient cannot be empty", 400)
        if t.startswith("role:"):
            return t
        low = t.lower()
        if t.startswith("session-"):
            roles = self._actor_to_roles.get(t, set())
            return next(iter(roles)) if len(roles) == 1 else t
        if low in self._short_to_role and t not in self._agents:
            return self._short_to_role[low]
        return t

    def _identities_for(self, actor: str) -> set[str]:
        ids = {actor}
        ids.update(self._actor_to_roles.get(actor, ()))
        if actor.startswith(("role:", "session-")):
            return ids
        low = actor.lower()
        if low in self._short_to_role:
            ids.add(self._short_to_role[low])
        prefix = low.split("-", 1)[0]
        if prefix in self._short_to_role:
            ids.add(self._short_to_role[prefix])
        return ids

    # ---- hubd HTTP client -----------------------------------------------

    def _http_json(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        auth: bool = False,
        timeout: float | None = None,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{self.hubd_url}{path}"
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if auth:
            tok = self._ensure_token()
            headers["Authorization"] = f"Bearer {tok}"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8", errors="replace")
            finally:
                exc.close()
            try:
                parsed = json.loads(raw) if raw else {}
            except Exception:
                parsed = {"error": raw}
            return exc.code, parsed
        except Exception as exc:
            raise HubError("hub_unavailable", f"hubd unreachable at {self.hubd_url}: {exc}", 503) from exc

    def _ensure_token(self) -> str:
        with self._lock:
            if self._hub_token:
                return self._hub_token
        code, res = self._http_json(
            "POST",
            "/sessions",
            {"kind": "kernel", "unit": "agent-inbox-facade", "harness": "agent-inbox-facade"},
            auth=False,
        )
        if code not in (200, 201) or not res.get("token"):
            raise HubError("hub_auth_failed", f"failed to open hubd session: {res}", 503)
        with self._lock:
            self._hub_token = str(res["token"])
            self._hub_sid = str(res.get("sid") or "")
            return self._hub_token

    def _append_hub(
        self,
        kind: str,
        payload: dict[str, Any],
        *,
        dedup_key: str | None = None,
        ref: int | None = None,
        unless_key: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"kind": kind, "body": payload}
        if dedup_key:
            body["dedup_key"] = dedup_key
        if ref is not None:
            body["ref"] = ref
        if "_request" in payload:
            body["request_key"] = payload["_request"]["key"]
        if unless_key is not None:
            body["unless_key"] = unless_key
        code, res = self._http_json("POST", "/log", body, auth=True)
        if code == 403:
            with self._lock:
                self._hub_token = None
            code, res = self._http_json("POST", "/log", body, auth=True)
        if code == 409 and res.get("error") == "request_conflict":
            raise HubError("request_conflict", "request_id already used for another operation", 409)
        if code == 409 and res.get("error") == "version_conflict":
            self._sync_from_hub()
            raise HubError("version_conflict", "Assignment changed before send", 409)
        if code not in (200, 201):
            raise HubError("hub_write_failed", f"hubd /log failed ({code}): {res}", 503)
        if type(res.get("deduped")) is not bool or res["deduped"] != (code == 200):
            raise HubError("hub_unavailable", "Cannot confirm whether the event was new", 503)
        return res

    # ---- Event hydration & live tail ------------------------------------

    def _read_committed(self, seq: int, kind: str, key: str | None = None) -> dict[str, Any]:
        """Load exactly the row the writer confirmed, including after a lost response."""
        code, page = self._http_json("GET", f"/log?since={seq-1}&limit=1")
        entries = page.get("entries") or []
        row = entries[0] if code == 200 and len(entries) == 1 else {}
        data = event_data(row)
        if (not data or row.get("seq") != seq or row.get("kind") != kind
                or (key is not None and row.get("dedup_key") != key)):
            raise HubError("hub_unavailable", "Cannot confirm the committed log entry", 503)
        return data

    def _commit(
        self, request: Request, kind: str, payload: dict[str, Any],
        key: str, *, unless_key: str | None = None,
    ) -> dict[str, Any]:
        if request.request_id:
            payload = dict(payload, _request=request.marker())
        try:
            result = self._append_hub(kind, payload, dedup_key=key, unless_key=unless_key)
        except HubError as error:
            # An ambiguous write may have advanced the log. Refresh on retry
            # even if a long poll is still outstanding on this connection.
            if error.status >= 500:
                with self._lock:
                    self._read_failure = error.code
            raise
        seq = result.get("seq")
        if type(seq) is not int or seq < 1:
            raise HubError("hub_unavailable", "Missing commit sequence", 503)
        duplicate = result.get("deduped") is True
        if duplicate:
            original = self._read_committed(seq, kind, key)
        else:
            original = payload
        # An intervening write from another facade must be projected first.
        # Never advance the cursor over a gap or project a losing writer's proposal.
        with self._lock:
            if seq == self._cursor + 1:
                self._apply_event({"seq": seq, "kind": kind, "data": original, "dedup_key": key})
            behind = self._cursor < seq
        if behind:
            self._sync_from_hub()
        with self._lock:
            if self._cursor < seq:
                raise HubError("hub_unavailable", "Commit confirmed but log readback is incomplete", 503)
            if duplicate:
                check_duplicate(kind, payload, original)
            return self._write_reply(request.operation, original, seq, duplicate)

    def _write_reply(self, operation: str, record: dict, seq: int, duplicate: bool) -> dict:
        """Return the committed identity. Delivery state can advance after the write."""
        data = {k: v for k, v in record.items() if k != "_request"}
        out = {"hub_seq": seq, "deduped": duplicate}
        if operation == "messages.send":
            msg = self._message_view(data["message_id"])
            out.update(message=msg, deliveries=msg["deliveries"], routes=self._routing_view(msg["to"]))
            if msg.get("role_routing"):
                out["role_routing"] = msg["role_routing"]
        elif operation == "messages.ack":
            mid, recipient = data["message_id"], data["recipient"]
            delivery = dict(self._deliveries[(mid, recipient)])
            out.update(message_id=mid, recipient=recipient, delivery=delivery, state=delivery["state"])
        elif operation.startswith("assignments."):
            history = self._assignments[data["work_id"]]["history"][:data["version"]]
            out["assignment"] = dict(data, hub_seq=seq, history=history, history_count=len(history))
        elif operation == "discoveries.publish":
            out["discovery"] = dict(data, hub_seq=seq)
        elif operation.startswith("grants."):
            out["grant"] = dict(self._grants[data["grant_id"]])
        elif operation == "roles.configure":
            out["role"] = dict(data, lease_role=self._is_lease_role(data))
        elif operation in ("roles.attach", "roles.release"):
            out.update(ok=True, operation=operation, address=data["address"], holder=data.get("holder"))
        elif operation == "agents.register":
            out.update(agent=data, registered=True)
        return out

    def _replay(self, request: Request) -> dict | None:
        with self._lock:
            saved = self._request_index.get(request.key)
        if saved is None:
            return None
        seq, kind = saved
        data = self._read_committed(seq, kind)
        request.check(data.get("_request", {}))
        with self._lock:
            return self._write_reply(request.operation, data, seq, True)

    def _apply_event(self, ev: dict[str, Any]) -> None:
        seq = int(ev.get("seq") or 0)
        if seq <= self._cursor:
            return
        if seq != self._cursor + 1:
            raise HubError("incomplete_log", "Noncontiguous log page", 503)
        kind = str(ev.get("kind") or "")
        data = event_data(ev)
        if data is not None and kind in {
            "inbox.message", "inbox.ack", "inbox.discovery", "inbox.role", "inbox.assignment", "inbox.agent", "inbox.grant"
        }:
            marker = data.get("_request")
            self._fold(kind, {k: v for k, v in data.items() if k != "_request"}, seq)
            if isinstance(marker, dict) and isinstance(marker.get("key"), str):
                self._request_index.setdefault(marker["key"], (seq, kind))
            elif kind == "inbox.discovery" and str(ev.get("dedup_key", "")).startswith("inbox:disc:"):
                # The first release used an unscoped discovery key.
                request_id = ev["dedup_key"][len("inbox:disc:"):]
                self._legacy_keys[digest([data.get("author"), request_id])] = ev["dedup_key"]
            elif kind == "inbox.message" and data.get("request_id") and ev.get("dedup_key"):
                self._legacy_keys[digest([data.get("from"), data["request_id"]])] = ev["dedup_key"]
        self._cursor = seq
        self._observed_head = max(self._observed_head, seq)

    def _fold(self, kind: str, data: dict[str, Any], seq: int) -> None:
        if kind == "inbox.message":
            mid = str(data.get("message_id") or f"msg_{seq}")
            recipients = [str(r) for r in (data.get("to") or []) if r]
            msg = {
                "id": mid,
                "message_id": mid,
                "hub_seq": seq,
                "from": str(data.get("from") or "unknown"),
                "sender": str(data.get("from") or "unknown"),
                "to": recipients,
                "kind": str(data.get("kind") or "information"),
                "subject": str(data.get("subject") or ""),
                "body": str(data.get("body") or ""),
                "scope": str(data.get("scope") or "/"),
                "work_id": data.get("work_id"),
                "reply_to": data.get("reply_to"),
                "artifacts": list(data.get("artifacts") or []),
                "authority_grant_id": data.get("authority_grant_id"),
                "wakeable": bool(data.get("wakeable", False)),
                "quiet": bool(data.get("quiet", False)),
                "created_at": str(data.get("created_at") or _iso_now()),
                "role_routing": data.get("role_routing") or {},
            }
            parent = self._messages.get(str(msg.get("reply_to") or ""))
            if parent:
                msg["root_message_id"] = parent.get("root_message_id", parent["id"])
            if msg["kind"] == "request":
                msg["request_message_id"] = mid
            elif parent and parent.get("request_message_id"):
                request_mid = parent["request_message_id"]
                msg["request_message_id"] = request_mid
                if msg["kind"] == "result":
                    self._result_ids.setdefault(request_mid, []).append(mid)
            if msg["kind"] == "instruction":
                self._instruction_ids.append(mid)
            if data.get("routed_assignment_version") is not None:
                msg["routed_assignment_version"] = data["routed_assignment_version"]
            self._messages[mid] = msg
            for rcpt in recipients:
                key = (mid, rcpt)
                if key not in self._deliveries:
                    self._deliveries[key] = {
                        "message_id": mid,
                        "recipient": rcpt,
                        "state": "queued",
                        "attempts": 0,
                        "acknowledged_at": None,
                        "resolved_at": None,
                        "receipt_ref": None,
                        "work_outcome_ref": None,
                        "work_acceptance": "not_asserted",
                        "hub_seq": seq,
                    }
        elif kind == "inbox.ack":
            mid = str(data.get("message_id") or "")
            rcpt = str(data.get("recipient") or "")
            actor = str(data.get("actor") or "")
            state = str(data.get("state") or "acknowledged")
            if state not in ("acknowledged", "resolved"):
                state = "acknowledged"
            matched_keys = []
            if rcpt and (mid, rcpt) in self._deliveries:
                matched_keys.append((mid, rcpt))
            elif not rcpt:
                identities = self._identities_for(actor) if actor else set()
                for r in self._messages.get(mid, {}).get("to", []):
                    if r in identities:
                        matched_keys.append((mid, r))
            ts = str(data.get("acked_at") or _iso_now())
            for k in matched_keys:
                d = self._deliveries[k]
                if d["state"] == "resolved":
                    if data.get("work_outcome_ref") and state == "resolved":
                        d["work_outcome_ref"] = data["work_outcome_ref"]
                    if data.get("receipt_ref") and state == "resolved":
                        d["receipt_ref"] = data["receipt_ref"]
                    continue
                d["state"] = state
                d["acknowledged_at"] = d["acknowledged_at"] or ts
                if state == "resolved":
                    d["resolved_at"] = d["resolved_at"] or ts
                if data.get("receipt_ref"):
                    d["receipt_ref"] = data["receipt_ref"]
                if data.get("work_outcome_ref"):
                    d["work_outcome_ref"] = data["work_outcome_ref"]
                role = self._roles.get(k[1])
                if state == "acknowledged" and role is not None and self._is_lease_role(role):
                    d["work_acceptance"] = "passed_on"
                    d["work_acceptance_note"] = (
                        f"Acknowledged by the session holding shared lease role {k[1]}, not by a dedicated work owner."
                    )
                else:
                    d["work_acceptance"] = "not_asserted"
                    d.pop("work_acceptance_note", None)
        elif kind == "inbox.agent":
            aid = str(data.get("agent_id") or "").strip()
            if aid and not aid.startswith("session-"):
                prev = self._agents.get(aid, {})
                self._agents[aid] = {
                    "agent_id": aid,
                    "runtime": data.get("runtime") or prev.get("runtime") or "unknown",
                    "machine": data.get("machine") or prev.get("machine") or "local",
                    "display_name": data.get("display_name") or prev.get("display_name") or aid,
                    "status": data.get("status") or prev.get("status") or "active",
                    "capabilities": list(data.get("capabilities") or prev.get("capabilities") or []),
                    "last_seen_at": str(data.get("ts") or _iso_now()),
                }
        elif kind == "inbox.role":
            addr = str(data.get("address") or "").strip()
            if addr:
                self._index_role(data)
                self._rebuild_role_indexes()
        elif kind == "inbox.discovery":
            did = str(data.get("id") or f"disc_{seq}")
            self._discoveries[did] = dict(data, id=did, hub_seq=seq)
        elif kind == "inbox.assignment":
            wid = str(data.get("work_id") or "")
            if wid:
                prev = self._assignments.get(wid)
                hist = list(prev.get("history") or []) if prev else []
                hist.append(
                    {
                        "version": data.get("version"),
                        "assignee": data.get("assignee"),
                        "state": data.get("state"),
                        "updated_by": data.get("updated_by"),
                        "updated_at": data.get("updated_at"),
                    }
                )
                entry = dict(data, hub_seq=seq, history=hist, history_count=len(hist))
                self._assignments[wid] = entry
        elif kind == "inbox.grant":
            gid = str(data.get("grant_id") or f"grant_{seq}")
            self._evidence.record(dict(data, grant_id=gid, hub_seq=seq))

    def _consume(self, page: dict[str, Any], since: int, field: str) -> bool:
        head = page.get("head")
        entries = page.get(field)
        if type(head) is not int or head < since or not isinstance(entries, list):
            raise HubError("invalid_log", "Invalid log page", 503)
        with self._lock:
            for ev in entries:
                if ev.get("seq", 0) > head:
                    raise HubError("invalid_log", "Event beyond the advertised head", 503)
                self._apply_event(ev)
            if self._cursor <= since and self._cursor < head:
                raise HubError("incomplete_log", "Log page did not advance", 503)
            self._observed_head = max(self._observed_head, head)
            self._last_read = time.monotonic()
            self._read_failure = None
            return self._cursor >= head

    def _sync_from_hub(self) -> None:
        try:
            while True:
                with self._lock:
                    cur = self._cursor
                qs = urllib.parse.urlencode({"since": cur, "limit": 1000})
                code, page = self._http_json("GET", f"/log?{qs}", timeout=10.0)
                if code != 200:
                    raise HubError("log_read_failed", "Cannot read log", 503)
                if self._consume(page, cur, "entries"):
                    return
        except Exception as error:
            self._read_failure = getattr(error, "code", type(error).__name__)

    def _tail_events_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                with self._lock:
                    cur = self._cursor
                qs = urllib.parse.urlencode({"since": cur, "format": "json", "limit": "500", "timeout": "25"})
                code, page = self._http_json("GET", f"/events?{qs}", timeout=32.0)
                if code != 200:
                    raise HubError("event_read_failed", "Cannot read events", 503)
                if not self._consume(page, cur, "events"):
                    self._sync_from_hub()
            except Exception as error:
                self._read_failure = getattr(error, "code", type(error).__name__)
                if not self._stop_evt.wait(1.0):
                    self._sync_from_hub()

    def projection_status(self) -> dict[str, Any]:
        """Distinguish fresh, catching up and unknown from HTTP process health."""
        with self._lock:
            age = round(time.monotonic() - self._last_read, 2) if self._last_read else None
            state = "current"
            if self._read_failure or age is None or age > 65:
                state = "unconfirmed"
            elif self._cursor < self._observed_head:
                state = "catching_up"
            return {
                "state": state, "cursor_seq": self._cursor, "observed_head": self._observed_head,
                "last_read_seconds_ago": age, "last_error": self._read_failure,
                "delivery_mode": "durable_ack", "lease_supported": False, "protocol": "inbox-handoff/v2",
            }

    def close(self) -> None:
        self._closed = True
        self._stop_evt.set()

    def _routing_view(self, targets: list[str]) -> list[dict[str, Any]]:
        routes = []
        for target in targets:
            if target.startswith("role:"):
                role = self._roles.get(target)
                via = "role" if role and role.get("enabled", True) else "unconfirmed_role"
            else:
                via = "session" if target.startswith("session-") else "direct"
            routes.append({"recipient": target, "via": via})
        return routes

    def _pending_metadata(self, actor: str, identities: set[str], limit: int, offset: int, params: dict[str, Any]) -> dict[str, Any]:
        """Read-only digest for the native active checkpoint. Limit changes the display only."""
        with self._lock:
            items = {}
            for (mid, recipient), d in self._deliveries.items():
                if recipient not in identities or d["state"] not in ("queued", "leased"):
                    continue
                if mid in items:
                    items[mid]["deliveries"].append(dict(d))
                    continue
                msg = self._messages[mid]
                if any(params.get(k) and params[k] != msg.get(k) for k in ("scope", "work_id")):
                    continue
                items[mid] = {"id": mid, "kind": msg["kind"], "created_at": msg["created_at"],
                              "effective_state": "queued", "attempts": d["attempts"], "lease_until": None,
                              "wakeable": msg["wakeable"], "quiet": msg["quiet"],
                              "from": msg["from"], "subject": msg["subject"], "scope": msg["scope"],
                              "work_id": msg.get("work_id"), "deliveries": [dict(d)]}
            rows = sorted(items.values(), key=lambda m: (m["created_at"], m["id"]))
            instructions = sum(m["kind"] == "instruction" for m in rows)
            counts = {"pending": len(rows), "ready": len(rows), "live_leases": 0,
                      "instructions": instructions, "ready_instructions": instructions, "unknown_leases": 0}
            status = self.projection_status()
            complete = status["state"] == "current"
            # A delivery attempt alone doesn't change what the reader needs to see.
            fingerprint = digest([
                (m["id"], m["kind"], [d["recipient"] for d in m["deliveries"]],
                 self._assignments.get(m["work_id"], {}).get("version"))
                for m in rows
            ])
            oldest = rows[0]["created_at"] if rows else None
            page = rows[offset:offset+limit]
            if params.get("compact"):
                fields = ("id", "kind", "created_at", "effective_state", "attempts", "wakeable", "quiet")
                page = [{key: row[key] for key in fields} for row in page]
            next_offset = offset+len(page) if offset+len(page) < len(rows) else None
            return {"schema": "inbox-pending/v1", "recipient": actor, "generated_at": _iso_now(),
                    "read_only": True, "authority_semantics": "metadata_only_native_reconciliation_required",
                    "state": "OK" if complete else "PARTIAL", "reason": None if complete else status["state"],
                    "counts": counts if complete else None, "counts_lower_bound": counts,
                    "digest": fingerprint if complete else None, "oldest_pending_at": oldest, "oldest_ready_at": oldest,
                    "messages": page, "count": len(page), "next_offset": next_offset,
                    "coverage": {"complete": complete, "returned": len(page), "offset": offset,
                                 "scanned_pending": len(rows), "ids_truncated": next_offset is not None or offset > 0},
                    "page": {"limit": limit, "next_cursor": str(next_offset) if next_offset is not None else None},
                    "projection": status}

    def _later_instructions(self, m: dict[str, Any], identities: set[str]) -> tuple[list[dict[str, Any]], bool]:
        """Later notices are references for the actual reader. They do not change ownership."""
        out = []
        scope = str(m.get("scope") or "/").rstrip("/")
        for key in reversed(self._instruction_ids):
            other = self._messages[key]
            if other["hub_seq"] <= m["hub_seq"]:
                break
            if m.get("work_id") and other.get("work_id") and m["work_id"] != other["work_id"]:
                continue
            peer = str(other.get("scope") or "/").rstrip("/")
            if not ((scope + "/").startswith(peer + "/") or (peer + "/").startswith(scope + "/")):
                continue
            dst = next((a for a in other["to"] if a in identities), None)
            if dst is None:
                continue
            if len(out) == 8:
                return out, True
            out.append({"message_id": key, "sender": other["sender"], "scope": other["scope"],
                        "work_id": other.get("work_id"), "created_at": other["created_at"],
                        "state": self._deliveries[(key, dst)]["state"],
                        "assignment_binding": False, "fetch_operation": "messages.get"})
        return out, False

    def _message_view(self, mid: str, identities: set[str] | None = None, *, include_later: bool = True) -> dict[str, Any]:
        msg = dict(self._messages[mid])
        msg["deliveries"] = [dict(self._deliveries[(mid, r)]) for r in dict.fromkeys(msg["to"])
                             if (mid, r) in self._deliveries]
        if not identities:
            return msg
        addressed = [d for d in msg["deliveries"] if d["recipient"] in identities]
        own = next((d for d in addressed if d["state"] == "queued"), addressed[0] if addressed else None)
        if own:
            msg["delivery"] = own
        if msg["kind"] == "instruction":
            # An instruction carries a reference. Recheck its lineage on each read.
            gid = msg.get("authority_grant_id")
            evidence = []
            if gid and self.projection_status()["state"] == "current":
                matches = self._evidence.matching(msg["sender"], "instructions.issue", msg["scope"])
                evidence = [m for m in matches if m["grant_id"] == gid]
            msg["authority"] = {"actor": msg["sender"], "scope": msg["scope"], "action": "instructions.issue",
                                "allowed": bool(evidence), "grant_ids": [gid] if evidence else [], "evidence": evidence}
        if msg.get("work_id"):
            a = self._assignments.get(str(msg["work_id"]))
            active = bool(a and a.get("state", "active") != "released" and a.get("assignee"))
            state = ("known" if active else "released" if a else "unknown")
            if self.projection_status()["state"] != "current":
                active, state = False, "unconfirmed"
            owner = {"state": state, "assignee": a.get("assignee") if active else None,
                     "assignment_version": a.get("version") if a else None}
            msg["current_owner"] = owner
            msg["current_assignment"] = {
                "work_id": msg["work_id"], "state": ("current" if active and owner["assignee"] in identities
                                                   else "ownership_changed" if active else state),
                "assignee": owner["assignee"], "version": owner["assignment_version"],
                "work_effect": "preserve_current", "fetch_operation": "assignments.list",
            }
        if own and include_later:
            refs, truncated = self._later_instructions(msg, identities)
            msg.update(later_instruction_refs=refs, later_instructions_truncated=truncated)
        # A result can link to an intermediate reply. Keep the original request as an independent key.
        if msg["kind"] == "request":
            related = self._result_ids.get(mid, ())
            msg["result_message_ids"] = list(related[-16:])
            msg["results_truncated"] = len(related) > 16
        return msg

    # ---- Store dispatch -------------------------------------------------

    def call(
        self,
        actor: str,
        operation: str,
        params: dict[str, Any],
        request_id: str | None = None,
    ) -> dict[str, Any]:
        if operation == "assignments.get":
            operation = "assignments.list"
        if not isinstance(actor, str) or not actor.strip():
            raise HubError("invalid_actor", "actor is required", 400)
        if actor.startswith("role:"):
            raise HubError("forbidden", "role addresses are mailboxes, not authentication principals", 403)
        if not isinstance(operation, str) or operation not in self._OPERATIONS:
            raise HubError("unknown_operation", f"unsupported operation: {operation}", 404)
        if not isinstance(params, dict):
            raise HubError("invalid_input", "params must be an object", 400)

        if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
            raise HubError("invalid_input", "request_id must be a nonempty string", 400)
        request = Request(actor, operation, request_id, digest(params))
        cacheable = operation in self._MUTATIONS and request_id is not None
        if cacheable:
            with self._lock:
                cached = self._receipts.get(request.key)
                if cached is not None:
                    previous, result = cached
                    request.check(previous.marker())
                    response = copy.deepcopy(result)
                    if "hub_seq" in response:
                        response["deduped"] = True
                    return response

        # Refresh before choosing a version or looking up a destination. Replay
        # comes first so a retry after a transfer still returns the original ID.
        ownership = operation in {"assignments.assign", "assignments.reassign", "assignments.release"} or (
            operation == "messages.send" and not params.get("to") and params.get("to_current_owner"))
        if (ownership or operation in {"messages.ack", "authorize"} or params.get("reconcile")
                or (operation == "messages.send" and params.get("kind") == "instruction")
                or self.projection_status()["state"] != "current"):
            self._sync_from_hub()
        if cacheable:
            replay = self._replay(request)
            if replay is not None:
                return copy.deepcopy(replay)
        if ownership and self.projection_status()["state"] != "current":
            raise HubError("hub_unavailable", "Current assignment is unconfirmed", 503)
        result = self._dispatch(request, params)
        if cacheable:
            with self._lock:
                self._receipts[request.key] = (request, copy.deepcopy(result))
                self._receipts.move_to_end(request.key)
                while len(self._receipts) > MAX_RECEIPT_CACHE:
                    self._receipts.popitem(last=False)
        return copy.deepcopy(result)

    def _authorization(self, actor: str, action: str, scope: str) -> dict[str, Any]:
        with self._lock:
            evidence = (self._evidence.matching(actor, action, scope)
                        if self.projection_status()["state"] == "current" else [])
        return {
            "allowed": True, "actor": actor, "action": action, "scope": scope, "via": "hubd-facade",
            "evidence": evidence, "grant_ids": [m["grant_id"] for m in evidence],
        }

    def _dispatch(self, request: Request, params: dict[str, Any]) -> dict[str, Any]:
        actor, operation, request_id = request.actor, request.operation, request.request_id
        if operation == "authorize":
            return self._authorization(actor, str(params.get("action") or "*"), str(params.get("scope") or "/"))

        if operation == "messages.send":
            if bool(params.get("wakeable")) and bool(params.get("quiet")):
                raise HubError("invalid_input", "quiet cannot be combined with wakeable", 400)
            for field in ("work_id", "reply_to", "authority_grant_id"):
                if params.get(field) is not None and not isinstance(params[field], str):
                    raise HubError("invalid_input", f"{field} must be a string", 400)
            raw_to = params.get("to")
            asgn = None
            if raw_to is None and params.get("to_current_owner") and params.get("work_id"):
                with self._lock:
                    asgn = self._assignments.get(str(params["work_id"]))
                if not asgn or not asgn.get("assignee") or asgn.get("state") == "released":
                    raise HubError("not_found", "active assignment not found for to_current_owner", 404)
                exp_v = params.get("expected_assignment_version")
                if exp_v is not None and _version(exp_v) != int(asgn.get("version") or 0):
                    raise HubError("version_conflict", "assignment version changed before send", 409)
                raw_to = [asgn["assignee"]]
            if isinstance(raw_to, str):
                raw_targets = [raw_to]
            elif isinstance(raw_to, list) and raw_to:
                if not all(isinstance(x, str) for x in raw_to):
                    raise HubError("invalid_input", "Recipients must be strings", 400)
                raw_targets = raw_to
            else:
                raise HubError("invalid_input", "messages.send requires 'to' or to_current_owner + work_id", 400)

            kind = str(params.get("kind") or "information")
            if kind not in ("information", "instruction", "request", "result"):
                raise HubError("invalid_input", f"unsupported message kind: {kind}", 400)
            subject = str(params.get("subject") or "")
            scope = str(params.get("scope") or "/")
            reply_to = params.get("reply_to")
            any_holder = bool(params.get("any_holder", False))

            with self._lock:
                if asgn is not None:
                    # The committed assignment is already canonical. A later change
                    # in aliases or a word in the subject must not change the owner.
                    routed_targets, area_moves = raw_targets, []
                else:
                    canonical_targets = list(dict.fromkeys(self._canonical_recipient(t) for t in raw_targets))
                    routed_targets, area_moves = self._apply_area_route(
                        actor, canonical_targets, kind, subject, scope, reply_to
                    )
                self._check_shared_role_refusal(
                    actor, routed_targets, kind, subject, scope, reply_to, any_holder
                )

            msg_id = f"msg_{uuid.uuid4().hex[:16]}"
            created_at = _iso_now()
            role_routing: dict[str, Any] = {}
            if area_moves:
                role_routing["area_routes"] = area_moves
            payload = {
                "message_id": msg_id,
                "from": actor,
                "to": routed_targets,
                "kind": kind,
                "subject": subject,
                "body": str(params.get("body") or ""),
                "scope": scope,
                "work_id": params.get("work_id"),
                "reply_to": reply_to,
                "artifacts": list(params.get("artifacts") or []),
                "authority_grant_id": params.get("authority_grant_id"),
                "wakeable": bool(params.get("wakeable", False)),
                "quiet": bool(params.get("quiet", False)),
                "created_at": created_at,
                "request_id": request_id,
                "role_routing": role_routing,
            }
            if kind == "instruction" and not payload["authority_grant_id"]:
                with self._lock:
                    evidence = self._evidence.matching(actor, "instructions.issue", scope)
                if evidence:
                    payload["authority_grant_id"] = evidence[0]["grant_id"]
            unless_key = None
            if asgn is not None:
                payload["routed_assignment_version"] = asgn["version"]
                unless_key = f"inbox:asgn:{asgn['work_id']}:v{asgn['version']+1}"
            # Keep the original key format for existing senders. Escape actor
            # separators so signed-in principals can use independent retry IDs.
            escaped_actor = actor.replace("%", "%25").replace(":", "%3A")
            key = f"inbox:req:{escaped_actor}:{request_id}" if request_id else f"inbox:msg:{msg_id}"
            key = self._legacy_keys.get(request.key, key)
            return self._commit(request, "inbox.message", payload, key, unless_key=unless_key)

        if operation == "messages.poll":
            limit = max(1, min(int(params.get("limit") or 50), 100))
            identities = self._identities_for(actor)
            out_msgs: list[dict[str, Any]] = []
            out_dels: list[dict[str, Any]] = []
            seen = set()
            with self._lock:
                for (mid, rcpt), d in self._deliveries.items():
                    if rcpt not in identities:
                        continue
                    if d["state"] not in ("queued", "leased"):
                        continue
                    if mid in seen:
                        continue
                    seen.add(mid)
                    d["attempts"] = int(d.get("attempts") or 0) + 1
                    out_msgs.append(self._message_view(mid, identities))
                    out_dels.append(dict(d))
                    if len(out_msgs) >= limit:
                        break
            return {
                "actor": actor,
                "identities": sorted(identities),
                "messages": out_msgs,
                "deliveries": out_dels,
                "pending_count": len(out_msgs),
                "delivery_mode": "durable_ack", "lease_supported": False,
                "projection": self.projection_status(),
                "offline": self.projection_status()["state"] != "current",
            }

        if operation == "messages.ack":
            mid = str(params.get("message_id") or "").strip()
            if not mid:
                raise HubError("invalid_input", "message_id is required", 400)
            if self.projection_status()["state"] != "current":
                raise HubError("hub_unavailable", "Delivery state is unconfirmed", 503)
            state = str(params.get("state") or "acknowledged")
            if state not in ("acknowledged", "resolved"):
                raise HubError("invalid_input", "state must be acknowledged or resolved", 400)
            identities = self._identities_for(actor)
            with self._lock:
                targets = self._messages.get(mid, {}).get("to", [])
                recipient = params.get("recipient")
                own = [r for r in targets if r in identities]
                if not own:
                    # Support pass-on receipts for a shared, explicitly addressed mailbox.
                    own = [r for r in targets if r in self._roles and self._is_lease_role(self._roles[r])]
                if recipient is not None:
                    own = [r for r in own if r == recipient]
                if not own:
                    raise HubError("not_found", "No matching delivery", 404)
                matched_rcpt = next((r for r in own if self._deliveries[(mid,r)]["state"] == "queued"), own[0])
            acked_at = _iso_now()
            ack_payload = {
                "message_id": mid,
                "actor": actor,
                "recipient": matched_rcpt,
                "state": state,
                "receipt_ref": params.get("receipt_ref"),
                "work_outcome_ref": params.get("work_outcome_ref"),
                "acked_at": acked_at,
            }
            key = "inbox:ack:" + digest([actor, mid, matched_rcpt, state, params.get("receipt_ref"), params.get("work_outcome_ref")])
            return self._commit(request, "inbox.ack", ack_payload, key)

        if operation == "messages.get":
            mid = str(params.get("message_id") or "").strip()
            with self._lock:
                missing = mid not in self._messages
            if missing and not params.get("reconcile"):
                self._sync_from_hub()
            with self._lock:
                identities = self._identities_for(actor)
                if mid not in self._messages:
                    raise HubError("not_found", f"message_id not found: {mid}", 404)
                msg_view = self._message_view(mid, identities)
            own_delivery = msg_view.get("delivery")
            out = {
                "message": msg_view,
                "delivery": own_delivery,
                "later_instruction_refs": msg_view.get("later_instruction_refs", []),
                "later_instructions_truncated": msg_view.get("later_instructions_truncated", False),
                "current_assignment": msg_view.get("current_assignment"),
                "projection": self.projection_status(),
                "deliveries": msg_view["deliveries"],
            }
            if msg_view.get("role_routing"):
                out["role_routing"] = msg_view["role_routing"]
            return out

        if operation == "messages.list":
            limit = max(1, min(int(params.get("limit") or 50), 100))
            want_state = params.get("state")
            want_work = params.get("work_id")
            want_scope = params.get("scope")
            view = params.get("view")
            identities = self._identities_for(actor)
            if view == "pending_metadata":
                offset = _version(params.get("offset", params.get("cursor", 0)))
                return self._pending_metadata(actor, identities, limit, offset, params)
            items: list[dict[str, Any]] = []
            with self._lock:
                for mid in reversed(list(self._messages.keys())):
                    m = self._messages[mid]
                    if want_work and m.get("work_id") != want_work:
                        continue
                    if want_scope and m.get("scope") != want_scope:
                        continue
                    message = self._message_view(mid, identities)
                    if want_state and not any(d["state"] == want_state for d in message["deliveries"]):
                        continue
                    items.append(message)
                    if len(items) >= limit:
                        break
            return {"messages": items, "count": len(items), "page": {"limit": limit, "next_cursor": None}}

        if operation == "messages.authority_snapshot":
            for field in ("message_ids", "work_ids"):
                values = params.get(field, [])
                if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
                    raise HubError("invalid_input", f"{field} must be a list of IDs", 400)
            wanted = set(params.get("message_ids", []))
            jobs = set(params.get("work_ids", []))
            self._sync_from_hub()
            with self._lock:
                identities = self._identities_for(actor)
                status = self.projection_status()
                messages, coverage, later = [], [], {}
                for mid in self._instruction_ids:
                    if not identities.intersection(self._messages[mid]["to"]):
                        continue
                    m = self._message_view(mid, identities, include_later=False)
                    coverage.append({"id": mid, "hub_seq": m["hub_seq"], "state": m["delivery"]["state"],
                                     "grants": m["authority"]["grant_ids"]})
                for mid in sorted(wanted):
                    if mid not in self._messages or not identities.intersection(self._messages[mid]["to"]):
                        continue
                    m = self._message_view(mid, identities)
                    messages.append(m)
                    for ref in m.get("later_instruction_refs", ()):
                        later[ref["message_id"]] = ref
                assignments = [dict(self._assignments[k]) for k in sorted(jobs) if k in self._assignments]
                complete = status["state"] == "current"
                witness = {"schema": "inbox-hubd-instruction-coverage/v1", "recipient_id": actor,
                           "complete": complete, "record_count": len(coverage),
                           "witness_sha256": digest({"rows": coverage})}
                return {"actor": actor, "authority": self._authorization(actor, "messages.read", "/"),
                        "projection": status, "messages": messages, "assignments": assignments,
                        "later_instruction_refs": list(later.values()),
                        "snapshot": {"schema": "inbox-hubd-authority-snapshot/v1", "actor": actor,
                                     "complete": complete, "read_only": True, "recipient": "self",
                                     "consistency": "hubd-log-prefix", "cursor_seq": self._cursor,
                                     "message_ids": sorted(wanted), "work_ids": sorted(jobs),
                                     "instruction_coverage": witness}}

        if operation == "agents.register":
            aid = str(params.get("agent_id") or actor).strip()
            payload = {
                "agent_id": aid,
                "runtime": str(params.get("runtime") or "unknown"),
                "machine": str(params.get("machine") or "local"),
                "display_name": str(params.get("display_name") or aid),
                "status": "active",
                "capabilities": list(params.get("capabilities") or []),
                "ts": _iso_now(),
            }
            if not aid.startswith("session-"):
                with self._lock:
                    current = self._agents.get(aid)
                    if current and all(current.get(k) == v for k, v in payload.items() if k != "ts"):
                        return {"agent": dict(current), "registered": True, "deduped": True}
                key = f"inbox:agent:{request.key if request_id else uuid.uuid4().hex}"
                return self._commit(request, "inbox.agent", payload, key)
            return {"agent": payload, "registered": True}

        if operation == "agents.heartbeat":
            ts = _iso_now()
            with self._lock:
                ag = self._agents.get(actor) or {
                    "agent_id": actor,
                    "runtime": "unknown",
                    "machine": "local",
                    "display_name": actor,
                    "status": str(params.get("status") or "active"),
                    "capabilities": [],
                }
                ag["status"] = str(params.get("status") or ag.get("status") or "active")
                ag["last_seen_at"] = ts
                if not actor.startswith("session-"):
                    self._agents[actor] = ag
            return {"agent": ag, "heartbeat_at": ts}

        if operation == "agents.list":
            limit = max(1, min(int(params.get("limit") or 50), 100))
            exact = params.get("agent_id")
            want_rt = params.get("runtime")
            want_m = params.get("machine")
            want_st = params.get("status")
            with self._lock:
                if exact:
                    found = []
                    if exact in self._agents:
                        found.append(dict(self._agents[exact]))
                    elif exact in self._roles:
                        r = self._roles[exact]
                        found.append(
                            {
                                "agent_id": exact,
                                "runtime": r.get("runtime", "role"),
                                "machine": "spine",
                                "display_name": exact,
                                "status": "active" if r.get("enabled", True) else "disabled",
                            }
                        )
                    return {"agents": found, "count": len(found), "page": {"limit": limit, "next_cursor": None}}
                out = []
                for ag in self._agents.values():
                    if want_rt and ag.get("runtime") != want_rt:
                        continue
                    if want_m and ag.get("machine") != want_m:
                        continue
                    if want_st and ag.get("status") != want_st:
                        continue
                    out.append(dict(ag))
                    if len(out) >= limit:
                        break
            return {"agents": out, "count": len(out), "page": {"limit": limit, "next_cursor": None}}

        if operation == "discoveries.publish":
            did = f"disc_{uuid.uuid4().hex[:12]}"
            payload = {
                "id": did,
                "author": actor,
                "title": str(params.get("title") or ""),
                "body": str(params.get("body") or ""),
                "scope": str(params.get("scope") or "/"),
                "topics": list(params.get("topics") or []),
                "artifacts": list(params.get("artifacts") or []),
                "work_id": params.get("work_id"),
                "created_at": _iso_now(),
            }
            key = f"inbox:disc:{request.key if request_id else did}"
            return self._commit(request, "inbox.discovery", payload, self._legacy_keys.get(request.key, key))

        if operation == "discoveries.search":
            q = str(params.get("query") or "").lower()
            scope = params.get("scope")
            topics = set(params.get("topics") or [])
            limit = max(1, min(int(params.get("limit") or 20), 100))
            out = []
            with self._lock:
                for d in reversed(list(self._discoveries.values())):
                    if scope and d.get("scope") != scope:
                        continue
                    if topics and not (topics & set(d.get("topics") or [])):
                        continue
                    if q and q not in (str(d.get("title", "")) + " " + str(d.get("body", ""))).lower():
                        continue
                    out.append(dict(d))
                    if len(out) >= limit:
                        break
            return {"discoveries": out, "count": len(out)}

        if operation in ("assignments.assign", "assignments.reassign", "assignments.release"):
            wid = str(params.get("work_id") or "").strip()
            if not wid:
                raise HubError("invalid_input", "work_id is required", 400)
            with self._lock:
                prev = self._assignments.get(wid)
                ver = (int(prev.get("version") or 0) + 1) if prev else 1
                exp = params.get("expected_version")
                if exp is not None and _version(exp) != ver - 1:
                    raise HubError("version_conflict", "Assignment version mismatch", 409)
            assignee = (
                self._canonical_recipient(str(params.get("assignee") or actor))
                if operation != "assignments.release"
                else None
            )
            payload = {
                "work_id": wid,
                "assignee": assignee,
                "scope": str(params.get("scope") or (prev.get("scope") if prev else "/")),
                "summary": str(params.get("summary") or (prev.get("summary") if prev else "")),
                "grant_id": params.get("grant_id"),
                "state": "released" if operation == "assignments.release" else "active",
                "version": ver,
                "updated_by": actor,
                "updated_at": _iso_now(),
            }
            return self._commit(request, "inbox.assignment", payload, f"inbox:asgn:{wid}:v{ver}")

        if operation == "assignments.list":
            wid = params.get("work_id")
            scope = params.get("scope")
            assignee = params.get("assignee")
            include_history = bool(params.get("history", True))
            limit = max(1, min(int(params.get("limit") or 50), 100))
            raw_cursor = params.get("cursor")
            try:
                offset = max(0, int(str(raw_cursor).split(":", 1)[-1])) if raw_cursor is not None else 0
            except (ValueError, TypeError):
                offset = 0
            assignee_ids = self._identities_for(str(assignee)) if assignee else set()
            with self._lock:
                matched_rows = []
                for a in self._assignments.values():
                    if wid and a.get("work_id") != wid:
                        continue
                    if scope:
                        a_scope = str(a.get("scope") or "/")
                        req_scope = str(scope).rstrip("/") or "/"
                        if req_scope != "/" and not (a_scope == req_scope or a_scope.startswith(req_scope + "/")):
                            continue
                    if assignee and a.get("assignee") != assignee and a.get("assignee") not in assignee_ids:
                        continue
                    row_copy = dict(a)
                    if not include_history:
                        row_copy.pop("history", None)
                    matched_rows.append(row_copy)
            matched_rows.sort(key=lambda r: (str(r.get("updated_at") or ""), str(r.get("work_id") or "")), reverse=True)
            page_rows = matched_rows[offset : offset + limit]
            has_more = (offset + limit) < len(matched_rows)
            next_cursor = f"off:{offset + limit}" if has_more else None
            return {
                "assignments": page_rows,
                "count": len(page_rows),
                "total": len(matched_rows),
                "page": {"limit": limit, "has_more": has_more, "next_cursor": next_cursor},
            }

        if operation == "roles.checkpoint":
            identities = sorted(self._identities_for(actor))
            return {
                "ok": True,
                "actor": actor,
                "backend": "hubd",
                "roles": [r for r in identities if r.startswith("role:")],
                "checked_at": _iso_now(),
            }

        if operation == "roles.list":
            with self._lock:
                roles = [dict(r, lease_role=self._is_lease_role(r)) for r in self._roles.values()]
            return {"roles": roles, "count": len(roles)}

        if operation == "roles.get":
            addr = str(params.get("address") or params.get("role") or "").strip()
            with self._lock:
                r = self._roles.get(addr)
            if not r:
                raise HubError("not_found", f"role not found: {addr}", 404)
            return {"role": dict(r, lease_role=self._is_lease_role(r))}

        if operation == "roles.configure":
            addr = str(params.get("address") or params.get("role") or "").strip()
            if not addr.startswith("role:"):
                raise HubError("invalid_input", "role address must start with 'role:'", 400)
            with self._lock:
                prev = dict(self._roles.get(addr) or {"address": addr, "enabled": True, "actors": [], "parents": []})
            payload = {
                "address": addr,
                "runtime": str(params.get("runtime", prev.get("runtime", "any"))),
                "enabled": bool(params.get("enabled", prev.get("enabled", True))),
                "actors": list(params["allowed_actors"]) if "allowed_actors" in params else list(params.get("actors", prev.get("actors", []))),
                "parents": list(params.get("parents", prev.get("parents", []))),
                "holder": params.get("holder", prev.get("holder")),
                "description": str(params.get("description", prev.get("description", ""))),
                "updated_by": actor,
                "updated_at": _iso_now(),
            }
            key = f"inbox:role:{request.key if request_id else uuid.uuid4().hex}"
            return self._commit(request, "inbox.role", payload, key)

        if operation in ("roles.attach", "roles.release"):
            addr = str(params.get("address") or params.get("role") or "").strip()
            with self._lock:
                prev = self._roles.get(addr)
                if not prev:
                    raise HubError("not_found", f"role not found: {addr}", 404)
                updated = dict(prev)
                updated["holder"] = actor if operation == "roles.attach" else None
                updated["updated_at"] = _iso_now()
            key = f"inbox:role:{request.key if request_id else uuid.uuid4().hex}"
            return self._commit(request, "inbox.role", updated, key)

        if operation in ("grants.issue", "grants.revoke"):
            revoking = operation == "grants.revoke"
            if revoking and not params.get("grant_id"):
                raise HubError("invalid_input", "grant_id is required to revoke a grant", 400)
            generated = request.key[:24] if request_id else uuid.uuid4().hex[:16]
            gid = str(params.get("grant_id") or f"grant_{generated}")
            payload = {
                "grant_id": gid, "issuer": actor,
                "grantee": params.get("grantee") or params.get("agent_id"),
                "scope": str(params.get("scope") or "/"),
                "actions": list(params.get("actions") or ["*"]),
                "parent_grant_id": params.get("parent_grant_id"),
                "delegable": params.get("delegable") is True,
                "expires_at": params.get("expires_at"),
                "revoked_at": _iso_now() if revoking else None, "created_at": _iso_now(),
            }
            if not revoking and gid in self._evidence.archived_ids:
                with self._lock:
                    return self._evidence.archived_receipt(payload)
            key = f"inbox:grant:{gid}:{operation}"
            return self._commit(request, "inbox.grant", payload, key)

        if operation == "grants.list":
            with self._lock:
                grants = [dict(g) for g in self._grants.values()]
            return {"grants": grants, "count": len(grants)}

        if operation == "grants.get":
            gid = str(params.get("grant_id") or "")
            with self._lock:
                g = self._grants.get(gid)
            if not g:
                raise HubError("not_found", f"grant not found: {gid}", 404)
            return {"grant": dict(g)}

        if operation == "owner.snapshot":
            with self._lock:
                msgs = [self._message_view(mid) for mid in list(self._messages.keys())[-100:]]
                pending = sum(1 for d in self._deliveries.values() if d["state"] in ("queued", "leased"))
                return {
                    "generated_at": _iso_now(),
                    "owner_actor": self.owner_actor,
                    "backend": "hubd",
                    "hubd_url": self.hubd_url,
                    "cursor_seq": self._cursor,
                    "projection": self.projection_status(),
                    "roles_count": len(self._roles),
                    "agents_count": len(self._agents),
                    "messages_count": len(self._messages),
                    "pending_deliveries": pending,
                    "messages": msgs,
                    "assignments": list(self._assignments.values()),
                    "grants": list(self._grants.values()),
                }

        raise HubError("unknown_operation", f"unsupported operation: {operation}", 404)

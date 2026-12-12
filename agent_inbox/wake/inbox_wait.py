#!/usr/bin/env python3
"""inbox-wait: zero-token event-driven Inbox bell backed by hubd /events.

Checks recent unread deliveries and long-polls the hub's /events endpoint.
A local claim coordinates listeners sharing a state directory and address.
Use backlog to inspect older messages. Ringing does not acknowledge a delivery.

Usage:
    inbox-wait --as role:job-deploy
    inbox-wait --as role:job-deploy --match deploy-42 --max-wait 300
    inbox-wait status --as role:job-deploy
    inbox-wait backlog --as role:job-deploy

Off switch: touch <state_dir>/OFF
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
from pathlib import Path
import re
import signal
import sys
import time
from typing import Any
import urllib.parse
import urllib.request

from ..inbox import quiet_hours
from ..inbox.receipts import event_data

DEFAULT_HUBD_URL = "http://127.0.0.1:7701"
DEFAULT_STATE_DIR = Path("~/.local/state/agent-inbox/wake").expanduser()
FRESH_SECONDS = 24 * 3600
RUNG_LATE_SECONDS = 30 * 60


def _epoch(text: str) -> float:
    try:
        return dt.datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def _http_json(hubd_url: str, path: str, timeout: float = 10.0) -> dict[str, Any]:
    req = urllib.request.Request(f"{hubd_url.rstrip('/')}{path}", headers={"Accept": "application/json"}, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def identities_for(agent: str, roles_file: Path | None = None) -> set[str]:
    ids = {agent}
    if roles_file and roles_file.is_file():
        try:
            data = json.loads(roles_file.read_text(encoding="utf-8"))
            for row in data.get("roles") or []:
                addr = row.get("address")
                if not addr or not row.get("enabled", True):
                    continue
                if agent in (row.get("actors") or []) or agent in (row.get("parents") or []):
                    ids.add(str(addr))
        except (OSError, ValueError):
            pass
    return ids


def _page(response: dict, field: str, since: int) -> tuple[int, list[dict]]:
    """Unfiltered reads must include every sequence number, including non-mail."""
    head = response.get("head") if isinstance(response, dict) else None
    rows = response.get(field) if isinstance(response, dict) else None
    if type(head) is not int or head < since or not isinstance(rows, list):
        raise ValueError("Invalid inbox page")
    for seq, row in enumerate(rows, since + 1):
        if not isinstance(row, dict) or row.get("seq") != seq or seq > head:
            raise ValueError("Gap in inbox history")
    return head, rows


def fetch_inbox_events(hubd_url: str, since: int = 0) -> tuple[int, list[dict[str, Any]]]:
    cursor = since
    events = []
    while True:
        qs = urllib.parse.urlencode({"since": cursor, "limit": 1000})
        res = _http_json(hubd_url, f"/log?{qs}", timeout=10.0)
        head, batch = _page(res, "entries", cursor)
        events.extend(ev for ev in batch if str(ev.get("kind", "")).startswith("inbox."))
        cursor += len(batch)
        if cursor == head:
            return head, events
        if not batch:
            raise ValueError("Incomplete inbox history")


def materialize_unread(
    events: list[dict[str, Any]], agent_ids: set[str], now: float, *, include_older: bool = False,
) -> list[dict[str, Any]]:
    msgs: dict[str, dict[str, Any]] = {}
    pending: dict[str, set[str]] = {}
    for ev in events:
        kind = ev.get("kind")
        if kind not in ("inbox.message", "inbox.ack"):
            continue
        data = event_data(ev)
        if data is None:
            if ev.get("body") is None and ev.get("data") is None:
                continue  # A redacted entry has no readable content.
            raise ValueError("Unreadable inbox event")
        if kind == "inbox.message":
            mid = str(data.get("message_id") or f"msg_{ev.get('seq')}")
            recipients = agent_ids.intersection(data.get("to") or [])
            if not recipients:
                continue
            created = str(data.get("created_at") or "")
            when = _epoch(created)
            if not include_older and (when <= 0 or when < now - FRESH_SECONDS):
                continue
            pending[mid] = recipients
            msgs[mid] = {
                "id": mid,
                "sender": str(data.get("from") or "unknown"),
                "kind": str(data.get("kind") or "information"),
                "subject": str(data.get("subject") or ""),
                "work_id": data.get("work_id"),
                "created_at": created,
                "wakeable": bool(data.get("wakeable", False)),
                "quiet": bool(data.get("quiet", False)),
                "seq": int(ev.get("seq") or 0),
            }
        else:
            mid = str(data.get("message_id") or "")
            if mid not in pending:
                continue
            # An ACK for a role must not hide a separate direct delivery.
            if data.get("recipient"):
                pending[mid].discard(data["recipient"])
            elif data.get("actor") in agent_ids:
                pending[mid].clear()  # Legacy ACKs had only the actor.
    return [msg for mid, msg in msgs.items() if pending[mid]]


def _window(row: dict, now: float) -> str:
    when = _epoch(row["created_at"])
    if when <= 0:
        return "unknown"
    return "older" if when < now - FRESH_SECONDS else "recent"


def backlog(agent: str, *, hubd_url: str, roles_file: Path | None = None) -> dict[str, Any]:
    """Inspect all pending IDs without ringing, polling or claiming deliveries."""
    head, events = fetch_inbox_events(hubd_url)
    now = time.time()
    rows = materialize_unread(events, identities_for(agent, roles_file), now, include_older=True)
    messages = []
    for row in rows:
        when = _epoch(row["created_at"])
        messages.append({
            "message_id": row["id"], "kind": row["kind"], "created_at": row["created_at"],
            "age_minutes": max(0, int((now - when) / 60)) if when > 0 else None,
            "window": _window(row, now), "wakeable": row["wakeable"],
        })
    return {
        "schema": "inbox-wait-backlog/v1", "recipient": agent, "state": "current", "read_only": True,
        "cursor_seq": head, "pending": len(messages), "messages": messages,
        "older": sum(m["window"] == "older" for m in messages),
        "outside_window_unknown": sum(m["window"] == "unknown" for m in messages),
    }


def should_ring(row: dict[str, Any]) -> bool:
    if row.get("quiet"):
        return False
    return bool(row.get("wakeable")) or row.get("kind") in ("instruction", "request", "result")


def matches_words(row: dict[str, Any], words: list[str]) -> bool:
    text = " ".join(str(row.get(k) or "") for k in ("id", "sender", "subject", "work_id")).lower()
    return any(word in text for word in words)


def _ring_path(rings_dir: Path, agent: str, message_id: str) -> Path:
    safe_agent = re.sub(r"[^A-Za-z0-9_.-]", "_", agent)
    safe_mid = re.sub(r"[^A-Za-z0-9_.-]", "_", message_id)
    return rings_dir / safe_agent / safe_mid


def _live_bells(bells_dir: Path, agent: str | None = None) -> dict[int, dict[str, Any]]:
    live: dict[int, dict[str, Any]] = {}
    for path in glob.glob(str(bells_dir / "*.json")):
        try:
            bell = json.loads(Path(path).read_text(encoding="utf-8"))
            pid = int(bell["pid"])
            os.kill(pid, 0)
        except (OSError, ValueError, KeyError, TypeError):
            continue
        if agent is None or bell.get("agent") == agent:
            live[pid] = bell
    return live


def _claim_ring(rings_dir: Path, agent: str, row: dict[str, Any], bell: dict[str, Any]) -> bool:
    target = _ring_path(rings_dir, agent, row["id"])
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(target), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump({"at": time.time(), "pid": bell["pid"], "match": bell.get("match")}, f)
    return True


def _filter_quiet_hours(agent: str, rows: list[dict[str, Any]], qh_policy: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not qh_policy or not rows:
        return rows
    if quiet_hours.in_quiet_hours(policy=qh_policy)[0] and quiet_hours.is_target_recipient(actor=agent, policy=qh_policy):
        return [r for r in rows if quiet_hours.is_urgent_message(r, policy=qh_policy)]
    return rows


def wait_for_mail(
    agent: str,
    *,
    hubd_url: str,
    state_dir: Path,
    roles_file: Path | None = None,
    words: list[str] | None = None,
    max_wait: float = 0.0,
    quiet_policy_path: Path | None = None,
    output_stream=None,
) -> int:
    out = sys.stdout if output_stream is None else output_stream
    bells_dir = state_dir / "bells"
    rings_dir = state_dir / "rings"
    off_file = state_dir / "OFF"
    log_file = state_dir / "bell.log"
    bells_dir.mkdir(parents=True, exist_ok=True)
    words = [w.strip().lower() for w in (words or []) if w.strip()]

    def _log(msg: str) -> None:
        state_dir.mkdir(parents=True, exist_ok=True)
        with log_file.open("a", encoding="utf-8") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}\n")

    started, parent = time.time(), os.getppid()
    bell = {"agent": agent, "pid": os.getpid(), "started": started, "match": words}
    bell_path = bells_dir / f"{os.getpid()}.json"
    tmp_path = bells_dir / f".{os.getpid()}.tmp"
    tmp_path.write_text(json.dumps(bell), encoding="utf-8")
    os.replace(tmp_path, bell_path)

    def _select_and_ring(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        unrung = [r for r in rows if not _ring_path(rings_dir, agent, r["id"]).exists()]
        if words:
            mine = [r for r in unrung if matches_words(r, words)]
        else:
            others = [b["match"] for pid, b in _live_bells(bells_dir, agent).items() if pid != bell["pid"] and b.get("match")]
            mine = [r for r in unrung if should_ring(r) and not any(matches_words(r, other) for other in others)]
        qh_pol = quiet_hours.load_policy(quiet_policy_path) if quiet_policy_path else quiet_hours.load_policy()
        rung = [r for r in _filter_quiet_hours(agent, mine, qh_pol) if _claim_ring(rings_dir, agent, r, bell)]
        return rung, max(0, len(rows) - len(rung))

    def _emit(rung: list[dict[str, Any]], rest: int) -> None:
        lines = [
            f"inbox-wait: {len(rung)} message{'' if len(rung) == 1 else 's'} for {agent}. "
            "Read with messages.get, act, then acknowledge with messages.ack."
        ]
        for row in rung:
            subj = re.sub(r"[\x00-\x1f\x7f]+", " ", str(row.get("subject") or ""))[:160]
            lines.append(f"  {row['id']} | {row['kind']} | from {row['sender']} | {subj}")
        if rest > 0:
            lines.append(f"also unread at {agent}: {rest} (messages.poll lists them)")
        out.write("\n".join(lines) + "\n")
        out.flush()
        _log(f"pid {bell['pid']} rang for {agent}: {', '.join(r['id'] for r in rung)}")

    agent_ids = identities_for(agent, roles_file)
    cursor = 0
    was_off = False
    try:
        try:
            cursor, events = fetch_inbox_events(hubd_url)
            if not off_file.exists():
                rung, rest = _select_and_ring(materialize_unread(events, agent_ids, time.time()))
                if rung:
                    _emit(rung, rest)
                    return 0
        except Exception:
            cursor = 0

        while True:
            now = time.time()
            if os.getppid() != parent:
                _log(f"pid {bell['pid']} stopped: parent shell exited")
                return 4
            rem: float | None = None
            if max_wait > 0:
                rem = max_wait - (now - started)
                if rem <= 0:
                    suffix = " (off switch was set)" if was_off else ""
                    out.write(f"inbox-wait: no mail for {agent} in {max_wait:.0f}s{suffix}.\n")
                    out.flush()
                    return 2
            if off_file.exists():
                was_off = True
                time.sleep(min(2.0, rem) if rem else 2.0)
                continue

            slice_s = min(15.0, rem) if rem else 15.0
            try:
                qs = urllib.parse.urlencode(
                    {"since": cursor, "format": "json", "limit": "500", "timeout": f"{max(0.5, slice_s):.2f}"}
                )
                res = _http_json(hubd_url, f"/events?{qs}", timeout=slice_s + 5.0)
                head, inbox_events = _page(res, "events", cursor)
                if cursor + len(inbox_events) < head:
                    # An ACK on the next page may cancel the very first ring.
                    head, inbox_events = fetch_inbox_events(hubd_url, since=cursor)
                cursor = head
                if inbox_events:
                    rows = materialize_unread(inbox_events, agent_ids, time.time())
                    if rows:
                        rung, rest = _select_and_ring(rows)
                        if rung:
                            _emit(rung, rest)
                            return 0
            except Exception:
                time.sleep(min(0.5, rem) if rem else 0.5)
    finally:
        try:
            bell_path.unlink(missing_ok=True)
        except OSError:
            pass


def bell_status(agent: str, *, hubd_url: str, state_dir: Path, roles_file: Path | None = None) -> dict[str, Any]:
    now = time.time()
    bells_dir = state_dir / "bells"
    rings_dir = state_dir / "rings"
    head, events = fetch_inbox_events(hubd_url)
    live = _live_bells(bells_dir, agent)
    pending = materialize_unread(events, identities_for(agent, roles_file), now, include_older=True)
    rows = [r for r in pending if _window(r, now) == "recent"]
    due = [r for r in rows if should_ring(r) and not _ring_path(rings_dir, agent, r["id"]).exists()]
    safe_agent = re.sub(r"[^A-Za-z0-9_.-]", "_", agent)
    rang = [p for p in glob.glob(str(rings_dir / safe_agent / "*")) if now - os.path.getmtime(p) < FRESH_SECONDS]
    late = sum(
        1
        for r in rows
        if _ring_path(rings_dir, agent, r["id"]).exists()
        and now - os.path.getmtime(_ring_path(rings_dir, agent, r["id"])) > RUNG_LATE_SECONDS
    )
    return {
        "agent": agent,
        "armed_bells": len(live),
        "state": "current",
        "cursor_seq": head,
        "pending_total": len(pending),
        "older": sum(_window(r, now) == "older" for r in pending),
        "outside_window_unknown": sum(_window(r, now) == "unknown" for r in pending),
        "unread_due": len(due),
        "rang_24h": len(rang),
        "rung_unread_over_30m": late,
        "off_switch": (state_dir / "OFF").exists(),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="inbox-wait", description="Zero-token event-driven Inbox bell over hubd /events.")
    ap.add_argument("command", nargs="?", choices=["status", "backlog"])
    ap.add_argument("--as", dest="agent", required=True, help="Agent or role:* address to watch")
    ap.add_argument("--hubd-url", default=os.environ.get("INBOX_HUBD_URL", DEFAULT_HUBD_URL))
    ap.add_argument("--state-dir", default=os.environ.get("INBOX_WAKE_STATE", str(DEFAULT_STATE_DIR)))
    ap.add_argument("--roles-file", default=os.environ.get("INBOX_ROLES_FILE", ""))
    ap.add_argument("--quiet-hours-policy", default="")
    ap.add_argument("--match", action="append", default=[], help="Ring only for mail containing this text (>=4 chars); repeatable")
    ap.add_argument("--max-wait", type=float, default=0.0, help="Seconds before timing out (0 = wait indefinitely)")
    args = ap.parse_args(argv)

    state_dir = Path(args.state_dir).expanduser()
    roles_file = Path(args.roles_file).expanduser() if args.roles_file else None
    qh_path = Path(args.quiet_hours_policy).expanduser() if args.quiet_hours_policy else None

    if args.command in ("backlog", "status"):
        try:
            if args.command == "backlog":
                result = backlog(args.agent, hubd_url=args.hubd_url, roles_file=roles_file)
            else:
                result = bell_status(args.agent, hubd_url=args.hubd_url, state_dir=state_dir, roles_file=roles_file)
        except (OSError, TypeError, ValueError, KeyError) as exc:
            print(json.dumps({"state": "unconfirmed", "recipient": args.agent, "read_only": True,
                              "error": type(exc).__name__}))
            return 75
        print(json.dumps(result, indent=2))
        return 0

    words = [w.strip().lower() for w in args.match if w.strip()]
    if any(len(w) < 4 for w in words):
        print("inbox-wait: each --match filter must be at least 4 characters", file=sys.stderr)
        return 3

    def _stop(*_args: Any) -> None:
        raise SystemExit(130)

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, _stop)

    return wait_for_mail(
        args.agent,
        hubd_url=args.hubd_url,
        state_dir=state_dir,
        roles_file=roles_file,
        words=words,
        max_wait=args.max_wait,
        quiet_policy_path=qh_path,
    )


if __name__ == "__main__":
    raise SystemExit(main())

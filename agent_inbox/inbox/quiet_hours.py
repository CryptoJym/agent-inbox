"""Shared overnight quiet-hours policy helper.

Reads `INBOX_QUIET_HOURS_POLICY` (or `<state_dir>/quiet-hours-policy.json`).
Fails open (no suppression) when missing, unreadable, or disabled.
Urgent messages (explicit urgent flag, urgent senders, urgent subject prefixes,
or non-daemon wakeable mail) bypass quiet hours.
"""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import threading
from typing import Any
from zoneinfo import ZoneInfo

DEFAULT_POLICY_PATH = Path("~/.local/state/agent-inbox/quiet-hours-policy.json").expanduser()

_CACHE_LOCK = threading.Lock()
_POLICY_CACHE: dict[str, tuple[int, int, dict[str, Any] | None]] = {}


def policy_path(path: str | os.PathLike[str] | None = None) -> Path:
    if path is not None:
        return Path(path).expanduser()
    env = os.environ.get("INBOX_QUIET_HOURS_POLICY")
    return Path(env).expanduser() if env else DEFAULT_POLICY_PATH


def load_policy(path: str | os.PathLike[str] | None = None) -> dict[str, Any] | None:
    p = policy_path(path)
    key = str(p)
    try:
        st = os.stat(p)
        sig = (st.st_mtime_ns, st.st_size)
    except OSError:
        with _CACHE_LOCK:
            _POLICY_CACHE.pop(key, None)
        return None
    with _CACHE_LOCK:
        cached = _POLICY_CACHE.get(key)
        if cached and cached[0] == sig[0] and cached[1] == sig[1]:
            return cached[2]
    result: dict[str, Any] | None = None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, dict) and data.get("enabled", False):
            result = data
    except (OSError, ValueError):
        result = None
    with _CACHE_LOCK:
        _POLICY_CACHE[key] = (sig[0], sig[1], result)
    return result


def _resolve_tz(name: str | None) -> dt.tzinfo:
    try:
        return ZoneInfo(name or "UTC")
    except Exception:
        return dt.timezone.utc


def _now_dt(now: dt.datetime | float | int | None, tz: dt.tzinfo) -> dt.datetime:
    if now is None:
        return dt.datetime.now(tz)
    if isinstance(now, (int, float)):
        return dt.datetime.fromtimestamp(float(now), tz=dt.timezone.utc).astimezone(tz)
    if now.tzinfo is None:
        return now.replace(tzinfo=tz)
    return now.astimezone(tz)


def in_quiet_hours(
    now: dt.datetime | float | int | None = None,
    *,
    grace_seconds: int = 0,
    policy: dict[str, Any] | None = None,
) -> tuple[bool, float]:
    """Return `(True, seconds_until_end)` when `now` falls inside the quiet window."""
    pol = policy if policy is not None else load_policy()
    if not pol or not pol.get("enabled", False):
        return False, 0.0
    tz = _resolve_tz(pol.get("timezone"))
    local = _now_dt(now, tz)
    start_h = int(pol.get("quiet_start_hour", 22))
    end_h = int(pol.get("quiet_end_hour", 6))

    today_start = local.replace(hour=start_h, minute=0, second=0, microsecond=0, fold=0)
    today_end = local.replace(hour=end_h, minute=0, second=0, microsecond=0, fold=0)
    grace = max(0, int(grace_seconds))
    local_utc = local.astimezone(dt.timezone.utc)

    if start_h > end_h:
        if local.hour >= start_h:
            window_end_utc = (today_end + dt.timedelta(days=1)).astimezone(dt.timezone.utc)
            active = True
        else:
            effective_end_utc = today_end.astimezone(dt.timezone.utc) + dt.timedelta(seconds=grace)
            active = local_utc < effective_end_utc
            window_end_utc = effective_end_utc if grace else today_end.astimezone(dt.timezone.utc)
    else:
        effective_end_utc = today_end.astimezone(dt.timezone.utc) + dt.timedelta(seconds=grace)
        active = today_start.astimezone(dt.timezone.utc) <= local_utc < effective_end_utc
        window_end_utc = effective_end_utc if grace else today_end.astimezone(dt.timezone.utc)

    if not active:
        return False, 0.0
    remaining = max(1.0, (window_end_utc - local_utc).total_seconds())
    return True, remaining


def is_target_recipient(
    *,
    actor: str | None = None,
    session_id: str | None = None,
    role_address: str | None = None,
    addresses: list[str] | tuple[str, ...] | set[str] | None = None,
    policy: dict[str, Any] | None = None,
) -> bool:
    """True when the recipient is covered by quiet hours (empty targets applies to everyone)."""
    pol = policy if policy is not None else load_policy()
    if not pol:
        return False
    targets = pol.get("targets") or {}
    if not targets or pol.get("apply_to_all", False):
        return True
    t_sessions = set(targets.get("session_ids") or [])
    t_roles = set(targets.get("role_addresses") or [])
    t_actors = set(targets.get("actor_ids") or [])
    if not (t_sessions or t_roles or t_actors):
        return True
    if role_address and role_address in t_roles:
        return True
    if actor and (actor in t_actors or actor in t_roles):
        return True
    if addresses and (set(addresses) & (t_actors | t_roles)):
        return True
    if session_id and session_id in t_sessions:
        return True
    return False


def is_urgent_message(row_or_dict: Any, *, policy: dict[str, Any] | None = None) -> bool:
    """True if a queued message is urgent and must bypass quiet hours."""
    pol = policy if policy is not None else load_policy()
    rules = (pol or {}).get("urgent_rules") or {}
    urgent_senders = set(rules.get("urgent_senders") or ["owner", "operator"])
    prefixes = [p.upper() for p in (rules.get("subject_prefixes") or ["[URGENT]", "URGENT:"])]
    daemon_prefixes = tuple(
        p.lower()
        for p in (rules.get("non_urgent_wakeable_sender_prefixes") or ["cron-", "sweep-", "watch-", "delegate-worker"])
    )
    daemon_actors = set(rules.get("non_urgent_wakeable_actors") or [])

    def _get(key: str, default: Any = None) -> Any:
        if isinstance(row_or_dict, dict):
            return row_or_dict.get(key, default)
        try:
            return row_or_dict[key]
        except (KeyError, IndexError, TypeError):
            return default

    sender = str(_get("sender") or _get("from") or "")
    subject = str(_get("subject") or "")
    wakeable = bool(_get("wakeable", False))
    urgent_flag = bool(_get("urgent", False))

    if urgent_flag or sender in urgent_senders:
        return True
    subj_up = subject.strip().upper()
    if any(p in subj_up for p in prefixes):
        return True
    if wakeable:
        s_low = sender.lower()
        if sender in daemon_actors or any(s_low.startswith(p) for p in daemon_prefixes):
            return False
        return True
    return False

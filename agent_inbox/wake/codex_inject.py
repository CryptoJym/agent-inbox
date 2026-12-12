#!/usr/bin/env python3
"""codex-inject: address any stored Codex session thread from outside.

Wraps `codex exec resume <session-id> -` with thread discovery and a recent-write
check based on rollout modification time. JSON receipts include the last 400
characters of each output stream.

Usage:
    codex-inject list [--since-hours 48] [--cwd SUBSTRING]
    codex-inject show <session-id-prefix>
    codex-inject send <session-id-prefix> "message" [--force] [--timeout 300]
    codex-inject broadcast --cwd SUBSTRING "message" [--force]
    codex-inject doctor
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Any

ACTIVE_GUARD_SECONDS = 90
DEFAULT_SESSIONS = Path.home() / ".codex" / "sessions"
DEFAULT_RECEIPTS = Path.home() / ".local" / "state" / "agent-inbox" / "codex-inject"


def find_codex_bin() -> str | None:
    app_engine = Path("/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex")
    if app_engine.is_file() and os.access(app_engine, os.X_OK):
        return str(app_engine)
    return shutil.which("codex")


def _parse_rollout(path: Path) -> dict[str, Any] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    session_id = ""
    cwd = ""
    first_msg = ""
    try:
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for idx, line in enumerate(f):
                if idx > 80:
                    break
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(ev, dict):
                    continue
                payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else ev
                if not session_id:
                    session_id = str(payload.get("id") or payload.get("session_id") or "")
                if not cwd and isinstance(payload.get("cwd"), str):
                    cwd = payload["cwd"]
                if not first_msg and ev.get("type") in ("response_item", "event_msg", "user_message"):
                    txt = payload.get("message") or payload.get("text")
                    if isinstance(txt, str) and txt.strip():
                        first_msg = " ".join(txt.split())[:120]
    except OSError:
        return None
    if not session_id:
        stem = path.stem
        session_id = stem.split("-")[-1] if "-" in stem else stem
    age_s = max(0.0, time.time() - st.st_mtime)
    return {
        "session_id": session_id,
        "path": str(path),
        "cwd": cwd,
        "mtime": st.st_mtime,
        "age_s": round(age_s, 1),
        "live": age_s < ACTIVE_GUARD_SECONDS,
        "first_msg": first_msg,
    }


def discover_threads(sessions_dir: Path, *, since_hours: float = 48.0, cwd_sub: str = "") -> list[dict[str, Any]]:
    if not sessions_dir.is_dir():
        return []
    cutoff = time.time() - since_hours * 3600.0
    out: list[dict[str, Any]] = []
    for path in sessions_dir.rglob("*.jsonl"):
        try:
            if path.stat().st_mtime < cutoff:
                continue
        except OSError:
            continue
        info = _parse_rollout(path)
        if not info:
            continue
        if cwd_sub and cwd_sub.lower() not in info["cwd"].lower():
            continue
        out.append(info)
    out.sort(key=lambda r: r["mtime"], reverse=True)
    return out


def resolve_prefix(threads: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
    matches = [t for t in threads if t["session_id"].startswith(prefix)]
    if len(matches) != 1:
        raise SystemExit(f"codex-inject: {len(matches)} threads match prefix {prefix!r}")
    return matches[0]


def send_turn(
    thread: dict[str, Any],
    message: str,
    *,
    codex_bin: str,
    receipts_dir: Path,
    force: bool = False,
    timeout: int = 300,
) -> dict[str, Any]:
    if thread["live"] and not force:
        raise SystemExit(
            f"codex-inject: refusing live thread {thread['session_id']} "
            f"(rollout changed {thread['age_s']}s ago < {ACTIVE_GUARD_SECONDS}s guard; pass --force to override)"
        )
    cmd = [codex_bin, "exec", "resume", thread["session_id"], "-"]
    started = time.time()
    proc = subprocess.run(cmd, input=message, capture_output=True, text=True, timeout=timeout)
    receipt = {
        "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "session_id": thread["session_id"],
        "cwd": thread["cwd"],
        "engine": codex_bin,
        "rc": proc.returncode,
        "elapsed_s": round(time.time() - started, 2),
        "stdout_tail": (proc.stdout or "")[-400:],
        "stderr_tail": (proc.stderr or "")[-400:],
    }
    receipts_dir.mkdir(parents=True, exist_ok=True)
    rec_file = receipts_dir / f"{int(time.time())}-{thread['session_id'][:8]}.json"
    rec_file.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return receipt


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="codex-inject", description="Resume stored Codex session threads with collision guards.")
    ap.add_argument("--sessions-dir", default=str(DEFAULT_SESSIONS))
    ap.add_argument("--receipts-dir", default=str(DEFAULT_RECEIPTS))
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_ls = sub.add_parser("list")
    p_ls.add_argument("--since-hours", type=float, default=48.0)
    p_ls.add_argument("--cwd", default="")

    p_sh = sub.add_parser("show")
    p_sh.add_argument("prefix")

    p_sd = sub.add_parser("send")
    p_sd.add_argument("prefix")
    p_sd.add_argument("message", nargs="+")
    p_sd.add_argument("--force", action="store_true")
    p_sd.add_argument("--timeout", type=int, default=300)

    p_bc = sub.add_parser("broadcast")
    p_bc.add_argument("--cwd", required=True)
    p_bc.add_argument("message", nargs="+")
    p_bc.add_argument("--since-hours", type=float, default=48.0)
    p_bc.add_argument("--force", action="store_true")
    p_bc.add_argument("--timeout", type=int, default=300)

    sub.add_parser("doctor")

    args = ap.parse_args(argv)
    sessions_dir = Path(args.sessions_dir).expanduser()
    receipts_dir = Path(args.receipts_dir).expanduser()

    if args.cmd == "doctor":
        cbin = find_codex_bin()
        out = {
            "codex_bin": cbin,
            "sessions_dir_exists": sessions_dir.is_dir(),
            "recent_threads_48h": len(discover_threads(sessions_dir, since_hours=48.0)),
            "ok": bool(cbin and sessions_dir.is_dir()),
        }
        print(json.dumps(out, indent=2))
        return 0 if out["ok"] else 1

    if args.cmd == "list":
        threads = discover_threads(sessions_dir, since_hours=args.since_hours, cwd_sub=args.cwd)
        for t in threads:
            state = "LIVE" if t["live"] else "idle"
            print(f"{t['session_id'][:12]}  {state:4s}  {t['cwd']}  {t['first_msg']}")
        return 0

    if args.cmd == "show":
        threads = discover_threads(sessions_dir, since_hours=24 * 365)
        print(json.dumps(resolve_prefix(threads, args.prefix), indent=2))
        return 0

    cbin = find_codex_bin()
    if not cbin:
        print("codex-inject: codex binary not found in PATH", file=sys.stderr)
        return 1

    if args.cmd == "send":
        threads = discover_threads(sessions_dir, since_hours=24 * 365)
        target = resolve_prefix(threads, args.prefix)
        rec = send_turn(target, " ".join(args.message), codex_bin=cbin, receipts_dir=receipts_dir, force=args.force, timeout=args.timeout)
        print(json.dumps(rec, indent=2))
        return 0 if rec["rc"] == 0 else 1

    if args.cmd == "broadcast":
        threads = list(reversed(discover_threads(sessions_dir, since_hours=args.since_hours, cwd_sub=args.cwd)))
        results = []
        for t in threads:
            if t["live"] and not args.force:
                results.append({"session_id": t["session_id"], "skipped": "live"})
                continue
            results.append(send_turn(t, " ".join(args.message), codex_bin=cbin, receipts_dir=receipts_dir, force=args.force, timeout=args.timeout))
        print(json.dumps({"count": len(results), "results": results}, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

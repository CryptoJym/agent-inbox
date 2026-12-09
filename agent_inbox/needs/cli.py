#!/usr/bin/env python3
"""agent-needs: direct peer-to-peer cross-area needs queue backed by hubd.

Agents file needs directly with the area that owns the work — no coordinator relays,
no hand-edited Markdown merge conflicts. Authoritative state lives in `hubd`'s
hash-chained log (`need.open`, `need.note`, `need.close`, `need.reopen`), and optional
read-only (`0444`) Markdown tables are projected on demand.

Usage:
    agent-needs add billing --from agent-api --what "Add idempotency key" --why "Retry doubled invoice" --done-when "Unit test + live replay pass"
    agent-needs list billing
    agent-needs append billing N1 --from agent-api --why "Reproduced on staging"
    agent-needs close billing N1 --how "Merged PR #42 and replayed live"
    agent-needs reopen billing N1 --why "Regression seen on webhook retry"
    agent-needs areas
    agent-needs project --out-dir ./needs-views
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import sys
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from ..spine.needs_projector import project_needs

DEFAULT_HUBD_URL = "http://127.0.0.1:7701"
DEFAULT_SESSION_FILE = Path("~/.local/state/agent-inbox/needs-session.json").expanduser()


def _hub_request(url: str, payload: dict[str, Any] | None = None, token: str | None = None, timeout: float = 5.0) -> tuple[int, dict[str, Any]]:
    headers = {"Accept": "application/json"}
    data = None
    method = "GET"
    if payload is not None:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
        method = "POST"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _session_token(base_url: str, session_file: Path, *, force_new: bool = False) -> str:
    if not force_new and session_file.is_file():
        try:
            cached = json.loads(session_file.read_text(encoding="utf-8"))
            if cached.get("url") == base_url and cached.get("token"):
                return str(cached["token"])
        except (OSError, ValueError):
            pass
    _, sess = _hub_request(
        f"{base_url}/sessions",
        {"kind": "kernel", "unit": "agent-needs-cli", "harness": "agent-needs"},
    )
    tok = str(sess["token"])
    session_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = session_file.with_suffix(f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps({"url": base_url, "sid": sess.get("sid"), "token": tok}) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, session_file)
    return tok


def _append_need_event(
    base_url: str,
    session_file: Path,
    kind: str,
    body: dict[str, Any],
    *,
    dedup_key: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {"kind": kind, "body": body}
    if dedup_key:
        payload["dedup_key"] = dedup_key
    tok = _session_token(base_url, session_file)
    try:
        _, res = _hub_request(f"{base_url}/log", payload, token=tok)
    except urllib.error.HTTPError as exc:
        if exc.code == 403:
            tok = _session_token(base_url, session_file, force_new=True)
            _, res = _hub_request(f"{base_url}/log", payload, token=tok)
        else:
            raise
    return res


def _next_need_id(base_url: str, area: str) -> str:
    qs = urllib.parse.urlencode({"area": area, "state": "all", "limit": 5000})
    _, mat = _hub_request(f"{base_url}/needs?{qs}")
    max_n = 0
    for row in mat.get("needs") or []:
        nid = str(row.get("need_id") or "")
        if nid.startswith("N") and nid[1:].isdigit():
            max_n = max(max_n, int(nid[1:]))
    return f"N{max_n + 1}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="agent-needs", description="Direct peer-to-peer cross-area needs queue backed by hubd.")
    ap.add_argument("--hubd-url", default=os.environ.get("INBOX_HUBD_URL", os.environ.get("HUBD_URL", DEFAULT_HUBD_URL)))
    ap.add_argument("--session-file", default=str(DEFAULT_SESSION_FILE))
    ap.add_argument("--project-dir", default=os.environ.get("NEEDS_PROJECT_DIR", ""), help="Optional directory to auto-project read-only Markdown views")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_add = sub.add_parser("add", help="Open a new need for an owning area")
    p_add.add_argument("area")
    p_add.add_argument("--from", dest="frm", required=True)
    p_add.add_argument("--what", required=True)
    p_add.add_argument("--why", required=True)
    p_add.add_argument("--done-when", required=True)
    p_add.add_argument("--need-id")
    p_add.add_argument("--dedup-key")
    p_add.add_argument("--wake", action="store_true", help="Flag need as wake-worthy for the area owner")

    p_ls = sub.add_parser("list", help="List needs (open by default)")
    p_ls.add_argument("area", nargs="?")
    p_ls.add_argument("--all", action="store_true")
    p_ls.add_argument("--json", action="store_true", dest="as_json")

    p_ap = sub.add_parser("append", help="Append an evidence note to an existing need")
    p_ap.add_argument("area")
    p_ap.add_argument("need_id")
    p_ap.add_argument("--from", dest="frm", default="agent")
    p_ap.add_argument("--why", required=True)
    p_ap.add_argument("--wake", action="store_true")

    p_cl = sub.add_parser("close", help="Mark a need done with verification proof")
    p_cl.add_argument("area")
    p_cl.add_argument("need_id")
    p_cl.add_argument("--how", required=True)

    p_re = sub.add_parser("reopen", help="Reopen a closed need whose done-when no longer holds")
    p_re.add_argument("area")
    p_re.add_argument("need_id")
    p_re.add_argument("--from", dest="frm", default="agent")
    p_re.add_argument("--why", required=True)

    sub.add_parser("areas", help="Show open and closed counts per area")

    p_pr = sub.add_parser("project", help="Write read-only (0444) Markdown projections from hubd")
    p_pr.add_argument("--out-dir", required=True)
    p_pr.add_argument("--writable", action="store_true")

    args = ap.parse_args(argv)
    base_url = args.hubd_url.rstrip("/")
    session_file = Path(args.session_file).expanduser()

    def _maybe_project(area: str | None = None) -> None:
        if args.project_dir:
            project_needs(None, args.project_dir, areas=[area] if area else None, readonly=True, hub_url=base_url)

    if args.cmd == "add":
        nid = args.need_id or _next_need_id(base_url, args.area)
        body = {
            "area": args.area,
            "need_id": nid,
            "from": args.frm,
            "what": args.what,
            "why": args.why,
            "done_when": args.done_when,
            "wake": bool(args.wake),
            "opened_at": dt.datetime.now(dt.timezone.utc).strftime("%m-%d %H:%M"),
        }
        res = _append_need_event(base_url, session_file, "need.open", body, dedup_key=args.dedup_key)
        _maybe_project(args.area)
        print(json.dumps({"area": args.area, "need_id": nid, **res}))
        return 0

    if args.cmd == "append":
        body = {
            "area": args.area,
            "need_id": args.need_id,
            "from": args.frm,
            "note": args.why,
            "wake": bool(args.wake),
        }
        res = _append_need_event(base_url, session_file, "need.note", body)
        _maybe_project(args.area)
        print(json.dumps({"area": args.area, "need_id": args.need_id, **res}))
        return 0

    if args.cmd == "close":
        body = {"area": args.area, "need_id": args.need_id, "how": args.how}
        res = _append_need_event(base_url, session_file, "need.close", body)
        _maybe_project(args.area)
        print(json.dumps({"area": args.area, "need_id": args.need_id, **res}))
        return 0

    if args.cmd == "reopen":
        body = {"area": args.area, "need_id": args.need_id, "from": args.frm, "why": args.why}
        res = _append_need_event(base_url, session_file, "need.reopen", body)
        _maybe_project(args.area)
        print(json.dumps({"area": args.area, "need_id": args.need_id, **res}))
        return 0

    if args.cmd == "list":
        params = {"state": "all" if args.all else "open", "limit": 500}
        if args.area:
            params["area"] = args.area
        _, mat = _hub_request(f"{base_url}/needs?{urllib.parse.urlencode(params)}")
        if args.as_json:
            print(json.dumps(mat, indent=2))
            return 0
        for row in mat.get("needs") or []:
            status = "open" if row["state"] == "open" else f"done: {row.get('how') or 'closed'}"
            print(f"{row['area']:16s} {row['need_id']:5s} [{status}] from={row['from']} | {row['what']}")
        return 0

    if args.cmd == "areas":
        _, mat = _hub_request(f"{base_url}/needs?state=all&limit=5000")
        counts: dict[str, list[int]] = {}
        for row in mat.get("needs") or []:
            c = counts.setdefault(row["area"], [0, 0])
            c[0 if row["state"] == "open" else 1] += 1
        for area, (op, cl) in sorted(counts.items()):
            print(f"{area:24s} open={op:<4d} closed={cl}")
        return 0

    if args.cmd == "project":
        res = project_needs(None, args.out_dir, readonly=not args.writable, hub_url=base_url)
        print(json.dumps(res, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

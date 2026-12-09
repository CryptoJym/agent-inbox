#!/usr/bin/env python3
"""needs_projector.py — Read-only markdown projector from hub.db:log.

Projects `need.*` entries in `hub.db` into human-readable read-only markdown
files (`<out_dir>/<area>.md` and `<out_dir>/INDEX.md`), preserving a portable
table format while keeping `hub.db` as the sole authoritative store.
"""
import argparse, datetime, json, os, sys, urllib.parse, urllib.request

try:
    from . import core
except ImportError:
    HERE = os.path.dirname(os.path.abspath(__file__))
    if HERE not in sys.path:
        sys.path.insert(0, HERE)
    import core

BANNER = "<!-- GENERATED READ-ONLY PROJECTION FROM hub.db — DO NOT EDIT BY HAND (use `agent-needs ...` or `agent-hub need ...`) -->"


def _esc(val):
    return str(val or "").replace("|", "\\|").replace("\r", " ").replace("\n", "<br>")


def _fmt_ts(ms, fallback=""):
    if fallback:
        return _esc(fallback)
    try:
        return datetime.datetime.fromtimestamp(ms / 1000.0, tz=datetime.timezone.utc).strftime("%m-%d %H:%M")
    except Exception:
        return str(ms)


def _write_atomic(path, text, readonly=True):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if os.path.exists(path):
        try:
            os.chmod(path, 0o644)
        except OSError:
            pass
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    if readonly:
        os.chmod(path, 0o444)


def project_needs(hub_db_path, out_dir, areas=None, state="all", readonly=True, hub_url=None):
    """Project hub.db (or remote hubd HTTP) needs into `<out_dir>/<area>.md` + `<out_dir>/INDEX.md`."""
    if hub_url:
        qs = urllib.parse.urlencode({"state": state, "limit": 5000})
        with urllib.request.urlopen(f"{hub_url.rstrip('/')}/needs?{qs}", timeout=15) as resp:
            mat = json.loads(resp.read().decode("utf-8"))
    else:
        hub = core.connect(hub_db_path, readonly=True)
        try:
            mat = core.materialize_needs(hub, area=None, state=state)
        finally:
            hub.close()

    by_area = {}
    for it in mat["needs"]:
        if areas and it["area"] not in areas:
            continue
        by_area.setdefault(it["area"], []).append(it)

    os.makedirs(out_dir, exist_ok=True)
    summary = []
    for area in sorted(by_area):
        rows = by_area[area]
        open_c = sum(1 for r in rows if r["state"] == "open")
        closed_c = len(rows) - open_c
        lines = [
            BANNER,
            f"# Needs for {area} (read-only projection)",
            "",
            f"Projected from `hub.db` at log seq `{mat['head']}` · `{open_c}` open · `{closed_c}` closed.",
            "",
            "| ID | Opened | From | What is needed | Why | Done when | State |",
            "|---|---|---|---|---|---|---|",
        ]
        for r in rows:
            why_txt = r["why"]
            if r["notes"]:
                why_txt += "<br>" + "<br>".join(f"[{_fmt_ts(n['ts'])} {n['from']}] {n['text']}" for n in r["notes"])
            st_txt = "open" if r["state"] == "open" else f"done: {r['how'] or 'closed'}"
            lines.append(
                f"| {_esc(r['need_id'])} | {_fmt_ts(r['opened_ts'], r.get('opened_at', ''))} "
                f"| {_esc(r['from'])} | {_esc(r['what'])} | {_esc(why_txt)} "
                f"| {_esc(r['done_when'])} | {_esc(st_txt)} |"
            )
        out_path = os.path.join(out_dir, f"{area}.md")
        _write_atomic(out_path, "\n".join(lines) + "\n", readonly=readonly)
        summary.append({"area": area, "open": open_c, "closed": closed_c, "file": out_path})

    idx_lines = [
        BANNER,
        "# Colony Needs Index (read-only projection)",
        "",
        f"Log head: `{mat['head']}` · Areas: `{len(summary)}`",
        "",
        "| Area | Open | Closed |",
        "|---|---|---|",
    ]
    for s in summary:
        idx_lines.append(f"| [{s['area']}](./{s['area']}.md) | {s['open']} | {s['closed']} |")
    idx_path = os.path.join(out_dir, "INDEX.md")
    _write_atomic(idx_path, "\n".join(idx_lines) + "\n", readonly=readonly)
    return {"head_seq": mat["head"], "areas": len(summary), "files": summary, "index": idx_path}


def main():
    ap = argparse.ArgumentParser(description="Project hub.db or hubd need.* entries to read-only markdown")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--hub-db")
    g.add_argument("--hub-url")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--area", action="append", help="Filter to specific area(s)")
    ap.add_argument("--state", default="all", choices=["all", "open", "closed"])
    ap.add_argument("--writable", action="store_true", help="Do not chmod 0444 (for scratch tests)")
    args = ap.parse_args()
    res = project_needs(args.hub_db, args.out_dir, areas=args.area, state=args.state, readonly=not args.writable, hub_url=args.hub_url)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

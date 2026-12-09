#!/usr/bin/env python3
"""job-address: keep one stable `role:job-<slug>` mailbox pointed at each job's current agent.

When a long-running job rotates to a new session/generation, editing `jobs.json` and
running `job-address sync` re-points `role:job-<slug>` cleanly so peers never chase
ephemeral session IDs.

Example `jobs.json`:
{
  "deploy-owner": {
    "actor": "claude-deploy-v2",
    "runtime": "claude-code",
    "description": "Owns production deployments"
  }
}
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys
from typing import Any

from ..inbox.client import InboxClient


def slugify(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
    return s or "job"


def sync_jobs(jobs_file: Path, client: InboxClient, *, dry_run: bool = False) -> list[dict[str, Any]]:
    raw = json.loads(jobs_file.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("jobs.json must be a JSON object mapping slug -> {actor, runtime, description}")
    results: list[dict[str, Any]] = []
    for slug, spec in sorted(raw.items()):
        if not isinstance(spec, dict):
            continue
        addr = slug if slug.startswith("role:") else f"role:job-{slugify(slug)}"
        actors = spec.get("actors") or ([spec["actor"]] if spec.get("actor") else [])
        params = {
            "address": addr,
            "runtime": str(spec.get("runtime") or "any"),
            "enabled": bool(spec.get("enabled", True)),
            "allowed_actors": [str(a) for a in actors if str(a).strip()],
            "description": str(spec.get("description") or spec.get("title") or ""),
        }
        if dry_run:
            results.append({"dry_run": True, **params})
        else:
            res = client.call("roles.configure", params)
            results.append(res.get("role") or res)
    return results


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="job-address", description="Manage stable role:job-<slug> mailboxes.")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_sync = sub.add_parser("sync", help="Configure role:job-* mailboxes from a jobs.json file")
    p_sync.add_argument("--jobs-file", required=True)
    p_sync.add_argument("--config", required=True, help="agent-inbox client config JSON")
    p_sync.add_argument("--dry-run", action="store_true")

    p_ls = sub.add_parser("list", help="List configured roles from agent-inbox")
    p_ls.add_argument("--config", required=True)

    p_find = sub.add_parser("find", help="Search configured roles by keyword")
    p_find.add_argument("query")
    p_find.add_argument("--config", required=True)

    args = ap.parse_args(argv)
    client = InboxClient.from_config(args.config)

    if args.cmd == "sync":
        out = sync_jobs(Path(args.jobs_file).expanduser(), client, dry_run=args.dry_run)
        print(json.dumps({"synced": len(out), "roles": out}, indent=2))
        return 0

    roles = (client.call("roles.list", {}) or {}).get("roles") or []
    if args.cmd == "find":
        q = args.query.lower()
        roles = [r for r in roles if q in json.dumps(r).lower()]
    for r in sorted(roles, key=lambda x: str(x.get("address") or "")):
        kind = "lease" if r.get("lease_role") else "single-reader"
        actors = ",".join(r.get("actors") or []) or "-"
        print(f"{r.get('address'):32s}  {kind:13s}  actors={actors}  {r.get('description') or ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

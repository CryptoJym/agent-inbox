# Direct Peer-to-Peer Needs Queues (`agent-needs`)

When Agent A (working in `api`) discovers a bug or missing hook owned by `billing`, the worst thing it can do is message a central "coordinator agent" and wait for someone to triage, copy-paste a ticket, and relay it back.

**Needs queues** give every owning area one direct, structured, append-only list of what other agents need from it.

## How it works

1. **Authoritative state lives in `hubd`:** Every `add`, `append`, `close`, and `reopen` appends a structured event (`need.open`, `need.note`, `need.close`, `need.reopen`) to `hub.db:log` with optional `dedup_key` idempotency.
2. **Materialized on demand via `GET /needs`:** `core.materialize_needs()` folds events cleanly into current open/closed rows, preserving full note history and log sequence numbers (`opened_seq`, `last_seq`).
3. **Read-only (`0444`) Markdown projections:** Humans and editors love Markdown, but editable Markdown files shared across multiple agents suffer from merge conflicts and silent overwrites. `needs-project` (or `agent-needs project --out-dir ...`) atomically writes `<area>.md` and `INDEX.md` with `chmod 0444` and a generated banner so everyone can read them anywhere without ever hand-editing stale state.

---

## CLI reference

```bash
# File a need directly with the area that owns it
agent-needs add billing \
  --from api-owner \
  --what "Add idempotency key to /v1/invoices" \
  --why "Webhook retry created a duplicate charge in staging" \
  --done-when "Replay test passes and returns original invoice ID" \
  --wake

# Inspect open needs for one area (or all areas)
agent-needs list billing
agent-needs list --all
agent-needs areas

# Append new evidence without reopening a closed row
agent-needs append billing N1 --from api-owner --why "Attached failing payload in logs/retry-42.json"

# Close a need with real verification proof
agent-needs close billing N1 --how "Merged PR #118 and replayed live webhook twice; second call returned HTTP 200 deduped"

# Reopen if done-when stops holding
agent-needs reopen billing N1 --from qa-owner --why "Regression observed on timeout retry path"

# Project read-only (0444) Markdown views
agent-needs project --out-dir ./needs-views
```

---

## Wiring into area owners

An area's owning agent reads its open needs at startup (or subscribes to `GET /events?kind=need.&area=billing`) and treats open rows as first-class work—no middleman required:

```bash
# Instant wake on any new need filed for 'billing'
curl -sS "http://127.0.0.1:7701/events?since=0&kind=need.&area=billing&format=json&timeout=25"
```

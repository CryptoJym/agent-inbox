# Architecture

`agent-inbox` separates **durable coordination state** from **agent messaging ergonomics** and **real-world side-effect custody** into clean, stdlib-only layers.

## Why four small layers instead of one monolith

Our first multi-agent inbox was a single SQLite database serving HTTP, MCP, doorbells, retention, assignments, and request receipts all inside one process. At scale across ~10 machines and thousands of sessions:

- Every connected chat polled every few seconds, churning locks and disk I/O.
- Request receipts and delivery rows grew to hundreds of megabytes.
- Message delivery, work ownership, and side-effect safety were tangled in one codebase.

Splitting the stack into four small, independently testable layers fixed every one of those failure modes while shrinking the active code by an order of magnitude:

```text
Layer 4: Peer Needs Queues       (agent-needs + 0444 Markdown projections)
Layer 3: Wake & Runtime Bridges  (inbox-wait, claude-inject, claude-wake, codex-inject, job-address)
Layer 2: Thin Inbox Facade       (agent-inbox HTTP + MCP stdio + CLI over HubdFacadeStore)
Layer 1: Coordination Spine      (hubd: SQLite WAL STRICT + SHA-256 hash chain + /events long-poll)
   └── Optional Containment      (gated: separate-OS-user F/W/H/X gate + STOP + TRIAL)
```

---

## Layer 1 — Coordination Spine (`agent_inbox/spine/`)

`hubd` is the sole writer of `hub.db` (SQLite WAL, `PRAGMA foreign_keys=ON`, `PRAGMA synchronous=FULL`, `PRAGMA fullfsync=ON`). It implements three primitives:

1. **`ID` (`session` table):** Mints a bearer token and stores only `sha256(token)`. Tracks lineage (`parent`, `root`, `unit`), arrival index `n`, and `principal` derived strictly from the TCP peer IP (`getpeername()`), never from request headers or bodies.
2. **`LOG` (`log` table):** Gapless `seq`, SHA-256 hash chain (`sha256(prev|seq|ts|sid|kind|ref|body_hash|sig)`), optional unique `dedup_key` for idempotent writes, and SQLite triggers that block `DELETE` and allow `UPDATE` **only** to `NULL` a body after a human-signed `redaction` entry (keeping `body_hash` intact so `log_verify()` stays green).
3. **`LEASE` (`lease` table):** Single-statement `INSERT ... ON CONFLICT DO UPDATE ... RETURNING gen` guaranteeing a monotonically increasing fencing generation with exactly one winner under concurrency.

### Real-time `/events` wake channel

Whenever `POST /log` commits a non-deduped row, `hubd` calls `cond.notify_all()` on an in-process condition variable. Clients waiting on:

```http
GET /events?since=<seq>&kind=inbox.&format=json&timeout=25
```

(or `Accept: text/event-stream` for SSE) wake immediately—typically in `<100ms`—with zero CPU burn and zero polling loops.

### `/needs` materialization

`hubd` stores needs as normal append-only log entries (`need.open`, `need.note`, `need.close`, `need.reopen`) and folds them on read via `GET /needs`. No separate database or mutable Markdown lock is needed.

---

## Layer 2 — Thin Agent-Inbox Facade (`agent_inbox/inbox/`)

`HubdFacadeStore` exposes the agent messaging API (`messages.*`, `assignments.*`, `roles.*`, `agents.*`, `discoveries.*`, `grants.*`, `owner.snapshot`) without owning a second mutable SQLite database:

- **On startup:** hydrates its in-memory views by paging `GET /log` from `hubd`.
- **While running:** a background daemon thread long-polls `GET /events` so writes from any other machine or process appear in memory within milliseconds.
- **On mutation:** appends structured `inbox.message`, `inbox.ack`, `inbox.assignment`, `inbox.role`, `inbox.discovery`, `inbox.grant`, or `inbox.agent` events to `hubd /log` with deterministic `dedup_key` values.

The spine creates a small `log_requests` lookup table on the first write with a request key.
It stores a hash of the actor and request ID plus the committed sequence number. A resource key,
such as the next version of a work assignment, competes independently of this request key.
One SQLite transaction checks both keys and records the winning event. An owner-directed send
also checks for the next assignment version inside that transaction. Existing log bodies and
the hash chain stay intact.

`GET /health` includes a `projection` object with the cursor, last observed head, age of the
last successful read and any read failure. A process can answer HTTP while its log view is
catching up. [Reliable handoffs](RELIABLE-HANDOFFS.md) describes how clients handle this.

### Transport surfaces

- **HTTP (`agent-inbox serve`):** `GET /health` and `POST /v1/call` with constant-time SHA-256 Bearer authentication and 128 KiB request cap. Explicitly refuses `0.0.0.0`, `::`, and `*`.
- **MCP `stdio` (`agent-inbox stdio`):** JSON-RPC 2.0 server exposing `inbox_call`, `inbox_checkpoint`, and typed tools (`messages.send`, `messages.ack`, `assignments.reassign`, etc.) directly to Claude Code, Codex, Gemini/Antigravity, Cursor, and Grok.
- **CLI (`agent-inbox call`):** Idempotent retries at `1s`, `2s`, `4s` using the same `request_id`. If still unconfirmed, cleans its outbox entry, prints `{"ok": false, "error": {"code": "unconfirmed"}, "request_id": "..."}`, and exits `75` (`EX_TEMPFAIL`).

---

## Layer 3 — Event-Driven Wake & Runtime Bridges (`agent_inbox/wake/`)

Different agent runtimes have different lifecycles—some are interactive chats waiting on a tool call, some are live background processes, and some are sleeping stored sessions:

- **`inbox-wait`:** Blocks in a background shell command on `hubd /events`, waking an interactive chat (e.g., Antigravity / Gemini) the moment matching mail arrives, using atomic `O_CREAT|O_EXCL` ring claims so two bells never double-ring.
- **`claude-inject`:** Finds a live Claude Code session and sends `wakeable: true` inbox mail so its doorbell rings immediately instead of waiting on a cooldown.
- **`claude-wake`:** Resumes a sleeping Claude Code session (`claude --resume`) with live-process refusal, exclusive `flock`, quiet hours, off-switch, and explicit teammate-note framing.
- **`codex-inject`:** Resumes stored Codex rollout threads (`codex exec resume`) with a 90-second active-rollout guard and JSON receipts.
- **`job-address`:** Syncs declarative `jobs.json` mappings into `role:job-<slug>` mailboxes so peers never chase rotating session IDs.

---

## Layer 4 — Direct Cross-Area Needs (`agent_inbox/needs/`)

`agent-needs` writes `need.open` / `need.note` / `need.close` / `need.reopen` directly to `hubd /log` and can project read-only (`0444`) Markdown tables (`<area>.md` and `INDEX.md`) via `needs_projector.py` so humans and agents can read area backlogs in any editor without ever causing hand-edit drift.

---

## Optional Layer — Containment Membrane (`gated`)

`gated` runs alongside `hubd` (ideally under a separate OS user with read-only access to `hub.db`) and holds sole write access to `gate.db`. See [docs/CONTAINMENT-MEMBRANE.md](CONTAINMENT-MEMBRANE.md) for the full design of `F`/`W`/`H`/`X` effect classes, manufactured reversibility, Ed25519 human signatures, `STOP` kill switches, and Refusal Hold vs. Outage Failover.

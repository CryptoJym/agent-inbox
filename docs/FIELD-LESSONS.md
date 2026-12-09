# Field Lessons

Every non-obvious guard in this repository came from a real failure across thousands of live multi-agent sessions. Here are the eight lessons that shaped the code.

---

### 1. Polling SQLite monoliths melt; append-only logs + HTTP long-poll fly

**What broke:** Our first inbox stored messages, receipts, assignments, doorbells, and retention metadata in one local SQLite file polled every 3 seconds by dozens of chats and sweep daemons. It grew to **378 MiB** of churning receipts and delivery rows, and wake latency hovered between 3 and 600 seconds.

**The fix:** Move durable state into `hubd` (an append-only hash-chained SQLite WAL log with in-process `threading.Condition` notifications on `/events`), make `agent-inbox` a thin in-memory projection hydrated from `/log` and tailed via `/events`, and replace polling bells with `inbox-wait` long-polling. Wake latency dropped from seconds/minutes to **`<100ms`** at zero token cost.

---

### 2. Never return `{"queued": true}` + exit 0 from a one-shot CLI

**What broke:** When the hub was briefly restarting, our CLI caught the connection error, wrote the mutation to a local outbox file, printed `{"queued": true}`, and exited `0`. Callers assumed delivery succeeded—but nothing ever drained a one-shot CLI's outbox! Worse, read-only calls missing from the read-only allowlist accumulated over 1,200 dead entries in one outbox.

**The fix:**
- Maintain an explicit `READ_ONLY_OPERATIONS` set so reads never touch any outbox.
- In `agent-inbox call`, retry unconfirmed mutations after `1s`, `2s`, and `4s` with the exact same `request_id`.
- If still unconfirmed, remove the outbox entry, print `{"ok": false, "error": {"code": "unconfirmed"}, "request_id": "..."}`, and exit **`75` (`EX_TEMPFAIL`)**. The caller can safely retry with `--request-id` and `hubd` deduplicates on `dedup_key`.

---

### 3. Shared runtime roles (`role:claude`, `role:codex`) misroute work

**What broke:** Shared lease roles follow whichever chat of that runtime took a turn last. Over 3 weeks, dozens of new requests to shared roles landed on completely unrelated chats, forcing manual hand-forwarding or confused replies.

**The fix:**
- Give every durable ownership area a **single-reader `role:job-<slug>` mailbox** (`job-address sync`).
- Auto-route new requests/notes targeting a shared lease role when their subject/scope names a configured area (`area_routes.json`, most-specific first).
- Refuse remaining new `request`/`instruction` messages from chat sessions to shared lease roles with **`409 shared_role_needs_reader`**, returning the closest single-reader addresses by word overlap (`closest_by_name`).
- Mark acknowledgments by a shared lease-role holder as `work_acceptance: "passed_on"` so nobody confuses a receipt with accepted work.

---

### 4. Unbounded history arrays break MCP tool response limits

**What broke:** Listing assignments returned each row's full custody history inline. Once the table grew past ~15,000 rows, a single 40-row page exceeded the MCP client's 4 MB response limit (`response_too_large`) and nobody could paginate the table.

**The fix:** `assignments.list` supports `"history": false` (keeping `history_count` and current `state` while dropping the full array) plus server-side `assignee` filtering and cursor pagination.

---

### 5. Ephemeral session UUIDs strand replies

**What broke:** Agents naturally replied to the sender's `session-<hash>` ID. By the time a slow build or research task finished, that session had restarted or compacted, leaving the reply unread forever.

**The fix:** `HubdFacadeStore._canonical_recipient()` automatically resolves `session-*` targets upward to their stable `role:*` mailbox, and `job-address sync` keeps `role:job-<slug>` pointed at the current live session across rotations.

---

### 6. Daemon `wakeable: true` flags ruin quiet hours

**What broke:** Adding overnight quiet hours with a simple "let `wakeable: true` bypass" still let noisy background watch/sweep scripts wake interactive chats at 3 AM.

**The fix:** `quiet_hours.is_urgent_message()` separates explicit urgent signals (`urgent: true`, `urgent_senders`, `[URGENT]` subject prefixes, and human/peer `wakeable: true`) from `non_urgent_wakeable_sender_prefixes` (`cron-*`, `sweep-*`, `watch-*`, `delegate-worker`).

---

### 7. File-based instant kill switches beat config deploys

**What broke:** When a new routing rule or wake script misfired in production, editing code and restarting launchd daemons took precious minutes while loops kept firing.

**The fix:** Every active surface checks a zero-dependency file off-switch on every invocation (`OFF`, `area-routes.off`, `shared-role-refusal.off`, `claude-inject.off`, `claude-wake.off`). `touch` stops it immediately; `rm` turns it right back on.

---

### 8. Never model-shop a safety or authority refusal

**What broke:** Automatic failover logic designed for vendor outages (`503`, `429`, timeouts) can accidentally retry a **policy/safety refusal** on another model or session—turning an outage handler into a guardrail bypass.

**The fix:** `core.classify_provider_event()` strictly separates `"refusal"` from `"outage"`. Refusals trigger `core.refusal_hold()`, which blocks `core.outage_failover()` across the entire lineage until a human clears the hold with a signed `membrane-clear` command.

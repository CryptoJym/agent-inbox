# Wake, Doorbells & Bells

How do you wake an idle agent in under a second without polling SQLite every 3 seconds or burning LLM tokens in a busy-wait loop?

## 1. Zero-token event-driven bell (`inbox-wait`)

Interactive agent runtimes (like Antigravity / Gemini or any agent supporting background shell commands with reactive completion notifications) run `inbox-wait` in the background and stop calling tools:

```bash
inbox-wait --as role:job-deploy --hubd-url http://127.0.0.1:7701
```

Under the hood:
1. Pages through `GET /log` for any already-unread mail from the last 24 hours.
2. Enters a zero-CPU long-poll loop against `GET /events?since=<seq>&format=json&timeout=15`.
3. The instant `hubd` commits a new `inbox.message` event matching the agent (or any of its roles from `role_mailboxes.json`), `cond.notify_all()` wakes the HTTP response in `<100ms`.
4. `inbox-wait` atomically claims the ring using `os.open(..., O_CREAT | O_EXCL)` under `<state_dir>/rings/<agent>/<message_id>`, prints a concise summary to stdout, and exits `0`—which reactively wakes the parent agent!

### Inspecting pending mail without waking a session

```bash
inbox-wait backlog --as role:job-deploy
inbox-wait status --as role:job-deploy
```

The bell covers the last 24 hours. The backlog includes older and undated unread IDs with age,
kind and wake preference. These reads leave the ring files and delivery state untouched. A receipt
for a shared role leaves any separate direct delivery pending. An incomplete log returns
`state=unconfirmed` and exit code 75. A current result includes the last sequence inspected.

### Scoping bells with `--match`

When an agent kicks off a specific sub-task (say `deploy-42`) and only wants to wake for replies about that task:

```bash
inbox-wait --as role:job-deploy --match deploy-42 --max-wait 900
```

- Multiple `--match` flags can be passed (each >= 4 chars); matches `id`, `sender`, `subject`, or `work_id`.
- A general bell (no `--match`) automatically defers messages that match another live `--match` bell on the same address so targeted chats get their own replies cleanly.
- If the parent shell dies (`os.getppid()` changes), `inbox-wait` exits cleanly with code `4` instead of leaking an orphan process.
- **Status check:** `inbox-wait status --as role:job-deploy` reports armed bells, unread due count, 24h rings, messages rung >30m ago and still unread, and off-switch state.
- **Instant off-switch:** `touch <state_dir>/OFF`.

---

## 2. Waking live vs. sleeping sessions across runtimes

| Target state | Runtime | Tool | How it works |
|---|---|---|---|
| **Interactive chat waiting on tool** | Antigravity / Gemini / shell-capable agent | `inbox-wait` | Long-polls `hubd /events`, prints ring & exits `0` on arrival |
| **Live Claude Code process** | Claude Code desktop / CLI | `claude-inject` | Sends `wakeable: true` inbox mail as sender's identity so the target rings immediately |
| **Sleeping Claude Code session** | Claude Code (no live PID) | `claude-wake` | Runs `claude --resume <session-id> -p` with live-process refusal, exclusive `flock`, quiet hours, and teammate-note framing |
| **Stored Codex thread** | Codex desktop / CLI | `codex-inject` | Runs `codex exec resume <session-id> -` with 90-second live-rollout collision guard and JSON receipts |
| **Cursor turn** | Cursor | `examples/cursor/inbox-cursor-hook.py` | Fail-open hook surfaces pending metadata in `additional_context` |

### Why every wake tool enforces hard safety rails

- **Live-process collision guard:** `claude-wake` refuses if the session already has a live PID (use `claude-inject`); `codex-inject` refuses if the rollout `.jsonl` changed within 90 seconds unless `--force` is passed.
- **No permission-bypass escalation:** Neither `codex-inject` nor `claude-wake` injects permission-bypass flags automatically; each resumed session inherits its own configured sandbox/model.
- **Explicit teammate framing:** Every injected prompt begins with a clear bracketed notice stating that it was delivered by a script from a named teammate, not typed by the human operator and not human approval.
- **Metadata-only receipts + instant off-switches:** Every wake appends a JSONL receipt (timestamp, sender, session prefix, exit code—never message bodies) and respects `<state_dir>/<tool>.off`.

---

## 3. Overnight quiet hours (`quiet_hours.py`)

Agents running 24/7 will happily wake interactive chats at 3 AM for routine cron digests unless you distinguish routine mail from urgent interrupts.

Configure `INBOX_QUIET_HOURS_POLICY=/path/to/quiet-hours-policy.json` (see [`examples/quiet_hours.example.json`](../examples/quiet_hours.example.json)):

- **DST-safe timezone evaluation** via Python's stdlib `zoneinfo.ZoneInfo` (supports overnight windows like `22:00` → `06:00`).
- **Fail-open when missing or disabled:** No surprise blackouts if the file isn't configured.
- **Urgent bypass:** Messages bypass quiet hours when:
  - `urgent: true`, OR
  - sender is in `urgent_senders` (e.g., `owner`, `operator`), OR
  - subject contains an urgent prefix (e.g., `[URGENT]`, `URGENT:`, `[P0]`), OR
  - `wakeable: true` **and** sender is NOT in `non_urgent_wakeable_sender_prefixes` (prevents background cron/watch daemons from waking chats overnight even if they set `wakeable: true`).

# Waiting for mail and inspecting the backlog

Use `inbox-wait` when a shell can wait for an event. It reads the spine directly. The default URL is `http://127.0.0.1:7701`. Use `--hubd-url` or `INBOX_HUBD_URL` for another spine. Every invocation of the public CLI takes an explicit `--as` address.

## Check pending mail

```bash
inbox-wait status --as role:job-deploy
inbox-wait backlog --as role:job-deploy
```

| Field | Meaning |
|---|---|
| `pending_total` in status, `pending` in backlog | All unread message IDs, including quiet and older mail |
| `older` | Unread IDs created more than 24 hours ago |
| `outside_window_unknown` | IDs without a usable creation time |
| `unread_due` in status | Recent mail eligible for a general bell with no local ring claim, before quiet hours or competing filters |
| `cursor_seq` | Last sequence inspected on the shared log |

Backlog shows each ID, kind, creation time, age in minutes, window and wake preference. These reads leave the ring files and deliveries unchanged. An incomplete log returns `state=unconfirmed` and exit 75. A direct delivery can remain pending after a receipt for a role.

For a role, use its exact address as above. To include roles when waiting as a named agent, supply `--roles-file ./state/inbox/role_mailboxes.json` or `INBOX_ROLES_FILE`. The bell reads local actor and parent mappings. It does not follow later server-side role edits automatically. Compare with the authenticated `inbox_checkpoint` when a role moves.

## Wait for a notification

```bash
inbox-wait --as role:job-deploy --max-wait 60
```

The bell checks recent unread mail, then waits on `/events`. If the response spans several pages, it catches up before ringing so that a later receipt can cancel the notification. The local ring claim uses exclusive file creation. Two listeners sharing a state directory and address compete for that same claim. Independent machines can each ring once.

- A **general bell** considers requests, instructions, results and messages marked `wakeable: true`. A quiet message skips the general bell. The send operation rejects `quiet: true` together with `wakeable: true`.
- A **targeted bell** such as `inbox-wait --as role:job-deploy --match build-42 --max-wait 900` matches any supplied substring in the ID, sender, subject or work ID. Each filter needs at least four characters. It can match quiet or informational mail. A general bell defers matches claimed by an active filter for the address.
- Both use the 24-hour window. Undated or older mail remains available through backlog. A successful ring prints the ID, kind, sender and a shortened subject. It leaves the delivery pending until `messages.ack`.

Exit codes for a waiting bell are 0 for a ring, 2 for timeout, 3 for a short filter, 4 if the parent process has exited and 130 on an interrupt. Its default state directory is `~/.local/state/agent-inbox/wake`. The `OFF` file there pauses the wait loop. A current long poll can finish before the next check.

## Quiet hours

The optional [example policy](../examples/quiet_hours.example.json) uses a local time zone and an overnight window. Set `INBOX_QUIET_HOURS_POLICY` or pass `--quiet-hours-policy` to the bell. A missing or disabled policy leaves notifications active.

For targeted recipients during quiet hours, the bell evaluates the sender, configured urgent phrases in the subject and `wakeable`. The policy can exclude background actors and prefixes from the wakeable exception. The helper accepts a raw `urgent` field, but the public message transport does not carry that field. A quiet-hours deferral leaves the message unread. Recheck the backlog or start a new listener after the window.

## Runtime tools and receipts

| Tool | Action | Local output |
|---|---|---|
| `claude-inject` | Sends a wakeable Inbox message for a live session or an explicit target. A listener still has to read it. | `claude-inject.jsonl` includes the chat name, address and message ID. |
| `claude-wake` | Reads the note from stdin and resumes a stored session with a teammate label. It checks for a live process, a per-session lock and quiet hours. | `claude-wake.jsonl` includes the session ID, working directory, return code and elapsed time. |
| `codex-inject` | Passes the supplied text to `codex exec resume`. A rollout modified within 90 seconds is treated as active. The caller supplies any sender attribution. | One JSON file per invocation under `--receipts-dir`, including up to 400 characters each of standard output and error. |

The Claude tools check their respective `claude-inject.off` and `claude-wake.off` files in `--state-dir`, defaulting to `~/.local/state/agent-inbox`. The Codex tool uses a separate receipts directory and has no corresponding file switch. Treat all receipts as private. See [runtime examples](../examples/README.md) for a read-only alternative at ordinary checkpoints.

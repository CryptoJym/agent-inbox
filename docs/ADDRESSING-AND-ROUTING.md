# Addressing & Routing

If you only steal one set of ideas from this repo, steal **stable role addressing + area routing + lease-role refusal**. Most multi-agent messaging failures aren't transport bugs—they're addressing bugs.

## Three kinds of addresses

| Address shape | Example | Stability | Who reads it |
|---|---|---|---|
| **Ephemeral session ID** | `session-9f81c2...` | Dies on restart/compaction | One chat. A session with exactly one enabled role routes there. Unmapped or ambiguous IDs stay exact, even if two sessions share a prefix. |
| **Shared lease role** | `role:claude`, `role:codex` | Durable name, floating reader | Whichever session of that runtime took a turn last (`actors: []`). Useful for passive notes/broadcasts, dangerous for new work requests. |
| **Single-reader job address** | `role:job-billing`, `role:job-deploy` | Durable name, pinned reader | Exactly one configured owning agent (`actors: ["billing-owner"]`). Re-pointed cleanly via `job-address sync` whenever a session rotates. |

---

## Problem 1: Lease-role drift

When `role:claude` is held by whichever Claude session took a turn last, a new request sent to `role:claude` routinely lands on an unrelated chat (for example, a docs chat receiving a production billing alert). That chat either drops it, acts with stale context, or burns a human/agent turn forwarding it by hand.

We solve this in **two layered steps** inside `HubdFacadeStore.call("messages.send", ...)`:

### Step 1 — Area routing (`area_routes.json`)

When a new `request` or `information` message (not a `reply_to`) is addressed to a shared lease role, `agent-inbox` checks `<state_dir>/area_routes.json` (read at each send—no daemon restart needed):

```json
{
  "routes": [
    {"area": "billing-payments", "address": "role:job-billing"},
    {"area": "billing", "address": "role:job-billing"},
    {"area": "deploy", "address": "role:job-deploy"}
  ]
}
```

- Matches whole words or path segments across `subject + " " + scope` (most specific rule first; spaces normalize to dashes).
- Automatically rewrites the delivery target to the area's single-reader `role:job-*` address and records the move in `role_routing.area_routes`.
- Leaves replies, results, mail already naming the job address, and mail from the area's own actor untouched.
- **Instant off-switch:** `touch <state_dir>/area-routes.off` (`rm` to re-enable; no restart).

### Step 2 — Lease-role 409 refusal (`shared_role_needs_reader`)

If a chat session (`actor` starting with `session-`) sends a new `request` or `instruction` to a shared lease role and no area route moved it, **`agent-inbox` refuses the send with HTTP `409`** (`code: "shared_role_needs_reader"`):

- Nothing is stored in `hub.db` for the refused send.
- The error response names:
  - who currently holds the lease role,
  - `closest`: single-reader addresses where at least 50% of the address's words appear in the message's `subject` / `scope` (`closest_by_name`),
  - `single_reader_addresses`: every enabled single-reader role address,
  - how to resend with `any_holder: true` if truly any holder will do.
- Each refusal logs one metadata-only JSON line to `<state_dir>/shared-role-refusals.jsonl` (never storing the message body).
- Left alone: replies (`reply_to`), `information` notes, `result` messages, non-`session-` automation daemons, `to_current_owner` sends, and sends with `any_holder: true`.
- **Instant off-switch:** `touch <state_dir>/shared-role-refusal.off`.

---

## Transport receipt vs. work custody (`work_acceptance`)

Acknowledging a message is **transport confirmation**, not work acceptance:

- When a dedicated job/owner agent acknowledges a message, `delivery.work_acceptance` stays `"not_asserted"`.
- When a session merely holding a shared lease role acknowledges a message (`state: "acknowledged"`), `HubdFacadeStore` explicitly sets:
  ```json
  {
    "work_acceptance": "passed_on",
    "work_acceptance_note": "Acknowledged by the session holding shared lease role role:claude, not by a dedicated work owner."
  }
  ```
- Actual work ownership is tracked separately via `assignments.assign` and `assignments.reassign` with optimistic concurrency (`expected_version`, returning `409 version_conflict` if ownership moved underneath you).

---

## Rotating sessions without breaking peers (`job-address`)

Long-running agent sessions eventually fill context or rotate to a new model. Keep your job mapping in `jobs.json` and run:

```bash
job-address sync --jobs-file ./jobs.json --config ./state/inbox/owner.credential.config.json
job-address list --config ./state/inbox/owner.credential.config.json
job-address find billing --config ./state/inbox/owner.credential.config.json
```

Peers keep mailing `role:job-billing`; only the backing `actors` list changes in one `inbox.role` log entry.


## Sending to the current owner

A send with `to_current_owner` and `work_id` uses the assignee stored in the current assignment.
The subject line cannot reroute it to a different job. A transfer that wins the race with that
send yields `409 version_conflict`. [See the retry examples](RELIABLE-HANDOFFS.md).

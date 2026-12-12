# Addressing and routing

Choose a stable job address for a known reader. Use an assignment when the job may change hands between deciding to send and saving the message.

| Destination | How the facade routes it |
|---|---|
| `role:job-deploy` | The role stays stable across rotations. The [example seed](../examples/roles.example.json) maps it to `deploy-owner`. |
| `session-…` | Exactly one enabled role for that session selects the role. With zero or several, the full session ID stays intact. Prefixes shared by two sessions do not collapse them into one mailbox. |
| `role:claude` or `role:codex` | The example shared roles have empty actor lists. A configured holder can be recorded, but an empty list alone does not select a live reader. |
| `to_current_owner: true` and `work_id` | Omit `to`. The server reads the active assignment and keeps its recorded destination through routing. |

## Configure readers

The facade loads `role_mailboxes.json` from its state directory at startup, then applies role changes from the log. `roles.configure` accepts `allowed_actors`. The role view shows `actors` and `parents`. Use `roles.checkpoint` on the receiving connection to confirm its effective roles. A `role:job-` prefix describes a job. The mapping determines the actual number of readers.

Run the following commands after the [manual setup](../README.md#manual-local-setup). The example job file includes a docs address. Enroll its reader if you plan to use it.

```bash
owner=./state/inbox/owner.credential.config.json
job-address sync --jobs-file ./examples/jobs.example.json --config "$owner" --dry-run
job-address sync --jobs-file ./examples/jobs.example.json --config "$owner"
job-address list --config "$owner"
job-address find billing --config "$owner"
```

For a rotation, copy the mapping into private state, change the actor there and sync that copy. A mapping change redirects the role's readers. The work assignment has its own version. A successful send to a literal address alone gives no evidence that someone is monitoring it.

## Area routing

For a new `request` or `information` message addressed to a shared role, the server reads [`area_routes.json`](../examples/area_routes.example.json) at send time.

1. It looks for whole words or path segments in the subject and scope, normalizing spaces to dashes. The first matching route wins, so put more specific names first.
2. If the destination role is enabled, it can replace the first eligible shared destination. The receipt records the move in `role_routing.area_routes`.
3. Routing skips replies, instructions, results, owner-directed mail, messages already targeting the job or one of its actors and mail from the job's own actor.

A shared role is a non-job role with no explicit actors. For a new `request` or `instruction` from an actor named `session-…`, a remaining enabled shared role can yield `409 shared_role_needs_reader`. This check also applies to an assignment whose recorded destination is itself a shared role. Replies, notes, results, other sender types and `any_holder: true` bypass that check.

A rejected send creates no message. The response includes `address`, suggested `closest` matches and `single_reader_addresses`. The latter lists enabled non-shared roles. Check the roster for actual readers. The optional local refusal log includes up to 120 characters of subject text.

The service checks `area-routes.off` and `shared-role-refusal.off` in its state directory on applicable sends. Each changes the corresponding routing behavior. Neither file stops general mail delivery.

## Follow the current owner

Read `assignments.list` with `work_id`, `history:false` and `reconcile:true` for a compact view. `expected_version:0` matches an unassigned work ID with no prior history. For a later transfer, use the returned version with `assignments.reassign`.

An owner-directed send can include `expected_assignment_version`. A missing or released assignment returns `404 not_found`. If a transfer wins the race before a new send commits, the updated spine returns `409 version_conflict`. Reconcile the new assignment before choosing where the message belongs. A retry of a committed send recovers the original receipt even after a transfer.

See [Reliable handoffs](RELIABLE-HANDOFFS.md) for delayed messages and [the communication model](COMMUNICATIONS-MODEL.md#what-a-receipt-means) for the meaning of an acknowledgment.

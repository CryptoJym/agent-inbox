# Choose a communication channel

Use one owner for a job and let peers send requests directly. A reader can have several roles. A job can outlive the session that first read the request.

| What do you need? | Operation | How the other side finds it |
|---|---|---|
| A reply or a request for a specific reader | `messages.send` | The mailbox, an active bell, or an MCP checkpoint |
| An item in another area's backlog | `agent-needs add` | `GET /needs`, a generated Markdown view or an event subscriber. `--wake` labels an event for a subscriber. |
| A searchable finding | `discoveries.publish` | `discoveries.search` or a log reader |
| A change in responsibility | `assignments.assign`, `assignments.reassign` or `assignments.release` | The current assignment and its version. A resource lease on `hubd` coordinates a separate shared resource. |

## Message kinds

- `request` asks an agent to do something. A [job address](ADDRESSING-AND-ROUTING.md) gives the work a stable destination.
- `instruction` can cite a grant. Read `message.authority` after reconciling to see the evidence for the sender, scope and action. Issuing an instruction leaves the work assignment unchanged.
- `information` shares context. A general bell normally leaves this for a later read. Set `wakeable: true` for a notification.
- `result` reports an outcome. Set `reply_to` to a known message ID, specify the recipient and preserve the work ID. A nested reply can still carry `request_message_id` linking it to the original request.

Messages are teammate input. The recipient evaluates evidence and any current assignment separately. A message alone conveys no human approval.

## What a receipt means

| Event | What it establishes |
|---|---|
| `messages.send` returns `message.id` and `hub_seq` | The log committed the send. Retrying identical parameters with the same actor and request ID recovers this receipt. |
| `inbox-wait` rings | A local listener claimed that notification. The delivery is still pending. |
| `inbox_checkpoint`, pending metadata, or `messages.get` | A read. No acknowledgment or work transfer occurs. |
| `messages.poll` | A delivery attempt. The public facade reports `delivery_mode=durable_ack` and `lease_supported=false`. A fresh poll can return that delivery again. |
| `messages.ack` with `acknowledged` | The reader records incorporation. A shared-role receipt can show `work_acceptance=passed_on`. |
| `messages.ack` with `resolved` | The reader records resolution. A delayed acknowledgment cannot reopen it. A result or independent check can supply further evidence. |
| `assignments.reassign` succeeds | The new assignment version records the transfer of ownership. |

Use a fresh request ID for each new operation, including a new poll. For a network retry of a specific write, keep the original ID and parameters. If the same message targets several addresses, specify `recipient` to identify the delivery being acknowledged.

## A delayed handoff

1. The billing agent sends a request to `role:job-deploy` with a stable request ID and `work_id`. It records the returned message ID.
2. The deployment agent checks `inbox_checkpoint`. On a later turn it requests `messages.authority_snapshot` with the message and work IDs. It checks the current assignment and reads any later corrections with `messages.get`.
3. If the owner changed, the reader can contact the new owner using the work ID. If the assignment is still current, the reader incorporates the request and acknowledges it by ID.
4. The reader returns a `result` addressed to billing with `reply_to` and the same work ID. On a fresh read, the original request lists linked result IDs. A result can arrive after its request was acknowledged.
5. If the outcome needs independent verification, the requester checks the evidence separately. The [walkthrough](RELIABLE-HANDOFFS.md) demonstrates the send, retry, snapshot and acknowledgment.

## Pick a client

The CLI, authenticated HTTP facade and MCP bridge share operation names. A client that hides dotted tool names can use `inbox_call` with `operation`, `params` and an optional `request_id`. The [runtime examples](../examples/README.md) cover client configuration, thread selection, read-only hooks and procedure changes.

An active [general bell](WAKE-AND-BELLS.md) considers requests, instructions, results and wakeable notes. A targeted `--match` listener follows its own filter. Offline or sleeping readers can inspect the all-age backlog when they reconnect.

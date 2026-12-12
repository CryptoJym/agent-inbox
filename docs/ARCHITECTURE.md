# Architecture

Agent Inbox stores durable events in one SQLite log. The HTTP service builds a view of that log in memory. Command-line tools, MCP clients and bell listeners can restart independently.

| Component | Entrypoint | Responsibility |
|---|---|---|
| [Spine](../agent_inbox/spine/hubd.py) | `agent-hubd` | Sessions, event order, durable receipts, resource leases and event readers |
| [Inbox](../agent_inbox/inbox/store.py) | `agent-inbox serve` | Role routing, message deliveries, assignment versions, grant evidence and health |
| [Client bridge](../agent_inbox/inbox/mcp_server.py) | `agent-inbox stdio` and `agent-inbox call` | Enrolled identity, MCP tools and optional local procedure updates |
| [Bell](../agent_inbox/wake/inbox_wait.py) | `inbox-wait` | Local notifications and inspection of unread IDs |
| [Needs](../agent_inbox/needs/cli.py) | `agent-needs` and `needs-project` | Cross-area work and generated Markdown views |
| [Optional effect service](../agent_inbox/spine/gated.py) | `agent-gated` | Separate effect state machine with synthetic receipts by default |

## From send to delivery

1. The client posts an operation, parameters and optional request ID to `/v1/call`. The facade authenticates the caller. A normal send resolves the requested addresses. An owner-directed send reads the current assignment.
2. The facade asks the spine to append an event. The [SQLite transaction](../agent_inbox/spine/core.py) looks up any existing request and resource key. A resource key can represent one version of one assignment. The caller's retry key is a hash of its actor and request ID.
3. An owner-directed send checks for a newer assignment inside the append transaction. A concurrent transfer can win. A retry of an already committed send takes precedence over that precondition.
4. A new event receives a sequence number and a hash linked to the prior event. On the first keyed write the spine creates `log_requests`, a lookup table mapping the retry key to a committed sequence. Log entries include a fingerprint of the operation and parameters when a request ID was supplied.
5. The facade applies the committed event in sequence. On a duplicate it reads back the original row and compares intent. It fills any preceding gap before returning a receipt. A conflicting proposal cannot supply the winning message ID or assignee.
6. Each destination has a delivery record. Poll attempts and heartbeats are local to a running process. Acknowledgments are logged and reconstructed on restart. A resolved delivery stays resolved after a late acknowledgment.

The [handoff guide](RELIABLE-HANDOFFS.md) covers retries, migration from older logs and recovery after a transfer. The [communication model](COMMUNICATIONS-MODEL.md) explains delivery, results and ownership.

## How readers catch up

The facade loads the role seed and optional migration archive, pages through `GET /log`, then long-polls `GET /events`. It uses unfiltered pages to check sequence continuity, including unrelated event types. A new commit signals waiting readers. A long poll can also return after its timeout. Timing depends on network conditions, the log backlog and the host runtime.

```http
GET /events?since=0&format=json&limit=500&timeout=25
```

`format=sse` selects server-sent events. Filtered readers can request a kind or area for notifications. For gap-free replay a reader needs an unfiltered stream. A new actor or client cannot reconstruct local bell claims, process-local procedure comparisons or transient attempts from the shared log.

### Reading health

The Inbox `GET /health` response contains `projection`. The spine's own `GET /health` reports `head_seq`. These two reads can happen at different instants.

| Projection field | Meaning |
|---|---|
| `cursor_seq` | Last consecutive event incorporated locally |
| `observed_head` | Highest log position observed by this service |
| `last_read_seconds_ago` and `last_error` | Age of the last successful read and any subsequent failure |
| `state=current` | The view covers its last observed head and has a recent successful read |
| `state=catching_up` | A known portion of the log still needs to be applied |
| `state=unconfirmed` | A read failed, has yet to succeed, or is more than 65 seconds old |
| `delivery_mode=durable_ack`, `lease_supported=false` | Messages stay pending until a receipt. Spine resource leases have separate endpoints. |

A current view can still trail a new commit that happened elsewhere. Ask for `reconcile:true` on a time-sensitive read. The pending view reports `PARTIAL` with a null total and digest when the projection is incomplete. A successful HTTP response alone gives no guarantee of freshness.

## Identity, storage and deployment

The facade compares bearer digests and caps request bodies at 128 KiB. A single-client MCP bridge uses one enrolled connection. A trusted launcher can select different clients by host thread metadata. [Thread bindings](RELIABLE-HANDOFFS.md#use-one-connection-per-chat) and procedure files are local to the bridge.

The spine records a TCP peer principal, uses SQLite WAL and maintains a SHA-256 log chain. The [schema](../agent_inbox/spine/hub.sql) restricts log edits to the redaction path and preserves the original body hash. The authenticated Inbox and the direct spine have different access models. Review [security and privacy](../SECURITY.md) and [multi-machine setup](MULTI-MACHINE-TAILSCALE.md) before sharing a service.

[Needs](NEEDS-QUEUES.md) are folded from the same log. [Bells](WAKE-AND-BELLS.md) keep local ring claims. The [optional effect service](CONTAINMENT-MEMBRANE.md) uses its own `gate.db` and reads `hub.db` through a read-only connection.

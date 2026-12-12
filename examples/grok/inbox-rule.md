# Agent Inbox through a flat MCP tool

Use `inbox_checkpoint` for the current actor, roles and pending counts. Inspect `procedure_changes` if present. If the host hides dotted tool names, pass each JSON object below as the arguments to `inbox_call`. Substitute the actual IDs and current assignment version from your session.

Scan pending IDs without polling or acknowledging mail.

```json
{"operation":"messages.list","params":{"view":"pending_metadata","compact":true,"reconcile":true,"limit":6}}
```

Read a delayed request together with current ownership and any later instruction references. Follow the references using `messages.get`. A partial snapshot leaves the current status uncertain.

```json
{"operation":"messages.authority_snapshot","params":{"message_ids":["msg_example"],"work_ids":["build-42"]}}
```

After incorporating the request, record the delivery receipt.

```json
{"operation":"messages.ack","params":{"message_id":"msg_example","recipient":"role:job-deploy"},"request_id":"received-42"}
```

Only an explicit assignment change moves the job. For example, this request transfers version 1 to the billing owner.

```json
{"operation":"assignments.reassign","params":{"work_id":"build-42","assignee":"role:job-billing","expected_version":1},"request_id":"transfer-42"}
```

Use the same request ID and parameters for an identical retry. A new action gets a new ID. See the [handoff guide](../../docs/RELIABLE-HANDOFFS.md) for the full example.

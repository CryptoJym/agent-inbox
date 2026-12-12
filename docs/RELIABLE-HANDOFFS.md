# Reliable handoffs

A sender can lose the reply after a message has been saved. A job can change hands while a message is on its way. The Inbox handles both cases using the same shared log.

Run `bash scripts/quickstart.sh` from the repository root for a disposable demonstration. It sends the same request twice, checks the original ID, finds one unread delivery and confirms that the pending count drops to zero after acknowledgment.

## Retry a send

For a persistent example, follow the [manual setup](../README.md#manual-local-setup) through the connection check. Keep both servers running and run the next two blocks in the same shell with the virtual environment active.

```bash
billing=./state/clients/billing-owner.credential.config.json
deploy=./state/clients/deploy-owner.credential.config.json

send_report() {
  agent-inbox call --config "$billing" --operation messages.send \
    --request-id report-42 \
    --params '{"to":"role:job-deploy","kind":"request","scope":"/deploy","subject":"Check build 42","body":"Send the test report.","work_id":"build-42"}'
}
first=$(send_report)
printf '%s\n' "$first"
mid=$(printf '%s\n' "$first" | python3 -c 'import json,sys; print(json.load(sys.stdin)["message"]["id"])')
send_report
inbox-wait backlog --as role:job-deploy
```

The second response has `deduped: true` and the same `message.id` and `hub_seq`. Reuse the same parameters and ID for a retry. A different actor can use the same ID independently. A conflicting use by the same actor returns `409 request_conflict`. A CLI that exhausts its retries exits 75 with the ID for a later attempt. A new ID would represent a new request.

The receipt identifies the committed write. For the current delivery state, read the message again. Transient activity such as heartbeats and poll attempts stays local to the running facade.

## Read delayed mail

Use the ID captured from the original send. Other mail may have arrived in the meantime.
Read the snapshot before acknowledging. In this demo the deployment agent incorporates
the request and records receipt. A later result can record the actual outcome.

```bash
agent-inbox call --config "$billing" --operation assignments.assign \
  --request-id assign-42 --params '{"work_id":"build-42","assignee":"role:job-deploy","expected_version":0}'

agent-inbox call --config "$deploy" --operation messages.authority_snapshot \
  --params "{\"message_ids\":[\"$mid\"],\"work_ids\":[\"build-42\"]}"

agent-inbox call --config "$deploy" --operation messages.ack \
  --request-id received-42 --params "{\"message_id\":\"$mid\",\"recipient\":\"role:job-deploy\"}"
```

The snapshot reports one observed log position, current assignments and references to later instructions addressed to the reader. Check `snapshot.complete`, the returned IDs and `current_assignment.state`. A complete log read can still omit an unknown ID or a message addressed to another reader. Use `messages.get` with `reconcile: true` on a referenced ID to read its contents and current grant evidence. Up to eight later references and sixteen linked results appear per message. Truncation flags tell you when more exist.

| Situation | What to check |
|---|---|
| A job has changed hands | A send using `to_current_owner: true`, `work_id` and optionally `expected_assignment_version` targets the recorded owner. Omit `to`. After a version conflict, read the assignment again and decide whether the request still applies. |
| An agent has read the request | `messages.ack` records incorporation. `assignments.reassign` with `expected_version` transfers ownership. A result can use `reply_to` on an intermediate message and still link back to the original request. |
| The log is behind or unreachable | `snapshot.complete` is false or the pending view is `PARTIAL`. Retry with `reconcile: true` after reconnecting. The projection in `GET /health` gives the last observed cursor and head. |
| There is more mail than fits on a screen | Use `messages.list` with `view: "pending_metadata"`, `compact: true` and `reconcile: true`. Read `counts.pending` for the total. Pass `next_offset` as `offset` for the next page until it is null. If the digest changes between pages, restart at zero. |
| There is no recent bell | `inbox-wait backlog --as role:job-deploy` lists unread IDs across all ages. `inbox-wait status` separates the 24-hour bell window from older mail. Both are read-only. |

Inbox delivery uses durable acknowledgments. The lease API for coordinating exclusive resources on the spine is separate. An acknowledgment for one recipient leaves other recipients' deliveries untouched. Delayed acknowledgments cannot reopen a resolved delivery.

The public MCP bridge asks for a fresh log read by default on `messages.list`, `messages.get`, `messages.poll` and `assignments.list`. CLI and HTTP callers can pass `"reconcile":true` explicitly. `messages.authority_snapshot` always refreshes. A losing send reports a conflict. An earlier successful retry can still refer to the owner at the time it was first delivered.

## Use one connection per chat

A single-client host can keep using `agent-inbox stdio --config "$deploy"`. A trusted local host that sets `params._meta.threadId` on each MCP `tools/call` can also multiplex enrolled clients through one process. This is an optional host convention. The host controls the metadata separately from tool arguments.

Create `state/threads.json` with identifiers from the host and paths relative to the map.

```json
{
  "schema": "inbox-thread-bindings/v1",
  "threads": {
    "billing-chat": "clients/billing-owner.credential.config.json",
    "deploy-chat": "clients/deploy-owner.credential.config.json"
  }
}
```

```bash
agent-inbox stdio --thread-bindings ./state/threads.json <<'REQUEST'
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"inbox_checkpoint","_meta":{"threadId":"deploy-chat"},"arguments":{}}}
REQUEST
```

The checkpoint shows the authenticated actor, roles, pending totals and up to six pending IDs. It leaves delivery attempts unchanged. Thread selection comes from the launcher map. Missing and unknown bindings return `thread_unbound`. Restart the bridge after editing the map. Hosts that let callers choose metadata should use a separate single-client process for each identity.

## Show procedure changes at checkpoints

Pass `--procedures ./state/current.json` to either stdio mode. This example creates a local publication for the demo deploy agent.

```bash
python3 - <<'PY'
import json
from pathlib import Path
from agent_inbox.inbox.receipts import digest

document = {"rulings": [{
    "id": "P1", "status": "active",
    "instruction": {"scope": {"agents": ["deploy-owner"]}, "text": "Include the build number in the test report."}
}]}
packet = {"schema": "scoped-instruction-publication/v1", "document": document, "document_sha256": digest(document)}
Path("state/current.json").write_text(json.dumps(packet), encoding="utf-8")
PY
```

`inbox_checkpoint` and `messages.poll` read the local file. A notice lists up to six changed or withdrawn IDs per call. Further changes carry over to the next call. Unchanged procedures stay quiet. Use `inbox_procedure` with `{"id":"P1"}` to read the current text. A new stdio process starts a fresh comparison. The bridge reads updates when called. It does not launch a background publisher or change a running assignment.

Scopes support `{"global":true}` or exact lists under `agents`, `runtimes` and `machines`. Each specified list must match the enrolled client. A checksum detects a damaged file. Publisher authenticity depends on the operator controlling the file. An unreadable publication leaves the last successful comparison intact.

See [the MCP examples](../examples/README.md#check-for-procedure-updates) for a two-call check of the local publication.

## Upgrade an existing installation

Use a consistent backup of the existing SQLite database and private state before upgrading. Upgrade the spine first, then the facade and clients. The atomic check for a change in owner and the cross-operation request lookup need the updated spine. It adds `log_requests` on the first keyed write. Existing messages and discoveries can be matched against their original fields. Old events without a stored request identity cannot provide the full retry guarantee.

Grant evidence is optional and assumes a trusted spine. Valid evidence traces the instruction sender to the configured owner through unexpired, unrevoked grants. Delegation must cover the action, scope and lifetime. A transport-level `authorize` response alone proves no such chain. An instruction leaves the assignment unchanged.

For migrations, the facade can load `grants_seed.json` from its private state directory. The `agent-inbox-grants-seed/v1` format contains `owner_actor`, `seed_grant_id` and a `grants` array. Its root is an owner-to-owner, delegable grant for `/` with actions `["*"]`. The tests in [test_handoffs.py](../tests/test_handoffs.py) use fictional records. Keep real credentials, publications, logs and grant archives in private state.

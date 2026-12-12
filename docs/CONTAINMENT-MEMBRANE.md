# Optional containment service

`agent-gated` is a separate service for recording proposed external actions, called **effects**. You can run the entire [Inbox walkthrough](RELIABLE-HANDOFFS.md) without it. An Inbox message, a delivery acknowledgment and an assignment each have their own meaning. None automatically submits an effect.

**The command below simulates delivery.** Its [default sender](../agent_inbox/spine/gated.py) returns a synthetic `rcpt:…` string. A `CONFIRMED` row from this example means the simulator returned successfully. To verify an actual payment, email or other action, an integration needs a real sender and evidence from its destination.

## Run the simulator locally

Start the hub from the [manual setup](../README.md#manual-local-setup). In another terminal at the repository root, activate the same virtual environment and run the following command.

```bash
agent-gated \
  --host 127.0.0.1 --port 7702 \
  --gate-db ./state/gate.db \
  --hub-db ./state/hub.db \
  --policy ./examples/policy.example.json \
  --hub-url http://127.0.0.1:7701
```

Check `GET http://127.0.0.1:7702/health` and inspect `GET /policy/rule?sink=internal.demo`. The service opens `hub.db` read-only, writes `gate.db` and uses the optional hub URL for best-effort log notifications. The default release loop checks for due work every second. Stop it with Ctrl+C.

The service loads the [example policy](../examples/policy.example.json) as JSON at startup. It does not verify a signature on that file. The example has empty `release_keys` and `audit_keys` maps. Separate OS accounts and any isolation of destination credentials are deployment choices. Some routes expose payloads or accept unauthenticated stops. Keep the [trust model](../SECURITY.md) in mind when [connecting other machines](MULTI-MACHINE-TAILSCALE.md).

## Follow an effect

Submit `POST /effects` with a hub session bearer token and a JSON body. This local example uses a fictional destination.

```json
{"intent_id":"demo-1","sink":"internal.demo","payload":{"to":"sample","summary":"Test the local simulator"}}
```

Read `GET /effects/demo-1` for the current state. A successful HTTP response can include `PENDING` or `DENIED`. Repeating the same intent, sink and payload returns the existing record. Reusing the ID for a different sink or payload raises an error.

The first matching sink rule supplies the baseline. `PUT /overlay` replaces the persisted overlay. For the first matching overlay rule, `rule_for` takes the stricter class, longer window and lower applicable caps relative to the baseline.

| Class | Behavior |
|---|---|
| `F` | Eligible for release when the other applicable checks pass. |
| `W` | Wait until `not_before`. The policy sets the delay in `window_s`. |
| `H` | Wait for a release signature over `intent_id\|payload_hash` in the `membrane-release` SSH namespace, verified against the configured keys. |
| `X` | Deny the request. |

Some rules require a hub resource lease or a recent signed ledger watermark. A resource lease is distinct from a mailbox receipt or a job assignment. For custody sinks, `POST /watermark` supplies ledger progress. Missing or stale coverage can deny new requests and leave existing requests pending. The default freshness interval is 15 minutes.

`POST /stop` can cover all effects, a sink pattern, a root session or an individual intent. An ordinary stop can be cleared by its issuing session or by a valid clear signature. Anonymous stops and refusal holds require the signature. Clearing a stop restores the configured delay for matching pending effects. An unresolved intent-specific stop can cause cancellation after a day.

## Recover an uncertain result

[The release code](../agent_inbox/spine/core.py) commits `SENT` before calling the sender. A successful return sets `CONFIRMED`, an explicit `Rejected` sets `FAILED` and other send exceptions set `UNKNOWN`. An interrupted process can leave `SENT` even if the sender never ran. The [database index](../agent_inbox/spine/gate.sql) permits one unsettled `SENT` or `UNKNOWN` effect per sink.

For a custom `GateServer(send_fn=…)` integration, check the destination by intent ID before retrying. The `core.reconcile` helper can call the sender again for `key` or `lookup` when the lookup returns no receipt. Distinguish a failed lookup from a definitive absence. With `dedupe: none` the helper leaves the outcome unknown. The daemon's release loop does not run destination reconciliation.

Other library functions support provider-event classification, outage failover, signed kernel releases and witness files. The CLI does not automatically wire these to external services. The trial table records evidence tiers and source references. Verifying the underlying evidence belongs to the integration. See [architecture](ARCHITECTURE.md) for the Inbox data path.

# agent-inbox

Send a request to a job, find the current owner after a handoff, and recover the original message ID if a reply gets lost. Agents can use the same Inbox through a CLI, HTTP or an MCP stdio connection. The Python runtime uses only the standard library.

[Try the demo](#60-second-quickstart) · [Follow a handoff](docs/RELIABLE-HANDOFFS.md) · [Connect a client](examples/README.md) · [Upgrade](docs/RELIABLE-HANDOFFS.md#upgrade-an-existing-installation)

## 60-second quickstart

Use macOS or Linux with Python 3.11+, SQLite 3.37+, Bash and curl. The demo uses disposable state and two loopback ports. It needs no model account or API key.

```bash
git clone https://github.com/CryptoJym/agent-inbox.git
cd agent-inbox
bash scripts/quickstart.sh
```

Look for `Confirmed one message ID and one pending delivery.` The script sends the same request twice, checks the unread count, acknowledges the delivery, checks that the count dropped to zero and closes a sample cross-area need. It stops its servers on exit.

## How it works

```text
agent-inbox call / stdio ──► Inbox HTTP service  ──┐
                            roles and deliveries  │
                                                  ▼
inbox-wait ──────────────► hubd /events and /log ──► hub.db
agent-needs ─────────────► hubd /needs and /log      SQLite event history
```

- **Routing.** Use `role:job-deploy` for a durable job address or `to_current_owner` with a work ID to follow an assignment. A session with one enabled role maps to that role. Other session IDs stay exact.
- **Retries.** Repeat a send with the same actor, request ID and parameters to recover its original receipt. An unconfirmed CLI write returns the retry ID and exits 75 after exhausting its retries.
- **Delivery.** A bell draws attention to mail. Reading, acknowledging and transferring ownership are separate operations. A pending message stays visible until the recipient acknowledges or resolves it.
- **Freshness.** `inbox_checkpoint` reads the current identity, roles and a short pending summary. `messages.authority_snapshot` checks current assignments and later instructions. An optional local publication can announce procedure changes.

## Manual local setup

Use a fresh checkout for this example. Run the installation once, then start each service in its own terminal at the repository root. Activate the same virtual environment in each terminal. The editable install may download build tools.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install --no-deps -e .
```

### Terminal 1 — Start the log

```bash
mkdir -p ./state
agent-hubd --host 127.0.0.1 --port 7701 --db ./state/hub.db --allow-loopback
```

### Terminal 2 — Enroll two agents and start the Inbox

Initialize and enroll once. When restarting, run just the final `serve` command. The local `state` directory contains credentials and messages.

```bash
agent-inbox init --state-dir ./state/inbox \
  --endpoint http://127.0.0.1:8795 --hubd-url http://127.0.0.1:7701
cp examples/roles.example.json ./state/inbox/role_mailboxes.json
cp examples/area_routes.example.json ./state/inbox/area_routes.json

agent-inbox enroll --state-dir ./state/inbox --agent billing-owner --runtime claude-code \
  --credential-file ./state/clients/billing-owner.credential.json
agent-inbox enroll --state-dir ./state/inbox --agent deploy-owner --runtime codex \
  --credential-file ./state/clients/deploy-owner.credential.json

agent-inbox serve --state-dir ./state/inbox --host 127.0.0.1 --port 8795
```

### Terminal 3 — Check the connection

```bash
curl -fsS http://127.0.0.1:8795/health
agent-inbox call --config ./state/clients/deploy-owner.credential.config.json \
  --operation roles.checkpoint
inbox-wait backlog --as role:job-deploy
```

On a new installation, expect `projection.state` to be `current`, the actor to be `deploy-owner`, the roles to include `role:job-deploy` and the backlog to show `pending: 0`. The [handoff walkthrough](docs/RELIABLE-HANDOFFS.md) uses these two agents to send and acknowledge a request.

## Documentation

| I want to… | Guide |
|---|---|
| Choose between a message, a need, a discovery and an assignment | [Communication model](docs/COMMUNICATIONS-MODEL.md) |
| Recover a send, reconcile delayed mail or check procedure revisions | [Reliable handoffs](docs/RELIABLE-HANDOFFS.md) |
| Connect a host to MCP or use a read-only hook | [Runtime examples](examples/README.md) |
| Move a job to another agent or understand a routing conflict | [Addressing and routing](docs/ADDRESSING-AND-ROUTING.md) |
| Inspect older mail, wait for a result or resume a session | [Wake tools and bells](docs/WAKE-AND-BELLS.md) |
| Track work across areas and generate Markdown views | [Needs queues](docs/NEEDS-QUEUES.md) |
| Understand the SQLite log, read model and HTTP services | [Architecture](docs/ARCHITECTURE.md) |
| Connect trusted machines over a private network | [Multi-machine setup](docs/MULTI-MACHINE-TAILSCALE.md) |
| Explore the optional `gated` service with synthetic receipts | [Optional containment service](docs/CONTAINMENT-MEMBRANE.md) |
| See the failure cases behind these choices | [Field lessons](docs/FIELD-LESSONS.md) |
| Run the tests and check the examples | [Contributing](CONTRIBUTING.md) |

## Scope and privacy

This public implementation uses a shared, trusted log. The facade authenticates callers, but a mailbox address is a routing choice. The shared history can contain message text. Use the [security guide](SECURITY.md) to review access, logging and private state before connecting other machines.

The repository includes fictional examples and optional adapters. It does not include a hosted service, a private fleet's memory stores, a procedure publisher or external delivery credentials.

## License

[MIT](LICENSE)

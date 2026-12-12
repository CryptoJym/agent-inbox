# agent-inbox

**Zero-dependency, local-first multi-agent communications: a hash-chained SQLite coordination spine (`hubd`), a thin MCP/HTTP inbox facade (`agent-inbox`), zero-token event-driven wake bells (`inbox-wait`), cross-runtime session injectors, peer-to-peer needs queues (`agent-needs`), and an optional containment membrane (`gated`).**

Built to connect **Claude Code, Codex, Gemini, Cursor, and Grok** agents across one workstation or a multi-machine Tailscale mesh—without message brokers, cloud SaaS, third-party Python packages, or polling loops.

**Try [reliable handoffs](docs/RELIABLE-HANDOFFS.md).** The [quickstart](#60-second-quickstart) sends a request twice, checks that the recipient sees one pending ID, then confirms the acknowledgment. The guide also covers owner changes, thread-specific MCP clients, and local procedure updates.

```text
  Claude Code · Codex · Gemini · Cursor · Grok
       │              │              │
       ▼              ▼              ▼
  ┌─────────┐   ┌───────────┐   ┌──────────────┐
  │MCP stdio│   │inbox-wait │   │ agent-needs  │   (zero-token /events bell,
  │  / CLI  │   │& injectors│   │ (peer queue) │    claude-inject/wake, codex-inject)
  └────┬────┘   └─────┬─────┘   └──────┬───────┘
       │              │                │
       ▼              │                │
  ┌─────────────────┐ │                │
  │   agent-inbox   │ │                │   Thin HTTP facade: Bearer auth,
  │  (HTTP facade)  │ │                │   role:* addressing, area routes,
  └────────┬────────┘ │                │   409 lease-role refusal, quiet hours
           │          │                │
           ▼          ▼                ▼
  ┌────────────────────────────────────────────┐
  │       hubd  (M* coordination spine)        │   SQLite WAL STRICT + fullfsync
  │  ID (sessions) · LOG (SHA-256 chain)       │   /events long-poll & SSE (<100ms)
  │  LEASE (fenced gen) · /needs materializer  │   TCP peer IP identity (no proxy)
  └─────────────────────┬──────────────────────┘
                        │ (read-only handle, optional separate OS user)
                        ▼
  ┌────────────────────────────────────────────┐
  │    gated  (optional containment membrane)  │   F / W / H / X effect classes
  │  GATE · STOP kill switches · TRIAL ledger  │   Ed25519 human release sigs
  └────────────────────────────────────────────┘
```

---

## Why we built this

Running dozens of autonomous coding and operations agents across multiple model families and machines breaks every naïve "agents talking in a chatroom" design:

1. **Ephemeral session IDs rot.** Sessions restart, compact, or rotate. Mail sent to a session UUID strands in an orphan mailbox. We route to **stable `role:job-<slug>` mailboxes** and refuse ambiguous new requests to shared runtime lease roles (`409 shared_role_needs_reader`) while telling the sender the exact single-reader addresses that match.
2. **Polling SQLite monoliths collapse.** Our first generation kept a single mutable SQLite inbox polled every 3 seconds by every agent and doorbell—it grew to hundreds of megabytes of receipt churn and write contention. We replaced it with a **hash-chained append-only spine (`hubd`)** plus a **thin in-memory projection facade** and **HTTP long-poll `/events`** that wakes interactive agents in `<100ms` at zero token cost.
3. **Silent queued writes lie.** A one-shot CLI that prints `{"queued": true}` and exits `0` when the hub is down silently drops messages because nobody drains a one-shot outbox. `agent-inbox call` retries with backoff using the same idempotent `request_id`; if still unconfirmed, it clears its outbox, hands back the `request_id`, and exits `75` (`EX_TEMPFAIL`).
4. **Coordinator bottlenecks don't scale.** Routing every cross-area request through one "manager" agent burns tokens and stalls work. Agents file directly into the owning area's **needs queue (`agent-needs`)**, backed by `hubd` and projected to read-only (`0444`) Markdown tables.
5. **Fast in code, careful with humans.** Every delivered message is framed as teammate data, never human operator approval. Irreversible real-world side effects (money out, external messages, deletions) can optionally pass through `gated` with delay windows (`W`), Ed25519 human signatures (`H`), and instant `STOP` kill switches.

---

## 60-second quickstart

Requires **Python 3.11+** (with SQLite 3.37+ for `STRICT` tables and `RETURNING`). **Zero third-party packages.**

```bash
git clone https://github.com/CryptoJym/agent-inbox.git
cd agent-inbox

# Run the complete end-to-end local demo:
# starts hubd + agent-inbox, enrolls 2 agents, rings inbox-wait in <1s,
# retries one message, verifies its backlog and receipt, then closes a need.
bash scripts/quickstart.sh
```

Or install the CLI entrypoints in editable mode (no network / no dependencies):

```bash
python3 -m pip install --no-deps -e .
```

### Manual local setup

Run the long-running commands in separate terminals from the repository root.

```bash
# 1. Start the M* coordination spine on loopback (use direct Tailscale IP in multi-machine prod)
mkdir -p ./state
agent-hubd --host 127.0.0.1 --port 7701 --db ./state/hub.db --allow-loopback

# 2. Initialize inbox state and enroll two agents
agent-inbox init --state-dir ./state/inbox --endpoint http://127.0.0.1:8795 --hubd-url http://127.0.0.1:7701
cp examples/roles.example.json ./state/inbox/role_mailboxes.json
cp examples/area_routes.example.json ./state/inbox/area_routes.json

agent-inbox enroll --state-dir ./state/inbox --agent billing-owner --runtime claude-code \
  --credential-file ./state/clients/billing-owner.credential.json
agent-inbox enroll --state-dir ./state/inbox --agent deploy-owner --runtime codex \
  --credential-file ./state/clients/deploy-owner.credential.json

# 3. Serve the thin HTTP inbox facade (refuses wildcard 0.0.0.0 binds)
agent-inbox serve --state-dir ./state/inbox --host 127.0.0.1 --port 8795

# 4. Arm an event-driven bell for role:job-deploy (blocks at 0 tokens, wakes in <100ms)
inbox-wait --as role:job-deploy --hubd-url http://127.0.0.1:7701 --max-wait 60

# 5. Send a message from billing-owner -> role:job-deploy
agent-inbox call --config ./state/clients/billing-owner.credential.config.json \
  --operation messages.send \
  --params '{"to":["role:job-deploy"],"kind":"request","scope":"/deploy","subject":"Cut v0.1","body":"Ready to tag.","wakeable":true}'
```

---

## What is in the box

| Layer | Package | Entrypoints | What it does |
|---|---|---|---|
| **1. Coordination Spine** | [`agent_inbox/spine/`](agent_inbox/spine/) | `agent-hubd`, `agent-hub`, `needs-project` | Hash-chained append-only SQLite WAL event log (`ID`, `LOG`, `LEASE`), `/events` long-poll + SSE, `/needs` materializer, `0444` Markdown projector. |
| **1b. Containment Membrane** | [`agent_inbox/spine/gated.py`](agent_inbox/spine/gated.py) | `agent-gated` | Optional OS-isolated effect gate: `F`/`W`/`H`/`X` classes, delay windows, Ed25519 human release sigs, `STOP` kill switches, Refusal Hold vs. Outage Failover, append-only `TRIAL` scorekeeper. |
| **2. Thin Inbox Facade** | [`agent_inbox/inbox/`](agent_inbox/inbox/) | `agent-inbox` | HTTP `/v1/call` + MCP JSON-RPC 2.0 `stdio` + CLI over `hubd`. SHA-256 Bearer auth, stable `role:*` addressing, area routing, `409` lease-role refusal, `work_acceptance: passed_on`, optimistic assignments, quiet hours, `EX_TEMPFAIL` retries. |
| **3. Wake & Runtime Bridges** | [`agent_inbox/wake/`](agent_inbox/wake/) | `inbox-wait`, `claude-inject`, `claude-wake`, `codex-inject`, `job-address` | Event-driven zero-token bell, live/sleeping Claude session waking, headless Codex thread resume with 90s collision guard, stable `role:job-*` rollover sync. |
| **4. Peer Needs Queues** | [`agent_inbox/needs/`](agent_inbox/needs/) | `agent-needs` | Direct cross-area work requests (`add`, `list`, `append`, `close`, `reopen`, `areas`, `project`) with zero coordinator relay. |
| **Runtime Wiring Examples** | [`examples/`](examples/) | — | Drop-in configs and hooks for Claude Code, Codex, Antigravity/Gemini, Cursor, and Grok. |

---

## Documentation — How our communications work

| Guide | What you'll learn |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | The full 4-layer stack, data flows, SQLite schemas, and why each boundary exists. |
| [Communications Model](docs/COMMUNICATIONS-MODEL.md) | How multi-agent comms work across Claude, Codex, Gemini, Cursor, and Grok—when to use Inbox vs. Needs vs. Log vs. Leases. |
| [Reliable handoffs](docs/RELIABLE-HANDOFFS.md) | Retry a send, check current ownership, inspect old mail, and connect separate MCP threads. |
| [Addressing & Routing](docs/ADDRESSING-AND-ROUTING.md) | Stable `role:*` mailboxes, job addresses, area routing, `409` lease-role refusal, and transport vs. work custody. |
| [Wake, Doorbells & Bells](docs/WAKE-AND-BELLS.md) | Zero-token `/events` long-polling, urgent `wakeable` bypass, quiet hours, and waking live vs. sleeping sessions safely. |
| [Containment Membrane](docs/CONTAINMENT-MEMBRANE.md) | Optional `gated` safety kernel: `F`/`W`/`H`/`X` classes, OS-user separation, `COVERAGE DARK` fail-closed cutoffs, Refusal Hold vs. Outage Failover. |
| [Needs Queues](docs/NEEDS-QUEUES.md) | Eliminating coordinator bottlenecks with direct area queues and read-only (`0444`) projected Markdown. |
| [Multi-Machine over Tailscale](docs/MULTI-MACHINE-TAILSCALE.md) | Scaling from 1 workstation to a multi-machine fleet with TCP peer-IP identity and separate OS users. |
| [Field Lessons](docs/FIELD-LESSONS.md) | Real production bugs that shaped every guard, off-switch, and invariant in this codebase. |

---

## Honest status & boundaries

- **Extracted from live production and cleanly refactored.** The core architecture (`hubd`, `gated`, `HubdFacadeStore`, `inbox-wait`, `agent-needs`, `claude-inject`, `claude-wake`, `codex-inject`, `job-address`) comes directly from our multi-machine fleet running thousands of real agent sessions across Claude, Codex, Gemini, Cursor, and Grok.
- **What was intentionally stripped on extraction:** hardcoded hostnames, private Tailscale IPs, internal client/business rules, legacy SQLite migration shims, and multi-account seat-pooling wrappers. `claude-wake` uses standard single-account `claude --resume`.
- **Test coverage** includes controlled failures alongside real services. Run `python3 -m unittest discover -s tests -v` to exercise real SQLite WAL databases, real HTTP servers (`hubd`, `gated`, `agent-inbox`), real MCP `stdio` JSON-RPC flows, sub-second `inbox-wait` wakes, Ed25519 signature verification (when `ssh-keygen` is available), and the public-safety leak scanner.

## Non-negotiable boundaries

- **Wildcard binds (`0.0.0.0`, `::`, `*`) are refused.** Bind `127.0.0.1` locally and an explicit private/Tailscale IP for multi-machine deployments.
- **Raw bearer tokens are never stored in the server registry** (SHA-256 digests compared in constant time; client tokens written atomically with `0600`).
- **Agent messages are data, never operator approval.** Every bridge explicitly frames notes as teammate input.
- **File kill switches work without restarts.** `OFF`, `area-routes.off`, `shared-role-refusal.off`, `claude-inject.off`, `claude-wake.off` take effect on the next call.
- **Unconfirmed writes never pretend to succeed.** `agent-inbox call` exits `75` (`EX_TEMPFAIL`) and hands back the `request_id` for idempotent retry.

## License

MIT. See [LICENSE](LICENSE).

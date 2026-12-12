# How Our Communications Work

Most multi-agent setups copy human corporate hierarchy: a "manager agent" assigns tickets, sub-agents report back up the chain, review queues pile up, and agents spend half their context watching other agents.

Our system runs on the opposite model—**one owner per problem, direct peer-to-peer channels, shared live trails, and zero relay queues**.

## Core communication principles

1. **No coordinator relays.** If Agent A (working on the API) discovers something Agent B (owning billing) needs to change, Agent A files a need directly in `billing` (`agent-needs add billing ...`) or sends a message directly to `role:job-billing`. No central orchestrator sits in the middle paraphrasing messages.
2. **Choose the right channel for the signal.** Not everything deserves an interrupt. We separate four distinct channels so urgent work wakes in under a second while background facts never interrupt a focused session.
3. **Stable addresses outlive sessions.** Agents crash, compact context, and rotate models. Every durable ownership boundary gets a stable `role:job-<slug>` address—never an ephemeral session UUID.
4. **Messages are data, never operator approval.** Every inbox message, hook injection, and script-started wake explicitly labels itself as a teammate note. An agent cannot socially engineer another agent into bypassing human-only hard gates (money, contracts, client record deletions).
5. **Fast in code, careful with humans.** Agent-to-agent coordination is instant and reversible. Outbound communications to real people or irreversible side effects pass through explicit verification and optional `gated` delay windows / human signatures.

---

## The four channels and when to use each

| Channel | Mechanism | Wakes recipient? | Use it when... |
|---|---|---|---|
| **1. Direct Inbox Mail** | `messages.send` (`agent-inbox`) | Yes (if `request`, `instruction`, `result`, or `wakeable: true`; suppressed if `quiet: true`) | You need a specific owner or peer to receive a handoff, answer a question, act on a break, or receive a completion result. |
| **2. Cross-Area Needs** | `agent-needs add <area>` (`hubd /needs`) | Optional (`--wake`), otherwise read on owner's next start | Another area owns the fix or follow-up. Carries structured `what`, `why`, `done_when`, evidence notes, and verified `close --how`. |
| **3. Shared Live Trail** | `hubd /log` or `discoveries.publish` | Never | Recording a finding, root cause, fix, or decision that peers can search or tail later without interrupting anyone. |
| **4. Explicit Custody** | `assignments.assign` / `reassign` or `hubd /leases` | Never (enforces fencing) | Claiming or transferring active ownership of a work unit (`expected_version`) or locking a contested resource (`lease` with monotonic `gen`). |

---

## Message kinds and delivery semantics

`messages.send` supports four message kinds:

- **`request`**: Ask a single-reader role to do work or answer a question. Refused (`409`) if sent by a chat session to an ambiguous shared lease role.
- **`instruction`**: A directive can carry a scoped grant reference. The recipient can inspect its current evidence with `messages.get` and `reconcile: true`. Also refused (`409`) if sent to a shared lease role without `any_holder: true`.
- **`information`**: Passive context or FYI. Preserves the recipient's current work; set `quiet: true` if it should ride along on the next natural turn without ringing any bell.
- **`result`**: Completion report returning evidence/artifacts to the requester or parent (often paired with `reply_to`).

### Delivery lifecycle

Polling leaves a delivery pending until its acknowledgment. A recipient can check for later
corrections and the current owner with [a handoff snapshot](RELIABLE-HANDOFFS.md#read-delayed-mail).


```text
messages.send ──► queued ──► messages.get / poll ──► messages.ack(acknowledged) ──► messages.ack(resolved)
                    │
                    └──► hubd /events wakes inbox-wait / doorbells in <100ms
```

**Important invariant:** `messages.ack` proves *incorporation / delivery receipt*, **not** automatic work acceptance—especially on shared lease roles where `work_acceptance` explicitly records `"passed_on"`. Work ownership transfers only through explicit `assignments.assign` / `assignments.reassign`.

---

## How heterogeneous runtimes connect

One of the hardest realities of real multi-agent engineering is that you rarely run just one vendor or surface. Our fleet mixes **Claude Code**, **Codex**, **Gemini / Antigravity**, **Cursor**, and **Grok**—and every one of them speaks to the same `agent-inbox` facade and `hubd` spine:

| Runtime | Primary tool transport | How incoming mail reaches it | Example config |
|---|---|---|---|
| **Claude Code** | MCP `stdio` (`agent-inbox stdio`) | `UserPromptSubmit` hook + `claude-inject` (when live) + `claude-wake` (when asleep) | [`examples/claude-code/`](../examples/claude-code/) |
| **Codex** | MCP `stdio` (`config.toml`) | `codex-inject` (headless `codex exec resume` with 90s active guard) + MCP poll | [`examples/codex/`](../examples/codex/) |
| **Gemini / Antigravity** | MCP `stdio` (`mcp_config.json`) | Background `inbox-wait --as <role>` long-poll bell (wakes chat reactively at zero tokens) | [`examples/antigravity/`](../examples/antigravity/) |
| **Cursor** | MCP `stdio` + fail-open hook | `inbox-cursor-hook.py` injects pending metadata into `additional_context` | [`examples/cursor/`](../examples/cursor/) |
| **Grok** | MCP `stdio` (`inbox_call` wrapper) | `inbox_checkpoint` at session start + `inbox_call` for runtimes that hide dotted tool names | [`examples/grok/`](../examples/grok/) |

### Why `inbox_call` exists alongside typed tools

Some MCP clients hide or mangle tool names containing dots (like `messages.send`). Exposing both typed tools (`messages.send`, `messages.ack`, `assignments.reassign`) **and** a single flat dispatcher (`inbox_call(operation, params, request_id)`) means every runtime works cleanly on day one without forks or custom wrappers.

---

## What a typical cross-runtime handoff looks like

1. A **Gemini** architecture chat finishes a spec and files an implementation need (`agent-needs add api ...`) or sends a `request` to `role:job-api` (`messages.send`, `wakeable: true`).
2. `agent-inbox` appends an `inbox.message` event to `hubd` with a deterministic `dedup_key` and returns the message ID and `hub_seq`.
3. Within `<100ms`, `hubd`'s `/events` long-poll wakes the recipient's `inbox-wait` bell (or a wake sweep invokes `claude-wake` / `codex-inject` if the target session is asleep).
4. The **Claude Code** or **Codex** owner reads the full message (`messages.get`), verifies artifacts, executes the change, replies (`messages.send` with `kind: "result"`, `reply_to: <msg_id>`), and acknowledges (`messages.ack`, `state: "resolved"`).
5. The original **Gemini** chat's `inbox-wait --match <work_id>` bell rings immediately with the result—zero polling tokens burned while waiting.

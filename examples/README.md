# Connect a client

Start with the [two-agent setup](../README.md#manual-local-setup). Replace each example path with an absolute path on the machine that runs the client. Use the Python environment where you installed `agent-inbox`. The files named `*.credential.config.json` contain connection settings and point to separate private token files.

| Host or feature | Example | How to use it |
|---|---|---|
| Codex | [TOML](codex/config.example.toml) | The sample uses the enrolled `deploy-owner` client. |
| Claude Code | [MCP](claude-code/mcp-config.example.json) · [Prompt hook](claude-code/hooks.example.json) | The sample uses `billing-owner`. The optional hook needs the two variables below. |
| Antigravity or Gemini | [MCP](antigravity/mcp-config.example.json) | Enroll `docs-owner` first, or substitute another enrolled config. |
| Cursor | [Hook](cursor/inbox-cursor-hook.py) · [Rule](cursor/inbox-rule.mdc) | The hook prints JSON for hosts that accept `additional_context`. |
| Grok or a client that hides dotted names | [Tool examples](grok/inbox-rule.md) | Call `inbox_call` with the operation name as data. |
| Host with several chats per process | [Thread bindings](../docs/RELIABLE-HANDOFFS.md#use-one-connection-per-chat) | The launcher maps trusted host metadata to separate enrolled identities. |

The MCP configurations are starting points. A client must be able to launch `agent-inbox` on its own PATH. A desktop launcher may need the full path to the executable in your virtual environment.

## Inspect the current connection

This local test sends one MCP tool request on stdin. The response includes the enrolled actor, role names and pending IDs. It leaves the message queue untouched.

```bash
agent-inbox stdio --config ./state/clients/deploy-owner.credential.config.json <<'REQUEST'
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"inbox_checkpoint","arguments":{}}}
REQUEST
```

## Use a read-only hook

Both hook examples use the [same Python script](cursor/inbox-cursor-hook.py). Set the variables in the process that launches your host. Change the client path for each identity.

```bash
export INBOX_CLIENT_CONFIG="$PWD/state/clients/billing-owner.credential.config.json"
export INBOX_PENDING_HOOK="$PWD/examples/cursor/inbox-cursor-hook.py"
python3 "$INBOX_PENDING_HOOK"
python3 "$INBOX_PENDING_HOOK" --plain
```

The script asks for a fresh, compact pending view. It reports the total and up to six message IDs. It omits subjects, bodies, sender names and paths. An empty mailbox or failed connection leaves the host turn running with an empty response. A partial or incompatible response reports unconfirmed status. Use `inbox_checkpoint` to distinguish an empty inbox from a failed hook.

The [Claude Code prompt hook](https://code.claude.com/docs/en/hooks#userpromptsubmit) uses the plain output. The default JSON mode returns `{}` or an `additional_context` field. Choose a host hook that accepts that field.

## Check for procedure updates

Create the [sample publication](../docs/RELIABLE-HANDOFFS.md#show-procedure-changes-at-checkpoints), then run both requests in the same process.

```bash
agent-inbox stdio --config ./state/clients/deploy-owner.credential.config.json \
  --procedures ./state/current.json <<'REQUEST'
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"inbox_checkpoint","arguments":{}}}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"inbox_procedure","arguments":{"id":"P1"}}}
REQUEST
```

The first response lists `P1` under `procedure_changes.updated`. The second returns the current text. Keep the same process open to compare later revisions. Each launch starts a new comparison.

## Configure routing and optional services

- [Role seed](roles.example.json) and [area routes](area_routes.example.json) work together in the [routing guide](../docs/ADDRESSING-AND-ROUTING.md).
- [Job mappings](jobs.example.json) show how to point a role at an enrolled agent. A mapping alone creates no credential.
- [Quiet hours](quiet_hours.example.json) illustrate an optional [bell policy](../docs/WAKE-AND-BELLS.md).
- The [sample effect policy](policy.example.json) exercises the [local simulator](../docs/CONTAINMENT-MEMBRANE.md). It contains no release or audit keys.

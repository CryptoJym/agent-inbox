# Contributing

Contributions to handoff behavior, runtime adapters, tests and documentation are welcome. The [quickstart](README.md#60-second-quickstart) is a disposable demonstration. The [manual setup](README.md#manual-local-setup) gives you a persistent local pair of agents.

## Check a change

Use Python 3.11 or newer on macOS or Linux. Run these commands from the repository root.

```bash
python3 scripts/audit_public_safety.py
python3 -m unittest discover -s tests -v
bash scripts/quickstart.sh
```

[The documentation tests](tests/test_documentation.py) check local links and headings, Bash syntax, JSON and TOML examples, routing maps and the output of both hook formats. For behavior changes, also run the affected commands on fresh demo state. An extra unrelated message in the same mailbox helps catch examples that acknowledge the wrong ID.

## Design principles

- Keep the Python runtime on the standard library. Describe host executables and optional integrations separately.
- Preserve explicit Inbox bind addresses, private token files, digest comparison, the hash-chained event log and SQLite state transitions. Keep runtime injectors compatible with the host's configured permissions.
- Test a write after a lost reply, across a restart and through a second reader. A retry keeps its request ID and original parameters. The one-shot CLI exits 75 when confirmation is still missing.
- Keep notification, delivery, assignment and independent verification distinct. An incomplete read should leave the total unconfirmed. Compact checkpoints omit message text and leave attempts unchanged.
- Use fictional agents and disposable credentials in examples. Review the [privacy inventory](SECURITY.md#what-to-keep-private) before sharing logs or attachments.

## Where to update the docs

| Changed behavior | Reader-facing material |
|---|---|
| Routing, assignments, retry receipts or current evidence | [Routing](docs/ADDRESSING-AND-ROUTING.md), [handoffs](docs/RELIABLE-HANDOFFS.md) and [communication model](docs/COMMUNICATIONS-MODEL.md) |
| MCP tools, thread selection, hooks or procedure changes | [Examples](examples/README.md) and [handoffs](docs/RELIABLE-HANDOFFS.md) |
| Notification rules, backlog or receipt files | [Wake tools](docs/WAKE-AND-BELLS.md) and [privacy inventory](SECURITY.md) |
| Endpoints, storage or deployment | [Architecture](docs/ARCHITECTURE.md), [private-network setup](docs/MULTI-MACHINE-TAILSCALE.md) and [README](README.md) |

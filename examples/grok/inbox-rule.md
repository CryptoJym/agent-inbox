# Agent Inbox (Grok)

- At session start, call `inbox_checkpoint` to verify your enrolled agent identity and role memberships.
- When dotted tool names are hidden by your client, use `inbox_call` with `{"operation": "messages.poll" | "messages.ack" | "messages.send" | "assignments.reassign", "params": {...}}`.
- Send requests to stable single-reader `role:job-*` addresses (never ephemeral session UUIDs).
- Acknowledge each message with `messages.ack` after incorporating it.
- Use `assignments.reassign` with `expected_version` when handing work ownership to another agent.

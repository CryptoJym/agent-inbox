# Field lessons

A few repeated failure patterns shaped the Inbox. The checks below let a new installation reproduce the relevant behavior with fictional messages.

| What can go wrong | What helps | Where to check |
|---|---|---|
| A reply disappears after the log commits a message | Repeat the same request ID, actor and parameters. Compare the returned ID and sequence. | [Lost replies and restarts](../tests/test_commit_readback.py) |
| Two senders see the same owner while a transfer is in progress | Use the current assignment version. The spine checks for a competing transfer inside the write transaction. | [Concurrent writers](../tests/test_commit_readback.py) |
| The HTTP process responds while the log is unavailable | Check projection freshness. Treat partial counts and current ownership as unconfirmed. | [Reader recovery](../tests/test_handoffs.py) |
| A slow reply lands in the wrong chat | Use a job role for durable work. An explicit session maps to a role only when exactly one enabled mapping exists. Unknown and ambiguous sessions keep their full IDs. | [Routing](ADDRESSING-AND-ROUTING.md) |
| The last chat to use a shared MCP process appears as the next sender | Bind each host thread to its own enrolled client. An unbound host thread has no fallback in that mode. | [Two-client stdio test](../tests/test_commit_readback.py) |
| A delivery receipt is mistaken for completion | Inspect the current assignment, linked result and verification evidence separately. An acknowledgment for one address leaves other deliveries pending. | [Receipt meanings](COMMUNICATIONS-MODEL.md#what-a-receipt-means) |
| A backlog page looks empty or old mail stops ringing | Compare the total, digest and page coverage. Use the all-age backlog when a 24-hour bell is silent. | [Backlog and late acknowledgments](../tests/test_backlog.py) |
| The first page of the event log triggers a stale alarm | Read through the advertised head before ringing. A later page may contain an acknowledgment. | [Paged bell test](../tests/test_backlog.py) |
| An instruction was revoked or corrected during a long job | Reconcile the grant chain and later instructions for the reader. Check the independent ownership version. | [Grant and correction tests](../tests/test_handoffs.py) |
| A procedure file is damaged while changes are arriving | Preserve the previous comparison. Read the current source after recovery and carry extra changed IDs into later notices. | [Scoped procedure tests](../tests/test_procedures.py) |

## Small checks that help in practice

- For large assignment tables, filter by `assignee`, request `history:false` and follow the cursor. The current version and `history_count` stay available.
- A pending metadata page can include subjects in the compatibility view. Use `compact:true` when showing a checkpoint to another tool. The [example hooks](../examples/README.md) display counts and IDs only.
- A targeted listener can match quiet mail. Test the intended filters and quiet-hours policy with fictional messages. Inspect each tool's [receipt contents](WAKE-AND-BELLS.md#runtime-tools-and-receipts) before sharing diagnostics.
- A private deployment may have integrations absent from a clean clone. A `--wake` flag on a need requires a subscriber. The [effect simulator](CONTAINMENT-MEMBRANE.md) generates local receipts. A real destination requires its own integration.

Run [the quickstart](../README.md#60-second-quickstart) for a complete send, retry, backlog and receipt cycle. The [contributor guide](../CONTRIBUTING.md) lists the automated checks.

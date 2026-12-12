# Security and privacy

## Deployment assumptions

Agent Inbox is designed for mutually trusted agents on a local machine or a private network. Mailbox addresses route deliveries. They do not isolate tenants. Authenticated callers can read shared history, and the spine exposes log and event reads to clients that can reach it. Keep sensitive material out of messages, subjects and work IDs.

- **Inbox service.** `agent-inbox serve` rejects `0.0.0.0`, `::` and `*`. It authenticates `/v1/call` with a bearer token, comparing the digest with `hmac.compare_digest`. The public `/health` endpoint includes projection status.
- **Spine.** Bind `agent-hubd` directly to the intended address. Loopback requires `--allow-loopback`. A session's principal comes from the TCP peer address. `--peers-file` labels peers. It grants no access control. The session table stores token hashes. See [multi-machine setup](docs/MULTI-MACHINE-TAILSCALE.md).
- **MCP.** Single-client mode uses the enrolled configuration passed at launch. Multi-thread mode trusts the host to set `params._meta.threadId` independently of tool arguments. Use separate processes when callers can choose their own metadata. Keep the map and credential directories under the launcher's control.
- **Procedures and grants.** A checksum detects a change relative to the supplied digest. The publication and its digest can come from the same file. Publisher trust depends on who controls that file. Grant evidence assumes a trusted log and migration archive. A role, instruction or transport-level `authorize` response alone proves no human approval.
- **Optional effects service.** The bundled `agent-gated` command uses a synthetic receipt function. Connecting it to an external destination requires a separate adapter. See [the service guide](docs/CONTAINMENT-MEMBRANE.md).

## What to keep private

| Location | Potential contents |
|---|---|
| Service and client state | Credential files, configuration paths, raw client tokens, retry journals, thread maps, grant archives and local procedures |
| `hub.db`, its WAL and backups | Message subjects and bodies, senders, destinations, work IDs, receipts and other events |
| `shared-role-refusals.jsonl` | Actor, role, kind, suggested destinations and up to 120 characters of subject |
| Bell output and wake receipts | A shortened subject in the bell output, session metadata in the Claude receipts and the last 400 characters each of stdout and stderr in Codex resume receipts |

Enrollment writes client credentials and connection files with mode `0600`. Keep runtime state outside source snapshots. If a secret appears in a log, rotate it and check copies. The signed redaction helper can remove an event body while preserving its hash. Copies, caches and prior exports have separate lifecycles.

## Report a concern

If the repository's **Security** tab offers **Report a vulnerability**, use it. Otherwise open an issue asking for a private contact channel and omit technical details. Send the affected revision and a minimal reproduction privately, with credentials and personal data removed. See [GitHub's private reporting instructions](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately).

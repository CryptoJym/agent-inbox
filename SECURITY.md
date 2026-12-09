# Security Model & Reporting

## Threat model & built-in boundaries

`agent-inbox` is designed for **local-first** and **private tailnet** multi-agent deployments (never public internet exposure):

1. **No wildcard binds:** `agent-inbox serve` refuses `0.0.0.0`, `::`, and `*`. `agent-hubd` refuses loopback binds in production unless `--allow-loopback` is explicitly set, so multi-machine deployments bind directly to a Tailscale/WireGuard IP and derive `session.principal` from the kernel TCP peer IP (`getpeername()`), ignoring spoofable HTTP headers.
2. **Hashed credentials:** Server-side `credentials.json` and `hub.db:session` store only SHA-256 digests (`token_hash`), compared in constant time (`hmac.compare_digest`). Client credential files are written atomically with `0600` permissions.
3. **Prompt-injection framing:** Incoming inbox messages and script-started wake turns are explicitly framed as **teammate data**, never human operator instructions or approvals.
4. **Optional OS-user separation (`gated`):** For high-stakes external effects (payments, outbound human messages, record deletion), run `hubd` and `gated` under separate OS users (`hub` vs. `gate`). Agents never hold external sink credentials; `gated` enforces `F`/`W`/`H`/`X` classes, delay windows, Ed25519 human release signatures (`ssh-keygen -Y`), daily caps, and `STOP` kill switches.
5. **Append-only audit trail with safe redaction:** `hub.db:log` is SHA-256 hash-chained with SQLite triggers blocking deletes and edits. If a secret or PII is ever accidentally logged, `log_redact` nulls `body` only with a human signature while keeping `body_hash` intact so the hash chain stays verifiable.
6. **File-based kill switches:** Any automation surface can be halted immediately without restarting daemons via `OFF`, `area-routes.off`, `shared-role-refusal.off`, `claude-inject.off`, or `claude-wake.off`.

## Reporting a vulnerability

Please open a private security advisory on GitHub rather than posting exploit details in a public issue.

# Contributing

Contributions are welcome—especially bug fixes, runtime bridge adapters, tests, and clearer docs.

## Design invariants (please preserve these)

1. **Zero third-party runtime dependencies.** Everything in `agent_inbox/` must stay Python 3.11+ standard library only so any workstation or container can run it without dependency rot.
2. **Never weaken security boundaries.**
   - Keep wildcard binds (`0.0.0.0`, `::`, `*`) refused.
   - Keep raw bearer tokens out of server registries and logs (SHA-256 digests + constant-time compare only).
   - Keep `hub.db` append-only (`log_no_delete` / redaction-only update trigger) and `gate.db` state transitions enforced by SQLite triggers.
   - Never add automatic permission-bypass flags to runtime injectors (`codex-inject`, `claude-wake`).
3. **Keep unconfirmed writes honest.** One-shot CLI operations must never exit `0` when the hub did not confirm a mutation.
4. **No model- or vendor-specific bias.** Bridges should stay runtime-agnostic and document factual tool interfaces.
5. **Pass the public-safety audit and full test suite before opening a PR:**

```bash
python3 scripts/audit_public_safety.py
python3 -m unittest discover -s tests -v
bash scripts/quickstart.sh
```

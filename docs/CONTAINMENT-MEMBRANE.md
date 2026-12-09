# Optional Containment Membrane (`gated`)

Agent-to-agent messaging (`hubd` + `agent-inbox`) is designed to be **fast and reversible**. Real-world side effects—spending money, messaging external humans, deleting customer records—are not.

`agent_inbox/spine/gated.py` (with `gate.sql` and `core.py`) is an optional companion daemon that puts a **mechanically enforced boundary** between what agents *say* (`hub.db`) and what *leaves the building* (`gate.db`).

## The five primitives (`M*`)

| Primitive | Store | What it enforces |
|---|---|---|
| **`ID`** | `hub.db:session` | Bearer token stored only as `sha256`, lineage (`parent`, `root`, `unit`), TCP peer-IP `principal`, deterministic 10% holdout `arm`. |
| **`LOG`** | `hub.db:log` | Gapless SHA-256 hash chain, `dedup_key` idempotency, legibility check, signed redactions that null `body` while preserving `body_hash`. |
| **`LEASE`** | `hub.db:lease` | Single-statement atomic fencing token (`gen` strictly increases on every grant; stale holders are rejected). |
| **`GATE`** | `gate.db:effect` | Every outward effect is classified by signed policy into `F` (free), `W` (delay window), `H` (human Ed25519 signature), or `X` (closed). |
| **`STOP`** | `gate.db:stop` | **Stopping is free** (anyone—even unauthenticated—can freeze `*`, `sink:<glob>`, `root:<sid>`, or `intent:<id>`). Only the issuer or a human Ed25519 signature can clear it. |

Plus **`TRIAL`** (`gate.db:trial`): an append-only scorekeeper accepting only verified evidence tiers (`E0` destination ledger, `E1` planted ground truth, `E2` signed human judgment, `M` kernel clock mechanics). **There is no tier for self-reported agent scores.**

---

## Effect classes (`F` / `W` / `H` / `X`)

Configured in `policy.json` (see [`examples/policy.example.json`](../examples/policy.example.json)):

- **`F` (Free):** Internal/reversible effects; release immediately when no stop holds them.
- **`W` (Window / Manufactured Reversibility):** Queued with `not_before = now + window_s * 1000` (e.g., 600s). Visible in `/effects` during the window so any peer or human can cancel or `STOP` it before a byte leaves. Clearing a stop re-arms the full window.
- **`H` (Human Signature):** Cannot leave until an operator key pinned in `policy.release_keys` signs `f"{intent_id}|{payload_hash}"` in SSH signature namespace `membrane-release` (`ssh-keygen -Y sign` / `verify`).
- **`X` (Closed):** Denied immediately at request time.

### Agents can tighten policy, never widen it

`PUT /overlay` lets agents add temporary stricter rules (higher class `F < W < H < X`, longer `window_s`, lower `cap_day` / `cap_target_day`). `rule_for()` takes the stricter side on every dimension, so no agent-written overlay can ever weaken a baseline rule.

---

## Five production hardening invariants

1. **One unsettled effect per sink (`one_unsettled_per_sink`):** SQLite partial unique index prevents concurrent `SENT` / `UNKNOWN` effects on the same sink. Every effect commits `SENT` **before** external I/O; crashes before receipt leave `SENT`/`UNKNOWN` and trigger safe destination reconciliation instead of silent double-sends.
2. **15-minute `COVERAGE DARK` fail-closed cutoff:** Custody sinks (e.g., `pay.out`, `delete.customer_record`) require a monotone signed ledger watermark (`POST /watermark`, `audit_keys`). If the watermark lags >15 minutes behind real time, `gated` fails closed and refuses new releases until ledger reconciliation catches up.
3. **Anytime-valid sequential statistics (`confidence_sequence`, `e_process`):** Howard/Ville variance-sensitive confidence sequences and CUSUM e-detectors allow live evaluation after every trial without peeking bias (`agent_inbox/spine/stats.py`).
4. **Refusal Hold vs. Outage Failover (`classify_provider_event`, `refusal_hold`, `outage_failover`):** Strictly separates transient vendor outages (502/503/429/timeout → revoke failing session, expire leases, mint fenced deputy in same lineage) from safety/authority refusals (`permission_denied`, `policy_refusal` → place a non-failover `Refusal Hold` that only a human signature can lift). Agents can **never** model-shop around a refusal.
5. **Monotone signed kernel releases + off-host witness (`kernel_release_apply`, `witness_anchor_sync`):** Verifies operator-signed file SHA-256 digests + strictly monotone `release_seq` + `parent_digest` against both local `gate.db` and an off-host witness file, blocking silent downgrades or history rewrites.

## Running `gated` locally

```bash
agent-gated \
  --host 127.0.0.1 --port 7702 \
  --gate-db ./state/gate.db \
  --hub-db ./state/hub.db \
  --policy ./examples/policy.example.json \
  --hub-url http://127.0.0.1:7701
```

In production, run `agent-hubd` as OS user `_hub` (sole writer of `hub.db`) and `agent-gated` as OS user `_gate` (sole writer of `gate.db`, read-only permissions on `hub.db`, sole holder of external sink credentials).

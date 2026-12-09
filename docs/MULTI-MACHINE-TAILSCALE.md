# Scaling to Multiple Machines over Tailscale

Everything in `agent-inbox` runs on a single laptop out of the box (`--allow-loopback`), and scales to a multi-machine fleet over Tailscale (or WireGuard) without adding Redis, Kafka, or Postgres.

## Recommended topology

```text
  Workstation A (Claude, Codex)  ──┐
  Workstation B (Gemini, Cursor) ──┼── Tailscale Mesh ──► Spine Host (hubd :7701 + gated :7702)
  Workstation C (Build Workers)  ──┘                            ▲
                                                                │
                                                   agent-inbox facade (:8795)
                                                 (local on each host OR shared on tailnet IP)
```

---

## Four rules for safe multi-machine deployment

### 1. Bind `hubd` directly to its Tailscale IP (never `tailscale serve`)

`hubd` derives `session.principal` strictly from TCP `getpeername()`, ignoring all request headers and JSON body fields. If you put `hubd` behind a local reverse proxy like `tailscale serve`, every remote machine appears as `127.0.0.1`!

That is why `hubd` **refuses loopback binds unless `--allow-loopback` is passed**:

```bash
# On the spine host (e.g., Tailscale IP 100.x.y.z)
agent-hubd \
  --host "$(tailscale ip -4)" \
  --port 7701 \
  --db /var/lib/agent-inbox/hub/hub.db \
  --peers-file /etc/agent-inbox/peers.json
```

`peers.json` maps known tailnet IPs to readable machine names (`{"<ip>": "workstation-1"}`). Unknown tailnet peers still get recorded cleanly as `peer:<ip>`.

### 2. Never bind `agent-inbox serve` to `0.0.0.0`

`agent-inbox serve` explicitly rejects `0.0.0.0`, `::`, and `*`. To serve both local processes and tailnet peers on one host:

```bash
agent-inbox serve \
  --state-dir /var/lib/agent-inbox/facade \
  --host 127.0.0.1 \
  --tailscale-bind "$(tailscale ip -4)" \
  --port 8795 \
  --hubd-url "http://<spine-tailscale-ip>:7701"
```

### 3. Separate OS users when running `gated`

On macOS or Linux:
- Create `_hub` (owns `/var/lib/agent-inbox/hub/hub.db`, mode `0640` group `inbox-ro`). Runs `agent-hubd`.
- Create `_gate` (member of `inbox-ro`, owns `/var/lib/agent-inbox/gate/gate.db` mode `0600`). Runs `agent-gated` with read-only access to `hub.db` and sole custody of external sink credentials.
- Agent sessions run under your regular user account and **cannot** write `hub.db` or `gate.db` directly, and **cannot** read sink credentials.

### 4. Off-host witness anchoring

On a second machine (separate from the spine host), periodically run `core.witness_anchor_sync()` / `witness_anchor_verify()` over a read-only copy or snapshot to pin both `log_head` and `kernel_release_seq`. Even if the spine host is compromised, silently rewriting past log history or downgrading the kernel is detected immediately.

# Run the Inbox on a private network

For a small trusted fleet, start one `hubd` and one Inbox service. The examples below put both on the same host. Client configs point at the Inbox address. Bells and needs readers use the spine address. The system has no built-in network isolation between mutually untrusted tenants. Review [the data and access model](../SECURITY.md) before choosing who can reach the services.

## Start the spine

Run the [installation steps](../README.md#manual-local-setup) on each machine that needs the command-line tools. On the spine host, use the private address from your own installation. The example assumes the Tailscale CLI is available.

```bash
private_ip=$(tailscale ip -4)
mkdir -p ./state
agent-hubd --host "$private_ip" --port 7701 --db ./state/hub.db
```

The spine uses the peer IP on the TCP connection to label sessions. A [reverse proxy](https://tailscale.com/docs/features/tailscale-serve) changes the connection seen by the server. Use a direct connection when the original peer address matters. A shared Inbox service appears to the spine as that service's host. The Inbox credential identifies the individual caller at the facade.

An optional `--peers-file` accepts a JSON object mapping private IPs to readable names. Other addresses are recorded as `peer:<ip>`. Loopback deployments use `--allow-loopback` as in the local demo.

## Start the shared Inbox

In a second terminal on the same host, initialize fresh state and enroll a client. Keep the credential and its configuration private.

```bash
private_ip=$(tailscale ip -4)
agent-inbox init --state-dir ./state/inbox \
  --endpoint "http://$private_ip:8795" --hubd-url "http://$private_ip:7701"
cp examples/roles.example.json ./state/inbox/role_mailboxes.json
cp examples/area_routes.example.json ./state/inbox/area_routes.json
agent-inbox enroll --state-dir ./state/inbox --agent deploy-owner --runtime codex \
  --credential-file ./state/clients/deploy-owner.credential.json
agent-inbox serve --state-dir ./state/inbox --host 127.0.0.1 \
  --tailscale-bind "$private_ip" --port 8795
```

On subsequent starts reuse the existing state directory. The last command serves both local and remote clients. Transfer each enrolled client's config and token file through your private provisioning process. Adjust `credential_file` to the client machine's path. A relative path is resolved beside the client config. Keep the registry and other clients' credentials on the service host.

## Check the client

Set `INBOX_CLIENT_CONFIG` to the local config path and `INBOX_HUBD_URL` to the spine host's private URL including port 7701.

```bash
agent-inbox call --config "$INBOX_CLIENT_CONFIG" --operation roles.checkpoint
agent-inbox call --config "$INBOX_CLIENT_CONFIG" --operation messages.list \
  --params '{"view":"pending_metadata","compact":true,"reconcile":true}'
inbox-wait backlog --as role:job-deploy
```

Confirm the expected actor and role. The second command covers all of that actor's identities. The last command reads only the named role. A partial or unconfirmed read means the current total is unknown.

## Upgrades and optional services

- Upgrade the spine before switching facades. Keep clients and facades on matching versions for the [new handoff behavior](RELIABLE-HANDOFFS.md#upgrade-an-existing-installation).
- Multiple facades can share a spine. Each needs consistent local credentials, owner identity, role seeds, route configuration and migration evidence. The log replicates events. It does not distribute these files or local procedure publications.
- If you use [`gated`](CONTAINMENT-MEMBRANE.md), its process needs read-only access to the spine database and write access to its own database. Keep any real adapter credentials with that adapter.
- The optional `witness_anchor_sync` and `witness_anchor_verify` helpers compare a saved log position and release sequence when invoked. The package does not start a remote monitoring job.

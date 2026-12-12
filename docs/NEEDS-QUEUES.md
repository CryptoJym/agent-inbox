# Cross-area needs

A need is a record of work for an area. A direct Inbox message goes to a reader. The two can refer to the same work, but a receipt for a message leaves the need open. Closing a need leaves the message delivery unchanged.

## Try a complete cycle

Start the [local log](../README.md#manual-local-setup). Run this block once against fresh demo state. The function keeps the temporary spine credential and generated views under `state/`. Use your own unique need ID and deduplication key for real work.

```bash
demo_needs() {
  agent-needs --session-file ./state/needs-session.json "$@"
}
demo_needs add billing --need-id N42 --dedup-key demo:billing:N42 \
  --from api-owner --what "Include a stable request ID in the report" \
  --why "A retry can otherwise look like two requests" \
  --done-when "Both attempts report the same ID" --wake
demo_needs list billing --json
demo_needs append billing N42 --from api-owner --why "Compared both receipts"
demo_needs close billing N42 --how "Both attempts reported the original ID"
demo_needs list billing --all
demo_needs reopen billing N42 --from qa-owner --why "Repeat after restarting the reader"
demo_needs areas
demo_needs project --out-dir ./state/needs-views
```

The log stores `need.open`, `need.note`, `need.close` and `need.reopen`. `GET /needs` folds these events into rows. Listing shows open rows by default. `--all` also includes closed rows. `--wake` sets a flag in the event for subscribers. It does not create an Inbox message or ring `inbox-wait`.

The `--dedup-key` on `add` is a raw key on the shared log. Use a stable `--need-id` with it when retrying. Inbox request IDs and work assignment versions have separate meanings.

## Inspect the result

The projection writes `billing.md` and `INDEX.md` as read-only files by default. Regenerate them after further events or set `--project-dir` before the command for automatic projection. Make changes with the CLI so the next projection includes them.

```bash
curl -fsS "http://127.0.0.1:7701/needs?area=billing"
curl -fsS "http://127.0.0.1:7701/events?since=0&kind=need.&area=billing&format=json&timeout=1"
```

The second request starts at the beginning. For a live listener, keep the last processed sequence and pass it as `since`. A filtered event stream is useful for notifications. Read the current rows again when reconnecting.

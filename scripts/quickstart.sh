#!/usr/bin/env bash
# 60-second local demo of the full agent-inbox stack on loopback (zero external dependencies).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/agent-inbox-quickstart.XXXXXX")"
HUB_PID=""
INBOX_PID=""
cleanup() {
  if [ -n "$INBOX_PID" ]; then
    kill "$INBOX_PID" 2>/dev/null || true
    wait "$INBOX_PID" 2>/dev/null || true
  fi
  if [ -n "$HUB_PID" ]; then
    kill "$HUB_PID" 2>/dev/null || true
    wait "$HUB_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

HUB_PORT=17701
INBOX_PORT=18795
HUB_URL="http://127.0.0.1:${HUB_PORT}"
INBOX_URL="http://127.0.0.1:${INBOX_PORT}"

echo "1. Starting M* coordination spine (hubd) on ${HUB_URL}..."
python3 -m agent_inbox.spine.hubd --host 127.0.0.1 --port "$HUB_PORT" --db "$WORK/hub.db" --allow-loopback >"$WORK/hubd.log" 2>&1 &
HUB_PID=$!
for _ in $(seq 1 30); do
  curl -sf "${HUB_URL}/health" >/dev/null && break
  sleep 0.1
done
curl -sf "${HUB_URL}/health"; echo ""

echo "2. Initializing agent-inbox state & enrolling builder + reviewer..."
python3 -m agent_inbox.inbox.cli init --state-dir "$WORK/inbox" --endpoint "$INBOX_URL" --hubd-url "$HUB_URL" >/dev/null
cp "$ROOT/examples/roles.example.json" "$WORK/inbox/role_mailboxes.json"
cp "$ROOT/examples/area_routes.example.json" "$WORK/inbox/area_routes.json"
python3 -m agent_inbox.inbox.cli enroll --state-dir "$WORK/inbox" --agent deploy-owner --runtime codex --machine local --credential-file "$WORK/deploy.credential.json" >/dev/null
python3 -m agent_inbox.inbox.cli enroll --state-dir "$WORK/inbox" --agent billing-owner --runtime claude-code --machine local --credential-file "$WORK/billing.credential.json" >/dev/null

echo "3. Starting agent-inbox HTTP facade on ${INBOX_URL}..."
python3 -m agent_inbox.inbox.cli serve --state-dir "$WORK/inbox" --host 127.0.0.1 --port "$INBOX_PORT" >"$WORK/inbox.log" 2>&1 &
INBOX_PID=$!
for _ in $(seq 1 30); do
  curl -sf "${INBOX_URL}/health" >/dev/null && break
  sleep 0.1
done
curl -sf "${INBOX_URL}/health"; echo ""

echo "4. Arming zero-token inbox-wait bell for role:job-deploy..."
python3 -m agent_inbox.wake.inbox_wait --as role:job-deploy --hubd-url "$HUB_URL" --state-dir "$WORK/wake" --max-wait 10 >"$WORK/bell.out" 2>&1 &
BELL_PID=$!
sleep 0.4

echo "5. Sending message from billing-owner -> role:job-deploy (should ring bell in <1s)..."
send_example() {
  python3 -m agent_inbox.inbox.cli call --config "$WORK/billing.credential.config.json" --operation messages.send --request-id quickstart-1 --params '{"to":["role:job-deploy"],"kind":"request","scope":"/deploy","subject":"Cut v0.1 release","body":"All checks green; ready to tag.","wakeable":true}'
}
MSG_JSON="$(send_example)"
MSG_ID="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["message"]["id"])' "$MSG_JSON")"
wait "$BELL_PID"
cat "$WORK/bell.out"

echo "Retrying the request and checking for one unread delivery..."
send_example > "$WORK/retry.json"
inspect_backlog() {
  python3 -m agent_inbox.wake.inbox_wait backlog --as role:job-deploy --hubd-url "$HUB_URL"
}
inspect_backlog > "$WORK/backlog.json"
python3 - "$MSG_ID" "$WORK/retry.json" "$WORK/backlog.json" <<'PYTHON'
import json, sys
from pathlib import Path
mid = sys.argv[1]
retry, backlog = (json.loads(Path(p).read_text()) for p in sys.argv[2:])
assert retry["deduped"] and retry["message"]["id"] == mid
assert [m["message_id"] for m in backlog["messages"]] == [mid]
assert backlog["pending"] == 1 and backlog["read_only"]
print("Confirmed one message ID and one pending delivery.")
PYTHON

echo "6. Acknowledging message ${MSG_ID} as deploy-owner..."
python3 -m agent_inbox.inbox.cli call --config "$WORK/deploy.credential.config.json" --operation messages.ack --params "{\"message_id\":\"${MSG_ID}\",\"state\":\"resolved\"}"

inspect_backlog | python3 -c 'import json, sys; assert json.load(sys.stdin)["pending"] == 0'

echo "7. Filing & closing a direct cross-area need + projecting read-only (0444) Markdown..."
python3 -m agent_inbox.needs.cli --hubd-url "$HUB_URL" --session-file "$WORK/needs.session.json" add deploy --from billing-owner --what "Tag v0.1.0" --why "Quickstart smoke proof" --done-when "Tag pushed"
python3 -m agent_inbox.needs.cli --hubd-url "$HUB_URL" --session-file "$WORK/needs.session.json" close deploy N1 --how "Verified in quickstart"
python3 -m agent_inbox.needs.cli --hubd-url "$HUB_URL" --session-file "$WORK/needs.session.json" project --out-dir "$WORK/needs-md"
cat "$WORK/needs-md/deploy.md"

echo "Quickstart complete! Zero dependencies, sub-second wake, hash-chained audit trail."

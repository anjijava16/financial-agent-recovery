#!/usr/bin/env bash
# Sends three messages to a running stack: two should commit, the oversized one should be denied.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
stream="smoke-$RANDOM"

send() {
  curl -fsS --retry 30 --retry-delay 4 --retry-all-errors -X POST localhost:8088/api/messages \
    -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' -o /dev/null \
    -d "{\"stream\":\"$stream\",\"messageKey\":\"$stream-$1\",\"debtorRef\":\"ACCT-1\",\"creditorRef\":\"ACCT-2\",\"amountMinor\":$2,\"currency\":\"USD\"}"
}
send 1 12500; send 2 990000; send 3 4200

for _ in $(seq 60); do
  found=$(curl -fsS -H "X-API-Key: $API_KEY" "localhost:8089/api/streams/$stream/report" 2>/dev/null |
    python3 -c 'import json,sys; print(" ".join(f["kind"]+":"+f["messageKey"] for f in json.load(sys.stdin)["findings"]))' || true)
  [ "$found" = "DENIED:$stream-2" ] && { echo "ok: two committed, one denied by the amount rule"; exit 0; }
  sleep 3
done
echo "FAIL, last findings: ${found:-none}"; exit 1

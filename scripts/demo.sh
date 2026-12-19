#!/usr/bin/env bash
# End-to-end demo: success, compensation, replay, poison quarantine, load shedding, status-driven reconciliation.
# Usage: scripts/demo.sh [--no-start]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASE_URL="${BASE_URL:-http://localhost:5065}"
PAYER_ID="${PAYER_ID:-11111111-1111-1111-1111-111111111111}"
TENANT_ID="${TENANT_ID:-11111111-1111-1111-1111-111111111111}"
TENANT_B_ID="${TENANT_B_ID:-22222222-2222-2222-2222-222222222222}"
TENANT_HEADER="X-Tenant-Id: $TENANT_ID"
TENANT_B_HEADER="X-Tenant-Id: $TENANT_B_ID"
START_API=1

for arg in "$@"; do
  case "$arg" in
    --no-start) START_API=0 ;;
    *) echo "unknown argument: $arg" >&2; exit 2 ;;
  esac
done

new_uuid() {
  if command -v uuidgen >/dev/null 2>&1; then
    uuidgen | tr 'A-Z' 'a-z'
  else
    cat /proc/sys/kernel/random/uuid
  fi
}

settle() {
  local claim_id="$1" npi="$2" amount="$3"
  curl -s -o /tmp/demo-response.json -w '%{http_code}' \
    -X POST "$BASE_URL/api/claims/settle" \
    -H 'Content-Type: application/json' \
    -H "$TENANT_HEADER" \
    -d "{\"claimId\":\"$claim_id\",\"payerId\":\"$PAYER_ID\",\"providerNpi\":\"$npi\",\"amount\":$amount,\"traceId\":\"demo\"}"
}

balance() {
  curl -s -H "$TENANT_HEADER" "$BASE_URL/api/payers/$PAYER_ID/balance"
}

balance_for() {
  local tenant_header="$1"
  curl -s -H "$tenant_header" "$BASE_URL/api/payers/$PAYER_ID/balance"
}

seed_for() {
  local tenant_header="$1"
  curl -s -X POST -H "$tenant_header" "$BASE_URL/api/demo/seed" >/dev/null
}

settle_for() {
  local tenant_header="$1" claim_id="$2" npi="$3" amount="$4"
  curl -s -o /tmp/demo-response.json -w '%{http_code}' \
    -X POST "$BASE_URL/api/claims/settle" \
    -H 'Content-Type: application/json' \
    -H "$tenant_header" \
    -d "{\"claimId\":\"$claim_id\",\"payerId\":\"$PAYER_ID\",\"providerNpi\":\"$npi\",\"amount\":$amount,\"traceId\":\"demo\"}"
}

if curl -sf "$BASE_URL/health" >/dev/null 2>&1; then
  echo "Using the Payments.Api already listening on $BASE_URL"
else
  echo "Starting Payments.Api on $BASE_URL ..."
  (cd "$ROOT" && exec dotnet run --project src/Payments.Api --configuration Release \
    > /tmp/payments-api-demo.log 2>&1) &
  API_PID=$!
  trap 'kill "$API_PID" 2>/dev/null || true' EXIT
fi

for _ in $(seq 1 120); do
  curl -sf "$BASE_URL/health" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "$BASE_URL/health" >/dev/null 2>&1 || { echo "API did not become healthy" >&2; exit 1; }

echo
echo "== 0. Seed payer liquidity =============================================="
curl -s -X POST -H "$TENANT_HEADER" "$BASE_URL/api/demo/seed" >/dev/null
echo "available balance: $(balance)"

echo
echo "== 1. Happy path: settle a compliant claim =============================="
CLAIM_ID="$(new_uuid)"
CODE="$(settle "$CLAIM_ID" 1234567890 12500)"
cp /tmp/demo-response.json /tmp/demo-step1.json
echo "HTTP $CODE  $(cat /tmp/demo-response.json)"
echo "available balance: $(balance)"

echo
echo "== 2. Idempotent replay: same ClaimId, no second ACH call ==============="
CODE="$(settle "$CLAIM_ID" 1234567890 12500)"
echo "HTTP $CODE  $(cat /tmp/demo-response.json)"
echo "available balance: $(balance)  (unchanged)"

echo
echo "== 3. Compensation: ACH rejects NPI starting with 999 ==================="
CODE="$(settle "$(new_uuid)" 9990000000 250)"
echo "HTTP $CODE  $(cat /tmp/demo-response.json)"
echo "available balance: $(balance)  (restored)"

echo
echo "== 4. Poison-frame quarantine: one bad NDJSON line, batch still 202 ======"
printf '{"claimId":"%s","payerId":"%s","providerNpi":"1234567890","amount":10}\nnot-json\n' \
  "$(new_uuid)" "$PAYER_ID" \
  | curl -s -o /tmp/demo-response.json -w 'HTTP %{http_code}  ' \
      -X POST "$BASE_URL/api/claims/ingest-batch" \
      -H 'Content-Type: application/x-ndjson' \
      -H "$TENANT_HEADER" --data-binary @-
cat /tmp/demo-response.json
echo

echo
echo "== 5. Thundering herd: 150 concurrent requests =========================="
seq 1 150 | xargs -P 50 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST "$BASE_URL/api/claims/settle" \
  -H 'Content-Type: application/json' \
  -H "$TENANT_HEADER" \
  -d "{\"claimId\":\"$(new_uuid)\",\"payerId\":\"$PAYER_ID\",\"providerNpi\":\"1234567890\",\"amount\":1,\"traceId\":\"burst\"}" \
  | sort | uniq -c | sed 's/^/  /'

echo
echo "== 6. Status-driven reconciliation: stuck Reserved + NotFound => compensated ="
curl -s -X POST "$BASE_URL/api/demo/simulate-stuck-reservation" \
  -H 'Content-Type: application/json' \
  -H "$TENANT_HEADER" \
  -d '{"amount":250,"providerNpi":"1234567890","ageSeconds":300,"clearinghouseStatus":"NotFound","traceId":"demo-reconcile"}' \
  > /tmp/demo-stuck.json
SAGA_ID=$(python3 -c 'import json; print(json.load(open("/tmp/demo-stuck.json"))["sagaId"])' 2>/dev/null || true)
echo "stuck saga: ${SAGA_ID:-unknown} (Reserved, funds held)"
curl -s -X POST -H "$TENANT_HEADER" "$BASE_URL/api/demo/reconciliation/run" > /tmp/demo-reconcile.json
echo "reconciliation: $(cat /tmp/demo-reconcile.json)"
if [ -n "$SAGA_ID" ]; then
  echo "saga after: $(curl -s -H "$TENANT_HEADER" "$BASE_URL/api/sagas/$SAGA_ID")"
fi
echo "available balance: $(balance)  (restored after confirmed NotFound)"

echo
echo "== 7. Outbox relay: events written in the reservation transaction ========"
curl -s -H "$TENANT_HEADER" "$BASE_URL/api/demo/outbox" \
  | python3 -c 'import json,sys
rows = json.load(sys.stdin)
relayed = sum(1 for row in rows if row.get("processedAt"))
print(f"  {len(rows)} events, {relayed} relayed")' \
  2>/dev/null || echo "  (install python3 to summarise the outbox)"

echo
echo "== 8. Multi-tenant isolation: two tenants using the same PayerId & ClaimId =="
TENANT_A_BALANCE_BEFORE="$(balance)"
seed_for "$TENANT_B_HEADER"
echo "tenant A balance before Tenant B seed: $TENANT_A_BALANCE_BEFORE"
echo "tenant B seeded balance (same PayerId): $(balance_for "$TENANT_B_HEADER")"
echo "tenant A balance after Tenant B seed:  $(balance)  (unchanged)"
CODE="$(settle_for "$TENANT_B_HEADER" "$CLAIM_ID" 1234567890 12500)"
TENANT_B_BODY="$(cat /tmp/demo-response.json)"
echo "HTTP $CODE (Tenant B settles same ClaimId as Tenant A)  $TENANT_B_BODY"
python3 -c 'import json,sys
b=json.load(open("/tmp/demo-response.json"))
print(f"tenant B sagaId: {b.get(\"sagaId\")}  (different from Tenant A sagaId)")' 2>/dev/null || true
echo "tenant B balance after settle: $(balance_for "$TENANT_B_HEADER")  (debited)"
echo "tenant A balance after Tenant B settle: $(balance)  (unchanged)"
TENANT_A_SAGA_ID="$(python3 -c 'import json; print(json.load(open("/tmp/demo-step1.json"))["sagaId"])' 2>/dev/null || true)"
CROSS_CODE="$(curl -s -o /tmp/demo-response.json -w '%{http_code}' -H "$TENANT_B_HEADER" "$BASE_URL/api/sagas/$TENANT_A_SAGA_ID")"
echo "cross-tenant saga read (Tenant B reads Tenant A saga): HTTP $CROSS_CODE"
MISSING_CODE="$(curl -s -o /tmp/demo-response.json -w '%{http_code}' "$BASE_URL/api/payers/$PAYER_ID/balance")"
echo "missing X-Tenant-Id header: HTTP $MISSING_CODE  $(cat /tmp/demo-response.json)"

echo
echo "Done."

#!/usr/bin/env bash
# Shared helpers for the demo scripts.
#   AUTO=1          run without "press Enter" pauses
#   FOODCTL=...     override how foodctl is run
#   COMPOSE=...     override the compose command
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ -z "${COMPOSE:-}" ]; then
  if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose"; else COMPOSE="docker-compose"; fi
fi
if [ -z "${FOODCTL:-}" ]; then
  if command -v go >/dev/null 2>&1; then
    [ -x bin/foodctl ] || go build -o bin/foodctl ./cmd/foodctl
    FOODCTL="$ROOT/bin/foodctl"
  else
    FOODCTL="$COMPOSE run --rm --no-deps -T foodctl"
  fi
fi
AUTO="${AUTO:-0}"

step()  { printf "\n\033[1;35m▶ %s\033[0m\n" "$*"; }
note()  { printf "\033[2m  %s\033[0m\n" "$*"; }
run()   { printf "\033[36m  $ foodctl %s\033[0m\n" "$*"; $FOODCTL "$@"; }
pause() {
  if [ "$AUTO" = "1" ]; then sleep "${1:-2}"; else read -r -p $'  \033[2m⏎ press Enter to continue\033[0m ' _; fi
}

new_order_id() { echo "ORD-$(LC_ALL=C tr -dc 'A-HJ-NP-Z2-9' </dev/urandom | head -c6)"; }

order_status() {
  $FOODCTL order status "$1" --json 2>/dev/null | sed -n 's/.*"status": "\([A-Z_]*\)".*/\1/p' | head -1
}

wait_for_status() {
  local id="$1" want="$2" timeout="${3:-60}"
  for ((i = 0; i < timeout; i++)); do
    [ "$(order_status "$id")" = "$want" ] && return 0
    sleep 1
  done
  echo "timed out after ${timeout}s waiting for $id to reach $want" >&2
  return 1
}

# psql as the superuser, with the order ID passed as a bound variable.
db() {
  local id="$1"
  $COMPOSE exec -T postgres psql -U postgres -d foodpanda -P pager=off -q -v id="$id"
}

show_db() {
  local id="$1"
  step "What each service stored in its own schema for $id"
  db "$id" <<'SQL'
\echo '[orders] status history'
SELECT to_char(created_at, 'HH24:MI:SS') AS at, status, reason FROM orders.status_history WHERE order_id = :'id' ORDER BY id;
\echo '[payments] authorization and gateway calls'
SELECT authorization_id, status, amount_minor, currency FROM payments.authorizations WHERE order_id = :'id';
SELECT to_char(created_at, 'HH24:MI:SS') AS at, operation, attempt, outcome FROM payments.gateway_attempts WHERE order_id = :'id' ORDER BY id;
SELECT refund_id, amount_minor, reason FROM payments.refunds WHERE order_id = :'id';
\echo '[delivery]'
SELECT status, rider_id, cancel_reason FROM delivery.deliveries WHERE order_id = :'id';
\echo '[billing]'
SELECT invoice_id, total_minor, currency FROM billing.invoices WHERE order_id = :'id';
SELECT party_type, party_id, amount_minor FROM billing.payouts WHERE order_id = :'id' ORDER BY party_type;
SQL
}

ui_hint() { note "Temporal UI: ${TEMPORAL_UI_URL:-http://localhost:8080}/namespaces/default/workflows/order-$1"; }

#!/usr/bin/env bash
# Crash mid-compensation: payment-svc dies right after the refund commits but
# before Temporal hears the result. Temporal retries the refund; the activity
# sees the refund already done and does not refund a second time.
#   RIDER_TIMEOUT=60s ./scripts/demo-refund-crash.sh   for the spec window
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"
TIMEOUT="${RIDER_TIMEOUT:-15s}"

container="$($COMPOSE ps -q payment-svc)"
[ -n "$container" ] || { echo "payment-svc is not running; run 'make up' first" >&2; exit 1; }
restarts() { docker inspect -f '{{.RestartCount}}' "$container"; }
payment_logs() { $COMPOSE logs --no-log-prefix payment-svc 2>/dev/null | grep -E "$ID|worker started" | tail -n "${1:-6}" || true; }

step "1. Place order $ID; no rider will accept it (window: $TIMEOUT)"
note "simulate=refund_crash: payment-svc will exit right after committing the first refund attempt,"
note "the way an OOM kill or a node failure would. Temporal never receives that attempt's result."
ui_hint "$ID"
run order place --id "$ID" --simulate refund_crash --rider-timeout "$TIMEOUT"
wait_for_status "$ID" WAITING_FOR_RIDER 60
run order status "$ID"
pause

step "2. The rider window closes → compensations start → payment-svc crashes mid-refund"
before="$(restarts)"
note "Waiting for the timer, then for payment-svc to crash and be restarted by Docker..."
for ((i = 0; i < 180; i++)); do
  [ "$(restarts)" -gt "$before" ] && break
  sleep 1
done
[ "$(restarts)" -gt "$before" ] || { echo "payment-svc did not crash within 180s" >&2; exit 1; }
payment_logs 4
note "The refund row is committed in Postgres:"
db "$ID" <<'SQL'
SELECT authorization_id, status FROM payments.authorizations WHERE order_id = :'id';
SELECT refund_id, amount_minor, currency FROM payments.refunds WHERE order_id = :'id';
SQL
run order status "$ID"
note "...but Temporal still shows RefundPayment as running: it cannot tell whether the commit happened."
note "Once the 10s StartToCloseTimeout passes it will schedule attempt 2 on the restarted worker."
pause

step "3. Temporal retries the refund on the restarted payment-svc"
wait_for_status "$ID" NO_RIDER_FOUND 90
payment_logs 3
note "Attempt 2 locked the authorization row, saw REFUNDED and returned the existing refund."
pause

step "4. Proof: two refund attempts, one refund"
db "$ID" <<'SQL'
\echo '[payments] refund attempts seen by the gateway'
SELECT to_char(created_at, 'HH24:MI:SS') AS at, operation, attempt, outcome FROM payments.gateway_attempts
 WHERE order_id = :'id' AND operation = 'refund' ORDER BY id;
\echo '[payments] refunds issued'
SELECT count(*) AS refunds, sum(amount_minor) AS refunded_minor FROM payments.refunds WHERE order_id = :'id';
SQL
run order result "$ID"
note "Temporal guarantees the refund runs until it succeeds (at least once)."
note "The activity's idempotency (row lock + status check + refund ID from the order ID) makes"
note "running it twice harmless. With a real payment provider, send RFND-<orderId> as its idempotency key."

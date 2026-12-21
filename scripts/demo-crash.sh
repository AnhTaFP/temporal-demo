#!/usr/bin/env bash
# Crash recovery: services and the orchestrator go down mid-order and the
# order carries on from where it stopped once they are back.
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"
# A longer rider window gives the presenter time to talk; set RIDER_TIMEOUT=60s for the spec value.
TIMEOUT="${RIDER_TIMEOUT:-5m}"

step "1. Stop the Payment service"
$COMPOSE stop payment-svc
note "payment-svc is down. Nothing is polling the payment-tq task queue."
pause 1

step "2. Place order $ID while Payment is down"
run order place --id "$ID" --rider-timeout "$TIMEOUT"
ui_hint "$ID"
sleep 3
run order status "$ID"
note "The order is CREATED and stuck at AuthorizePayment. In the UI the activity shows as pending:"
note "Temporal has queued the task and will hand it out when a payment worker appears."
pause

step "3. Bring the Payment service back"
$COMPOSE up -d --no-deps --no-build payment-svc
wait_for_status "$ID" WAITING_FOR_RIDER 90
run order status "$ID"
note "Payment picked up the queued task. No retry loop, no message replay, no lost order."
pause

step "4. Kill the orchestrator (SIGKILL) while the order waits for a rider"
$COMPOSE kill orchestrator
sleep 1
run order status "$ID"
pause

step "5. A rider accepts while the orchestrator is dead"
run rider accept "$ID" --rider RIDER-99
note "The signal is stored durably in the workflow's history on the Temporal server."
pause

step "6. Restart the orchestrator"
$COMPOSE up -d --no-deps --no-build orchestrator
note "The new process replays the workflow history, rebuilds its state and handles the waiting signal."
wait_for_status "$ID" RIDER_ASSIGNED 90
run order status "$ID"
pause

step "7. The rider delivers → Billing"
run rider deliver "$ID"
run order result "$ID"
show_db "$ID"

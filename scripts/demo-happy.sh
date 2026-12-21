#!/usr/bin/env bash
# Happy path: order → payment → rider accepts → delivered → billing.
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"

step "1. Customer places order $ID"
run order place --id "$ID"
ui_hint "$ID"
wait_for_status "$ID" WAITING_FOR_RIDER 30
run order status "$ID"
note "Order and Payment services are done. The workflow now waits up to 60s for a rider."
pause

step "2. A rider accepts (RiderAccepted signal)"
run rider accept "$ID" --rider RIDER-42
wait_for_status "$ID" RIDER_ASSIGNED 30
run order status "$ID"
pause

step "3. The rider delivers (DeliveryCompleted signal) → Billing runs"
run rider deliver "$ID"
run order result "$ID"
show_db "$ID"

#!/usr/bin/env bash
# Flaky payment gateway: two timeouts, then success. Temporal retries
# automatically, so there is no compensation and no retry code in the service.
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"

step "1. Place order $ID; the payment gateway will time out twice"
run order place --id "$ID" --simulate payment_flaky
ui_hint "$ID"
note "In the UI, open the AuthorizePayment activity: watch the attempt count and last failure."
wait_for_status "$ID" WAITING_FOR_RIDER 60
run order status "$ID"
pause

step "2. The rider accepts and delivers"
run rider accept "$ID" --rider RIDER-7
wait_for_status "$ID" RIDER_ASSIGNED 30
run rider deliver "$ID"
run order result "$ID"
show_db "$ID"

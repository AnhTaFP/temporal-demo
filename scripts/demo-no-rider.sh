#!/usr/bin/env bash
# No rider within 60s → durable timer fires → compensations:
# cancel the rider search, refund the payment, set NO_RIDER_FOUND.
#   RIDER_TIMEOUT=15s ./scripts/demo-no-rider.sh   for a shorter window
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"
TIMEOUT="${RIDER_TIMEOUT:-60s}"

step "1. Place order $ID; no rider will accept it (window: $TIMEOUT)"
note "The timer lives in the Temporal server, not in a worker's memory."
ui_hint "$ID"
run order place --id "$ID" --simulate no_rider --rider-timeout "$TIMEOUT" --watch
show_db "$ID"

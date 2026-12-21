#!/usr/bin/env bash
# Payment declined → compensation on the Order service sets PAYMENT_FAILED.
source "$(dirname "$0")/lib.sh"
ID="$(new_order_id)"

step "1. Place order $ID with a card that will be declined"
run order place --id "$ID" --simulate payment_decline
ui_hint "$ID"
note "PaymentDeclined is a non-retryable error: Temporal does not retry it."
note "The workflow runs its compensation instead: Order service → PAYMENT_FAILED."
pause 1

step "2. Result"
run order result "$ID"
show_db "$ID"

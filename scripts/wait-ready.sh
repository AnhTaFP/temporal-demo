#!/usr/bin/env bash
# Waits until every worker has connected to Temporal.
source "$(dirname "$0")/lib.sh"
# grep reads all input (no -q): with pipefail, an early exit would SIGPIPE
# the logs command and fail the pipeline even on a match.
started() { $COMPOSE logs "$1" 2>/dev/null | grep "worker started" >/dev/null; }
printf "Waiting for workers"
for svc in orchestrator order-svc payment-svc delivery-svc billing-svc; do
  for ((i = 0; i < 180; i++)); do
    started "$svc" && break
    printf "."; sleep 1
  done
  started "$svc" || { echo; echo "$svc did not start; see: $COMPOSE logs $svc" >&2; exit 1; }
done
echo " ready."
echo "  Temporal UI: http://localhost:8080"
echo "  Postgres:    localhost:15432 (make psql)"

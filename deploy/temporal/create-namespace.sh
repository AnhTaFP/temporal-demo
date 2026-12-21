#!/bin/sh
# Waits for the Temporal frontend, then creates the namespace if it is missing.
set -eu

ADDRESS="${TEMPORAL_ADDRESS:-temporal:7233}"
NAMESPACE="${TEMPORAL_NAMESPACE:-default}"

until temporal operator cluster health --address "$ADDRESS" 2>/dev/null | grep -q SERVING; do
  echo "waiting for Temporal at $ADDRESS..."
  sleep 2
done

if temporal operator namespace describe --address "$ADDRESS" -n "$NAMESPACE" >/dev/null 2>&1; then
  echo "namespace '$NAMESPACE' already exists"
else
  temporal operator namespace create --address "$ADDRESS" -n "$NAMESPACE" --retention 72h
  echo "namespace '$NAMESPACE' created"
fi

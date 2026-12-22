# foodpanda order saga on Temporal

A local demo of **Temporal as a workflow orchestrator** for placing a foodpanda order across four Go microservices, each running in its own Docker container.

```
Order ──► Payment (authorize) ──► Delivery (find rider ≤ 60s) ──► rider delivers ──► Billing
              │ declined                    │ no rider
              ▼                             ▼
   Order → PAYMENT_FAILED         cancel rider search → refund payment → Order → NO_RIDER_FOUND
```

## Architecture

```mermaid
flowchart LR
  CLI[foodctl CLI<br/>place order · rider signals · status query] -->|start / signal / query| T

  subgraph Temporal
    T[Temporal server :7233] --- UI[Temporal UI :8080]
  end

  T <-->|order-workflow-tq| O[orchestrator<br/>OrderWorkflow]
  T <-->|order-tq| OS[order-svc]
  T <-->|payment-tq| PS[payment-svc]
  T <-->|delivery-tq| DS[delivery-svc]
  T <-->|billing-tq| BS[billing-svc]

  OS --> PG[(Postgres<br/>schema per service)]
  PS --> PG
  DS --> PG
  BS --> PG
  T --> PG
```

| Container | Role | Task queue |
|---|---|---|
| `orchestrator` | `OrderWorkflow`: orchestration only. No database, no business logic. | `order-workflow-tq` |
| `order-svc` | `CreateOrder`, `UpdateOrderStatus`. Owns the order status. | `order-tq` |
| `payment-svc` | `AuthorizePayment`, `CapturePayment`, `RefundPayment` against a simulated gateway | `payment-tq` |
| `delivery-svc` | `RequestRider`, `AssignRider`, `CompleteDelivery`, `CancelDeliveryRequest` | `delivery-tq` |
| `billing-svc` | `CreateInvoice`, `RecordPayouts` (restaurant, rider, platform) | `billing-tq` |
| `temporal`, `temporal-ui` | Temporal server 1.32 on Postgres, plus the Web UI | – |
| `postgres` | Temporal's databases, plus a `foodpanda` database with schemas `orders`, `payments`, `delivery`, `billing` | – |

**Each service is a Temporal worker on its own task queue.** The workflow calls activities **by name** on that service's queue, so the orchestrator never links service code. The only shared code is [internal/contracts](internal/contracts/contracts.go), which holds names and payload types.

## Prerequisites

- **Colima** (or Docker Desktop) with `docker` and `docker-compose`. The stack runs on Colima's default 2 CPUs and 2 GB, but builds are faster with `colima start --cpu 4 --memory 4`.
- **Go 1.27+** (optional). Needed for `make test` and to run `foodctl` on your machine. Without Go, the scripts run `foodctl` in a container.
- Free ports: `7233` (Temporal), `8080` (UI), `15432` (Postgres).

## Quick start

```bash
make up            # build the image, start everything, wait for the workers
open http://localhost:8080
make demo-happy
```

`make help` lists every target. `make down` stops the stack and keeps data; `make reset` also deletes it.

## Demo scenarios

Every script pauses between steps (press Enter). Run with `AUTO=1` to skip the pauses.

| Command | What happens | What to show |
|---|---|---|
| `make demo-happy` | Order → payment → rider accepts → delivered → capture, invoice, payouts | Event history in the UI: each activity ran on a different service's task queue |
| `make demo-decline` | Payment declined → **Order service sets `PAYMENT_FAILED`** | `PaymentDeclined` is non-retryable: a single attempt, then compensation |
| `make demo-flaky` | Gateway times out twice, then succeeds | The `AuthorizePayment` activity shows attempts 1 to 3 in the UI. There is no retry code in the service. |
| `make demo-no-rider` | No rider within **60s** → rider search cancelled → **payment refunded** → `NO_RIDER_FOUND` | The timer in the history, then the compensations running newest first. `RIDER_TIMEOUT=15s` shortens the wait. |
| `make demo-crash` | Payment is stopped before authorization. Later the orchestrator is SIGKILLed while waiting for a rider, and a rider accepts while it is dead. | Nothing is lost: the queued activity runs when Payment returns, and the signal is processed when the orchestrator restarts and replays history |
| `make demo-refund-crash` | No rider → refund compensation. payment-svc **exits right after the refund commits**, before Temporal gets the result. Docker restarts it and Temporal retries the refund. | Temporal runs activities **at least once**, so the refund runs twice. Attempt 2 sees `REFUNDED` and returns the existing refund: `gateway_attempts` shows `refunded` then `already_refunded`, and there is one refund. `RIDER_TIMEOUT` defaults to 15s here. |

Every script ends by printing what each service stored in its own schema for that order.

### Driving it by hand

```bash
bin/foodctl order place                              # happy path
bin/foodctl order place --simulate payment_decline
bin/foodctl order place --simulate payment_flaky
bin/foodctl order place --simulate no_rider --watch
bin/foodctl order place --simulate refund_crash --rider-timeout 15s --watch
bin/foodctl order place --rider-timeout 5m --item "Laksa:1:890" --currency SGD

bin/foodctl order status <order-id> [--watch] [--json]   # live state (Temporal query)
bin/foodctl rider accept <order-id> [--rider RIDER-42]   # RiderAccepted signal
bin/foodctl rider deliver <order-id>                     # DeliveryCompleted signal
bin/foodctl order result <order-id>                      # wait for the outcome
```

Without Go: `docker-compose run --rm foodctl order place`.

## How the workflow works

[internal/orderflow/workflow.go](internal/orderflow/workflow.go)

1. `CreateOrder` (order-svc) → `CREATED`. Pushes the compensation *"set order to the failure status"*.
2. `AuthorizePayment` (payment-svc) → `PAYMENT_AUTHORIZED`. Pushes `RefundPayment`.
   - Retry policy: at most 5 attempts with backoff. `PaymentDeclined` is non-retryable.
   - On failure, compensations run: the order becomes **`PAYMENT_FAILED`**.
3. `RequestRider` (delivery-svc) → `WAITING_FOR_RIDER`. Pushes `CancelDeliveryRequest`.
4. A selector waits for the **`RiderAccepted` signal** or a **durable 60s timer**.
   - On timeout, compensations run in reverse: `CancelDeliveryRequest` → **`RefundPayment`** → `NO_RIDER_FOUND`.
5. `AssignRider` → `RIDER_ASSIGNED`. Then it waits for the **`DeliveryCompleted` signal**.
6. `CompleteDelivery` → `DELIVERED`. **Point of no return:** compensations are cleared.
7. `CapturePayment` → `CreateInvoice` → `RecordPayouts` → `COMPLETED`. These steps retry until they succeed, because delivered food cannot be undone.

The **`GetStatus` query** returns the current state, the step, the rider deadline and the compensations that ran.

A failed order **fails the workflow** with a typed error (`PaymentFailed`, `NoRiderFound`), so it shows red in the UI. The compensations have already run by then.

### Design choices

- **Idempotent activities.** Temporal guarantees at-least-once execution, so every write is safe to repeat. IDs derive from the order ID (`AUTH-…`, `RFND-…`, `INV-…`) and unique constraints use `ON CONFLICT DO NOTHING`. Status changes are no-ops when the status is already set. Temporal knows when an activity has not reported a result, but not whether its database commit happened, so it retries; the activity must make that retry harmless. `make demo-refund-crash` shows this for the refund.
- **Retryable vs non-retryable errors.** Infrastructure errors (database down, timeouts) are retried by Temporal. Business rejections (declined, invalid state) are non-retryable and drive compensation.
- **Compensations use a disconnected context**, so they still run if the workflow is cancelled. A failed compensation is recorded, and the remaining ones still run.
- **Data ownership.** Each service connects with its own Postgres role that can only use its own schema (`payment_svc` gets *permission denied* on `orders.*`).
- **No personal data.** Workflow history holds opaque references (`CUST-1001`, `REST-SG-042`, `RIDER-42`) and amounts in minor units with an ISO currency code (default SGD; use `--currency` or `DEMO_CURRENCY`).

## Tests

```bash
make test
```

[workflow_test.go](internal/orderflow/workflow_test.go) uses Temporal's test environment with **time skipping**, so the 60-second window runs instantly. It covers the happy path, decline, flaky-then-success, retries exhausted, no rider (including a check that the order is still waiting at 59s), a rider accepting at 59s, the query during the wait, and a custom rider window.

## Inspecting data

```bash
make psql
```

```sql
SELECT * FROM orders.status_history ORDER BY id DESC LIMIT 20;
SELECT * FROM payments.gateway_attempts ORDER BY id DESC LIMIT 20;
SELECT * FROM payments.refunds;
SELECT * FROM delivery.deliveries;
SELECT * FROM billing.payouts;
```

## Project layout

```
cmd/foodctl/            CLI: start workflows, send signals, run queries
internal/contracts/     shared names and payload types (the only shared code)
internal/orderflow/     OrderWorkflow (saga) and its tests
internal/platform/      worker bootstrap: config, logging, Temporal and Postgres connections
services/{order,payment,delivery,billing}/   one worker per service, with its activities
services/orchestrator/  worker hosting OrderWorkflow
db/init/                Postgres roles, schemas and tables (run on first start)
deploy/temporal/        Temporal schema setup, namespace creation, dynamic config
scripts/                demo scenarios
```

## Troubleshooting

- **"legacy builder is deprecated" warning:** harmless. The Dockerfile does not need BuildKit. To use BuildKit with Colima, link Homebrew's buildx plugin as described in `brew info docker-buildx`.
- **A worker shows "waiting for Temporal":** normal for the first seconds after `make up`. Workers retry until the server and namespace are ready.
- **Start from a clean slate:** `make reset && make up`.
- **`make up` after changing Go code** rebuilds the image and restarts only the containers whose image changed.

## What a production setup would add

mTLS and an authorizer on the Temporal frontend, secrets from a secret manager instead of compose environment variables, worker versioning for safe workflow deploys, metrics (SDK Prometheus or OpenTelemetry), and a real payment provider whose idempotency keys come from the order ID.

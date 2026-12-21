// Command orchestrator runs the worker for OrderWorkflow. It holds no business
// logic and no database: it only coordinates the services through Temporal.
package main

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
	"github.com/foodpanda-demo/temporal-order-saga/internal/orderflow"
	"github.com/foodpanda-demo/temporal-order-saga/internal/platform"
)

func main() {
	platform.Main("orchestrator", contracts.OrderWorkflowTaskQueue, false, func(_ *pgxpool.Pool, _ *slog.Logger) platform.Registrar {
		return func(w worker.Worker) {
			w.RegisterWorkflowWithOptions(orderflow.OrderWorkflow, workflow.RegisterOptions{Name: contracts.OrderWorkflowName})
		}
	})
}

// Command order-svc is the Order service: it owns the orders schema and the
// order status. It runs as a Temporal worker on the order task queue.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
	"github.com/foodpanda-demo/temporal-order-saga/internal/platform"
)

func main() {
	platform.Main("order-svc", contracts.OrderTaskQueue, true, func(pool *pgxpool.Pool, _ *slog.Logger) platform.Registrar {
		a := &Activities{db: pool}
		return func(w worker.Worker) {
			w.RegisterActivityWithOptions(a.CreateOrder, activity.RegisterOptions{Name: contracts.ActivityCreateOrder})
			w.RegisterActivityWithOptions(a.UpdateOrderStatus, activity.RegisterOptions{Name: contracts.ActivityUpdateOrderStatus})
		}
	})
}

// Activities implements the Order service's Temporal activities.
type Activities struct {
	db *pgxpool.Pool
}

// CreateOrder stores a new order with status CREATED. It is idempotent: a
// retry after a lost response finds the row and succeeds without a duplicate.
func (a *Activities) CreateOrder(ctx context.Context, req contracts.CreateOrderRequest) error {
	log := activity.GetLogger(ctx)
	o := req.Order
	if err := o.Validate(); err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), contracts.ErrTypeInvalidOrder, err)
	}
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	items, err := json.Marshal(o.Items)
	if err != nil {
		return temporal.NewNonRetryableApplicationError("encode items", contracts.ErrTypeInvalidOrder, err)
	}
	total := o.Total()

	return pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO orders (order_id, customer_ref, restaurant_id, items, amount_minor, currency, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (order_id) DO NOTHING`,
			o.OrderID, o.CustomerRef, o.RestaurantID, items, total.AmountMinor, total.Currency, contracts.StatusCreated)
		if err != nil {
			return fmt.Errorf("insert order: %w", err)
		}
		if tag.RowsAffected() == 0 {
			log.Info("order already exists, treating as success", "orderId", o.OrderID)
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO status_history (order_id, status, reason) VALUES ($1, $2, $3)`,
			o.OrderID, contracts.StatusCreated, "order placed"); err != nil {
			return fmt.Errorf("insert history: %w", err)
		}
		log.Info("order created", "orderId", o.OrderID, "total", total.String())
		return nil
	})
}

// UpdateOrderStatus moves an order to a new status and records the change.
// Setting the current status again does nothing, so retries are safe. Leaving
// a terminal status is rejected as a non-retryable error.
func (a *Activities) UpdateOrderStatus(ctx context.Context, req contracts.UpdateOrderStatusRequest) error {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		var current contracts.OrderStatus
		err := tx.QueryRow(ctx, `SELECT status FROM orders WHERE order_id = $1 FOR UPDATE`, req.OrderID).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			return temporal.NewNonRetryableApplicationError("order not found: "+req.OrderID, contracts.ErrTypeInvalidOrder, nil)
		}
		if err != nil {
			return fmt.Errorf("load order: %w", err)
		}
		if current == req.Status {
			log.Info("order already in status, nothing to do", "orderId", req.OrderID, "status", current)
			return nil
		}
		if current.IsTerminal() {
			msg := fmt.Sprintf("order %s is %s and cannot move to %s", req.OrderID, current, req.Status)
			return temporal.NewNonRetryableApplicationError(msg, contracts.ErrTypeInvalidState, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET status = $2, updated_at = now() WHERE order_id = $1`, req.OrderID, req.Status); err != nil {
			return fmt.Errorf("update order: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO status_history (order_id, status, reason) VALUES ($1, $2, $3)`,
			req.OrderID, req.Status, req.Reason); err != nil {
			return fmt.Errorf("insert history: %w", err)
		}
		log.Info("order status changed", "orderId", req.OrderID, "from", current, "to", req.Status, "reason", req.Reason)
		return nil
	})
}

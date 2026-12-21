// Command delivery-svc is the Delivery service: it opens a rider search for an
// order, assigns the rider who accepts, and records delivery. It runs as a
// Temporal worker on the delivery task queue.
//
// Riders accept and complete orders through signals sent to the order workflow
// (see foodctl rider ...). The workflow owns the 60-second search window and
// calls this service to record each step.
package main

import (
	"context"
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
	platform.Main("delivery-svc", contracts.DeliveryTaskQueue, true, func(pool *pgxpool.Pool, _ *slog.Logger) platform.Registrar {
		a := &Activities{db: pool}
		return func(w worker.Worker) {
			w.RegisterActivityWithOptions(a.RequestRider, activity.RegisterOptions{Name: contracts.ActivityRequestRider})
			w.RegisterActivityWithOptions(a.AssignRider, activity.RegisterOptions{Name: contracts.ActivityAssignRider})
			w.RegisterActivityWithOptions(a.CompleteDelivery, activity.RegisterOptions{Name: contracts.ActivityCompleteDelivery})
			w.RegisterActivityWithOptions(a.CancelDeliveryRequest, activity.RegisterOptions{Name: contracts.ActivityCancelDeliveryRequest})
		}
	})
}

// Delivery statuses stored in delivery.deliveries.
const (
	statusSearching = "SEARCHING"
	statusAssigned  = "ASSIGNED"
	statusDelivered = "DELIVERED"
	statusCancelled = "CANCELLED"
)

// Activities implements the Delivery service's Temporal activities.
type Activities struct {
	db *pgxpool.Pool
}

// RequestRider opens a rider search for the order: in a real system this
// would broadcast the job to nearby riders.
func (a *Activities) RequestRider(ctx context.Context, req contracts.RequestRiderRequest) error {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	tag, err := a.db.Exec(ctx, `
		INSERT INTO deliveries (order_id, restaurant_id, status) VALUES ($1, $2, $3)
		ON CONFLICT (order_id) DO NOTHING`, req.OrderID, req.RestaurantID, statusSearching)
	if err != nil {
		return fmt.Errorf("insert delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		log.Info("rider search already open", "orderId", req.OrderID)
		return nil
	}
	log.Info("rider search opened, broadcasting to nearby riders", "orderId", req.OrderID, "restaurantId", req.RestaurantID)
	return nil
}

// AssignRider records the rider who accepted the order.
func (a *Activities) AssignRider(ctx context.Context, req contracts.AssignRiderRequest) error {
	log := activity.GetLogger(ctx)
	if req.RiderID == "" {
		return temporal.NewNonRetryableApplicationError("riderId is required", contracts.ErrTypeRiderUnavailable, nil)
	}
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	return nonRetryableIfMissing(a.transition(ctx, req.OrderID, func(tx pgx.Tx, status string, riderID *string) error {
		switch {
		case status == statusAssigned && riderID != nil && *riderID == req.RiderID:
			log.Info("rider already assigned", "orderId", req.OrderID, "riderId", req.RiderID)
			return nil
		case status != statusSearching:
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("cannot assign rider %s: delivery for %s is %s", req.RiderID, req.OrderID, status), contracts.ErrTypeRiderUnavailable, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET status = $2, rider_id = $3, assigned_at = now() WHERE order_id = $1`,
			req.OrderID, statusAssigned, req.RiderID); err != nil {
			return fmt.Errorf("assign rider: %w", err)
		}
		log.Info("rider assigned", "orderId", req.OrderID, "riderId", req.RiderID)
		return nil
	}))
}

// CompleteDelivery records that the rider handed over the order.
func (a *Activities) CompleteDelivery(ctx context.Context, req contracts.CompleteDeliveryRequest) error {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	return nonRetryableIfMissing(a.transition(ctx, req.OrderID, func(tx pgx.Tx, status string, _ *string) error {
		switch status {
		case statusDelivered:
			log.Info("delivery already completed", "orderId", req.OrderID)
			return nil
		case statusAssigned:
		default:
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("cannot complete delivery for %s in status %s", req.OrderID, status), contracts.ErrTypeInvalidState, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET status = $2, delivered_at = now() WHERE order_id = $1`,
			req.OrderID, statusDelivered); err != nil {
			return fmt.Errorf("complete delivery: %w", err)
		}
		log.Info("order delivered", "orderId", req.OrderID, "riderId", req.RiderID)
		return nil
	}))
}

// CancelDeliveryRequest is the compensation for RequestRider: it closes the
// rider search so no rider can pick up a cancelled order.
func (a *Activities) CancelDeliveryRequest(ctx context.Context, req contracts.CancelDeliveryRequest) error {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	err := a.transition(ctx, req.OrderID, func(tx pgx.Tx, status string, _ *string) error {
		switch status {
		case statusCancelled:
			log.Info("rider search already cancelled", "orderId", req.OrderID)
			return nil
		case statusSearching, statusAssigned:
		default:
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("cannot cancel delivery for %s in status %s", req.OrderID, status), contracts.ErrTypeInvalidState, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET status = $2, cancel_reason = $3, cancelled_at = now() WHERE order_id = $1`,
			req.OrderID, statusCancelled, req.Reason); err != nil {
			return fmt.Errorf("cancel delivery: %w", err)
		}
		log.Info("rider search cancelled", "orderId", req.OrderID, "reason", req.Reason)
		return nil
	})
	var notFound errDeliveryNotFound
	if errors.As(err, &notFound) {
		log.Info("no rider search to cancel", "orderId", req.OrderID)
		return nil
	}
	return err
}

type errDeliveryNotFound struct{ orderID string }

func (e errDeliveryNotFound) Error() string { return "delivery not found: " + e.orderID }

// nonRetryableIfMissing stops retries when the delivery row does not exist:
// retrying cannot create it.
func nonRetryableIfMissing(err error) error {
	var notFound errDeliveryNotFound
	if errors.As(err, &notFound) {
		return temporal.NewNonRetryableApplicationError(notFound.Error(), contracts.ErrTypeInvalidState, err)
	}
	return err
}

// transition locks the delivery row and hands its state to fn in one
// transaction.
func (a *Activities) transition(ctx context.Context, orderID string, fn func(tx pgx.Tx, status string, riderID *string) error) error {
	return pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		var (
			status  string
			riderID *string
		)
		err := tx.QueryRow(ctx, `SELECT status, rider_id FROM deliveries WHERE order_id = $1 FOR UPDATE`, orderID).Scan(&status, &riderID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errDeliveryNotFound{orderID}
		}
		if err != nil {
			return fmt.Errorf("load delivery: %w", err)
		}
		return fn(tx, status, riderID)
	})
}

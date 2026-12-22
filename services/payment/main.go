// Command payment-svc is the Payment service: it authorizes, captures and
// refunds payments against a simulated payment gateway. It runs as a Temporal
// worker on the payment task queue.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
	"github.com/foodpanda-demo/temporal-order-saga/internal/platform"
)

func main() {
	platform.Main("payment-svc", contracts.PaymentTaskQueue, true, func(pool *pgxpool.Pool, _ *slog.Logger) platform.Registrar {
		a := &Activities{db: pool}
		return func(w worker.Worker) {
			w.RegisterActivityWithOptions(a.AuthorizePayment, activity.RegisterOptions{Name: contracts.ActivityAuthorizePayment})
			w.RegisterActivityWithOptions(a.CapturePayment, activity.RegisterOptions{Name: contracts.ActivityCapturePayment})
			w.RegisterActivityWithOptions(a.RefundPayment, activity.RegisterOptions{Name: contracts.ActivityRefundPayment})
		}
	})
}

// Payment statuses stored in payments.authorizations.
const (
	statusAuthorized = "AUTHORIZED"
	statusDeclined   = "DECLINED"
	statusCaptured   = "CAPTURED"
	statusRefunded   = "REFUNDED"
)

// Activities implements the Payment service's Temporal activities.
type Activities struct {
	db *pgxpool.Pool
}

// One authorization and at most one refund per order, so IDs derived from the
// order ID make every write idempotent.
func authorizationID(orderID string) string { return "AUTH-" + orderID }
func refundID(orderID string) string        { return "RFND-" + orderID }

// AuthorizePayment places a hold on the customer's payment method.
//
// Outcomes:
//   - declined (simulate=payment_decline): non-retryable PaymentDeclined error,
//     so Temporal stops retrying and the workflow compensates.
//   - flaky (simulate=payment_flaky): the first attempts fail with a retryable
//     GatewayTimeout error, then Temporal's retry policy succeeds.
//   - otherwise: authorized.
func (a *Activities) AuthorizePayment(ctx context.Context, req contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error) {
	log := activity.GetLogger(ctx)
	attempt := activity.GetInfo(ctx).Attempt
	authID := authorizationID(req.OrderID)

	// A previous attempt may have finished after its response was lost.
	var status string
	err := a.db.QueryRow(ctx, `SELECT status FROM authorizations WHERE order_id = $1`, req.OrderID).Scan(&status)
	switch {
	case err == nil && status == statusDeclined:
		return contracts.AuthorizePaymentResult{}, declined(req.OrderID)
	case err == nil:
		log.Info("payment already authorized, returning existing authorization", "orderId", req.OrderID, "status", status)
		return contracts.AuthorizePaymentResult{AuthorizationID: authID}, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return contracts.AuthorizePaymentResult{}, fmt.Errorf("load authorization: %w", err)
	}

	if err := platform.SimulateWork(ctx); err != nil {
		return contracts.AuthorizePaymentResult{}, err
	}

	switch req.Simulate {
	case contracts.SimulatePaymentFlaky:
		if attempt <= contracts.FlakyPaymentFailures {
			a.recordAttempt(ctx, req.OrderID, "authorize", attempt, "gateway_timeout")
			log.Warn("payment gateway timed out (simulated), Temporal will retry", "orderId", req.OrderID, "attempt", attempt)
			return contracts.AuthorizePaymentResult{}, temporal.NewApplicationError(
				fmt.Sprintf("payment gateway timeout on attempt %d (simulated)", attempt), contracts.ErrTypeGatewayTimeout)
		}
	case contracts.SimulatePaymentDecline:
		a.recordAttempt(ctx, req.OrderID, "authorize", attempt, "declined")
		if _, err := a.db.Exec(ctx, `
			INSERT INTO authorizations (authorization_id, order_id, customer_ref, amount_minor, currency, status, decline_reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (order_id) DO NOTHING`,
			authID, req.OrderID, req.CustomerRef, req.Amount.AmountMinor, req.Amount.Currency, statusDeclined, "insufficient funds (simulated)"); err != nil {
			return contracts.AuthorizePaymentResult{}, fmt.Errorf("record decline: %w", err)
		}
		log.Warn("payment declined (simulated)", "orderId", req.OrderID, "amount", req.Amount.String())
		return contracts.AuthorizePaymentResult{}, declined(req.OrderID)
	}

	a.recordAttempt(ctx, req.OrderID, "authorize", attempt, "authorized")
	if _, err := a.db.Exec(ctx, `
		INSERT INTO authorizations (authorization_id, order_id, customer_ref, amount_minor, currency, status)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (order_id) DO NOTHING`,
		authID, req.OrderID, req.CustomerRef, req.Amount.AmountMinor, req.Amount.Currency, statusAuthorized); err != nil {
		return contracts.AuthorizePaymentResult{}, fmt.Errorf("insert authorization: %w", err)
	}
	log.Info("payment authorized", "orderId", req.OrderID, "authorizationId", authID, "amount", req.Amount.String(), "attempt", attempt)
	return contracts.AuthorizePaymentResult{AuthorizationID: authID}, nil
}

// CapturePayment turns the hold into a charge after delivery.
func (a *Activities) CapturePayment(ctx context.Context, req contracts.CapturePaymentRequest) error {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		var status string
		err := tx.QueryRow(ctx, `SELECT status FROM authorizations WHERE authorization_id = $1 FOR UPDATE`, req.AuthorizationID).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return temporal.NewNonRetryableApplicationError("authorization not found: "+req.AuthorizationID, contracts.ErrTypeInvalidState, nil)
		}
		if err != nil {
			return fmt.Errorf("load authorization: %w", err)
		}
		switch status {
		case statusCaptured:
			log.Info("payment already captured", "orderId", req.OrderID)
			return nil
		case statusAuthorized:
		default:
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("cannot capture authorization %s in status %s", req.AuthorizationID, status), contracts.ErrTypeInvalidState, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE authorizations SET status = $2, updated_at = now() WHERE authorization_id = $1`,
			req.AuthorizationID, statusCaptured); err != nil {
			return fmt.Errorf("capture: %w", err)
		}
		a.recordAttemptTx(ctx, tx, req.OrderID, "capture", activity.GetInfo(ctx).Attempt, "captured")
		log.Info("payment captured", "orderId", req.OrderID, "authorizationId", req.AuthorizationID)
		return nil
	})
}

// RefundPayment is the compensation for AuthorizePayment: it releases the
// hold, or refunds the charge if it was captured. Running it twice refunds
// once.
//
// Temporal runs an activity at least once: if the worker dies after the
// refund commits but before it reports back, Temporal retries it. The row
// lock and the REFUNDED check make that retry a no-op. With simulate=
// refund_crash the process exits right after the first commit to show this.
func (a *Activities) RefundPayment(ctx context.Context, req contracts.RefundPaymentRequest) (contracts.RefundPaymentResult, error) {
	log := activity.GetLogger(ctx)
	attempt := activity.GetInfo(ctx).Attempt
	if err := platform.SimulateWork(ctx); err != nil {
		return contracts.RefundPaymentResult{}, err
	}
	var (
		result   contracts.RefundPaymentResult
		refunded bool
	)
	err := pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		var (
			status string
			amount contracts.Money
		)
		err := tx.QueryRow(ctx, `SELECT status, amount_minor, currency FROM authorizations WHERE authorization_id = $1 FOR UPDATE`,
			req.AuthorizationID).Scan(&status, &amount.AmountMinor, &amount.Currency)
		if errors.Is(err, pgx.ErrNoRows) {
			log.Info("no authorization to refund", "orderId", req.OrderID)
			return nil
		}
		if err != nil {
			return fmt.Errorf("load authorization: %w", err)
		}
		result = contracts.RefundPaymentResult{RefundID: refundID(req.OrderID), Amount: amount}
		switch status {
		case statusRefunded:
			log.Info("payment already refunded, returning existing refund", "orderId", req.OrderID)
			a.recordAttemptTx(ctx, tx, req.OrderID, "refund", attempt, "already_refunded")
			return nil
		case statusDeclined:
			log.Info("payment was declined, nothing to refund", "orderId", req.OrderID)
			result = contracts.RefundPaymentResult{}
			return nil
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO refunds (refund_id, order_id, authorization_id, amount_minor, currency, reason)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (order_id) DO NOTHING`,
			result.RefundID, req.OrderID, req.AuthorizationID, amount.AmountMinor, amount.Currency, req.Reason); err != nil {
			return fmt.Errorf("insert refund: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE authorizations SET status = $2, updated_at = now() WHERE authorization_id = $1`,
			req.AuthorizationID, statusRefunded); err != nil {
			return fmt.Errorf("mark refunded: %w", err)
		}
		a.recordAttemptTx(ctx, tx, req.OrderID, "refund", attempt, "refunded")
		refunded = true
		return nil
	})
	if err != nil {
		return result, err
	}
	if refunded {
		log.Info("payment refunded", "orderId", req.OrderID, "refundId", result.RefundID, "amount", result.Amount.String(),
			"reason", req.Reason)
		if req.Simulate == contracts.SimulateRefundCrash && attempt == 1 {
			crashAfterCommit(log, req.OrderID)
		}
	}
	return result, nil
}

// crashAfterCommit kills the process the way an OOM kill or a node failure
// would: the refund is committed, but Temporal never gets the result.
func crashAfterCommit(log interface{ Error(string, ...interface{}) }, orderID string) {
	log.Error("SIMULATED CRASH: refund committed, exiting before reporting to Temporal", "orderId", orderID)
	os.Exit(1)
}

func declined(orderID string) error {
	return temporal.NewNonRetryableApplicationError("payment declined for order "+orderID+": insufficient funds (simulated)",
		contracts.ErrTypePaymentDeclined, nil)
}

// recordAttempt logs a gateway call. It is an audit trail only, so a failure
// to write it is logged and ignored.
func (a *Activities) recordAttempt(ctx context.Context, orderID, op string, attempt int32, outcome string) {
	if _, err := a.db.Exec(ctx, `INSERT INTO gateway_attempts (order_id, operation, attempt, outcome) VALUES ($1, $2, $3, $4)`,
		orderID, op, attempt, outcome); err != nil {
		activity.GetLogger(ctx).Warn("could not record gateway attempt", "err", err)
	}
}

func (a *Activities) recordAttemptTx(ctx context.Context, tx pgx.Tx, orderID, op string, attempt int32, outcome string) {
	if _, err := tx.Exec(ctx, `INSERT INTO gateway_attempts (order_id, operation, attempt, outcome) VALUES ($1, $2, $3, $4)`,
		orderID, op, attempt, outcome); err != nil {
		activity.GetLogger(ctx).Warn("could not record gateway attempt", "err", err)
	}
}

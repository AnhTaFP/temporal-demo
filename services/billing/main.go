// Command billing-svc is the Billing service: once an order is delivered it
// issues the customer invoice and records what the restaurant, the rider and
// the platform each earn. It runs as a Temporal worker on the billing task
// queue.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
	"github.com/foodpanda-demo/temporal-order-saga/internal/platform"
)

func main() {
	platform.Main("billing-svc", contracts.BillingTaskQueue, true, func(pool *pgxpool.Pool, logger *slog.Logger) platform.Registrar {
		bps, err := strconv.Atoi(platform.Env("BILLING_COMMISSION_BPS", "2000"))
		if err != nil || bps < 0 || bps > 10000 {
			logger.Warn("invalid BILLING_COMMISSION_BPS, using 2000 (20%)", "value", platform.Env("BILLING_COMMISSION_BPS", ""))
			bps = 2000
		}
		a := &Activities{db: pool, commissionBps: int64(bps)}
		return func(w worker.Worker) {
			w.RegisterActivityWithOptions(a.CreateInvoice, activity.RegisterOptions{Name: contracts.ActivityCreateInvoice})
			w.RegisterActivityWithOptions(a.RecordPayouts, activity.RegisterOptions{Name: contracts.ActivityRecordPayouts})
		}
	})
}

// Activities implements the Billing service's Temporal activities.
type Activities struct {
	db *pgxpool.Pool
	// commissionBps is the platform commission on the food subtotal in basis
	// points (2000 = 20%).
	commissionBps int64
}

func invoiceID(orderID string) string { return "INV-" + orderID }

// CreateInvoice issues the customer invoice. One invoice per order.
func (a *Activities) CreateInvoice(ctx context.Context, req contracts.CreateInvoiceRequest) (contracts.CreateInvoiceResult, error) {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return contracts.CreateInvoiceResult{}, err
	}
	var subtotal int64
	for _, it := range req.Items {
		subtotal += int64(it.Quantity) * it.UnitPriceMinor
	}
	total := contracts.Money{AmountMinor: subtotal + req.DeliveryFee, Currency: req.Currency}
	lines, err := json.Marshal(req.Items)
	if err != nil {
		return contracts.CreateInvoiceResult{}, temporal.NewNonRetryableApplicationError("encode invoice lines", contracts.ErrTypeInvalidOrder, err)
	}
	id := invoiceID(req.OrderID)
	tag, err := a.db.Exec(ctx, `
		INSERT INTO invoices (invoice_id, order_id, customer_ref, lines, subtotal_minor, delivery_minor, total_minor, currency)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (order_id) DO NOTHING`,
		id, req.OrderID, req.CustomerRef, lines, subtotal, req.DeliveryFee, total.AmountMinor, req.Currency)
	if err != nil {
		return contracts.CreateInvoiceResult{}, fmt.Errorf("insert invoice: %w", err)
	}
	if tag.RowsAffected() == 0 {
		log.Info("invoice already issued", "orderId", req.OrderID, "invoiceId", id)
	} else {
		log.Info("invoice issued", "orderId", req.OrderID, "invoiceId", id, "total", total.String())
	}
	return contracts.CreateInvoiceResult{InvoiceID: id, Total: total}, nil
}

// RecordPayouts splits the order total:
//   - restaurant: food subtotal minus platform commission
//   - rider: the delivery fee
//   - platform: the commission
func (a *Activities) RecordPayouts(ctx context.Context, req contracts.RecordPayoutsRequest) (contracts.RecordPayoutsResult, error) {
	log := activity.GetLogger(ctx)
	if err := platform.SimulateWork(ctx); err != nil {
		return contracts.RecordPayoutsResult{}, err
	}
	cur := req.Total.Currency
	subtotal := req.Total.AmountMinor - req.DeliveryFee
	if subtotal < 0 {
		return contracts.RecordPayoutsResult{}, temporal.NewNonRetryableApplicationError("delivery fee exceeds order total", contracts.ErrTypeInvalidOrder, nil)
	}
	commission := subtotal * a.commissionBps / 10000
	res := contracts.RecordPayoutsResult{
		RestaurantPayout: contracts.Money{AmountMinor: subtotal - commission, Currency: cur},
		RiderPayout:      contracts.Money{AmountMinor: req.DeliveryFee, Currency: cur},
		PlatformRevenue:  contracts.Money{AmountMinor: commission, Currency: cur},
	}
	rows := []struct {
		party, id string
		amount    int64
	}{
		{"RESTAURANT", req.RestaurantID, res.RestaurantPayout.AmountMinor},
		{"RIDER", req.RiderID, res.RiderPayout.AmountMinor},
		{"PLATFORM", "foodpanda", res.PlatformRevenue.AmountMinor},
	}
	err := pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		for _, r := range rows {
			if _, err := tx.Exec(ctx, `
				INSERT INTO payouts (order_id, party_type, party_id, amount_minor, currency)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (order_id, party_type) DO NOTHING`,
				req.OrderID, r.party, r.id, r.amount, cur); err != nil {
				return fmt.Errorf("insert %s payout: %w", r.party, err)
			}
		}
		return nil
	})
	if err != nil {
		return contracts.RecordPayoutsResult{}, err
	}
	log.Info("payouts recorded", "orderId", req.OrderID,
		"restaurant", res.RestaurantPayout.String(), "rider", res.RiderPayout.String(), "platform", res.PlatformRevenue.String())
	return res, nil
}

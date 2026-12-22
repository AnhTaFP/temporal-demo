// Package orderflow holds OrderWorkflow, the saga that coordinates the Order,
// Payment, Delivery and Billing services through Temporal.
//
// The workflow contains orchestration logic only. Every side effect is an
// activity that runs in the service that owns it, on that service's task
// queue, so the workflow never touches a service's database.
package orderflow

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
)

// Retry policies.
var (
	// retryForever is for steps that must eventually succeed. A service that
	// is down just delays the order; it resumes when the service is back.
	// Non-retryable errors still stop it.
	retryForever = &temporal.RetryPolicy{
		InitialInterval:    time.Second,
		BackoffCoefficient: 2,
		MaximumInterval:    10 * time.Second,
	}
	// retryPayment allows a few attempts for transient gateway errors, then
	// gives up so the customer is not left waiting. A decline is never
	// retried.
	retryPayment = &temporal.RetryPolicy{
		InitialInterval:        time.Second,
		BackoffCoefficient:     2,
		MaximumInterval:        5 * time.Second,
		MaximumAttempts:        5,
		NonRetryableErrorTypes: []string{contracts.ErrTypePaymentDeclined},
	}
)

// failure describes why the saga is unwinding.
type failure struct {
	status contracts.OrderStatus
	reason string
}

// compensation undoes one completed step.
type compensation struct {
	label func(f failure) string
	run   func(ctx workflow.Context, f failure) error
}

// saga is a stack of compensations, run in reverse order on failure.
type saga struct {
	steps []compensation
}

func (s *saga) add(c compensation) { s.steps = append(s.steps, c) }

// compensate runs every compensation, newest first. It uses a disconnected
// context so compensations still run if the workflow itself is cancelled. A
// compensation that fails with a non-retryable error is recorded and the rest
// still run: one stuck undo must not block the others.
func (s *saga) compensate(ctx workflow.Context, st *contracts.OrderState, f failure) {
	logger := workflow.GetLogger(ctx)
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	for i := len(s.steps) - 1; i >= 0; i-- {
		c := s.steps[i]
		label := c.label(f)
		st.CurrentStep = "Compensating: " + label
		logger.Info("running compensation", "compensation", label)
		if err := c.run(dctx, f); err != nil {
			logger.Error("compensation failed", "compensation", label, "error", err)
			st.Compensations = append(st.Compensations, label+" (FAILED: "+err.Error()+")")
			continue
		}
		st.Compensations = append(st.Compensations, label)
	}
	s.steps = nil
}

func fixed(label string) func(failure) string { return func(failure) string { return label } }

// activityCtx sets the task queue (which service runs the step), timeouts,
// retry policy and the one-line summary shown in the Temporal UI.
func activityCtx(ctx workflow.Context, taskQueue, summary string, retry *temporal.RetryPolicy) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           taskQueue,
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         retry,
		Summary:             summary,
	})
}

// OrderWorkflow places a foodpanda order:
//
//	CreateOrder → AuthorizePayment → RequestRider → wait ≤60s for RiderAccepted
//	→ AssignRider → wait for DeliveryCompleted → CompleteDelivery
//	→ CapturePayment → CreateInvoice → RecordPayouts → COMPLETED
//
// Compensations:
//   - payment fails → order set to PAYMENT_FAILED
//   - no rider within the window → rider search cancelled, payment refunded,
//     order set to NO_RIDER_FOUND
//
// Once the order is delivered there is nothing left to undo: billing steps
// retry until they succeed.
func OrderWorkflow(ctx workflow.Context, in contracts.PlaceOrderInput) (contracts.OrderResult, error) {
	logger := workflow.GetLogger(ctx)
	if in.RiderSearchTimeout <= 0 {
		in.RiderSearchTimeout = contracts.DefaultRiderSearchTimeout
	}
	total := in.Total()

	st := &contracts.OrderState{
		OrderID:     in.OrderID,
		CurrentStep: "Starting",
		Simulate:    in.Simulate,
		Total:       total,
	}
	if err := workflow.SetQueryHandler(ctx, contracts.QueryGetStatus, func() (contracts.OrderState, error) {
		return *st, nil
	}); err != nil {
		return contracts.OrderResult{}, err
	}

	var s saga

	// setStatus asks the Order service, which owns the status, to change it.
	setStatus := func(ctx workflow.Context, status contracts.OrderStatus, reason string) error {
		actx := activityCtx(ctx, contracts.OrderTaskQueue, fmt.Sprintf("Order → %s", status), retryForever)
		err := workflow.ExecuteActivity(actx, contracts.ActivityUpdateOrderStatus, contracts.UpdateOrderStatusRequest{
			OrderID: in.OrderID, Status: status, Reason: reason,
		}).Get(ctx, nil)
		if err == nil {
			st.Status = status
		}
		return err
	}

	// abort unwinds the saga and fails the workflow with errType, so the
	// Temporal UI shows the order as failed with the reason.
	abort := func(status contracts.OrderStatus, errType, reason string, cause error) (contracts.OrderResult, error) {
		logger.Warn("order failed, compensating", "orderId", in.OrderID, "reason", reason)
		st.FailureReason = reason
		st.RiderDeadline = nil
		s.compensate(ctx, st, failure{status: status, reason: reason})
		st.CurrentStep = "Failed"
		return contracts.OrderResult{}, temporal.NewNonRetryableApplicationError(reason, errType, cause)
	}

	// unexpected handles errors the demo does not model, such as a
	// non-retryable invalid-state error from a service.
	unexpected := func(step string, err error) (contracts.OrderResult, error) {
		return abort(contracts.StatusCancelled, contracts.ErrTypeOrderCancelled, fmt.Sprintf("%s failed: %s", step, errMessage(err)), err)
	}

	// ---- 1. Order service: create the order ---------------------------------
	st.CurrentStep = contracts.ActivityCreateOrder
	actx := activityCtx(ctx, contracts.OrderTaskQueue, "Create order "+in.OrderID, retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityCreateOrder, contracts.CreateOrderRequest{Order: in}).Get(ctx, nil); err != nil {
		// Nothing was created, so there is nothing to compensate.
		st.CurrentStep = "Failed"
		st.FailureReason = errMessage(err)
		return contracts.OrderResult{}, err
	}
	st.Status = contracts.StatusCreated
	s.add(compensation{
		label: func(f failure) string { return fmt.Sprintf("UpdateOrderStatus → %s", f.status) },
		run: func(ctx workflow.Context, f failure) error {
			return setStatus(ctx, f.status, f.reason)
		},
	})

	// ---- 2. Payment service: authorize --------------------------------------
	st.CurrentStep = contracts.ActivityAuthorizePayment
	var auth contracts.AuthorizePaymentResult
	actx = activityCtx(ctx, contracts.PaymentTaskQueue, "Authorize "+total.String(), retryPayment)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityAuthorizePayment, contracts.AuthorizePaymentRequest{
		OrderID: in.OrderID, CustomerRef: in.CustomerRef, Amount: total, Simulate: in.Simulate,
	}).Get(ctx, &auth); err != nil {
		return abort(contracts.StatusPaymentFailed, contracts.ErrTypePaymentFailed, "payment authorization failed: "+errMessage(err), err)
	}
	st.AuthorizationID = auth.AuthorizationID
	s.add(compensation{
		label: fixed(contracts.ActivityRefundPayment),
		run: func(ctx workflow.Context, f failure) error {
			var refund contracts.RefundPaymentResult
			actx := activityCtx(ctx, contracts.PaymentTaskQueue, "Refund "+total.String(), retryForever)
			err := workflow.ExecuteActivity(actx, contracts.ActivityRefundPayment, contracts.RefundPaymentRequest{
				OrderID: in.OrderID, AuthorizationID: auth.AuthorizationID, Reason: f.reason, Simulate: in.Simulate,
			}).Get(ctx, &refund)
			st.RefundID = refund.RefundID
			return err
		},
	})
	if err := setStatus(ctx, contracts.StatusPaymentAuthorized, "authorization "+auth.AuthorizationID); err != nil {
		return unexpected("UpdateOrderStatus", err)
	}

	// ---- 3. Delivery service: open the rider search -------------------------
	st.CurrentStep = contracts.ActivityRequestRider
	actx = activityCtx(ctx, contracts.DeliveryTaskQueue, "Open rider search", retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityRequestRider, contracts.RequestRiderRequest{
		OrderID: in.OrderID, RestaurantID: in.RestaurantID,
	}).Get(ctx, nil); err != nil {
		return unexpected(contracts.ActivityRequestRider, err)
	}
	s.add(compensation{
		label: fixed(contracts.ActivityCancelDeliveryRequest),
		run: func(ctx workflow.Context, f failure) error {
			actx := activityCtx(ctx, contracts.DeliveryTaskQueue, "Cancel rider search", retryForever)
			return workflow.ExecuteActivity(actx, contracts.ActivityCancelDeliveryRequest, contracts.CancelDeliveryRequest{
				OrderID: in.OrderID, Reason: f.reason,
			}).Get(ctx, nil)
		},
	})
	if err := setStatus(ctx, contracts.StatusWaitingForRider, "rider search opened"); err != nil {
		return unexpected("UpdateOrderStatus", err)
	}

	// ---- 4. Wait for a rider, at most RiderSearchTimeout --------------------
	// The timer is durable: it lives in the Temporal server, so it keeps
	// running while workers are down or restarting.
	st.CurrentStep = "WaitingForRider"
	deadline := workflow.Now(ctx).Add(in.RiderSearchTimeout)
	st.RiderDeadline = &deadline

	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	timer := workflow.NewTimerWithOptions(timerCtx, in.RiderSearchTimeout, workflow.TimerOptions{
		Summary: fmt.Sprintf("Rider search window (%s)", in.RiderSearchTimeout),
	})
	riderCh := workflow.GetSignalChannel(ctx, contracts.SignalRiderAccepted)

	var riderID string
	timedOut := false
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(riderCh, func(c workflow.ReceiveChannel, _ bool) {
		var sig contracts.RiderAcceptedSignal
		c.Receive(ctx, &sig)
		if sig.RiderID == "" {
			logger.Warn("ignoring RiderAccepted signal without riderId")
			return
		}
		riderID = sig.RiderID
	})
	sel.AddFuture(timer, func(workflow.Future) { timedOut = true })
	for riderID == "" && !timedOut {
		sel.Select(ctx)
	}
	cancelTimer()
	st.RiderDeadline = nil

	if timedOut {
		reason := fmt.Sprintf("no rider accepted the order within %s", in.RiderSearchTimeout)
		return abort(contracts.StatusNoRiderFound, contracts.ErrTypeNoRiderFound, reason, nil)
	}

	// ---- 5. Delivery service: assign the rider ------------------------------
	st.CurrentStep = contracts.ActivityAssignRider
	actx = activityCtx(ctx, contracts.DeliveryTaskQueue, "Assign rider "+riderID, retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityAssignRider, contracts.AssignRiderRequest{
		OrderID: in.OrderID, RiderID: riderID,
	}).Get(ctx, nil); err != nil {
		return unexpected(contracts.ActivityAssignRider, err)
	}
	st.RiderID = riderID
	if err := setStatus(ctx, contracts.StatusRiderAssigned, "rider "+riderID); err != nil {
		return unexpected("UpdateOrderStatus", err)
	}

	// ---- 6. Wait for the rider to deliver -----------------------------------
	st.CurrentStep = "WaitingForDelivery"
	deliveredCh := workflow.GetSignalChannel(ctx, contracts.SignalDeliveryCompleted)
	for {
		var sig contracts.DeliveryCompletedSignal
		deliveredCh.Receive(ctx, &sig)
		if sig.RiderID == "" || sig.RiderID == riderID {
			break
		}
		logger.Warn("ignoring DeliveryCompleted from a rider not assigned to this order", "riderId", sig.RiderID, "assigned", riderID)
	}

	st.CurrentStep = contracts.ActivityCompleteDelivery
	actx = activityCtx(ctx, contracts.DeliveryTaskQueue, "Complete delivery", retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityCompleteDelivery, contracts.CompleteDeliveryRequest{
		OrderID: in.OrderID, RiderID: riderID,
	}).Get(ctx, nil); err != nil {
		return unexpected(contracts.ActivityCompleteDelivery, err)
	}
	if err := setStatus(ctx, contracts.StatusDelivered, "delivered by "+riderID); err != nil {
		return unexpected("UpdateOrderStatus", err)
	}

	// ---- 7. Billing: past the point of no return ----------------------------
	// The food has been delivered, so nothing is undone from here on. These
	// steps retry until they succeed; a failure is an incident, not a
	// cancellation.
	s.steps = nil

	st.CurrentStep = contracts.ActivityCapturePayment
	actx = activityCtx(ctx, contracts.PaymentTaskQueue, "Capture "+total.String(), retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityCapturePayment, contracts.CapturePaymentRequest{
		OrderID: in.OrderID, AuthorizationID: auth.AuthorizationID,
	}).Get(ctx, nil); err != nil {
		return contracts.OrderResult{}, err
	}

	st.CurrentStep = contracts.ActivityCreateInvoice
	var invoice contracts.CreateInvoiceResult
	actx = activityCtx(ctx, contracts.BillingTaskQueue, "Issue invoice", retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityCreateInvoice, contracts.CreateInvoiceRequest{
		OrderID: in.OrderID, CustomerRef: in.CustomerRef, Items: in.Items, DeliveryFee: in.DeliveryFee, Currency: in.Currency,
	}).Get(ctx, &invoice); err != nil {
		return contracts.OrderResult{}, err
	}
	st.InvoiceID = invoice.InvoiceID

	st.CurrentStep = contracts.ActivityRecordPayouts
	var payouts contracts.RecordPayoutsResult
	actx = activityCtx(ctx, contracts.BillingTaskQueue, "Record payouts", retryForever)
	if err := workflow.ExecuteActivity(actx, contracts.ActivityRecordPayouts, contracts.RecordPayoutsRequest{
		OrderID: in.OrderID, RestaurantID: in.RestaurantID, RiderID: riderID, Total: invoice.Total, DeliveryFee: in.DeliveryFee,
	}).Get(ctx, &payouts); err != nil {
		return contracts.OrderResult{}, err
	}

	if err := setStatus(ctx, contracts.StatusCompleted, "billing settled"); err != nil {
		return contracts.OrderResult{}, err
	}
	st.CurrentStep = "Done"
	logger.Info("order completed", "orderId", in.OrderID, "riderId", riderID, "invoiceId", invoice.InvoiceID)

	return contracts.OrderResult{
		OrderID:   in.OrderID,
		Status:    contracts.StatusCompleted,
		RiderID:   riderID,
		InvoiceID: invoice.InvoiceID,
		Payouts:   payouts,
	}, nil
}

// errMessage returns the innermost application error message, which is the
// one a service wrote, instead of Temporal's "activity error" wrapper.
func errMessage(err error) string {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Message()
	}
	return err.Error()
}

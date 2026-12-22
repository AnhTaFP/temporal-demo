package orderflow

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/foodpanda-demo/temporal-order-saga/internal/contracts"
)

// fakeServices stands in for the four services. Each activity records its
// call so tests can assert exactly which steps and compensations ran, and in
// what order.
type fakeServices struct {
	mu        sync.Mutex
	calls     []string
	authorize func(ctx context.Context, req contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error)
	refund    func(ctx context.Context, req contracts.RefundPaymentRequest) (contracts.RefundPaymentResult, error)
}

func (f *fakeServices) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeServices) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeServices) CreateOrder(_ context.Context, _ contracts.CreateOrderRequest) error {
	f.record("CreateOrder")
	return nil
}

func (f *fakeServices) UpdateOrderStatus(_ context.Context, req contracts.UpdateOrderStatusRequest) error {
	f.record("UpdateOrderStatus:" + string(req.Status))
	return nil
}

func (f *fakeServices) AuthorizePayment(ctx context.Context, req contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error) {
	f.record("AuthorizePayment")
	if f.authorize != nil {
		return f.authorize(ctx, req)
	}
	return contracts.AuthorizePaymentResult{AuthorizationID: "AUTH-" + req.OrderID}, nil
}

func (f *fakeServices) CapturePayment(_ context.Context, _ contracts.CapturePaymentRequest) error {
	f.record("CapturePayment")
	return nil
}

func (f *fakeServices) RefundPayment(ctx context.Context, req contracts.RefundPaymentRequest) (contracts.RefundPaymentResult, error) {
	f.record("RefundPayment")
	if f.refund != nil {
		return f.refund(ctx, req)
	}
	return contracts.RefundPaymentResult{RefundID: "RFND-" + req.OrderID}, nil
}

func (f *fakeServices) RequestRider(_ context.Context, _ contracts.RequestRiderRequest) error {
	f.record("RequestRider")
	return nil
}

func (f *fakeServices) AssignRider(_ context.Context, req contracts.AssignRiderRequest) error {
	f.record("AssignRider:" + req.RiderID)
	return nil
}

func (f *fakeServices) CompleteDelivery(_ context.Context, _ contracts.CompleteDeliveryRequest) error {
	f.record("CompleteDelivery")
	return nil
}

func (f *fakeServices) CancelDeliveryRequest(_ context.Context, _ contracts.CancelDeliveryRequest) error {
	f.record("CancelDeliveryRequest")
	return nil
}

func (f *fakeServices) CreateInvoice(_ context.Context, req contracts.CreateInvoiceRequest) (contracts.CreateInvoiceResult, error) {
	f.record("CreateInvoice")
	var sub int64
	for _, it := range req.Items {
		sub += int64(it.Quantity) * it.UnitPriceMinor
	}
	return contracts.CreateInvoiceResult{
		InvoiceID: "INV-" + req.OrderID,
		Total:     contracts.Money{AmountMinor: sub + req.DeliveryFee, Currency: req.Currency},
	}, nil
}

func (f *fakeServices) RecordPayouts(_ context.Context, req contracts.RecordPayoutsRequest) (contracts.RecordPayoutsResult, error) {
	f.record("RecordPayouts")
	cur := req.Total.Currency
	sub := req.Total.AmountMinor - req.DeliveryFee
	return contracts.RecordPayoutsResult{
		RestaurantPayout: contracts.Money{AmountMinor: sub * 8 / 10, Currency: cur},
		RiderPayout:      contracts.Money{AmountMinor: req.DeliveryFee, Currency: cur},
		PlatformRevenue:  contracts.Money{AmountMinor: sub * 2 / 10, Currency: cur},
	}, nil
}

type OrderWorkflowSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
	env      *testsuite.TestWorkflowEnvironment
	services *fakeServices
}

func TestOrderWorkflow(t *testing.T) { suite.Run(t, new(OrderWorkflowSuite)) }

func (s *OrderWorkflowSuite) SetupTest() {
	s.env = s.NewTestWorkflowEnvironment()
	s.services = &fakeServices{}
	f := s.services
	reg := func(fn any, name string) {
		s.env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
	reg(f.CreateOrder, contracts.ActivityCreateOrder)
	reg(f.UpdateOrderStatus, contracts.ActivityUpdateOrderStatus)
	reg(f.AuthorizePayment, contracts.ActivityAuthorizePayment)
	reg(f.CapturePayment, contracts.ActivityCapturePayment)
	reg(f.RefundPayment, contracts.ActivityRefundPayment)
	reg(f.RequestRider, contracts.ActivityRequestRider)
	reg(f.AssignRider, contracts.ActivityAssignRider)
	reg(f.CompleteDelivery, contracts.ActivityCompleteDelivery)
	reg(f.CancelDeliveryRequest, contracts.ActivityCancelDeliveryRequest)
	reg(f.CreateInvoice, contracts.ActivityCreateInvoice)
	reg(f.RecordPayouts, contracts.ActivityRecordPayouts)
}

func (s *OrderWorkflowSuite) TearDownTest() { s.env.AssertExpectations(s.T()) }

func order(simulate string) contracts.PlaceOrderInput {
	return contracts.PlaceOrderInput{
		OrderID:      "ORD-TEST01",
		CustomerRef:  "CUST-1",
		RestaurantID: "REST-1",
		Items:        []contracts.LineItem{{Name: "Chicken Rice", Quantity: 2, UnitPriceMinor: 650}},
		Currency:     "SGD",
		DeliveryFee:  299,
		Simulate:     simulate,
	}
}

func (s *OrderWorkflowSuite) signalAfter(d time.Duration, name string, payload any) {
	s.env.RegisterDelayedCallback(func() { s.env.SignalWorkflow(name, payload) }, d)
}

func (s *OrderWorkflowSuite) queryState() contracts.OrderState {
	val, err := s.env.QueryWorkflow(contracts.QueryGetStatus)
	s.Require().NoError(err)
	var st contracts.OrderState
	s.Require().NoError(val.Get(&st))
	return st
}

func (s *OrderWorkflowSuite) workflowErrorType() string {
	err := s.env.GetWorkflowError()
	s.Require().Error(err)
	var appErr *temporal.ApplicationError
	s.Require().True(errors.As(err, &appErr), "want ApplicationError, got %v", err)
	return appErr.Type()
}

// Happy path: every service runs once, in order, and billing settles.
func (s *OrderWorkflowSuite) TestHappyPath() {
	s.signalAfter(10*time.Second, contracts.SignalRiderAccepted, contracts.RiderAcceptedSignal{RiderID: "RIDER-7"})
	s.signalAfter(20*time.Minute, contracts.SignalDeliveryCompleted, contracts.DeliveryCompletedSignal{})

	s.env.ExecuteWorkflow(OrderWorkflow, order(""))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError())
	var res contracts.OrderResult
	s.Require().NoError(s.env.GetWorkflowResult(&res))
	s.Equal(contracts.StatusCompleted, res.Status)
	s.Equal("RIDER-7", res.RiderID)
	s.Equal("INV-ORD-TEST01", res.InvoiceID)
	s.Equal(int64(299), res.Payouts.RiderPayout.AmountMinor)

	s.Equal([]string{
		"CreateOrder",
		"AuthorizePayment",
		"UpdateOrderStatus:PAYMENT_AUTHORIZED",
		"RequestRider",
		"UpdateOrderStatus:WAITING_FOR_RIDER",
		"AssignRider:RIDER-7",
		"UpdateOrderStatus:RIDER_ASSIGNED",
		"CompleteDelivery",
		"UpdateOrderStatus:DELIVERED",
		"CapturePayment",
		"CreateInvoice",
		"RecordPayouts",
		"UpdateOrderStatus:COMPLETED",
	}, s.services.Calls())

	st := s.queryState()
	s.Equal(contracts.StatusCompleted, st.Status)
	s.Empty(st.Compensations)
}

// Payment declined: no retries, and the only compensation is the Order
// service setting PAYMENT_FAILED. No rider search is opened.
func (s *OrderWorkflowSuite) TestPaymentDeclined() {
	s.services.authorize = func(context.Context, contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error) {
		return contracts.AuthorizePaymentResult{}, temporal.NewNonRetryableApplicationError("declined", contracts.ErrTypePaymentDeclined, nil)
	}

	s.env.ExecuteWorkflow(OrderWorkflow, order(contracts.SimulatePaymentDecline))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Equal(contracts.ErrTypePaymentFailed, s.workflowErrorType())
	s.Equal([]string{
		"CreateOrder",
		"AuthorizePayment",
		"UpdateOrderStatus:PAYMENT_FAILED",
	}, s.services.Calls())

	st := s.queryState()
	s.Equal(contracts.StatusPaymentFailed, st.Status)
	s.Equal([]string{"UpdateOrderStatus → PAYMENT_FAILED"}, st.Compensations)
	s.Contains(st.FailureReason, "declined")
}

// Flaky gateway: two retryable failures, then success. Temporal retries
// automatically and the order completes with no compensation.
func (s *OrderWorkflowSuite) TestFlakyPaymentIsRetried() {
	s.services.authorize = func(ctx context.Context, req contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error) {
		if activity.GetInfo(ctx).Attempt <= contracts.FlakyPaymentFailures {
			return contracts.AuthorizePaymentResult{}, temporal.NewApplicationError("gateway timeout", contracts.ErrTypeGatewayTimeout)
		}
		return contracts.AuthorizePaymentResult{AuthorizationID: "AUTH-" + req.OrderID}, nil
	}
	s.signalAfter(5*time.Second, contracts.SignalRiderAccepted, contracts.RiderAcceptedSignal{RiderID: "RIDER-1"})
	s.signalAfter(10*time.Minute, contracts.SignalDeliveryCompleted, contracts.DeliveryCompletedSignal{})

	s.env.ExecuteWorkflow(OrderWorkflow, order(contracts.SimulatePaymentFlaky))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError())
	authCalls := 0
	for _, c := range s.services.Calls() {
		if c == "AuthorizePayment" {
			authCalls++
		}
		s.NotEqual("RefundPayment", c)
	}
	s.Equal(contracts.FlakyPaymentFailures+1, authCalls)
}

// Gateway down for good: the payment policy gives up after 5 attempts and the
// order is compensated to PAYMENT_FAILED.
func (s *OrderWorkflowSuite) TestPaymentRetriesExhausted() {
	s.services.authorize = func(context.Context, contracts.AuthorizePaymentRequest) (contracts.AuthorizePaymentResult, error) {
		return contracts.AuthorizePaymentResult{}, temporal.NewApplicationError("gateway timeout", contracts.ErrTypeGatewayTimeout)
	}

	s.env.ExecuteWorkflow(OrderWorkflow, order(""))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Equal(contracts.ErrTypePaymentFailed, s.workflowErrorType())
	calls := s.services.Calls()
	s.Equal(int(retryPayment.MaximumAttempts), count(calls, "AuthorizePayment"))
	s.Equal("UpdateOrderStatus:PAYMENT_FAILED", calls[len(calls)-1])
}

// No rider in 60s: the timer fires, then compensations run newest first:
// cancel the rider search, refund the payment, set NO_RIDER_FOUND.
func (s *OrderWorkflowSuite) TestNoRiderWithin60Seconds() {
	var start time.Time
	s.env.RegisterDelayedCallback(func() {
		st := s.queryState()
		s.Equal(contracts.StatusWaitingForRider, st.Status, "still waiting at 59s")
		s.NotContains(s.services.Calls(), "RefundPayment")
	}, 59*time.Second)

	start = s.env.Now()
	s.env.ExecuteWorkflow(OrderWorkflow, order(contracts.SimulateNoRider))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Equal(contracts.ErrTypeNoRiderFound, s.workflowErrorType())
	s.GreaterOrEqual(s.env.Now().Sub(start), contracts.DefaultRiderSearchTimeout)

	s.Equal([]string{
		"CreateOrder",
		"AuthorizePayment",
		"UpdateOrderStatus:PAYMENT_AUTHORIZED",
		"RequestRider",
		"UpdateOrderStatus:WAITING_FOR_RIDER",
		"CancelDeliveryRequest",
		"RefundPayment",
		"UpdateOrderStatus:NO_RIDER_FOUND",
	}, s.services.Calls())

	st := s.queryState()
	s.Equal(contracts.StatusNoRiderFound, st.Status)
	s.Equal("RFND-ORD-TEST01", st.RefundID)
	s.Equal([]string{"CancelDeliveryRequest", "RefundPayment", "UpdateOrderStatus → NO_RIDER_FOUND"}, st.Compensations)
}

// If payment-svc dies after the refund commits, Temporal sees no result and
// runs the refund again. The workflow passes the scenario flag through and
// still finishes with a single refund ID once a retry succeeds.
func (s *OrderWorkflowSuite) TestRefundRetriedAfterLostResult() {
	s.services.refund = func(ctx context.Context, req contracts.RefundPaymentRequest) (contracts.RefundPaymentResult, error) {
		s.Equal(contracts.SimulateRefundCrash, req.Simulate)
		if activity.GetInfo(ctx).Attempt == 1 {
			return contracts.RefundPaymentResult{}, errors.New("worker lost before reporting the result")
		}
		return contracts.RefundPaymentResult{RefundID: "RFND-" + req.OrderID}, nil
	}

	s.env.ExecuteWorkflow(OrderWorkflow, order(contracts.SimulateRefundCrash))

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Equal(contracts.ErrTypeNoRiderFound, s.workflowErrorType())
	refunds := 0
	for _, c := range s.services.Calls() {
		if c == "RefundPayment" {
			refunds++
		}
	}
	s.Equal(2, refunds, "the refund activity runs again after the lost result")
	st := s.queryState()
	s.Equal(contracts.StatusNoRiderFound, st.Status)
	s.Equal("RFND-ORD-TEST01", st.RefundID)
}

// A rider who accepts at 59s is in time.
func (s *OrderWorkflowSuite) TestRiderAcceptsJustInTime() {
	s.signalAfter(59*time.Second, contracts.SignalRiderAccepted, contracts.RiderAcceptedSignal{RiderID: "RIDER-9"})
	s.signalAfter(2*time.Minute, contracts.SignalDeliveryCompleted, contracts.DeliveryCompletedSignal{})

	s.env.ExecuteWorkflow(OrderWorkflow, order(""))

	s.Require().NoError(s.env.GetWorkflowError())
	s.Contains(s.services.Calls(), "AssignRider:RIDER-9")
	s.NotContains(s.services.Calls(), "RefundPayment")
}

// The status query reports the step and the rider deadline while waiting, and
// a signal without a rider ID is ignored.
func (s *OrderWorkflowSuite) TestQueryWhileWaitingForRider() {
	s.signalAfter(20*time.Second, contracts.SignalRiderAccepted, contracts.RiderAcceptedSignal{RiderID: ""})
	s.env.RegisterDelayedCallback(func() {
		st := s.queryState()
		s.Equal(contracts.StatusWaitingForRider, st.Status)
		s.Equal("WaitingForRider", st.CurrentStep)
		s.Require().NotNil(st.RiderDeadline)
		s.InDelta(30*time.Second, st.RiderDeadline.Sub(s.env.Now()), float64(time.Second))
		s.Empty(st.RiderID)
	}, 30*time.Second)

	s.env.ExecuteWorkflow(OrderWorkflow, order(""))

	s.Equal(contracts.ErrTypeNoRiderFound, s.workflowErrorType())
}

// A custom rider window is honoured.
func (s *OrderWorkflowSuite) TestCustomRiderTimeout() {
	in := order(contracts.SimulateNoRider)
	in.RiderSearchTimeout = 10 * time.Second
	start := s.env.Now()

	s.env.ExecuteWorkflow(OrderWorkflow, in)

	s.Equal(contracts.ErrTypeNoRiderFound, s.workflowErrorType())
	elapsed := s.env.Now().Sub(start)
	s.GreaterOrEqual(elapsed, 10*time.Second)
	s.Less(elapsed, contracts.DefaultRiderSearchTimeout)
}

func count(calls []string, name string) int {
	n := 0
	for _, c := range calls {
		if c == name {
			n++
		}
	}
	return n
}

func TestPlaceOrderInputValidate(t *testing.T) {
	ok := order("")
	require.NoError(t, ok.Validate())
	require.Equal(t, int64(2*650+299), ok.Total().AmountMinor)

	bad := ok
	bad.Simulate = "meteor_strike"
	require.Error(t, bad.Validate())

	bad = ok
	bad.Items = nil
	require.Error(t, bad.Validate())

	bad = ok
	bad.Currency = "dollars"
	require.Error(t, bad.Validate())
}

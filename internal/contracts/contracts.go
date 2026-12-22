// Package contracts is the only code shared between the orchestrator, the
// services and the CLI. It holds the names (task queues, activities, signals,
// queries) and the payload types that cross service boundaries through
// Temporal. Services never import each other.
package contracts

import (
	"fmt"
	"time"
)

// Task queues: one per service, so the Temporal UI shows which service ran
// each step and every service can be scaled or restarted on its own.
const (
	OrderWorkflowTaskQueue = "order-workflow-tq"
	OrderTaskQueue         = "order-tq"
	PaymentTaskQueue       = "payment-tq"
	DeliveryTaskQueue      = "delivery-tq"
	BillingTaskQueue       = "billing-tq"
)

// Workflow type.
const OrderWorkflowName = "OrderWorkflow"

// Activity names. Services register their functions under these names and the
// workflow calls them by name, so the orchestrator never links service code.
const (
	ActivityCreateOrder       = "CreateOrder"
	ActivityUpdateOrderStatus = "UpdateOrderStatus"

	ActivityAuthorizePayment = "AuthorizePayment"
	ActivityCapturePayment   = "CapturePayment"
	ActivityRefundPayment    = "RefundPayment"

	ActivityRequestRider          = "RequestRider"
	ActivityAssignRider           = "AssignRider"
	ActivityCompleteDelivery      = "CompleteDelivery"
	ActivityCancelDeliveryRequest = "CancelDeliveryRequest"

	ActivityCreateInvoice = "CreateInvoice"
	ActivityRecordPayouts = "RecordPayouts"
)

// Signals and queries.
const (
	SignalRiderAccepted     = "RiderAccepted"
	SignalDeliveryCompleted = "DeliveryCompleted"
	QueryGetStatus          = "GetStatus"
)

// Application error types. A non-retryable error type stops Temporal's retries
// and hands control back to the workflow, which then compensates.
const (
	ErrTypePaymentDeclined  = "PaymentDeclined"
	ErrTypeGatewayTimeout   = "GatewayTimeout"
	ErrTypeInvalidOrder     = "InvalidOrder"
	ErrTypeInvalidState     = "InvalidStateTransition"
	ErrTypePaymentFailed    = "PaymentFailed"
	ErrTypeNoRiderFound     = "NoRiderFound"
	ErrTypeOrderCancelled   = "OrderCancelled"
	ErrTypeRiderUnavailable = "RiderUnavailable"
)

// Simulation flags carried on the order so a demo run gives the same result
// every time.
const (
	SimulateNone           = ""
	SimulatePaymentDecline = "payment_decline"
	SimulatePaymentFlaky   = "payment_flaky"
	SimulateNoRider        = "no_rider"
	// SimulateRefundCrash is no_rider plus a crash: payment-svc exits right
	// after committing the first refund attempt, before Temporal hears back.
	SimulateRefundCrash = "refund_crash"
)

// FlakyPaymentFailures is how many attempts fail before the payment_flaky
// scenario succeeds.
const FlakyPaymentFailures = 2

// ValidSimulations lists every accepted simulation flag.
var ValidSimulations = []string{SimulateNone, SimulatePaymentDecline, SimulatePaymentFlaky, SimulateNoRider, SimulateRefundCrash}

// OrderStatus is the order's business status, owned by the Order service.
type OrderStatus string

const (
	StatusCreated           OrderStatus = "CREATED"
	StatusPaymentAuthorized OrderStatus = "PAYMENT_AUTHORIZED"
	StatusPaymentFailed     OrderStatus = "PAYMENT_FAILED"
	StatusWaitingForRider   OrderStatus = "WAITING_FOR_RIDER"
	StatusNoRiderFound      OrderStatus = "NO_RIDER_FOUND"
	StatusRiderAssigned     OrderStatus = "RIDER_ASSIGNED"
	StatusDelivered         OrderStatus = "DELIVERED"
	StatusCompleted         OrderStatus = "COMPLETED"
	// StatusCancelled covers failures the demo does not model explicitly, such
	// as a non-retryable error from a service after payment.
	StatusCancelled OrderStatus = "CANCELLED"
)

// IsTerminal reports whether no further transitions are expected.
func (s OrderStatus) IsTerminal() bool {
	switch s {
	case StatusPaymentFailed, StatusNoRiderFound, StatusCompleted, StatusCancelled:
		return true
	}
	return false
}

// WorkflowID derives the workflow ID from the order ID. Using a business key
// means placing the same order twice cannot start two workflows.
func WorkflowID(orderID string) string { return "order-" + orderID }

// Money is an amount in minor units (cents) with its ISO 4217 currency code.
// Integers avoid floating-point rounding errors.
type Money struct {
	AmountMinor int64  `json:"amountMinor"`
	Currency    string `json:"currency"`
}

func (m Money) String() string {
	return fmt.Sprintf("%s %d.%02d", m.Currency, m.AmountMinor/100, m.AmountMinor%100)
}

// LineItem is one basket entry.
type LineItem struct {
	Name           string `json:"name"`
	Quantity       int    `json:"quantity"`
	UnitPriceMinor int64  `json:"unitPriceMinor"`
}

// PlaceOrderInput is the workflow input. Customer and restaurant are opaque
// references: no personal data travels through workflow history.
type PlaceOrderInput struct {
	OrderID      string     `json:"orderId"`
	CustomerRef  string     `json:"customerRef"`
	RestaurantID string     `json:"restaurantId"`
	Items        []LineItem `json:"items"`
	Currency     string     `json:"currency"`
	DeliveryFee  int64      `json:"deliveryFeeMinor"`
	Simulate     string     `json:"simulate,omitempty"`
	// RiderSearchTimeout is how long to wait for a rider. Zero means the default.
	RiderSearchTimeout time.Duration `json:"riderSearchTimeout,omitempty"`
}

// DefaultRiderSearchTimeout is the rider search window from the spec.
const DefaultRiderSearchTimeout = 60 * time.Second

// Total is the amount charged to the customer: items plus delivery fee.
func (in PlaceOrderInput) Total() Money {
	var sum int64
	for _, it := range in.Items {
		sum += int64(it.Quantity) * it.UnitPriceMinor
	}
	return Money{AmountMinor: sum + in.DeliveryFee, Currency: in.Currency}
}

// Validate checks the input before any side effect happens.
func (in PlaceOrderInput) Validate() error {
	if in.OrderID == "" || in.CustomerRef == "" || in.RestaurantID == "" {
		return fmt.Errorf("orderId, customerRef and restaurantId are required")
	}
	if len(in.Currency) != 3 {
		return fmt.Errorf("currency must be a 3-letter ISO code, got %q", in.Currency)
	}
	if len(in.Items) == 0 {
		return fmt.Errorf("order has no items")
	}
	for _, it := range in.Items {
		if it.Quantity <= 0 || it.UnitPriceMinor < 0 || it.Name == "" {
			return fmt.Errorf("invalid line item %+v", it)
		}
	}
	if in.DeliveryFee < 0 {
		return fmt.Errorf("delivery fee cannot be negative")
	}
	valid := false
	for _, s := range ValidSimulations {
		if in.Simulate == s {
			valid = true
		}
	}
	if !valid {
		return fmt.Errorf("unknown simulate flag %q", in.Simulate)
	}
	return nil
}

// ---- Activity payloads ----

type CreateOrderRequest struct {
	Order PlaceOrderInput `json:"order"`
}

type UpdateOrderStatusRequest struct {
	OrderID string      `json:"orderId"`
	Status  OrderStatus `json:"status"`
	Reason  string      `json:"reason,omitempty"`
}

type AuthorizePaymentRequest struct {
	OrderID     string `json:"orderId"`
	CustomerRef string `json:"customerRef"`
	Amount      Money  `json:"amount"`
	Simulate    string `json:"simulate,omitempty"`
}

type AuthorizePaymentResult struct {
	AuthorizationID string `json:"authorizationId"`
}

type CapturePaymentRequest struct {
	OrderID         string `json:"orderId"`
	AuthorizationID string `json:"authorizationId"`
}

type RefundPaymentRequest struct {
	OrderID         string `json:"orderId"`
	AuthorizationID string `json:"authorizationId"`
	Reason          string `json:"reason"`
	Simulate        string `json:"simulate,omitempty"`
}

type RefundPaymentResult struct {
	RefundID string `json:"refundId"`
	Amount   Money  `json:"amount"`
}

type RequestRiderRequest struct {
	OrderID      string `json:"orderId"`
	RestaurantID string `json:"restaurantId"`
}

type AssignRiderRequest struct {
	OrderID string `json:"orderId"`
	RiderID string `json:"riderId"`
}

type CompleteDeliveryRequest struct {
	OrderID string `json:"orderId"`
	RiderID string `json:"riderId"`
}

type CancelDeliveryRequest struct {
	OrderID string `json:"orderId"`
	Reason  string `json:"reason"`
}

type CreateInvoiceRequest struct {
	OrderID     string     `json:"orderId"`
	CustomerRef string     `json:"customerRef"`
	Items       []LineItem `json:"items"`
	DeliveryFee int64      `json:"deliveryFeeMinor"`
	Currency    string     `json:"currency"`
}

type CreateInvoiceResult struct {
	InvoiceID string `json:"invoiceId"`
	Total     Money  `json:"total"`
}

type RecordPayoutsRequest struct {
	OrderID      string `json:"orderId"`
	RestaurantID string `json:"restaurantId"`
	RiderID      string `json:"riderId"`
	Total        Money  `json:"total"`
	DeliveryFee  int64  `json:"deliveryFeeMinor"`
}

type RecordPayoutsResult struct {
	RestaurantPayout Money `json:"restaurantPayout"`
	RiderPayout      Money `json:"riderPayout"`
	PlatformRevenue  Money `json:"platformRevenue"`
}

// ---- Signals ----

type RiderAcceptedSignal struct {
	RiderID string `json:"riderId"`
}

type DeliveryCompletedSignal struct {
	RiderID string `json:"riderId,omitempty"`
}

// ---- Query and result ----

// OrderState is the live view returned by the GetStatus query.
type OrderState struct {
	OrderID         string      `json:"orderId"`
	Status          OrderStatus `json:"status"`
	CurrentStep     string      `json:"currentStep"`
	Simulate        string      `json:"simulate,omitempty"`
	Total           Money       `json:"total"`
	AuthorizationID string      `json:"authorizationId,omitempty"`
	RiderID         string      `json:"riderId,omitempty"`
	// RiderDeadline is set while waiting for a rider. Clients compute the time
	// left against their own clock, because a query cannot read wall time.
	RiderDeadline *time.Time `json:"riderDeadline,omitempty"`
	InvoiceID     string     `json:"invoiceId,omitempty"`
	RefundID      string     `json:"refundId,omitempty"`
	Compensations []string   `json:"compensations,omitempty"`
	FailureReason string     `json:"failureReason,omitempty"`
}

// OrderResult is the workflow's return value on success.
type OrderResult struct {
	OrderID   string              `json:"orderId"`
	Status    OrderStatus         `json:"status"`
	RiderID   string              `json:"riderId"`
	InvoiceID string              `json:"invoiceId"`
	Payouts   RecordPayoutsResult `json:"payouts"`
}

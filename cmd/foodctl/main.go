// Command foodctl drives the demo: it places orders (starts OrderWorkflow),
// acts as a rider (sends signals) and shows live order status (queries).
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/AnhTaFP/temporal-demo/internal/contracts"
	"github.com/AnhTaFP/temporal-demo/internal/platform"
)

func main() {
	root := &cobra.Command{
		Use:           "foodctl",
		Short:         "Drive the foodpanda order saga demo on Temporal",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(orderCmd(), riderCmd())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func dial() (client.Client, error) {
	opts := platform.TemporalOptions(nil)
	opts.Logger = quietLogger{}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("connect to Temporal at %s: %w (is `make up` running?)", opts.HostPort, err)
	}
	return c, nil
}

func uiURL(orderID string) string {
	base := platform.Env("TEMPORAL_UI_URL", "http://localhost:8080")
	ns := platform.Env("TEMPORAL_NAMESPACE", "default")
	return fmt.Sprintf("%s/namespaces/%s/workflows/%s", base, ns, contracts.WorkflowID(orderID))
}

// ---------------------------------------------------------------- order

func orderCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "order", Short: "Place and inspect orders"}
	cmd.AddCommand(placeCmd(), statusCmd(), resultCmd())
	return cmd
}

func placeCmd() *cobra.Command {
	var (
		id, customer, restaurant, currency, simulate string
		items                                        []string
		deliveryFee                                  int64
		riderTimeout                                 time.Duration
		watch                                        bool
	)
	cmd := &cobra.Command{
		Use:   "place",
		Short: "Place an order (starts an OrderWorkflow)",
		Example: `  foodctl order place
  foodctl order place --simulate payment_decline
  foodctl order place --simulate no_rider --watch
  foodctl order place --item "Pad Thai:1:1250" --item "Thai Iced Tea:2:450" --currency SGD`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == "" {
				id = newOrderID()
			}
			lineItems, err := parseItems(items)
			if err != nil {
				return err
			}
			in := contracts.PlaceOrderInput{
				OrderID:            id,
				CustomerRef:        customer,
				RestaurantID:       restaurant,
				Items:              lineItems,
				Currency:           strings.ToUpper(currency),
				DeliveryFee:        deliveryFee,
				Simulate:           simulate,
				RiderSearchTimeout: riderTimeout,
			}
			if err := in.Validate(); err != nil {
				return err
			}
			c, err := dial()
			if err != nil {
				return err
			}
			defer c.Close()

			summary := fmt.Sprintf("%s · %s", id, in.Total())
			if simulate != "" {
				summary += " · simulate=" + simulate
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
			defer cancel()
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:            contracts.WorkflowID(id),
				TaskQueue:     contracts.OrderWorkflowTaskQueue,
				StaticSummary: summary,
			}, contracts.OrderWorkflowName, in)
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("Order placed: %s  (%s", id, in.Total())
			if simulate != "" {
				fmt.Printf(", simulate=%s", simulate)
			}
			fmt.Printf(")\n  workflow: %s  run: %s\n  UI:       %s\n", run.GetID(), run.GetRunID(), uiURL(id))
			if watch {
				fmt.Println()
				return watchOrder(cmd.Context(), c, id)
			}
			fmt.Printf("\nNext:\n  foodctl order status %s --watch\n  foodctl rider accept %s\n", id, id)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&id, "id", "", "order ID (default: random ORD-XXXXXX)")
	f.StringVar(&customer, "customer", "CUST-1001", "opaque customer reference (no personal data)")
	f.StringVar(&restaurant, "restaurant", "REST-SG-042", "restaurant ID")
	f.StringVar(&currency, "currency", platform.Env("DEMO_CURRENCY", "SGD"), "ISO 4217 currency code")
	f.Int64Var(&deliveryFee, "delivery-fee", 299, "delivery fee in minor units")
	f.StringArrayVar(&items, "item", nil, `line item as "name:qty:unitPriceMinor" (repeatable)`)
	f.StringVar(&simulate, "simulate", "", "scenario: payment_decline | payment_flaky | no_rider | refund_crash")
	f.DurationVar(&riderTimeout, "rider-timeout", 0, "rider search window (default 60s)")
	f.BoolVarP(&watch, "watch", "w", false, "follow the order until it finishes")
	return cmd
}

func statusCmd() *cobra.Command {
	var watch, asJSON bool
	cmd := &cobra.Command{
		Use:   "status <order-id>",
		Short: "Show live order status (Temporal query)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := dial()
			if err != nil {
				return err
			}
			defer c.Close()
			if watch {
				return watchOrder(cmd.Context(), c, args[0])
			}
			st, err := queryStatus(cmd.Context(), c, args[0])
			if errors.Is(err, errNoWorker) {
				wfStatus, derr := describe(cmd.Context(), c, args[0])
				if derr != nil {
					return derr
				}
				fmt.Printf("Order %s\n  Workflow:      %s\n", args[0], workflowStatusName(wfStatus))
				fmt.Println("  ⚠ The orchestrator is not answering queries (is it down?).")
				fmt.Println("    Temporal still holds this order's state, timers and signals; it resumes when a worker returns.")
				return nil
			}
			if err != nil {
				return err
			}
			if asJSON {
				enc := json.NewEncoder(os.Stdout)
				enc.SetIndent("", "  ")
				return enc.Encode(st)
			}
			wfStatus, _ := describe(cmd.Context(), c, args[0])
			printState(st, wfStatus)
			return nil
		},
	}
	cmd.Flags().BoolVarP(&watch, "watch", "w", false, "follow the order until it finishes")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print raw JSON")
	return cmd
}

func resultCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "result <order-id>",
		Short: "Wait for the order workflow to finish and print its result",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := dial()
			if err != nil {
				return err
			}
			defer c.Close()
			return printResult(cmd.Context(), c, args[0])
		},
	}
}

// ---------------------------------------------------------------- rider

func riderCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "rider", Short: "Act as a rider (sends signals to the order workflow)"}
	var rider string
	accept := &cobra.Command{
		Use:   "accept <order-id>",
		Short: "Accept the order (RiderAccepted signal)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return signal(cmd.Context(), args[0], contracts.SignalRiderAccepted, contracts.RiderAcceptedSignal{RiderID: rider},
				fmt.Sprintf("Rider %s accepted order %s", rider, args[0]))
		},
	}
	accept.Flags().StringVar(&rider, "rider", "RIDER-42", "rider ID")

	var deliverRider string
	deliver := &cobra.Command{
		Use:   "deliver <order-id>",
		Short: "Mark the order delivered (DeliveryCompleted signal)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return signal(cmd.Context(), args[0], contracts.SignalDeliveryCompleted, contracts.DeliveryCompletedSignal{RiderID: deliverRider},
				fmt.Sprintf("Order %s marked delivered", args[0]))
		},
	}
	deliver.Flags().StringVar(&deliverRider, "rider", "", "rider ID (optional; must match the assigned rider)")

	cmd.AddCommand(accept, deliver)
	return cmd
}

func signal(ctx context.Context, orderID, name string, payload any, okMsg string) error {
	c, err := dial()
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.SignalWorkflow(ctx, contracts.WorkflowID(orderID), "", name, payload); err != nil {
		var nf *serviceerror.NotFound
		if errors.As(err, &nf) {
			return fmt.Errorf("order %s is not running (finished or never placed)", orderID)
		}
		return fmt.Errorf("send %s signal: %w", name, err)
	}
	fmt.Println(okMsg)
	return nil
}

// ---------------------------------------------------------------- status

var errNoWorker = errors.New("no orchestrator worker answered the query")

func queryStatus(ctx context.Context, c client.Client, orderID string) (contracts.OrderState, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var st contracts.OrderState
	val, err := c.QueryWorkflow(ctx, contracts.WorkflowID(orderID), "", contracts.QueryGetStatus)
	if err != nil {
		var nf *serviceerror.NotFound
		switch {
		case errors.As(err, &nf):
			return st, fmt.Errorf("order %s not found", orderID)
		case workerUnavailable(err):
			return st, errNoWorker
		}
		return st, fmt.Errorf("query status: %w", err)
	}
	return st, val.Get(&st)
}

// workerUnavailable reports whether a query failed because no worker picked
// it up. The server answers this in one of two ways:
//   - it waits until the client's deadline: DeadlineExceeded;
//   - shortly before the deadline, if no worker has polled the task queue's
//     root partition within matching.queryPollerUnavailableWindow (20s by
//     default), it fails early with FailedPrecondition "no poller seen for
//     task queue recently, worker may be down".
//
// Which one you get depends on the partition the query lands on and when it
// was last polled.
func workerUnavailable(err error) bool {
	var (
		de *serviceerror.DeadlineExceeded
		fp *serviceerror.FailedPrecondition
	)
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &de):
		return true
	case errors.As(err, &fp):
		return strings.Contains(fp.Message, "no poller")
	}
	return false
}

func describe(ctx context.Context, c client.Client, orderID string) (enumspb.WorkflowExecutionStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	d, err := c.DescribeWorkflow(ctx, contracts.WorkflowID(orderID), "")
	if err != nil {
		return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, err
	}
	return d.RawResponse.GetWorkflowExecutionInfo().GetStatus(), nil
}

func workflowStatusName(s enumspb.WorkflowExecutionStatus) string {
	return strings.TrimPrefix(s.String(), "WORKFLOW_EXECUTION_STATUS_")
}

func printState(st contracts.OrderState, wf enumspb.WorkflowExecutionStatus) {
	dash := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	header := fmt.Sprintf("Order %s · %s", st.OrderID, st.Total)
	if st.Simulate != "" {
		header += " · simulate=" + st.Simulate
	}
	fmt.Println(header)
	if wf != enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
		fmt.Printf("  Workflow:      %s\n", workflowStatusName(wf))
	}
	fmt.Printf("  Order status:  %s\n", dash(string(st.Status)))
	step := st.CurrentStep
	if st.RiderDeadline != nil {
		left := time.Until(*st.RiderDeadline).Round(time.Second)
		if left < 0 {
			left = 0
		}
		step += fmt.Sprintf(" (%s left in rider window)", left)
	}
	fmt.Printf("  Current step:  %s\n", step)
	fmt.Printf("  Payment auth:  %s\n", dash(st.AuthorizationID))
	fmt.Printf("  Rider:         %s\n", dash(st.RiderID))
	if st.InvoiceID != "" {
		fmt.Printf("  Invoice:       %s\n", st.InvoiceID)
	}
	if st.RefundID != "" {
		fmt.Printf("  Refund:        %s\n", st.RefundID)
	}
	if st.FailureReason != "" {
		fmt.Printf("  Failure:       %s\n", st.FailureReason)
	}
	if len(st.Compensations) > 0 {
		fmt.Println("  Compensations:")
		for i, comp := range st.Compensations {
			fmt.Printf("    %d. %s\n", i+1, comp)
		}
	}
}

// watchOrder prints a line on every change until the workflow closes. It keeps
// going while the orchestrator is down, which is the point of the
// crash-recovery demo.
func watchOrder(ctx context.Context, c client.Client, orderID string) error {
	var last string
	workerDown := false
	lastCountdown := time.Time{}
	for {
		wf, err := describe(ctx, c, orderID)
		if err != nil {
			return fmt.Errorf("describe workflow: %w", err)
		}
		running := wf == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING

		st, err := queryStatus(ctx, c, orderID)
		switch {
		case errors.Is(err, errNoWorker):
			if !workerDown {
				fmt.Printf("%s  ⚠ orchestrator is not answering queries (down?). Temporal still holds the order's state and timers.\n", ts())
				workerDown = true
			}
		case err != nil:
			return err
		default:
			if workerDown {
				fmt.Printf("%s  ✓ orchestrator is back\n", ts())
				workerDown = false
			}
			line := fmt.Sprintf("%-20s %s", st.Status, st.CurrentStep)
			countdown := ""
			if st.RiderDeadline != nil {
				left := time.Until(*st.RiderDeadline).Round(time.Second)
				if left < 0 {
					left = 0
				}
				countdown = fmt.Sprintf("  (%s left in rider window)", left)
			}
			if line != last || (countdown != "" && time.Since(lastCountdown) >= 10*time.Second) {
				fmt.Printf("%s  %s%s\n", ts(), line, countdown)
				last = line
				lastCountdown = time.Now()
			}
		}

		if !running {
			fmt.Println()
			return printResult(ctx, c, orderID)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func printResult(ctx context.Context, c client.Client, orderID string) error {
	var res contracts.OrderResult
	err := c.GetWorkflow(ctx, contracts.WorkflowID(orderID), "").Get(ctx, &res)
	st, qerr := queryStatus(ctx, c, orderID)
	wf, _ := describe(ctx, c, orderID)
	if qerr == nil {
		printState(st, wf)
		fmt.Println()
	}
	if err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) {
			fmt.Printf("✖ Order failed [%s]: %s\n", appErr.Type(), appErr.Message())
			return nil
		}
		return fmt.Errorf("workflow failed: %w", err)
	}
	fmt.Printf("✔ Order %s completed. Rider %s, invoice %s\n", res.OrderID, res.RiderID, res.InvoiceID)
	fmt.Printf("  Payouts: restaurant %s · rider %s · platform %s\n",
		res.Payouts.RestaurantPayout, res.Payouts.RiderPayout, res.Payouts.PlatformRevenue)
	return nil
}

// ---------------------------------------------------------------- helpers

func ts() string { return time.Now().Format("15:04:05") }

func newOrderID() string {
	const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return "ORD-" + string(b)
}

func parseItems(raw []string) ([]contracts.LineItem, error) {
	if len(raw) == 0 {
		return []contracts.LineItem{
			{Name: "Hainanese Chicken Rice", Quantity: 2, UnitPriceMinor: 650},
			{Name: "Iced Milo", Quantity: 1, UnitPriceMinor: 280},
		}, nil
	}
	items := make([]contracts.LineItem, 0, len(raw))
	for _, r := range raw {
		parts := strings.Split(r, ":")
		if len(parts) != 3 {
			return nil, fmt.Errorf(`invalid --item %q, want "name:qty:unitPriceMinor"`, r)
		}
		qty, err := strconv.Atoi(parts[1])
		if err != nil {
			return nil, fmt.Errorf("invalid quantity in %q: %w", r, err)
		}
		price, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid price in %q: %w", r, err)
		}
		items = append(items, contracts.LineItem{Name: parts[0], Quantity: qty, UnitPriceMinor: price})
	}
	return items, nil
}

// quietLogger keeps the SDK's connection logs out of CLI output.
type quietLogger struct{}

func (quietLogger) Debug(string, ...any) {}
func (quietLogger) Info(string, ...any)  {}
func (quietLogger) Warn(string, ...any)  {}
func (quietLogger) Error(string, ...any) {}

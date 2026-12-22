package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/api/serviceerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fromWire converts a gRPC status the way the SDK does for server responses.
func fromWire(code codes.Code, msg string) error {
	return serviceerror.FromStatus(status.New(code, msg))
}

func TestWorkerUnavailable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"client deadline", context.DeadlineExceeded, true},
		{"wrapped client deadline", fmt.Errorf("query: %w", context.DeadlineExceeded), true},
		{"server deadline", fromWire(codes.DeadlineExceeded, "context deadline exceeded"), true},
		{"server no recent poller", fromWire(codes.FailedPrecondition, "no poller seen for task queue recently, worker may be down"), true},
		{"other failed precondition", fromWire(codes.FailedPrecondition, "namespace is not active"), false},
		{"not found", fromWire(codes.NotFound, "workflow not found"), false},
		{"unrelated", errors.New("boom"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := workerUnavailable(tt.err); got != tt.want {
				t.Fatalf("workerUnavailable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

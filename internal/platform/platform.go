// Package platform holds the bootstrap code every worker shares: config from
// environment variables, logging, and connections to Temporal and Postgres
// that wait for those dependencies to come up.
package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
)

// Env returns the environment variable or a default.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// NewLogger returns a text logger tagged with the service name. Text output
// reads well in `docker-compose logs`.
func NewLogger(service string) *slog.Logger {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	h := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(h).With("service", service)
}

// TemporalOptions builds client options from TEMPORAL_ADDRESS and
// TEMPORAL_NAMESPACE.
func TemporalOptions(logger *slog.Logger) client.Options {
	opts := client.Options{
		HostPort:  Env("TEMPORAL_ADDRESS", "localhost:7233"),
		Namespace: Env("TEMPORAL_NAMESPACE", "default"),
	}
	if logger != nil {
		opts.Logger = tlog.NewStructuredLogger(logger)
	}
	return opts
}

// DialTemporal connects to Temporal and waits until the namespace exists. In
// docker-compose the workers usually start before the server and the namespace
// job have finished, so this retries for up to `wait`.
func DialTemporal(ctx context.Context, logger *slog.Logger, wait time.Duration) (client.Client, error) {
	opts := TemporalOptions(logger)
	deadline := time.Now().Add(wait)
	backoff := time.Second
	for {
		c, err := client.DialContext(ctx, opts)
		if err == nil {
			_, err = c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: opts.Namespace})
			if err == nil {
				logger.Info("connected to Temporal", "address", opts.HostPort, "namespace", opts.Namespace)
				return c, nil
			}
			c.Close()
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("temporal not ready at %s after %s: %w", opts.HostPort, wait, err)
		}
		logger.Info("waiting for Temporal", "address", opts.HostPort, "err", err.Error())
		if err := sleep(ctx, backoff); err != nil {
			return nil, err
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// ConnectPostgres opens a pool from DATABASE_URL and waits until it answers.
func ConnectPostgres(ctx context.Context, logger *slog.Logger, wait time.Duration) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is not set")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.MaxConns = 5
	deadline := time.Now().Add(wait)
	for {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				logger.Info("connected to Postgres", "host", cfg.ConnConfig.Host, "database", cfg.ConnConfig.Database, "user", cfg.ConnConfig.User)
				return pool, nil
			}
			pool.Close()
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("postgres not ready after %s: %w", wait, err)
		}
		logger.Info("waiting for Postgres", "err", err.Error())
		if err := sleep(ctx, 2*time.Second); err != nil {
			return nil, err
		}
	}
}

// Registrar registers a service's workflows or activities on a worker.
type Registrar func(w worker.Worker)

// RunWorker connects to Temporal, starts a worker on taskQueue and blocks until
// SIGINT/SIGTERM. Running activities get a short grace period to finish.
func RunWorker(ctx context.Context, logger *slog.Logger, c client.Client, taskQueue string, register Registrar) error {
	w := worker.New(c, taskQueue, worker.Options{
		WorkerStopTimeout: 10 * time.Second,
	})
	register(w)
	logger.Info("worker started", "taskQueue", taskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		return fmt.Errorf("worker stopped: %w", err)
	}
	logger.Info("worker stopped", "taskQueue", taskQueue)
	return nil
}

// Main is the shared entry point for a service: it wires logging, Postgres
// (when needed) and Temporal, then runs the worker. It exits non-zero on
// failure so Docker's restart policy can act.
func Main(service, taskQueue string, needsDB bool, build func(pool *pgxpool.Pool, logger *slog.Logger) Registrar) {
	logger := NewLogger(service)
	ctx := context.Background()

	var pool *pgxpool.Pool
	if needsDB {
		var err error
		pool, err = ConnectPostgres(ctx, logger, 2*time.Minute)
		if err != nil {
			logger.Error("startup failed", "err", err)
			os.Exit(1)
		}
		defer pool.Close()
	}

	c, err := DialTemporal(ctx, logger, 3*time.Minute)
	if err != nil {
		logger.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer c.Close()

	if err := RunWorker(ctx, logger, c, taskQueue, build(pool, logger)); err != nil {
		logger.Error("worker failed", "err", err)
		os.Exit(1)
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// SimulateWork pauses for SIMULATED_WORK_MS (default 400ms) to stand in for
// real I/O, so activities are visible as "running" in the Temporal UI. It
// returns early if the activity is cancelled.
func SimulateWork(ctx context.Context) error {
	ms := 400
	if v := os.Getenv("SIMULATED_WORK_MS"); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &ms); err != nil {
			ms = 400
		}
	}
	if ms <= 0 {
		return nil
	}
	return sleep(ctx, time.Duration(ms)*time.Millisecond)
}

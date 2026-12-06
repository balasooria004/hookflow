// Command worker runs the HookFlow background delivery engine: the outbox
// relay (PostgreSQL → Redis Stream), the stream consumer and the worker pool
// that signs and sends webhooks. It also serves /health, /ready and /metrics
// on WORKER_OPS_ADDR.
//
// On SIGTERM it stops taking new work, lets in-flight deliveries finish
// (bounded by SHUTDOWN_TIMEOUT) and then exits.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-chi/chi/v5"
	"golang.org/x/sync/errgroup"

	"hookflow/internal/config"
	"hookflow/internal/database"
	"hookflow/internal/engine"
	"hookflow/internal/health"
	"hookflow/internal/logging"
	"hookflow/internal/metrics"
	"hookflow/internal/middleware"
	"hookflow/internal/redisx"
	"hookflow/internal/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "hookflow-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.FromEnv(config.ComponentWorker)
	if err != nil {
		return err
	}
	logger := logging.New(os.Stdout, cfg.Log, "worker").With("worker_id", cfg.Worker.ID)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := database.NewPool(ctx, cfg.Postgres, "hookflow-worker", logger)
	if err != nil {
		return err
	}
	defer pool.Close()

	rdb, err := redisx.NewClient(cfg.Redis)
	if err != nil {
		return err
	}
	defer func() {
		if err := rdb.Close(); err != nil {
			logger.Warn("close redis client", "error", err)
		}
	}()

	schemaCheck, err := database.SchemaCheck(pool)
	if err != nil {
		return err
	}

	reg := metrics.NewRegistry()
	reg.MustRegister(database.NewPoolCollector(pool))

	eng, err := engine.New(engine.Deps{
		DB:              pool,
		Redis:           rdb,
		Worker:          cfg.Worker,
		Security:        cfg.Security,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
		Registerer:      reg,
		Logger:          logger,
	})
	if err != nil {
		return err
	}

	healthHandler := health.NewHandler(logger, cfg.HTTP.ReadinessTimeout,
		health.Check{Name: "postgres", Critical: true, Run: pool.Ping},
		health.Check{Name: "schema", Critical: true, Run: schemaCheck},
		health.Check{Name: "redis", Critical: false, Run: redisx.Ping(rdb)},
	)

	// The worker exposes only operational endpoints; it serves no public API.
	ops := chi.NewRouter()
	ops.Get("/health", healthHandler.Live)
	ops.Get("/ready", healthHandler.Ready)
	ops.With(middleware.BearerToken(cfg.Security.MetricsToken)).Method(http.MethodGet, "/metrics", metrics.Handler(reg))
	srv := server.New(cfg.Worker.OpsAddr, cfg.HTTP, ops, logger)

	if len(cfg.Security.AllowedDestinationCIDRs) > 0 || cfg.Security.AllowInsecureHTTP {
		logger.Warn("relaxed webhook destination policy (development only)",
			"allow_insecure_http", cfg.Security.AllowInsecureHTTP,
			"allowed_cidrs", fmt.Sprint(cfg.Security.AllowedDestinationCIDRs))
	}
	logger.Info("starting hookflow worker", "environment", cfg.Environment,
		"concurrency", cfg.Worker.Concurrency, "delivery_timeout", cfg.Worker.DeliveryTimeout)

	// The engine and the ops server share the signal context. The ops server
	// keeps answering /health while the engine drains.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return eng.Run(gctx) })
	g.Go(func() error {
		return server.Run(gctx, srv, logger, server.Options{
			ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
			OnShutdown:      healthHandler.SetDraining,
		})
	})
	return g.Wait()
}

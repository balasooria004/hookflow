// Command api runs the HookFlow REST API.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"hookflow/internal/api"
	"hookflow/internal/config"
	"hookflow/internal/database"
	"hookflow/internal/health"
	"hookflow/internal/logging"
	"hookflow/internal/metrics"
	"hookflow/internal/redisx"
	"hookflow/internal/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "hookflow-api:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.FromEnv(config.ComponentAPI)
	if err != nil {
		return err
	}
	logger := logging.New(os.Stdout, cfg.Log, "api")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := database.NewPool(ctx, cfg.Postgres, "hookflow-api", logger)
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

	healthHandler := health.NewHandler(logger, cfg.HTTP.ReadinessTimeout,
		health.Check{Name: "postgres", Critical: true, Run: pool.Ping},
		health.Check{Name: "schema", Critical: true, Run: schemaCheck},
		health.Check{Name: "redis", Critical: false, Run: redisx.Ping(rdb)},
	)

	v1, err := api.NewV1Handlers(pool, rdb, cfg, net.DefaultResolver, logger, reg)
	if err != nil {
		return err
	}
	if len(cfg.Security.AllowedDestinationCIDRs) > 0 || cfg.Security.AllowInsecureHTTP {
		logger.Warn("relaxed webhook destination policy (development only)",
			"allow_insecure_http", cfg.Security.AllowInsecureHTTP,
			"allowed_cidrs", fmt.Sprint(cfg.Security.AllowedDestinationCIDRs))
	}

	router := api.NewRouter(api.Deps{
		Logger:         logger,
		Health:         healthHandler,
		Registry:       reg,
		HTTPMetrics:    metrics.NewHTTPMetrics(reg),
		TrustedProxies: cfg.Security.TrustedProxyCIDRs,
		MetricsToken:   cfg.Security.MetricsToken,
		V1:             v1,
	})

	srv := server.New(cfg.HTTP.Addr, cfg.HTTP, router, logger)
	logger.Info("starting hookflow api", "environment", cfg.Environment)
	return server.Run(ctx, srv, logger, server.Options{
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
		DrainDelay:      cfg.HTTP.ShutdownDrainDelay,
		OnShutdown:      healthHandler.SetDraining,
	})
}

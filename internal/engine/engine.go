// Package engine assembles the worker-side delivery engine: outbox relay,
// stream consumer, worker pool and processor. cmd/worker and the integration
// tests use it, so both run the same wiring.
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	"hookflow/internal/config"
	"hookflow/internal/delivery"
	"hookflow/internal/netguard"
	"hookflow/internal/scheduler"
	"hookflow/internal/secrets"
)

// Deps are the engine's dependencies.
type Deps struct {
	DB              *pgxpool.Pool
	Redis           *redis.Client
	Worker          config.WorkerConfig
	Security        config.SecurityConfig
	ShutdownTimeout time.Duration
	Registerer      prometheus.Registerer
	Logger          *slog.Logger
}

// Engine runs the delivery pipeline.
type Engine struct {
	relay           *scheduler.Relay
	consumer        *scheduler.Consumer
	pool            *delivery.Pool
	logger          *slog.Logger
	shutdownTimeout time.Duration
}

// New builds an Engine.
func New(d Deps) (*Engine, error) {
	cipher, err := secrets.NewCipher(d.Security.EncryptionKey, 1)
	if err != nil {
		return nil, fmt.Errorf("encryption key: %w", err)
	}
	policy := netguard.Policy{
		AllowedCIDRs:      d.Security.AllowedDestinationCIDRs,
		AllowInsecureHTTP: d.Security.AllowInsecureHTTP,
	}
	client := policy.NewHTTPClient(netguard.ClientOptions{Timeout: d.Worker.DeliveryTimeout})

	dm := delivery.NewMetrics(d.Registerer)
	proc := delivery.NewProcessor(
		delivery.NewStore(d.DB), delivery.NewSender(client), cipher, delivery.NewLimiter(), dm, d.Logger,
		delivery.ProcessorConfig{WorkerID: d.Worker.ID, LeaseDuration: d.Worker.LeaseDuration},
	)
	pool := delivery.NewPool(d.Worker.Concurrency, proc.Process, dm, d.Logger)

	relay := scheduler.NewRelay(d.DB, d.Redis, scheduler.RelayConfig{
		Stream:          d.Worker.StreamName,
		MaxLen:          d.Worker.StreamMaxLen,
		BatchSize:       d.Worker.RelayBatchSize,
		PollInterval:    d.Worker.RelayPollInterval,
		RedispatchAfter: d.Worker.RedispatchAfter,
	}, scheduler.NewRelayMetrics(d.Registerer), d.Logger)

	consumer := scheduler.NewConsumer(d.Redis, pool, scheduler.ConsumerConfig{
		Stream:    d.Worker.StreamName,
		Group:     d.Worker.StreamGroup,
		Consumer:  d.Worker.ID,
		BatchSize: d.Worker.Concurrency,
	}, d.Logger)

	return &Engine{relay: relay, consumer: consumer, pool: pool, logger: d.Logger, shutdownTimeout: d.ShutdownTimeout}, nil
}

// Run starts the pipeline and blocks until ctx is cancelled. Shutdown order:
// stop the relay and the consumer (no new work), then let in-flight
// deliveries finish within the shutdown timeout.
func (e *Engine) Run(ctx context.Context) error {
	e.pool.Start()
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return e.relay.Run(gctx) })
	g.Go(func() error { return e.consumer.Run(gctx) })
	err := g.Wait()

	e.logger.Info("draining in-flight deliveries", "timeout", e.shutdownTimeout)
	e.pool.Stop(e.shutdownTimeout)
	e.logger.Info("delivery engine stopped")
	return err
}

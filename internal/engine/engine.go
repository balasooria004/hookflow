// Package engine assembles the worker-side delivery engine: outbox relay,
// stream consumer, worker pool and processor. cmd/worker and the integration
// tests use it, so both run the same wiring.
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	"hookflow/internal/config"
	"hookflow/internal/delivery"
	"hookflow/internal/netguard"
	"hookflow/internal/ratelimit"
	"hookflow/internal/replay"
	"hookflow/internal/retention"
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
	reaper          *scheduler.Reaper
	replays         *replay.Runner
	sampler         *scheduler.QueueSampler
	retention       *retention.Runner
	pool            *delivery.Pool
	logger          *slog.Logger
	shutdownTimeout time.Duration
}

// New builds an Engine.
func New(d Deps) (*Engine, error) {
	// Defaults for callers that construct WorkerConfig directly (tests)
	// instead of loading it through config.Load, which validates these.
	w := &d.Worker
	if w.ReaperInterval <= 0 {
		w.ReaperInterval = 15 * time.Second
	}
	if w.ReclaimMinIdle <= 0 {
		w.ReclaimMinIdle = w.LeaseDuration + 30*time.Second
	}
	if w.ReplayPollInterval <= 0 {
		w.ReplayPollInterval = 2 * time.Second
	}
	if w.RetentionInterval <= 0 {
		w.RetentionInterval = time.Hour
	}
	if w.AuditRetentionDays <= 0 {
		w.AuditRetentionDays = 365
	}
	if w.StatsRetentionDays <= 0 {
		w.StatsRetentionDays = 400
	}
	if w.QueueSampleInterval <= 0 {
		w.QueueSampleInterval = 15 * time.Second
	}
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
		delivery.ProcessorConfig{
			WorkerID:      d.Worker.ID,
			LeaseDuration: d.Worker.LeaseDuration,
			RateLimiter:   ratelimit.NewTokenBucket(d.Redis, "hookflow:ratelimit:"),
		},
	)
	pool := delivery.NewPool(d.Worker.Concurrency, proc.Process, dm, d.Logger)

	relay := scheduler.NewRelay(d.DB, d.Redis, scheduler.RelayConfig{
		Stream:          d.Worker.StreamName,
		MaxLen:          d.Worker.StreamMaxLen,
		BatchSize:       d.Worker.RelayBatchSize,
		PollInterval:    d.Worker.RelayPollInterval,
		RedispatchAfter: d.Worker.RedispatchAfter,
	}, scheduler.NewRelayMetrics(d.Registerer), func(ctx context.Context, id uuid.UUID) error {
		// Redis-down fallback: hand the delivery straight to this process's pool.
		return pool.Submit(ctx, delivery.Task{DeliveryID: id})
	}, d.Logger)

	consumer := scheduler.NewConsumer(d.Redis, pool, scheduler.ConsumerConfig{
		Stream:          d.Worker.StreamName,
		Group:           d.Worker.StreamGroup,
		Consumer:        d.Worker.ID,
		BatchSize:       d.Worker.Concurrency,
		ReclaimInterval: d.Worker.ReaperInterval,
		ReclaimMinIdle:  d.Worker.ReclaimMinIdle,
	}, d.Logger)

	return &Engine{
		relay:    relay,
		consumer: consumer,
		reaper:   scheduler.NewReaper(d.DB, d.Worker.ReaperInterval, d.Registerer, d.Logger),
		replays:  replay.NewRunner(d.DB, d.Worker.ID, d.Worker.ReplayPollInterval, d.Logger),
		sampler:  scheduler.NewQueueSampler(d.DB, d.Worker.QueueSampleInterval, d.Registerer, d.Logger),
		retention: retention.NewRunner(d.DB, retention.Config{
			Interval:           d.Worker.RetentionInterval,
			AuditRetentionDays: d.Worker.AuditRetentionDays,
			StatsRetentionDays: d.Worker.StatsRetentionDays,
		}, d.Registerer, d.Logger),
		pool:            pool,
		logger:          d.Logger,
		shutdownTimeout: d.ShutdownTimeout,
	}, nil
}

// Run starts the pipeline and blocks until ctx is cancelled. Shutdown order:
// stop the relay, consumer, reaper and replay runner (no new work), then let
// in-flight deliveries finish within the shutdown timeout.
//
// Deliveries are claimed only by a free worker, so there is never claimed
// but unstarted work to hand back at shutdown; anything still queued in the
// stream stays due in PostgreSQL and is picked up by the next worker.
func (e *Engine) Run(ctx context.Context) error {
	e.pool.Start()
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return e.relay.Run(gctx) })
	g.Go(func() error { return e.consumer.Run(gctx) })
	g.Go(func() error { return e.reaper.Run(gctx) })
	g.Go(func() error { return e.replays.Run(gctx) })
	g.Go(func() error { return e.sampler.Run(gctx) })
	g.Go(func() error { return e.retention.Run(gctx) })
	err := g.Wait()

	e.logger.Info("draining in-flight deliveries", "timeout", e.shutdownTimeout)
	e.pool.Stop(e.shutdownTimeout)
	e.logger.Info("delivery engine stopped")
	return err
}

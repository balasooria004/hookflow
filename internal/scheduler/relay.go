// Package scheduler moves due deliveries from PostgreSQL to the worker pool.
//
//	Relay:    PostgreSQL (queue of record) ──XADD──► Redis Stream
//	Consumer: Redis Stream ──XREADGROUP──► worker pool ──XACK
//
// Redis is only a transport. The relay stamps dispatched_at when it publishes
// a delivery; if the message is lost (Redis restart, consumer crash) the
// delivery is still due in PostgreSQL and is published again once
// dispatched_at is older than RedispatchAfter. Duplicate messages are
// harmless because workers claim deliveries with an atomic conditional UPDATE.
package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"hookflow/internal/metrics"
)

// MessageField is the stream message field carrying the delivery ID.
const MessageField = "delivery_id"

// RelayConfig configures the relay.
type RelayConfig struct {
	Stream          string
	MaxLen          int64
	BatchSize       int
	PollInterval    time.Duration
	RedispatchAfter time.Duration
}

// LocalDispatch hands a delivery directly to this process's worker pool.
type LocalDispatch func(ctx context.Context, id uuid.UUID) error

// Relay publishes due deliveries to the Redis stream (transactional outbox relay).
//
// Redis-down fallback: if publishing fails and a LocalDispatch is configured,
// the relay switches to direct mode and hands the deliveries it has just
// stamped to the local worker pool. Each later pass first pings Redis and
// returns to stream mode as soon as it answers. Several worker processes in
// direct mode still never pick the same rows (FOR UPDATE SKIP LOCKED +
// dispatched_at), so delivery continues, merely without cross-process load
// balancing through the stream.
type Relay struct {
	db      *pgxpool.Pool
	rdb     *redis.Client
	cfg     RelayConfig
	logger  *slog.Logger
	metrics *RelayMetrics
	local   LocalDispatch
	direct  bool // only touched by the Run goroutine
}

// RelayMetrics instruments the relay.
type RelayMetrics struct {
	Dispatched      prometheus.Counter
	DispatchedLocal prometheus.Counter
	Errors          prometheus.Counter
	DirectMode      prometheus.Gauge
}

// NewRelayMetrics registers relay metrics on reg.
func NewRelayMetrics(reg prometheus.Registerer) *RelayMetrics {
	m := &RelayMetrics{
		Dispatched: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "relay", Name: "dispatched_total",
			Help: "Deliveries published to the dispatch stream.",
		}),
		DispatchedLocal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "relay", Name: "dispatched_direct_total",
			Help: "Deliveries handed directly to the local worker pool because Redis was unavailable.",
		}),
		Errors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "relay", Name: "errors_total",
			Help: "Relay passes that failed (database or Redis errors).",
		}),
		DirectMode: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "relay", Name: "direct_mode",
			Help: "1 while the relay bypasses Redis and dispatches to the local pool.",
		}),
	}
	reg.MustRegister(m.Dispatched, m.DispatchedLocal, m.Errors, m.DirectMode)
	return m
}

// NewRelay returns a Relay. local may be nil (no Redis-down fallback).
func NewRelay(db *pgxpool.Pool, rdb *redis.Client, cfg RelayConfig, m *RelayMetrics, local LocalDispatch, logger *slog.Logger) *Relay {
	return &Relay{db: db, rdb: rdb, cfg: cfg, metrics: m, local: local, logger: logger.With("component", "relay")}
}

// Run publishes due deliveries until ctx is cancelled. When a pass fills a
// whole batch it immediately runs again (catching up on backlog); otherwise
// it sleeps PollInterval.
func (r *Relay) Run(ctx context.Context) error {
	r.logger.Info("relay started", "stream", r.cfg.Stream, "poll_interval", r.cfg.PollInterval)
	backoff := r.cfg.PollInterval
	for {
		n, err := r.DispatchOnce(ctx)
		if ctx.Err() != nil {
			r.logger.Info("relay stopped")
			return nil
		}
		wait := r.cfg.PollInterval
		switch {
		case err != nil:
			r.metrics.Errors.Inc()
			r.logger.Warn("relay pass failed", "error", err, "retry_in", backoff)
			wait = backoff
			backoff = min(backoff*2, 10*time.Second)
		case n >= r.cfg.BatchSize:
			backoff = r.cfg.PollInterval
			continue // backlog: go again immediately
		default:
			backoff = r.cfg.PollInterval
		}
		select {
		case <-ctx.Done():
			r.logger.Info("relay stopped")
			return nil
		case <-time.After(wait):
		}
	}
}

// DispatchOnce runs one relay pass and returns the number of deliveries
// published. Selecting and stamping happen in one statement; FOR UPDATE
// SKIP LOCKED lets several relays (one per worker process) run concurrently
// without picking the same rows. The stream write happens after the
// statement commits: if it fails, the stamped rows are retried after
// RedispatchAfter, so nothing is lost.
func (r *Relay) DispatchOnce(ctx context.Context) (int, error) {
	rows, err := r.db.Query(ctx, `
		WITH due AS (
		    SELECT id FROM deliveries
		     WHERE status IN ('pending', 'retry_scheduled')
		       AND next_attempt_at <= now()
		       AND (dispatched_at IS NULL OR dispatched_at < now() - make_interval(secs => $1))
		     ORDER BY next_attempt_at
		     LIMIT $2
		     FOR UPDATE SKIP LOCKED
		)
		UPDATE deliveries d SET dispatched_at = now()
		  FROM due WHERE d.id = due.id
		RETURNING d.id`, r.cfg.RedispatchAfter.Seconds(), r.cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select due deliveries: %w", err)
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan delivery id: %w", err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("select due deliveries: %w", err)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	if r.direct {
		pingCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := r.rdb.Ping(pingCtx).Err()
		cancel()
		if err != nil {
			return r.dispatchLocal(ctx, ids), nil
		}
		r.setDirect(false)
		r.logger.Info("redis is reachable again; resuming stream dispatch")
	}

	pipe := r.rdb.Pipeline()
	for _, id := range ids {
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: r.cfg.Stream,
			MaxLen: r.cfg.MaxLen,
			Approx: true,
			Values: map[string]any{MessageField: id.String()},
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		if r.local != nil && ctx.Err() == nil {
			r.setDirect(true)
			r.logger.Warn("redis unavailable; dispatching directly to the local worker pool", "error", err)
			return r.dispatchLocal(ctx, ids), nil
		}
		return len(ids), fmt.Errorf("publish %d deliveries (will be re-dispatched after %s): %w",
			len(ids), r.cfg.RedispatchAfter, err)
	}
	r.metrics.Dispatched.Add(float64(len(ids)))
	return len(ids), nil
}

// dispatchLocal submits deliveries to the local pool, blocking while all
// workers are busy (backpressure). If submission stops (shutdown), the
// remaining deliveries keep their dispatched_at stamp and are re-dispatched
// after RedispatchAfter.
func (r *Relay) dispatchLocal(ctx context.Context, ids []uuid.UUID) int {
	n := 0
	for _, id := range ids {
		if err := r.local(ctx, id); err != nil {
			break
		}
		n++
	}
	r.metrics.DispatchedLocal.Add(float64(n))
	return n
}

func (r *Relay) setDirect(on bool) {
	r.direct = on
	if on {
		r.metrics.DirectMode.Set(1)
	} else {
		r.metrics.DirectMode.Set(0)
	}
}

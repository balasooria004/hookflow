package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/metrics"
)

// QueueSampler periodically refreshes queue-depth gauges. Sampling on a timer
// (rather than querying the database on every Prometheus scrape) keeps the
// cost fixed no matter how often, or by how many scrapers, /metrics is read.
// The counts use the partial indexes on live statuses, so they are
// proportional to the backlog, not to history.
type QueueSampler struct {
	db       *pgxpool.Pool
	interval time.Duration
	logger   *slog.Logger
	depth    *prometheus.GaugeVec
	dead     prometheus.Gauge
	oldest   prometheus.Gauge
}

// NewQueueSampler registers the gauges and returns a sampler.
func NewQueueSampler(db *pgxpool.Pool, interval time.Duration, reg prometheus.Registerer, logger *slog.Logger) *QueueSampler {
	s := &QueueSampler{
		db: db, interval: interval, logger: logger.With("component", "queue-sampler"),
		depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "queue", Name: "deliveries",
			Help: "Deliveries not yet finished, by state: due (ready now), scheduled (waiting for a retry), in_flight.",
		}, []string{"state"}),
		dead: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "queue", Name: "dead_letters_open",
			Help: "Failed deliveries that have not been dismissed.",
		}),
		oldest: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "queue", Name: "oldest_due_age_seconds",
			Help: "How long the oldest due delivery has been waiting (0 if none). Rising values mean workers are falling behind.",
		}),
	}
	reg.MustRegister(s.depth, s.dead, s.oldest)
	return s
}

// Run samples until ctx is cancelled.
func (s *QueueSampler) Run(ctx context.Context) error {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		if err := s.SampleOnce(ctx); err != nil && ctx.Err() == nil {
			s.logger.Warn("queue sample failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// SampleOnce refreshes the gauges.
func (s *QueueSampler) SampleOnce(ctx context.Context) error {
	var due, scheduled, inFlight int64
	var oldest float64
	if err := s.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status IN ('pending', 'retry_scheduled') AND next_attempt_at <= now()),
		       count(*) FILTER (WHERE status = 'retry_scheduled' AND next_attempt_at > now()),
		       count(*) FILTER (WHERE status = 'processing'),
		       coalesce(extract(epoch FROM now() - min(next_attempt_at)
		                FILTER (WHERE status IN ('pending', 'retry_scheduled') AND next_attempt_at <= now())), 0)
		  FROM deliveries WHERE status IN ('pending', 'processing', 'retry_scheduled')`).
		Scan(&due, &scheduled, &inFlight, &oldest); err != nil {
		return err
	}
	var dead int64
	if err := s.db.QueryRow(ctx,
		`SELECT count(*) FROM deliveries WHERE status = 'failed' AND dismissed_at IS NULL`).Scan(&dead); err != nil {
		return err
	}
	s.depth.WithLabelValues("due").Set(float64(due))
	s.depth.WithLabelValues("scheduled").Set(float64(scheduled))
	s.depth.WithLabelValues("in_flight").Set(float64(inFlight))
	s.dead.Set(float64(dead))
	s.oldest.Set(oldest)
	return nil
}

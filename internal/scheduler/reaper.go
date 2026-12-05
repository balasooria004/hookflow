package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/metrics"
)

// Reaper recovers deliveries whose worker crashed or stalled: their lease
// expired while they were still 'processing'.
//
// For each expired lease, in one statement, it
//   - moves the delivery to retry_scheduled (next attempt after the
//     organization's normal delay), or to failed with reason
//     lease_expired_max_attempts if the attempt budget is spent;
//   - records an 'abandoned' attempt, so the history shows what happened.
//
// attempt_count was already incremented when the lease was taken, so a
// delivery that crashes its worker every time ("poison" payload) still
// exhausts its attempts instead of looping forever. A worker that wakes up
// after being reaped cannot overwrite the new state: its write is fenced by
// the lease token, and its attempt number is already taken.
type Reaper struct {
	db        *pgxpool.Pool
	interval  time.Duration
	batchSize int
	logger    *slog.Logger
	reaped    *prometheus.CounterVec
}

// NewReaper returns a Reaper and registers its metric.
func NewReaper(db *pgxpool.Pool, interval time.Duration, reg prometheus.Registerer, logger *slog.Logger) *Reaper {
	r := &Reaper{
		db: db, interval: interval, batchSize: 500, logger: logger.With("component", "reaper"),
		reaped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "reaper", Name: "expired_leases_total",
			Help: "Deliveries recovered from expired leases, by resulting status.",
		}, []string{"status"}),
	}
	reg.MustRegister(r.reaped)
	return r
}

// Run reaps every interval until ctx is cancelled.
func (r *Reaper) Run(ctx context.Context) error {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		for {
			n, err := r.ReapOnce(ctx)
			if err != nil {
				if ctx.Err() == nil {
					r.logger.Warn("reap failed", "error", err)
				}
				break
			}
			if n < r.batchSize {
				break
			}
		}
	}
}

// ReapOnce recovers up to batchSize expired leases and returns how many.
func (r *Reaper) ReapOnce(ctx context.Context) (int, error) {
	rows, err := r.db.Query(ctx, `
		WITH expired AS (
		    SELECT d.id, d.lease_owner, d.last_attempt_at
		      FROM deliveries d
		     WHERE d.status = 'processing' AND d.lease_expires_at < now()
		     ORDER BY d.lease_expires_at
		     LIMIT $1
		     FOR UPDATE SKIP LOCKED
		), reaped AS (
		    UPDATE deliveries d
		       SET status          = CASE WHEN d.attempt_count >= 1 + cardinality(o.retry_schedule_seconds)
		                                  THEN 'failed' ELSE 'retry_scheduled' END,
		           failure_reason  = CASE WHEN d.attempt_count >= 1 + cardinality(o.retry_schedule_seconds)
		                                  THEN 'lease_expired_max_attempts' END,
		           completed_at    = CASE WHEN d.attempt_count >= 1 + cardinality(o.retry_schedule_seconds)
		                                  THEN now() END,
		           next_attempt_at = CASE WHEN d.attempt_count >= 1 + cardinality(o.retry_schedule_seconds)
		                                  THEN d.next_attempt_at
		                                  ELSE now() + make_interval(secs => o.retry_schedule_seconds[d.attempt_count]) END,
		           last_error      = 'lease expired: the worker crashed or stalled before recording a result',
		           last_status_code = NULL,
		           lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
		           dispatched_at = NULL
		      FROM expired e, organizations o
		     WHERE d.id = e.id AND o.id = d.organization_id
		    RETURNING d.id, d.organization_id, d.endpoint_id, d.attempt_count, d.status
		), attempts AS (
		    INSERT INTO delivery_attempts (organization_id, delivery_id, attempt_number, outcome, request_url,
		                                   error, worker_id, started_at)
		    SELECT r.organization_id, r.id, r.attempt_count, 'abandoned', w.url,
		           'lease expired before the worker recorded a result',
		           coalesce(e.lease_owner, 'unknown'), coalesce(e.last_attempt_at, now())
		      FROM reaped r
		      JOIN expired e ON e.id = r.id
		      JOIN webhook_endpoints w ON w.organization_id = r.organization_id AND w.id = r.endpoint_id
		    ON CONFLICT (delivery_id, attempt_number) DO NOTHING
		)
		SELECT status, count(*) FROM reaped GROUP BY status`, r.batchSize)
	if err != nil {
		return 0, fmt.Errorf("reap expired leases: %w", err)
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return total, fmt.Errorf("scan reap result: %w", err)
		}
		r.reaped.WithLabelValues(status).Add(float64(n))
		total += n
	}
	if err := rows.Err(); err != nil {
		return total, err
	}
	if total > 0 {
		r.logger.Warn("recovered deliveries from expired leases", "count", total)
	}
	return total, nil
}

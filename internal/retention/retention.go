// Package retention deletes data that is past its retention period:
//
//	events (with their deliveries and attempts, by cascade)  organization's event_retention_days
//	audit logs                                               AUDIT_RETENTION_DAYS (default 365)
//	hourly analytics rollups                                 STATS_RETENTION_DAYS (default 400)
//	finished replay batches                                  same as audit logs
//
// Deletes run in small batches (short transactions, bounded WAL and lock
// time) and events that still have an active delivery (pending, processing,
// retry_scheduled — e.g. a recent replay of an old event) are kept until it
// finishes. Only one worker runs a pass at a time, guarded by a PostgreSQL
// advisory lock; the others skip.
package retention

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/metrics"
)

// advisoryLockKey identifies the retention job among advisory locks.
const advisoryLockKey = 0x486f6f6b466c6f77 // "HookFlow"

// Config controls retention.
type Config struct {
	Interval           time.Duration
	AuditRetentionDays int
	StatsRetentionDays int
	BatchSize          int
}

// Runner performs retention passes.
type Runner struct {
	db      *pgxpool.Pool
	cfg     Config
	logger  *slog.Logger
	deleted *prometheus.CounterVec
}

// NewRunner returns a Runner and registers its metric.
func NewRunner(db *pgxpool.Pool, cfg Config, reg prometheus.Registerer, logger *slog.Logger) *Runner {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	r := &Runner{
		db: db, cfg: cfg, logger: logger.With("component", "retention"),
		deleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "retention", Name: "deleted_rows_total",
			Help: "Rows deleted by the retention job, by table (deliveries and attempts are removed by cascade with events).",
		}, []string{"table"}),
	}
	reg.MustRegister(r.deleted)
	return r
}

// Run performs a pass every interval until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) error {
	t := time.NewTicker(r.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Warn("retention pass failed", "error", err)
		}
	}
}

// Result counts rows deleted in one pass.
type Result struct {
	Events, AuditLogs, Stats, ReplayBatches int64
	Skipped                                 bool // another worker holds the lock
}

// RunOnce performs one retention pass.
func (r *Runner) RunOnce(ctx context.Context) (Result, error) {
	var res Result
	conn, err := r.db.Acquire(ctx)
	if err != nil {
		return res, fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	// Session-level advisory lock on this dedicated connection: held for
	// the whole pass, released explicitly (or when the connection closes).
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, int64(advisoryLockKey)).Scan(&locked); err != nil {
		return res, fmt.Errorf("advisory lock: %w", err)
	}
	if !locked {
		res.Skipped = true
		return res, nil
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, int64(advisoryLockKey))
	}()

	rows, err := conn.Query(ctx, `SELECT id, event_retention_days FROM organizations`)
	if err != nil {
		return res, fmt.Errorf("list organizations: %w", err)
	}
	type org struct {
		id   uuid.UUID
		days int32
	}
	var orgs []org
	for rows.Next() {
		var o org
		if err := rows.Scan(&o.id, &o.days); err != nil {
			rows.Close()
			return res, err
		}
		orgs = append(orgs, o)
	}
	rows.Close()

	for _, o := range orgs {
		n, err := r.batches(ctx, conn, `
			DELETE FROM events WHERE id IN (
			    SELECT e.id FROM events e
			     WHERE e.organization_id = $1
			       AND e.created_at < now() - make_interval(days => $2)
			       AND NOT EXISTS (SELECT 1 FROM deliveries d
			                        WHERE d.organization_id = e.organization_id AND d.event_id = e.id
			                          AND d.status IN ('pending', 'processing', 'retry_scheduled'))
			     ORDER BY e.created_at
			     LIMIT $3)`, o.id, o.days)
		res.Events += n
		if err != nil {
			return res, fmt.Errorf("delete events: %w", err)
		}
	}
	r.deleted.WithLabelValues("events").Add(float64(res.Events))

	if res.AuditLogs, err = r.batches(ctx, conn, `
		DELETE FROM audit_logs WHERE id IN (
		    SELECT id FROM audit_logs WHERE created_at < now() - make_interval(days => $1) ORDER BY created_at LIMIT $2)`,
		r.cfg.AuditRetentionDays); err != nil {
		return res, fmt.Errorf("delete audit logs: %w", err)
	}
	r.deleted.WithLabelValues("audit_logs").Add(float64(res.AuditLogs))

	n1, err := r.batches(ctx, conn, `
		DELETE FROM delivery_stats_hourly WHERE ctid IN (
		    SELECT ctid FROM delivery_stats_hourly WHERE bucket_start < now() - make_interval(days => $1) LIMIT $2)`,
		r.cfg.StatsRetentionDays)
	if err != nil {
		return res, fmt.Errorf("delete delivery stats: %w", err)
	}
	n2, err := r.batches(ctx, conn, `
		DELETE FROM event_stats_hourly WHERE ctid IN (
		    SELECT ctid FROM event_stats_hourly WHERE bucket_start < now() - make_interval(days => $1) LIMIT $2)`,
		r.cfg.StatsRetentionDays)
	if err != nil {
		return res, fmt.Errorf("delete event stats: %w", err)
	}
	res.Stats = n1 + n2
	r.deleted.WithLabelValues("stats").Add(float64(res.Stats))

	if res.ReplayBatches, err = r.batches(ctx, conn, `
		DELETE FROM replay_batches WHERE id IN (
		    SELECT id FROM replay_batches
		     WHERE status IN ('completed', 'failed') AND completed_at < now() - make_interval(days => $1)
		     LIMIT $2)`, r.cfg.AuditRetentionDays); err != nil {
		return res, fmt.Errorf("delete replay batches: %w", err)
	}
	r.deleted.WithLabelValues("replay_batches").Add(float64(res.ReplayBatches))

	if res.Events+res.AuditLogs+res.Stats+res.ReplayBatches > 0 {
		r.logger.Info("retention pass deleted expired data", "events", res.Events, "audit_logs", res.AuditLogs,
			"stats_rows", res.Stats, "replay_batches", res.ReplayBatches)
	}
	return res, nil
}

// batches repeats a DELETE ... LIMIT $n (the batch size is appended as the
// last argument) until it deletes fewer rows than a batch. Each statement is
// its own short transaction.
func (r *Runner) batches(ctx context.Context, conn *pgxpool.Conn, sql string, args ...any) (int64, error) {
	var total int64
	args = append(args, r.cfg.BatchSize)
	for ctx.Err() == nil {
		tag, err := conn.Exec(ctx, sql, args...)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(r.cfg.BatchSize) {
			break
		}
	}
	return total, ctx.Err()
}

package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/database"
)

// Runner processes replay batches in the worker.
//
// A batch is taken with a lease (like deliveries), processed in chunks of
// ChunkSize original deliveries ordered by (created_at, id), and its cursor
// is saved after every chunk in the same transaction that creates the
// replays. If the worker dies, the lease expires and another worker resumes
// from the saved cursor without creating duplicates: replays that already
// exist are skipped by ON CONFLICT on the one-active-replay index, and the
// cursor never moves backwards.
type Runner struct {
	db            *pgxpool.Pool
	workerID      string
	interval      time.Duration
	leaseDuration time.Duration
	chunkSize     int
	logger        *slog.Logger
}

// NewRunner returns a Runner.
func NewRunner(db *pgxpool.Pool, workerID string, interval time.Duration, logger *slog.Logger) *Runner {
	return &Runner{
		db: db, workerID: workerID, interval: interval, leaseDuration: time.Minute, chunkSize: 500,
		logger: logger.With("component", "replay-runner"),
	}
}

type claimedBatch struct {
	id, orgID, endpointID uuid.UUID
	from, to              time.Time
	statuses, eventTypes  []string
	cursorAt              *time.Time
	cursorID              *uuid.UUID
}

// Run processes batches until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) error {
	for {
		processed, err := r.RunOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			r.logger.Warn("replay batch processing failed", "error", err)
		}
		if processed {
			continue // there may be more batches waiting
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.interval):
		}
	}
}

// RunOnce claims one batch (if any) and processes it to completion. It
// reports whether a batch was claimed.
func (r *Runner) RunOnce(ctx context.Context) (bool, error) {
	b, err := r.claim(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	log := r.logger.With("replay_batch_id", b.id)
	log.Info("processing replay batch")
	for ctx.Err() == nil {
		done, err := r.processChunk(ctx, b)
		if err != nil {
			return true, err
		}
		if done {
			log.Info("replay batch finished")
			return true, nil
		}
	}
	return true, nil // shutting down: the lease expires and the batch resumes elsewhere
}

func (r *Runner) claim(ctx context.Context) (*claimedBatch, error) {
	b := &claimedBatch{}
	err := r.db.QueryRow(ctx, `
		UPDATE replay_batches
		   SET status = 'running', started_at = coalesce(started_at, now()),
		       lease_owner = $1, lease_expires_at = now() + make_interval(secs => $2)
		 WHERE id = (
		       SELECT id FROM replay_batches
		        WHERE status = 'pending' OR (status = 'running' AND lease_expires_at < now())
		        ORDER BY created_at
		        LIMIT 1
		          FOR UPDATE SKIP LOCKED)
		RETURNING id, organization_id, endpoint_id, window_start, window_end, delivery_statuses, event_types,
		          cursor_created_at, cursor_id`, r.workerID, r.leaseDuration.Seconds()).
		Scan(&b.id, &b.orgID, &b.endpointID, &b.from, &b.to, &b.statuses, &b.eventTypes, &b.cursorAt, &b.cursorID)
	return b, err
}

// errLostBatchLease aborts a chunk whose batch was taken over by another worker.
var errLostBatchLease = errors.New("replay batch lease lost")

// processChunk replays the next chunk and returns true when the batch is complete.
func (r *Runner) processChunk(ctx context.Context, b *claimedBatch) (bool, error) {
	done := false
	err := database.WithTx(ctx, r.db, func(tx pgx.Tx) error {
		var enabled, deleted bool
		if err := tx.QueryRow(ctx,
			`SELECT enabled, deleted_at IS NOT NULL FROM webhook_endpoints WHERE organization_id = $1 AND id = $2`,
			b.orgID, b.endpointID).Scan(&enabled, &deleted); err != nil {
			return fmt.Errorf("load endpoint: %w", err)
		}
		if deleted || !enabled {
			done = true
			_, err := tx.Exec(ctx, `
				UPDATE replay_batches SET status = 'failed', completed_at = now(), lease_owner = NULL, lease_expires_at = NULL,
				       error = 'endpoint was disabled or deleted during the replay'
				 WHERE id = $1 AND lease_owner = $2`, b.id, r.workerID)
			return err
		}

		var (
			matched, created int
			lastAt           *time.Time
			lastID           *uuid.UUID
		)
		err := tx.QueryRow(ctx, `
			WITH src AS (
			    SELECT d.id, d.event_id, d.created_at
			      FROM deliveries d
			      JOIN events e ON e.organization_id = d.organization_id AND e.id = d.event_id
			     WHERE d.organization_id = $1 AND d.endpoint_id = $2 AND d.replay_of_delivery_id IS NULL
			       AND d.created_at >= $3 AND d.created_at < $4
			       AND d.status = ANY($5::text[])
			       AND ($6::text[] IS NULL OR e.event_type = ANY($6::text[]))
			       AND ($7::timestamptz IS NULL OR (d.created_at, d.id) > ($7::timestamptz, $8::uuid))
			     ORDER BY d.created_at, d.id
			     LIMIT $9
			), ins AS (
			    INSERT INTO deliveries (organization_id, event_id, endpoint_id, replay_of_delivery_id, replay_batch_id)
			    SELECT $1, src.event_id, $2, src.id, $10 FROM src
			    ON CONFLICT (replay_of_delivery_id)
			       WHERE replay_of_delivery_id IS NOT NULL AND status IN ('pending', 'processing', 'retry_scheduled')
			    DO NOTHING
			    RETURNING 1
			), last AS (
			    SELECT created_at, id FROM src ORDER BY created_at DESC, id DESC LIMIT 1
			)
			SELECT (SELECT count(*) FROM src), (SELECT count(*) FROM ins),
			       (SELECT created_at FROM last), (SELECT id FROM last)`,
			b.orgID, b.endpointID, b.from, b.to, b.statuses, nilIfEmpty(b.eventTypes), b.cursorAt, b.cursorID,
			r.chunkSize, b.id).Scan(&matched, &created, &lastAt, &lastID)
		if err != nil {
			return fmt.Errorf("replay chunk: %w", err)
		}

		done = matched < r.chunkSize
		tag, err := tx.Exec(ctx, `
			UPDATE replay_batches
			   SET matched = matched + $3, replays_created = replays_created + $4, skipped = skipped + $3 - $4,
			       cursor_created_at = coalesce($5, cursor_created_at), cursor_id = coalesce($6, cursor_id),
			       status = CASE WHEN $7 THEN 'completed' ELSE status END,
			       completed_at = CASE WHEN $7 THEN now() END,
			       lease_owner = CASE WHEN $7 THEN NULL ELSE lease_owner END,
			       lease_expires_at = CASE WHEN $7 THEN NULL ELSE now() + make_interval(secs => $8) END
			 WHERE id = $1 AND lease_owner = $2`,
			b.id, r.workerID, matched, created, lastAt, lastID, done, r.leaseDuration.Seconds())
		if err != nil {
			return fmt.Errorf("update replay batch: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return errLostBatchLease // another worker owns it now; roll back this chunk
		}
		if lastAt != nil {
			b.cursorAt, b.cursorID = lastAt, lastID
		}
		return nil
	})
	if errors.Is(err, errLostBatchLease) {
		r.logger.Warn("replay batch lease lost; stopping", "replay_batch_id", b.id)
		return true, nil
	}
	return done, err
}

func nilIfEmpty(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return s
}

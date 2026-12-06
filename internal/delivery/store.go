// Package delivery executes webhook deliveries: it claims a delivery with a
// lease, signs and sends the HTTP request, and records the attempt and the
// resulting state transition.
//
// All state transitions are single conditional UPDATEs on the deliveries row:
//
//	claim:    WHERE status IN ('pending','retry_scheduled') AND next_attempt_at <= now()
//	complete: WHERE status = 'processing' AND lease_token = <token from claim>
//
// so two workers can never both claim a delivery, and a worker that lost its
// lease (e.g. it stalled and the lease was reaped) can never overwrite a
// newer state: its write matches zero rows.
package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/database"
	"hookflow/internal/retry"
	"hookflow/internal/stats"
)

var (
	// ErrNotClaimable means the delivery is not due, already claimed, or finished.
	ErrNotClaimable = errors.New("delivery not claimable")
	// ErrLeaseLost means the lease token no longer matches: another worker
	// owns the delivery now, so this worker's result is discarded.
	ErrLeaseLost = errors.New("delivery lease lost")
)

// Job is a claimed delivery with everything needed to send it.
type Job struct {
	DeliveryID     uuid.UUID
	OrganizationID uuid.UUID
	EventID        uuid.UUID
	EndpointID     uuid.UUID
	ReplayOf       *uuid.UUID
	Attempt        int // 1-based number of the attempt being made
	LeaseToken     uuid.UUID

	EventType      string
	EventData      json.RawMessage
	EventMetadata  json.RawMessage
	EventCreatedAt time.Time

	URL              string
	EndpointEnabled  bool
	EndpointDeleted  bool
	SecretCiphertext []byte
	SecretKeyVersion int16
	MaxConcurrency   int
	// RateLimitPerSecond is the endpoint's delivery rate limit (nil: none).
	RateLimitPerSecond *int

	RetrySchedule []int32
}

// Store persists delivery state.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Claim atomically takes ownership of a due delivery for leaseDuration and
// increments its attempt counter. Incrementing at claim time (not at
// completion) means a delivery that crashes its worker every time still
// exhausts its attempts instead of looping forever.
func (s *Store) Claim(ctx context.Context, id uuid.UUID, workerID string, leaseDuration time.Duration) (*Job, error) {
	j := &Job{LeaseToken: uuid.New()}
	err := s.pool.QueryRow(ctx, `
		UPDATE deliveries d
		   SET status = 'processing',
		       lease_owner = $2,
		       lease_token = $3,
		       lease_expires_at = now() + make_interval(secs => $4),
		       attempt_count = d.attempt_count + 1,
		       last_attempt_at = now()
		  FROM events e, webhook_endpoints w, organizations o
		 WHERE d.id = $1
		   AND d.status IN ('pending', 'retry_scheduled')
		   AND d.next_attempt_at <= now()
		   AND e.organization_id = d.organization_id AND e.id = d.event_id
		   AND w.organization_id = d.organization_id AND w.id = d.endpoint_id
		   AND o.id = d.organization_id
		RETURNING d.id, d.organization_id, d.event_id, d.endpoint_id, d.replay_of_delivery_id, d.attempt_count,
		          e.event_type, e.data, e.metadata, e.created_at,
		          w.url, w.enabled, w.deleted_at IS NOT NULL, w.signing_secret_ciphertext,
		          w.signing_secret_key_version, w.max_concurrency, w.rate_limit_per_second,
		          o.retry_schedule_seconds`,
		id, workerID, j.LeaseToken, leaseDuration.Seconds()).
		Scan(&j.DeliveryID, &j.OrganizationID, &j.EventID, &j.EndpointID, &j.ReplayOf, &j.Attempt,
			&j.EventType, &j.EventData, &j.EventMetadata, &j.EventCreatedAt,
			&j.URL, &j.EndpointEnabled, &j.EndpointDeleted, &j.SecretCiphertext,
			&j.SecretKeyVersion, &j.MaxConcurrency, &j.RateLimitPerSecond, &j.RetrySchedule)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotClaimable
	}
	if err != nil {
		return nil, fmt.Errorf("claim delivery: %w", err)
	}
	return j, nil
}

// AttemptRecord is the persisted history of one HTTP attempt.
type AttemptRecord struct {
	Outcome         retry.Outcome
	RequestURL      string
	RequestHeaders  map[string]string
	ResponseStatus  int
	ResponseHeaders map[string]string
	ResponseBody    string
	Error           string
	Duration        time.Duration
	StartedAt       time.Time
}

// Complete records the attempt and applies the decision in one short
// transaction. The external HTTP call has already finished: no network I/O
// happens while the transaction is open. Locks are taken in a fixed order
// (delivery, then endpoint) so concurrent completions cannot deadlock.
func (s *Store) Complete(ctx context.Context, j *Job, a AttemptRecord, d retry.Decision) error {
	var nextAttempt *time.Time
	if d.Status == retry.StatusRetryScheduled {
		nextAttempt = &d.NextAttemptAt
	}
	reqHeaders, err := json.Marshal(a.RequestHeaders)
	if err != nil {
		return fmt.Errorf("marshal request headers: %w", err)
	}
	var respHeaders []byte
	if a.ResponseHeaders != nil {
		if respHeaders, err = json.Marshal(a.ResponseHeaders); err != nil {
			return fmt.Errorf("marshal response headers: %w", err)
		}
	}
	success := d.Status == retry.StatusDelivered

	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE deliveries
			   SET status = $3::text,
			       lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
			       next_attempt_at = COALESCE($4, next_attempt_at),
			       dispatched_at = NULL,
			       last_status_code = $5,
			       last_error = NULLIF($6::text, ''),
			       failure_reason = NULLIF($7::text, ''),
			       completed_at = CASE WHEN $3::text IN ('delivered', 'failed', 'cancelled') THEN now() END
			 WHERE id = $1 AND status = 'processing' AND lease_token = $2`,
			j.DeliveryID, j.LeaseToken, d.Status, nextAttempt, nullableStatus(a.ResponseStatus),
			truncate(a.Error, 1024), d.FailureReason)
		if err != nil {
			return fmt.Errorf("update delivery: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO delivery_attempts (organization_id, delivery_id, attempt_number, outcome, request_url,
			    request_headers, response_status, response_headers, response_body, error, duration_ms,
			    worker_id, started_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9::text, ''), NULLIF($10::text, ''), $11, $12, $13)`,
			j.OrganizationID, j.DeliveryID, j.Attempt, string(a.Outcome), a.RequestURL,
			reqHeaders, nullableStatus(a.ResponseStatus), respHeaders, a.ResponseBody, truncate(a.Error, 1024),
			a.Duration.Milliseconds(), workerIDFrom(ctx), a.StartedAt); err != nil {
			return fmt.Errorf("insert attempt: %w", err)
		}

		// Endpoint health. Every worker delivering to an endpoint would update
		// this same row, serializing their commits on its row lock (measured in
		// the Phase 5 load tests as a ~250 deliveries/s ceiling per endpoint).
		// Successes therefore write only when health actually changes or
		// last_success_at is over a second old; rows not matching the WHERE are
		// not locked. Failures always increment, keeping the count exact.
		if _, err := tx.Exec(ctx, `
			UPDATE webhook_endpoints
			   SET consecutive_failures = CASE WHEN $3 THEN 0 ELSE consecutive_failures + 1 END,
			       last_success_at = CASE WHEN $3 THEN now() ELSE last_success_at END,
			       last_failure_at = CASE WHEN $3 THEN last_failure_at ELSE now() END
			 WHERE organization_id = $1 AND id = $2
			   AND (NOT $3 OR consecutive_failures <> 0 OR last_success_at IS NULL
			        OR last_success_at < now() - interval '1 second')`,
			j.OrganizationID, j.EndpointID, success); err != nil {
			return fmt.Errorf("update endpoint health: %w", err)
		}
		return recordStats(ctx, tx, j, a, d)
	})
}

// recordStats increments the hourly analytics rollup in the same transaction
// as the attempt, on a random shard to spread row-lock contention between
// workers delivering to the same endpoint (see migration 000007).
func recordStats(ctx context.Context, tx pgx.Tx, j *Job, a AttemptRecord, d retry.Decision) error {
	b2i := func(b bool) int64 {
		if b {
			return 1
		}
		return 0
	}
	latency := a.Duration.Milliseconds()
	bucket := stats.BucketIndex(latency)
	buckets := make([]int64, stats.NumBuckets)
	buckets[bucket] = 1
	_, err := tx.Exec(ctx, `
		INSERT INTO delivery_stats_hourly AS s (organization_id, endpoint_id, bucket_start, shard, attempts, successes,
		    retryable_failures, permanent_failures, retries, delivered, dead_lettered, latency_sum_ms, latency_buckets)
		VALUES ($1, $2, date_trunc('hour', now()), $3, 1, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (organization_id, endpoint_id, bucket_start, shard) DO UPDATE SET
		    attempts           = s.attempts + 1,
		    successes          = s.successes + EXCLUDED.successes,
		    retryable_failures = s.retryable_failures + EXCLUDED.retryable_failures,
		    permanent_failures = s.permanent_failures + EXCLUDED.permanent_failures,
		    retries            = s.retries + EXCLUDED.retries,
		    delivered          = s.delivered + EXCLUDED.delivered,
		    dead_lettered      = s.dead_lettered + EXCLUDED.dead_lettered,
		    latency_sum_ms     = s.latency_sum_ms + EXCLUDED.latency_sum_ms,
		    latency_buckets[$12] = s.latency_buckets[$12] + 1`,
		j.OrganizationID, j.EndpointID, rand.IntN(16),
		b2i(a.Outcome == retry.Success), b2i(a.Outcome == retry.Retryable), b2i(a.Outcome == retry.Permanent),
		b2i(j.Attempt > 1), b2i(d.Status == retry.StatusDelivered), b2i(d.Status == retry.StatusFailed),
		latency, buckets, bucket+1) // SQL arrays are 1-based
	if err != nil {
		return fmt.Errorf("record delivery stats: %w", err)
	}
	return nil
}

// Defer hands a claimed delivery back without consuming an attempt (used
// when the endpoint is at its concurrency limit).
func (s *Store) Defer(ctx context.Context, j *Job, delay time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		   SET status = CASE WHEN attempt_count - 1 = 0 THEN 'pending' ELSE 'retry_scheduled' END,
		       attempt_count = attempt_count - 1,
		       lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
		       next_attempt_at = now() + make_interval(secs => $3),
		       dispatched_at = NULL
		 WHERE id = $1 AND status = 'processing' AND lease_token = $2`,
		j.DeliveryID, j.LeaseToken, delay.Seconds())
	if err != nil {
		return fmt.Errorf("defer delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Cancel ends a claimed delivery without an attempt (endpoint disabled or deleted).
func (s *Store) Cancel(ctx context.Context, j *Job, reason string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		   SET status = 'cancelled', completed_at = now(), failure_reason = $3,
		       attempt_count = attempt_count - 1,
		       lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
		 WHERE id = $1 AND status = 'processing' AND lease_token = $2`,
		j.DeliveryID, j.LeaseToken, reason)
	if err != nil {
		return fmt.Errorf("cancel delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

func nullableStatus(code int) *int {
	if code == 0 {
		return nil
	}
	return &code
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

type workerIDKey struct{}

func withWorkerID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, workerIDKey{}, id)
}

func workerIDFrom(ctx context.Context) string {
	if id, ok := ctx.Value(workerIDKey{}).(string); ok && id != "" {
		return id
	}
	return "unknown"
}

package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/pagination"
)

// Statuses a delivery can have.
var validStatuses = map[string]bool{
	"pending": true, "processing": true, "delivered": true,
	"retry_scheduled": true, "failed": true, "cancelled": true,
}

// Delivery is the API representation of a delivery.
type Delivery struct {
	ID                 uuid.UUID  `json:"id"`
	EventID            uuid.UUID  `json:"event_id"`
	EventType          string     `json:"event_type"`
	EndpointID         uuid.UUID  `json:"endpoint_id"`
	Status             string     `json:"status"`
	AttemptCount       int32      `json:"attempt_count"`
	NextAttemptAt      *time.Time `json:"next_attempt_at"`
	LastAttemptAt      *time.Time `json:"last_attempt_at"`
	LastStatusCode     *int32     `json:"last_status_code"`
	LastError          *string    `json:"last_error"`
	FailureReason      *string    `json:"failure_reason"`
	ReplayOfDeliveryID *uuid.UUID `json:"replay_of_delivery_id"`
	ReplayBatchID      *uuid.UUID `json:"replay_batch_id"`
	DismissedAt        *time.Time `json:"dismissed_at"`
	CompletedAt        *time.Time `json:"completed_at"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// ReplaySummary is one replay of a delivery in its replay history.
type ReplaySummary struct {
	ID            uuid.UUID  `json:"id"`
	Status        string     `json:"status"`
	AttemptCount  int32      `json:"attempt_count"`
	ReplayBatchID *uuid.UUID `json:"replay_batch_id"`
	CreatedAt     time.Time  `json:"created_at"`
	CompletedAt   *time.Time `json:"completed_at"`
}

// Attempt is the API representation of a delivery attempt.
type Attempt struct {
	ID              uuid.UUID       `json:"id"`
	AttemptNumber   int32           `json:"attempt_number"`
	Outcome         string          `json:"outcome"`
	RequestURL      string          `json:"request_url"`
	RequestHeaders  json.RawMessage `json:"request_headers"`
	ResponseStatus  *int32          `json:"response_status"`
	ResponseHeaders json.RawMessage `json:"response_headers"`
	ResponseBody    *string         `json:"response_body"`
	Error           *string         `json:"error"`
	DurationMS      *int32          `json:"duration_ms"`
	WorkerID        string          `json:"worker_id"`
	StartedAt       time.Time       `json:"started_at"`
	CompletedAt     time.Time       `json:"completed_at"`
}

// Detail is a delivery with its attempt and replay history. Replays are
// those of the original delivery (replays always point at the original).
type Detail struct {
	Delivery
	Attempts []Attempt       `json:"attempts"`
	Replays  []ReplaySummary `json:"replays"`
}

// Query serves read-only delivery views for the API.
type Query struct {
	pool *pgxpool.Pool
}

// NewQuery returns a Query.
func NewQuery(pool *pgxpool.Pool) *Query { return &Query{pool: pool} }

// ListFilter narrows a delivery listing.
type ListFilter struct {
	Status     string
	EndpointID *uuid.UUID
	EventID    *uuid.UUID
}

const deliverySelect = `SELECT ` + DeliveryColumns + `
	  FROM deliveries d
	  JOIN events e ON e.organization_id = d.organization_id AND e.id = d.event_id
	 WHERE d.organization_id = $1`

func scanDelivery(row pgx.Row) (Delivery, error) {
	var d Delivery
	err := row.Scan(&d.ID, &d.EventID, &d.EventType, &d.EndpointID, &d.Status, &d.AttemptCount, &d.NextAttemptAt,
		&d.LastAttemptAt, &d.LastStatusCode, &d.LastError, &d.FailureReason, &d.ReplayOfDeliveryID,
		&d.ReplayBatchID, &d.DismissedAt, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt)
	return d, err
}

// ScanDelivery scans a row produced by DeliverySelect (exported for the
// dead-letter and replay packages, which build on the same view).
func ScanDelivery(row pgx.Row) (Delivery, error) { return scanDelivery(row) }

// DeliveryColumns is the select list of the Delivery view; it expects the
// deliveries table aliased "d" joined to events aliased "e".
const DeliveryColumns = `d.id, d.event_id, e.event_type, d.endpoint_id, d.status, d.attempt_count,
	       CASE WHEN d.status IN ('pending', 'retry_scheduled') THEN d.next_attempt_at END,
	       d.last_attempt_at, d.last_status_code, d.last_error, d.failure_reason,
	       d.replay_of_delivery_id, d.replay_batch_id, d.dismissed_at, d.completed_at, d.created_at, d.updated_at`

// List returns deliveries newest first.
func (q *Query) List(ctx context.Context, p auth.Principal, f ListFilter, page pagination.Params) (pagination.Page[Delivery], error) {
	if f.Status != "" && !validStatuses[f.Status] {
		return pagination.Page[Delivery]{}, apperr.Invalid("invalid query parameter", apperr.FieldError{
			Field: "status", Issue: "must be one of pending, processing, delivered, retry_scheduled, failed, cancelled"})
	}
	if f.EndpointID != nil {
		var exists bool
		if err := q.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM webhook_endpoints WHERE organization_id = $1 AND id = $2)`,
			p.OrganizationID, *f.EndpointID).Scan(&exists); err != nil {
			return pagination.Page[Delivery]{}, fmt.Errorf("check endpoint: %w", err)
		}
		if !exists {
			return pagination.Page[Delivery]{}, apperr.NotFound("endpoint")
		}
	}

	args := []any{p.OrganizationID}
	sql := deliverySelect
	add := func(cond string, vals ...any) {
		idx := make([]any, len(vals))
		for i, v := range vals {
			args = append(args, v)
			idx[i] = len(args)
		}
		sql += " AND " + fmt.Sprintf(cond, idx...)
	}
	if f.Status != "" {
		add("d.status = $%d", f.Status)
	}
	if f.EndpointID != nil {
		add("d.endpoint_id = $%d", *f.EndpointID)
	}
	if f.EventID != nil {
		add("d.event_id = $%d", *f.EventID)
	}
	if page.After != nil {
		add("(d.created_at, d.id) < ($%d, $%d)", page.After.CreatedAt, page.After.ID)
	}
	args = append(args, page.Limit+1)
	sql += fmt.Sprintf(" ORDER BY d.created_at DESC, d.id DESC LIMIT $%d", len(args))

	rows, err := q.pool.Query(ctx, sql, args...)
	if err != nil {
		return pagination.Page[Delivery]{}, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	var items []Delivery
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return pagination.Page[Delivery]{}, fmt.Errorf("scan delivery: %w", err)
		}
		items = append(items, d)
	}
	if err := rows.Err(); err != nil {
		return pagination.Page[Delivery]{}, err
	}
	return pagination.Build(items, page.Limit, func(d Delivery) pagination.Cursor {
		return pagination.Cursor{CreatedAt: d.CreatedAt, ID: d.ID}
	}), nil
}

// Get returns a delivery with its attempts (oldest first).
func (q *Query) Get(ctx context.Context, p auth.Principal, id uuid.UUID) (Detail, error) {
	d, err := scanDelivery(q.pool.QueryRow(ctx, deliverySelect+` AND d.id = $2`, p.OrganizationID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Detail{}, apperr.NotFound("delivery")
	}
	if err != nil {
		return Detail{}, err
	}
	attempts, err := q.Attempts(ctx, p, id)
	if err != nil {
		return Detail{}, err
	}
	root := d.ID
	if d.ReplayOfDeliveryID != nil {
		root = *d.ReplayOfDeliveryID
	}
	replays, err := q.replays(ctx, p, root)
	if err != nil {
		return Detail{}, err
	}
	return Detail{Delivery: d, Attempts: attempts, Replays: replays}, nil
}

func (q *Query) replays(ctx context.Context, p auth.Principal, rootID uuid.UUID) ([]ReplaySummary, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT id, status, attempt_count, replay_batch_id, created_at, completed_at
		  FROM deliveries
		 WHERE organization_id = $1 AND replay_of_delivery_id = $2
		 ORDER BY created_at, id`, p.OrganizationID, rootID)
	if err != nil {
		return nil, fmt.Errorf("list replays: %w", err)
	}
	defer rows.Close()
	out := []ReplaySummary{}
	for rows.Next() {
		var r ReplaySummary
		if err := rows.Scan(&r.ID, &r.Status, &r.AttemptCount, &r.ReplayBatchID, &r.CreatedAt, &r.CompletedAt); err != nil {
			return nil, fmt.Errorf("scan replay: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Attempts returns the attempt history of a delivery (oldest first).
func (q *Query) Attempts(ctx context.Context, p auth.Principal, deliveryID uuid.UUID) ([]Attempt, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT id, attempt_number, outcome, request_url, request_headers, response_status, response_headers,
		       response_body, error, duration_ms, worker_id, started_at, completed_at
		  FROM delivery_attempts
		 WHERE organization_id = $1 AND delivery_id = $2
		 ORDER BY attempt_number`, p.OrganizationID, deliveryID)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	out := []Attempt{}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.ID, &a.AttemptNumber, &a.Outcome, &a.RequestURL, &a.RequestHeaders, &a.ResponseStatus,
			&a.ResponseHeaders, &a.ResponseBody, &a.Error, &a.DurationMS, &a.WorkerID, &a.StartedAt, &a.CompletedAt); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

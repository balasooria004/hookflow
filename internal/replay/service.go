// Package replay re-sends events that were already delivered or failed.
//
// Replay rules (the "idempotency rules" of replay):
//   - A replay is a NEW delivery row linked to the original delivery via
//     replay_of_delivery_id. The original row and its attempt history are
//     never modified, so every execution keeps its own history.
//   - Replays always link to the original (never to another replay), so the
//     replay history of an original is a flat list.
//   - Only finished deliveries can be replayed (delivered, failed, cancelled);
//     replaying something still pending or in flight would deliver it twice
//     concurrently.
//   - At most one replay of an original can be active (pending, processing,
//     retry_scheduled). This is enforced by the partial unique index
//     deliveries_one_active_replay_key, so concurrent replay requests (double
//     clicks, retries) cannot create duplicates: all but one get 409.
//   - The replayed request carries the same X-HookFlow-Event-Id and a new
//     X-HookFlow-Delivery-Id, plus X-HookFlow-Replay-Of. Receivers that
//     deduplicate on the event id treat a replay of an event they already
//     processed as a no-op, which is what makes replaying safe.
package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/delivery"
	"hookflow/internal/eventtype"
	"hookflow/internal/pagination"
)

const (
	activeReplayIndex   = "deliveries_one_active_replay_key"
	originalUniqueIndex = "deliveries_event_endpoint_original_key"
	// MaxBatchWindow bounds a date-range replay.
	MaxBatchWindow = 31 * 24 * time.Hour
	// MaxBatchDeliveries bounds how many deliveries one batch may replay.
	MaxBatchDeliveries = 100_000
)

var errReplayInProgress = apperr.Conflict("replay_in_progress", "a replay of this delivery is already in progress")

// Service implements replay use cases.
type Service struct {
	pool *pgxpool.Pool
	q    *delivery.Query
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool, q *delivery.Query) *Service {
	return &Service{pool: pool, q: q}
}

func terminal(status string) bool {
	return status == "delivered" || status == "failed" || status == "cancelled"
}

type source struct {
	id, eventID, endpointID uuid.UUID
	status                  string
	replayOf                *uuid.UUID
	endpointEnabled         bool
	endpointDeleted         bool
}

// ReplayDelivery replays a finished delivery. With fromDeadLetter, the
// delivery must be in the dead-letter queue (status failed).
func (s *Service) ReplayDelivery(ctx context.Context, p auth.Principal, id uuid.UUID, fromDeadLetter bool) (delivery.Detail, error) {
	var created uuid.UUID
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var src source
		err := tx.QueryRow(ctx, `
			SELECT d.id, d.event_id, d.endpoint_id, d.status, d.replay_of_delivery_id, w.enabled, w.deleted_at IS NOT NULL
			  FROM deliveries d
			  JOIN webhook_endpoints w ON w.organization_id = d.organization_id AND w.id = d.endpoint_id
			 WHERE d.organization_id = $1 AND d.id = $2
			   FOR UPDATE OF d`, p.OrganizationID, id).
			Scan(&src.id, &src.eventID, &src.endpointID, &src.status, &src.replayOf, &src.endpointEnabled, &src.endpointDeleted)
		if errors.Is(err, pgx.ErrNoRows) {
			if fromDeadLetter {
				return apperr.NotFound("dead letter")
			}
			return apperr.NotFound("delivery")
		}
		if err != nil {
			return fmt.Errorf("load delivery: %w", err)
		}
		if fromDeadLetter && src.status != "failed" {
			return apperr.Conflict("not_dead_lettered", "only failed deliveries are in the dead-letter queue (status is "+src.status+")")
		}

		root := src.id
		if src.replayOf != nil {
			root = *src.replayOf
			var rootStatus string
			if err := tx.QueryRow(ctx, `SELECT status FROM deliveries WHERE organization_id = $1 AND id = $2 FOR UPDATE`,
				p.OrganizationID, root).Scan(&rootStatus); err != nil {
				return fmt.Errorf("load original delivery: %w", err)
			}
			if !terminal(rootStatus) {
				return inProgress()
			}
		}
		if !terminal(src.status) {
			return inProgress()
		}
		if src.endpointDeleted || !src.endpointEnabled {
			return endpointUnavailable()
		}

		if created, err = insertReplay(ctx, tx, p.OrganizationID, src.eventID, src.endpointID, &root); err != nil {
			return err
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionDeliveryReplayed, "delivery", root.String(), map[string]any{
			"source_delivery_id": src.id, "replay_delivery_id": created, "from_dead_letter": fromDeadLetter,
		}))
	})
	if err != nil {
		return delivery.Detail{}, mapReplayErr(err)
	}
	return s.q.Get(ctx, p, created)
}

// ReplayEventToEndpoint delivers an event to one specific endpoint, whether
// or not the endpoint was subscribed (or even existed) when the event was
// ingested. If the endpoint never had a delivery for the event, an original
// delivery is created; otherwise a replay of the existing one.
func (s *Service) ReplayEventToEndpoint(ctx context.Context, p auth.Principal, eventID, endpointID uuid.UUID) (delivery.Detail, error) {
	var created uuid.UUID
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE organization_id = $1 AND id = $2)`,
			p.OrganizationID, eventID).Scan(&exists); err != nil {
			return fmt.Errorf("load event: %w", err)
		}
		if !exists {
			return apperr.NotFound("event")
		}
		var enabled bool
		err := tx.QueryRow(ctx, `SELECT enabled FROM webhook_endpoints WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL`,
			p.OrganizationID, endpointID).Scan(&enabled)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("endpoint")
		}
		if err != nil {
			return fmt.Errorf("load endpoint: %w", err)
		}
		if !enabled {
			return endpointUnavailable()
		}

		var (
			originalID     uuid.UUID
			originalStatus string
		)
		err = tx.QueryRow(ctx, `
			SELECT id, status FROM deliveries
			 WHERE organization_id = $1 AND event_id = $2 AND endpoint_id = $3 AND replay_of_delivery_id IS NULL
			   FOR UPDATE`, p.OrganizationID, eventID, endpointID).Scan(&originalID, &originalStatus)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			created, err = insertReplay(ctx, tx, p.OrganizationID, eventID, endpointID, nil)
		case err != nil:
			return fmt.Errorf("load delivery: %w", err)
		case !terminal(originalStatus):
			return inProgress()
		default:
			created, err = insertReplay(ctx, tx, p.OrganizationID, eventID, endpointID, &originalID)
		}
		if err != nil {
			return err
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionEventReplayed, "event", eventID.String(), map[string]any{
			"endpoint_id": endpointID, "delivery_id": created,
		}))
	})
	if err != nil {
		return delivery.Detail{}, mapReplayErr(err)
	}
	return s.q.Get(ctx, p, created)
}

func insertReplay(ctx context.Context, tx pgx.Tx, orgID, eventID, endpointID uuid.UUID, replayOf *uuid.UUID) (uuid.UUID, error) {
	var id uuid.UUID
	err := tx.QueryRow(ctx, `
		INSERT INTO deliveries (organization_id, event_id, endpoint_id, replay_of_delivery_id)
		VALUES ($1, $2, $3, $4) RETURNING id`, orgID, eventID, endpointID, replayOf).Scan(&id)
	if err != nil {
		return uuid.Nil, fmt.Errorf("insert replay: %w", err)
	}
	return id, nil
}

// mapReplayErr turns the unique-index violations that protect replay
// invariants into client errors.
func mapReplayErr(err error) error {
	if database.IsUniqueViolation(err, activeReplayIndex) || database.IsUniqueViolation(err, originalUniqueIndex) {
		return errReplayInProgress
	}
	return err
}

func inProgress() error {
	return apperr.Conflict("delivery_in_progress",
		"the delivery has not finished yet; wait for it to complete or cancel it before replaying")
}

func endpointUnavailable() error {
	return apperr.Conflict("endpoint_disabled", "the endpoint is disabled or deleted; enable it before replaying")
}

// --- date-range batches ---------------------------------------------------------

// Batch is a date-range replay request.
type Batch struct {
	ID               uuid.UUID  `json:"id"`
	EndpointID       uuid.UUID  `json:"endpoint_id"`
	From             time.Time  `json:"from"`
	To               time.Time  `json:"to"`
	DeliveryStatuses []string   `json:"delivery_statuses"`
	EventTypes       []string   `json:"event_types"`
	Status           string     `json:"status"`
	Matched          int32      `json:"matched"`
	ReplaysCreated   int32      `json:"replays_created"`
	Skipped          int32      `json:"skipped"`
	Error            *string    `json:"error"`
	RequestedByType  string     `json:"requested_by_type"`
	RequestedByID    *string    `json:"requested_by_id"`
	CreatedAt        time.Time  `json:"created_at"`
	StartedAt        *time.Time `json:"started_at"`
	CompletedAt      *time.Time `json:"completed_at"`
}

// CreateBatchInput describes a date-range replay.
type CreateBatchInput struct {
	EndpointID uuid.UUID `json:"endpoint_id"`
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	// DeliveryStatuses selects which original deliveries to replay
	// (default: failed and cancelled).
	DeliveryStatuses []string `json:"delivery_statuses"`
	EventTypes       []string `json:"event_types"`
}

var replayableStatuses = map[string]bool{"delivered": true, "failed": true, "cancelled": true}

// CreateBatch validates and enqueues a date-range replay. Workers process it
// asynchronously; progress is visible through GetBatch.
func (s *Service) CreateBatch(ctx context.Context, p auth.Principal, in CreateBatchInput) (Batch, error) {
	var fe apperr.Fields
	if in.EndpointID == uuid.Nil {
		fe.Add("endpoint_id", "is required")
	}
	if in.From.IsZero() || in.To.IsZero() {
		fe.Add("from", "from and to are required RFC 3339 timestamps")
	} else if !in.To.After(in.From) {
		fe.Add("to", "must be after from")
	} else if in.To.Sub(in.From) > MaxBatchWindow {
		fe.Add("to", "the window must be at most 31 days")
	}
	statuses := in.DeliveryStatuses
	if len(statuses) == 0 {
		statuses = []string{"failed", "cancelled"}
	}
	for _, st := range statuses {
		if !replayableStatuses[st] {
			fe.Add("delivery_statuses", fmt.Sprintf("%q is not replayable (use delivered, failed, cancelled)", st))
		}
	}
	for _, et := range in.EventTypes {
		if !eventtype.ValidType(et) {
			fe.Add("event_types", fmt.Sprintf("%q is not a valid event type", et))
		}
	}
	if err := fe.Err(); err != nil {
		return Batch{}, err
	}
	var eventTypes []string
	if len(in.EventTypes) > 0 {
		eventTypes = in.EventTypes
	}

	var b Batch
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var enabled bool
		err := tx.QueryRow(ctx, `SELECT enabled FROM webhook_endpoints WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL`,
			p.OrganizationID, in.EndpointID).Scan(&enabled)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("endpoint")
		}
		if err != nil {
			return fmt.Errorf("load endpoint: %w", err)
		}
		if !enabled {
			return endpointUnavailable()
		}
		var n int
		if err := tx.QueryRow(ctx, matchCountSQL, p.OrganizationID, in.EndpointID, in.From, in.To, statuses, eventTypes).Scan(&n); err != nil {
			return fmt.Errorf("count matching deliveries: %w", err)
		}
		if n > MaxBatchDeliveries {
			return apperr.Invalid("replay window too large", apperr.FieldError{
				Field: "to", Issue: fmt.Sprintf("matches %d deliveries; at most %d per batch", n, MaxBatchDeliveries)})
		}
		b, err = scanBatch(tx.QueryRow(ctx, `
			INSERT INTO replay_batches (organization_id, endpoint_id, window_start, window_end, delivery_statuses,
			                            event_types, requested_by_type, requested_by_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING `+batchColumns,
			p.OrganizationID, in.EndpointID, in.From, in.To, statuses, eventTypes, string(p.ActorType), p.ActorID.String()))
		if err != nil {
			return fmt.Errorf("insert replay batch: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionReplayBatchCreated, "replay_batch", b.ID.String(), map[string]any{
			"endpoint_id": in.EndpointID, "from": in.From, "to": in.To, "delivery_statuses": statuses,
			"event_types": eventTypes, "matching_deliveries": n,
		}))
	})
	return b, err
}

const matchCountSQL = `
	SELECT count(*) FROM deliveries d
	  JOIN events e ON e.organization_id = d.organization_id AND e.id = d.event_id
	 WHERE d.organization_id = $1 AND d.endpoint_id = $2 AND d.replay_of_delivery_id IS NULL
	   AND d.created_at >= $3 AND d.created_at < $4
	   AND d.status = ANY($5::text[])
	   AND ($6::text[] IS NULL OR e.event_type = ANY($6::text[]))`

// GetBatch returns one replay batch.
func (s *Service) GetBatch(ctx context.Context, p auth.Principal, id uuid.UUID) (Batch, error) {
	b, err := scanBatch(s.pool.QueryRow(ctx,
		`SELECT `+batchColumns+` FROM replay_batches WHERE organization_id = $1 AND id = $2`, p.OrganizationID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Batch{}, apperr.NotFound("replay batch")
	}
	return b, err
}

// ListBatches returns replay batches newest first (replay history).
func (s *Service) ListBatches(ctx context.Context, p auth.Principal, page pagination.Params) (pagination.Page[Batch], error) {
	args := []any{p.OrganizationID}
	sql := `SELECT ` + batchColumns + ` FROM replay_batches WHERE organization_id = $1`
	if page.After != nil {
		args = append(args, page.After.CreatedAt, page.After.ID)
		sql += " AND (created_at, id) < ($2, $3)"
	}
	args = append(args, page.Limit+1)
	sql += fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d", len(args))
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return pagination.Page[Batch]{}, fmt.Errorf("list replay batches: %w", err)
	}
	defer rows.Close()
	var items []Batch
	for rows.Next() {
		b, err := scanBatch(rows)
		if err != nil {
			return pagination.Page[Batch]{}, fmt.Errorf("scan replay batch: %w", err)
		}
		items = append(items, b)
	}
	if err := rows.Err(); err != nil {
		return pagination.Page[Batch]{}, err
	}
	return pagination.Build(items, page.Limit, func(b Batch) pagination.Cursor {
		return pagination.Cursor{CreatedAt: b.CreatedAt, ID: b.ID}
	}), nil
}

const batchColumns = `id, endpoint_id, window_start, window_end, delivery_statuses, event_types, status, matched,
	replays_created, skipped, error, requested_by_type, requested_by_id, created_at, started_at, completed_at`

func scanBatch(row pgx.Row) (Batch, error) {
	var b Batch
	err := row.Scan(&b.ID, &b.EndpointID, &b.From, &b.To, &b.DeliveryStatuses, &b.EventTypes, &b.Status, &b.Matched,
		&b.ReplaysCreated, &b.Skipped, &b.Error, &b.RequestedByType, &b.RequestedByID, &b.CreatedAt, &b.StartedAt, &b.CompletedAt)
	if b.EventTypes == nil {
		b.EventTypes = []string{}
	}
	return b, err
}

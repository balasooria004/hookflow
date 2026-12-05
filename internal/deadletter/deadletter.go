// Package deadletter exposes the dead-letter queue: deliveries that ended in
// the "failed" state (permanent error, attempts exhausted, blocked
// destination, or crashed worker with no attempts left).
//
// Dead letters keep their complete attempt history. From here they can be
// replayed (see package replay) or dismissed ("cancel"), which hides them from
// the queue without rewriting their history.
package deadletter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/delivery"
	"hookflow/internal/httpx"
	"hookflow/internal/pagination"
)

// DeadLetter is a failed delivery plus the state of its most recent replay.
type DeadLetter struct {
	delivery.Delivery
	LatestReplay *LatestReplay `json:"latest_replay"`
}

// LatestReplay summarizes the newest replay of a dead letter.
type LatestReplay struct {
	ID        uuid.UUID `json:"id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// Filter narrows the dead-letter listing.
type Filter struct {
	EndpointID    *uuid.UUID
	FailureReason string
	EventType     string
}

// Service implements dead-letter queries and dismissal.
type Service struct {
	pool *pgxpool.Pool
	q    *delivery.Query
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool, q *delivery.Query) *Service {
	return &Service{pool: pool, q: q}
}

// List returns undismissed dead letters, most recently failed first. The
// partial index deliveries_dead_letter_idx serves the ordering.
func (s *Service) List(ctx context.Context, p auth.Principal, f Filter, page pagination.Params) (pagination.Page[DeadLetter], error) {
	args := []any{p.OrganizationID}
	where := ""
	add := func(cond string, vals ...any) {
		idx := make([]any, len(vals))
		for i, v := range vals {
			args = append(args, v)
			idx[i] = len(args)
		}
		where += " AND " + fmt.Sprintf(cond, idx...)
	}
	if f.EndpointID != nil {
		add("d.endpoint_id = $%d", *f.EndpointID)
	}
	if f.FailureReason != "" {
		add("d.failure_reason = $%d", f.FailureReason)
	}
	if f.EventType != "" {
		add("e.event_type = $%d", f.EventType)
	}
	if page.After != nil {
		add("(d.completed_at, d.id) < ($%d, $%d)", page.After.CreatedAt, page.After.ID)
	}
	args = append(args, page.Limit+1)

	rows, err := s.pool.Query(ctx, `
		SELECT `+delivery.DeliveryColumns+`, lr.id, lr.status, lr.created_at
		  FROM deliveries d
		  JOIN events e ON e.organization_id = d.organization_id AND e.id = d.event_id
		  LEFT JOIN LATERAL (
		        SELECT r.id, r.status, r.created_at
		          FROM deliveries r
		         WHERE r.replay_of_delivery_id = coalesce(d.replay_of_delivery_id, d.id)
		           AND r.organization_id = d.organization_id
		         ORDER BY r.created_at DESC
		         LIMIT 1) lr ON true
		 WHERE d.organization_id = $1 AND d.status = 'failed' AND d.dismissed_at IS NULL`+where+
		fmt.Sprintf(" ORDER BY d.completed_at DESC, d.id DESC LIMIT $%d", len(args)), args...)
	if err != nil {
		return pagination.Page[DeadLetter]{}, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()
	var items []DeadLetter
	for rows.Next() {
		var (
			dl       DeadLetter
			replayID *uuid.UUID
			replaySt *string
			replayAt *time.Time
		)
		d := &dl.Delivery
		if err := rows.Scan(&d.ID, &d.EventID, &d.EventType, &d.EndpointID, &d.Status, &d.AttemptCount,
			&d.NextAttemptAt, &d.LastAttemptAt, &d.LastStatusCode, &d.LastError, &d.FailureReason,
			&d.ReplayOfDeliveryID, &d.ReplayBatchID, &d.DismissedAt, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt,
			&replayID, &replaySt, &replayAt); err != nil {
			return pagination.Page[DeadLetter]{}, fmt.Errorf("scan dead letter: %w", err)
		}
		if replayID != nil {
			dl.LatestReplay = &LatestReplay{ID: *replayID, Status: *replaySt, CreatedAt: *replayAt}
		}
		items = append(items, dl)
	}
	if err := rows.Err(); err != nil {
		return pagination.Page[DeadLetter]{}, err
	}
	return pagination.Build(items, page.Limit, func(dl DeadLetter) pagination.Cursor {
		return pagination.Cursor{CreatedAt: *dl.CompletedAt, ID: dl.ID}
	}), nil
}

// Dismiss removes a dead letter from the queue. Its status stays "failed" and
// its attempt history is untouched; dismissing twice is a no-op.
func (s *Service) Dismiss(ctx context.Context, p auth.Principal, id uuid.UUID) (delivery.Detail, error) {
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			status    string
			dismissed *time.Time
		)
		err := tx.QueryRow(ctx,
			`SELECT status, dismissed_at FROM deliveries WHERE organization_id = $1 AND id = $2 FOR UPDATE`,
			p.OrganizationID, id).Scan(&status, &dismissed)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("dead letter")
		}
		if err != nil {
			return fmt.Errorf("load delivery: %w", err)
		}
		if status != "failed" {
			return apperr.Conflict("not_dead_lettered", "only failed deliveries are in the dead-letter queue (status is "+status+")")
		}
		if dismissed != nil {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET dismissed_at = now() WHERE organization_id = $1 AND id = $2`,
			p.OrganizationID, id); err != nil {
			return fmt.Errorf("dismiss dead letter: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionDeadLetterDismissed, "delivery", id.String(), nil))
	})
	if err != nil {
		return delivery.Detail{}, err
	}
	return s.q.Get(ctx, p, id)
}

// Handler exposes the dead-letter queue over HTTP. Replay of dead letters is
// served by the replay package.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// List handles GET /api/v1/dead-letters?endpoint_id=&failure_reason=&event_type=&limit=&cursor=
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	page, err := httpx.ParsePage(r)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	q := r.URL.Query()
	f := Filter{FailureReason: q.Get("failure_reason"), EventType: q.Get("event_type")}
	if s := q.Get("endpoint_id"); s != "" {
		id, err := uuid.Parse(s)
		if err != nil {
			httpx.WriteServiceError(w, r, h.logger, apperr.Invalid("invalid query parameter",
				apperr.FieldError{Field: "endpoint_id", Issue: "must be a UUID"}))
			return
		}
		f.EndpointID = &id
	}
	res, err := h.svc.List(r.Context(), auth.MustPrincipal(r.Context()), f, page)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// Dismiss handles POST /api/v1/dead-letters/{id}/cancel.
func (h *Handler) Dismiss(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "dead letter")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	d, err := h.svc.Dismiss(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

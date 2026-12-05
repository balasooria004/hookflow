package delivery

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"hookflow/internal/apperr"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/httpx"
)

// ReasonCancelledByUser is the failure_reason of a delivery cancelled via the API.
const ReasonCancelledByUser = "cancelled_by_user"

// Cancel stops a delivery that has not finished: pending or retry_scheduled
// deliveries become cancelled and are never attempted again. A delivery in
// flight cannot be cancelled (its HTTP request may already have reached the
// receiver); finished deliveries are reported as a conflict.
func (q *Query) Cancel(ctx context.Context, p auth.Principal, id uuid.UUID) (Detail, error) {
	err := database.WithTx(ctx, q.pool, func(tx pgx.Tx) error {
		var status string
		err := tx.QueryRow(ctx, `
			UPDATE deliveries
			   SET status = 'cancelled', completed_at = now(), failure_reason = $3
			 WHERE organization_id = $1 AND id = $2 AND status IN ('pending', 'retry_scheduled')
			RETURNING status`, p.OrganizationID, id, ReasonCancelledByUser).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			var current string
			err := tx.QueryRow(ctx, `SELECT status FROM deliveries WHERE organization_id = $1 AND id = $2`,
				p.OrganizationID, id).Scan(&current)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				return apperr.NotFound("delivery")
			case err != nil:
				return fmt.Errorf("load delivery: %w", err)
			case current == "processing":
				return apperr.Conflict("delivery_in_progress", "the delivery is being attempted right now and cannot be cancelled")
			default:
				return apperr.Conflict("delivery_completed", "the delivery has already finished ("+current+")")
			}
		}
		if err != nil {
			return fmt.Errorf("cancel delivery: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionDeliveryCancelled, "delivery", id.String(), nil))
	})
	if err != nil {
		return Detail{}, err
	}
	return q.Get(ctx, p, id)
}

// Cancel handles POST /api/v1/deliveries/{id}/cancel.
func (h *Handler) Cancel(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "delivery")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	d, err := h.q.Cancel(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

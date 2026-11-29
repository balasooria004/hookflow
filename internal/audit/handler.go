package audit

import (
	"encoding/base64"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
	"hookflow/internal/pagination"
)

// Handler serves GET /api/v1/audit-logs.
type Handler struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(pool *pgxpool.Pool, logger *slog.Logger) *Handler {
	return &Handler{pool: pool, logger: logger}
}

// List handles GET /api/v1/audit-logs?action=&resource_type=&resource_id=&limit=&cursor=
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	p := auth.MustPrincipal(r.Context())
	q := r.URL.Query()

	limit := pagination.DefaultLimit
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > pagination.MaxLimit {
			httpx.WriteServiceError(w, r, h.logger, apperr.Invalid("invalid query parameter",
				apperr.FieldError{Field: "limit", Issue: "must be an integer between 1 and 200"}))
			return
		}
		limit = n
	}
	var before int64
	if c := q.Get("cursor"); c != "" {
		raw, err := base64.RawURLEncoding.DecodeString(c)
		if err == nil {
			before, err = strconv.ParseInt(string(raw), 10, 64)
		}
		if err != nil || before <= 0 {
			httpx.WriteServiceError(w, r, h.logger, apperr.Invalid("invalid query parameter",
				apperr.FieldError{Field: "cursor", Issue: "is not a valid cursor"}))
			return
		}
	}

	logs, err := List(r.Context(), h.pool, p.OrganizationID, Filter{
		Action:       q.Get("action"),
		ResourceType: q.Get("resource_type"),
		ResourceID:   q.Get("resource_id"),
	}, before, limit)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	page := pagination.Page[Log]{Data: logs}
	if len(logs) > limit {
		page.Data = logs[:limit]
		next := base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(logs[limit-1].ID, 10)))
		page.NextCursor = &next
	}
	httpx.WriteJSON(w, http.StatusOK, page)
}

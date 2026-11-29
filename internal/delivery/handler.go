package delivery

import (
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
)

// Handler exposes read-only delivery views over HTTP.
type Handler struct {
	q      *Query
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(q *Query, logger *slog.Logger) *Handler {
	return &Handler{q: q, logger: logger}
}

// List handles GET /api/v1/deliveries?status=&endpoint_id=&event_id=&limit=&cursor=
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := ListFilter{Status: q.Get("status")}
	var fe apperr.Fields
	f.EndpointID = parseUUID(&fe, "endpoint_id", q.Get("endpoint_id"))
	f.EventID = parseUUID(&fe, "event_id", q.Get("event_id"))
	if err := fe.Err(); err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	h.list(w, r, f)
}

// ListForEndpoint handles GET /api/v1/endpoints/{id}/deliveries.
func (h *Handler) ListForEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "endpoint")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	h.list(w, r, ListFilter{Status: r.URL.Query().Get("status"), EndpointID: &id})
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request, f ListFilter) {
	page, err := httpx.ParsePage(r)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	res, err := h.q.List(r.Context(), auth.MustPrincipal(r.Context()), f, page)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// Get handles GET /api/v1/deliveries/{id}.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "delivery")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	d, err := h.q.Get(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

// Attempts handles GET /api/v1/deliveries/{id}/attempts.
func (h *Handler) Attempts(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "delivery")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	// Get enforces tenant ownership (404 for foreign deliveries).
	d, err := h.q.Get(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"data": d.Attempts})
}

func parseUUID(fe *apperr.Fields, field, s string) *uuid.UUID {
	if s == "" {
		return nil
	}
	id, err := uuid.Parse(s)
	if err != nil {
		fe.Add(field, "must be a UUID")
		return nil
	}
	return &id
}

package replay

import (
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
)

const maxBodyBytes = 16 << 10

// Handler exposes replay over HTTP. Replays are asynchronous: the response is
// 202 with the new pending delivery (or batch); delivery happens in the worker.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// ReplayDelivery handles POST /api/v1/deliveries/{id}/replay.
func (h *Handler) ReplayDelivery(w http.ResponseWriter, r *http.Request) {
	h.replay(w, r, false)
}

// ReplayDeadLetter handles POST /api/v1/dead-letters/{id}/replay.
func (h *Handler) ReplayDeadLetter(w http.ResponseWriter, r *http.Request) {
	h.replay(w, r, true)
}

func (h *Handler) replay(w http.ResponseWriter, r *http.Request, fromDeadLetter bool) {
	resource := "delivery"
	if fromDeadLetter {
		resource = "dead letter"
	}
	id, err := httpx.URLParamUUID(r, "id", resource)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	d, err := h.svc.ReplayDelivery(r.Context(), auth.MustPrincipal(r.Context()), id, fromDeadLetter)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Location", "/api/v1/deliveries/"+d.ID.String())
	httpx.WriteJSON(w, http.StatusAccepted, d)
}

// ReplayEvent handles POST /api/v1/events/{id}/replay with {"endpoint_id": "..."}.
func (h *Handler) ReplayEvent(w http.ResponseWriter, r *http.Request) {
	eventID, err := httpx.URLParamUUID(r, "id", "event")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	var in struct {
		EndpointID uuid.UUID `json:"endpoint_id"`
	}
	if err := httpx.DecodeJSON(w, r, &in, maxBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	if in.EndpointID == uuid.Nil {
		httpx.WriteServiceError(w, r, h.logger, apperr.Invalid("request validation failed",
			apperr.FieldError{Field: "endpoint_id", Issue: "is required"}))
		return
	}
	d, err := h.svc.ReplayEventToEndpoint(r.Context(), auth.MustPrincipal(r.Context()), eventID, in.EndpointID)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Location", "/api/v1/deliveries/"+d.ID.String())
	httpx.WriteJSON(w, http.StatusAccepted, d)
}

// CreateBatch handles POST /api/v1/replays.
func (h *Handler) CreateBatch(w http.ResponseWriter, r *http.Request) {
	var in CreateBatchInput
	if err := httpx.DecodeJSON(w, r, &in, maxBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	b, err := h.svc.CreateBatch(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Location", "/api/v1/replays/"+b.ID.String())
	httpx.WriteJSON(w, http.StatusAccepted, b)
}

// ListBatches handles GET /api/v1/replays.
func (h *Handler) ListBatches(w http.ResponseWriter, r *http.Request) {
	page, err := httpx.ParsePage(r)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	res, err := h.svc.ListBatches(r.Context(), auth.MustPrincipal(r.Context()), page)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// GetBatch handles GET /api/v1/replays/{id}.
func (h *Handler) GetBatch(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "replay batch")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	b, err := h.svc.GetBatch(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, b)
}

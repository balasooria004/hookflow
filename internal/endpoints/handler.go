package endpoints

import (
	"log/slog"
	"net/http"
	"strconv"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
)

const maxBodyBytes = 64 << 10

// Handler exposes the endpoint service over HTTP.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// Create handles POST /api/v1/endpoints.
func (h *Handler) Create(w http.ResponseWriter, r *http.Request) {
	var in CreateInput
	if err := httpx.DecodeJSON(w, r, &in, maxBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	ep, err := h.svc.Create(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusCreated, ep)
}

// List handles GET /api/v1/endpoints?enabled=&limit=&cursor=
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	page, err := httpx.ParsePage(r)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	var f ListFilter
	if s := r.URL.Query().Get("enabled"); s != "" {
		b, err := strconv.ParseBool(s)
		if err != nil {
			httpx.WriteServiceError(w, r, h.logger, apperr.Invalid("invalid query parameter",
				apperr.FieldError{Field: "enabled", Issue: "must be true or false"}))
			return
		}
		f.Enabled = &b
	}
	res, err := h.svc.List(r.Context(), auth.MustPrincipal(r.Context()), f, page)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// Get handles GET /api/v1/endpoints/{id}.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "endpoint")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	ep, err := h.svc.Get(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, ep)
}

// Update handles PATCH /api/v1/endpoints/{id}.
func (h *Handler) Update(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "endpoint")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	var in UpdateInput
	if err := httpx.DecodeJSON(w, r, &in, maxBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	ep, err := h.svc.Update(r.Context(), auth.MustPrincipal(r.Context()), id, in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, ep)
}

// Delete handles DELETE /api/v1/endpoints/{id}.
func (h *Handler) Delete(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "endpoint")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	if err := h.svc.Delete(r.Context(), auth.MustPrincipal(r.Context()), id); err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// RotateSecret handles POST /api/v1/endpoints/{id}/rotate-secret.
func (h *Handler) RotateSecret(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "endpoint")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	ep, err := h.svc.RotateSecret(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, ep)
}

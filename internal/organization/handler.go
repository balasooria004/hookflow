package organization

import (
	"log/slog"
	"net/http"

	"hookflow/internal/auth"
	"hookflow/internal/httpx"
)

// maxAuthBodyBytes bounds auth and settings request bodies.
const maxAuthBodyBytes = 64 << 10

// Handler exposes the organization service over HTTP.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// Register handles POST /api/v1/auth/register.
func (h *Handler) Register(w http.ResponseWriter, r *http.Request) {
	var in RegisterInput
	if err := httpx.DecodeJSON(w, r, &in, maxAuthBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	res, err := h.svc.Register(r.Context(), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, res)
}

// Login handles POST /api/v1/auth/login.
func (h *Handler) Login(w http.ResponseWriter, r *http.Request) {
	var in LoginInput
	if err := httpx.DecodeJSON(w, r, &in, maxAuthBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	res, err := h.svc.Login(r.Context(), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// Get handles GET /api/v1/organizations/me.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	org, err := h.svc.Get(r.Context(), auth.MustPrincipal(r.Context()))
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, org)
}

// Update handles PATCH /api/v1/organizations/me.
func (h *Handler) Update(w http.ResponseWriter, r *http.Request) {
	var in UpdateInput
	if err := httpx.DecodeJSON(w, r, &in, maxAuthBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	org, err := h.svc.Update(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, org)
}

// ListMembers handles GET /api/v1/organizations/me/members.
func (h *Handler) ListMembers(w http.ResponseWriter, r *http.Request) {
	ms, err := h.svc.ListMembers(r.Context(), auth.MustPrincipal(r.Context()))
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"data": ms})
}

// AddMember handles POST /api/v1/organizations/me/members.
func (h *Handler) AddMember(w http.ResponseWriter, r *http.Request) {
	var in AddMemberInput
	if err := httpx.DecodeJSON(w, r, &in, maxAuthBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	m, err := h.svc.AddMember(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, m)
}

// UpdateMember handles PATCH /api/v1/organizations/me/members/{userID}.
func (h *Handler) UpdateMember(w http.ResponseWriter, r *http.Request) {
	userID, err := httpx.URLParamUUID(r, "userID", "member")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	var in struct {
		Role auth.Role `json:"role"`
	}
	if err := httpx.DecodeJSON(w, r, &in, maxAuthBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	m, err := h.svc.UpdateMemberRole(r.Context(), auth.MustPrincipal(r.Context()), userID, in.Role)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, m)
}

// RemoveMember handles DELETE /api/v1/organizations/me/members/{userID}.
func (h *Handler) RemoveMember(w http.ResponseWriter, r *http.Request) {
	userID, err := httpx.URLParamUUID(r, "userID", "member")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	if err := h.svc.RemoveMember(r.Context(), auth.MustPrincipal(r.Context()), userID); err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

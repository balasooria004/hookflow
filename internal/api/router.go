// Package api assembles the HookFlow REST API: middleware chain, operational
// endpoints and the versioned /api/v1 routes.
package api

import (
	"log/slog"
	"net/http"
	"net/netip"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/analytics"
	"hookflow/internal/apikeys"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/deadletter"
	"hookflow/internal/delivery"
	"hookflow/internal/endpoints"
	"hookflow/internal/events"
	"hookflow/internal/health"
	"hookflow/internal/httpx"
	"hookflow/internal/metrics"
	"hookflow/internal/middleware"
	"hookflow/internal/organization"
	"hookflow/internal/replay"
)

// Deps are the dependencies of the router.
type Deps struct {
	Logger      *slog.Logger
	Health      *health.Handler
	Registry    *prometheus.Registry
	HTTPMetrics *metrics.HTTPMetrics
	// TrustedProxies are load balancers whose X-Forwarded-For is honored.
	TrustedProxies []netip.Prefix
	// MetricsToken, if set, protects /metrics with a bearer token.
	MetricsToken string
	// V1 is nil in tests that only exercise operational endpoints.
	V1 *V1Handlers
}

// V1Handlers are the domain handlers mounted under /api/v1.
type V1Handlers struct {
	Authenticator *auth.Authenticator
	Organizations *organization.Handler
	APIKeys       *apikeys.Handler
	Endpoints     *endpoints.Handler
	Events        *events.Handler
	Deliveries    *delivery.Handler
	DeadLetters   *deadletter.Handler
	Replays       *replay.Handler
	Analytics     *analytics.Handler
	Audit         *audit.Handler
	// LoginLimit and RegisterLimit throttle the public auth endpoints
	// (nil: no limit).
	LoginLimit    func(http.Handler) http.Handler
	RegisterLimit func(http.Handler) http.Handler
}

// NewRouter returns the root HTTP handler.
//
// Middleware order matters: the request ID is assigned first so every log line
// carries it; access logging and metrics wrap the recoverer so that a panic is
// still recorded as a 500.
func NewRouter(d Deps) http.Handler {
	r := chi.NewRouter()
	r.Use(
		middleware.RequestID,
		middleware.ClientIPFrom(d.TrustedProxies),
		middleware.SecurityHeaders,
		middleware.AccessLog(d.Logger),
		d.HTTPMetrics.Middleware,
		middleware.Recoverer(d.Logger),
	)

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteError(w, r, http.StatusNotFound, httpx.CodeNotFound, "resource not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteError(w, r, http.StatusMethodNotAllowed, httpx.CodeMethodNotAllowed, "method not allowed")
	})

	r.Get("/health", d.Health.Live)
	r.Get("/ready", d.Health.Ready)
	r.With(middleware.BearerToken(d.MetricsToken)).Method(http.MethodGet, "/metrics", metrics.Handler(d.Registry))

	if d.V1 != nil {
		r.Route("/api/v1", func(r chi.Router) { mountV1(r, d.V1) })
	}
	return r
}

// mountV1 declares every v1 route together with the permission it requires,
// so the authorization model can be reviewed in one place.
func mountV1(r chi.Router, h *V1Handlers) {
	// Public (rate limited per client IP).
	r.With(orPass(h.RegisterLimit)).Post("/auth/register", h.Organizations.Register)
	r.With(orPass(h.LoginLimit)).Post("/auth/login", h.Organizations.Login)

	// Authenticated (JWT or API key).
	r.Group(func(r chi.Router) {
		r.Use(h.Authenticator.Middleware)
		need := auth.Require

		r.With(need(auth.PermOrgRead)).Get("/organizations/me", h.Organizations.Get)
		r.With(need(auth.PermOrgWrite)).Patch("/organizations/me", h.Organizations.Update)
		r.With(need(auth.PermMembersRead)).Get("/organizations/me/members", h.Organizations.ListMembers)
		r.With(need(auth.PermMembersWrite)).Post("/organizations/me/members", h.Organizations.AddMember)
		r.With(need(auth.PermMembersWrite)).Patch("/organizations/me/members/{userID}", h.Organizations.UpdateMember)
		r.With(need(auth.PermMembersWrite)).Delete("/organizations/me/members/{userID}", h.Organizations.RemoveMember)

		r.With(need(auth.PermAPIKeysWrite)).Post("/api-keys", h.APIKeys.Create)
		r.With(need(auth.PermAPIKeysRead)).Get("/api-keys", h.APIKeys.List)
		r.With(need(auth.PermAPIKeysWrite)).Delete("/api-keys/{id}", h.APIKeys.Revoke)

		r.With(need(auth.PermEventsWrite)).Post("/events", h.Events.Ingest)
		r.With(need(auth.PermEventsRead)).Get("/events", h.Events.List)
		r.With(need(auth.PermEventsRead)).Get("/events/{id}", h.Events.Get)

		r.With(need(auth.PermEndpointsWrite)).Post("/endpoints", h.Endpoints.Create)
		r.With(need(auth.PermEndpointsRead)).Get("/endpoints", h.Endpoints.List)
		r.With(need(auth.PermEndpointsRead)).Get("/endpoints/{id}", h.Endpoints.Get)
		r.With(need(auth.PermEndpointsWrite)).Patch("/endpoints/{id}", h.Endpoints.Update)
		r.With(need(auth.PermEndpointsWrite)).Delete("/endpoints/{id}", h.Endpoints.Delete)
		r.With(need(auth.PermEndpointsWrite)).Post("/endpoints/{id}/rotate-secret", h.Endpoints.RotateSecret)

		r.With(need(auth.PermDeliveriesRead)).Get("/endpoints/{id}/deliveries", h.Deliveries.ListForEndpoint)
		r.With(need(auth.PermDeliveriesRead)).Get("/deliveries", h.Deliveries.List)
		r.With(need(auth.PermDeliveriesRead)).Get("/deliveries/{id}", h.Deliveries.Get)
		r.With(need(auth.PermDeliveriesRead)).Get("/deliveries/{id}/attempts", h.Deliveries.Attempts)
		r.With(need(auth.PermDeliveriesWrite)).Post("/deliveries/{id}/replay", h.Replays.ReplayDelivery)
		r.With(need(auth.PermDeliveriesWrite)).Post("/deliveries/{id}/cancel", h.Deliveries.Cancel)
		r.With(need(auth.PermDeliveriesWrite)).Post("/events/{id}/replay", h.Replays.ReplayEvent)

		r.With(need(auth.PermDeliveriesRead)).Get("/dead-letters", h.DeadLetters.List)
		r.With(need(auth.PermDeliveriesWrite)).Post("/dead-letters/{id}/replay", h.Replays.ReplayDeadLetter)
		r.With(need(auth.PermDeliveriesWrite)).Post("/dead-letters/{id}/cancel", h.DeadLetters.Dismiss)

		r.With(need(auth.PermDeliveriesWrite)).Post("/replays", h.Replays.CreateBatch)
		r.With(need(auth.PermDeliveriesRead)).Get("/replays", h.Replays.ListBatches)
		r.With(need(auth.PermDeliveriesRead)).Get("/replays/{id}", h.Replays.GetBatch)

		r.With(need(auth.PermDeliveriesRead)).Get("/analytics/overview", h.Analytics.Overview)
		r.With(need(auth.PermDeliveriesRead)).Get("/analytics/endpoints", h.Analytics.Endpoints)

		r.With(need(auth.PermAuditRead)).Get("/audit-logs", h.Audit.List)
	})
}

func orPass(mw func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	if mw == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return mw
}

package api

import (
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"hookflow/internal/analytics"
	"hookflow/internal/apikeys"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/config"
	"hookflow/internal/deadletter"
	"hookflow/internal/delivery"
	"hookflow/internal/endpoints"
	"hookflow/internal/events"
	"hookflow/internal/metrics"
	"hookflow/internal/middleware"
	"hookflow/internal/netguard"
	"hookflow/internal/organization"
	"hookflow/internal/ratelimit"
	"hookflow/internal/replay"
	"hookflow/internal/secrets"
)

// NewV1Handlers constructs the domain services and handlers. It is shared by
// cmd/api and the integration tests so both run exactly the same wiring.
// rdb may be nil only when cfg.Auth.RateLimit is disabled (tests).
func NewV1Handlers(pool *pgxpool.Pool, rdb *redis.Client, cfg config.Config, resolver netguard.Resolver,
	logger *slog.Logger, reg prometheus.Registerer) (*V1Handlers, error) {
	hasher, err := auth.NewPasswordHasher(cfg.Auth.BcryptCost)
	if err != nil {
		return nil, err
	}
	tokens, err := auth.NewTokenManager(cfg.Auth.JWTSecret, cfg.Auth.JWTIssuer, cfg.Auth.TokenTTL)
	if err != nil {
		return nil, err
	}
	cipher, err := secrets.NewCipher(cfg.Security.EncryptionKey, 1)
	if err != nil {
		return nil, fmt.Errorf("encryption key: %w", err)
	}
	policy := netguard.Policy{
		AllowedCIDRs:      cfg.Security.AllowedDestinationCIDRs,
		AllowInsecureHTTP: cfg.Security.AllowInsecureHTTP,
	}

	deliveries := delivery.NewQuery(pool)
	orgs := organization.NewService(pool, hasher, tokens)
	h := &V1Handlers{
		Authenticator: auth.NewAuthenticator(pool, tokens, logger),
		APIKeys:       apikeys.NewHandler(apikeys.NewService(pool), logger),
		Endpoints:     endpoints.NewHandler(endpoints.NewService(pool, cipher, policy, resolver), logger),
		Events:        events.NewHandler(events.NewService(pool), logger, cfg.Events.MaxPayloadBytes, reg),
		Deliveries:    delivery.NewHandler(deliveries, logger),
		DeadLetters:   deadletter.NewHandler(deadletter.NewService(pool, deliveries), logger),
		Replays:       replay.NewHandler(replay.NewService(pool, deliveries), logger),
		Analytics:     analytics.NewHandler(analytics.NewService(pool), logger),
		Audit:         audit.NewHandler(pool, logger),
	}

	if rl := cfg.Auth.RateLimit; rl.Enabled {
		if rdb == nil {
			return nil, fmt.Errorf("auth rate limiting requires Redis")
		}
		limited := prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "auth", Name: "rate_limited_total",
			Help: "Authentication requests refused by rate limiting, by endpoint.",
		}, []string{"endpoint"})
		reg.MustRegister(limited)
		fw := ratelimit.NewFixedWindow(rdb, "hookflow:auth:")
		h.LoginLimit = middleware.IPRateLimit(fw, "login_ip", rl.LoginPerIP, rl.LoginWindow, limited.WithLabelValues("login"), logger)
		h.RegisterLimit = middleware.IPRateLimit(fw, "register_ip", rl.RegisterPerIP, rl.RegisterWindow, limited.WithLabelValues("register"), logger)
		orgs.WithLoginLockout(fw, rl.FailedLoginsPerEmail, rl.FailedLoginWindow)
	}
	h.Organizations = organization.NewHandler(orgs, logger)
	return h, nil
}

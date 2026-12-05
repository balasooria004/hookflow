package api

import (
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apikeys"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/config"
	"hookflow/internal/deadletter"
	"hookflow/internal/delivery"
	"hookflow/internal/endpoints"
	"hookflow/internal/events"
	"hookflow/internal/netguard"
	"hookflow/internal/organization"
	"hookflow/internal/replay"
	"hookflow/internal/secrets"
)

// NewV1Handlers constructs the domain services and handlers. It is shared by
// cmd/api and the integration tests so both run exactly the same wiring.
func NewV1Handlers(pool *pgxpool.Pool, cfg config.Config, resolver netguard.Resolver, logger *slog.Logger) (*V1Handlers, error) {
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
	return &V1Handlers{
		Authenticator: auth.NewAuthenticator(pool, tokens, logger),
		Organizations: organization.NewHandler(organization.NewService(pool, hasher, tokens), logger),
		APIKeys:       apikeys.NewHandler(apikeys.NewService(pool), logger),
		Endpoints:     endpoints.NewHandler(endpoints.NewService(pool, cipher, policy, resolver), logger),
		Events:        events.NewHandler(events.NewService(pool), logger, cfg.Events.MaxPayloadBytes),
		Deliveries:    delivery.NewHandler(deliveries, logger),
		DeadLetters:   deadletter.NewHandler(deadletter.NewService(pool, deliveries), logger),
		Replays:       replay.NewHandler(replay.NewService(pool, deliveries), logger),
		Audit:         audit.NewHandler(pool, logger),
	}, nil
}

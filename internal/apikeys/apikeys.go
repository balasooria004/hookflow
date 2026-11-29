// Package apikeys manages organization API keys used by machine clients
// (e.g. ShopSphere's backend) to ingest events.
package apikeys

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/httpx"
)

const (
	maxKeysPerOrg = 100
	maxExpiryDays = 3650
	maxBodyBytes  = 16 << 10
	defaultScope  = auth.PermEventsWrite
)

// APIKey is the public representation of a key. The secret is never included
// except in the creation response.
type APIKey struct {
	ID         uuid.UUID  `json:"id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	Scopes     []string   `json:"scopes"`
	CreatedBy  *uuid.UUID `json:"created_by"`
	LastUsedAt *time.Time `json:"last_used_at"`
	ExpiresAt  *time.Time `json:"expires_at"`
	RevokedAt  *time.Time `json:"revoked_at"`
	CreatedAt  time.Time  `json:"created_at"`
}

// Created is returned once, at creation, and includes the plaintext key.
type Created struct {
	APIKey
	Key string `json:"key"`
}

// CreateInput describes a new key.
type CreateInput struct {
	Name          string   `json:"name"`
	Scopes        []string `json:"scopes"`
	ExpiresInDays *int     `json:"expires_in_days"`
}

// Service implements API key management.
type Service struct {
	pool *pgxpool.Pool
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

// Create generates a key. A key can only receive scopes that are grantable to
// API keys and that the creating user holds.
func (s *Service) Create(ctx context.Context, p auth.Principal, in CreateInput) (Created, error) {
	var fe apperr.Fields
	name := strings.TrimSpace(in.Name)
	if name == "" || utf8.RuneCountInString(name) > 100 {
		fe.Add("name", "must be between 1 and 100 characters")
	}
	scopes := in.Scopes
	if len(scopes) == 0 {
		scopes = []string{string(defaultScope)}
	}
	seen := map[string]bool{}
	var clean []string
	for _, sc := range scopes {
		perm := auth.Permission(sc)
		switch {
		case !auth.IsGrantableScope(perm):
			fe.Add("scopes", fmt.Sprintf("%q cannot be granted to an API key", sc))
		case !p.Can(perm):
			fe.Add("scopes", fmt.Sprintf("you cannot grant %q because you do not hold it", sc))
		case !seen[sc]:
			seen[sc] = true
			clean = append(clean, sc)
		}
	}
	var expiresAt *time.Time
	if in.ExpiresInDays != nil {
		if *in.ExpiresInDays < 1 || *in.ExpiresInDays > maxExpiryDays {
			fe.Add("expires_in_days", fmt.Sprintf("must be between 1 and %d", maxExpiryDays))
		} else {
			t := time.Now().Add(time.Duration(*in.ExpiresInDays) * 24 * time.Hour).UTC()
			expiresAt = &t
		}
	}
	if err := fe.Err(); err != nil {
		return Created{}, err
	}

	plaintext, err := auth.GenerateAPIKey()
	if err != nil {
		return Created{}, err
	}
	var key APIKey
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FROM api_keys WHERE organization_id = $1 AND revoked_at IS NULL`,
			p.OrganizationID).Scan(&n); err != nil {
			return fmt.Errorf("count api keys: %w", err)
		}
		if n >= maxKeysPerOrg {
			return apperr.Conflict("limit_reached", fmt.Sprintf("an organization can have at most %d active API keys", maxKeysPerOrg))
		}
		key, err = scanKey(tx.QueryRow(ctx, `
			INSERT INTO api_keys (organization_id, name, prefix, key_hash, scopes, created_by, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING `+keyColumns,
			p.OrganizationID, name, auth.APIKeyDisplayPrefix(plaintext), auth.HashAPIKey(plaintext),
			clean, creator(p), expiresAt))
		if err != nil {
			return fmt.Errorf("insert api key: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionAPIKeyCreated, "api_key", key.ID.String(),
			map[string]any{"name": key.Name, "prefix": key.Prefix, "scopes": key.Scopes}))
	})
	if err != nil {
		return Created{}, err
	}
	return Created{APIKey: key, Key: plaintext}, nil
}

// List returns the organization's keys, newest first.
func (s *Service) List(ctx context.Context, p auth.Principal) ([]APIKey, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+keyColumns+` FROM api_keys WHERE organization_id = $1 ORDER BY created_at DESC LIMIT 500`,
		p.OrganizationID)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()
	out := []APIKey{}
	for rows.Next() {
		k, err := scanKey(rows)
		if err != nil {
			return nil, fmt.Errorf("scan api key: %w", err)
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// Revoke revokes a key. Revoking an already revoked key is a no-op.
func (s *Service) Revoke(ctx context.Context, p auth.Principal, id uuid.UUID) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var revokedAt *time.Time
		var name, prefix string
		err := tx.QueryRow(ctx,
			`SELECT name, prefix, revoked_at FROM api_keys WHERE organization_id = $1 AND id = $2 FOR UPDATE`,
			p.OrganizationID, id).Scan(&name, &prefix, &revokedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("api key")
		}
		if err != nil {
			return fmt.Errorf("load api key: %w", err)
		}
		if revokedAt != nil {
			return nil
		}
		if _, err := tx.Exec(ctx,
			`UPDATE api_keys SET revoked_at = now() WHERE organization_id = $1 AND id = $2`,
			p.OrganizationID, id); err != nil {
			return fmt.Errorf("revoke api key: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionAPIKeyRevoked, "api_key", id.String(),
			map[string]any{"name": name, "prefix": prefix}))
	})
}

const keyColumns = `id, name, prefix, scopes, created_by, last_used_at, expires_at, revoked_at, created_at`

func scanKey(row pgx.Row) (APIKey, error) {
	var k APIKey
	err := row.Scan(&k.ID, &k.Name, &k.Prefix, &k.Scopes, &k.CreatedBy, &k.LastUsedAt, &k.ExpiresAt, &k.RevokedAt, &k.CreatedAt)
	return k, err
}

func creator(p auth.Principal) *uuid.UUID {
	if p.ActorType != auth.ActorUser {
		return nil
	}
	id := p.ActorID
	return &id
}

// Handler exposes the service over HTTP.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// Create handles POST /api/v1/api-keys.
func (h *Handler) Create(w http.ResponseWriter, r *http.Request) {
	var in CreateInput
	if err := httpx.DecodeJSON(w, r, &in, maxBodyBytes); err != nil {
		httpx.WriteDecodeError(w, r, err)
		return
	}
	k, err := h.svc.Create(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusCreated, k)
}

// List handles GET /api/v1/api-keys.
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	keys, err := h.svc.List(r.Context(), auth.MustPrincipal(r.Context()))
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"data": keys})
}

// Revoke handles DELETE /api/v1/api-keys/{id}.
func (h *Handler) Revoke(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "api key")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	if err := h.svc.Revoke(r.Context(), auth.MustPrincipal(r.Context()), id); err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

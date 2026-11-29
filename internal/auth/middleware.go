package auth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/httpx"
)

// errInvalidCredentials covers every authentication failure. One generic
// message avoids telling attackers which part was wrong.
var errInvalidCredentials = errors.New("invalid or expired credentials")

// apiKeyTouchInterval throttles last_used_at writes to one per key per minute
// instead of one per request.
const apiKeyTouchInterval = time.Minute

// Authenticator resolves the Authorization header into a Principal.
type Authenticator struct {
	pool   *pgxpool.Pool
	tokens *TokenManager
	logger *slog.Logger
}

// NewAuthenticator returns an Authenticator.
func NewAuthenticator(pool *pgxpool.Pool, tokens *TokenManager, logger *slog.Logger) *Authenticator {
	return &Authenticator{pool: pool, tokens: tokens, logger: logger}
}

// Middleware rejects unauthenticated requests with 401 and stores the
// Principal in the request context.
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, cred, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		cred = strings.TrimSpace(cred)
		if !ok || !strings.EqualFold(scheme, "Bearer") || cred == "" {
			unauthorized(w, r, "missing bearer token")
			return
		}

		var (
			p   Principal
			err error
		)
		if LooksLikeAPIKey(cred) {
			p, err = a.authenticateAPIKey(r.Context(), cred)
		} else {
			p, err = a.authenticateToken(r.Context(), cred)
		}
		switch {
		case errors.Is(err, errInvalidCredentials):
			unauthorized(w, r, errInvalidCredentials.Error())
			return
		case err != nil:
			httpx.WriteInternalError(w, r, a.logger, err)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
	})
}

func unauthorized(w http.ResponseWriter, r *http.Request, msg string) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="hookflow"`)
	httpx.WriteError(w, r, http.StatusUnauthorized, httpx.CodeUnauthenticated, msg)
}

func (a *Authenticator) authenticateToken(ctx context.Context, token string) (Principal, error) {
	claims, err := a.tokens.Parse(token)
	if err != nil {
		return Principal{}, errInvalidCredentials
	}
	// Re-read the role on every request: removed members lose access
	// immediately and role changes apply without waiting for token expiry.
	var role Role
	err = a.pool.QueryRow(ctx,
		`SELECT role FROM organization_members WHERE organization_id = $1 AND user_id = $2`,
		claims.OrganizationID, claims.UserID).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return Principal{}, errInvalidCredentials
	}
	if err != nil {
		return Principal{}, err
	}
	return Principal{
		OrganizationID: claims.OrganizationID,
		ActorType:      ActorUser,
		ActorID:        claims.UserID,
		Role:           role,
	}, nil
}

func (a *Authenticator) authenticateAPIKey(ctx context.Context, key string) (Principal, error) {
	var (
		id, orgID  uuid.UUID
		scopes     []string
		expiresAt  *time.Time
		revokedAt  *time.Time
		lastUsedAt *time.Time
	)
	err := a.pool.QueryRow(ctx,
		`SELECT id, organization_id, scopes, expires_at, revoked_at, last_used_at
		   FROM api_keys WHERE key_hash = $1`, HashAPIKey(key)).
		Scan(&id, &orgID, &scopes, &expiresAt, &revokedAt, &lastUsedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Principal{}, errInvalidCredentials
	}
	if err != nil {
		return Principal{}, err
	}
	now := time.Now()
	if revokedAt != nil || (expiresAt != nil && !now.Before(*expiresAt)) {
		return Principal{}, errInvalidCredentials
	}

	if lastUsedAt == nil || now.Sub(*lastUsedAt) > apiKeyTouchInterval {
		// Best effort: a failure here must not fail the request.
		if _, err := a.pool.Exec(ctx, `UPDATE api_keys SET last_used_at = now() WHERE id = $1`, id); err != nil {
			a.logger.WarnContext(ctx, "update api key last_used_at", "api_key_id", id, "error", err)
		}
	}

	granted := make(map[Permission]bool, len(scopes))
	for _, s := range scopes {
		if p := Permission(s); IsGrantableScope(p) {
			granted[p] = true
		}
	}
	return Principal{OrganizationID: orgID, ActorType: ActorAPIKey, ActorID: id, Scopes: granted}, nil
}

// Require returns middleware that rejects principals lacking perm with 403.
func Require(perm Permission) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := PrincipalFrom(r.Context())
			if !ok {
				unauthorized(w, r, "missing bearer token")
				return
			}
			if !p.Can(perm) {
				httpx.WriteError(w, r, http.StatusForbidden, httpx.CodeForbidden,
					"missing permission "+string(perm))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

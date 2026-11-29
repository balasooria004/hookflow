// Package endpoints manages webhook destinations: registration with SSRF
// validation, encrypted signing secrets, subscriptions and soft deletion.
package endpoints

import (
	"context"
	"errors"
	"fmt"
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
	"hookflow/internal/eventtype"
	"hookflow/internal/netguard"
	"hookflow/internal/pagination"
	"hookflow/internal/patch"
	"hookflow/internal/secrets"
)

const (
	// MaxEndpointsPerOrg bounds fan-out work per event.
	MaxEndpointsPerOrg  = 100
	maxSubscriptions    = 100
	maxRateLimit        = 10000
	maxConcurrencyLimit = 1000
	defaultConcurrency  = 10
	signingSecretPrefix = "whsec_"
	signingSecretBytes  = 32
)

// Endpoint is a webhook destination.
type Endpoint struct {
	ID                 uuid.UUID `json:"id"`
	Name               string    `json:"name"`
	Description        string    `json:"description"`
	URL                string    `json:"url"`
	SubscribedEvents   []string  `json:"subscribed_events"`
	Enabled            bool      `json:"enabled"`
	RateLimitPerSecond *int32    `json:"rate_limit_per_second"`
	MaxConcurrency     int32     `json:"max_concurrency"`
	Health             Health    `json:"health"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// Health is maintained by the delivery engine.
type Health struct {
	ConsecutiveFailures int32      `json:"consecutive_failures"`
	LastSuccessAt       *time.Time `json:"last_success_at"`
	LastFailureAt       *time.Time `json:"last_failure_at"`
	DisabledReason      *string    `json:"disabled_reason"`
}

// WithSecret is returned on creation and secret rotation only.
type WithSecret struct {
	Endpoint
	SigningSecret string `json:"signing_secret"`
}

// Service implements endpoint management.
type Service struct {
	pool     *pgxpool.Pool
	cipher   *secrets.Cipher
	policy   netguard.Policy
	resolver netguard.Resolver
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool, cipher *secrets.Cipher, policy netguard.Policy, resolver netguard.Resolver) *Service {
	return &Service{pool: pool, cipher: cipher, policy: policy, resolver: resolver}
}

// CreateInput describes a new endpoint.
type CreateInput struct {
	Name               string   `json:"name"`
	Description        string   `json:"description"`
	URL                string   `json:"url"`
	SubscribedEvents   []string `json:"subscribed_events"`
	Enabled            *bool    `json:"enabled"`
	RateLimitPerSecond *int32   `json:"rate_limit_per_second"`
	MaxConcurrency     *int32   `json:"max_concurrency"`
}

// Create registers an endpoint and returns it with its signing secret.
func (s *Service) Create(ctx context.Context, p auth.Principal, in CreateInput) (WithSecret, error) {
	var fe apperr.Fields
	name := validateName(&fe, in.Name)
	desc := validateDescription(&fe, in.Description)
	subs := validateSubscriptions(&fe, in.SubscribedEvents)
	if in.RateLimitPerSecond != nil {
		validateRateLimit(&fe, *in.RateLimitPerSecond)
	}
	concurrency := int32(defaultConcurrency)
	if in.MaxConcurrency != nil {
		concurrency = *in.MaxConcurrency
		validateConcurrency(&fe, concurrency)
	}
	url := s.validateURL(ctx, &fe, in.URL)
	if err := fe.Err(); err != nil {
		return WithSecret{}, err
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}

	// The ID is generated here because it is the AAD binding the encrypted
	// secret to this row.
	id, err := uuid.NewV7()
	if err != nil {
		return WithSecret{}, err
	}
	secret, ciphertext, err := s.newSecret(id)
	if err != nil {
		return WithSecret{}, err
	}

	var ep Endpoint
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FROM webhook_endpoints WHERE organization_id = $1 AND deleted_at IS NULL`,
			p.OrganizationID).Scan(&n); err != nil {
			return fmt.Errorf("count endpoints: %w", err)
		}
		if n >= MaxEndpointsPerOrg {
			return apperr.Conflict("limit_reached", fmt.Sprintf("an organization can have at most %d endpoints", MaxEndpointsPerOrg))
		}
		ep, err = scanEndpoint(tx.QueryRow(ctx, `
			INSERT INTO webhook_endpoints (id, organization_id, name, description, url, subscribed_events, enabled,
			    signing_secret_ciphertext, signing_secret_key_version, rate_limit_per_second, max_concurrency)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			RETURNING `+endpointColumns,
			id, p.OrganizationID, name, desc, url, subs, enabled, ciphertext, s.cipher.Version(),
			in.RateLimitPerSecond, concurrency))
		if err != nil {
			return fmt.Errorf("insert endpoint: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointCreated, "endpoint", ep.ID.String(),
			map[string]any{"name": ep.Name, "url": ep.URL, "subscribed_events": ep.SubscribedEvents, "enabled": ep.Enabled}))
	})
	if err != nil {
		return WithSecret{}, err
	}
	return WithSecret{Endpoint: ep, SigningSecret: secret}, nil
}

// Get returns one endpoint of the caller's organization.
func (s *Service) Get(ctx context.Context, p auth.Principal, id uuid.UUID) (Endpoint, error) {
	ep, err := scanEndpoint(s.pool.QueryRow(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints
		  WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL`, p.OrganizationID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, apperr.NotFound("endpoint")
	}
	return ep, err
}

// ListFilter narrows an endpoint listing.
type ListFilter struct {
	Enabled *bool
}

// List returns endpoints newest first.
func (s *Service) List(ctx context.Context, p auth.Principal, f ListFilter, page pagination.Params) (pagination.Page[Endpoint], error) {
	args := []any{p.OrganizationID}
	sql := `SELECT ` + endpointColumns + ` FROM webhook_endpoints WHERE organization_id = $1 AND deleted_at IS NULL`
	if f.Enabled != nil {
		args = append(args, *f.Enabled)
		sql += fmt.Sprintf(" AND enabled = $%d", len(args))
	}
	if page.After != nil {
		args = append(args, page.After.CreatedAt, page.After.ID)
		sql += fmt.Sprintf(" AND (created_at, id) < ($%d, $%d)", len(args)-1, len(args))
	}
	args = append(args, page.Limit+1)
	sql += fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return pagination.Page[Endpoint]{}, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()
	var items []Endpoint
	for rows.Next() {
		ep, err := scanEndpoint(rows)
		if err != nil {
			return pagination.Page[Endpoint]{}, fmt.Errorf("scan endpoint: %w", err)
		}
		items = append(items, ep)
	}
	if err := rows.Err(); err != nil {
		return pagination.Page[Endpoint]{}, err
	}
	return pagination.Build(items, page.Limit, func(e Endpoint) pagination.Cursor {
		return pagination.Cursor{CreatedAt: e.CreatedAt, ID: e.ID}
	}), nil
}

// UpdateInput is a partial update. Absent fields are unchanged;
// rate_limit_per_second may be null to remove the limit.
type UpdateInput struct {
	Name               *string            `json:"name"`
	Description        *string            `json:"description"`
	URL                *string            `json:"url"`
	SubscribedEvents   *[]string          `json:"subscribed_events"`
	Enabled            *bool              `json:"enabled"`
	RateLimitPerSecond patch.Field[int32] `json:"rate_limit_per_second"`
	MaxConcurrency     *int32             `json:"max_concurrency"`
}

// Update applies a partial update and records the changed fields.
func (s *Service) Update(ctx context.Context, p auth.Principal, id uuid.UUID, in UpdateInput) (Endpoint, error) {
	var fe apperr.Fields
	if in.Name != nil {
		v := validateName(&fe, *in.Name)
		in.Name = &v
	}
	if in.Description != nil {
		v := validateDescription(&fe, *in.Description)
		in.Description = &v
	}
	if in.SubscribedEvents != nil {
		v := validateSubscriptions(&fe, *in.SubscribedEvents)
		in.SubscribedEvents = &v
	}
	if in.RateLimitPerSecond.Set && !in.RateLimitPerSecond.Null {
		validateRateLimit(&fe, in.RateLimitPerSecond.Value)
	}
	if in.MaxConcurrency != nil {
		validateConcurrency(&fe, *in.MaxConcurrency)
	}
	if in.URL != nil {
		v := s.validateURL(ctx, &fe, *in.URL)
		in.URL = &v
	}
	if err := fe.Err(); err != nil {
		return Endpoint{}, err
	}

	var ep Endpoint
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		cur, err := scanEndpoint(tx.QueryRow(ctx,
			`SELECT `+endpointColumns+` FROM webhook_endpoints
			  WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL FOR UPDATE`, p.OrganizationID, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("endpoint")
		}
		if err != nil {
			return err
		}

		next := cur
		changed := []string{}
		if in.Name != nil && *in.Name != cur.Name {
			next.Name = *in.Name
			changed = append(changed, "name")
		}
		if in.Description != nil && *in.Description != cur.Description {
			next.Description = *in.Description
			changed = append(changed, "description")
		}
		if in.URL != nil && *in.URL != cur.URL {
			next.URL = *in.URL
			changed = append(changed, "url")
		}
		if in.SubscribedEvents != nil && !equalStrings(*in.SubscribedEvents, cur.SubscribedEvents) {
			next.SubscribedEvents = *in.SubscribedEvents
			changed = append(changed, "subscribed_events")
		}
		if in.Enabled != nil && *in.Enabled != cur.Enabled {
			next.Enabled = *in.Enabled
			changed = append(changed, "enabled")
		}
		if in.RateLimitPerSecond.Set {
			var v *int32
			if !in.RateLimitPerSecond.Null {
				val := in.RateLimitPerSecond.Value
				v = &val
			}
			if !equalPtr(v, cur.RateLimitPerSecond) {
				next.RateLimitPerSecond = v
				changed = append(changed, "rate_limit_per_second")
			}
		}
		if in.MaxConcurrency != nil && *in.MaxConcurrency != cur.MaxConcurrency {
			next.MaxConcurrency = *in.MaxConcurrency
			changed = append(changed, "max_concurrency")
		}
		if len(changed) == 0 {
			ep = cur
			return nil
		}

		ep, err = scanEndpoint(tx.QueryRow(ctx, `
			UPDATE webhook_endpoints
			   SET name = $3, description = $4, url = $5, subscribed_events = $6, enabled = $7,
			       rate_limit_per_second = $8, max_concurrency = $9,
			       disabled_reason = CASE WHEN $7 THEN NULL ELSE disabled_reason END
			 WHERE organization_id = $1 AND id = $2
			RETURNING `+endpointColumns,
			p.OrganizationID, id, next.Name, next.Description, next.URL, next.SubscribedEvents, next.Enabled,
			next.RateLimitPerSecond, next.MaxConcurrency))
		if err != nil {
			return fmt.Errorf("update endpoint: %w", err)
		}
		if err := audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointUpdated, "endpoint", id.String(),
			map[string]any{"changed_fields": changed})); err != nil {
			return err
		}
		if next.Enabled != cur.Enabled {
			if next.Enabled {
				return audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointEnabled, "endpoint", id.String(), nil))
			}
			// Disabling stops delivery: deliveries that have not started are
			// cancelled now (they can be replayed later). In-flight ones finish
			// under their lease; the worker also re-checks at claim time.
			tag, err := tx.Exec(ctx, `
				UPDATE deliveries SET status = 'cancelled', completed_at = now(), failure_reason = 'endpoint_disabled'
				 WHERE organization_id = $1 AND endpoint_id = $2 AND status IN ('pending', 'retry_scheduled')`,
				p.OrganizationID, id)
			if err != nil {
				return fmt.Errorf("cancel deliveries: %w", err)
			}
			return audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointDisabled, "endpoint", id.String(),
				map[string]any{"cancelled_deliveries": tag.RowsAffected()}))
		}
		return nil
	})
	return ep, err
}

// Delete soft-deletes an endpoint and cancels its deliveries that have not
// started yet. Deliveries already in flight finish under their lease; their
// history is preserved.
func (s *Service) Delete(ctx context.Context, p auth.Principal, id uuid.UUID) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var name string
		err := tx.QueryRow(ctx, `
			UPDATE webhook_endpoints SET deleted_at = now(), enabled = false
			 WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL
			RETURNING name`, p.OrganizationID, id).Scan(&name)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("endpoint")
		}
		if err != nil {
			return fmt.Errorf("delete endpoint: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			UPDATE deliveries SET status = 'cancelled', completed_at = now(), failure_reason = 'endpoint_deleted'
			 WHERE organization_id = $1 AND endpoint_id = $2 AND status IN ('pending', 'retry_scheduled')`,
			p.OrganizationID, id)
		if err != nil {
			return fmt.Errorf("cancel deliveries: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointDeleted, "endpoint", id.String(),
			map[string]any{"name": name, "cancelled_deliveries": tag.RowsAffected()}))
	})
}

// RotateSecret replaces the signing secret and returns the new one. The old
// secret stops working immediately.
func (s *Service) RotateSecret(ctx context.Context, p auth.Principal, id uuid.UUID) (WithSecret, error) {
	secret, ciphertext, err := s.newSecret(id)
	if err != nil {
		return WithSecret{}, err
	}
	var ep Endpoint
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		ep, err = scanEndpoint(tx.QueryRow(ctx, `
			UPDATE webhook_endpoints SET signing_secret_ciphertext = $3, signing_secret_key_version = $4
			 WHERE organization_id = $1 AND id = $2 AND deleted_at IS NULL
			RETURNING `+endpointColumns, p.OrganizationID, id, ciphertext, s.cipher.Version()))
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.NotFound("endpoint")
		}
		if err != nil {
			return fmt.Errorf("rotate secret: %w", err)
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionEndpointSecretRotated, "endpoint", id.String(), nil))
	})
	if err != nil {
		return WithSecret{}, err
	}
	return WithSecret{Endpoint: ep, SigningSecret: secret}, nil
}

func (s *Service) newSecret(endpointID uuid.UUID) (string, []byte, error) {
	secret, err := secrets.Token(signingSecretPrefix, signingSecretBytes)
	if err != nil {
		return "", nil, err
	}
	ct, err := s.cipher.Encrypt([]byte(secret), endpointID[:])
	if err != nil {
		return "", nil, err
	}
	return secret, ct, nil
}

// --- validation ----------------------------------------------------------------

func validateName(fe *apperr.Fields, s string) string {
	s = strings.TrimSpace(s)
	if s == "" || utf8.RuneCountInString(s) > 100 {
		fe.Add("name", "must be between 1 and 100 characters")
	}
	return s
}

func validateDescription(fe *apperr.Fields, s string) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) > 500 {
		fe.Add("description", "must be at most 500 characters")
	}
	return s
}

func validateSubscriptions(fe *apperr.Fields, in []string) []string {
	if len(in) == 0 || len(in) > maxSubscriptions {
		fe.Add("subscribed_events", fmt.Sprintf("must contain between 1 and %d event types", maxSubscriptions))
		return nil
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if !eventtype.ValidPattern(s) {
			fe.Add("subscribed_events", fmt.Sprintf("%q is not a valid event type or pattern (e.g. order.created, order.*, *)", s))
			continue
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func validateRateLimit(fe *apperr.Fields, v int32) {
	if v < 1 || v > maxRateLimit {
		fe.Add("rate_limit_per_second", fmt.Sprintf("must be between 1 and %d, or null for no limit", maxRateLimit))
	}
}

func validateConcurrency(fe *apperr.Fields, v int32) {
	if v < 1 || v > maxConcurrencyLimit {
		fe.Add("max_concurrency", fmt.Sprintf("must be between 1 and %d", maxConcurrencyLimit))
	}
}

func (s *Service) validateURL(ctx context.Context, fe *apperr.Fields, raw string) string {
	raw = strings.TrimSpace(raw)
	u, err := s.policy.ValidateURL(ctx, raw, s.resolver)
	if err != nil {
		issue := "is not an acceptable destination"
		if netguard.IsURLError(err) {
			issue = err.Error()
		}
		fe.Add("url", issue)
		return raw
	}
	return u.String()
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalPtr(a, b *int32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// --- persistence -------------------------------------------------------------

const endpointColumns = `id, name, description, url, subscribed_events, enabled, rate_limit_per_second,
	max_concurrency, consecutive_failures, last_success_at, last_failure_at, disabled_reason, created_at, updated_at`

func scanEndpoint(row pgx.Row) (Endpoint, error) {
	var e Endpoint
	err := row.Scan(&e.ID, &e.Name, &e.Description, &e.URL, &e.SubscribedEvents, &e.Enabled, &e.RateLimitPerSecond,
		&e.MaxConcurrency, &e.Health.ConsecutiveFailures, &e.Health.LastSuccessAt, &e.Health.LastFailureAt,
		&e.Health.DisabledReason, &e.CreatedAt, &e.UpdatedAt)
	return e, err
}

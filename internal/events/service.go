// Package events implements event ingestion and queries.
//
// Ingestion is the transactional outbox: the event row and one delivery row
// per subscribed endpoint are written in a single transaction, and the API
// acknowledges only after that transaction commits. An acknowledged event is
// therefore always durable together with its delivery jobs.
package events

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/eventtype"
	"hookflow/internal/pagination"
)

const (
	maxSourceLength         = 100
	maxIdempotencyKeyLength = 255
	maxMetadataBytes        = 16 << 10
)

// Event is an ingested event.
type Event struct {
	ID             uuid.UUID       `json:"id"`
	EventType      string          `json:"event_type"`
	Source         string          `json:"source"`
	IdempotencyKey *string         `json:"idempotency_key"`
	Data           json.RawMessage `json:"data"`
	Metadata       json.RawMessage `json:"metadata"`
	CreatedAt      time.Time       `json:"created_at"`
}

// IngestResult is returned by Ingest.
type IngestResult struct {
	Event
	DeliveriesScheduled int `json:"deliveries_scheduled"`
	// Created is false when an earlier event with the same idempotency key
	// and identical payload was returned instead of creating a new one.
	Created bool `json:"-"`
}

// IngestInput is the request body of POST /api/v1/events.
type IngestInput struct {
	EventType      string          `json:"event_type"`
	Source         string          `json:"source"`
	IdempotencyKey *string         `json:"idempotency_key"`
	Data           json.RawMessage `json:"data"`
	Metadata       json.RawMessage `json:"metadata"`
}

// Service implements event use cases.
type Service struct {
	pool *pgxpool.Pool
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

// Ingest validates and durably stores an event together with its deliveries.
//
// Idempotency: a repeated request with the same idempotency key and the same
// payload returns the original event (Created=false) and schedules nothing.
// The same key with a different payload is rejected with 409. Concurrent
// requests with one key are safe: the unique index makes exactly one INSERT
// win; the others wait for it to commit and then read the winner.
func (s *Service) Ingest(ctx context.Context, p auth.Principal, in IngestInput) (IngestResult, error) {
	var fe apperr.Fields
	evType := strings.TrimSpace(in.EventType)
	if !eventtype.ValidType(evType) {
		fe.Add("event_type", "must be dot-separated lowercase segments, e.g. payment.completed (max 128 characters)")
	}
	source := strings.TrimSpace(in.Source)
	if utf8.RuneCountInString(source) > maxSourceLength {
		fe.Add("source", "must be at most 100 characters")
	}
	var key *string
	if in.IdempotencyKey != nil {
		k := strings.TrimSpace(*in.IdempotencyKey)
		if k == "" || len(k) > maxIdempotencyKeyLength || !printable(k) {
			fe.Add("idempotency_key", "must be 1-255 printable characters")
		}
		key = &k
	}
	data, err := canonicalObject(in.Data)
	if err != nil {
		fe.Add("data", err.Error())
	}
	metadata := []byte("{}")
	if len(bytes.TrimSpace(in.Metadata)) > 0 && string(bytes.TrimSpace(in.Metadata)) != "null" {
		if metadata, err = canonicalObject(in.Metadata); err != nil {
			fe.Add("metadata", err.Error())
		} else if len(metadata) > maxMetadataBytes {
			fe.Add("metadata", fmt.Sprintf("must be at most %d bytes", maxMetadataBytes))
		}
	}
	if err := fe.Err(); err != nil {
		return IngestResult{}, err
	}
	hash := payloadHash(evType, source, data, metadata)

	var apiKeyID, userID *uuid.UUID
	actor := p.ActorID
	switch p.ActorType {
	case auth.ActorAPIKey:
		apiKeyID = &actor
	case auth.ActorUser:
		userID = &actor
	}

	var res IngestResult
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		ev, err := scanEvent(tx.QueryRow(ctx, `
			INSERT INTO events (organization_id, event_type, source, idempotency_key, payload_hash, data, metadata,
			                    ingested_by_api_key_id, ingested_by_user_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING `+eventColumns,
			p.OrganizationID, evType, source, key, hash, data, metadata, apiKeyID, userID))
		if errors.Is(err, pgx.ErrNoRows) {
			// The idempotency key already exists.
			return s.replayIdempotent(ctx, tx, p.OrganizationID, *key, hash, &res)
		}
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}

		// Fan-out: one delivery per enabled, non-deleted endpoint whose
		// subscriptions overlap the patterns matching this event type.
		tag, err := tx.Exec(ctx, `
			INSERT INTO deliveries (organization_id, event_id, endpoint_id)
			SELECT $1, $2, e.id
			  FROM webhook_endpoints e
			 WHERE e.organization_id = $1
			   AND e.enabled
			   AND e.deleted_at IS NULL
			   AND e.subscribed_events && $3::text[]`,
			p.OrganizationID, ev.ID, eventtype.MatchingPatterns(evType))
		if err != nil {
			return fmt.Errorf("fan out deliveries: %w", err)
		}
		// Analytics counter, last in the transaction so its row lock is held
		// as briefly as possible; a random shard spreads concurrent ingestion
		// for one organization over 16 rows (see migration 000007).
		if _, err := tx.Exec(ctx, `
			INSERT INTO event_stats_hourly AS s (organization_id, bucket_start, shard, events)
			VALUES ($1, date_trunc('hour', now()), $2, 1)
			ON CONFLICT (organization_id, bucket_start, shard) DO UPDATE SET events = s.events + 1`,
			p.OrganizationID, rand.IntN(16)); err != nil {
			return fmt.Errorf("record event stats: %w", err)
		}
		res = IngestResult{Event: ev, DeliveriesScheduled: int(tag.RowsAffected()), Created: true}
		return nil
	})
	return res, err
}

func (s *Service) replayIdempotent(ctx context.Context, tx pgx.Tx, orgID uuid.UUID, key string, hash []byte, res *IngestResult) error {
	var existingHash []byte
	row := tx.QueryRow(ctx,
		`SELECT `+eventColumns+`, payload_hash FROM events WHERE organization_id = $1 AND idempotency_key = $2`,
		orgID, key)
	var ev Event
	if err := row.Scan(&ev.ID, &ev.EventType, &ev.Source, &ev.IdempotencyKey, &ev.Data, &ev.Metadata,
		&ev.CreatedAt, &existingHash); err != nil {
		return fmt.Errorf("load idempotent event: %w", err)
	}
	if !bytes.Equal(existingHash, hash) {
		return apperr.Conflict("idempotency_key_reused",
			"idempotency_key was already used for an event with a different payload")
	}
	var n int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM deliveries WHERE event_id = $1 AND replay_of_delivery_id IS NULL`, ev.ID).Scan(&n); err != nil {
		return fmt.Errorf("count deliveries: %w", err)
	}
	*res = IngestResult{Event: ev, DeliveriesScheduled: n, Created: false}
	return nil
}

// Get returns an event with a summary of its deliveries.
func (s *Service) Get(ctx context.Context, p auth.Principal, id uuid.UUID) (Detail, error) {
	ev, err := scanEvent(s.pool.QueryRow(ctx,
		`SELECT `+eventColumns+` FROM events WHERE organization_id = $1 AND id = $2`, p.OrganizationID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Detail{}, apperr.NotFound("event")
	}
	if err != nil {
		return Detail{}, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT d.id, d.endpoint_id, e.name, d.status, d.attempt_count, d.next_attempt_at, d.last_status_code,
		       d.replay_of_delivery_id, d.completed_at, d.created_at
		  FROM deliveries d JOIN webhook_endpoints e ON e.organization_id = d.organization_id AND e.id = d.endpoint_id
		 WHERE d.organization_id = $1 AND d.event_id = $2
		 ORDER BY d.created_at, d.id`, p.OrganizationID, id)
	if err != nil {
		return Detail{}, fmt.Errorf("list event deliveries: %w", err)
	}
	defer rows.Close()
	d := Detail{Event: ev, Deliveries: []DeliverySummary{}}
	for rows.Next() {
		var ds DeliverySummary
		if err := rows.Scan(&ds.ID, &ds.EndpointID, &ds.EndpointName, &ds.Status, &ds.AttemptCount, &ds.NextAttemptAt,
			&ds.LastStatusCode, &ds.ReplayOfDeliveryID, &ds.CompletedAt, &ds.CreatedAt); err != nil {
			return Detail{}, fmt.Errorf("scan delivery: %w", err)
		}
		d.Deliveries = append(d.Deliveries, ds)
	}
	return d, rows.Err()
}

// Detail is an event plus its deliveries.
type Detail struct {
	Event
	Deliveries []DeliverySummary `json:"deliveries"`
}

// DeliverySummary is a compact delivery view embedded in event details.
type DeliverySummary struct {
	ID                 uuid.UUID  `json:"id"`
	EndpointID         uuid.UUID  `json:"endpoint_id"`
	EndpointName       string     `json:"endpoint_name"`
	Status             string     `json:"status"`
	AttemptCount       int32      `json:"attempt_count"`
	NextAttemptAt      time.Time  `json:"next_attempt_at"`
	LastStatusCode     *int32     `json:"last_status_code"`
	ReplayOfDeliveryID *uuid.UUID `json:"replay_of_delivery_id"`
	CompletedAt        *time.Time `json:"completed_at"`
	CreatedAt          time.Time  `json:"created_at"`
}

// ListFilter narrows an event listing.
type ListFilter struct {
	EventType string
	Source    string
	From      *time.Time
	To        *time.Time
}

// List returns events newest first, using keyset pagination.
func (s *Service) List(ctx context.Context, p auth.Principal, f ListFilter, page pagination.Params) (pagination.Page[Event], error) {
	args := []any{p.OrganizationID}
	sql := `SELECT ` + eventColumns + ` FROM events WHERE organization_id = $1`
	add := func(cond string, vals ...any) {
		idx := make([]any, len(vals))
		for i, v := range vals {
			args = append(args, v)
			idx[i] = len(args)
		}
		sql += " AND " + fmt.Sprintf(cond, idx...)
	}
	if f.EventType != "" {
		add("event_type = $%d", f.EventType)
	}
	if f.Source != "" {
		add("source = $%d", f.Source)
	}
	if f.From != nil {
		add("created_at >= $%d", *f.From)
	}
	if f.To != nil {
		add("created_at < $%d", *f.To)
	}
	if page.After != nil {
		add("(created_at, id) < ($%d, $%d)", page.After.CreatedAt, page.After.ID)
	}
	args = append(args, page.Limit+1)
	sql += fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return pagination.Page[Event]{}, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()
	var items []Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return pagination.Page[Event]{}, fmt.Errorf("scan event: %w", err)
		}
		items = append(items, ev)
	}
	if err := rows.Err(); err != nil {
		return pagination.Page[Event]{}, err
	}
	return pagination.Build(items, page.Limit, func(e Event) pagination.Cursor {
		return pagination.Cursor{CreatedAt: e.CreatedAt, ID: e.ID}
	}), nil
}

const eventColumns = `id, event_type, source, idempotency_key, data, metadata, created_at`

func scanEvent(row pgx.Row) (Event, error) {
	var e Event
	err := row.Scan(&e.ID, &e.EventType, &e.Source, &e.IdempotencyKey, &e.Data, &e.Metadata, &e.CreatedAt)
	return e, err
}

// canonicalObject verifies raw is a JSON object and returns a canonical
// encoding: object keys sorted, no insignificant whitespace, numbers kept
// exactly as written (json.Number, so large integers are not rounded).
// Semantically identical payloads therefore hash identically regardless of
// key order or formatting.
func canonicalObject(raw json.RawMessage) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, errors.New("is required and must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errors.New("must be valid JSON")
	}
	if _, ok := v.(map[string]any); !ok {
		return nil, errors.New("must be a JSON object")
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil, errors.New("must be valid JSON")
	}
	return out, nil
}

// payloadHash fingerprints the parts of a request that define the event.
func payloadHash(evType, source string, data, metadata []byte) []byte {
	h := sha256.New()
	for _, part := range [][]byte{[]byte(evType), []byte(source), data, metadata} {
		h.Write(part)
		h.Write([]byte{0})
	}
	return h.Sum(nil)
}

func printable(s string) bool {
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

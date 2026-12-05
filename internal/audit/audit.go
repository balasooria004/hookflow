// Package audit records an append-only trail of control-plane operations
// (API keys, endpoints, members, organization settings, logins).
//
// Entries are written inside the same transaction as the change they
// describe, so an operation and its audit record are committed or rolled back
// together. Event ingestion is not duplicated here: the events table itself is
// the ingestion ledger (see ADR in docs/architecture/implementation-plan.md §11).
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"

	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/reqctx"
)

// Actions recorded in the audit log.
const (
	ActionOrganizationRegistered = "organization.registered"
	ActionOrganizationUpdated    = "organization.updated"
	ActionUserLogin              = "user.login"
	ActionMemberAdded            = "member.added"
	ActionMemberRoleChanged      = "member.role_changed"
	ActionMemberRemoved          = "member.removed"
	ActionAPIKeyCreated          = "api_key.created"
	ActionAPIKeyRevoked          = "api_key.revoked"
	ActionEndpointCreated        = "endpoint.created"
	ActionEndpointUpdated        = "endpoint.updated"
	ActionEndpointEnabled        = "endpoint.enabled"
	ActionEndpointDisabled       = "endpoint.disabled"
	ActionEndpointDeleted        = "endpoint.deleted"
	ActionEndpointSecretRotated  = "endpoint.secret_rotated"
	ActionDeliveryCancelled      = "delivery.cancelled"
	ActionDeliveryReplayed       = "delivery.replayed"
	ActionEventReplayed          = "event.replayed"
	ActionDeadLetterDismissed    = "dead_letter.dismissed"
	ActionReplayBatchCreated     = "replay_batch.created"
)

// Entry is one audit record.
type Entry struct {
	OrganizationID uuid.UUID
	ActorType      auth.ActorType
	ActorID        string
	Action         string
	ResourceType   string
	ResourceID     string
	Metadata       map[string]any
}

// For builds an entry attributed to the principal.
func For(p auth.Principal, action, resourceType, resourceID string, metadata map[string]any) Entry {
	return Entry{
		OrganizationID: p.OrganizationID,
		ActorType:      p.ActorType,
		ActorID:        p.ActorID.String(),
		Action:         action,
		ResourceType:   resourceType,
		ResourceID:     resourceID,
		Metadata:       metadata,
	}
}

// Record inserts e using q (normally the caller's transaction). The request ID
// and client IP are taken from ctx.
func Record(ctx context.Context, q database.Querier, e Entry) error {
	md := e.Metadata
	if md == nil {
		md = map[string]any{}
	}
	mdJSON, err := json.Marshal(md)
	if err != nil {
		return fmt.Errorf("marshal audit metadata: %w", err)
	}
	_, err = q.Exec(ctx, `
		INSERT INTO audit_logs (organization_id, actor_type, actor_id, action, resource_type, resource_id,
		                        metadata, ip_address, request_id)
		VALUES ($1, $2, NULLIF($3::text, ''), $4, $5, NULLIF($6::text, ''), $7,
		        CAST(NULLIF($8::text, '') AS inet), NULLIF($9::text, ''))`,
		e.OrganizationID, string(e.ActorType), e.ActorID, e.Action, e.ResourceType, e.ResourceID,
		mdJSON, reqctx.ClientIP(ctx), reqctx.RequestID(ctx))
	if err != nil {
		return fmt.Errorf("insert audit log: %w", err)
	}
	return nil
}

// Log is an audit record as returned by the API.
type Log struct {
	ID           int64           `json:"id"`
	ActorType    string          `json:"actor_type"`
	ActorID      *string         `json:"actor_id"`
	Action       string          `json:"action"`
	ResourceType string          `json:"resource_type"`
	ResourceID   *string         `json:"resource_id"`
	Metadata     json.RawMessage `json:"metadata"`
	IPAddress    *string         `json:"ip_address"`
	RequestID    *string         `json:"request_id"`
	CreatedAt    time.Time       `json:"created_at"`
}

// Filter narrows an audit log listing.
type Filter struct {
	Action       string
	ResourceType string
	ResourceID   string
}

// List returns up to limit+1 entries older than beforeID (0 = newest), newest first.
func List(ctx context.Context, q database.Querier, orgID uuid.UUID, f Filter, beforeID int64, limit int) ([]Log, error) {
	args := []any{orgID}
	sql := `SELECT id, actor_type, actor_id, action, resource_type, resource_id, metadata,
	               host(ip_address), request_id, created_at
	          FROM audit_logs WHERE organization_id = $1`
	add := func(cond string, v any) {
		args = append(args, v)
		sql += fmt.Sprintf(" AND "+cond, len(args))
	}
	if f.Action != "" {
		add("action = $%d", f.Action)
	}
	if f.ResourceType != "" {
		add("resource_type = $%d", f.ResourceType)
	}
	if f.ResourceID != "" {
		add("resource_id = $%d", f.ResourceID)
	}
	if beforeID > 0 {
		add("id < $%d", beforeID)
	}
	args = append(args, limit+1)
	sql += " ORDER BY id DESC LIMIT $" + strconv.Itoa(len(args))

	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("list audit logs: %w", err)
	}
	defer rows.Close()
	out := []Log{}
	for rows.Next() {
		var l Log
		if err := rows.Scan(&l.ID, &l.ActorType, &l.ActorID, &l.Action, &l.ResourceType, &l.ResourceID,
			&l.Metadata, &l.IPAddress, &l.RequestID, &l.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan audit log: %w", err)
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

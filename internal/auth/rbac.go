package auth

import (
	"context"

	"github.com/google/uuid"
)

// Role is an organization member's role.
type Role string

const (
	RoleOwner     Role = "owner"
	RoleAdmin     Role = "admin"
	RoleDeveloper Role = "developer"
	RoleViewer    Role = "viewer"
)

// Valid reports whether r is a known role.
func (r Role) Valid() bool {
	_, ok := rolePermissions[r]
	return ok
}

// Permission is a single capability checked by the API.
type Permission string

const (
	PermOrgRead         Permission = "org:read"
	PermOrgWrite        Permission = "org:write"
	PermMembersRead     Permission = "members:read"
	PermMembersWrite    Permission = "members:write"
	PermAPIKeysRead     Permission = "api_keys:read"
	PermAPIKeysWrite    Permission = "api_keys:write"
	PermEndpointsRead   Permission = "endpoints:read"
	PermEndpointsWrite  Permission = "endpoints:write"
	PermEventsRead      Permission = "events:read"
	PermEventsWrite     Permission = "events:write"
	PermDeliveriesRead  Permission = "deliveries:read"
	PermDeliveriesWrite Permission = "deliveries:write" // replay, cancel
	PermAuditRead       Permission = "audit:read"
)

var allPermissions = []Permission{
	PermOrgRead, PermOrgWrite, PermMembersRead, PermMembersWrite,
	PermAPIKeysRead, PermAPIKeysWrite, PermEndpointsRead, PermEndpointsWrite,
	PermEventsRead, PermEventsWrite, PermDeliveriesRead, PermDeliveriesWrite, PermAuditRead,
}

// rolePermissions is the RBAC matrix. It is read-only after package init.
//
//	owner      everything; only owners can grant or modify the owner role
//	admin      everything else, including members and API keys
//	developer  integrations: endpoints, events, deliveries, read-only org/keys/audit
//	viewer     read-only access to integrations
var rolePermissions = map[Role]map[Permission]bool{
	RoleOwner: set(allPermissions...),
	RoleAdmin: set(allPermissions...),
	RoleDeveloper: set(
		PermOrgRead, PermMembersRead, PermAPIKeysRead,
		PermEndpointsRead, PermEndpointsWrite,
		PermEventsRead, PermEventsWrite,
		PermDeliveriesRead, PermDeliveriesWrite,
		PermAuditRead,
	),
	RoleViewer: set(PermOrgRead, PermMembersRead, PermEndpointsRead, PermEventsRead, PermDeliveriesRead),
}

// apiKeyScopes are the permissions that may be granted to API keys. Keys are
// for machine integrations: they can never manage members, API keys or
// organization settings, which prevents privilege escalation through a leaked key.
var apiKeyScopes = set(
	PermEventsWrite, PermEventsRead,
	PermEndpointsRead, PermEndpointsWrite,
	PermDeliveriesRead, PermDeliveriesWrite,
)

func set(ps ...Permission) map[Permission]bool {
	m := make(map[Permission]bool, len(ps))
	for _, p := range ps {
		m[p] = true
	}
	return m
}

// RoleHas reports whether role grants perm.
func RoleHas(role Role, perm Permission) bool {
	return rolePermissions[role][perm]
}

// IsGrantableScope reports whether perm may be assigned to an API key.
func IsGrantableScope(perm Permission) bool {
	return apiKeyScopes[perm]
}

// ActorType identifies who performed an action.
type ActorType string

const (
	ActorUser   ActorType = "user"
	ActorAPIKey ActorType = "api_key"
	ActorSystem ActorType = "system"
)

// Principal is the authenticated caller. Every request handled behind the
// authentication middleware has exactly one, and every tenant-scoped query
// uses its OrganizationID.
type Principal struct {
	OrganizationID uuid.UUID
	ActorType      ActorType
	ActorID        uuid.UUID
	Role           Role                // users only
	Scopes         map[Permission]bool // API keys only
}

// Can reports whether the principal holds perm.
func (p Principal) Can(perm Permission) bool {
	switch p.ActorType {
	case ActorUser:
		return RoleHas(p.Role, perm)
	case ActorAPIKey:
		return p.Scopes[perm]
	default:
		return false
	}
}

// IsOwner reports whether the principal is a user with the owner role.
func (p Principal) IsOwner() bool {
	return p.ActorType == ActorUser && p.Role == RoleOwner
}

type principalKey struct{}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the principal in ctx.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// MustPrincipal returns the principal in ctx and panics if there is none.
// Handlers behind the authentication middleware use it; a panic indicates a
// routing bug and is turned into a 500 by the recoverer.
func MustPrincipal(ctx context.Context) Principal {
	p, ok := PrincipalFrom(ctx)
	if !ok {
		panic("auth: no principal in context; route is missing authentication middleware")
	}
	return p
}

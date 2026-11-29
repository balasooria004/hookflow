//go:build integration

package integration

import (
	"net/http"
	"testing"

	"hookflow/internal/organization"
)

func TestRegisterLoginAndMe(t *testing.T) {
	email := uniqueEmail("alice")
	r := call(t, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"organization_name": "ShopSphere Retail", "email": email, "password": testPassword, "full_name": "Alice",
	})
	expectStatus(t, r, http.StatusCreated)
	var reg organization.AuthResult
	r.decode(t, &reg)
	if reg.AccessToken == "" || reg.Role != "owner" || reg.Organization.MaxAttempts != 6 {
		t.Fatalf("unexpected registration result: %+v", reg)
	}
	if len(reg.Organization.RetryScheduleSeconds) != 5 {
		t.Fatalf("default retry schedule = %v", reg.Organization.RetryScheduleSeconds)
	}

	r = call(t, http.MethodPost, "/api/v1/auth/login", "", map[string]any{"email": email, "password": testPassword})
	expectStatus(t, r, http.StatusOK)
	var login organization.AuthResult
	r.decode(t, &login)

	r = call(t, http.MethodGet, "/api/v1/organizations/me", login.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var org organization.Organization
	r.decode(t, &org)
	if org.ID != reg.Organization.ID {
		t.Fatalf("me = %s, want %s", org.ID, reg.Organization.ID)
	}

	// Duplicate email (case-insensitive).
	r = call(t, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"organization_name": "Other", "email": "  " + upper(email) + " ", "password": testPassword,
	})
	expectStatus(t, r, http.StatusConflict)
	if r.errorCode(t) != "email_taken" {
		t.Fatalf("code = %s", r.errorCode(t))
	}
}

func TestRegisterValidation(t *testing.T) {
	r := call(t, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"organization_name": "", "email": "not-an-email", "password": "short", "organization_slug": "Bad Slug!",
	})
	expectStatus(t, r, http.StatusUnprocessableEntity)
	fields := r.errorFields(t)
	for _, want := range []string{"organization_name", "email", "password", "organization_slug"} {
		if !contains(fields, want) {
			t.Errorf("missing validation error for %s (got %v)", want, fields)
		}
	}
}

func TestLoginFailuresAreIndistinguishable(t *testing.T) {
	tn := registerTenant(t, "Login Co")
	wrongPassword := call(t, http.MethodPost, "/api/v1/auth/login", "", map[string]any{"email": tn.Email, "password": "wrong-password-123"})
	unknownEmail := call(t, http.MethodPost, "/api/v1/auth/login", "", map[string]any{"email": uniqueEmail("ghost"), "password": testPassword})
	expectStatus(t, wrongPassword, http.StatusUnauthorized)
	expectStatus(t, unknownEmail, http.StatusUnauthorized)

	var a, b struct {
		Error struct{ Code, Message string } `json:"error"`
	}
	wrongPassword.decode(t, &a)
	unknownEmail.decode(t, &b)
	if a.Error != b.Error {
		t.Fatalf("responses differ: %+v vs %+v", a.Error, b.Error)
	}
}

func TestUnauthenticatedRequests(t *testing.T) {
	for _, tok := range []string{"", "garbage", "hf_" + "x", "eyJhbGciOiJIUzI1NiJ9.e30.invalid"} {
		r := call(t, http.MethodGet, "/api/v1/events", tok, nil)
		expectStatus(t, r, http.StatusUnauthorized)
		if r.Header.Get("WWW-Authenticate") == "" {
			t.Error("missing WWW-Authenticate header")
		}
	}
}

func TestAPIKeyLifecycle(t *testing.T) {
	tn := registerTenant(t, "Key Co")
	key, id := createAPIKey(t, tn.Token, "events:write", "events:read")

	// Listing never exposes the key or its hash.
	r := call(t, http.MethodGet, "/api/v1/api-keys", tn.Token, nil)
	expectStatus(t, r, http.StatusOK)
	if containsBytes(r.Body, key) || containsBytes(r.Body, "key_hash") {
		t.Fatal("API key material leaked in listing")
	}

	// The key works for ingestion.
	resp, _ := ingest(t, key, map[string]any{"event_type": "order.created", "data": map[string]any{"id": 1}})
	expectStatus(t, resp, http.StatusAccepted)

	// Revoke; the key stops working immediately; revoking twice is idempotent.
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/api-keys/"+id, tn.Token, nil), http.StatusNoContent)
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/api-keys/"+id, tn.Token, nil), http.StatusNoContent)
	resp, _ = ingest(t, key, map[string]any{"event_type": "order.created", "data": map[string]any{"id": 2}})
	expectStatus(t, resp, http.StatusUnauthorized)

	if n := countRows(t, `SELECT count(*) FROM audit_logs WHERE organization_id = $1 AND action IN ('api_key.created','api_key.revoked')`, tn.OrgID); n != 2 {
		t.Fatalf("audit entries = %d, want 2 (revoke twice must audit once)", n)
	}
}

func TestAPIKeysCannotEscalatePrivileges(t *testing.T) {
	tn := registerTenant(t, "Escalation Co")
	key, _ := createAPIKey(t, tn.Token, "events:write")

	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/api-keys"},
		{http.MethodGet, "/api/v1/organizations/me"},
		{http.MethodPost, "/api/v1/organizations/me/members"},
		{http.MethodPost, "/api/v1/endpoints"},
		{http.MethodGet, "/api/v1/events"},
		{http.MethodGet, "/api/v1/audit-logs"},
	} {
		r := call(t, tc.method, tc.path, key, map[string]any{})
		if r.Status != http.StatusForbidden {
			t.Errorf("%s %s with events:write key = %d, want 403", tc.method, tc.path, r.Status)
		}
	}

	// Non-grantable scopes are rejected at creation.
	r := call(t, http.MethodPost, "/api/v1/api-keys", tn.Token, map[string]any{"name": "bad", "scopes": []string{"members:write"}})
	expectStatus(t, r, http.StatusUnprocessableEntity)
}

func TestRBAC(t *testing.T) {
	owner := registerTenant(t, "RBAC Co")
	viewerEmail, devEmail := uniqueEmail("viewer"), uniqueEmail("dev")
	for email, role := range map[string]string{viewerEmail: "viewer", devEmail: "developer"} {
		r := call(t, http.MethodPost, "/api/v1/organizations/me/members", owner.Token,
			map[string]any{"email": email, "password": testPassword, "role": role})
		expectStatus(t, r, http.StatusCreated)
	}
	viewer := login(t, viewerEmail)
	dev := login(t, devEmail)

	expectStatus(t, call(t, http.MethodGet, "/api/v1/endpoints", viewer, nil), http.StatusOK)
	expectStatus(t, call(t, http.MethodPost, "/api/v1/endpoints", viewer, map[string]any{}), http.StatusForbidden)
	expectStatus(t, call(t, http.MethodPost, "/api/v1/events", viewer, map[string]any{}), http.StatusForbidden)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/audit-logs", viewer, nil), http.StatusForbidden)

	createEndpoint(t, dev, "Dev Endpoint", "order.*")
	expectStatus(t, call(t, http.MethodPost, "/api/v1/api-keys", dev, map[string]any{"name": "k"}), http.StatusForbidden)
	expectStatus(t, call(t, http.MethodPatch, "/api/v1/organizations/me", dev, map[string]any{"name": "x"}), http.StatusForbidden)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/audit-logs", dev, nil), http.StatusOK)
}

func TestOwnerRulesAndImmediateRevocation(t *testing.T) {
	owner := registerTenant(t, "Owners Co")
	adminEmail := uniqueEmail("admin")
	r := call(t, http.MethodPost, "/api/v1/organizations/me/members", owner.Token,
		map[string]any{"email": adminEmail, "password": testPassword, "role": "admin"})
	expectStatus(t, r, http.StatusCreated)
	var admin struct {
		UserID string `json:"user_id"`
	}
	r.decode(t, &admin)
	adminToken := login(t, adminEmail)

	// Admins cannot create owners.
	r = call(t, http.MethodPost, "/api/v1/organizations/me/members", adminToken,
		map[string]any{"email": uniqueEmail("x"), "password": testPassword, "role": "owner"})
	expectStatus(t, r, http.StatusForbidden)

	// The last owner cannot demote themselves.
	var me struct {
		Data []struct {
			UserID string `json:"user_id"`
			Role   string `json:"role"`
		} `json:"data"`
	}
	call(t, http.MethodGet, "/api/v1/organizations/me/members", owner.Token, nil).decode(t, &me)
	var ownerID string
	for _, m := range me.Data {
		if m.Role == "owner" {
			ownerID = m.UserID
		}
	}
	r = call(t, http.MethodPatch, "/api/v1/organizations/me/members/"+ownerID, owner.Token, map[string]any{"role": "admin"})
	expectStatus(t, r, http.StatusConflict)
	if r.errorCode(t) != "last_owner" {
		t.Fatalf("code = %s", r.errorCode(t))
	}

	// Removing a member revokes their access on the very next request.
	expectStatus(t, call(t, http.MethodGet, "/api/v1/endpoints", adminToken, nil), http.StatusOK)
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/organizations/me/members/"+admin.UserID, owner.Token, nil), http.StatusNoContent)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/endpoints", adminToken, nil), http.StatusUnauthorized)
}

func TestOrganizationSettings(t *testing.T) {
	tn := registerTenant(t, "Settings Co")
	r := call(t, http.MethodPatch, "/api/v1/organizations/me", tn.Token,
		map[string]any{"retry_schedule_seconds": []int{10, 60}, "event_retention_days": 7})
	expectStatus(t, r, http.StatusOK)
	var org organization.Organization
	r.decode(t, &org)
	if org.MaxAttempts != 3 || org.EventRetentionDays != 7 {
		t.Fatalf("org = %+v", org)
	}
	r = call(t, http.MethodPatch, "/api/v1/organizations/me", tn.Token,
		map[string]any{"retry_schedule_seconds": []int{0}, "event_retention_days": 1000})
	expectStatus(t, r, http.StatusUnprocessableEntity)
	if n := countRows(t, `SELECT count(*) FROM audit_logs WHERE organization_id = $1 AND action = 'organization.updated'`, tn.OrgID); n != 1 {
		t.Fatalf("organization.updated audit entries = %d", n)
	}
}

func login(t *testing.T, email string) string {
	t.Helper()
	r := call(t, http.MethodPost, "/api/v1/auth/login", "", map[string]any{"email": email, "password": testPassword})
	expectStatus(t, r, http.StatusOK)
	var res organization.AuthResult
	r.decode(t, &res)
	return res.AccessToken
}

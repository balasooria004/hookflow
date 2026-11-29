//go:build integration

package integration

import (
	"net/http"
	"testing"
)

// TestTenantIsolation verifies that one organization can neither read, modify
// nor deliver to another organization's resources. Foreign resources are
// reported as 404, never 403, so their existence is not revealed.
func TestTenantIsolation(t *testing.T) {
	a := registerTenant(t, "Tenant A")
	b := registerTenant(t, "Tenant B")

	aEndpoint := createEndpoint(t, a.Token, "A Inventory", "*")
	bEndpoint := createEndpoint(t, b.Token, "B Inventory", "*")
	aKey, aKeyID := createAPIKey(t, a.Token, "events:write", "events:read", "endpoints:read")
	bKey, _ := createAPIKey(t, b.Token, "events:write", "events:read", "endpoints:read")

	resp, aEvent := ingest(t, aKey, map[string]any{"event_type": "order.created", "data": map[string]any{"tenant": "A"}})
	expectStatus(t, resp, http.StatusAccepted)
	if aEvent.DeliveriesScheduled != 1 {
		t.Fatalf("A's event must fan out only to A's endpoint, got %d deliveries", aEvent.DeliveriesScheduled)
	}
	if n := countRows(t, `SELECT count(*) FROM deliveries WHERE endpoint_id = $1`, bEndpoint); n != 0 {
		t.Fatal("A's event was delivered to B's endpoint")
	}

	// B cannot read A's resources (user token and API key alike).
	for _, tok := range []string{b.Token, bKey} {
		expectStatus(t, call(t, http.MethodGet, "/api/v1/endpoints/"+aEndpoint, tok, nil), http.StatusNotFound)
		expectStatus(t, call(t, http.MethodGet, "/api/v1/events/"+aEvent.ID, tok, nil), http.StatusNotFound)
	}
	// B cannot modify A's resources.
	expectStatus(t, call(t, http.MethodPatch, "/api/v1/endpoints/"+aEndpoint, b.Token, map[string]any{"enabled": false}), http.StatusNotFound)
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/endpoints/"+aEndpoint, b.Token, nil), http.StatusNotFound)
	expectStatus(t, call(t, http.MethodPost, "/api/v1/endpoints/"+aEndpoint+"/rotate-secret", b.Token, nil), http.StatusNotFound)
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/api-keys/"+aKeyID, b.Token, nil), http.StatusNotFound)

	// A's resources are untouched.
	r := call(t, http.MethodGet, "/api/v1/endpoints/"+aEndpoint, a.Token, nil)
	expectStatus(t, r, http.StatusOK)
	var ep struct {
		Enabled bool `json:"enabled"`
	}
	r.decode(t, &ep)
	if !ep.Enabled {
		t.Fatal("B managed to disable A's endpoint")
	}
	resp, _ = ingest(t, aKey, map[string]any{"event_type": "order.created", "data": map[string]any{}})
	expectStatus(t, resp, http.StatusAccepted) // A's key was not revoked by B

	// Listings contain only the caller's data.
	for _, tc := range []struct {
		token, path, foreignID string
	}{
		{b.Token, "/api/v1/endpoints", aEndpoint},
		{bKey, "/api/v1/events", aEvent.ID},
		{b.Token, "/api/v1/api-keys", aKeyID},
	} {
		r := call(t, http.MethodGet, tc.path, tc.token, nil)
		expectStatus(t, r, http.StatusOK)
		if containsBytes(r.Body, tc.foreignID) {
			t.Errorf("GET %s leaked a foreign resource", tc.path)
		}
	}

	// The same idempotency key in two organizations creates two events.
	body := map[string]any{"event_type": "order.created", "idempotency_key": "shared-key", "data": map[string]any{}}
	ra, _ := ingest(t, aKey, body)
	rb, _ := ingest(t, bKey, body)
	expectStatus(t, ra, http.StatusAccepted)
	expectStatus(t, rb, http.StatusAccepted)

	// Audit logs are tenant-scoped too.
	r = call(t, http.MethodGet, "/api/v1/audit-logs", b.Token, nil)
	expectStatus(t, r, http.StatusOK)
	if containsBytes(r.Body, aEndpoint) || containsBytes(r.Body, aKeyID) {
		t.Fatal("B's audit log shows A's actions")
	}
}

func TestAuditTrail(t *testing.T) {
	tn := registerTenant(t, "Audit Co")
	ep := createEndpoint(t, tn.Token, "Audited", "order.*")
	_, keyID := createAPIKey(t, tn.Token, "events:write")
	expectStatus(t, call(t, http.MethodPatch, "/api/v1/endpoints/"+ep, tn.Token, map[string]any{"name": "Renamed"}), http.StatusOK)
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/api-keys/"+keyID, tn.Token, nil), http.StatusNoContent)

	r := call(t, http.MethodGet, "/api/v1/audit-logs?limit=2", tn.Token, nil)
	expectStatus(t, r, http.StatusOK)
	var page struct {
		Data []struct {
			Action    string  `json:"action"`
			ActorType string  `json:"actor_type"`
			ActorID   *string `json:"actor_id"`
			RequestID *string `json:"request_id"`
			IPAddress *string `json:"ip_address"`
		} `json:"data"`
		NextCursor *string `json:"next_cursor"`
	}
	r.decode(t, &page)
	if len(page.Data) != 2 || page.NextCursor == nil {
		t.Fatalf("page = %+v", page)
	}
	if page.Data[0].Action != "api_key.revoked" || page.Data[1].Action != "endpoint.updated" {
		t.Fatalf("newest actions = %s, %s", page.Data[0].Action, page.Data[1].Action)
	}
	e := page.Data[0]
	if e.ActorType != "user" || e.ActorID == nil || e.RequestID == nil || e.IPAddress == nil {
		t.Fatalf("audit entry missing context: %+v", e)
	}

	all := map[string]bool{}
	for cursor := ""; ; {
		path := "/api/v1/audit-logs?limit=2"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		r := call(t, http.MethodGet, path, tn.Token, nil)
		var p struct {
			Data       []struct{ Action string } `json:"data"`
			NextCursor *string                   `json:"next_cursor"`
		}
		r.decode(t, &p)
		for _, d := range p.Data {
			all[d.Action] = true
		}
		if p.NextCursor == nil {
			break
		}
		cursor = *p.NextCursor
	}
	for _, want := range []string{"organization.registered", "endpoint.created", "api_key.created", "endpoint.updated", "api_key.revoked"} {
		if !all[want] {
			t.Errorf("missing audit action %s (have %v)", want, all)
		}
	}

	// Filtering by resource.
	r = call(t, http.MethodGet, "/api/v1/audit-logs?resource_type=endpoint&resource_id="+ep, tn.Token, nil)
	var filtered struct {
		Data []struct{ Action string } `json:"data"`
	}
	r.decode(t, &filtered)
	if len(filtered.Data) != 2 {
		t.Fatalf("endpoint audit entries = %d, want 2 (created, updated)", len(filtered.Data))
	}
}

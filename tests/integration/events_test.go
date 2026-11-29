//go:build integration

package integration

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"hookflow/internal/secrets"
)

func TestEndpointValidationAndSSRF(t *testing.T) {
	tn := registerTenant(t, "SSRF Co")
	cases := map[string]string{
		"loopback":     "https://127.0.0.1/hooks",
		"localhost":    "https://localhost/hooks",
		"metadata":     "https://169.254.169.254/latest/meta-data",
		"private DNS":  "https://private.example.net/hooks",
		"ipv6 loop":    "https://[::1]/hooks",
		"plain http":   "http://inventory.example.com/hooks",
		"credentials":  "https://u:p@inventory.example.com/hooks",
		"unresolvable": "https://does-not-exist.invalid/hooks",
	}
	for name, url := range cases {
		t.Run(name, func(t *testing.T) {
			r := call(t, http.MethodPost, "/api/v1/endpoints", tn.Token, map[string]any{
				"name": "x", "url": url, "subscribed_events": []string{"order.created"},
			})
			expectStatus(t, r, http.StatusUnprocessableEntity)
			if !contains(r.errorFields(t), "url") {
				t.Fatalf("expected url field error, got %s", r.Body)
			}
		})
	}

	r := call(t, http.MethodPost, "/api/v1/endpoints", tn.Token, map[string]any{
		"name": "x", "url": "https://ok.example.com/", "subscribed_events": []string{"Order.Created", "*.created"},
	})
	expectStatus(t, r, http.StatusUnprocessableEntity)
	if n := countRows(t, `SELECT count(*) FROM webhook_endpoints WHERE organization_id = $1`, tn.OrgID); n != 0 {
		t.Fatalf("rejected endpoints were stored: %d", n)
	}
}

func TestEndpointSecretIsShownOnceAndEncryptedAtRest(t *testing.T) {
	tn := registerTenant(t, "Secret Co")
	r := call(t, http.MethodPost, "/api/v1/endpoints", tn.Token, map[string]any{
		"name": "Inventory", "url": "https://inventory.example.com/hooks",
		"subscribed_events": []string{"order.confirmed", "inventory.reserved"},
	})
	expectStatus(t, r, http.StatusCreated)
	var created struct {
		ID            string `json:"id"`
		SigningSecret string `json:"signing_secret"`
	}
	r.decode(t, &created)
	if !strings.HasPrefix(created.SigningSecret, "whsec_") {
		t.Fatalf("signing secret = %q", created.SigningSecret)
	}

	got := call(t, http.MethodGet, "/api/v1/endpoints/"+created.ID, tn.Token, nil)
	expectStatus(t, got, http.StatusOK)
	if containsBytes(got.Body, created.SigningSecret) || containsBytes(got.Body, "signing_secret") {
		t.Fatal("secret returned by GET")
	}

	var ciphertext []byte
	var version int16
	if err := env.pool.QueryRow(context.Background(),
		`SELECT signing_secret_ciphertext, signing_secret_key_version FROM webhook_endpoints WHERE id = $1`,
		created.ID).Scan(&ciphertext, &version); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ciphertext, []byte(created.SigningSecret)) {
		t.Fatal("secret stored in plaintext")
	}
	c, _ := secrets.NewCipher(testAPIConfig().Security.EncryptionKey, 1)
	id := uuid.MustParse(created.ID)
	pt, err := c.Decrypt(ciphertext, version, id[:])
	if err != nil || string(pt) != created.SigningSecret {
		t.Fatalf("decrypt = %q, %v", pt, err)
	}

	// Rotation returns a new secret.
	rot := call(t, http.MethodPost, "/api/v1/endpoints/"+created.ID+"/rotate-secret", tn.Token, nil)
	expectStatus(t, rot, http.StatusOK)
	var rotated struct {
		SigningSecret string `json:"signing_secret"`
	}
	rot.decode(t, &rotated)
	if rotated.SigningSecret == "" || rotated.SigningSecret == created.SigningSecret {
		t.Fatal("rotation did not produce a new secret")
	}
}

func TestEndpointUpdateAndSoftDelete(t *testing.T) {
	tn := registerTenant(t, "Update Co")
	id := createEndpoint(t, tn.Token, "Shipping", "shipment.*")

	r := call(t, http.MethodPatch, "/api/v1/endpoints/"+id, tn.Token, map[string]any{"rate_limit_per_second": 5, "enabled": false})
	expectStatus(t, r, http.StatusOK)
	var ep struct {
		Enabled            bool   `json:"enabled"`
		RateLimitPerSecond *int   `json:"rate_limit_per_second"`
		Name               string `json:"name"`
	}
	r.decode(t, &ep)
	if ep.Enabled || ep.RateLimitPerSecond == nil || *ep.RateLimitPerSecond != 5 || ep.Name != "Shipping" {
		t.Fatalf("after patch: %+v", ep)
	}
	// Explicit null clears the rate limit; absent fields stay unchanged.
	r = call(t, http.MethodPatch, "/api/v1/endpoints/"+id, tn.Token, `{"rate_limit_per_second": null, "enabled": true}`)
	expectStatus(t, r, http.StatusOK)
	r.decode(t, &ep)
	if ep.RateLimitPerSecond != nil || !ep.Enabled {
		t.Fatalf("after null patch: %+v", ep)
	}
	if n := countRows(t, `SELECT count(*) FROM audit_logs WHERE resource_id = $1 AND action IN ('endpoint.disabled','endpoint.enabled')`, id); n != 2 {
		t.Fatalf("enable/disable audit entries = %d, want 2", n)
	}

	// An ingested event creates a pending delivery; deleting the endpoint cancels it.
	key, _ := createAPIKey(t, tn.Token, "events:write")
	resp, ev := ingest(t, key, map[string]any{"event_type": "shipment.created", "data": map[string]any{"id": "S-1"}})
	expectStatus(t, resp, http.StatusAccepted)
	if ev.DeliveriesScheduled != 1 {
		t.Fatalf("deliveries scheduled = %d", ev.DeliveriesScheduled)
	}
	expectStatus(t, call(t, http.MethodDelete, "/api/v1/endpoints/"+id, tn.Token, nil), http.StatusNoContent)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/endpoints/"+id, tn.Token, nil), http.StatusNotFound)
	if n := countRows(t, `SELECT count(*) FROM deliveries WHERE endpoint_id = $1 AND status = 'cancelled' AND failure_reason = 'endpoint_deleted'`, id); n != 1 {
		t.Fatalf("cancelled deliveries = %d, want 1", n)
	}
	// History survives the soft delete.
	if n := countRows(t, `SELECT count(*) FROM webhook_endpoints WHERE id = $1 AND deleted_at IS NOT NULL`, id); n != 1 {
		t.Fatal("endpoint row was hard-deleted")
	}
}

func TestEventIngestionFanOut(t *testing.T) {
	tn := registerTenant(t, "FanOut Co")
	exact := createEndpoint(t, tn.Token, "Payment Analytics", "payment.completed")
	prefix := createEndpoint(t, tn.Token, "All Payments", "payment.*")
	all := createEndpoint(t, tn.Token, "Everything", "*")
	createEndpoint(t, tn.Token, "Orders Only", "order.confirmed")
	disabled := createEndpoint(t, tn.Token, "Disabled", "payment.completed")
	expectStatus(t, call(t, http.MethodPatch, "/api/v1/endpoints/"+disabled, tn.Token, map[string]any{"enabled": false}), http.StatusOK)

	key, _ := createAPIKey(t, tn.Token, "events:write", "events:read")
	resp, ev := ingest(t, key, map[string]any{
		"event_type": "payment.completed", "source": "shopsphere", "idempotency_key": "payment-1024-completed",
		"data":     map[string]any{"payment_id": "PAY-1024", "order_id": "ORD-1024", "amount": 150, "currency": "USD", "status": "completed"},
		"metadata": map[string]any{"trace_id": "abc"},
	})
	expectStatus(t, resp, http.StatusAccepted)
	if ev.DeliveriesScheduled != 3 {
		t.Fatalf("deliveries scheduled = %d, want 3", ev.DeliveriesScheduled)
	}
	if resp.Header.Get("Location") != "/api/v1/events/"+ev.ID {
		t.Fatalf("Location = %q", resp.Header.Get("Location"))
	}

	r := call(t, http.MethodGet, "/api/v1/events/"+ev.ID, key, nil)
	expectStatus(t, r, http.StatusOK)
	var detail struct {
		Data       map[string]any `json:"data"`
		Deliveries []struct {
			EndpointID string `json:"endpoint_id"`
			Status     string `json:"status"`
		} `json:"deliveries"`
	}
	r.decode(t, &detail)
	got := map[string]bool{}
	for _, d := range detail.Deliveries {
		if d.Status != "pending" {
			t.Errorf("delivery status = %s", d.Status)
		}
		got[d.EndpointID] = true
	}
	if !got[exact] || !got[prefix] || !got[all] || len(got) != 3 {
		t.Fatalf("deliveries went to %v", got)
	}
	if detail.Data["order_id"] != "ORD-1024" {
		t.Fatalf("data = %v", detail.Data)
	}
	if n := countRows(t, `SELECT count(*) FROM events WHERE id = $1 AND ingested_by_api_key_id IS NOT NULL`, ev.ID); n != 1 {
		t.Fatal("ingesting API key not recorded")
	}
}

func TestIdempotentIngestion(t *testing.T) {
	tn := registerTenant(t, "Idempotency Co")
	createEndpoint(t, tn.Token, "Orders", "order.*")
	key, _ := createAPIKey(t, tn.Token, "events:write")
	body := `{"event_type":"order.created","idempotency_key":"order-77","data":{"order_id":"ORD-77","amount":20}}`

	first := call(t, http.MethodPost, "/api/v1/events", key, body)
	expectStatus(t, first, http.StatusAccepted)
	var a ingestResponse
	first.decode(t, &a)

	// Same payload with different key order and whitespace → replay, not a new event.
	second := call(t, http.MethodPost, "/api/v1/events", key,
		`{ "data": {"amount": 20, "order_id": "ORD-77"}, "idempotency_key": "order-77", "event_type": "order.created" }`)
	expectStatus(t, second, http.StatusOK)
	var b ingestResponse
	second.decode(t, &b)
	if b.ID != a.ID || second.Header.Get("Idempotent-Replayed") != "true" || b.DeliveriesScheduled != 1 {
		t.Fatalf("replay = %+v headers=%v", b, second.Header)
	}

	// Same key, different payload → 409.
	conflict := call(t, http.MethodPost, "/api/v1/events", key,
		`{"event_type":"order.created","idempotency_key":"order-77","data":{"order_id":"ORD-77","amount":99}}`)
	expectStatus(t, conflict, http.StatusConflict)
	if conflict.errorCode(t) != "idempotency_key_reused" {
		t.Fatalf("code = %s", conflict.errorCode(t))
	}

	if n := countRows(t, `SELECT count(*) FROM events WHERE organization_id = $1`, tn.OrgID); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
	if n := countRows(t, `SELECT count(*) FROM deliveries WHERE organization_id = $1`, tn.OrgID); n != 1 {
		t.Fatalf("deliveries = %d, want 1", n)
	}
}

// TestConcurrentIdempotentIngestion fires the same request from many
// goroutines at once: exactly one event and one set of deliveries may exist.
func TestConcurrentIdempotentIngestion(t *testing.T) {
	tn := registerTenant(t, "Concurrency Co")
	createEndpoint(t, tn.Token, "A", "payment.*")
	createEndpoint(t, tn.Token, "B", "*")
	key, _ := createAPIKey(t, tn.Token, "events:write")
	body := `{"event_type":"payment.completed","idempotency_key":"pay-concurrent","data":{"amount":150}}`

	const n = 20
	var wg sync.WaitGroup
	statuses := make([]int, n)
	ids := make([]string, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := call(t, http.MethodPost, "/api/v1/events", key, body)
			statuses[i] = r.Status
			var res ingestResponse
			if r.Status < 300 {
				r.decode(t, &res)
			}
			ids[i] = res.ID
		}()
	}
	wg.Wait()

	created := 0
	for i, s := range statuses {
		switch s {
		case http.StatusAccepted:
			created++
		case http.StatusOK:
		default:
			t.Fatalf("request %d: status %d", i, s)
		}
		if ids[i] != ids[0] {
			t.Fatalf("different event ids returned: %s vs %s", ids[i], ids[0])
		}
	}
	if created != 1 {
		t.Fatalf("%d requests created an event, want exactly 1", created)
	}
	if c := countRows(t, `SELECT count(*) FROM events WHERE organization_id = $1`, tn.OrgID); c != 1 {
		t.Fatalf("events = %d", c)
	}
	if c := countRows(t, `SELECT count(*) FROM deliveries WHERE organization_id = $1`, tn.OrgID); c != 2 {
		t.Fatalf("deliveries = %d, want 2", c)
	}
}

func TestMalformedEvents(t *testing.T) {
	tn := registerTenant(t, "Malformed Co")
	key, _ := createAPIKey(t, tn.Token, "events:write")
	cases := []struct {
		name   string
		body   string
		status int
	}{
		{"broken json", `{"event_type":`, http.StatusBadRequest},
		{"unknown field", `{"event_type":"a.b","data":{},"extra":1}`, http.StatusBadRequest},
		{"bad event type", `{"event_type":"PaymentCompleted","data":{}}`, http.StatusUnprocessableEntity},
		{"data is array", `{"event_type":"a.b","data":[1,2]}`, http.StatusUnprocessableEntity},
		{"data missing", `{"event_type":"a.b"}`, http.StatusUnprocessableEntity},
		{"metadata not object", `{"event_type":"a.b","data":{},"metadata":"x"}`, http.StatusUnprocessableEntity},
		{"empty idempotency key", `{"event_type":"a.b","data":{},"idempotency_key":""}`, http.StatusUnprocessableEntity},
		{"too large", `{"event_type":"a.b","data":{"x":"` + strings.Repeat("a", 70<<10) + `"}}`, http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectStatus(t, call(t, http.MethodPost, "/api/v1/events", key, tc.body), tc.status)
		})
	}
	if n := countRows(t, `SELECT count(*) FROM events WHERE organization_id = $1`, tn.OrgID); n != 0 {
		t.Fatalf("malformed events stored: %d", n)
	}
}

func TestEventListPaginationAndFilters(t *testing.T) {
	tn := registerTenant(t, "Pagination Co")
	key, _ := createAPIKey(t, tn.Token, "events:write", "events:read")
	for i := range 5 {
		typ := "order.created"
		if i%2 == 1 {
			typ = "payment.completed"
		}
		resp, _ := ingest(t, key, map[string]any{"event_type": typ, "data": map[string]any{"n": i}})
		expectStatus(t, resp, http.StatusAccepted)
	}

	seen := map[string]bool{}
	cursor := ""
	pages := 0
	for {
		path := "/api/v1/events?limit=2"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		r := call(t, http.MethodGet, path, key, nil)
		expectStatus(t, r, http.StatusOK)
		var page struct {
			Data       []struct{ ID string } `json:"data"`
			NextCursor *string               `json:"next_cursor"`
		}
		r.decode(t, &page)
		pages++
		for _, e := range page.Data {
			if seen[e.ID] {
				t.Fatalf("event %s returned twice", e.ID)
			}
			seen[e.ID] = true
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
	}
	if len(seen) != 5 || pages != 3 {
		t.Fatalf("saw %d events in %d pages, want 5 in 3", len(seen), pages)
	}

	r := call(t, http.MethodGet, "/api/v1/events?event_type=payment.completed", key, nil)
	var filtered struct {
		Data []struct {
			EventType string `json:"event_type"`
		} `json:"data"`
	}
	r.decode(t, &filtered)
	if len(filtered.Data) != 2 {
		t.Fatalf("filtered = %d, want 2", len(filtered.Data))
	}
	expectStatus(t, call(t, http.MethodGet, "/api/v1/events?cursor=garbage", key, nil), http.StatusUnprocessableEntity)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/events?limit=1000", key, nil), http.StatusUnprocessableEntity)
	expectStatus(t, call(t, http.MethodGet, "/api/v1/events?from=yesterday", key, nil), http.StatusUnprocessableEntity)
}

func TestUUIDv7Defaults(t *testing.T) {
	var a, b uuid.UUID
	if err := env.pool.QueryRow(context.Background(), `SELECT hookflow_uuidv7(), hookflow_uuidv7()`).Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a.Version() != 7 || b.Version() != 7 || a.Variant() != uuid.RFC4122 {
		t.Fatalf("version/variant = %d/%v", a.Version(), a.Variant())
	}
	tn := registerTenant(t, "UUID Co")
	if uuid.UUID(tn.OrgID).Version() != 7 {
		t.Fatalf("organization id %s is not UUIDv7", tn.OrgID)
	}
}

// --- small helpers -------------------------------------------------------------

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func containsBytes(b []byte, s string) bool { return bytes.Contains(b, []byte(s)) }

func upper(s string) string { return strings.ToUpper(s) }

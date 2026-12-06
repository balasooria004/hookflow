//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"hookflow/internal/api"
	"hookflow/internal/config"
	"hookflow/internal/health"
	"hookflow/internal/metrics"
	"hookflow/internal/organization"
)

var (
	apiOnce    sync.Once
	apiHandler http.Handler
	apiErr     error
)

// testResolver resolves *.example.com to a public address and a few names
// to private ones, so SSRF behaviour is tested without real DNS.
type testResolver struct{}

func (testResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	switch {
	case host == "localhost":
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	case host == "private.example.net":
		return []netip.Addr{netip.MustParseAddr("10.0.0.5")}, nil
	case strings.HasSuffix(host, ".example.com"):
		return []netip.Addr{netip.MustParseAddr("93.184.215.14")}, nil
	}
	return nil, errors.New("no such host")
}

func testAPIConfig() config.Config {
	return config.Config{
		Auth: config.AuthConfig{
			JWTSecret:  []byte("integration-test-jwt-secret-0123456789"),
			JWTIssuer:  "hookflow",
			TokenTTL:   time.Hour,
			BcryptCost: 4, // bcrypt.MinCost keeps tests fast
		},
		Security: config.SecurityConfig{EncryptionKey: bytes.Repeat([]byte{42}, 32)},
		Events:   config.EventsConfig{MaxPayloadBytes: 64 << 10},
	}
}

// testAPI returns the real router wired exactly like cmd/api.
func testAPI(t *testing.T) http.Handler {
	t.Helper()
	apiOnce.Do(func() {
		logger := testLogger()
		reg := metrics.NewRegistry()
		v1, err := api.NewV1Handlers(env.pool, env.redis, testAPIConfig(), testResolver{}, logger, reg)
		if err != nil {
			apiErr = err
			return
		}
		apiHandler = api.NewRouter(api.Deps{
			Logger:      logger,
			Health:      health.NewHandler(logger, time.Second),
			Registry:    reg,
			HTTPMetrics: metrics.NewHTTPMetrics(reg),
			V1:          v1,
		})
	})
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	return apiHandler
}

type response struct {
	Status int
	Header http.Header
	Body   []byte
}

func (r response) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Fatalf("decode %s: %v", r.Body, err)
	}
}

func (r response) errorCode(t *testing.T) string {
	t.Helper()
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Details []struct {
				Field string `json:"field"`
			} `json:"details"`
		} `json:"error"`
	}
	r.decode(t, &env)
	return env.Error.Code
}

func (r response) errorFields(t *testing.T) []string {
	t.Helper()
	var env struct {
		Error struct {
			Details []struct {
				Field string `json:"field"`
			} `json:"details"`
		} `json:"error"`
	}
	r.decode(t, &env)
	var fields []string
	for _, d := range env.Error.Details {
		fields = append(fields, d.Field)
	}
	return fields
}

// call performs a request against the router. body may be nil, a string
// (sent verbatim) or any value (JSON-encoded).
func call(t *testing.T, method, path, token string, body any) response {
	t.Helper()
	return callHandler(t, testAPI(t), method, path, token, body)
}

// callHandler performs a request against a specific router instance.
func callHandler(t *testing.T, h http.Handler, method, path, token string, body any) response {
	t.Helper()
	var rdr io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		rdr = strings.NewReader(b)
	default:
		buf, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(buf)
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return response{Status: w.Code, Header: w.Header(), Body: w.Body.Bytes()}
}

func expectStatus(t *testing.T, r response, want int) {
	t.Helper()
	if r.Status != want {
		t.Fatalf("status = %d, want %d; body: %s", r.Status, want, r.Body)
	}
}

const testPassword = "correct-horse-battery"

type tenant struct {
	Token string
	OrgID uuid.UUID
	Slug  string
	Email string
}

func uniqueEmail(prefix string) string {
	return prefix + "-" + uuid.NewString()[:8] + "@example.com"
}

// registerTenant creates a fresh organization with an owner.
func registerTenant(t *testing.T, name string) tenant {
	t.Helper()
	email := uniqueEmail("owner")
	r := call(t, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"organization_name": name, "email": email, "password": testPassword, "full_name": "Owner",
	})
	expectStatus(t, r, http.StatusCreated)
	var res organization.AuthResult
	r.decode(t, &res)
	return tenant{Token: res.AccessToken, OrgID: res.Organization.ID, Slug: res.Organization.Slug, Email: email}
}

// createAPIKey creates a key with the given scopes and returns the plaintext.
func createAPIKey(t *testing.T, token string, scopes ...string) (key, id string) {
	t.Helper()
	r := call(t, http.MethodPost, "/api/v1/api-keys", token, map[string]any{"name": "test key", "scopes": scopes})
	expectStatus(t, r, http.StatusCreated)
	var res struct {
		ID  string `json:"id"`
		Key string `json:"key"`
	}
	r.decode(t, &res)
	return res.Key, res.ID
}

// createEndpoint registers an endpoint and returns its ID.
func createEndpoint(t *testing.T, token, name string, subs ...string) string {
	t.Helper()
	r := call(t, http.MethodPost, "/api/v1/endpoints", token, map[string]any{
		"name": name, "url": "https://" + strings.ToLower(strings.ReplaceAll(name, " ", "-")) + ".example.com/hooks",
		"subscribed_events": subs,
	})
	expectStatus(t, r, http.StatusCreated)
	var res struct {
		ID string `json:"id"`
	}
	r.decode(t, &res)
	return res.ID
}

type ingestResponse struct {
	ID                  string `json:"id"`
	EventType           string `json:"event_type"`
	DeliveriesScheduled int    `json:"deliveries_scheduled"`
}

func ingest(t *testing.T, token string, body map[string]any) (response, ingestResponse) {
	t.Helper()
	r := call(t, http.MethodPost, "/api/v1/events", token, body)
	var res ingestResponse
	if r.Status == http.StatusAccepted || r.Status == http.StatusOK {
		r.decode(t, &res)
	}
	return r, res
}

func countRows(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := env.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", sql, err)
	}
	return n
}

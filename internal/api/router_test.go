package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hookflow/internal/health"
	"hookflow/internal/httpx"
	"hookflow/internal/metrics"
)

func newTestRouter(t *testing.T) http.Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := metrics.NewRegistry()
	return NewRouter(Deps{
		Logger: logger,
		Health: health.NewHandler(logger, time.Second,
			health.Check{Name: "postgres", Critical: true, Run: func(context.Context) error { return nil }}),
		Registry:    reg,
		HTTPMetrics: metrics.NewHTTPMetrics(reg),
	})
}

func do(h http.Handler, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func TestOperationalEndpoints(t *testing.T) {
	h := newTestRouter(t)
	for _, path := range []string{"/health", "/ready", "/metrics"} {
		if w := do(h, http.MethodGet, path); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d", path, w.Code)
		}
	}
}

func TestResponsesCarryRequestID(t *testing.T) {
	w := do(newTestRouter(t), http.MethodGet, "/health")
	if w.Header().Get("X-Request-ID") == "" {
		t.Fatal("missing X-Request-ID header")
	}
}

func TestNotFoundAndMethodNotAllowedUseErrorEnvelope(t *testing.T) {
	h := newTestRouter(t)
	cases := []struct {
		method, path string
		status       int
		code         string
	}{
		{http.MethodGet, "/nope", http.StatusNotFound, httpx.CodeNotFound},
		{http.MethodPost, "/health", http.StatusMethodNotAllowed, httpx.CodeMethodNotAllowed},
	}
	for _, tc := range cases {
		w := do(h, tc.method, tc.path)
		var env struct {
			Error httpx.APIError `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatalf("%s %s: invalid JSON: %v", tc.method, tc.path, err)
		}
		if w.Code != tc.status || env.Error.Code != tc.code || env.Error.RequestID == "" {
			t.Errorf("%s %s: got %d %+v", tc.method, tc.path, w.Code, env.Error)
		}
	}
}

func TestMetricsTokenProtectsMetrics(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := metrics.NewRegistry()
	h := NewRouter(Deps{
		Logger: logger, Health: health.NewHandler(logger, time.Second), Registry: reg,
		HTTPMetrics: metrics.NewHTTPMetrics(reg), MetricsToken: "metrics-token-0123456789",
	})
	if w := do(h, http.MethodGet, "/metrics"); w.Code != http.StatusUnauthorized {
		t.Fatalf("GET /metrics without token = %d", w.Code)
	}
	r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	r.Header.Set("Authorization", "Bearer metrics-token-0123456789")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("GET /metrics with token = %d", w.Code)
	}
	if w := do(h, http.MethodGet, "/health"); w.Code != http.StatusOK {
		t.Fatal("health must stay public")
	}
}

func TestMetricsUseRoutePatternLabels(t *testing.T) {
	h := newTestRouter(t)
	do(h, http.MethodGet, "/health")
	do(h, http.MethodGet, "/does-not-exist-12345")

	body := do(h, http.MethodGet, "/metrics").Body.String()
	if !strings.Contains(body, `hookflow_http_requests_total{method="GET",route="/health",status="200"} 1`) {
		t.Error("missing /health request metric")
	}
	if strings.Contains(body, "does-not-exist-12345") {
		t.Error("raw unmatched path leaked into metric labels")
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Error("missing Go runtime metrics")
	}
}

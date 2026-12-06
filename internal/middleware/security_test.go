package middleware

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"hookflow/internal/reqctx"
)

func clientIPFor(t *testing.T, trusted []netip.Prefix, remote, xff string) string {
	t.Helper()
	var got string
	h := ClientIPFrom(trusted)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = reqctx.ClientIP(r.Context())
	}))
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = remote
	if xff != "" {
		r.Header.Set("X-Forwarded-For", xff)
	}
	h.ServeHTTP(httptest.NewRecorder(), r)
	return got
}

func TestClientIP(t *testing.T) {
	lb := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	cases := []struct {
		name    string
		trusted []netip.Prefix
		remote  string
		xff     string
		want    string
	}{
		{"no proxies: peer", nil, "203.0.113.7:5000", "1.2.3.4", "203.0.113.7"},
		{"untrusted peer ignores XFF", lb, "203.0.113.7:5000", "1.2.3.4", "203.0.113.7"},
		{"trusted peer: client from XFF", lb, "10.0.0.5:5000", "198.51.100.9", "198.51.100.9"},
		{"spoofed left entry ignored", lb, "10.0.0.5:5000", "6.6.6.6, 198.51.100.9", "198.51.100.9"},
		{"chain of trusted proxies", lb, "10.0.0.5:5000", "198.51.100.9, 10.0.0.9", "198.51.100.9"},
		{"trusted peer without XFF", lb, "10.0.0.5:5000", "", "10.0.0.5"},
		{"malformed XFF", lb, "10.0.0.5:5000", "garbage", "10.0.0.5"},
	}
	for _, tc := range cases {
		if got := clientIPFor(t, tc.trusted, tc.remote, tc.xff); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestSecurityHeaders(t *testing.T) {
	h := SecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/events", nil))
	for k, v := range map[string]string{
		"X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
		"Cache-Control": "no-store",
	} {
		if got := w.Header().Get(k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health", nil))
	if w.Header().Get("Cache-Control") != "" {
		t.Error("non-API paths must not get no-store")
	}
}

func TestBearerToken(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := BearerToken("s3cret-metrics-token")(ok)
	for header, want := range map[string]int{
		"": 401, "Bearer wrong": 401, "s3cret-metrics-token": 401, "Bearer s3cret-metrics-token": 200,
	} {
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("Authorization %q → %d, want %d", header, w.Code, want)
		}
	}
	w := httptest.NewRecorder()
	BearerToken("")(ok).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != 200 {
		t.Error("empty token must disable the check")
	}
}

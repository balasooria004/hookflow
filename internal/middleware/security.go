package middleware

import (
	"crypto/subtle"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/httpx"
	"hookflow/internal/ratelimit"
	"hookflow/internal/reqctx"
)

// ClientIPFrom records the client IP in the request context.
//
// By default the TCP peer address is used. When the peer is one of the
// trusted proxies (load balancers), X-Forwarded-For is walked from the right
// and the first address that is not itself a trusted proxy is taken. Taking
// the rightmost untrusted entry (not the leftmost) matters: everything left
// of the last trusted hop is client-controlled and could be spoofed to evade
// per-IP rate limits.
func ClientIPFrom(trusted []netip.Prefix) func(http.Handler) http.Handler {
	isTrusted := func(a netip.Addr) bool {
		for _, p := range trusted {
			if p.Contains(a.Unmap()) {
				return true
			}
		}
		return false
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				host = r.RemoteAddr
			}
			ip := host
			if peer, err := netip.ParseAddr(host); err == nil && len(trusted) > 0 && isTrusted(peer) {
				hops := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
				for i := len(hops) - 1; i >= 0; i-- {
					a, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
					if err != nil {
						break // malformed chain: stop at the last trustworthy point
					}
					ip = a.Unmap().String()
					if !isTrusted(a) {
						break
					}
				}
			}
			next.ServeHTTP(w, r.WithContext(reqctx.WithClientIP(r.Context(), ip)))
		})
	}
}

// SecurityHeaders sets defensive headers. The API serves only JSON, so a
// locked-down CSP and frame denial cost nothing; API responses are marked
// non-cacheable because they contain tenant data. HSTS is left to the TLS
// terminator, which knows whether the connection is actually HTTPS.
func SecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			h.Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

// BearerToken protects a handler (e.g. /metrics) with a static token. An
// empty token disables the check (local development). The comparison runs in
// constant time.
func BearerToken(token string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if token == "" {
			return next
		}
		want := []byte("Bearer " + token)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
				w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
				httpx.WriteError(w, r, http.StatusUnauthorized, httpx.CodeUnauthenticated, "metrics require a bearer token")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// IPRateLimit limits requests per client IP with a fixed window (used on
// the public authentication endpoints). Redis errors fail open: the request
// proceeds and the error is logged.
func IPRateLimit(fw *ratelimit.FixedWindow, name string, limit int, window time.Duration,
	limited prometheus.Counter, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d, err := fw.Hit(r.Context(), name+":"+reqctx.ClientIP(r.Context()), limit, window)
			if err != nil {
				logger.WarnContext(r.Context(), "rate limiter unavailable; allowing request", "limiter", name, "error", err)
			}
			if !d.Allowed {
				limited.Inc()
				httpx.SetRetryAfter(w, d.RetryAfter)
				httpx.WriteError(w, r, http.StatusTooManyRequests, httpx.CodeRateLimited, "too many requests; retry later")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

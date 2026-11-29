// Package health implements liveness and readiness endpoints.
//
//   - /health (liveness): the process is running and able to serve HTTP. It
//     never checks dependencies, so a database outage does not get every
//     replica restarted at once.
//   - /ready (readiness): the process can do useful work. Critical checks
//     (PostgreSQL, schema version) gate readiness; non-critical checks (Redis)
//     only mark the instance as degraded. During shutdown the instance reports
//     not ready so load balancers drain it.
package health

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"hookflow/internal/httpx"
)

// Check is a single dependency check.
type Check struct {
	Name     string
	Critical bool
	Run      func(ctx context.Context) error
}

// Handler serves liveness and readiness.
type Handler struct {
	logger   *slog.Logger
	checks   []Check
	timeout  time.Duration
	draining atomic.Bool
}

// NewHandler returns a Handler running checks with the given per-request timeout.
func NewHandler(logger *slog.Logger, timeout time.Duration, checks ...Check) *Handler {
	return &Handler{logger: logger, checks: checks, timeout: timeout}
}

// SetDraining makes readiness fail from now on. Called at the start of shutdown.
func (h *Handler) SetDraining() { h.draining.Store(true) }

// Status values reported by /ready.
const (
	StatusReady    = "ready"
	StatusDegraded = "degraded"
	StatusNotReady = "not_ready"
	StatusDraining = "draining"
)

// CheckResult is the per-dependency entry of the readiness response.
type CheckResult struct {
	Status    string `json:"status"` // "up" or "down"
	Critical  bool   `json:"critical"`
	LatencyMS int64  `json:"latency_ms"`
}

// ReadyResponse is the body returned by /ready.
type ReadyResponse struct {
	Status string                 `json:"status"`
	Checks map[string]CheckResult `json:"checks"`
}

// Live handles GET /health.
func (h *Handler) Live(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Ready handles GET /ready. Checks run concurrently. Error details are logged,
// not returned, because the endpoint is unauthenticated.
func (h *Handler) Ready(w http.ResponseWriter, r *http.Request) {
	if h.draining.Load() {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, ReadyResponse{Status: StatusDraining, Checks: map[string]CheckResult{}})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	results := make([]CheckResult, len(h.checks))
	var wg sync.WaitGroup
	for i, c := range h.checks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			err := c.Run(ctx)
			res := CheckResult{Status: "up", Critical: c.Critical, LatencyMS: time.Since(start).Milliseconds()}
			if err != nil {
				res.Status = "down"
				h.logger.WarnContext(ctx, "readiness check failed", "check", c.Name, "critical", c.Critical, "error", err)
			}
			results[i] = res
		}()
	}
	wg.Wait()

	resp := ReadyResponse{Status: StatusReady, Checks: make(map[string]CheckResult, len(h.checks))}
	code := http.StatusOK
	for i, c := range h.checks {
		res := results[i]
		resp.Checks[c.Name] = res
		if res.Status == "up" {
			continue
		}
		if c.Critical {
			resp.Status = StatusNotReady
			code = http.StatusServiceUnavailable
		} else if resp.Status == StatusReady {
			resp.Status = StatusDegraded
		}
	}
	httpx.WriteJSON(w, code, resp)
}

//go:build integration

package integration

import (
	"context"
	"net/http"
	"sort"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/api"
	"hookflow/internal/config"
	"hookflow/internal/health"
	"hookflow/internal/metrics"
	"hookflow/internal/retention"
	"hookflow/internal/scheduler"
)

// TestAnalyticsOverviewAndEndpoints checks that the rollup-based analytics
// match what actually happened.
func TestAnalyticsOverviewAndEndpoints(t *testing.T) {
	e := newDeliveryEnv(t)
	ok := newReceiver(t, nil)
	broken := newReceiver(t, status(http.StatusNotFound))
	flaky := newReceiver(t, func(n int, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant(1)
	okEP := e.endpoint(tn, ok.URL, nil, "order.*")
	brokenEP := e.endpoint(tn, broken.URL, nil, "order.*")
	e.endpoint(tn, flaky.URL, nil, "order.created")
	e.startEngine(engineOpts{})

	var ids []string
	for i := 0; i < 3; i++ {
		ids = append(ids, e.ingest(tn, "order.confirmed", map[string]any{"n": i}))
	}
	ids = append(ids, e.ingest(tn, "order.created", map[string]any{"n": "c"}))
	for _, id := range ids {
		e.waitForStatus(id, 15*time.Second, "delivered", "failed")
	}

	type delivery struct {
		Attempts           int64    `json:"attempts"`
		SuccessfulAttempts int64    `json:"successful_attempts"`
		FailedAttempts     int64    `json:"failed_attempts"`
		Retries            int64    `json:"retries"`
		Delivered          int64    `json:"delivered"`
		DeadLettered       int64    `json:"dead_lettered"`
		SuccessRate        *float64 `json:"success_rate"`
		P95LatencyMS       *float64 `json:"p95_latency_ms"`
		AvgLatencyMS       *float64 `json:"avg_latency_ms"`
	}
	var ov struct {
		EventsReceived int64    `json:"events_received"`
		Delivery       delivery `json:"delivery"`
		Backlog        struct {
			Due, Scheduled, InFlight int64
			OpenDeadLetters          int64 `json:"open_dead_letters"`
		} `json:"backlog"`
		Series []struct {
			Events   int64 `json:"events"`
			Attempts int64 `json:"attempts"`
		} `json:"series"`
	}
	r := e.call(http.MethodGet, "/api/v1/analytics/overview", tn.key, nil)
	expectStatus(t, r, http.StatusOK)
	r.decode(t, &ov)
	// 4 events → 3 order.confirmed × (ok, broken) + 1 order.created × (ok, broken, flaky)
	// = 9 deliveries: ok 4 delivered, broken 4 dead-lettered (404), flaky 1 delivered
	// after one retry → 10 attempts, 5 successful, 5 failed.
	d := ov.Delivery
	if ov.EventsReceived != 4 || d.Attempts != 10 || d.SuccessfulAttempts != 5 || d.FailedAttempts != 5 ||
		d.Retries != 1 || d.Delivered != 5 || d.DeadLettered != 4 {
		t.Fatalf("overview = %+v events=%d", d, ov.EventsReceived)
	}
	if d.SuccessRate == nil || *d.SuccessRate != 0.5556 || d.P95LatencyMS == nil || d.AvgLatencyMS == nil {
		t.Fatalf("rates = %+v", d)
	}
	if ov.Backlog.OpenDeadLetters != 4 || ov.Backlog.Due != 0 || ov.Backlog.InFlight != 0 {
		t.Fatalf("backlog = %+v", ov.Backlog)
	}
	if len(ov.Series) == 0 || ov.Series[len(ov.Series)-1].Events != 4 {
		t.Fatalf("series = %+v", ov.Series)
	}

	var eps struct {
		Data []struct {
			EndpointID string   `json:"endpoint_id"`
			Delivery   delivery `json:"delivery"`
		} `json:"data"`
	}
	e.call(http.MethodGet, "/api/v1/analytics/endpoints", tn.key, nil).decode(t, &eps)
	byID := map[string]delivery{}
	for _, ep := range eps.Data {
		byID[ep.EndpointID] = ep.Delivery
	}
	if len(eps.Data) != 3 || byID[okEP.ID].Delivered != 4 || *byID[okEP.ID].SuccessRate != 1 ||
		byID[brokenEP.ID].DeadLettered != 4 || *byID[brokenEP.ID].SuccessRate != 0 {
		t.Fatalf("endpoint analytics = %+v", eps.Data)
	}

	// Another tenant sees none of it.
	other := e.tenant()
	var empty struct {
		EventsReceived int64 `json:"events_received"`
		Delivery       struct {
			Attempts int64 `json:"attempts"`
		} `json:"delivery"`
	}
	e.call(http.MethodGet, "/api/v1/analytics/overview", other.key, nil).decode(t, &empty)
	if empty.EventsReceived != 0 || empty.Delivery.Attempts != 0 {
		t.Fatalf("tenant isolation broken: %+v", empty)
	}
	expectStatus(t, e.call(http.MethodGet, "/api/v1/analytics/overview?from=garbage", tn.key, nil), http.StatusUnprocessableEntity)
}

// TestEndpointRateLimitAcrossWorkers: two worker processes share one token
// bucket in Redis, so the endpoint never sees more than its limit allows.
func TestEndpointRateLimitAcrossWorkers(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, map[string]any{"rate_limit_per_second": 5}, "*")
	var ids []string
	for i := 0; i < 20; i++ {
		ids = append(ids, e.ingest(tn, "order.created", map[string]any{"n": i}))
	}
	regA, regB := prometheus.NewRegistry(), prometheus.NewRegistry()
	e.startEngine(engineOpts{workerID: "worker-a", concurrency: 10, registry: regA})
	e.startEngine(engineOpts{workerID: "worker-b", concurrency: 10, registry: regB})
	for _, id := range ids {
		e.waitForStatus(id, 30*time.Second, "delivered")
	}

	reqs := rc.received()
	if len(reqs) != 20 {
		t.Fatalf("receiver got %d requests", len(reqs))
	}
	times := make([]time.Time, len(reqs))
	for i, r := range reqs {
		times[i] = r.At
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	// Bucket capacity 5, refill 5/s: at most 5 (burst) + 5 (refill) in any 1s window.
	maxInWindow := 0
	for i := range times {
		n := 0
		for j := i; j < len(times) && times[j].Sub(times[i]) < time.Second; j++ {
			n++
		}
		maxInWindow = max(maxInWindow, n)
	}
	span := times[len(times)-1].Sub(times[0])
	t.Logf("20 deliveries at 5/s over two workers: span %s, max %d in any 1s window", span, maxInWindow)
	if maxInWindow > 10 {
		t.Fatalf("%d deliveries within one second; the limit allows at most 10", maxInWindow)
	}
	if span < 2500*time.Millisecond {
		t.Fatalf("20 deliveries took %s; at 5/s with a burst of 5 they need about 3s", span)
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE attempt_count <> 1`); n != 0 {
		t.Fatalf("%d deliveries consumed extra attempts while rate limited", n)
	}
	if v := counterValue(t, regA, "hookflow_delivery_rate_limited_total") + counterValue(t, regB, "hookflow_delivery_rate_limited_total"); v == 0 {
		t.Fatal("rate limiting was never applied")
	}
}

// TestAuthRateLimitsAndLockout uses its own router with low limits.
func TestAuthRateLimitsAndLockout(t *testing.T) {
	ctx := context.Background()
	if keys, _ := env.redis.Keys(ctx, "hookflow:auth:*").Result(); len(keys) > 0 {
		env.redis.Del(ctx, keys...)
	}
	cfg := testAPIConfig()
	cfg.Auth.RateLimit = config.AuthRateLimit{
		Enabled: true, LoginPerIP: 8, LoginWindow: time.Minute, RegisterPerIP: 2, RegisterWindow: time.Minute,
		FailedLoginsPerEmail: 3, FailedLoginWindow: time.Minute,
	}
	logger := testLogger()
	reg := metrics.NewRegistry()
	v1, err := api.NewV1Handlers(env.pool, env.redis, cfg, testResolver{}, logger, reg)
	if err != nil {
		t.Fatal(err)
	}
	h := api.NewRouter(api.Deps{Logger: logger, Health: health.NewHandler(logger, time.Second), Registry: reg,
		HTTPMetrics: metrics.NewHTTPMetrics(reg), V1: v1})
	call := func(path string, body map[string]any) response {
		return callHandler(t, h, http.MethodPost, path, "", body)
	}

	// Registration: 2 per IP per minute.
	email := uniqueEmail("limited")
	expectStatus(t, call("/api/v1/auth/register", map[string]any{"organization_name": "L1", "email": email, "password": testPassword}), http.StatusCreated)
	expectStatus(t, call("/api/v1/auth/register", map[string]any{"organization_name": "L2", "email": uniqueEmail("l"), "password": testPassword}), http.StatusCreated)
	r := call("/api/v1/auth/register", map[string]any{"organization_name": "L3", "email": uniqueEmail("l"), "password": testPassword})
	expectStatus(t, r, http.StatusTooManyRequests)
	if r.Header.Get("Retry-After") == "" || r.errorCode(t) != "rate_limited" {
		t.Fatalf("429 without Retry-After or code: %v %s", r.Header, r.Body)
	}

	// Account lockout: 3 failed logins, then even the right password is refused.
	for i := 0; i < 3; i++ {
		expectStatus(t, call("/api/v1/auth/login", map[string]any{"email": email, "password": "wrong-password-1"}), http.StatusUnauthorized)
	}
	r = call("/api/v1/auth/login", map[string]any{"email": email, "password": testPassword})
	expectStatus(t, r, http.StatusTooManyRequests)
	// Unknown emails are locked the same way, so lockouts do not reveal accounts.
	ghost := uniqueEmail("ghost")
	for i := 0; i < 3; i++ {
		expectStatus(t, call("/api/v1/auth/login", map[string]any{"email": ghost, "password": "x-password-1"}), http.StatusUnauthorized)
	}
	expectStatus(t, call("/api/v1/auth/login", map[string]any{"email": ghost, "password": "x-password-1"}), http.StatusTooManyRequests)

	// Per-IP login limit (8 per minute): this was the 9th login from this IP.
	r = call("/api/v1/auth/login", map[string]any{"email": uniqueEmail("x"), "password": "x-password-1"})
	expectStatus(t, r, http.StatusTooManyRequests)
	if v := counterValue(t, reg, "hookflow_auth_rate_limited_total"); v < 2 {
		t.Fatalf("auth rate-limit metric = %.0f", v)
	}
}

func TestSecurityHeadersOnAPIResponses(t *testing.T) {
	tn := registerTenant(t, "Headers Co")
	r := call(t, http.MethodGet, "/api/v1/endpoints", tn.Token, nil)
	expectStatus(t, r, http.StatusOK)
	for k, v := range map[string]string{"X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Cache-Control": "no-store"} {
		if r.Header.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, r.Header.Get(k), v)
		}
	}
}

func TestRetentionDeletesExpiredData(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	ctx := context.Background()
	expectStatus(t, e.call(http.MethodPatch, "/api/v1/organizations/me", tn.token, map[string]any{"event_retention_days": 1}), http.StatusOK)

	expired := e.ingest(tn, "order.created", map[string]any{"n": "expired"})
	activeOld := e.ingest(tn, "order.created", map[string]any{"n": "old-but-active"})
	recent := e.ingest(tn, "order.created", map[string]any{"n": "recent"})
	exec := func(sql string, args ...any) {
		if _, err := e.pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE deliveries SET status = 'delivered', completed_at = now() WHERE event_id = $1`, expired)
	exec(`UPDATE events SET created_at = now() - interval '3 days' WHERE id IN ($1, $2)`, expired, activeOld)
	exec(`INSERT INTO audit_logs (organization_id, actor_type, action, resource_type, created_at)
	      VALUES ($1, 'system', 'old.action', 'test', now() - interval '400 days')`, tn.orgID)
	exec(`INSERT INTO event_stats_hourly (organization_id, bucket_start, shard, events)
	      VALUES ($1, date_trunc('hour', now() - interval '500 days'), 0, 1)`, tn.orgID)

	r := retention.NewRunner(e.pool, retention.Config{AuditRetentionDays: 365, StatsRetentionDays: 400, BatchSize: 1},
		prometheus.NewRegistry(), testLogger())

	// While another worker holds the lock, the pass is skipped.
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, int64(0x486f6f6b466c6f77)); err != nil {
		t.Fatal(err)
	}
	if res, err := r.RunOnce(ctx); err != nil || !res.Skipped {
		t.Fatalf("expected a skipped pass while locked: %+v %v", res, err)
	}
	_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, int64(0x486f6f6b466c6f77))
	conn.Release()

	res, err := r.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Events != 1 || res.AuditLogs != 1 || res.Stats != 1 {
		t.Fatalf("deleted = %+v, want 1 event, 1 audit log, 1 stats row", res)
	}
	if n := e.count(`SELECT count(*) FROM events WHERE id = $1`, expired); n != 0 {
		t.Fatal("expired event kept")
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE event_id = $1`, expired); n != 0 {
		t.Fatal("deliveries of the deleted event kept (cascade)")
	}
	if n := e.count(`SELECT count(*) FROM events WHERE id IN ($1, $2)`, activeOld, recent); n != 2 {
		t.Fatal("retention deleted an event with an active delivery or a recent event")
	}
}

func TestQueueSamplerReportsBacklog(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	e.ingest(tn, "order.created", map[string]any{"n": 1})
	e.ingest(tn, "order.created", map[string]any{"n": 2})
	reg := prometheus.NewRegistry()
	s := scheduler.NewQueueSampler(e.pool, time.Minute, reg, testLogger())
	if err := s.SampleOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mfs, _ := reg.Gather()
	var due float64
	for _, mf := range mfs {
		if mf.GetName() == "hookflow_queue_deliveries" {
			for _, m := range mf.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "state" && l.GetValue() == "due" {
						due = m.GetGauge().GetValue()
					}
				}
			}
		}
	}
	if due != 2 {
		t.Fatalf("queue due gauge = %.0f, want 2", due)
	}
}

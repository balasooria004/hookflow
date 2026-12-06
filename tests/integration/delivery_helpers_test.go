//go:build integration

package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"hookflow/internal/api"
	"hookflow/internal/config"
	"hookflow/internal/database"
	"hookflow/internal/engine"
	"hookflow/internal/health"
	"hookflow/internal/metrics"
	"hookflow/internal/organization"
)

// loopback lets test receivers (httptest servers on 127.0.0.1) be used as
// webhook destinations, which the production policy forbids.
var loopback = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}

// deliveryEnv is an isolated environment per test: its own database (so no
// deliveries from other tests are picked up) and its own Redis stream.
type deliveryEnv struct {
	t      *testing.T
	pool   *pgxpool.Pool
	api    http.Handler
	stream string
}

func newDeliveryEnv(t *testing.T) *deliveryEnv {
	t.Helper()
	name := "dlv_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	url := createDatabase(t, name)
	if err := migrateUp(url); err != nil {
		t.Fatal(err)
	}
	pool, err := database.NewPool(context.Background(), testPostgresConfig(url), "delivery-test", testLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	cfg := testAPIConfig()
	cfg.Security.AllowInsecureHTTP = true
	cfg.Security.AllowedDestinationCIDRs = loopback
	logger := testLogger()
	reg := metrics.NewRegistry()
	v1, err := api.NewV1Handlers(pool, env.redis, cfg, testResolver{}, logger, reg)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(api.Deps{
		Logger: logger, Health: health.NewHandler(logger, time.Second),
		Registry: reg, HTTPMetrics: metrics.NewHTTPMetrics(reg), V1: v1,
	})
	return &deliveryEnv{t: t, pool: pool, api: router, stream: "hookflow:test:" + uuid.NewString()}
}

type engineOpts struct {
	workerID        string
	concurrency     int
	deliveryTimeout time.Duration
	redispatch      time.Duration
	strictNetwork   bool // production SSRF policy: no loopback
	registry        *prometheus.Registry
	// Phase 4 knobs (zero values use fast test defaults).
	leaseDuration   time.Duration
	reaperInterval  time.Duration
	reclaimMinIdle  time.Duration
	shutdownTimeout time.Duration
	redis           *redis.Client // defaults to the shared test Redis
}

// startEngine runs a delivery engine and returns a function that stops it
// (gracefully) and waits for it to exit.
func (e *deliveryEnv) startEngine(o engineOpts) (stop func()) {
	e.t.Helper()
	if o.workerID == "" {
		o.workerID = "worker-" + uuid.NewString()[:6]
	}
	if o.concurrency == 0 {
		o.concurrency = 8
	}
	if o.deliveryTimeout == 0 {
		o.deliveryTimeout = 3 * time.Second
	}
	if o.redispatch == 0 {
		o.redispatch = 3 * time.Second
	}
	if o.registry == nil {
		o.registry = prometheus.NewRegistry()
	}
	if o.leaseDuration == 0 {
		o.leaseDuration = o.deliveryTimeout + 20*time.Second
	}
	if o.reaperInterval == 0 {
		o.reaperInterval = 200 * time.Millisecond
	}
	if o.reclaimMinIdle == 0 {
		o.reclaimMinIdle = o.leaseDuration + time.Minute
	}
	if o.shutdownTimeout == 0 {
		o.shutdownTimeout = 10 * time.Second
	}
	if o.redis == nil {
		o.redis = env.redis
	}
	sec := config.SecurityConfig{EncryptionKey: testAPIConfig().Security.EncryptionKey, AllowInsecureHTTP: true}
	if !o.strictNetwork {
		sec.AllowedDestinationCIDRs = loopback
	}
	eng, err := engine.New(engine.Deps{
		DB:    e.pool,
		Redis: o.redis,
		Worker: config.WorkerConfig{
			ID: o.workerID, Concurrency: o.concurrency, DeliveryTimeout: o.deliveryTimeout,
			LeaseDuration: o.leaseDuration, RelayPollInterval: 50 * time.Millisecond,
			RelayBatchSize: 100, RedispatchAfter: o.redispatch,
			StreamName: e.stream, StreamGroup: "workers", StreamMaxLen: 100000,
			ReaperInterval: o.reaperInterval, ReclaimMinIdle: o.reclaimMinIdle,
			ReplayPollInterval: 100 * time.Millisecond,
		},
		Security:        sec,
		ShutdownTimeout: o.shutdownTimeout,
		Registerer:      o.registry,
		Logger:          testLogger(),
	})
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx) }()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					e.t.Errorf("engine exited with error: %v", err)
				}
			case <-time.After(20 * time.Second):
				e.t.Error("engine did not stop within 20s")
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

func (e *deliveryEnv) call(method, path, token string, body any) response {
	e.t.Helper()
	return callHandler(e.t, e.api, method, path, token, body)
}

type tenantEnv struct {
	token string
	key   string
	orgID uuid.UUID
}

// tenant registers an organization and creates an API key for ingestion.
func (e *deliveryEnv) tenant(retrySchedule ...int) tenantEnv {
	e.t.Helper()
	r := e.call(http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"organization_name": "Delivery Co", "email": uniqueEmail("dlv"), "password": testPassword,
	})
	expectStatus(e.t, r, http.StatusCreated)
	var res organization.AuthResult
	r.decode(e.t, &res)
	if retrySchedule != nil {
		expectStatus(e.t, e.call(http.MethodPatch, "/api/v1/organizations/me", res.AccessToken,
			map[string]any{"retry_schedule_seconds": retrySchedule}), http.StatusOK)
	}
	kr := e.call(http.MethodPost, "/api/v1/api-keys", res.AccessToken,
		map[string]any{"name": "ingest", "scopes": []string{"events:write", "events:read", "deliveries:read"}})
	expectStatus(e.t, kr, http.StatusCreated)
	var key struct {
		Key string `json:"key"`
	}
	kr.decode(e.t, &key)
	return tenantEnv{token: res.AccessToken, key: key.Key, orgID: res.Organization.ID}
}

type endpointInfo struct {
	ID     string `json:"id"`
	Secret string `json:"signing_secret"`
}

func (e *deliveryEnv) endpoint(tn tenantEnv, url string, extra map[string]any, subs ...string) endpointInfo {
	e.t.Helper()
	body := map[string]any{"name": "Receiver", "url": url, "subscribed_events": subs}
	for k, v := range extra {
		body[k] = v
	}
	r := e.call(http.MethodPost, "/api/v1/endpoints", tn.token, body)
	expectStatus(e.t, r, http.StatusCreated)
	var ep endpointInfo
	r.decode(e.t, &ep)
	return ep
}

func (e *deliveryEnv) ingest(tn tenantEnv, eventType string, data map[string]any) string {
	e.t.Helper()
	r := e.call(http.MethodPost, "/api/v1/events", tn.key, map[string]any{"event_type": eventType, "data": data})
	expectStatus(e.t, r, http.StatusAccepted)
	var res struct {
		ID string `json:"id"`
	}
	r.decode(e.t, &res)
	return res.ID
}

type deliveryRow struct {
	ID             uuid.UUID
	Status         string
	AttemptCount   int
	FailureReason  *string
	LastStatusCode *int
	LastError      *string
}

func (e *deliveryEnv) deliveriesFor(eventID string) []deliveryRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `
		SELECT id, status, attempt_count, failure_reason, last_status_code, last_error
		  FROM deliveries WHERE event_id = $1 ORDER BY created_at, id`, eventID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []deliveryRow
	for rows.Next() {
		var d deliveryRow
		if err := rows.Scan(&d.ID, &d.Status, &d.AttemptCount, &d.FailureReason, &d.LastStatusCode, &d.LastError); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, d)
	}
	return out
}

// waitForStatus polls until every delivery of the event has one of the statuses.
func (e *deliveryEnv) waitForStatus(eventID string, timeout time.Duration, statuses ...string) []deliveryRow {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ds := e.deliveriesFor(eventID)
		ok := len(ds) > 0
		for _, d := range ds {
			if !containsStr(statuses, d.Status) {
				ok = false
			}
		}
		if ok {
			return ds
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("deliveries of %s did not reach %v within %s: %+v", eventID, statuses, timeout, ds)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *deliveryEnv) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// receiver is a configurable fake webhook destination.
type receiver struct {
	*httptest.Server
	mu          sync.Mutex
	requests    []receivedRequest
	inflight    atomic.Int32
	maxInflight atomic.Int32
	started     chan struct{}
	startOnce   sync.Once
	// respond decides the reply to the n-th request (1-based).
	respond func(n int, w http.ResponseWriter)
}

type receivedRequest struct {
	Header http.Header
	Body   []byte
	At     time.Time
}

func newReceiver(t *testing.T, respond func(n int, w http.ResponseWriter)) *receiver {
	rc := &receiver{started: make(chan struct{}), respond: respond}
	rc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := rc.inflight.Add(1)
		defer rc.inflight.Add(-1)
		for {
			m := rc.maxInflight.Load()
			if n <= m || rc.maxInflight.CompareAndSwap(m, n) {
				break
			}
		}
		body, _ := io.ReadAll(r.Body)
		rc.mu.Lock()
		rc.requests = append(rc.requests, receivedRequest{Header: r.Header.Clone(), Body: body, At: time.Now()})
		idx := len(rc.requests)
		rc.mu.Unlock()
		rc.startOnce.Do(func() { close(rc.started) })
		if rc.respond != nil {
			rc.respond(idx, w)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(rc.Close)
	return rc
}

func (rc *receiver) received() []receivedRequest {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return append([]receivedRequest(nil), rc.requests...)
}

func status(code int) func(int, http.ResponseWriter) {
	return func(_ int, w http.ResponseWriter) { w.WriteHeader(code) }
}

func containsStr(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/redis/go-redis/v9"

	"hookflow/internal/delivery"
	"hookflow/internal/retry"
	"hookflow/internal/scheduler"
	"hookflow/pkg/webhook"
)

// TestDeliveryEndToEnd: an ingested event reaches the receiver, signed and
// with the documented headers; the delivery, its attempt and the endpoint
// health are recorded and visible through the API.
func TestDeliveryEndToEnd(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	ep := e.endpoint(tn, rc.URL+"/hooks", nil, "payment.*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "payment.completed", map[string]any{"payment_id": "PAY-1024", "amount": 150})
	ds := e.waitForStatus(eventID, 10*time.Second, "delivered")

	reqs := rc.received()
	if len(reqs) != 1 {
		t.Fatalf("receiver got %d requests, want 1", len(reqs))
	}
	r := reqs[0]
	if err := webhook.Verify(ep.Secret, r.Header.Get(webhook.HeaderSignature), r.Body, webhook.DefaultTolerance, time.Now()); err != nil {
		t.Fatalf("signature does not verify with the endpoint secret: %v", err)
	}
	if r.Header.Get(webhook.HeaderEventID) != eventID || r.Header.Get(webhook.HeaderDeliveryID) != ds[0].ID.String() ||
		r.Header.Get(webhook.HeaderAttempt) != "1" || r.Header.Get(webhook.HeaderEventType) != "payment.completed" {
		t.Fatalf("unexpected headers: %v", r.Header)
	}
	var payload delivery.Payload
	if err := json.Unmarshal(r.Body, &payload); err != nil || payload.ID.String() != eventID {
		t.Fatalf("payload = %s", r.Body)
	}

	// The delivery and its attempt history are visible through the API.
	res := e.call(http.MethodGet, "/api/v1/deliveries/"+ds[0].ID.String(), tn.key, nil)
	expectStatus(t, res, http.StatusOK)
	var detail struct {
		Status   string `json:"status"`
		Attempts []struct {
			AttemptNumber  int               `json:"attempt_number"`
			Outcome        string            `json:"outcome"`
			ResponseStatus int               `json:"response_status"`
			DurationMS     *int              `json:"duration_ms"`
			WorkerID       string            `json:"worker_id"`
			RequestHeaders map[string]string `json:"request_headers"`
		} `json:"attempts"`
	}
	res.decode(t, &detail)
	if detail.Status != "delivered" || len(detail.Attempts) != 1 {
		t.Fatalf("detail = %+v", detail)
	}
	a := detail.Attempts[0]
	if a.Outcome != "success" || a.ResponseStatus != 200 || a.DurationMS == nil || !strings.HasPrefix(a.WorkerID, "worker-") {
		t.Fatalf("attempt = %+v", a)
	}
	if a.RequestHeaders[http.CanonicalHeaderKey(webhook.HeaderSignature)] == "" {
		t.Fatal("attempt does not record the request headers")
	}
	if strings.Contains(string(res.Body), ep.Secret) {
		t.Fatal("signing secret leaked into the attempt record")
	}

	var health struct {
		Health struct {
			ConsecutiveFailures int        `json:"consecutive_failures"`
			LastSuccessAt       *time.Time `json:"last_success_at"`
		} `json:"health"`
	}
	e.call(http.MethodGet, "/api/v1/endpoints/"+ep.ID, tn.token, nil).decode(t, &health)
	if health.Health.LastSuccessAt == nil || health.Health.ConsecutiveFailures != 0 {
		t.Fatalf("endpoint health = %+v", health.Health)
	}
}

func TestFanOutDeliversToEachEndpointExactlyOnce(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	receivers := []*receiver{newReceiver(t, nil), newReceiver(t, nil), newReceiver(t, nil)}
	for _, rc := range receivers {
		e.endpoint(tn, rc.URL, nil, "order.*")
	}
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.confirmed", map[string]any{"order_id": "ORD-1024"})
	e.waitForStatus(eventID, 10*time.Second, "delivered")
	time.Sleep(500 * time.Millisecond) // give any duplicate a chance to show up
	for i, rc := range receivers {
		if n := len(rc.received()); n != 1 {
			t.Errorf("receiver %d got %d requests, want 1", i, n)
		}
	}
}

// TestFailedDeliveryIsRetriedThenSucceeds: an HTTP 500 schedules a retry,
// which is persisted and executed after the organization's delay.
func TestFailedDeliveryIsRetriedThenSucceeds(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, func(n int, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("inventory database unavailable"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant(1, 1) // retry after 1s
	ep := e.endpoint(tn, rc.URL, nil, "inventory.reserved")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "inventory.reserved", map[string]any{"sku": "SKU-1"})
	ds := e.waitForStatus(eventID, 15*time.Second, "delivered")
	if ds[0].AttemptCount != 2 {
		t.Fatalf("attempt_count = %d, want 2", ds[0].AttemptCount)
	}
	reqs := rc.received()
	if len(reqs) != 2 || reqs[0].Header.Get(webhook.HeaderAttempt) != "1" || reqs[1].Header.Get(webhook.HeaderAttempt) != "2" {
		t.Fatalf("receiver requests = %d", len(reqs))
	}
	if reqs[0].Header.Get(webhook.HeaderDeliveryID) != reqs[1].Header.Get(webhook.HeaderDeliveryID) ||
		reqs[0].Header.Get(webhook.HeaderEventID) != eventID {
		t.Fatal("retries must carry the same delivery and event ids")
	}

	var outcomes []string
	var firstBody string
	rows, _ := e.pool.Query(context.Background(),
		`SELECT outcome, coalesce(response_body, '') FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number`, ds[0].ID)
	for rows.Next() {
		var o, b string
		_ = rows.Scan(&o, &b)
		outcomes = append(outcomes, o)
		if firstBody == "" {
			firstBody = b
		}
	}
	rows.Close()
	if strings.Join(outcomes, ",") != "retryable_failure,success" || firstBody != "inventory database unavailable" {
		t.Fatalf("attempt history = %v, first body %q", outcomes, firstBody)
	}
	if n := e.count(`SELECT consecutive_failures FROM webhook_endpoints WHERE id = $1`, ep.ID); n != 0 {
		t.Fatalf("consecutive_failures = %d after recovery", n)
	}
}

func TestPermanentFailureIsNotRetried(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, status(http.StatusNotFound))
	tn := e.tenant(1, 1)
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.cancelled", map[string]any{"order_id": "ORD-9"})
	ds := e.waitForStatus(eventID, 10*time.Second, "failed")
	time.Sleep(1500 * time.Millisecond) // longer than the retry delay
	d := e.deliveriesFor(eventID)[0]
	if d.AttemptCount != 1 || d.FailureReason == nil || *d.FailureReason != retry.ReasonNonRetryableStatus ||
		d.LastStatusCode == nil || *d.LastStatusCode != 404 {
		t.Fatalf("delivery = %+v (first seen %+v)", d, ds[0])
	}
	if n := len(rc.received()); n != 1 {
		t.Fatalf("receiver got %d requests, want 1", n)
	}
}

func TestMaxAttemptsMovesDeliveryToFailed(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, status(http.StatusServiceUnavailable))
	tn := e.tenant(1) // one retry → two attempts in total
	ep := e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "shipment.created", map[string]any{"id": "S-1"})
	ds := e.waitForStatus(eventID, 15*time.Second, "failed")
	if ds[0].AttemptCount != 2 || *ds[0].FailureReason != retry.ReasonMaxAttemptsExceeded {
		t.Fatalf("delivery = %+v", ds[0])
	}
	if n := len(rc.received()); n != 2 {
		t.Fatalf("receiver got %d requests, want 2", n)
	}
	if n := e.count(`SELECT consecutive_failures FROM webhook_endpoints WHERE id = $1`, ep.ID); n != 2 {
		t.Fatalf("consecutive_failures = %d, want 2", n)
	}
}

func TestDeliveryTimeoutIsRetryable(t *testing.T) {
	e := newDeliveryEnv(t)
	release := make(chan struct{})
	rc := newReceiver(t, func(_ int, w http.ResponseWriter) { <-release })
	defer close(release)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{deliveryTimeout: 300 * time.Millisecond})

	eventID := e.ingest(tn, "payment.failed", map[string]any{"id": "PAY-2"})
	ds := e.waitForStatus(eventID, 10*time.Second, "retry_scheduled")
	d := ds[0]
	if d.LastStatusCode != nil || d.LastError == nil || !strings.Contains(*d.LastError, "timed out") {
		t.Fatalf("delivery = %+v (last_error %v)", d, d.LastError)
	}
}

// TestSSRFCheckedAtConnectTime simulates DNS rebinding: the URL passed
// registration (the API allows loopback in this test), but the worker runs
// with the production policy and refuses to connect to 127.0.0.1.
func TestSSRFCheckedAtConnectTime(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant(1, 1)
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{strictNetwork: true})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	ds := e.waitForStatus(eventID, 10*time.Second, "failed")
	if *ds[0].FailureReason != retry.ReasonDestinationBlocked {
		t.Fatalf("failure_reason = %v", *ds[0].FailureReason)
	}
	if n := len(rc.received()); n != 0 {
		t.Fatalf("blocked destination received %d requests", n)
	}
}

func TestRedirectsAreNotFollowed(t *testing.T) {
	e := newDeliveryEnv(t)
	target := newReceiver(t, nil)
	redirector := newReceiver(t, func(_ int, w http.ResponseWriter) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusFound)
	})
	tn := e.tenant()
	e.endpoint(tn, redirector.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	ds := e.waitForStatus(eventID, 10*time.Second, "failed")
	if *ds[0].LastStatusCode != 302 || len(target.received()) != 0 {
		t.Fatalf("delivery = %+v, target hits = %d", ds[0], len(target.received()))
	}
}

func TestDisablingEndpointCancelsPendingDeliveries(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	ep := e.endpoint(tn, rc.URL, nil, "*")

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1}) // engine not running yet
	expectStatus(t, e.call(http.MethodPatch, "/api/v1/endpoints/"+ep.ID, tn.token, map[string]any{"enabled": false}), http.StatusOK)
	d := e.deliveriesFor(eventID)[0]
	if d.Status != "cancelled" || *d.FailureReason != delivery.ReasonEndpointDisabled {
		t.Fatalf("delivery = %+v", d)
	}

	e.startEngine(engineOpts{})
	time.Sleep(time.Second)
	if n := len(rc.received()); n != 0 {
		t.Fatalf("disabled endpoint received %d requests", n)
	}
}

// TestClaimIsAtomic: 50 workers race to claim the same delivery; exactly one wins.
func TestClaimIsAtomic(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID
	store := delivery.NewStore(e.pool)

	var wins, conflicts atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, err := store.Claim(context.Background(), id, "racer", time.Minute)
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, delivery.ErrNotClaimable):
				conflicts.Add(1)
			default:
				t.Errorf("claim: %v", err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != 49 {
		t.Fatalf("wins=%d conflicts=%d, want 1/49", wins.Load(), conflicts.Load())
	}
	if n := e.count(`SELECT attempt_count FROM deliveries WHERE id = $1`, id); n != 1 {
		t.Fatalf("attempt_count = %d, want 1", n)
	}
}

// TestStaleWorkerIsFenced: a worker whose lease was taken over cannot record
// its result.
func TestStaleWorkerIsFenced(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID
	store := delivery.NewStore(e.pool)

	job, err := store.Claim(context.Background(), id, "stale-worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// Another worker takes over (what the Phase 4 lease reaper + reclaim does).
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE deliveries SET lease_owner = 'new-worker', lease_token = gen_random_uuid() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	err = store.Complete(context.Background(), job, delivery.AttemptRecord{
		Outcome: retry.Success, RequestURL: job.URL, ResponseStatus: 200, StartedAt: time.Now(),
	}, retry.Decision{Status: retry.StatusDelivered})
	if !errors.Is(err, delivery.ErrLeaseLost) {
		t.Fatalf("Complete = %v, want ErrLeaseLost", err)
	}
	if n := e.count(`SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1`, id); n != 0 {
		t.Fatal("stale worker recorded an attempt")
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE id = $1 AND status = 'processing' AND lease_owner = 'new-worker'`, id); n != 1 {
		t.Fatal("stale worker overwrote the delivery state")
	}
}

// TestConcurrentWorkersNeverDoubleDeliver runs three engines (three worker
// processes sharing one stream and consumer group) over 300 deliveries with
// a short re-dispatch interval, which produces duplicate stream messages.
// Every delivery must reach the receiver exactly once.
func TestConcurrentWorkersNeverDoubleDeliver(t *testing.T) {
	e := newDeliveryEnv(t)
	var mu sync.Mutex
	perDelivery := map[string]int{}
	rc := newReceiver(t, func(n int, w http.ResponseWriter) {
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant()
	e.endpoint(tn, rc.URL+"/a", nil, "order.*")
	e.endpoint(tn, rc.URL+"/b", nil, "order.*")

	const events = 150
	for i := 0; i < events; i++ {
		e.ingest(tn, "order.created", map[string]any{"n": i})
	}

	// Publish every delivery twice more before the engines start, simulating
	// duplicate messages (redelivery after a lost ack, relay re-dispatch).
	// Together with the relay's own message, each delivery is in the stream
	// three times.
	var ids []string
	rows, err := e.pool.Query(context.Background(), `SELECT id::text FROM deliveries`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	for i := 0; i < 2; i++ {
		for _, id := range ids {
			if err := env.redis.XAdd(context.Background(), &redis.XAddArgs{
				Stream: e.stream, Values: map[string]any{scheduler.MessageField: id},
			}).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}

	regs := []*prometheus.Registry{prometheus.NewRegistry(), prometheus.NewRegistry(), prometheus.NewRegistry()}
	for i, reg := range regs {
		e.startEngine(engineOpts{workerID: "worker-" + string(rune('a'+i)), concurrency: 6,
			redispatch: time.Second, registry: reg})
	}

	deadline := time.Now().Add(60 * time.Second)
	for e.count(`SELECT count(*) FROM deliveries WHERE status = 'delivered'`) < 2*events {
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d delivered", e.count(`SELECT count(*) FROM deliveries WHERE status = 'delivered'`), 2*events)
		}
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(time.Second)

	for _, r := range rc.received() {
		mu.Lock()
		perDelivery[r.Header.Get(webhook.HeaderDeliveryID)]++
		mu.Unlock()
	}
	if len(perDelivery) != 2*events {
		t.Fatalf("receiver saw %d distinct deliveries, want %d", len(perDelivery), 2*events)
	}
	for id, n := range perDelivery {
		if n != 1 {
			t.Fatalf("delivery %s received %d times", id, n)
		}
	}
	if n := e.count(`SELECT count(*) FROM delivery_attempts`); n != 2*events {
		t.Fatalf("attempt rows = %d, want %d", n, 2*events)
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE attempt_count <> 1`); n != 0 {
		t.Fatalf("%d deliveries have attempt_count != 1", n)
	}
	// Every stream message must end in exactly one claim decision: the first
	// message per delivery wins the claim, every other copy is rejected. The
	// relay may publish fewer copies than deliveries (workers can claim a
	// delivery from a pre-seeded duplicate before the relay reaches it) or more
	// (re-dispatch), so the exact expectation is
	//     rejected duplicates = messages in the stream - successful claims.
	conflicts := func() float64 {
		var sum float64
		for _, reg := range regs {
			sum += counterValue(t, reg, "hookflow_delivery_claim_conflicts_total")
		}
		return sum
	}
	ctx := context.Background()
	drained := func() (bool, int64) {
		length, _ := env.redis.XLen(ctx, e.stream).Result()
		groups, err := env.redis.XInfoGroups(ctx, e.stream).Result()
		if err != nil || len(groups) != 1 {
			return false, length
		}
		g := groups[0]
		return g.Lag == 0 && g.Pending == 0 && int64(conflicts()) == length-int64(2*events), length
	}
	var length int64
	ok := false
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if ok, length = drained(); ok {
			break
		}
	}
	t.Logf("stream messages=%d, successful claims=%d, duplicates rejected by the atomic claim=%.0f",
		length, 2*events, conflicts())
	if !ok {
		groups, _ := env.redis.XInfoGroups(ctx, e.stream).Result()
		t.Fatalf("stream not fully processed: length=%d conflicts=%.0f groups=%+v", length, conflicts(), groups)
	}
	if length < int64(2*len(ids)) {
		t.Fatalf("stream has %d messages, expected at least the %d pre-seeded duplicates", length, 2*len(ids))
	}
	// Re-check after all duplicates were processed: still exactly one request each.
	if got := len(rc.received()); got != 2*events {
		t.Fatalf("receiver got %d requests after duplicates were processed, want %d", got, 2*events)
	}
}

// TestPerEndpointConcurrencyCap: a slow endpoint limited to 2 concurrent
// deliveries never sees more, and deferrals do not consume attempts.
func TestPerEndpointConcurrencyCap(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant()
	e.endpoint(tn, rc.URL, map[string]any{"max_concurrency": 2}, "*")
	var ids []string
	for i := 0; i < 8; i++ {
		ids = append(ids, e.ingest(tn, "order.created", map[string]any{"n": i}))
	}
	e.startEngine(engineOpts{concurrency: 8})

	for _, id := range ids {
		e.waitForStatus(id, 30*time.Second, "delivered")
	}
	if m := rc.maxInflight.Load(); m > 2 {
		t.Fatalf("receiver saw %d concurrent requests, cap is 2", m)
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE attempt_count <> 1`); n != 0 {
		t.Fatalf("%d deliveries consumed extra attempts while deferred", n)
	}
}

// TestGracefulShutdownCompletesInFlightDelivery: stopping the engine while a
// request is in flight waits for it and records the result.
func TestGracefulShutdownCompletesInFlightDelivery(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter) {
		time.Sleep(time.Second)
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	stop := e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	select {
	case <-rc.started:
	case <-time.After(10 * time.Second):
		t.Fatal("delivery never started")
	}
	stop() // SIGTERM equivalent while the request is in flight

	d := e.deliveriesFor(eventID)[0]
	if d.Status != "delivered" {
		t.Fatalf("after graceful shutdown the delivery is %q, want delivered", d.Status)
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE status = 'processing'`); n != 0 {
		t.Fatalf("%d deliveries left in processing", n)
	}
}

func counterValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			var sum float64
			for _, m := range mf.GetMetric() {
				sum += metricValue(m)
			}
			return sum
		}
	}
	return 0
}

func metricValue(m *dto.Metric) float64 {
	if c := m.GetCounter(); c != nil {
		return c.GetValue()
	}
	return 0
}

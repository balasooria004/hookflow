//go:build integration

package integration

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"hookflow/internal/delivery"
	"hookflow/internal/retry"
	"hookflow/internal/scheduler"
	"hookflow/pkg/webhook"
)

// --- helpers --------------------------------------------------------------------

func (e *deliveryEnv) setSchedule(tn tenantEnv, schedule []int) {
	e.t.Helper()
	expectStatus(e.t, e.call(http.MethodPatch, "/api/v1/organizations/me", tn.token,
		map[string]any{"retry_schedule_seconds": schedule}), http.StatusOK)
}

type attemptRow struct {
	Number   int
	Outcome  string
	WorkerID string
}

func (e *deliveryEnv) attempts(deliveryID uuid.UUID) []attemptRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(),
		`SELECT attempt_number, outcome, worker_id FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number`, deliveryID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []attemptRow
	for rows.Next() {
		var a attemptRow
		_ = rows.Scan(&a.Number, &a.Outcome, &a.WorkerID)
		out = append(out, a)
	}
	return out
}

func (e *deliveryEnv) waitDelivery(id uuid.UUID, timeout time.Duration, statuses ...string) string {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var st string
		if err := e.pool.QueryRow(context.Background(), `SELECT status FROM deliveries WHERE id = $1`, id).Scan(&st); err != nil {
			e.t.Fatal(err)
		}
		if containsStr(statuses, st) {
			return st
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("delivery %s is %q after %s, want %v", id, st, timeout, statuses)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type replayResponse struct {
	ID                 uuid.UUID  `json:"id"`
	Status             string     `json:"status"`
	ReplayOfDeliveryID *uuid.UUID `json:"replay_of_delivery_id"`
	ReplayBatchID      *uuid.UUID `json:"replay_batch_id"`
}

func gaugeValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, _ := reg.Gather()
	for _, mf := range mfs {
		if mf.GetName() == name {
			for _, m := range mf.GetMetric() {
				if g := m.GetGauge(); g != nil {
					return g.GetValue()
				}
			}
		}
	}
	return 0
}

// --- retry policy ---------------------------------------------------------------

// TestRetryAfterIsHonored: a 429 with Retry-After: 3 delays the retry beyond
// the organization's 1-second schedule.
func TestRetryAfterIsHonored(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, func(n int, w http.ResponseWriter) {
		if n == 1 {
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant(1)
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	e.waitForStatus(eventID, 15*time.Second, "delivered")
	reqs := rc.received()
	if len(reqs) != 2 {
		t.Fatalf("receiver got %d requests", len(reqs))
	}
	if gap := reqs[1].At.Sub(reqs[0].At); gap < 2800*time.Millisecond {
		t.Fatalf("retry came %s after the 429, Retry-After asked for 3s", gap)
	}
}

// --- dead-letter queue ------------------------------------------------------------

func TestDeadLetterQueueListAndDismiss(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, status(http.StatusNotFound))
	tn := e.tenant()
	ep := e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	first := e.ingest(tn, "order.created", map[string]any{"n": 1})
	second := e.ingest(tn, "order.created", map[string]any{"n": 2})
	e.waitForStatus(first, 10*time.Second, "failed")
	e.waitForStatus(second, 10*time.Second, "failed")

	type dlPage struct {
		Data []struct {
			ID            uuid.UUID `json:"id"`
			Status        string    `json:"status"`
			FailureReason string    `json:"failure_reason"`
			LatestReplay  *struct{} `json:"latest_replay"`
		} `json:"data"`
	}
	var page dlPage
	r := e.call(http.MethodGet, "/api/v1/dead-letters?endpoint_id="+ep.ID, tn.key, nil)
	expectStatus(t, r, http.StatusOK)
	r.decode(t, &page)
	if len(page.Data) != 2 || page.Data[0].FailureReason != retry.ReasonNonRetryableStatus || page.Data[0].LatestReplay != nil {
		t.Fatalf("dead letters = %+v", page.Data)
	}
	var none dlPage
	e.call(http.MethodGet, "/api/v1/dead-letters?failure_reason=max_attempts_exceeded", tn.key, nil).decode(t, &none)
	if len(none.Data) != 0 {
		t.Fatalf("failure_reason filter returned %d", len(none.Data))
	}

	id := page.Data[0].ID.String()
	expectStatus(t, e.call(http.MethodPost, "/api/v1/dead-letters/"+id+"/cancel", tn.token, nil), http.StatusOK)
	expectStatus(t, e.call(http.MethodPost, "/api/v1/dead-letters/"+id+"/cancel", tn.token, nil), http.StatusOK) // idempotent
	e.call(http.MethodGet, "/api/v1/dead-letters", tn.key, nil).decode(t, &page)
	if len(page.Data) != 1 || page.Data[0].ID.String() == id {
		t.Fatalf("dismissed dead letter still listed: %+v", page.Data)
	}
	// History is kept: still failed, attempt preserved.
	if n := e.count(`SELECT count(*) FROM deliveries WHERE id = $1 AND status = 'failed' AND dismissed_at IS NOT NULL`, id); n != 1 {
		t.Fatal("dismissal must not rewrite the delivery")
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'dead_letter.dismissed'`); n != 1 {
		t.Fatalf("dismissal audit entries = %d, want 1", n)
	}
	expectStatus(t, e.call(http.MethodPost, "/api/v1/dead-letters/"+uuid.NewString()+"/cancel", tn.token, nil), http.StatusNotFound)
	// The read-only key cannot dismiss.
	expectStatus(t, e.call(http.MethodPost, "/api/v1/dead-letters/"+id+"/cancel", tn.key, nil), http.StatusForbidden)
}

// TestDeadLetterReplayKeepsHistory: replaying a dead letter creates a new
// delivery with its own attempts; the original row and history are untouched.
func TestDeadLetterReplayKeepsHistory(t *testing.T) {
	e := newDeliveryEnv(t)
	var healthy atomic.Bool
	rc := newReceiver(t, func(_ int, w http.ResponseWriter) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	})
	tn := e.tenant()
	e.setSchedule(tn, []int{}) // no retries: first failure goes to the DLQ
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "payment.completed", map[string]any{"id": "PAY-1"})
	orig := e.waitForStatus(eventID, 10*time.Second, "failed")[0]
	if *orig.FailureReason != retry.ReasonMaxAttemptsExceeded {
		t.Fatalf("failure_reason = %s", *orig.FailureReason)
	}

	healthy.Store(true) // the receiver is fixed
	r := e.call(http.MethodPost, "/api/v1/dead-letters/"+orig.ID.String()+"/replay", tn.token, nil)
	expectStatus(t, r, http.StatusAccepted)
	var rep replayResponse
	r.decode(t, &rep)
	if rep.ReplayOfDeliveryID == nil || *rep.ReplayOfDeliveryID != orig.ID || rep.ID == orig.ID {
		t.Fatalf("replay = %+v", rep)
	}
	e.waitDelivery(rep.ID, 10*time.Second, "delivered")

	// Original: still failed, one retryable attempt — untouched.
	if st := e.deliveriesFor(eventID)[0]; st.ID != orig.ID || st.Status != "failed" {
		t.Fatalf("original changed: %+v", st)
	}
	if a := e.attempts(orig.ID); len(a) != 1 || a[0].Outcome != "retryable_failure" {
		t.Fatalf("original attempts = %+v", a)
	}
	if a := e.attempts(rep.ID); len(a) != 1 || a[0].Outcome != "success" {
		t.Fatalf("replay attempts = %+v", a)
	}

	reqs := rc.received()
	last := reqs[len(reqs)-1]
	if last.Header.Get(webhook.HeaderReplayOf) != orig.ID.String() || last.Header.Get(webhook.HeaderEventID) != eventID ||
		last.Header.Get(webhook.HeaderDeliveryID) != rep.ID.String() {
		t.Fatalf("replay headers = %v", last.Header)
	}

	// Replay history is visible on the original and in the DLQ.
	var detail struct {
		Replays []struct {
			ID     uuid.UUID `json:"id"`
			Status string    `json:"status"`
		} `json:"replays"`
	}
	e.call(http.MethodGet, "/api/v1/deliveries/"+orig.ID.String(), tn.key, nil).decode(t, &detail)
	if len(detail.Replays) != 1 || detail.Replays[0].ID != rep.ID || detail.Replays[0].Status != "delivered" {
		t.Fatalf("replay history = %+v", detail.Replays)
	}
	var dl struct {
		Data []struct {
			LatestReplay *struct {
				Status string `json:"status"`
			} `json:"latest_replay"`
		} `json:"data"`
	}
	e.call(http.MethodGet, "/api/v1/dead-letters", tn.key, nil).decode(t, &dl)
	if len(dl.Data) != 1 || dl.Data[0].LatestReplay == nil || dl.Data[0].LatestReplay.Status != "delivered" {
		t.Fatalf("dead letter latest_replay = %+v", dl.Data)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'delivery.replayed'`); n != 1 {
		t.Fatalf("replay audit entries = %d", n)
	}
}

// TestReplayRules: replays require a finished delivery, an enabled endpoint,
// and at most one active replay — enforced even under concurrent requests.
func TestReplayRules(t *testing.T) {
	e := newDeliveryEnv(t) // engine intentionally not running: deliveries stay pending
	tn := e.tenant()
	ep := e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID.String()

	r := e.call(http.MethodPost, "/api/v1/deliveries/"+id+"/replay", tn.token, nil)
	expectStatus(t, r, http.StatusConflict)
	if r.errorCode(t) != "delivery_in_progress" {
		t.Fatalf("code = %s", r.errorCode(t))
	}
	expectStatus(t, e.call(http.MethodPost, "/api/v1/deliveries/"+id+"/cancel", tn.token, nil), http.StatusOK)

	// 10 concurrent replay requests → exactly one replay.
	var wg sync.WaitGroup
	var accepted, conflicts atomic.Int32
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch r := e.call(http.MethodPost, "/api/v1/deliveries/"+id+"/replay", tn.token, nil); r.Status {
			case http.StatusAccepted:
				accepted.Add(1)
			case http.StatusConflict:
				conflicts.Add(1)
			default:
				t.Errorf("unexpected status %d: %s", r.Status, r.Body)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 1 || conflicts.Load() != 9 {
		t.Fatalf("accepted=%d conflicts=%d, want 1/9", accepted.Load(), conflicts.Load())
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE replay_of_delivery_id = $1`, id); n != 1 {
		t.Fatalf("replays created = %d", n)
	}

	// The read-only API key may not replay.
	expectStatus(t, e.call(http.MethodPost, "/api/v1/deliveries/"+id+"/replay", tn.key, nil), http.StatusForbidden)

	// Disabled endpoint: replay refused.
	var replayID string
	_ = e.pool.QueryRow(context.Background(), `SELECT id::text FROM deliveries WHERE replay_of_delivery_id = $1`, id).Scan(&replayID)
	expectStatus(t, e.call(http.MethodPatch, "/api/v1/endpoints/"+ep.ID, tn.token, map[string]any{"enabled": false}), http.StatusOK)
	r = e.call(http.MethodPost, "/api/v1/deliveries/"+id+"/replay", tn.token, nil)
	expectStatus(t, r, http.StatusConflict)
	if r.errorCode(t) != "endpoint_disabled" {
		t.Fatalf("code = %s", r.errorCode(t))
	}
	expectStatus(t, e.call(http.MethodPost, "/api/v1/deliveries/"+uuid.NewString()+"/replay", tn.token, nil), http.StatusNotFound)
}

func TestReplayEventToSpecificEndpoint(t *testing.T) {
	e := newDeliveryEnv(t)
	rcA, rcB := newReceiver(t, nil), newReceiver(t, nil)
	tn := e.tenant()
	a := e.endpoint(tn, rcA.URL, nil, "order.*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": "ORD-1"})
	e.waitForStatus(eventID, 10*time.Second, "delivered")
	b := e.endpoint(tn, rcB.URL, nil, "payment.*") // created later, not subscribed to order.*

	r := e.call(http.MethodPost, "/api/v1/events/"+eventID+"/replay", tn.token, map[string]any{"endpoint_id": b.ID})
	expectStatus(t, r, http.StatusAccepted)
	var toB replayResponse
	r.decode(t, &toB)
	if toB.ReplayOfDeliveryID != nil {
		t.Fatal("first delivery to an endpoint is an original, not a replay")
	}
	e.waitDelivery(toB.ID, 10*time.Second, "delivered")
	if reqs := rcB.received(); len(reqs) != 1 || reqs[0].Header.Get(webhook.HeaderEventID) != eventID {
		t.Fatalf("endpoint B got %d requests", len(reqs))
	}

	r = e.call(http.MethodPost, "/api/v1/events/"+eventID+"/replay", tn.token, map[string]any{"endpoint_id": a.ID})
	expectStatus(t, r, http.StatusAccepted)
	var toA replayResponse
	r.decode(t, &toA)
	e.waitDelivery(toA.ID, 10*time.Second, "delivered")
	if reqs := rcA.received(); len(reqs) != 2 || reqs[1].Header.Get(webhook.HeaderReplayOf) == "" {
		t.Fatalf("endpoint A replay not received as a replay (%d requests)", len(reqs))
	}

	expectStatus(t, e.call(http.MethodPost, "/api/v1/events/"+eventID+"/replay", tn.token, map[string]any{"endpoint_id": uuid.NewString()}), http.StatusNotFound)
	expectStatus(t, e.call(http.MethodPost, "/api/v1/events/"+eventID+"/replay", tn.token, map[string]any{}), http.StatusUnprocessableEntity)
}

func TestCancelStopsRetries(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, status(http.StatusInternalServerError))
	tn := e.tenant(2, 2)
	e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	d := e.waitForStatus(eventID, 10*time.Second, "retry_scheduled")[0]
	r := e.call(http.MethodPost, "/api/v1/deliveries/"+d.ID.String()+"/cancel", tn.token, nil)
	expectStatus(t, r, http.StatusOK)
	time.Sleep(3 * time.Second) // past the 2s retry
	got := e.deliveriesFor(eventID)[0]
	if got.Status != "cancelled" || *got.FailureReason != delivery.ReasonCancelledByUser {
		t.Fatalf("after cancel: %+v", got)
	}
	if n := len(rc.received()); n != 1 {
		t.Fatalf("receiver got %d requests after cancellation, want 1", n)
	}
	r = e.call(http.MethodPost, "/api/v1/deliveries/"+d.ID.String()+"/cancel", tn.token, nil)
	expectStatus(t, r, http.StatusConflict)
	if r.errorCode(t) != "delivery_completed" {
		t.Fatalf("code = %s", r.errorCode(t))
	}
}

// TestReplayBatchByDateRange: an endpoint was failing for a while; a batch
// replays its failed deliveries in a date window.
func TestReplayBatchByDateRange(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, func(n int, w http.ResponseWriter) {
		if n <= 3 {
			w.WriteHeader(http.StatusNotFound) // the receiver was misconfigured
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	tn := e.tenant()
	ep := e.endpoint(tn, rc.URL, nil, "*")
	e.startEngine(engineOpts{})

	from := time.Now().Add(-time.Minute).UTC()
	var events []string
	for i := 0; i < 3; i++ {
		id := e.ingest(tn, "order.created", map[string]any{"n": i})
		e.waitForStatus(id, 10*time.Second, "failed")
		events = append(events, id)
	}
	to := time.Now().Add(time.Minute).UTC()

	r := e.call(http.MethodPost, "/api/v1/replays", tn.token, map[string]any{"endpoint_id": ep.ID, "from": from, "to": to})
	expectStatus(t, r, http.StatusAccepted)
	var batch struct {
		ID             uuid.UUID `json:"id"`
		Status         string    `json:"status"`
		Matched        int       `json:"matched"`
		ReplaysCreated int       `json:"replays_created"`
	}
	r.decode(t, &batch)

	deadline := time.Now().Add(15 * time.Second)
	for batch.Status != "completed" {
		if time.Now().After(deadline) {
			t.Fatalf("batch did not complete: %+v", batch)
		}
		time.Sleep(100 * time.Millisecond)
		e.call(http.MethodGet, "/api/v1/replays/"+batch.ID.String(), tn.key, nil).decode(t, &batch)
	}
	if batch.Matched != 3 || batch.ReplaysCreated != 3 {
		t.Fatalf("batch = %+v", batch)
	}
	for _, ev := range events {
		e.waitForStatus(ev, 10*time.Second, "failed", "delivered") // originals stay failed
	}
	deadline = time.Now().Add(15 * time.Second)
	for e.count(`SELECT count(*) FROM deliveries WHERE replay_batch_id = $1 AND status = 'delivered'`, batch.ID) != 3 {
		if time.Now().After(deadline) {
			t.Fatal("batch replays were not delivered")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if n := len(rc.received()); n != 6 {
		t.Fatalf("receiver got %d requests, want 3 failures + 3 replays", n)
	}

	// A filter that matches nothing completes with zero replays.
	r = e.call(http.MethodPost, "/api/v1/replays", tn.token, map[string]any{
		"endpoint_id": ep.ID, "from": from, "to": to, "event_types": []string{"payment.refunded"}})
	expectStatus(t, r, http.StatusAccepted)
	var history struct {
		Data []struct {
			ID uuid.UUID `json:"id"`
		} `json:"data"`
	}
	e.call(http.MethodGet, "/api/v1/replays", tn.key, nil).decode(t, &history)
	if len(history.Data) != 2 {
		t.Fatalf("replay history has %d batches, want 2", len(history.Data))
	}
	for _, bad := range []map[string]any{
		{"endpoint_id": ep.ID, "from": to, "to": from},
		{"endpoint_id": ep.ID, "from": from, "to": from.Add(40 * 24 * time.Hour)},
		{"endpoint_id": ep.ID, "from": from, "to": to, "delivery_statuses": []string{"pending"}},
	} {
		expectStatus(t, e.call(http.MethodPost, "/api/v1/replays", tn.token, bad), http.StatusUnprocessableEntity)
	}
}

// --- crash recovery ----------------------------------------------------------------

// TestWorkerCrashIsRecoveredByLeaseReaper: a worker claims a delivery and
// dies. After the lease expires the reaper records an abandoned attempt and
// schedules a retry, which another worker delivers.
func TestWorkerCrashIsRecoveredByLeaseReaper(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant(1)
	e.endpoint(tn, rc.URL, nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID

	// The "crashed" worker: claims with a 1s lease and never reports back.
	if _, err := delivery.NewStore(e.pool).Claim(context.Background(), id, "crashed-worker", time.Second); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	e.startEngine(engineOpts{registry: reg})

	e.waitDelivery(id, 15*time.Second, "delivered")
	a := e.attempts(id)
	if len(a) != 2 || a[0].Outcome != string(retry.Abandoned) || a[0].WorkerID != "crashed-worker" || a[1].Outcome != "success" {
		t.Fatalf("attempts = %+v", a)
	}
	if n := len(rc.received()); n != 1 {
		t.Fatalf("receiver got %d requests", n)
	}
	if v := counterValue(t, reg, "hookflow_reaper_expired_leases_total"); v != 1 {
		t.Fatalf("reaper metric = %.0f", v)
	}
}

// TestPoisonDeliveryExhaustsAttemptsThroughReaper: a delivery whose worker
// keeps dying is dead-lettered once its attempts are spent.
func TestPoisonDeliveryExhaustsAttemptsThroughReaper(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	e.setSchedule(tn, []int{}) // one attempt only
	e.endpoint(tn, rc.URL, nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID
	if _, err := delivery.NewStore(e.pool).Claim(context.Background(), id, "crashed-worker", 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	e.startEngine(engineOpts{})

	e.waitDelivery(id, 10*time.Second, "failed")
	d := e.deliveriesFor(eventID)[0]
	if *d.FailureReason != retry.ReasonLeaseExpiredMax {
		t.Fatalf("failure_reason = %s", *d.FailureReason)
	}
	if n := len(rc.received()); n != 0 {
		t.Fatalf("receiver got %d requests", n)
	}
}

// TestFailedResultWriteIsRecovered: the HTTP call finished but recording the
// result failed (database transaction error). The delivery must not be lost:
// it stays leased, the reaper recovers it and it is delivered again
// (at-least-once).
func TestFailedResultWriteIsRecovered(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant(1)
	e.endpoint(tn, rc.URL, nil, "*")
	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	id := e.deliveriesFor(eventID)[0].ID

	store := delivery.NewStore(e.pool)
	job, err := store.Claim(context.Background(), id, "flaky-worker", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel() // every statement in the transaction fails
	err = store.Complete(cancelled, job, delivery.AttemptRecord{Outcome: retry.Success, RequestURL: job.URL,
		ResponseStatus: 200, StartedAt: time.Now()}, retry.Decision{Status: retry.StatusDelivered})
	if err == nil {
		t.Fatal("expected the result write to fail")
	}
	if d := e.deliveriesFor(eventID)[0]; d.Status != "processing" {
		t.Fatalf("after a failed write the delivery is %q; it must stay leased", d.Status)
	}
	if n := e.count(`SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1`, id); n != 0 {
		t.Fatal("a rolled-back transaction left an attempt row")
	}

	e.startEngine(engineOpts{})
	e.waitDelivery(id, 15*time.Second, "delivered")
}

// TestIngestionRollsBackOnDatabaseFailure: if creating the deliveries fails,
// the event is not stored either (single transaction) and the client gets 500.
func TestIngestionRollsBackOnDatabaseFailure(t *testing.T) {
	e := newDeliveryEnv(t)
	tn := e.tenant()
	e.endpoint(tn, "http://127.0.0.1:9/never", nil, "*")
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `
		CREATE FUNCTION test_fail_deliveries() RETURNS trigger LANGUAGE plpgsql AS
		$$ BEGIN RAISE EXCEPTION 'simulated failure'; END $$;
		CREATE TRIGGER test_fail_deliveries BEFORE INSERT ON deliveries
		    FOR EACH ROW EXECUTE FUNCTION test_fail_deliveries();`); err != nil {
		t.Fatal(err)
	}
	r := e.call(http.MethodPost, "/api/v1/events", tn.key, map[string]any{"event_type": "order.created", "data": map[string]any{}})
	expectStatus(t, r, http.StatusInternalServerError)
	if n := e.count(`SELECT count(*) FROM events`); n != 0 {
		t.Fatalf("event persisted without its deliveries (%d rows)", n)
	}
	if strings.Contains(string(r.Body), "simulated failure") {
		t.Fatal("database error leaked to the client")
	}
	if _, err := e.pool.Exec(ctx, `DROP TRIGGER test_fail_deliveries ON deliveries`); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, e.call(http.MethodPost, "/api/v1/events", tn.key,
		map[string]any{"event_type": "order.created", "data": map[string]any{}}), http.StatusAccepted)
}

// --- Redis failures ----------------------------------------------------------------

// TestRedisDataLossIsRecovered: Redis restarts without persistence and loses
// the stream (messages and consumer group). Deliveries are still due in
// PostgreSQL and are re-dispatched.
func TestRedisDataLossIsRecovered(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	ctx := context.Background()

	// 1. Messages published, then lost before any worker read them.
	var lost []string
	for i := 0; i < 3; i++ {
		lost = append(lost, e.ingest(tn, "order.created", map[string]any{"n": i}))
	}
	relay := scheduler.NewRelay(e.pool, env.redis, scheduler.RelayConfig{
		Stream: e.stream, MaxLen: 100000, BatchSize: 100, PollInterval: time.Second, RedispatchAfter: 2 * time.Second,
	}, scheduler.NewRelayMetrics(prometheus.NewRegistry()), nil, testLogger())
	if n, err := relay.DispatchOnce(ctx); err != nil || n != 3 {
		t.Fatalf("dispatch = %d, %v", n, err)
	}
	if err := env.redis.Del(ctx, e.stream).Err(); err != nil { // "Redis restarted empty"
		t.Fatal(err)
	}
	e.startEngine(engineOpts{redispatch: 2 * time.Second})
	for _, id := range lost {
		e.waitForStatus(id, 15*time.Second, "delivered")
	}

	// 2. The stream and its consumer group vanish while workers are running
	//    (consumers get NOGROUP and recreate the group).
	if err := env.redis.Del(ctx, e.stream).Err(); err != nil {
		t.Fatal(err)
	}
	after := e.ingest(tn, "order.created", map[string]any{"n": "after"})
	e.waitForStatus(after, 15*time.Second, "delivered")
	if n := len(rc.received()); n != 4 {
		t.Fatalf("receiver got %d requests, want 4 (each delivery once)", n)
	}
}

// TestRedisOutageFallsBackToDirectDispatch: with Redis down, the relay hands
// deliveries straight to the local worker pool.
func TestRedisOutageFallsBackToDirectDispatch(t *testing.T) {
	ctx := context.Background()
	rcon, err := tcredis.Run(ctx, redisImage)
	if err != nil {
		t.Fatal(err)
	}
	url, err := rcon.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	opts, _ := redis.ParseURL(url)
	opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout = 300*time.Millisecond, 300*time.Millisecond, 300*time.Millisecond
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })

	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	reg := prometheus.NewRegistry()
	e.startEngine(engineOpts{redis: client, registry: reg})

	if err := testcontainers.TerminateContainer(rcon); err != nil { // Redis goes away
		t.Fatal(err)
	}
	var ids []string
	for i := 0; i < 5; i++ {
		ids = append(ids, e.ingest(tn, "order.created", map[string]any{"n": i}))
	}
	for _, id := range ids {
		e.waitForStatus(id, 20*time.Second, "delivered")
	}
	if v := gaugeValue(t, reg, "hookflow_relay_direct_mode"); v != 1 {
		t.Fatalf("relay direct_mode = %.0f, want 1", v)
	}
	if v := counterValue(t, reg, "hookflow_relay_dispatched_direct_total"); v < 5 {
		t.Fatalf("direct dispatches = %.0f, want >= 5", v)
	}
	if n := len(rc.received()); n != 5 {
		t.Fatalf("receiver got %d requests", n)
	}
}

// TestCrashedConsumerMessagesAreReclaimed: a consumer read messages and died
// before processing them. Another consumer takes them over with XAUTOCLAIM
// (re-dispatch is disabled here so only reclaiming can recover them).
func TestCrashedConsumerMessagesAreReclaimed(t *testing.T) {
	e := newDeliveryEnv(t)
	rc := newReceiver(t, nil)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	ctx := context.Background()
	var ids []string
	for i := 0; i < 3; i++ {
		ids = append(ids, e.ingest(tn, "order.created", map[string]any{"n": i}))
	}
	relay := scheduler.NewRelay(e.pool, env.redis, scheduler.RelayConfig{
		Stream: e.stream, MaxLen: 100000, BatchSize: 100, PollInterval: time.Second, RedispatchAfter: time.Hour,
	}, scheduler.NewRelayMetrics(prometheus.NewRegistry()), nil, testLogger())
	if _, err := relay.DispatchOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := env.redis.XGroupCreateMkStream(ctx, e.stream, "workers", "0").Err(); err != nil {
		t.Fatal(err)
	}
	msgs, err := env.redis.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: "workers", Consumer: "dead-consumer", Streams: []string{e.stream, ">"}, Count: 10}).Result()
	if err != nil || len(msgs[0].Messages) != 3 {
		t.Fatalf("dead consumer read = %v, %v", msgs, err)
	}

	e.startEngine(engineOpts{redispatch: time.Hour, reclaimMinIdle: 500 * time.Millisecond})
	for _, id := range ids {
		e.waitForStatus(id, 15*time.Second, "delivered")
	}
	pending, err := env.redis.XPending(ctx, e.stream, "workers").Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending after reclaim = %+v, %v", pending, err)
	}
}

// TestShutdownTimeoutRecordsInterruptedAttempt: an in-flight delivery that
// outlives the shutdown timeout is cancelled, recorded as a failed attempt
// and retried later — never left stuck in "processing".
func TestShutdownTimeoutRecordsInterruptedAttempt(t *testing.T) {
	e := newDeliveryEnv(t)
	release := make(chan struct{})
	rc := newReceiver(t, func(_ int, w http.ResponseWriter) {
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
	})
	defer close(release)
	tn := e.tenant()
	e.endpoint(tn, rc.URL, nil, "*")
	stop := e.startEngine(engineOpts{deliveryTimeout: 8 * time.Second, shutdownTimeout: 500 * time.Millisecond})

	eventID := e.ingest(tn, "order.created", map[string]any{"id": 1})
	<-rc.started
	start := time.Now()
	stop()
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("shutdown took %s with a 500ms timeout", took)
	}
	d := e.deliveriesFor(eventID)[0]
	if d.Status != "retry_scheduled" || d.LastError == nil || !strings.Contains(*d.LastError, "canceled") {
		t.Fatalf("interrupted delivery = %+v", d)
	}
	if a := e.attempts(d.ID); len(a) != 1 || a[0].Outcome != "retryable_failure" {
		t.Fatalf("attempts = %+v", a)
	}
}

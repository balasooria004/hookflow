package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/netguard"
	"hookflow/pkg/webhook"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestLimiter(t *testing.T) {
	l := NewLimiter()
	ep := uuid.New()
	if !l.TryAcquire(ep, 2) || !l.TryAcquire(ep, 2) {
		t.Fatal("first two acquisitions must succeed")
	}
	if l.TryAcquire(ep, 2) {
		t.Fatal("third acquisition must fail at limit 2")
	}
	if !l.TryAcquire(uuid.New(), 2) {
		t.Fatal("other endpoints are independent")
	}
	l.Release(ep)
	if !l.TryAcquire(ep, 2) {
		t.Fatal("slot not returned")
	}
	l.Release(ep)
	l.Release(ep)
	if l.InFlight(ep) != 0 || len(l.inflight) != 1 {
		t.Fatalf("map not cleaned up: %v", l.inflight)
	}
}

func TestPoolRunsTasksConcurrentlyAndAcks(t *testing.T) {
	var running, maxRunning, acks atomic.Int32
	proc := func(ctx context.Context, id uuid.UUID) error {
		n := running.Add(1)
		for {
			m := maxRunning.Load()
			if n <= m || maxRunning.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		running.Add(-1)
		return nil
	}
	p := NewPool(4, proc, NewMetrics(prometheus.NewRegistry()), discard())
	p.Start()
	for i := 0; i < 12; i++ {
		if err := p.Submit(context.Background(), Task{DeliveryID: uuid.New(), Done: func() { acks.Add(1) }}); err != nil {
			t.Fatal(err)
		}
	}
	p.Stop(5 * time.Second)
	if acks.Load() != 12 {
		t.Fatalf("acks = %d, want 12", acks.Load())
	}
	if maxRunning.Load() != 4 {
		t.Fatalf("max concurrency = %d, want 4", maxRunning.Load())
	}
	if err := p.Submit(context.Background(), Task{}); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("Submit after Stop = %v", err)
	}
}

func TestPoolStopWaitsForInFlightWork(t *testing.T) {
	started := make(chan struct{})
	var finished atomic.Bool
	proc := func(ctx context.Context, id uuid.UUID) error {
		close(started)
		time.Sleep(200 * time.Millisecond)
		finished.Store(true)
		return nil
	}
	p := NewPool(1, proc, NewMetrics(prometheus.NewRegistry()), discard())
	p.Start()
	_ = p.Submit(context.Background(), Task{DeliveryID: uuid.New()})
	<-started
	p.Stop(5 * time.Second)
	if !finished.Load() {
		t.Fatal("Stop returned before in-flight work finished")
	}
}

func TestPoolStopCancelsAfterTimeout(t *testing.T) {
	started := make(chan struct{})
	var cancelled atomic.Bool
	proc := func(ctx context.Context, id uuid.UUID) error {
		close(started)
		<-ctx.Done()
		cancelled.Store(true)
		return ctx.Err()
	}
	p := NewPool(1, proc, NewMetrics(prometheus.NewRegistry()), discard())
	p.Start()
	_ = p.Submit(context.Background(), Task{DeliveryID: uuid.New()})
	<-started
	start := time.Now()
	p.Stop(100 * time.Millisecond)
	if !cancelled.Load() || time.Since(start) > 2*time.Second {
		t.Fatal("in-flight work was not cancelled after the shutdown timeout")
	}
}

func TestPoolSurvivesPanics(t *testing.T) {
	var calls, acks atomic.Int32
	proc := func(ctx context.Context, id uuid.UUID) error {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return nil
	}
	p := NewPool(1, proc, NewMetrics(prometheus.NewRegistry()), discard())
	p.Start()
	for i := 0; i < 2; i++ {
		_ = p.Submit(context.Background(), Task{DeliveryID: uuid.New(), Done: func() { acks.Add(1) }})
	}
	p.Stop(time.Second)
	if calls.Load() != 2 || acks.Load() != 2 {
		t.Fatalf("calls=%d acks=%d; the worker must survive a panic", calls.Load(), acks.Load())
	}
}

func loopbackClient(timeout time.Duration) *http.Client {
	p := netguard.Policy{AllowInsecureHTTP: true, AllowedCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	return p.NewHTTPClient(netguard.ClientOptions{Timeout: timeout})
}

func testJob(url string) *Job {
	replayOf := uuid.New()
	return &Job{
		DeliveryID: uuid.New(), EventID: uuid.New(), EndpointID: uuid.New(), Attempt: 2, ReplayOf: &replayOf,
		EventType: "payment.completed", EventCreatedAt: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC),
		EventData: json.RawMessage(`{"amount":150}`), EventMetadata: json.RawMessage(`{}`), URL: url,
	}
}

func TestSenderSignsAndDescribesRequest(t *testing.T) {
	const secret = "whsec_unit"
	var mu sync.Mutex
	var gotHeaders http.Header
	var gotBody []byte
	var verifyErr error
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := webhook.VerifyRequest(r, secret, 1<<20)
		mu.Lock()
		gotHeaders, gotBody, verifyErr = r.Header.Clone(), body, err
		mu.Unlock()
		w.Header().Set("X-Receiver", "ok")
		_, _ = w.Write([]byte(strings.Repeat("x", 10_000)))
	}))
	defer srv.Close()

	job := testJob(srv.URL + "/hooks")
	res := NewSender(loopbackClient(2*time.Second)).Send(context.Background(), job, secret)
	if res.Err != nil || res.StatusCode != 200 {
		t.Fatalf("result = %+v", res)
	}
	mu.Lock()
	defer mu.Unlock()
	if verifyErr != nil {
		t.Fatalf("receiver could not verify signature: %v", verifyErr)
	}
	for k, want := range map[string]string{
		webhook.HeaderEventID: job.EventID.String(), webhook.HeaderEventType: "payment.completed",
		webhook.HeaderDeliveryID: job.DeliveryID.String(), webhook.HeaderAttempt: "2",
		webhook.HeaderReplayOf: job.ReplayOf.String(), "Content-Type": "application/json", "User-Agent": "HookFlow/1.0",
	} {
		if got := gotHeaders.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
	var p Payload
	if err := json.Unmarshal(gotBody, &p); err != nil || p.ID != job.EventID || string(p.Data) != `{"amount":150}` {
		t.Fatalf("payload = %s (%v)", gotBody, err)
	}
	if len(res.ResponseBody) != maxResponseBodyStored {
		t.Fatalf("stored body = %d bytes, want truncation to %d", len(res.ResponseBody), maxResponseBodyStored)
	}
	// Captured header names are in Go's canonical form (X-Hookflow-Signature).
	if res.ResponseHeaders["X-Receiver"] != "ok" || res.RequestHeaders[http.CanonicalHeaderKey(webhook.HeaderSignature)] == "" {
		t.Fatal("headers not captured")
	}
}

func TestSenderReportsTransportErrors(t *testing.T) {
	block := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-block }))
	defer slow.Close()
	defer close(block)

	res := NewSender(loopbackClient(150*time.Millisecond)).Send(context.Background(), testJob(slow.URL), "s")
	if res.Err == nil || !strings.Contains(res.Err.Error(), "timed out") || res.StatusCode != 0 {
		t.Fatalf("timeout result = %+v", res)
	}

	strict := netguard.Policy{AllowInsecureHTTP: true}.NewHTTPClient(netguard.ClientOptions{Timeout: time.Second})
	res = NewSender(strict).Send(context.Background(), testJob(slow.URL), "s")
	if !errors.Is(res.Err, netguard.ErrBlocked) {
		t.Fatalf("blocked result = %+v", res)
	}
}

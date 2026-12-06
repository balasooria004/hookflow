// Command receiver is a configurable fake webhook destination for load tests
// and demos. Behaviour is chosen per endpoint URL:
//
//	/ok                 200 immediately
//	/slow?ms=200        200 after a delay
//	/status/500         that status code
//	/flaky?fail=0.3     500 with the given probability, otherwise 200
//
// GET /stats returns counters, including duplicate deliveries (the same
// X-HookFlow-Delivery-Id seen twice), so load tests can check at-least-once
// behaviour; POST /reset clears them.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type stats struct {
	mu            sync.Mutex
	requests      int64
	byStatus      map[int]int64
	deliveries    map[string]int // delivery id → times received
	events        map[string]struct{}
	firstAt, last time.Time
}

func newStats() *stats {
	return &stats{byStatus: map[int]int64{}, deliveries: map[string]int{}, events: map[string]struct{}{}}
}

func (s *stats) record(deliveryID, eventID string, status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.requests == 0 {
		s.firstAt = now
	}
	s.last = now
	s.requests++
	s.byStatus[status]++
	if status >= 200 && status < 300 && deliveryID != "" {
		s.deliveries[deliveryID]++
		s.events[eventID] = struct{}{}
	}
}

func (s *stats) snapshot() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	dups := 0
	for _, n := range s.deliveries {
		if n > 1 {
			dups += n - 1
		}
	}
	byStatus := map[string]int64{}
	for k, v := range s.byStatus {
		byStatus[strconv.Itoa(k)] = v
	}
	out := map[string]any{
		"requests":                   s.requests,
		"by_status":                  byStatus,
		"unique_deliveries_acked":    len(s.deliveries),
		"unique_events_acked":        len(s.events),
		"duplicate_deliveries_acked": dups,
	}
	if s.requests > 0 {
		out["first_request_at"] = s.firstAt.UTC().Format(time.RFC3339Nano)
		out["last_request_at"] = s.last.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func main() {
	addr := os.Getenv("RECEIVER_ADDR")
	if addr == "" {
		addr = ":9999"
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	st := newStats()
	var stMu sync.Mutex

	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		stMu.Lock()
		snap := st.snapshot()
		stMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		stMu.Lock()
		st = newStats()
		stMu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 10<<20))
		status := respond(r)
		stMu.Lock()
		cur := st
		stMu.Unlock()
		cur.record(r.Header.Get("X-Hookflow-Delivery-Id"), r.Header.Get("X-Hookflow-Event-Id"), status)
		w.WriteHeader(status)
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	logger.Info("receiver listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// respond applies the behaviour selected by the request path.
func respond(r *http.Request) int {
	path := r.URL.Path
	q := r.URL.Query()
	switch {
	case strings.HasPrefix(path, "/slow"):
		ms, _ := strconv.Atoi(q.Get("ms"))
		time.Sleep(time.Duration(min(max(ms, 0), 30_000)) * time.Millisecond)
		return http.StatusOK
	case strings.HasPrefix(path, "/status/"):
		code, err := strconv.Atoi(strings.TrimPrefix(path, "/status/"))
		if err != nil || code < 100 || code > 599 {
			return http.StatusBadRequest
		}
		return code
	case strings.HasPrefix(path, "/flaky"):
		p, _ := strconv.ParseFloat(q.Get("fail"), 64)
		if rand.Float64() < p {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	default:
		return http.StatusOK
	}
}

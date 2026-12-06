package analytics

import (
	"net/http/httptest"
	"testing"
	"time"

	"hookflow/internal/stats"
)

func TestParseWindow(t *testing.T) {
	now := time.Date(2026, 12, 6, 15, 42, 0, 0, time.UTC)
	w, err := ParseWindow(httptest.NewRequest("GET", "/x", nil), now)
	if err != nil {
		t.Fatal(err)
	}
	if !w.To.Equal(now) || !w.From.Equal(time.Date(2026, 12, 5, 15, 0, 0, 0, time.UTC)) {
		t.Fatalf("default window = %+v", w)
	}
	w, err = ParseWindow(httptest.NewRequest("GET", "/x?from=2026-12-01T10:30:00Z&to=2026-12-02T00:00:00Z", nil), now)
	if err != nil || !w.From.Equal(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("from must round down to the hour: %+v %v", w, err)
	}
	for _, q := range []string{
		"from=yesterday",
		"from=2026-12-02T00:00:00Z&to=2026-12-01T00:00:00Z",
		"from=2026-01-01T00:00:00Z&to=2026-12-01T00:00:00Z",
	} {
		if _, err := ParseWindow(httptest.NewRequest("GET", "/x?"+q, nil), now); err == nil {
			t.Errorf("%s: expected error", q)
		}
	}
}

func TestCountersToDelivery(t *testing.T) {
	buckets := make([]int64, stats.NumBuckets)
	buckets[3] = 8 // (50,100]
	buckets[6] = 2 // (500,1000]
	d := counters{attempts: 10, successes: 7, retryable: 2, permanent: 1, retries: 2, delivered: 6, deadLettered: 2,
		latencySum: 2500, buckets: buckets}.toDelivery()
	if d.FailedAttempts != 3 || *d.SuccessRate != 0.75 || *d.AttemptSuccessRate != 0.7 || *d.AvgLatencyMS != 250 {
		t.Fatalf("delivery = %+v", d)
	}
	if *d.P95LatencyMS <= 500 || *d.P95LatencyMS > 1000 {
		t.Fatalf("p95 = %v", *d.P95LatencyMS)
	}
	if empty := (counters{buckets: make([]int64, stats.NumBuckets)}).toDelivery(); empty.SuccessRate != nil || empty.P95LatencyMS != nil {
		t.Fatal("rates must be null without data")
	}
}

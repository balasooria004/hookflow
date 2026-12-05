package retry

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"testing"
	"time"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		status int
		err    error
		want   Outcome
	}{
		{200, nil, Success},
		{204, nil, Success},
		{299, nil, Success},
		{500, nil, Retryable},
		{502, nil, Retryable},
		{503, nil, Retryable},
		{504, nil, Retryable},
		{429, nil, Retryable},
		{408, nil, Retryable},
		{425, nil, Retryable},
		{301, nil, Permanent},
		{302, nil, Permanent},
		{400, nil, Permanent},
		{401, nil, Permanent},
		{404, nil, Permanent},
		{410, nil, Permanent},
		{422, nil, Permanent},
		{0, context.DeadlineExceeded, Retryable},
		{0, errors.New("connection refused"), Retryable},
		{0, fmt.Errorf("dial: %w", ErrDestinationBlocked), Permanent},
	}
	for _, tc := range cases {
		if got := Classify(tc.status, tc.err); got != tc.want {
			t.Errorf("Classify(%d, %v) = %s, want %s", tc.status, tc.err, got, tc.want)
		}
	}
}

var now = time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
var schedule = []int32{5, 30, 120, 600, 1800}

func decide(outcome Outcome, attempt, status int, retryAfter time.Duration, rnd func() float64) Decision {
	return Decide(Input{Outcome: outcome, Attempt: attempt, StatusCode: status, Schedule: schedule,
		RetryAfter: retryAfter, Now: now, Rand: rnd})
}

func TestDecideFollowsDefaultSchedule(t *testing.T) {
	// Without jitter the default schedule is exactly 5s, 30s, 2m, 10m, 30m.
	want := []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute}
	for i, w := range want {
		d := decide(Retryable, i+1, 500, 0, nil)
		if d.Status != StatusRetryScheduled || !d.NextAttemptAt.Equal(now.Add(w)) {
			t.Fatalf("retry %d: %+v, want +%s", i+1, d, w)
		}
	}
	d := decide(Retryable, 6, 500, 0, nil)
	if d.Status != StatusFailed || d.FailureReason != ReasonMaxAttemptsExceeded {
		t.Fatalf("after 6 attempts: %+v", d)
	}
}

func TestDecideTerminalOutcomes(t *testing.T) {
	if d := decide(Success, 1, 200, 0, nil); d.Status != StatusDelivered {
		t.Fatalf("success: %+v", d)
	}
	if d := decide(Permanent, 1, 404, 0, nil); d.Status != StatusFailed || d.FailureReason != ReasonNonRetryableStatus {
		t.Fatalf("permanent: %+v", d)
	}
	d := Decide(Input{Outcome: Permanent, Err: ErrDestinationBlocked, Attempt: 1, Schedule: schedule, Now: now})
	if d.FailureReason != ReasonDestinationBlocked {
		t.Fatalf("blocked: %+v", d)
	}
	if d := Decide(Input{Outcome: Retryable, Attempt: 1, Now: now}); d.Status != StatusFailed {
		t.Fatalf("empty schedule means no retries: %+v", d)
	}
}

func TestJitterStaysWithinBounds(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	base := 30 * time.Second
	lo, hi := time.Duration(float64(base)*0.8), time.Duration(float64(base)*1.2)
	seenLow, seenHigh := false, false
	for i := 0; i < 10_000; i++ {
		d := Jitter(base, r.Float64)
		if d < lo || d > hi {
			t.Fatalf("jittered delay %s outside [%s, %s]", d, lo, hi)
		}
		seenLow = seenLow || d < base*9/10
		seenHigh = seenHigh || d > base*11/10
	}
	if !seenLow || !seenHigh {
		t.Fatal("jitter does not spread over the range")
	}
	if Jitter(base, func() float64 { return 0 }) != lo || Jitter(base, nil) != base {
		t.Fatal("jitter extremes")
	}
}

func TestRetryAfterExtendsButNeverShortens(t *testing.T) {
	// 429 with Retry-After longer than the schedule → wait Retry-After.
	if d := decide(Retryable, 1, 429, 90*time.Second, nil); !d.NextAttemptAt.Equal(now.Add(90 * time.Second)) {
		t.Fatalf("429 + Retry-After 90s: %s", d.NextAttemptAt.Sub(now))
	}
	// Retry-After shorter than the schedule → keep the schedule.
	if d := decide(Retryable, 2, 503, 2*time.Second, nil); !d.NextAttemptAt.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("503 + short Retry-After: %s", d.NextAttemptAt.Sub(now))
	}
	// Capped at one hour.
	if d := decide(Retryable, 1, 429, 48*time.Hour, nil); !d.NextAttemptAt.Equal(now.Add(MaxRetryAfter)) {
		t.Fatalf("cap: %s", d.NextAttemptAt.Sub(now))
	}
	// Ignored for other statuses.
	if d := decide(Retryable, 1, 500, 90*time.Second, nil); !d.NextAttemptAt.Equal(now.Add(5 * time.Second)) {
		t.Fatalf("500 must ignore Retry-After: %s", d.NextAttemptAt.Sub(now))
	}
}

func TestParseRetryAfter(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"120", 120 * time.Second, true},
		{" 5 ", 5 * time.Second, true},
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{now.Add(-time.Minute).Format(http.TimeFormat), 0, false},
		{"0", 0, false},
		{"-10", 0, false},
		{"soon", 0, false},
		{"", 0, false},
	}
	for _, tc := range cases {
		got, ok := ParseRetryAfter(tc.in, now)
		if ok != tc.ok || got != tc.want {
			t.Errorf("ParseRetryAfter(%q) = %s, %v; want %s, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
	if d, ok := ParseRetryAfter("999999999999999", now); !ok || d <= 0 {
		t.Errorf("huge value must clamp, got %s %v", d, ok)
	}
}

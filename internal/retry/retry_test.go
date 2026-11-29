package retry

import (
	"context"
	"errors"
	"fmt"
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

func TestDecide(t *testing.T) {
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	schedule := []int32{5, 30, 120, 600, 1800}

	if d := Decide(Success, nil, 1, schedule, now); d.Status != StatusDelivered {
		t.Fatalf("success: %+v", d)
	}
	d := Decide(Retryable, nil, 1, schedule, now)
	if d.Status != StatusRetryScheduled || !d.NextAttemptAt.Equal(now.Add(5*time.Second)) {
		t.Fatalf("first retry: %+v", d)
	}
	d = Decide(Retryable, nil, 5, schedule, now)
	if d.Status != StatusRetryScheduled || !d.NextAttemptAt.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("fifth retry: %+v", d)
	}
	d = Decide(Retryable, nil, 6, schedule, now)
	if d.Status != StatusFailed || d.FailureReason != ReasonMaxAttemptsExceeded {
		t.Fatalf("exhausted: %+v", d)
	}
	d = Decide(Permanent, nil, 1, schedule, now)
	if d.Status != StatusFailed || d.FailureReason != ReasonNonRetryableStatus {
		t.Fatalf("permanent: %+v", d)
	}
	d = Decide(Permanent, ErrDestinationBlocked, 1, schedule, now)
	if d.FailureReason != ReasonDestinationBlocked {
		t.Fatalf("blocked: %+v", d)
	}
	// An empty schedule means "no retries".
	if d := Decide(Retryable, nil, 1, nil, now); d.Status != StatusFailed {
		t.Fatalf("no retries: %+v", d)
	}
	if MaxAttempts(schedule) != 6 {
		t.Fatal("MaxAttempts")
	}
}

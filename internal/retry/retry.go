// Package retry decides what happens after a delivery attempt. It is pure
// (no I/O; randomness is injected), so every rule is unit-tested in isolation.
package retry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"hookflow/internal/netguard"
)

// Outcome classifies one attempt.
type Outcome string

const (
	Success   Outcome = "success"
	Retryable Outcome = "retryable_failure"
	Permanent Outcome = "permanent_failure"
	// Abandoned is recorded by the lease reaper when a worker never reported
	// a result (crash or stall).
	Abandoned Outcome = "abandoned"
)

// Failure reasons recorded on deliveries that end in "failed" (dead letter).
const (
	ReasonNonRetryableStatus  = "non_retryable_status"
	ReasonMaxAttemptsExceeded = "max_attempts_exceeded"
	ReasonDestinationBlocked  = "destination_blocked"
	ReasonLeaseExpiredMax     = "lease_expired_max_attempts"
)

// ErrDestinationBlocked marks transport errors that must not be retried
// because the destination is forbidden by the SSRF policy.
var ErrDestinationBlocked = netguard.ErrBlocked

// Policy tuning.
const (
	// JitterFraction spreads each delay uniformly over ±20 %, so thousands of
	// deliveries that failed together (e.g. during a receiver outage) do not
	// all retry in the same second and knock the receiver over again.
	JitterFraction = 0.2
	// MaxRetryAfter caps how long a receiver can push a retry out with Retry-After.
	MaxRetryAfter = time.Hour
)

// Classify maps an HTTP status code (0 if no response) and transport error
// to an outcome.
//
//	2xx                              success
//	408, 425, 429, 5xx               retryable (transient on the receiver side)
//	timeouts, connection errors      retryable
//	blocked destination (SSRF)       permanent
//	3xx (redirects are not followed) permanent
//	other 4xx                        permanent (the request itself is rejected)
func Classify(status int, err error) Outcome {
	if err != nil {
		if errors.Is(err, ErrDestinationBlocked) {
			return Permanent
		}
		return Retryable
	}
	switch {
	case status >= 200 && status < 300:
		return Success
	case status == http.StatusRequestTimeout, status == http.StatusTooEarly, status == http.StatusTooManyRequests:
		return Retryable
	case status >= 500:
		return Retryable
	default:
		return Permanent
	}
}

// MaxAttempts is the total number of attempts allowed by a schedule:
// the first attempt plus one retry per schedule entry.
func MaxAttempts(schedule []int32) int {
	return 1 + len(schedule)
}

// Status values a decision can lead to.
const (
	StatusDelivered      = "delivered"
	StatusRetryScheduled = "retry_scheduled"
	StatusFailed         = "failed"
)

// Decision is the state transition after an attempt.
type Decision struct {
	Status        string
	NextAttemptAt time.Time // only for retry_scheduled
	FailureReason string    // only for failed
}

// Input describes a finished attempt.
type Input struct {
	Outcome    Outcome
	Err        error
	StatusCode int
	Attempt    int     // 1-based number of the attempt that just finished
	Schedule   []int32 // organization retry schedule in seconds
	// RetryAfter is the receiver's Retry-After value (0 if absent).
	RetryAfter time.Duration
	Now        time.Time
	// Rand returns a uniform value in [0, 1). Nil disables jitter.
	Rand func() float64
}

// Decide returns the transition after an attempt.
//
// Retry n waits schedule[n-1] seconds, jittered by ±20 %. For 429 and 503,
// a Retry-After header extends the wait: max(jittered delay, Retry-After),
// with Retry-After capped at one hour. Retry-After never shortens the
// organization's schedule.
func Decide(in Input) Decision {
	switch in.Outcome {
	case Success:
		return Decision{Status: StatusDelivered}
	case Permanent:
		reason := ReasonNonRetryableStatus
		if errors.Is(in.Err, ErrDestinationBlocked) {
			reason = ReasonDestinationBlocked
		}
		return Decision{Status: StatusFailed, FailureReason: reason}
	}
	if in.Attempt >= MaxAttempts(in.Schedule) {
		return Decision{Status: StatusFailed, FailureReason: ReasonMaxAttemptsExceeded}
	}
	delay := Jitter(time.Duration(in.Schedule[in.Attempt-1])*time.Second, in.Rand)
	if honorsRetryAfter(in.StatusCode) && in.RetryAfter > 0 {
		delay = max(delay, min(in.RetryAfter, MaxRetryAfter))
	}
	return Decision{Status: StatusRetryScheduled, NextAttemptAt: in.Now.Add(delay)}
}

// Jitter spreads d uniformly over [d·(1−f), d·(1+f)] with f = JitterFraction.
func Jitter(d time.Duration, rnd func() float64) time.Duration {
	if rnd == nil || d <= 0 {
		return d
	}
	factor := 1 + JitterFraction*(2*rnd()-1)
	return time.Duration(float64(d) * factor)
}

func honorsRetryAfter(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
}

// ParseRetryAfter parses a Retry-After header: either delay-seconds or an
// HTTP-date (RFC 9110 §10.2.3). It returns false for absent, malformed or
// past values.
func ParseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs <= 0 {
			return 0, false
		}
		if secs > int64(MaxRetryAfter/time.Second)*24 { // absurd values: clamp before overflow
			secs = int64(MaxRetryAfter/time.Second) * 24
		}
		return time.Duration(secs) * time.Second, true
	}
	t, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	d := t.Sub(now)
	if d <= 0 {
		return 0, false
	}
	return d, true
}

// IsTimeout reports whether err is a timeout (for clearer error messages).
func IsTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

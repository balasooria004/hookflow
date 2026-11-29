// Package retry decides what happens after a delivery attempt. It is pure
// (no I/O), so every rule is unit-tested in isolation.
//
// Phase 3 provides classification and the organization's base schedule.
// Phase 4 adds jitter and Retry-After handling.
package retry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"hookflow/internal/netguard"
)

// Outcome classifies one attempt.
type Outcome string

const (
	Success   Outcome = "success"
	Retryable Outcome = "retryable_failure"
	Permanent Outcome = "permanent_failure"
)

// Failure reasons recorded on deliveries that end in "failed" (dead letter).
const (
	ReasonNonRetryableStatus  = "non_retryable_status"
	ReasonMaxAttemptsExceeded = "max_attempts_exceeded"
	ReasonDestinationBlocked  = "destination_blocked"
)

// ErrDestinationBlocked marks transport errors that must not be retried
// because the destination is forbidden by the SSRF policy.
var ErrDestinationBlocked = netguard.ErrBlocked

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

// Decide returns the transition after attempt number attempt (1-based) with
// the given outcome. schedule is the organization's retry schedule in seconds.
func Decide(outcome Outcome, err error, attempt int, schedule []int32, now time.Time) Decision {
	switch outcome {
	case Success:
		return Decision{Status: StatusDelivered}
	case Permanent:
		reason := ReasonNonRetryableStatus
		if errors.Is(err, ErrDestinationBlocked) {
			reason = ReasonDestinationBlocked
		}
		return Decision{Status: StatusFailed, FailureReason: reason}
	}
	if attempt >= MaxAttempts(schedule) {
		return Decision{Status: StatusFailed, FailureReason: ReasonMaxAttemptsExceeded}
	}
	delay := time.Duration(schedule[attempt-1]) * time.Second
	return Decision{Status: StatusRetryScheduled, NextAttemptAt: now.Add(delay)}
}

// IsTimeout reports whether err is a timeout (for clearer error messages).
func IsTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

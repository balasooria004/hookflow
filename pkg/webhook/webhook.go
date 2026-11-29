// Package webhook signs and verifies HookFlow webhook requests.
//
// HookFlow sends:
//
//	X-HookFlow-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
//
// Receivers should:
//  1. Read the raw request body (before any JSON parsing).
//  2. Call Verify with the endpoint's signing secret ("whsec_...").
//  3. Reject the request if Verify fails (respond 400/401).
//  4. Deduplicate on X-HookFlow-Event-Id: delivery is at-least-once.
//
// Including the timestamp in the signed content and rejecting old timestamps
// stops an attacker from replaying a captured request later. Comparison uses
// hmac.Equal, which runs in constant time, so the signature cannot be
// recovered byte by byte through response-timing measurements.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Header names used on every webhook request.
const (
	HeaderSignature  = "X-HookFlow-Signature"
	HeaderEventID    = "X-HookFlow-Event-Id"
	HeaderEventType  = "X-HookFlow-Event-Type"
	HeaderDeliveryID = "X-HookFlow-Delivery-Id"
	HeaderAttempt    = "X-HookFlow-Attempt"
	HeaderReplayOf   = "X-HookFlow-Replay-Of"
)

// DefaultTolerance is the maximum accepted age (or clock skew) of a signature.
const DefaultTolerance = 5 * time.Minute

// Verification errors.
var (
	ErrMissingSignature = errors.New("webhook: missing signature header")
	ErrMalformedHeader  = errors.New("webhook: malformed signature header")
	ErrTimestampExpired = errors.New("webhook: timestamp outside tolerance")
	ErrInvalidSignature = errors.New("webhook: signature mismatch")
)

// ComputeSignature returns the hex HMAC-SHA256 of "<timestamp>.<body>".
func ComputeSignature(secret string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Sign returns the value of the X-HookFlow-Signature header.
func Sign(secret string, t time.Time, body []byte) string {
	ts := t.Unix()
	return fmt.Sprintf("t=%d,v1=%s", ts, ComputeSignature(secret, ts, body))
}

// Verify checks a signature header against body. It accepts several v1
// entries (useful while a receiver rotates secrets) and succeeds if any matches.
func Verify(secret, header string, body []byte, tolerance time.Duration, now time.Time) error {
	if header == "" {
		return ErrMissingSignature
	}
	var (
		ts   int64 = -1
		sigs []string
	)
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return ErrMalformedHeader
		}
		switch k {
		case "t":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return ErrMalformedHeader
			}
			ts = n
		case "v1":
			sigs = append(sigs, v)
		}
	}
	if ts < 0 || len(sigs) == 0 {
		return ErrMalformedHeader
	}
	if d := now.Sub(time.Unix(ts, 0)); d > tolerance || d < -tolerance {
		return ErrTimestampExpired
	}
	expected := []byte(ComputeSignature(secret, ts, body))
	for _, s := range sigs {
		if hmac.Equal(expected, []byte(s)) {
			return nil
		}
	}
	return ErrInvalidSignature
}

// VerifyRequest reads up to maxBody bytes of r's body, verifies its signature
// and returns the raw body for further processing.
func VerifyRequest(r *http.Request, secret string, maxBody int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return nil, fmt.Errorf("webhook: read body: %w", err)
	}
	if int64(len(body)) > maxBody {
		return nil, errors.New("webhook: body too large")
	}
	if err := Verify(secret, r.Header.Get(HeaderSignature), body, DefaultTolerance, time.Now()); err != nil {
		return nil, err
	}
	return body, nil
}

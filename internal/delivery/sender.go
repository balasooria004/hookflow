package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"hookflow/internal/retry"
	"hookflow/pkg/webhook"
)

const (
	// maxResponseBodyStored bounds how much of a receiver's response is kept.
	maxResponseBodyStored = 4 << 10
	// maxResponseBodyDrained bounds how much more is read so the connection
	// can be reused; anything larger is abandoned.
	maxResponseBodyDrained = 64 << 10
	maxHeaderValueStored   = 256
	maxHeadersStored       = 30
	userAgent              = "HookFlow/1.0"
)

// Payload is the JSON body of every webhook request. It is identical for
// every attempt and replay of the same event, so receivers can deduplicate
// and the signature only changes with the timestamp.
type Payload struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
	Metadata  json.RawMessage `json:"metadata"`
}

// Result is the outcome of one HTTP attempt.
type Result struct {
	StatusCode      int
	ResponseHeaders map[string]string
	ResponseBody    string
	RequestHeaders  map[string]string
	// RetryAfter is the parsed Retry-After response header (0 if absent).
	RetryAfter time.Duration
	Err        error
	StartedAt  time.Time
	Duration   time.Duration
}

// Sender signs and sends webhook requests.
type Sender struct {
	client *http.Client
	now    func() time.Time
}

// NewSender returns a Sender using client, which must enforce the SSRF
// policy (see netguard.Policy.NewHTTPClient).
func NewSender(client *http.Client) *Sender {
	return &Sender{client: client, now: time.Now}
}

// Send performs one delivery attempt.
func (s *Sender) Send(ctx context.Context, j *Job, secret string) Result {
	res := Result{StartedAt: s.now()}
	body, err := json.Marshal(Payload{
		ID: j.EventID, Type: j.EventType, CreatedAt: j.EventCreatedAt.UTC(),
		Data: j.EventData, Metadata: j.EventMetadata,
	})
	if err != nil {
		res.Err = fmt.Errorf("encode payload: %w", err)
		return res
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.URL, bytes.NewReader(body))
	if err != nil {
		res.Err = fmt.Errorf("build request: %w", err)
		return res
	}
	h := req.Header
	h.Set("Content-Type", "application/json")
	h.Set("User-Agent", userAgent)
	h.Set(webhook.HeaderEventID, j.EventID.String())
	h.Set(webhook.HeaderEventType, j.EventType)
	h.Set(webhook.HeaderDeliveryID, j.DeliveryID.String())
	h.Set(webhook.HeaderAttempt, strconv.Itoa(j.Attempt))
	if j.ReplayOf != nil {
		h.Set(webhook.HeaderReplayOf, j.ReplayOf.String())
	}
	h.Set(webhook.HeaderSignature, webhook.Sign(secret, s.now(), body))

	res.RequestHeaders = make(map[string]string, len(h))
	for k := range h {
		res.RequestHeaders[k] = h.Get(k)
	}

	start := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		res.Duration = time.Since(start)
		res.Err = describe(err)
		return res
	}
	defer resp.Body.Close()

	stored, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyStored))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyDrained))
	res.Duration = time.Since(start)
	res.StatusCode = resp.StatusCode
	res.ResponseBody = sanitizeUTF8(stored)
	res.ResponseHeaders = summarizeHeaders(resp.Header)
	if d, ok := retry.ParseRetryAfter(resp.Header.Get("Retry-After"), s.now()); ok {
		res.RetryAfter = d
	}
	return res
}

// describe turns transport errors into readable messages while keeping the
// original error chain (for retry classification).
func describe(err error) error {
	switch {
	case retry.IsTimeout(err):
		return fmt.Errorf("request timed out: %w", err)
	default:
		return err
	}
}

func summarizeHeaders(h http.Header) map[string]string {
	out := make(map[string]string, min(len(h), maxHeadersStored))
	for k, v := range h {
		if len(out) >= maxHeadersStored {
			break
		}
		val := strings.Join(v, ", ")
		if len(val) > maxHeaderValueStored {
			val = val[:maxHeaderValueStored]
		}
		out[k] = val
	}
	return out
}

// sanitizeUTF8 makes arbitrary response bytes safe to store in a TEXT column.
func sanitizeUTF8(b []byte) string {
	s := strings.ToValidUTF8(string(b), "�")
	return strings.ReplaceAll(s, "\x00", "")
}

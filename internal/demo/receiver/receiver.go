// Package receiver implements the demo webhook receivers (ShopSphere's
// payment analytics, inventory, shipping and notification services).
//
// Each receiver does what a well-behaved production receiver should:
//   - verifies the HookFlow signature (HMAC-SHA256, 5-minute window) and
//     rejects forged or replayed requests with 401;
//   - deduplicates on X-HookFlow-Event-Id, because delivery is at-least-once:
//     a duplicate is acknowledged (2xx) but not processed again;
//   - acknowledges quickly.
//
// For demonstrations, an admin API switches the receiver's behaviour at
// runtime to simulate failures: HTTP 500, 429 with Retry-After, slow
// responses, dropped connections (the process looks down) or random errors.
package receiver

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"hookflow/pkg/webhook"
)

// Mode is a simulated behaviour.
type Mode string

const (
	ModeOK       Mode = "ok"
	ModeError    Mode = "error"    // 500
	ModeThrottle Mode = "throttle" // 429 + Retry-After
	ModeSlow     Mode = "slow"     // respond after a delay
	ModeDown     Mode = "down"     // drop the connection without a response
	ModeFlaky    Mode = "flaky"    // 500 with probability FailRate
)

// Behavior is the receiver's current simulated behaviour.
type Behavior struct {
	Mode Mode `json:"mode"`
	// Until reverts the behaviour to ok at this time (zero: no expiry).
	Until      time.Time `json:"until,omitempty"`
	DelayMS    int       `json:"delay_ms,omitempty"`
	RetryAfter int       `json:"retry_after_seconds,omitempty"`
	FailRate   float64   `json:"fail_rate,omitempty"`
}

// ProcessedEvent is a business event the receiver handled.
type ProcessedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	DeliveryID string    `json:"delivery_id"`
	Attempt    string    `json:"attempt"`
	Replay     bool      `json:"replay"`
	Summary    string    `json:"summary"`
	At         time.Time `json:"at"`
}

// Stats summarizes what the receiver has seen.
type Stats struct {
	Name              string           `json:"name"`
	Behavior          Behavior         `json:"behavior"`
	SecretConfigured  bool             `json:"secret_configured"`
	Requests          int              `json:"requests"`
	Processed         int              `json:"processed"`
	DuplicatesIgnored int              `json:"duplicates_ignored"`
	RejectedSignature int              `json:"rejected_signature"`
	SimulatedFailures int              `json:"simulated_failures"`
	Recent            []ProcessedEvent `json:"recent"`
}

// Receiver is one demo service.
type Receiver struct {
	name   string
	logger *slog.Logger
	now    func() time.Time

	mu       sync.Mutex
	secret   string
	behavior Behavior
	seen     map[string]bool // processed event ids (deduplication)
	stats    Stats
}

// New returns a receiver called name (e.g. "inventory-service").
func New(name string, logger *slog.Logger) *Receiver {
	return &Receiver{
		name: name, logger: logger.With("service", name), now: time.Now,
		behavior: Behavior{Mode: ModeOK}, seen: map[string]bool{},
		stats: Stats{Name: name, Recent: []ProcessedEvent{}},
	}
}

// SetSecret configures the endpoint signing secret (whsec_...).
func (rc *Receiver) SetSecret(secret string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.secret = secret
}

// SetBehavior changes the simulated behaviour.
func (rc *Receiver) SetBehavior(b Behavior) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if b.Mode == "" {
		b.Mode = ModeOK
	}
	rc.behavior = b
	rc.logger.Info("behaviour changed", "mode", b.Mode, "until", b.Until)
}

func (rc *Receiver) currentBehavior() Behavior {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if !rc.behavior.Until.IsZero() && rc.now().After(rc.behavior.Until) {
		rc.behavior = Behavior{Mode: ModeOK}
		rc.logger.Info("simulated failure ended; back to normal")
	}
	return rc.behavior
}

// Snapshot returns the current statistics.
func (rc *Receiver) Snapshot() Stats {
	b := rc.currentBehavior()
	rc.mu.Lock()
	defer rc.mu.Unlock()
	s := rc.stats
	s.Behavior = b
	s.SecretConfigured = rc.secret != ""
	s.Recent = append([]ProcessedEvent(nil), rc.stats.Recent...)
	return s
}

// ServeHTTP handles webhook deliveries.
func (rc *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	rc.mu.Lock()
	rc.stats.Requests++
	rc.mu.Unlock()

	// Simulated failures come first: a crashed or overloaded service fails
	// before it can look at the request.
	b := rc.currentBehavior()
	switch b.Mode {
	case ModeDown:
		rc.countFailure()
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close() // the client sees a connection reset / EOF
				return
			}
		}
		http.Error(w, "service down", http.StatusServiceUnavailable)
		return
	case ModeError:
		rc.countFailure()
		http.Error(w, "internal error (simulated)", http.StatusInternalServerError)
		return
	case ModeThrottle:
		rc.countFailure()
		w.Header().Set("Retry-After", strconv.Itoa(max(b.RetryAfter, 1)))
		http.Error(w, "rate limited (simulated)", http.StatusTooManyRequests)
		return
	case ModeFlaky:
		if rand.Float64() < b.FailRate {
			rc.countFailure()
			http.Error(w, "flaky failure (simulated)", http.StatusInternalServerError)
			return
		}
	case ModeSlow:
		time.Sleep(time.Duration(b.DelayMS) * time.Millisecond)
	}

	rc.mu.Lock()
	secret := rc.secret
	rc.mu.Unlock()
	if secret == "" {
		// Not configured yet: ask HookFlow to retry later.
		http.Error(w, "signing secret not configured", http.StatusServiceUnavailable)
		return
	}
	body, err := webhook.VerifyRequest(r, secret, 1<<20)
	if err != nil {
		rc.mu.Lock()
		rc.stats.RejectedSignature++
		rc.mu.Unlock()
		rc.logger.Warn("rejected webhook", "reason", err)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}

	var payload struct {
		ID   string         `json:"id"`
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.ID == "" {
		http.Error(w, "malformed payload", http.StatusBadRequest)
		return
	}
	ev := ProcessedEvent{
		EventID: payload.ID, EventType: payload.Type,
		DeliveryID: r.Header.Get(webhook.HeaderDeliveryID), Attempt: r.Header.Get(webhook.HeaderAttempt),
		Replay: r.Header.Get(webhook.HeaderReplayOf) != "", At: rc.now(),
	}

	rc.mu.Lock()
	if rc.seen[payload.ID] {
		rc.stats.DuplicatesIgnored++
		rc.mu.Unlock()
		rc.logger.Info("duplicate event ignored (already processed)", "event_id", payload.ID, "event_type", payload.Type,
			"attempt", ev.Attempt, "replay", ev.Replay)
		w.WriteHeader(http.StatusOK)
		return
	}
	rc.seen[payload.ID] = true
	ev.Summary = describe(rc.name, payload.Type, payload.Data)
	rc.stats.Processed++
	rc.stats.Recent = append(rc.stats.Recent, ev)
	if len(rc.stats.Recent) > 50 {
		rc.stats.Recent = rc.stats.Recent[len(rc.stats.Recent)-50:]
	}
	rc.mu.Unlock()

	rc.logger.Info(ev.Summary, "event_id", payload.ID, "event_type", payload.Type, "attempt", ev.Attempt, "replay", ev.Replay)
	w.WriteHeader(http.StatusOK)
}

func (rc *Receiver) countFailure() {
	rc.mu.Lock()
	rc.stats.SimulatedFailures++
	rc.mu.Unlock()
}

// describe turns an event into the business action this service performs.
func describe(service, eventType string, data map[string]any) string {
	order, _ := data["order_id"].(string)
	switch service {
	case "payment-analytics":
		return fmt.Sprintf("recorded %s for %s (%v %v)", eventType, order, data["amount"], data["currency"])
	case "inventory-service":
		switch eventType {
		case "inventory.reserved":
			return fmt.Sprintf("confirmed stock reservation for %s", order)
		case "order.cancelled":
			return fmt.Sprintf("released stock for cancelled %s", order)
		default:
			return fmt.Sprintf("prepared picking list for %s", order)
		}
	case "shipping-provider":
		return fmt.Sprintf("booked %v pickup for %s (shipment %v)", data["carrier"], order, data["shipment_id"])
	case "notification-service":
		return fmt.Sprintf("emailed %v about %s for %s", data["customer_email"], eventType, order)
	}
	return fmt.Sprintf("processed %s for %s", eventType, order)
}

// AdminHandler serves the demo control API (bind it to an internal port only):
//
//	GET  /admin/state                 statistics and current behaviour
//	POST /admin/secret  {"secret"}    configure the signing secret
//	POST /admin/mode    {"mode","for","delay_ms","retry_after_seconds","fail_rate"}
//	POST /admin/reset                 clear statistics and deduplication state
func (rc *Receiver) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, rc.Snapshot())
	})
	mux.HandleFunc("POST /admin/secret", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Secret string `json:"secret"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Secret == "" {
			http.Error(w, "secret required", http.StatusBadRequest)
			return
		}
		rc.SetSecret(in.Secret)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /admin/mode", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Mode       Mode    `json:"mode"`
			For        string  `json:"for"`
			DelayMS    int     `json:"delay_ms"`
			RetryAfter int     `json:"retry_after_seconds"`
			FailRate   float64 `json:"fail_rate"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		b, err := buildBehavior(in.Mode, in.For, in.DelayMS, in.RetryAfter, in.FailRate, rc.now())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rc.SetBehavior(b)
		writeJSON(w, http.StatusOK, b)
	})
	mux.HandleFunc("POST /admin/reset", func(w http.ResponseWriter, r *http.Request) {
		rc.mu.Lock()
		rc.seen = map[string]bool{}
		rc.stats = Stats{Name: rc.name, Recent: []ProcessedEvent{}}
		rc.behavior = Behavior{Mode: ModeOK}
		rc.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func buildBehavior(mode Mode, forDur string, delayMS, retryAfter int, failRate float64, now time.Time) (Behavior, error) {
	switch mode {
	case ModeOK, ModeError, ModeThrottle, ModeSlow, ModeDown, ModeFlaky:
	default:
		return Behavior{}, errors.New("mode must be ok, error, throttle, slow, down or flaky")
	}
	b := Behavior{Mode: mode, DelayMS: delayMS, RetryAfter: retryAfter, FailRate: failRate}
	if forDur != "" {
		d, err := time.ParseDuration(forDur)
		if err != nil || d <= 0 {
			return Behavior{}, errors.New("for must be a positive duration such as 10s")
		}
		b.Until = now.Add(d)
	}
	return b, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

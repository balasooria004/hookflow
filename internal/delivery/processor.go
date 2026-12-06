package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"hookflow/internal/ratelimit"
	"hookflow/internal/retry"
	"hookflow/internal/secrets"
)

// Cancellation reasons for deliveries that are skipped without an attempt.
const (
	ReasonEndpointDisabled = "endpoint_disabled"
	ReasonEndpointDeleted  = "endpoint_deleted"
)

// recordTimeout bounds the database write after an attempt. It uses a
// context detached from shutdown so a finished HTTP call is always recorded.
const recordTimeout = 10 * time.Second

// Processor runs the full lifecycle of one delivery attempt.
type Processor struct {
	store         *Store
	sender        *Sender
	cipher        *secrets.Cipher
	limiter       *Limiter
	rateLimiter   RateLimiter
	metrics       *Metrics
	logger        *slog.Logger
	workerID      string
	leaseDuration time.Duration
	deferDelay    time.Duration
	now           func() time.Time
}

// RateLimiter enforces per-endpoint delivery rates across worker processes
// (implemented by ratelimit.TokenBucket).
type RateLimiter interface {
	Allow(ctx context.Context, key string, ratePerSecond int) ratelimit.Decision
}

// ProcessorConfig configures a Processor.
type ProcessorConfig struct {
	WorkerID      string
	LeaseDuration time.Duration
	// DeferDelay is how long a delivery waits when its endpoint is at capacity.
	DeferDelay time.Duration
	// RateLimiter enforces endpoint rate limits; nil disables them.
	RateLimiter RateLimiter
}

// NewProcessor returns a Processor.
func NewProcessor(store *Store, sender *Sender, cipher *secrets.Cipher, limiter *Limiter, m *Metrics,
	logger *slog.Logger, cfg ProcessorConfig) *Processor {
	if cfg.DeferDelay <= 0 {
		cfg.DeferDelay = time.Second
	}
	return &Processor{
		store: store, sender: sender, cipher: cipher, limiter: limiter, rateLimiter: cfg.RateLimiter, metrics: m, logger: logger,
		workerID: cfg.WorkerID, leaseDuration: cfg.LeaseDuration, deferDelay: cfg.DeferDelay, now: time.Now,
	}
}

// Process claims and delivers one delivery. ctx governs the HTTP request;
// the result is recorded even if ctx is cancelled during shutdown.
func (p *Processor) Process(ctx context.Context, id uuid.UUID) error {
	if ctx.Err() != nil {
		return ctx.Err() // shutting down: do not start new work
	}
	job, err := p.store.Claim(ctx, id, p.workerID, p.leaseDuration)
	if errors.Is(err, ErrNotClaimable) {
		// Duplicate stream message, already handled, or not due yet: expected.
		p.metrics.ClaimConflicts.Inc()
		return nil
	}
	if err != nil {
		return err
	}
	log := p.logger.With("delivery_id", job.DeliveryID, "event_id", job.EventID,
		"endpoint_id", job.EndpointID, "attempt", job.Attempt)

	recordCtx, cancel := context.WithTimeout(withWorkerID(context.WithoutCancel(ctx), p.workerID), recordTimeout)
	defer cancel()

	// The endpoint may have been disabled or deleted after the delivery was created.
	if job.EndpointDeleted || !job.EndpointEnabled {
		reason := ReasonEndpointDisabled
		if job.EndpointDeleted {
			reason = ReasonEndpointDeleted
		}
		p.metrics.Transitions.WithLabelValues("cancelled").Inc()
		return p.ignoreLeaseLost(log, p.store.Cancel(recordCtx, job, reason))
	}

	if !p.limiter.TryAcquire(job.EndpointID, job.MaxConcurrency) {
		p.metrics.Deferred.Inc()
		return p.ignoreLeaseLost(log, p.store.Defer(recordCtx, job, p.deferDelay))
	}
	defer p.limiter.Release(job.EndpointID)

	if job.RateLimitPerSecond != nil && p.rateLimiter != nil {
		d := p.rateLimiter.Allow(ctx, "endpoint:"+job.EndpointID.String(), *job.RateLimitPerSecond)
		if d.Degraded {
			p.metrics.RateLimitLocal.Inc()
		}
		if !d.Allowed {
			// Postpone without consuming an attempt. The extra random delay
			// spreads a backlog of rate-limited deliveries over time instead
			// of having them all come back at the same instant.
			p.metrics.RateLimited.Inc()
			delay := d.RetryAfter + time.Duration(rand.Int64N(int64(min(max(d.RetryAfter, 100*time.Millisecond), time.Second))))
			return p.ignoreLeaseLost(log, p.store.Defer(recordCtx, job, delay))
		}
	}

	var res Result
	secret, err := p.cipher.Decrypt(job.SecretCiphertext, job.SecretKeyVersion, job.EndpointID[:])
	if err != nil {
		// Misconfiguration (wrong ENCRYPTION_KEY). Treated as a retryable
		// failure so the delivery is retried after the key is fixed rather
		// than lost; it remains visible in the attempt history.
		res = Result{StartedAt: p.now(), Err: fmt.Errorf("signing secret could not be decrypted: %w", err)}
		log.Error("cannot decrypt endpoint signing secret", "error", err)
	} else {
		res = p.sender.Send(ctx, job, string(secret))
	}

	outcome := retry.Classify(res.StatusCode, res.Err)
	decision := retry.Decide(retry.Input{
		Outcome: outcome, Err: res.Err, StatusCode: res.StatusCode, Attempt: job.Attempt,
		Schedule: job.RetrySchedule, RetryAfter: res.RetryAfter, Now: p.now(), Rand: rand.Float64,
	})

	errText := ""
	if res.Err != nil {
		errText = res.Err.Error()
	}
	err = p.store.Complete(recordCtx, job, AttemptRecord{
		Outcome:         outcome,
		RequestURL:      job.URL,
		RequestHeaders:  res.RequestHeaders,
		ResponseStatus:  res.StatusCode,
		ResponseHeaders: res.ResponseHeaders,
		ResponseBody:    res.ResponseBody,
		Error:           errText,
		Duration:        res.Duration,
		StartedAt:       res.StartedAt,
	}, decision)
	if err != nil {
		return p.ignoreLeaseLost(log, err)
	}

	p.metrics.Attempts.WithLabelValues(string(outcome)).Inc()
	p.metrics.Duration.Observe(res.Duration.Seconds())
	p.metrics.Transitions.WithLabelValues(decision.Status).Inc()
	log.Info("delivery attempt recorded",
		"outcome", outcome, "status_code", res.StatusCode, "duration_ms", res.Duration.Milliseconds(),
		"next_status", decision.Status, "failure_reason", decision.FailureReason, "error", errText)
	return nil
}

func (p *Processor) ignoreLeaseLost(log *slog.Logger, err error) error {
	if errors.Is(err, ErrLeaseLost) {
		p.metrics.LeaseLost.Inc()
		log.Warn("lease lost before result was recorded; result discarded")
		return nil
	}
	return err
}

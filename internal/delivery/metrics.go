package delivery

import (
	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/metrics"
)

// Metrics instruments the delivery engine.
type Metrics struct {
	Attempts       *prometheus.CounterVec
	Duration       prometheus.Histogram
	Transitions    *prometheus.CounterVec
	ClaimConflicts prometheus.Counter
	LeaseLost      prometheus.Counter
	Deferred       prometheus.Counter
	RateLimited    prometheus.Counter
	RateLimitLocal prometheus.Counter
	InFlight       prometheus.Gauge
	PoolSize       prometheus.Gauge
}

// NewMetrics registers delivery metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	ns, sub := metrics.Namespace, "delivery"
	m := &Metrics{
		Attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "attempts_total",
			Help: "Delivery attempts by outcome (success, retryable_failure, permanent_failure).",
		}, []string{"outcome"}),
		Duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: sub, Name: "attempt_duration_seconds",
			Help:    "Latency of delivery HTTP attempts.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}),
		Transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "transitions_total",
			Help: "Delivery state transitions after an attempt or skip.",
		}, []string{"status"}),
		ClaimConflicts: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "claim_conflicts_total",
			Help: "Dispatched deliveries that were already claimed, finished or not yet due.",
		}),
		LeaseLost: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "lease_lost_total",
			Help: "Results discarded because the worker no longer held the lease.",
		}),
		Deferred: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "deferred_total",
			Help: "Deliveries handed back because the endpoint was at its concurrency limit.",
		}),
		RateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "rate_limited_total",
			Help: "Deliveries postponed by their endpoint's rate limit (no attempt consumed).",
		}),
		RateLimitLocal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "rate_limit_fallback_total",
			Help: "Rate-limit checks decided by the in-process fallback because Redis was unavailable.",
		}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Subsystem: sub, Name: "workers_busy",
			Help: "Worker goroutines currently processing a delivery.",
		}),
		PoolSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Subsystem: sub, Name: "workers_total",
			Help: "Configured worker pool size.",
		}),
	}
	reg.MustRegister(m.Attempts, m.Duration, m.Transitions, m.ClaimConflicts, m.LeaseLost, m.Deferred,
		m.RateLimited, m.RateLimitLocal, m.InFlight, m.PoolSize)
	return m
}

// Package analytics serves organization- and endpoint-level delivery
// statistics from the hourly rollups (delivery_stats_hourly,
// event_stats_hourly). Queries read a few rows per hour of the requested
// window; they never scan event or attempt history.
//
// Granularity is one hour: the window start is rounded down to the hour.
package analytics

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
	"hookflow/internal/stats"
)

const (
	defaultWindow = 24 * time.Hour
	maxWindow     = 90 * 24 * time.Hour
)

// Window is the time range of a report.
type Window struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// Delivery holds delivery counters and latency for a window.
type Delivery struct {
	Attempts           int64 `json:"attempts"`
	SuccessfulAttempts int64 `json:"successful_attempts"`
	FailedAttempts     int64 `json:"failed_attempts"`
	Retries            int64 `json:"retries"`
	Delivered          int64 `json:"delivered"`
	DeadLettered       int64 `json:"dead_lettered"`
	// SuccessRate is delivered / (delivered + dead_lettered): the share of
	// deliveries that finished successfully, retries included.
	SuccessRate *float64 `json:"success_rate"`
	// AttemptSuccessRate is successful_attempts / attempts.
	AttemptSuccessRate *float64 `json:"attempt_success_rate"`
	AvgLatencyMS       *float64 `json:"avg_latency_ms"`
	P50LatencyMS       *float64 `json:"p50_latency_ms"`
	P95LatencyMS       *float64 `json:"p95_latency_ms"`
	P99LatencyMS       *float64 `json:"p99_latency_ms"`
}

// Backlog is the live queue state (not windowed).
type Backlog struct {
	Due             int64 `json:"due"`               // ready to be attempted now
	Scheduled       int64 `json:"scheduled"`         // waiting for a retry time
	InFlight        int64 `json:"in_flight"`         // being attempted
	OpenDeadLetters int64 `json:"open_dead_letters"` // failed and not dismissed
}

// Point is one hour of the overview time series.
type Point struct {
	Hour         time.Time `json:"hour"`
	Events       int64     `json:"events"`
	Attempts     int64     `json:"attempts"`
	Delivered    int64     `json:"delivered"`
	DeadLettered int64     `json:"dead_lettered"`
}

// Overview is the organization-level report.
type Overview struct {
	Window         Window   `json:"window"`
	EventsReceived int64    `json:"events_received"`
	Delivery       Delivery `json:"delivery"`
	Backlog        Backlog  `json:"backlog"`
	Series         []Point  `json:"series"`
}

// EndpointStats is the report for one endpoint.
type EndpointStats struct {
	EndpointID          uuid.UUID  `json:"endpoint_id"`
	Name                string     `json:"name"`
	Enabled             bool       `json:"enabled"`
	ConsecutiveFailures int32      `json:"consecutive_failures"`
	LastSuccessAt       *time.Time `json:"last_success_at"`
	LastFailureAt       *time.Time `json:"last_failure_at"`
	Delivery            Delivery   `json:"delivery"`
	Backlog             Backlog    `json:"backlog"`
}

// Service computes reports.
type Service struct {
	pool *pgxpool.Pool
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

type counters struct {
	attempts, successes, retryable, permanent, retries, delivered, deadLettered, latencySum int64
	buckets                                                                                 []int64
}

func (c counters) toDelivery() Delivery {
	d := Delivery{
		Attempts: c.attempts, SuccessfulAttempts: c.successes, FailedAttempts: c.retryable + c.permanent,
		Retries: c.retries, Delivered: c.delivered, DeadLettered: c.deadLettered,
	}
	if done := c.delivered + c.deadLettered; done > 0 {
		d.SuccessRate = ratio(c.delivered, done)
	}
	if c.attempts > 0 {
		d.AttemptSuccessRate = ratio(c.successes, c.attempts)
		avg := math.Round(float64(c.latencySum)/float64(c.attempts)*10) / 10
		p50, p95, p99 := stats.Percentile(c.buckets, 0.50), stats.Percentile(c.buckets, 0.95), stats.Percentile(c.buckets, 0.99)
		d.AvgLatencyMS, d.P50LatencyMS, d.P95LatencyMS, d.P99LatencyMS = &avg, &p50, &p95, &p99
	}
	return d
}

func ratio(a, b int64) *float64 {
	r := math.Round(float64(a)/float64(b)*10000) / 10000
	return &r
}

// statsSelect aggregates the rollup rows of one organization in a window,
// summing latency buckets element-wise. Grouping is supplied by the caller.
const statsSelect = `
	SELECT %s
	       coalesce(sum(attempts), 0), coalesce(sum(successes), 0), coalesce(sum(retryable_failures), 0),
	       coalesce(sum(permanent_failures), 0), coalesce(sum(retries), 0), coalesce(sum(delivered), 0),
	       coalesce(sum(dead_lettered), 0), coalesce(sum(latency_sum_ms), 0),
	       ARRAY(SELECT coalesce(sum(b.v), 0)::bigint
	               FROM delivery_stats_hourly s2,
	                    unnest(s2.latency_buckets) WITH ORDINALITY AS b(v, i)
	              WHERE s2.organization_id = $1 AND s2.bucket_start >= $2 AND s2.bucket_start < $3 %s
	              GROUP BY b.i ORDER BY b.i)
	  FROM delivery_stats_hourly s
	 WHERE s.organization_id = $1 AND s.bucket_start >= $2 AND s.bucket_start < $3`

// Overview returns the organization report for w.
func (s *Service) Overview(ctx context.Context, p auth.Principal, w Window) (Overview, error) {
	o := Overview{Window: w, Series: []Point{}}

	var c counters
	if err := s.pool.QueryRow(ctx, fmt.Sprintf(statsSelect, "", ""), p.OrganizationID, w.From, w.To).
		Scan(&c.attempts, &c.successes, &c.retryable, &c.permanent, &c.retries, &c.delivered, &c.deadLettered,
			&c.latencySum, &c.buckets); err != nil {
		return o, fmt.Errorf("delivery stats: %w", err)
	}
	o.Delivery = c.toDelivery()

	if err := s.pool.QueryRow(ctx, `
		SELECT coalesce(sum(events), 0) FROM event_stats_hourly
		 WHERE organization_id = $1 AND bucket_start >= $2 AND bucket_start < $3`,
		p.OrganizationID, w.From, w.To).Scan(&o.EventsReceived); err != nil {
		return o, fmt.Errorf("event stats: %w", err)
	}

	backlog, err := s.backlog(ctx, p.OrganizationID, nil)
	if err != nil {
		return o, err
	}
	o.Backlog = backlog

	rows, err := s.pool.Query(ctx, `
		SELECT hour, sum(events), sum(attempts), sum(delivered), sum(dead_lettered) FROM (
		    SELECT bucket_start AS hour, events, 0 AS attempts, 0 AS delivered, 0 AS dead_lettered
		      FROM event_stats_hourly WHERE organization_id = $1 AND bucket_start >= $2 AND bucket_start < $3
		    UNION ALL
		    SELECT bucket_start, 0, attempts, delivered, dead_lettered
		      FROM delivery_stats_hourly WHERE organization_id = $1 AND bucket_start >= $2 AND bucket_start < $3
		) x GROUP BY hour ORDER BY hour`, p.OrganizationID, w.From, w.To)
	if err != nil {
		return o, fmt.Errorf("series: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pt Point
		if err := rows.Scan(&pt.Hour, &pt.Events, &pt.Attempts, &pt.Delivered, &pt.DeadLettered); err != nil {
			return o, fmt.Errorf("scan series: %w", err)
		}
		o.Series = append(o.Series, pt)
	}
	return o, rows.Err()
}

// Endpoints returns per-endpoint reports for w, including endpoints with no
// traffic in the window.
func (s *Service) Endpoints(ctx context.Context, p auth.Principal, w Window) ([]EndpointStats, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, enabled, consecutive_failures, last_success_at, last_failure_at
		  FROM webhook_endpoints WHERE organization_id = $1 AND deleted_at IS NULL ORDER BY created_at`,
		p.OrganizationID)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	var out []EndpointStats
	for rows.Next() {
		var e EndpointStats
		if err := rows.Scan(&e.EndpointID, &e.Name, &e.Enabled, &e.ConsecutiveFailures, &e.LastSuccessAt, &e.LastFailureAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		out = append(out, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for i := range out {
		id := out[i].EndpointID
		var c counters
		if err := s.pool.QueryRow(ctx,
			fmt.Sprintf(statsSelect, "", "AND s2.endpoint_id = $4")+" AND s.endpoint_id = $4",
			p.OrganizationID, w.From, w.To, id).
			Scan(&c.attempts, &c.successes, &c.retryable, &c.permanent, &c.retries, &c.delivered, &c.deadLettered,
				&c.latencySum, &c.buckets); err != nil {
			return nil, fmt.Errorf("endpoint stats: %w", err)
		}
		out[i].Delivery = c.toDelivery()
		if out[i].Backlog, err = s.backlog(ctx, p.OrganizationID, &id); err != nil {
			return nil, err
		}
	}
	if out == nil {
		out = []EndpointStats{}
	}
	return out, nil
}

// backlog counts live work. The organization/status index and the partial
// dead-letter index keep this proportional to the backlog, not to history.
func (s *Service) backlog(ctx context.Context, orgID uuid.UUID, endpointID *uuid.UUID) (Backlog, error) {
	var b Backlog
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status IN ('pending', 'retry_scheduled') AND next_attempt_at <= now()),
		       count(*) FILTER (WHERE status = 'retry_scheduled' AND next_attempt_at > now()),
		       count(*) FILTER (WHERE status = 'processing')
		  FROM deliveries
		 WHERE organization_id = $1 AND status IN ('pending', 'processing', 'retry_scheduled')
		   AND ($2::uuid IS NULL OR endpoint_id = $2)`, orgID, endpointID).Scan(&b.Due, &b.Scheduled, &b.InFlight)
	if err != nil {
		return b, fmt.Errorf("backlog: %w", err)
	}
	err = s.pool.QueryRow(ctx, `
		SELECT count(*) FROM deliveries
		 WHERE organization_id = $1 AND status = 'failed' AND dismissed_at IS NULL
		   AND ($2::uuid IS NULL OR endpoint_id = $2)`, orgID, endpointID).Scan(&b.OpenDeadLetters)
	if err != nil {
		return b, fmt.Errorf("open dead letters: %w", err)
	}
	return b, nil
}

// ParseWindow reads ?from= and ?to= (RFC 3339). Defaults: the last 24 hours.
// from is rounded down to the hour (rollup granularity).
func ParseWindow(r *http.Request, now time.Time) (Window, error) {
	q := r.URL.Query()
	w := Window{To: now.UTC(), From: now.UTC().Add(-defaultWindow)}
	var fe apperr.Fields
	if s := q.Get("to"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			fe.Add("to", "must be an RFC 3339 timestamp")
		} else {
			w.To = t.UTC()
		}
	}
	if s := q.Get("from"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			fe.Add("from", "must be an RFC 3339 timestamp")
		} else {
			w.From = t.UTC()
		}
	} else if q.Get("to") != "" {
		w.From = w.To.Add(-defaultWindow)
	}
	w.From = w.From.Truncate(time.Hour)
	if len(fe) == 0 {
		if !w.To.After(w.From) {
			fe.Add("to", "must be after from")
		} else if w.To.Sub(w.From) > maxWindow {
			fe.Add("from", "the window must be at most 90 days")
		}
	}
	return w, fe.Err()
}

// Handler exposes analytics over HTTP.
type Handler struct {
	svc    *Service
	logger *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, logger *slog.Logger) *Handler {
	return &Handler{svc: svc, logger: logger}
}

// Overview handles GET /api/v1/analytics/overview?from=&to=
func (h *Handler) Overview(w http.ResponseWriter, r *http.Request) {
	win, err := ParseWindow(r, time.Now())
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	o, err := h.svc.Overview(r.Context(), auth.MustPrincipal(r.Context()), win)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, o)
}

// Endpoints handles GET /api/v1/analytics/endpoints?from=&to=
func (h *Handler) Endpoints(w http.ResponseWriter, r *http.Request) {
	win, err := ParseWindow(r, time.Now())
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	eps, err := h.svc.Endpoints(r.Context(), auth.MustPrincipal(r.Context()), win)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"window": win, "data": eps})
}

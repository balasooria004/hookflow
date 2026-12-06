package events

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hookflow/internal/apperr"
	"hookflow/internal/auth"
	"hookflow/internal/httpx"
	"hookflow/internal/metrics"
)

// Handler exposes the event service over HTTP.
type Handler struct {
	svc             *Service
	logger          *slog.Logger
	maxPayloadBytes int64
	ingested        *prometheus.CounterVec
}

// NewHandler returns a Handler. maxPayloadBytes bounds the request body.
func NewHandler(svc *Service, logger *slog.Logger, maxPayloadBytes int64, reg prometheus.Registerer) *Handler {
	ingested := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "events", Name: "ingested_total",
		Help: "Event ingestion requests by result (created, duplicate, rejected).",
	}, []string{"result"})
	reg.MustRegister(ingested)
	return &Handler{svc: svc, logger: logger, maxPayloadBytes: maxPayloadBytes, ingested: ingested}
}

// Ingest handles POST /api/v1/events.
//
//	202 Accepted  new event persisted, deliveries scheduled
//	200 OK        idempotent replay of an earlier identical request
//	              (header Idempotent-Replayed: true)
func (h *Handler) Ingest(w http.ResponseWriter, r *http.Request) {
	var in IngestInput
	if err := httpx.DecodeJSON(w, r, &in, h.maxPayloadBytes); err != nil {
		h.ingested.WithLabelValues("rejected").Inc()
		httpx.WriteDecodeError(w, r, err)
		return
	}
	res, err := h.svc.Ingest(r.Context(), auth.MustPrincipal(r.Context()), in)
	if err != nil {
		h.ingested.WithLabelValues("rejected").Inc()
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	status := http.StatusAccepted
	if res.Created {
		h.ingested.WithLabelValues("created").Inc()
	} else {
		h.ingested.WithLabelValues("duplicate").Inc()
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	w.Header().Set("Location", "/api/v1/events/"+res.ID.String())
	httpx.WriteJSON(w, status, res)
}

// List handles GET /api/v1/events?event_type=&source=&from=&to=&limit=&cursor=
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	page, err := httpx.ParsePage(r)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	q := r.URL.Query()
	f := ListFilter{EventType: q.Get("event_type"), Source: q.Get("source")}
	var fe apperr.Fields
	f.From = parseTime(&fe, "from", q.Get("from"))
	f.To = parseTime(&fe, "to", q.Get("to"))
	if err := fe.Err(); err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	res, err := h.svc.List(r.Context(), auth.MustPrincipal(r.Context()), f, page)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

// Get handles GET /api/v1/events/{id}.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	id, err := httpx.URLParamUUID(r, "id", "event")
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	d, err := h.svc.Get(r.Context(), auth.MustPrincipal(r.Context()), id)
	if err != nil {
		httpx.WriteServiceError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

func parseTime(fe *apperr.Fields, field, s string) *time.Time {
	if s == "" {
		return nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		fe.Add(field, "must be an RFC 3339 timestamp, e.g. 2026-11-22T10:00:00Z")
		return nil
	}
	return &t
}

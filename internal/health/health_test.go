package health

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func ok(context.Context) error   { return nil }
func fail(context.Context) error { return errors.New("connection refused") }

func ready(t *testing.T, h *Handler) (int, ReadyResponse) {
	t.Helper()
	w := httptest.NewRecorder()
	h.Ready(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
	var resp ReadyResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return w.Code, resp
}

func newHandler(checks ...Check) *Handler {
	return NewHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second, checks...)
}

func TestReadyAllUp(t *testing.T) {
	code, resp := ready(t, newHandler(
		Check{Name: "postgres", Critical: true, Run: ok},
		Check{Name: "redis", Critical: false, Run: ok},
	))
	if code != http.StatusOK || resp.Status != StatusReady {
		t.Fatalf("got %d %s", code, resp.Status)
	}
	if resp.Checks["postgres"].Status != "up" || resp.Checks["redis"].Status != "up" {
		t.Fatalf("checks = %+v", resp.Checks)
	}
}

func TestReadyNonCriticalFailureIsDegraded(t *testing.T) {
	code, resp := ready(t, newHandler(
		Check{Name: "postgres", Critical: true, Run: ok},
		Check{Name: "redis", Critical: false, Run: fail},
	))
	if code != http.StatusOK || resp.Status != StatusDegraded {
		t.Fatalf("got %d %s", code, resp.Status)
	}
}

func TestReadyCriticalFailureIsNotReady(t *testing.T) {
	code, resp := ready(t, newHandler(
		Check{Name: "postgres", Critical: true, Run: fail},
		Check{Name: "redis", Critical: false, Run: fail},
	))
	if code != http.StatusServiceUnavailable || resp.Status != StatusNotReady {
		t.Fatalf("got %d %s", code, resp.Status)
	}
}

func TestReadyDoesNotLeakErrorDetails(t *testing.T) {
	w := httptest.NewRecorder()
	newHandler(Check{Name: "postgres", Critical: true, Run: fail}).
		Ready(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if body := w.Body.String(); strings.Contains(body, "connection refused") {
		t.Fatalf("error detail leaked: %s", body)
	}
}

func TestReadyTimesOutSlowChecks(t *testing.T) {
	slow := func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	}
	h := NewHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), 50*time.Millisecond,
		Check{Name: "postgres", Critical: true, Run: slow})
	start := time.Now()
	code, _ := ready(t, h)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("code = %d", code)
	}
	if time.Since(start) > time.Second {
		t.Fatal("readiness did not honour its timeout")
	}
}

func TestDraining(t *testing.T) {
	h := newHandler(Check{Name: "postgres", Critical: true, Run: ok})
	h.SetDraining()
	code, resp := ready(t, h)
	if code != http.StatusServiceUnavailable || resp.Status != StatusDraining {
		t.Fatalf("got %d %s", code, resp.Status)
	}
	w := httptest.NewRecorder()
	h.Live(w, httptest.NewRequest(http.MethodGet, "/health", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("liveness must stay OK while draining, got %d", w.Code)
	}
}

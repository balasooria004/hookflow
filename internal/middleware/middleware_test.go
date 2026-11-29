package middleware

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hookflow/internal/httpx"
)

func TestRequestIDPropagatesValidID(t *testing.T) {
	var seen string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = httpx.RequestID(r.Context())
	}))
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set(RequestIDHeader, "abc-123")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if seen != "abc-123" || w.Header().Get(RequestIDHeader) != "abc-123" {
		t.Fatalf("seen=%q header=%q", seen, w.Header().Get(RequestIDHeader))
	}
}

func TestRequestIDReplacesMalformedID(t *testing.T) {
	var seen string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = httpx.RequestID(r.Context())
	}))
	for _, bad := range []string{"", "has space", "line\nbreak", strings.Repeat("a", 65)} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set(RequestIDHeader, bad)
		h.ServeHTTP(httptest.NewRecorder(), r)
		if seen == "" || seen == bad {
			t.Fatalf("malformed id %q was not replaced (got %q)", bad, seen)
		}
	}
}

func TestRecovererReturns500Envelope(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	h := RequestID(Recoverer(logger)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", w.Code)
	}
	var env struct {
		Error httpx.APIError `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Error.Code != httpx.CodeInternal || env.Error.RequestID == "" {
		t.Fatalf("unexpected body: %+v", env.Error)
	}
	if strings.Contains(w.Body.String(), "boom") {
		t.Fatal("panic value leaked to client")
	}
	if !strings.Contains(logs.String(), "boom") {
		t.Fatal("panic value was not logged")
	}
}

func TestAccessLogRecordsStatus(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	h := AccessLog(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))

	var line map[string]any
	if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
		t.Fatalf("unmarshal log: %v (%s)", err, logs.String())
	}
	if line["status"] != float64(http.StatusTeapot) || line["path"] != "/x" || line["level"] != "WARN" {
		t.Fatalf("unexpected log line: %v", line)
	}
}

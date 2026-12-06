package receiver

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hookflow/pkg/webhook"
)

const secret = "whsec_demo"

func newTest(t *testing.T) (*Receiver, *httptest.Server) {
	t.Helper()
	rc := New("inventory-service", slog.New(slog.NewTextHandler(io.Discard, nil)))
	rc.SetSecret(secret)
	srv := httptest.NewServer(rc)
	t.Cleanup(srv.Close)
	return rc, srv
}

func send(t *testing.T, url, eventID, sigSecret string) (*http.Response, error) {
	t.Helper()
	body := []byte(`{"id":"` + eventID + `","type":"inventory.reserved","data":{"order_id":"ORD-1"}}`)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set(webhook.HeaderSignature, webhook.Sign(sigSecret, time.Now(), body))
	req.Header.Set(webhook.HeaderDeliveryID, "dlv-1")
	req.Header.Set(webhook.HeaderAttempt, "1")
	return http.DefaultClient.Do(req)
}

func TestProcessesVerifiedEventsAndIgnoresDuplicates(t *testing.T) {
	rc, srv := newTest(t)
	for i := 0; i < 2; i++ {
		resp, err := send(t, srv.URL, "evt-1", secret)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: %v %v", i, resp, err)
		}
		resp.Body.Close()
	}
	s := rc.Snapshot()
	if s.Processed != 1 || s.DuplicatesIgnored != 1 || len(s.Recent) != 1 {
		t.Fatalf("stats = %+v", s)
	}
	if !strings.Contains(s.Recent[0].Summary, "ORD-1") {
		t.Fatalf("summary = %q", s.Recent[0].Summary)
	}
}

func TestRejectsForgedSignatures(t *testing.T) {
	rc, srv := newTest(t)
	resp, err := send(t, srv.URL, "evt-2", "whsec_attacker")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || rc.Snapshot().RejectedSignature != 1 || rc.Snapshot().Processed != 0 {
		t.Fatalf("forged request: status %d stats %+v", resp.StatusCode, rc.Snapshot())
	}
}

func TestSimulatedFailures(t *testing.T) {
	rc, srv := newTest(t)

	rc.SetBehavior(Behavior{Mode: ModeError})
	resp, _ := send(t, srv.URL, "evt-3", secret)
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("error mode = %d", resp.StatusCode)
	}

	rc.SetBehavior(Behavior{Mode: ModeThrottle, RetryAfter: 7})
	resp, _ = send(t, srv.URL, "evt-3", secret)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "7" {
		t.Fatalf("throttle mode = %d %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	rc.SetBehavior(Behavior{Mode: ModeDown})
	if _, err := send(t, srv.URL, "evt-3", secret); err == nil {
		t.Fatal("down mode must drop the connection")
	}

	// A behaviour with an expiry reverts to ok.
	rc.SetBehavior(Behavior{Mode: ModeError, Until: time.Now().Add(-time.Second)})
	resp, _ = send(t, srv.URL, "evt-3", secret)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expired failure still active: %d", resp.StatusCode)
	}
	if s := rc.Snapshot(); s.SimulatedFailures != 3 || s.Processed != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestAdminAPI(t *testing.T) {
	rc := New("shipping-provider", slog.New(slog.NewTextHandler(io.Discard, nil)))
	admin := httptest.NewServer(rc.AdminHandler())
	defer admin.Close()

	post := func(path, body string) int {
		resp, err := http.Post(admin.URL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if post("/admin/secret", `{"secret":"whsec_x"}`) != http.StatusNoContent {
		t.Fatal("set secret")
	}
	if post("/admin/mode", `{"mode":"throttle","for":"30s","retry_after_seconds":3}`) != http.StatusOK {
		t.Fatal("set mode")
	}
	if post("/admin/mode", `{"mode":"explode"}`) != http.StatusBadRequest {
		t.Fatal("invalid mode accepted")
	}
	resp, err := http.Get(admin.URL + "/admin/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var s Stats
	_ = json.NewDecoder(resp.Body).Decode(&s)
	if !s.SecretConfigured || s.Behavior.Mode != ModeThrottle || s.Behavior.RetryAfter != 3 || s.Behavior.Until.IsZero() {
		t.Fatalf("state = %+v", s)
	}
}

package server

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"hookflow/internal/config"
)

func testConfig() config.HTTPConfig {
	return config.HTTPConfig{
		ReadHeaderTimeout: time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second,
	}
}

// TestGracefulShutdownWaitsForInFlightRequests verifies that a request already
// being processed when shutdown begins completes successfully.
func TestGracefulShutdownWaitsForInFlightRequests(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	started := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		time.Sleep(300 * time.Millisecond)
		_, _ = w.Write([]byte("done"))
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(ln.Addr().String(), testConfig(), h, logger)
	ctx, cancel := context.WithCancel(context.Background())
	var onShutdownCalled atomic.Bool

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- Serve(ctx, srv, ln, logger, Options{
			ShutdownTimeout: 5 * time.Second,
			OnShutdown:      func() { onShutdownCalled.Store(true) },
		})
	}()

	type result struct {
		body string
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/")
		if err != nil {
			resCh <- result{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		resCh <- result{body: string(b), err: err}
	}()

	<-started
	cancel() // begin shutdown while the request is in flight

	res := <-resCh
	if res.err != nil || res.body != "done" {
		t.Fatalf("in-flight request failed during shutdown: body=%q err=%v", res.body, res.err)
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if !onShutdownCalled.Load() {
		t.Fatal("OnShutdown was not called")
	}
	if _, err := net.DialTimeout("tcp", ln.Addr().String(), 200*time.Millisecond); err == nil {
		t.Fatal("server still accepting connections after shutdown")
	}
}

func TestShutdownTimeoutIsEnforced(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(ln.Addr().String(), testConfig(), h, logger)
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- Serve(ctx, srv, ln, logger, Options{ShutdownTimeout: 100 * time.Millisecond})
	}()
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/")
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-started
	cancel()

	select {
	case err := <-serveErr:
		if err == nil {
			t.Fatal("expected shutdown timeout error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after shutdown timeout")
	}
}

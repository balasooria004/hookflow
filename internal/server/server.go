// Package server runs HTTP servers with production timeouts and graceful shutdown.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"hookflow/internal/config"
)

// New returns an http.Server with timeouts that protect against slow-client
// (slowloris) attacks and unbounded handler time.
func New(addr string, cfg config.HTTPConfig, h http.Handler, logger *slog.Logger) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    1 << 20,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
}

// Options controls Run's shutdown sequence.
type Options struct {
	ShutdownTimeout time.Duration
	// DrainDelay keeps serving (with readiness failing) before closing listeners.
	DrainDelay time.Duration
	// OnShutdown is called first when shutdown begins (e.g. mark readiness as draining).
	OnShutdown func()
}

// Run serves until ctx is cancelled, then shuts down gracefully: it marks the
// instance as draining, waits DrainDelay, stops accepting connections and
// waits up to ShutdownTimeout for in-flight requests to complete.
func Run(ctx context.Context, srv *http.Server, logger *slog.Logger, opts Options) error {
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", srv.Addr, err)
	}
	return Serve(ctx, srv, ln, logger, opts)
}

// Serve is Run with a caller-provided listener (used by tests to bind :0).
func Serve(ctx context.Context, srv *http.Server, ln net.Listener, logger *slog.Logger, opts Options) error {
	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", ln.Addr().String())
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	logger.Info("shutdown started", "drain_delay", opts.DrainDelay, "timeout", opts.ShutdownTimeout)
	if opts.OnShutdown != nil {
		opts.OnShutdown()
	}
	if opts.DrainDelay > 0 {
		time.Sleep(opts.DrainDelay)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		// Timed out: force-close remaining connections.
		_ = srv.Close()
		return fmt.Errorf("graceful shutdown did not complete: %w", err)
	}
	if err := <-errCh; err != nil {
		return fmt.Errorf("http server: %w", err)
	}
	logger.Info("http server stopped")
	return nil
}

// Command demo-receiver runs one of ShopSphere's downstream services
// (payment analytics, inventory, shipping, notifications) as a webhook
// receiver that verifies signatures and deduplicates events.
//
//	RECEIVER_NAME   service name, e.g. inventory-service (required)
//	PORT            webhook listener (default 8080)
//	ADMIN_PORT      demo control API (default 8081); keep it internal
//
// Business actions are logged as JSON lines: docker compose logs -f inventory-service
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"hookflow/internal/demo/receiver"
)

func main() {
	name := os.Getenv("RECEIVER_NAME")
	if name == "" {
		fmt.Fprintln(os.Stderr, "RECEIVER_NAME is required")
		os.Exit(2)
	}
	port, admin := env("PORT", "8080"), env("ADMIN_PORT", "8081")
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	rc := receiver.New(name, logger)

	mux := http.NewServeMux()
	mux.Handle("/webhooks", rc)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })

	servers := []*http.Server{
		{Addr: ":" + port, Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		{Addr: ":" + admin, Handler: rc.AdminHandler(), ReadHeaderTimeout: 5 * time.Second},
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	g, gctx := errgroup.WithContext(ctx)
	for _, s := range servers {
		g.Go(func() error {
			logger.Info("listening", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
	}
	g.Go(func() error {
		<-gctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, s := range servers {
			_ = s.Shutdown(shutdownCtx)
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

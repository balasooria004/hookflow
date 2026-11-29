// Package logging builds the structured logger used by every process.
package logging

import (
	"io"
	"log/slog"

	"hookflow/internal/config"
)

// New returns a slog.Logger writing JSON (or text, for local debugging) to w.
// Every record carries the service name so logs from api and worker can be
// told apart once aggregated.
func New(w io.Writer, cfg config.LogConfig, service string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.Level}
	var h slog.Handler
	if cfg.Format == "text" {
		h = slog.NewTextHandler(w, opts)
	} else {
		h = slog.NewJSONHandler(w, opts)
	}
	return slog.New(h).With(slog.String("service", service))
}

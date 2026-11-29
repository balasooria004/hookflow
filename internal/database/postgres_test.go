package database

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestWaitForSucceedsAfterRetries(t *testing.T) {
	calls := 0
	err := WaitFor(context.Background(), 5*time.Second, discardLogger(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("not yet")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WaitFor: %v", err)
	}
	if calls != 3 {
		t.Fatalf("calls = %d, want 3", calls)
	}
}

func TestWaitForGivesUpAtTimeout(t *testing.T) {
	start := time.Now()
	err := WaitFor(context.Background(), 300*time.Millisecond, discardLogger(), func(context.Context) error {
		return errors.New("down")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("WaitFor took %v, should stop near the timeout", elapsed)
	}
}

func TestWaitForRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := WaitFor(ctx, time.Minute, discardLogger(), func(context.Context) error { return errors.New("down") })
	if err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

func TestToMigrateURL(t *testing.T) {
	cases := map[string]string{
		"postgres://u:p@h:5432/db?sslmode=disable": "pgx5://u:p@h:5432/db?sslmode=disable",
		"postgresql://u:p@h:5432/db":               "pgx5://u:p@h:5432/db",
		"pgx5://u:p@h/db":                          "pgx5://u:p@h/db",
	}
	for in, want := range cases {
		if got := toMigrateURL(in); got != want {
			t.Errorf("toMigrateURL(%q) = %q, want %q", in, got, want)
		}
	}
}

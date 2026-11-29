// Package database owns PostgreSQL connectivity: the pgx pool, migrations,
// schema-version checks and pool metrics.
package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/config"
)

// NewPool creates a pgx connection pool and waits (bounded by
// cfg.ConnectTimeout) until PostgreSQL accepts connections, so a process
// started alongside the database does not crash-loop.
//
// Every connection gets a statement_timeout and an
// idle_in_transaction_session_timeout: a stuck query or a forgotten open
// transaction can never hold row locks (e.g. delivery leases) indefinitely.
func NewPool(ctx context.Context, cfg config.PostgresConfig, appName string, logger *slog.Logger) (*pgxpool.Pool, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		// Do not wrap err: it may echo the connection string, including the password.
		return nil, errors.New("parse DATABASE_URL: invalid connection string")
	}
	pcfg.MaxConns = cfg.MaxConns
	pcfg.MinConns = cfg.MinConns
	pcfg.MaxConnLifetime = cfg.MaxConnLifetime
	pcfg.MaxConnLifetimeJitter = cfg.MaxConnLifetime / 10
	pcfg.MaxConnIdleTime = cfg.MaxConnIdleTime
	pcfg.HealthCheckPeriod = 30 * time.Second
	rp := pcfg.ConnConfig.RuntimeParams
	rp["application_name"] = appName
	rp["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10)
	rp["idle_in_transaction_session_timeout"] = strconv.FormatInt(cfg.IdleInTxSessionTimeout.Milliseconds(), 10)
	rp["timezone"] = "UTC"

	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	err = WaitFor(ctx, cfg.ConnectTimeout, logger.With("dependency", "postgres"), pool.Ping)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	return pool, nil
}

// WaitFor calls ping with capped exponential backoff until it succeeds, the
// timeout elapses, or ctx is cancelled.
func WaitFor(ctx context.Context, timeout time.Duration, logger *slog.Logger, ping func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoff := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
		err := ping(pingCtx)
		pingCancel()
		if err == nil {
			return nil
		}
		logger.Warn("dependency not ready, retrying", "attempt", attempt, "retry_in", backoff, "error", err)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("gave up after %d attempts: %w", attempt, err)
		case <-timer.C:
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// WithTx runs fn inside a transaction. It commits if fn returns nil and rolls
// back otherwise (including on panic). Keep fn short and never perform
// network calls to third parties inside it.
func WithTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) (err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
		if err != nil {
			if rbErr := tx.Rollback(context.WithoutCancel(ctx)); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
				err = errors.Join(err, fmt.Errorf("rollback: %w", rbErr))
			}
		}
	}()

	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

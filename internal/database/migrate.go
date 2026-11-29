package database

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // registers the pgx5:// driver
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/migrations"
)

// NewMigrator returns a golang-migrate instance that reads the migrations
// embedded in the binary. The caller must Close it.
func NewMigrator(databaseURL string) (*migrate.Migrate, error) {
	src, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return nil, fmt.Errorf("open embedded migrations: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, toMigrateURL(databaseURL))
	if err != nil {
		return nil, errors.New("connect migrator to database: check DATABASE_URL and database availability")
	}
	return m, nil
}

// toMigrateURL rewrites postgres:// URLs to the scheme registered by the
// golang-migrate pgx v5 driver.
func toMigrateURL(u string) string {
	for _, prefix := range []string{"postgresql://", "postgres://"} {
		if strings.HasPrefix(u, prefix) {
			return "pgx5://" + strings.TrimPrefix(u, prefix)
		}
	}
	return u
}

// SchemaVersion reports the version recorded by golang-migrate.
func SchemaVersion(ctx context.Context, pool *pgxpool.Pool) (version uint, dirty bool, err error) {
	var v int64
	err = pool.QueryRow(ctx, `SELECT version, dirty FROM schema_migrations LIMIT 1`).Scan(&v, &dirty)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read schema version: %w", err)
	}
	return uint(v), dirty, nil
}

// SchemaCheck returns a readiness check that fails unless the database schema
// is exactly at the version this binary was built for and is not dirty. This
// stops a new binary from serving traffic against an un-migrated database.
func SchemaCheck(pool *pgxpool.Pool) (func(context.Context) error, error) {
	want, err := migrations.LatestVersion()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		got, dirty, err := SchemaVersion(ctx, pool)
		if err != nil {
			return err
		}
		if dirty {
			return fmt.Errorf("schema version %d is dirty", got)
		}
		if got != want {
			return fmt.Errorf("schema version %d, binary expects %d", got, want)
		}
		return nil
	}, nil
}

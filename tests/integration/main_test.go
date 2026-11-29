//go:build integration

// Package integration contains tests that run against real PostgreSQL and
// Redis instances started with testcontainers. Run with:
//
//	go test -tags=integration ./tests/integration/...
package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"hookflow/internal/config"
	"hookflow/internal/database"
)

const (
	postgresImage = "postgres:17-alpine"
	redisImage    = "redis:7.4-alpine"
)

// env holds the shared containers and clients for the package.
var env struct {
	pgContainer    *tcpostgres.PostgresContainer
	redisContainer *tcredis.RedisContainer
	databaseURL    string
	redisURL       string
	pool           *pgxpool.Pool
	redis          *redis.Client
}

func TestMain(m *testing.M) {
	code, err := setup()
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration setup failed:", err)
		os.Exit(1)
	}
	os.Exit(code(m))
}

func setup() (func(*testing.M) int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	pg, err := tcpostgres.Run(ctx, postgresImage,
		tcpostgres.WithDatabase("hookflow"),
		tcpostgres.WithUsername("hookflow"),
		tcpostgres.WithPassword("hookflow"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres: %w", err)
	}
	env.pgContainer = pg

	env.databaseURL, err = pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return nil, err
	}

	rc, err := tcredis.Run(ctx, redisImage)
	if err != nil {
		return nil, fmt.Errorf("start redis: %w", err)
	}
	env.redisContainer = rc
	env.redisURL, err = rc.ConnectionString(ctx)
	if err != nil {
		return nil, err
	}

	if err := migrateUp(env.databaseURL); err != nil {
		return nil, err
	}

	env.pool, err = database.NewPool(ctx, testPostgresConfig(env.databaseURL), "hookflow-integration-tests", testLogger())
	if err != nil {
		return nil, err
	}
	opts, err := redis.ParseURL(env.redisURL)
	if err != nil {
		return nil, err
	}
	env.redis = redis.NewClient(opts)

	return func(m *testing.M) int {
		code := m.Run()
		env.pool.Close()
		_ = env.redis.Close()
		termCtx, termCancel := context.WithTimeout(context.Background(), time.Minute)
		defer termCancel()
		_ = testcontainers.TerminateContainer(env.redisContainer, testcontainers.StopContext(termCtx))
		_ = testcontainers.TerminateContainer(env.pgContainer, testcontainers.StopContext(termCtx))
		return code
	}, nil
}

func migrateUp(databaseURL string) error {
	m, err := database.NewMigrator(databaseURL)
	if err != nil {
		return err
	}
	defer m.Close()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}

func testPostgresConfig(url string) config.PostgresConfig {
	return config.PostgresConfig{
		URL:                    url,
		MaxConns:               10,
		MinConns:               0,
		MaxConnLifetime:        time.Hour,
		MaxConnIdleTime:        time.Minute,
		ConnectTimeout:         30 * time.Second,
		StatementTimeout:       10 * time.Second,
		IdleInTxSessionTimeout: 10 * time.Second,
	}
}

func testLogger() *slog.Logger {
	if os.Getenv("TEST_VERBOSE_LOGS") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// createDatabase creates an empty database on the shared server and returns its URL.
func createDatabase(t *testing.T, name string) string {
	t.Helper()
	ctx := context.Background()
	if _, err := env.pool.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	t.Cleanup(func() {
		_, _ = env.pool.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	cfg, err := pgxpool.ParseConfig(env.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
		cfg.ConnConfig.User, cfg.ConnConfig.Password, cfg.ConnConfig.Host, cfg.ConnConfig.Port, name)
}

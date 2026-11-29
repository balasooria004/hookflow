// Command migrate applies the database migrations embedded in the binary.
//
//	migrate up              apply all pending migrations
//	migrate down -steps N   roll back N migrations (N required, to avoid accidental data loss)
//	migrate version         print the current schema version
//	migrate force V         mark version V as clean after fixing a failed migration by hand
//
// It reads DATABASE_URL from the environment. golang-migrate takes a
// PostgreSQL advisory lock, so concurrent runs are safe.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/golang-migrate/migrate/v4"

	"hookflow/internal/database"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "hookflow-migrate:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: migrate <up|down -steps N|version|force V>")
	}
	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}

	m, err := database.NewMigrator(dbURL)
	if err != nil {
		return err
	}
	defer func() {
		srcErr, dbErr := m.Close()
		if err := errors.Join(srcErr, dbErr); err != nil {
			fmt.Fprintln(os.Stderr, "hookflow-migrate: close:", err)
		}
	}()

	switch cmd := args[0]; cmd {
	case "up":
		if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return fmt.Errorf("migrate up: %w", err)
		}
	case "down":
		fs := flag.NewFlagSet("down", flag.ContinueOnError)
		steps := fs.Int("steps", 0, "number of migrations to roll back")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *steps <= 0 {
			return errors.New("down requires -steps N with N > 0")
		}
		if err := m.Steps(-*steps); err != nil {
			return fmt.Errorf("migrate down: %w", err)
		}
	case "version":
		// handled below
	case "force":
		if len(args) != 2 {
			return errors.New("usage: migrate force VERSION")
		}
		v, err := strconv.Atoi(args[1])
		if err != nil {
			return fmt.Errorf("invalid version %q", args[1])
		}
		if err := m.Force(v); err != nil {
			return fmt.Errorf("migrate force: %w", err)
		}
	default:
		return fmt.Errorf("unknown command %q", cmd)
	}

	v, dirty, err := m.Version()
	switch {
	case errors.Is(err, migrate.ErrNilVersion):
		fmt.Println("schema version: none")
	case err != nil:
		return fmt.Errorf("read version: %w", err)
	default:
		fmt.Printf("schema version: %d (dirty=%t)\n", v, dirty)
	}
	return nil
}

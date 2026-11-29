//go:build integration

package integration

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"hookflow/internal/database"
	"hookflow/migrations"
)

// TestMigrationsRoundTrip applies every migration, rolls all of them back and
// applies them again on a scratch database, proving down migrations are correct.
func TestMigrationsRoundTrip(t *testing.T) {
	url := createDatabase(t, "roundtrip")
	m, err := database.NewMigrator(url)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	latest, err := migrations.LatestVersion()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("up: %v", err)
	}
	if err := m.Steps(-int(latest)); err != nil {
		t.Fatalf("down all: %v", err)
	}
	if _, _, err := m.Version(); !errors.Is(err, migrate.ErrNilVersion) {
		t.Fatalf("after full rollback: version err = %v, want ErrNilVersion", err)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("up again: %v", err)
	}
	v, dirty, err := m.Version()
	if err != nil || dirty || v != latest {
		t.Fatalf("version = %d dirty=%t err=%v, want %d clean", v, dirty, err, latest)
	}
}

// TestSchemaCheckDetectsVersionMismatch verifies the readiness check refuses a
// database that is behind the binary.
func TestSchemaCheckDetectsVersionMismatch(t *testing.T) {
	ctx := context.Background()
	check, err := database.SchemaCheck(env.pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := check(ctx); err != nil {
		t.Fatalf("fully migrated database should pass: %v", err)
	}

	url := createDatabase(t, "behind")
	m, err := database.NewMigrator(url)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Steps(1); err != nil {
		t.Fatal(err)
	}
	pool, err := database.NewPool(ctx, testPostgresConfig(url), "schema-check-test", testLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	behindCheck, err := database.SchemaCheck(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := behindCheck(ctx); err == nil {
		t.Fatal("schema check passed on an un-migrated database")
	}
}

// --- fixtures -------------------------------------------------------------

type fixture struct {
	orgID, endpointID, eventID uuid.UUID
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	f := fixture{orgID: uuid.New(), endpointID: uuid.New(), eventID: uuid.New()}
	exec(t, `INSERT INTO organizations (id, name, slug) VALUES ($1, 'Org', $2)`,
		f.orgID, "org-"+f.orgID.String()[:8])
	exec(t, `INSERT INTO webhook_endpoints (id, organization_id, name, url, subscribed_events, signing_secret_ciphertext)
	         VALUES ($1, $2, 'Inventory', 'https://inventory.example.com/hooks', '{order.confirmed}', '\x00')`,
		f.endpointID, f.orgID)
	exec(t, `INSERT INTO events (id, organization_id, event_type, payload_hash, data)
	         VALUES ($1, $2, 'order.confirmed', $3, '{"order_id":"ORD-1"}')`,
		f.eventID, f.orgID, hash("e"))
	return f
}

func exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := env.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func hash(s string) []byte {
	h := sha256.Sum256([]byte(s))
	return h[:]
}

// expectViolation asserts that err is a PostgreSQL error with the given SQLSTATE.
func expectViolation(t *testing.T, err error, sqlState string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("expected SQLSTATE %s, got %v", sqlState, err)
	}
	if pgErr.Code != sqlState {
		t.Fatalf("expected SQLSTATE %s, got %s (%s)", sqlState, pgErr.Code, pgErr.Message)
	}
}

const (
	uniqueViolation     = "23505"
	foreignKeyViolation = "23503"
	checkViolation      = "23514"
	raiseException      = "P0001"
)

// --- constraint tests -------------------------------------------------------

func TestIdempotencyKeyUniquePerOrganization(t *testing.T) {
	ctx := context.Background()
	a, b := newFixture(t), newFixture(t)
	insert := `INSERT INTO events (organization_id, event_type, idempotency_key, payload_hash, data)
	           VALUES ($1, 'payment.completed', 'payment-1024-completed', $2, '{}')`

	if _, err := env.pool.Exec(ctx, insert, a.orgID, hash("1")); err != nil {
		t.Fatal(err)
	}
	_, err := env.pool.Exec(ctx, insert, a.orgID, hash("2"))
	expectViolation(t, err, uniqueViolation)

	// The same key in a different organization is independent.
	if _, err := env.pool.Exec(ctx, insert, b.orgID, hash("1")); err != nil {
		t.Fatalf("same key in another org should be allowed: %v", err)
	}
}

func TestOneOriginalDeliveryPerEventAndEndpoint(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	insert := `INSERT INTO deliveries (organization_id, event_id, endpoint_id) VALUES ($1, $2, $3) RETURNING id`

	var original uuid.UUID
	if err := env.pool.QueryRow(ctx, insert, f.orgID, f.eventID, f.endpointID).Scan(&original); err != nil {
		t.Fatal(err)
	}
	_, err := env.pool.Exec(ctx, insert, f.orgID, f.eventID, f.endpointID)
	expectViolation(t, err, uniqueViolation)

	// Replays are separate rows linked to the original...
	exec(t, `UPDATE deliveries SET status = 'failed', completed_at = now() WHERE id = $1`, original)
	replay := `INSERT INTO deliveries (organization_id, event_id, endpoint_id, replay_of_delivery_id) VALUES ($1, $2, $3, $4)`
	if _, err := env.pool.Exec(ctx, replay, f.orgID, f.eventID, f.endpointID, original); err != nil {
		t.Fatalf("first replay should be allowed: %v", err)
	}
	// ...but only one replay of a delivery may be in flight at a time.
	_, err = env.pool.Exec(ctx, replay, f.orgID, f.eventID, f.endpointID, original)
	expectViolation(t, err, uniqueViolation)

	// Once the active replay finishes, another one may be requested.
	exec(t, `UPDATE deliveries SET status = 'delivered', completed_at = now() WHERE replay_of_delivery_id = $1`, original)
	if _, err := env.pool.Exec(ctx, replay, f.orgID, f.eventID, f.endpointID, original); err != nil {
		t.Fatalf("replay after completion should be allowed: %v", err)
	}
}

func TestCompositeForeignKeysEnforceTenantIsolation(t *testing.T) {
	ctx := context.Background()
	a, b := newFixture(t), newFixture(t)
	insert := `INSERT INTO deliveries (organization_id, event_id, endpoint_id) VALUES ($1, $2, $3)`

	// Org A's delivery pointing at org B's endpoint.
	_, err := env.pool.Exec(ctx, insert, a.orgID, a.eventID, b.endpointID)
	expectViolation(t, err, foreignKeyViolation)
	// Org A's delivery pointing at org B's event.
	_, err = env.pool.Exec(ctx, insert, a.orgID, b.eventID, a.endpointID)
	expectViolation(t, err, foreignKeyViolation)
}

func TestLeaseColumnsMustMatchStatus(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	var id uuid.UUID
	if err := env.pool.QueryRow(ctx,
		`INSERT INTO deliveries (organization_id, event_id, endpoint_id) VALUES ($1, $2, $3) RETURNING id`,
		f.orgID, f.eventID, f.endpointID).Scan(&id); err != nil {
		t.Fatal(err)
	}

	// processing without a lease is rejected.
	_, err := env.pool.Exec(ctx, `UPDATE deliveries SET status = 'processing' WHERE id = $1`, id)
	expectViolation(t, err, checkViolation)

	// processing with a full lease is accepted.
	exec(t, `UPDATE deliveries SET status = 'processing', lease_owner = 'w1', lease_token = gen_random_uuid(),
	         lease_expires_at = now() + interval '1 minute', attempt_count = attempt_count + 1 WHERE id = $1`, id)

	// Leaving processing without clearing the lease is rejected.
	_, err = env.pool.Exec(ctx, `UPDATE deliveries SET status = 'retry_scheduled' WHERE id = $1`, id)
	expectViolation(t, err, checkViolation)

	// A terminal state requires completed_at.
	_, err = env.pool.Exec(ctx, `UPDATE deliveries SET status = 'delivered', lease_owner = NULL,
	         lease_token = NULL, lease_expires_at = NULL WHERE id = $1`, id)
	expectViolation(t, err, checkViolation)
}

func TestAuditLogsAreImmutable(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	var id int64
	if err := env.pool.QueryRow(ctx,
		`INSERT INTO audit_logs (organization_id, actor_type, action, resource_type) VALUES ($1, 'system', 'test.action', 'test') RETURNING id`,
		f.orgID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	_, err := env.pool.Exec(ctx, `UPDATE audit_logs SET action = 'tampered' WHERE id = $1`, id)
	expectViolation(t, err, raiseException)
}

func TestRetryScheduleValidation(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	for _, bad := range []string{`{5,-1}`, `{0}`, `{5,NULL}`, `{90000}`} {
		_, err := env.pool.Exec(ctx, `UPDATE organizations SET retry_schedule_seconds = $2::int[] WHERE id = $1`, f.orgID, bad)
		expectViolation(t, err, checkViolation)
	}
	exec(t, `UPDATE organizations SET retry_schedule_seconds = '{1,2,3}' WHERE id = $1`, f.orgID)
}

func TestEventTypeFormatEnforced(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	for _, bad := range []string{"payment", "Payment.Completed", "payment..completed", "payment.completed;drop"} {
		_, err := env.pool.Exec(ctx,
			`INSERT INTO events (organization_id, event_type, payload_hash, data) VALUES ($1, $2, $3, '{}')`,
			f.orgID, bad, hash(bad))
		expectViolation(t, err, checkViolation)
	}
}

//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"hookflow/internal/database"
	"hookflow/internal/health"
	"hookflow/internal/redisx"
)

func readyStatus(t *testing.T, h *health.Handler) (int, health.ReadyResponse) {
	t.Helper()
	w := httptest.NewRecorder()
	h.Ready(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
	var resp health.ReadyResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return w.Code, resp
}

// TestReadinessAgainstRealDependencies wires the same checks as cmd/api.
func TestReadinessAgainstRealDependencies(t *testing.T) {
	schemaCheck, err := database.SchemaCheck(env.pool)
	if err != nil {
		t.Fatal(err)
	}
	h := health.NewHandler(testLogger(), 2*time.Second,
		health.Check{Name: "postgres", Critical: true, Run: env.pool.Ping},
		health.Check{Name: "schema", Critical: true, Run: schemaCheck},
		health.Check{Name: "redis", Critical: false, Run: redisx.Ping(env.redis)},
	)
	code, resp := readyStatus(t, h)
	if code != http.StatusOK || resp.Status != health.StatusReady {
		t.Fatalf("got %d %+v", code, resp)
	}
}

// TestRedisOutageDegradesButDoesNotFailReadiness: Redis is not the source of
// truth, so losing it must not take the API out of rotation.
func TestRedisOutageDegradesButDoesNotFailReadiness(t *testing.T) {
	// A client pointed at a port where nothing listens simulates an outage
	// without disturbing the shared Redis container.
	unreachable := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 200 * time.Millisecond})
	defer unreachable.Close()

	h := health.NewHandler(testLogger(), 2*time.Second,
		health.Check{Name: "postgres", Critical: true, Run: env.pool.Ping},
		health.Check{Name: "redis", Critical: false, Run: redisx.Ping(unreachable)},
	)
	code, resp := readyStatus(t, h)
	if code != http.StatusOK || resp.Status != health.StatusDegraded || resp.Checks["redis"].Status != "down" {
		t.Fatalf("got %d %+v", code, resp)
	}
}

func TestRedisReachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := env.redis.Set(ctx, "hookflow:test", "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
}

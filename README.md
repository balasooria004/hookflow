# HookFlow

Reliable, multi-tenant webhook delivery infrastructure written in Go.

Applications such as the demo e-commerce platform **ShopSphere** send business events
(`payment.completed`, `order.confirmed`, …) to HookFlow. HookFlow persists each event durably, fans it
out to the organization's registered endpoints, signs and delivers it asynchronously, retries failures
with backoff, moves exhausted deliveries to a dead-letter queue, and supports replay.

> **Status: Phase 5 of 6 complete.** Durable ingestion, signed asynchronous delivery, retries,
> dead letters, replay and crash recovery (failure-injection tested), plus analytics, cross-worker
> endpoint rate limits, auth throttling, retention, Prometheus/Grafana and measured load tests
> ([docs/performance.md](docs/performance.md)). **Not yet:** the ShopSphere demo (Phase 6).
> See [Roadmap](#roadmap).

## Architecture in one paragraph

A modular monolith with two processes. `hookflow-api` validates and persists events **together with
their delivery jobs in one PostgreSQL transaction** (transactional outbox). `hookflow-worker` relays
due jobs through a Redis Stream to a goroutine worker pool. Workers claim jobs with an atomic,
lease-based `UPDATE` and record results with a fenced write. **PostgreSQL is the source of truth;
Redis is only a transport**, so losing Redis delays deliveries but never loses them. Delivery is
at-least-once.

Full design: [docs/architecture/implementation-plan.md](docs/architecture/implementation-plan.md) ·
decisions: [docs/decisions](docs/decisions).

## Quick start

Requirements: Docker with Compose v2. Go 1.26+ only if you run binaries or tests on the host.

```sh
cp .env.example .env          # local-only placeholder credentials
docker compose up --build -d --wait
curl http://localhost:8080/health
curl http://localhost:8080/ready
curl http://localhost:9091/ready     # worker
curl http://localhost:8080/metrics
```

If ports 5432 or 8080 are already used on your machine, change `POSTGRES_HOST_PORT` /
`API_HOST_PORT` in `.env` (and the port in `DATABASE_URL` if you run binaries on the host).

Services started by Compose:

| Service | Purpose | Host port |
|---|---|---|
| `postgres` | PostgreSQL 17, the authoritative store | `127.0.0.1:5432` |
| `redis` | Redis 7.4 with AOF, used for stream dispatch | `127.0.0.1:6379` |
| `migrate` | applies embedded migrations, then exits | — |
| `api` | REST API | `8080` |
| `worker` | delivery engine (ops endpoints only) | `9091` |

## Using the API

Full contract: [api/openapi.yaml](api/openapi.yaml). A typical ShopSphere setup:

```sh
API=http://localhost:8080/api/v1

# 1. Register an organization (returns an access token for the owner)
TOKEN=$(curl -s -X POST $API/auth/register -H 'Content-Type: application/json' \
  -d '{"organization_name":"ShopSphere","email":"ops@shopsphere.test","password":"correct-horse-battery"}' \
  | jq -r .access_token)

# 2. Register a destination. The signing secret is shown once.
curl -s -X POST $API/endpoints -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"Inventory Service","url":"https://example.com/webhooks","subscribed_events":["order.confirmed","inventory.reserved"]}'

# 3. Create an API key for the ShopSphere backend. The key is shown once.
KEY=$(curl -s -X POST $API/api-keys -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"shopsphere-backend","scopes":["events:write"]}' | jq -r .key)

# 4. Send an event. 202 = stored with its deliveries; repeating it returns 200 with the same id.
curl -s -X POST $API/events -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
  -d '{"event_type":"order.confirmed","source":"shopsphere","idempotency_key":"order-1024-confirmed",
       "data":{"order_id":"ORD-1024","amount":150,"currency":"USD"}}'
```

### Security model

| Concern | Implementation |
|---|---|
| Users | bcrypt passwords; HS256 access tokens (1 h); role re-checked on every request, so removals take effect immediately |
| Machine clients | API keys (`hf_…`, 256-bit random), stored as SHA-256 hashes, scoped, revocable, optional expiry |
| Authorization | RBAC: `owner`, `admin`, `developer`, `viewer`; API keys can never manage members, keys or settings |
| Tenant isolation | every query is scoped by organization; composite foreign keys in the schema; other tenants' resources return 404 |
| Signing secrets | AES-256-GCM encrypted at rest, bound to the endpoint ID, shown once |
| SSRF | https only, resolved addresses must be public; see [docs/architecture/ssrf.md](docs/architecture/ssrf.md) |
| Audit | control-plane changes are written to `audit_logs` in the same transaction; rows are immutable |

## Receiving webhooks

Every delivery is an HTTP `POST` with a JSON body that is identical for every attempt and replay of an event:

```json
{"id": "<event id>", "type": "payment.completed", "created_at": "2026-11-22T10:00:00Z",
 "data": {"payment_id": "PAY-1024", "amount": 150}, "metadata": {}}
```

| Header | Meaning |
|---|---|
| `X-HookFlow-Signature` | `t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` |
| `X-HookFlow-Event-Id` | stable across retries and replays — **deduplicate on this** |
| `X-HookFlow-Delivery-Id` | stable across retries of one delivery; new for each replay |
| `X-HookFlow-Attempt` | 1, 2, 3, … |
| `X-HookFlow-Event-Type` | e.g. `payment.completed` |
| `X-HookFlow-Replay-Of` | only on replays: the original delivery ID |

Verify signatures with the [`pkg/webhook`](pkg/webhook) package (or reimplement it: it is about 20 lines):

```go
body, err := webhook.VerifyRequest(r, endpointSecret, 1<<20) // checks HMAC + 5-minute timestamp window
if err != nil {
    http.Error(w, "invalid signature", http.StatusUnauthorized)
    return
}
```

Respond with any **2xx** within the delivery timeout (10 s by default). **408, 425, 429 and 5xx**
responses, timeouts and connection errors are retried on the organization's schedule. Any other
status, including 3xx (redirects are not followed), fails the delivery immediately. Delivery is
**at-least-once and unordered**, so make your handler idempotent.

Deliveries and their full attempt history are available at `GET /api/v1/deliveries`,
`GET /api/v1/deliveries/{id}` and `GET /api/v1/endpoints/{id}/deliveries`.

## Retries, dead letters and replay

**Retries.** Retry *n* waits the organization's `retry_schedule_seconds[n-1]` (default 5s, 30s, 2m,
10m, 30m) ±20 % jitter. On 429/503, `Retry-After` can extend the wait (up to 1 h per attempt) but never
shorten it. The next attempt time is stored in PostgreSQL, so retries survive restarts. After the last
attempt the delivery becomes `failed`, which is the dead-letter state.

| Action | Endpoint | Notes |
|---|---|---|
| List dead letters | `GET /api/v1/dead-letters?endpoint_id=&failure_reason=&event_type=` | each with its latest replay status |
| Replay a dead letter | `POST /api/v1/dead-letters/{id}/replay` | `202`, new delivery |
| Dismiss a dead letter | `POST /api/v1/dead-letters/{id}/cancel` | history is kept; status stays `failed` |
| Replay any finished delivery | `POST /api/v1/deliveries/{id}/replay` | `delivered`, `failed` or `cancelled` |
| Stop a pending retry | `POST /api/v1/deliveries/{id}/cancel` | not for in-flight deliveries |
| Send an event to one endpoint | `POST /api/v1/events/{id}/replay` `{"endpoint_id": "…"}` | works even if it was not subscribed |
| Replay a date range | `POST /api/v1/replays` `{"endpoint_id","from","to","delivery_statuses","event_types"}` | async batch; `GET /api/v1/replays/{id}` shows progress |

A replay is always a **new delivery** with its own attempts; the original is never modified. Each
original can have only **one active replay**, so concurrent replay requests get `409 replay_in_progress`.
Replays carry the same `X-HookFlow-Event-Id`, so idempotent receivers ignore events they already
processed. Details: [ADR 0007](docs/decisions/0007-reliability-replay-and-recovery.md).

**Crash recovery.** A lease reaper recovers deliveries from crashed workers, recording an `abandoned`
attempt. Stream messages held by dead consumers are reclaimed with `XAUTOCLAIM`. If Redis loses its
data, deliveries are re-dispatched from PostgreSQL. If Redis is down, the worker dispatches directly to
its own pool (`hookflow_relay_direct_mode = 1`).

## Operational endpoints

| Endpoint | Meaning |
|---|---|
| `GET /health` | Liveness. 200 while the process serves HTTP; never checks dependencies. |
| `GET /ready` | Readiness. 503 `not_ready` if PostgreSQL is down or the schema version doesn't match the binary; 200 `degraded` if only Redis is down; 503 `draining` during shutdown. |
| `GET /metrics` | Prometheus metrics (requires `Authorization: Bearer $METRICS_TOKEN` when set; mandatory in production). |

Errors always use one envelope:

## Analytics and monitoring

**Analytics API** (`deliveries:read`), computed from hourly rollups and never by scanning history:

* `GET /api/v1/analytics/overview?from=&to=`: events received, attempts, retries, delivered,
  dead-lettered, success rate, average and p50/p95/p99 attempt latency, live backlog (due, scheduled,
  in flight, open dead letters) and an hourly series.
* `GET /api/v1/analytics/endpoints?from=&to=`: the same per endpoint, plus endpoint health.

Counters are written in the same transaction as the attempt or event they count (exact, never
double-counted) and **sharded** over 16 rows per hour to avoid hot-row contention. Percentiles come from
a fixed latency histogram. See [ADR 0008](docs/decisions/0008-production-engineering.md).

**Prometheus and Grafana:**

```sh
docker compose --profile monitoring up -d
# Grafana http://localhost:3000 — "HookFlow overview" dashboard (16 panels)
# Prometheus http://localhost:9090
```

Key metrics:

| Metric | Shows |
|---|---|
| `hookflow_events_ingested_total{result}` | created, duplicate or rejected events |
| `hookflow_delivery_attempts_total{outcome}`, `hookflow_delivery_attempt_duration_seconds` | delivery rate and latency |
| `hookflow_queue_deliveries{state}`, `hookflow_queue_oldest_due_age_seconds` | backlog; a rising oldest age means workers are falling behind |
| `hookflow_delivery_workers_busy` / `_total` | worker utilization |
| `hookflow_relay_direct_mode`, `hookflow_reaper_expired_leases_total`, `hookflow_delivery_claim_conflicts_total` | recovery mechanisms at work |
| `hookflow_db_pool_*` | database connection utilization |

**Endpoint rate limits.** `rate_limit_per_second` on an endpoint is enforced across **all** worker
processes with a Redis token bucket. A rate-limited delivery waits without consuming an attempt.

**Load tests.** `scripts/loadtest.sh` runs k6 scenarios against the Compose stack; results and the
test environment are in [docs/performance.md](docs/performance.md).

**Security.** Auth throttling and account lockout, `/metrics` token, trusted proxies, security
headers: see [docs/security.md](docs/security.md).

```json
{"error": {"code": "not_found", "message": "resource not found", "request_id": "…"}}
```

## Testing

```sh
go test ./...                                              # unit tests
go test -tags=integration -count=1 ./tests/integration/... # real PostgreSQL + Redis via testcontainers (needs Docker)
```

**Race detector.** `go test -race` needs cgo. On machines without a C toolchain (typical on Windows),
run the suites inside a Linux container instead:

```powershell
.\scripts\test-race.ps1 -Integration     # Windows PowerShell
```
```sh
INTEGRATION=1 ./scripts/test-race.sh     # Linux / macOS / WSL
```

CI (`.github/workflows/ci.yml`) runs gofmt, `go vet`, unit and integration tests with `-race`, and a Compose
smoke test on every push and pull request.

## Configuration

All configuration comes from environment variables; see [.env.example](.env.example). Invalid
configuration fails fast at startup, with every problem reported at once. Secrets are never hard-coded.

| Variable | Default | Notes |
|---|---|---|
| `DATABASE_URL` | — (required) | PostgreSQL connection string |
| `REDIS_URL` | — (required) | Redis URL |
| `HTTP_ADDR` | `:8080` | API listen address |
| `WORKER_OPS_ADDR` | `:9091` | worker health/metrics address |
| `LOG_LEVEL` / `LOG_FORMAT` | `info` / `json` | structured logging via `log/slog` |
| `DB_MAX_CONNS` / `DB_MIN_CONNS` | `20` / `2` | pgx pool size |
| `DB_STATEMENT_TIMEOUT` | `30s` | per-connection `statement_timeout` |
| `DB_IDLE_IN_TX_SESSION_TIMEOUT` | `60s` | kills forgotten open transactions |
| `SHUTDOWN_TIMEOUT` | `30s` | graceful shutdown budget |
| `SHUTDOWN_DRAIN_DELAY` | `0s` | time `/ready` reports draining before listeners close |
| `JWT_SECRET` | — (required by API) | ≥ 32 bytes; `openssl rand -base64 48` |
| `ENCRYPTION_KEY` | — (required by API) | 32 bytes, base64; `openssl rand -base64 32` |
| `JWT_TTL` | `1h` | access token lifetime |
| `BCRYPT_COST` | `12` | ≥ 10 enforced in production |
| `MAX_EVENT_PAYLOAD_BYTES` | `262144` | event request body limit |
| `ALLOW_INSECURE_HTTP` | `false` | allow `http://` endpoints (refused in production) |
| `SSRF_ALLOWED_CIDRS` | empty | private ranges allowed as destinations (local demo only) |
| `WORKER_CONCURRENCY` | `20` | deliveries processed in parallel per worker process |
| `DELIVERY_TIMEOUT` | `10s` | end-to-end timeout of one HTTP attempt |
| `LEASE_DURATION` | `60s` | how long a claimed delivery belongs to a worker (≥ timeout + 10s) |
| `RELAY_POLL_INTERVAL` / `RELAY_BATCH_SIZE` | `500ms` / `200` | outbox relay pacing |
| `REDISPATCH_AFTER` | `30s` | re-publish dispatched-but-unclaimed deliveries (lost messages) |
| `REAPER_INTERVAL` | `15s` | how often expired leases and dead consumers' messages are recovered |
| `RECLAIM_MIN_IDLE` | `90s` | stream message idle time before another consumer takes it (≥ `LEASE_DURATION`) |
| `REPLAY_POLL_INTERVAL` | `2s` | how often workers look for replay batches |
| `METRICS_TOKEN` | empty | bearer token for `/metrics` (≥ 16 chars, required in production) |
| `TRUSTED_PROXY_CIDRS` | empty | proxies whose `X-Forwarded-For` is trusted |
| `AUTH_RATE_LIMIT_ENABLED` | `true` | login/register throttling and account lockout |
| `LOGIN_RATE_LIMIT` / `LOGIN_RATE_WINDOW` | `20` / `5m` | logins per client IP |
| `REGISTER_RATE_LIMIT` / `REGISTER_RATE_WINDOW` | `10` / `1h` | registrations per client IP |
| `LOGIN_FAILURE_LIMIT` / `LOGIN_FAILURE_WINDOW` | `10` / `15m` | failed logins per account before lockout |
| `RETENTION_INTERVAL` | `1h` | retention job interval |
| `AUDIT_RETENTION_DAYS` / `STATS_RETENTION_DAYS` | `365` / `400` | audit log and analytics retention |
| `QUEUE_SAMPLE_INTERVAL` | `15s` | refresh interval of queue-depth gauges |
| `STREAM_NAME` / `STREAM_GROUP` / `STREAM_MAX_LEN` | `hookflow:deliveries` / `hookflow-workers` / `100000` | Redis Stream settings |

The worker also requires `ENCRYPTION_KEY`: it decrypts endpoint secrets to sign requests.

With `ENVIRONMENT=production` the API refuses to start with the `.env.example` placeholder secrets.

## Migrations

Migrations are embedded in the binaries (golang-migrate). Compose runs them automatically.
Manually:

```sh
go run ./cmd/migrate up
go run ./cmd/migrate version
go run ./cmd/migrate down -steps 1
```

API and worker refuse readiness if the database schema version differs from the one they were built for.

## Repository layout

```
cmd/            api, worker, migrate, healthcheck entrypoints
internal/       domain: auth, organization, apikeys, endpoints, events, audit
                platform: config, logging, database, redisx, httpx, middleware, health, metrics,
                          server, api (router + wiring), netguard (SSRF), secrets (AES-GCM),
                          eventtype, pagination, patch, apperr, reqctx
migrations/     SQL migrations (embedded)
api/            OpenAPI specification
tests/          integration tests (build tag "integration")
docs/           architecture plan and ADRs
scripts/        developer scripts
```

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: structure, config, PostgreSQL/Redis, migrations, health, metrics, Docker, CI | ✅ done |
| 2 | Organizations, auth (JWT + API keys), RBAC, endpoints, event ingestion, idempotency, audit log | ✅ done |
| 3 | Delivery engine: relay, Redis Streams, leases, worker pool, HMAC signing, SSRF-safe client | ✅ done |
| 4 | Retries with backoff/jitter, dead-letter queue, replay, crash recovery, graceful worker shutdown | ✅ done |
| 5 | Metrics, analytics, rate limits, retention, security hardening, k6 load tests | ✅ done |
| 6 | ShopSphere demo with mock receivers, full API docs, diagrams | ⏳ next |

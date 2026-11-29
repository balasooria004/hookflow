# HookFlow

Reliable, multi-tenant webhook delivery infrastructure written in Go.

Applications such as the demo e-commerce platform **ShopSphere** send business events
(`payment.completed`, `order.confirmed`, …) to HookFlow. HookFlow persists each event durably, fans it
out to the organization's registered endpoints, signs and delivers it asynchronously, retries failures
with backoff, moves exhausted deliveries to a dead-letter queue, and supports replay.

> **Status: Phase 2 of 6 complete.** Organizations, authentication (JWT + API keys), RBAC,
> endpoint management, durable idempotent event ingestion with fan-out, and audit logging work.
> Events are stored with `pending` deliveries, but **nothing is delivered yet**: the delivery
> engine arrives in Phase 3. See [Roadmap](#roadmap).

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

## Operational endpoints

| Endpoint | Meaning |
|---|---|
| `GET /health` | Liveness. 200 while the process serves HTTP; never checks dependencies. |
| `GET /ready` | Readiness. 503 `not_ready` if PostgreSQL is down or the schema version doesn't match the binary; 200 `degraded` if only Redis is down; 503 `draining` during shutdown. |
| `GET /metrics` | Prometheus metrics: HTTP rate/latency by route pattern, DB pool utilization, Go runtime. |

Errors always use one envelope:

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
| 3 | Delivery engine: relay, Redis Streams, leases, worker pool, HMAC signing, SSRF-safe client | ⏳ next |
| 4 | Retries with backoff/jitter, dead-letter queue, replay, crash recovery, graceful worker shutdown | planned |
| 5 | Metrics, analytics, rate limits, retention, security hardening, k6 load tests | planned |
| 6 | ShopSphere demo with mock receivers, full API docs, diagrams | planned |

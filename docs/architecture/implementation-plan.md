# HookFlow — Architecture and Implementation Plan

Status: accepted (Step 1) and fully implemented (Phases 1–6). This document is the reference design;
deviations and refinements made during implementation are recorded in `docs/decisions/` (ADRs 0001–0008).
Diagrams: [diagrams.md](diagrams.md).

---

## 1. System architecture

HookFlow is a **modular monolith** shipped as two processes built from one Go module:

* `hookflow-api` — stateless REST API (auth, ingestion, endpoint management, queries, replay requests).
* `hookflow-worker` — background engine (outbox relay, worker pool, lease reaper, replay batches, retention, rollups).

Both processes can be scaled horizontally. They share code through `internal/` packages and coordinate
**only through PostgreSQL and Redis**, never through in-process state.

```
 ShopSphere / any producer
          │  POST /api/v1/events  (API key)
          ▼
 ┌──────────────────────── hookflow-api ────────────────────────┐
 │ middleware: request-id → log → metrics → recover → authn     │
 │ handlers (HTTP only)  →  services (business rules)           │
 │                       →  repositories (pgx, tenant-scoped)   │
 └───────────────────────────────┬──────────────────────────────┘
                                 │ ONE transaction:
                                 │   INSERT events
                                 │   INSERT deliveries (fan-out, status=pending)  ← transactional outbox
                                 ▼
                    ┌──────── PostgreSQL ────────┐   authoritative store + queue of record
                    │ events / deliveries /      │
                    │ delivery_attempts / ...    │
                    └──────▲──────────────┬──────┘
                           │              │ outbox relay: claim due rows (SKIP LOCKED),
      result + attempt     │              │ stamp dispatched_at, XADD ids
      (fenced by lease)    │              ▼
 ┌─────────────── hookflow-worker ────────┴─────────────────────┐
 │ relay ──XADD──► Redis Stream `hookflow:deliveries` ──XREADGROUP──► consumer
 │ consumer → atomic claim in PG (status→processing, lease)     │
 │          → worker pool (N goroutines, per-endpoint caps)     │
 │          → signed HTTP POST (SSRF-safe dialer, timeout)      │
 │          → record attempt + transition (short tx)            │
 │ lease reaper · replay-batch runner · retention · rollups     │
 └───────────────────────────────┬──────────────────────────────┘
                                 ▼
                 external webhook receivers (HTTPS)
```

**Key principle — PostgreSQL is the queue of record; Redis Streams is only a transport.**
Every guarantee (durability, mutual exclusion, retry timing, crash recovery) is enforced by
PostgreSQL rows and atomic conditional `UPDATE`s. If Redis loses every message, the relay
re-publishes anything still due after `REDISPATCH_AFTER`, so delivery is delayed, never lost.
If Redis is down entirely, the worker falls back to claiming directly from PostgreSQL.

## 2. Component responsibilities

| Package | Responsibility |
|---|---|
| `config` | Env-var configuration, defaults, validation (fail fast at startup). |
| `logging` | `log/slog` JSON logger construction. |
| `database` | pgx pool, migrations runner, schema-version check, pool metrics, tx helper. |
| `redisx` | Redis client construction and health. |
| `httpx` | JSON encode/decode, uniform error envelope, pagination cursors. |
| `middleware` | Request ID, access log, panic recovery, authentication, RBAC, body limits. |
| `health` | `/health` (liveness) and `/ready` (readiness with critical/non-critical checks, draining). |
| `metrics` | Prometheus registry, HTTP metrics, domain metrics. |
| `auth` | Password hashing (bcrypt), JWT issue/verify, API key generation/hashing, roles & permissions. |
| `organization` | Org registration, membership/users, org settings (retry policy, retention). |
| `endpoints` | Endpoint CRUD, URL validation (SSRF), signing secret encryption/rotation, health fields. |
| `events` | Ingestion validation, idempotency, fan-out to deliveries (outbox), event queries. |
| `delivery` | Claim/lease, HTTP sender, signing, attempt recording, state transitions, worker pool. |
| `scheduler` | Outbox relay (PG → Redis Stream), stream consumer, lease reaper, Redis-down fallback. |
| `retry` | Pure policy: classification of outcomes, backoff + jitter, Retry-After parsing. |
| `deadletter` | Dead-letter queries, cancel, replay from DLQ. |
| `replay` | Single replay, replay-to-endpoint, date-range replay batches; replay idempotency. |
| `analytics` | Hourly rollups, overview/endpoint stats, p95 from histogram buckets. |
| `audit` | Append-only audit log writes (inside the caller's transaction) and queries. |
| `pkg/webhook` | Public helper for receivers: signature verification (used by the demo receivers). |

Rules: handlers do HTTP only; services own business rules and transactions; repositories own SQL and
**always take `organizationID` as an explicit argument** — there is no repository method that can
read tenant data without it.

## 3. Database schema

Normalized PostgreSQL schema (full DDL in `migrations/`). IDs are time-ordered UUIDv7 (good B-tree
locality) generated by the database function `hookflow_uuidv7()` (migration 000005; PostgreSQL 17
has no built-in `uuidv7()`). Endpoint IDs are generated in the application because the ID is the
AAD that binds the encrypted signing secret to its row.

| Table | Purpose / key decisions |
|---|---|
| `organizations` | Tenant root. Holds `retry_schedule_seconds INT[]` (default `{5,30,120,600,1800}`) and `event_retention_days`. |
| `users` | Global identities; unique on `lower(email)`; bcrypt `password_hash`. |
| `organization_members` | (org, user) → role `owner/admin/developer/viewer`. A user may belong to several orgs. |
| `api_keys` | `key_hash BYTEA UNIQUE` (SHA-256 of a 256-bit random key), display `prefix`, `scopes TEXT[]`, `revoked_at`, `expires_at`, `last_used_at`. |
| `webhook_endpoints` | URL, `subscribed_events TEXT[]` (exact names, `order.*` prefixes, or `*`), `enabled`, **encrypted** signing secret (AES-256-GCM), `rate_limit_per_second`, `max_concurrency`, health fields, soft-delete `deleted_at`. |
| `events` | Immutable ingested event: `event_type`, `source`, `data JSONB`, `metadata JSONB`, `idempotency_key`, `payload_hash`, `ingested_by_api_key_id`. |
| `deliveries` | One row per (event, endpoint) + one per replay. State machine, `attempt_count`, `next_attempt_at`, lease (`lease_owner`, `lease_token`, `lease_expires_at`), `dispatched_at` (relay), `replay_of_delivery_id`, terminal `failure_reason`. |
| `delivery_attempts` | Append-only attempt history: request URL/headers (no secrets), response status/headers/body (truncated 4 KiB), error, duration, worker id. |
| `audit_logs` | Append-only operational audit trail (actor, action, resource, metadata, request id). |
| `replay_batches` *(Phase 4)* | Date-range replay requests and their progress. |
| `delivery_stats_hourly` *(Phase 5)* | Rollups per (org, endpoint, hour) incl. latency histogram buckets. |

Important constraints and indexes:

* **Tenant isolation at the DB layer**: every tenant table carries `organization_id`; child rows
  reference parents through **composite foreign keys** `(organization_id, parent_id)`, so a delivery can
  never point at another tenant's event or endpoint, even through an application bug.
* **Idempotency**: `UNIQUE (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL`.
* **Delivery uniqueness**: `UNIQUE (event_id, endpoint_id) WHERE replay_of_delivery_id IS NULL`
  (exactly one original delivery per pair; replays are separate rows).
* **One active replay at a time**: `UNIQUE (replay_of_delivery_id) WHERE status IN (pending, processing, retry_scheduled)`.
* **Lease integrity**: `CHECK` that lease columns are set iff `status = 'processing'`; `completed_at` set iff terminal.
* **Due-work index**: `(next_attempt_at) WHERE status IN ('pending','retry_scheduled')` — the relay
  and fallback poller only touch the small "live" part of the table.
* **Lease-expiry index**: `(lease_expires_at) WHERE status = 'processing'`.
* **Listing indexes**: `(organization_id, created_at DESC, id DESC)` for keyset pagination;
  dead-letter index `(organization_id, completed_at DESC) WHERE status = 'failed'`.
* **Retention**: events older than `event_retention_days` (default 30) are deleted in batches by the
  worker; deliveries/attempts cascade. Audit logs are kept 365 days. (At larger scale: monthly
  range partitioning so retention becomes `DROP PARTITION` — noted, not done in v1.)

## 4. Event lifecycle

1. Producer `POST /api/v1/events` with an API key holding `events:write`.
2. Middleware: request id, body limit (256 KiB default), API key lookup by SHA-256 hash, scope check.
3. Service validates `event_type` (`^[a-z0-9_]+(\.[a-z0-9_]+)+$`), `data` is a JSON object, sizes.
4. **One short transaction**:
   `INSERT events … ON CONFLICT (organization_id, idempotency_key) DO NOTHING`;
   if it conflicted → load the existing event; same `payload_hash` ⇒ return it (`200`, `Idempotent-Replayed: true`),
   different hash ⇒ `409 idempotency_key_reused`. Otherwise select matching enabled endpoints and
   `INSERT deliveries (status=pending, next_attempt_at=now())` for each.
5. Commit, then respond `202 Accepted` with the event id and the number of deliveries scheduled.
   Because steps 4 and 5 are ordered, an acknowledged event is always durable together with its
   delivery jobs (transactional outbox). A crash before commit means the producer gets no 2xx and retries
   with the same idempotency key.
6. The worker relay picks up due deliveries and dispatches them; the delivery state machine takes over.

## 5. Delivery state machine

```
              ┌────────────────────── cancel (user / endpoint deleted) ──────────────────────┐
              │                                                                               ▼
 [pending] ──claim──► [processing] ──2xx──────────────────────────────► [delivered]     [cancelled]
     ▲                    │  │  └─ retryable failure, attempts left ──► [retry_scheduled] ──claim──┐
     │                    │  └──── permanent failure / attempts exhausted ──► [failed] (= dead letter)
     │                    └─ lease expired (worker crash) ─ reaper ─► retry_scheduled | failed      │
     └─────────────────────────────────────────────────────────────────────────────────────────────┘
 replay (from delivered/failed/cancelled) ⇒ NEW delivery row in [pending] with replay_of_delivery_id
```

* `failed` is the dead-letter state (`failure_reason`: `max_attempts_exceeded`, `non_retryable_status`,
  `lease_expired_max_attempts`, …).
* Transitions are single conditional `UPDATE … WHERE id = $1 AND status = <expected> [AND lease_token = $t]`,
  so two workers can never both win a claim and a stale worker can never overwrite a newer state.
* `attempt_count` is incremented **at claim time**, so a delivery that crashes the worker every time
  (poison message) still exhausts its attempts and lands in the DLQ.

## 6. Retry and recovery strategy

**Classification** (`retry` package, pure functions, unit-tested):

| Outcome | Decision |
|---|---|
| 2xx | delivered |
| network error, DNS error, connect refused, timeout | retry |
| 408, 425, 429, 500, 502, 503, 504 and other 5xx | retry |
| 3xx (redirects are never followed — SSRF) | permanent |
| other 4xx (400, 401, 403, 404, 410, 422, …) | permanent (dead letter immediately) |

**Backoff**: delay for retry *n* = `schedule[n-1]` (org-configurable; default 5s, 30s, 2m, 10m, 30m)
with ±20 % jitter. If the org configures more retries than schedule entries, the last delay doubles
(capped at 6 h). `Retry-After` (seconds or HTTP date) on 429/503 is honoured as
`max(scheduled, retry_after)`, capped at 1 h. `max_attempts = 1 + len(schedule)`.
The next attempt time is persisted in `deliveries.next_attempt_at`, so **retries survive restarts** —
there is no in-memory timer.

**Recovery mechanisms**:

| Failure | Mechanism |
|---|---|
| Worker crashes mid-delivery | Lease expires; reaper moves row to `retry_scheduled` (or `failed` if attempts exhausted) and writes an `abandoned` attempt record. |
| Stale worker wakes up after its lease was reaped | Its result write is fenced by `lease_token`; it affects 0 rows and is discarded (logged). |
| Redis loses messages / restarts empty | Relay re-publishes rows still due whose `dispatched_at` is older than `REDISPATCH_AFTER`. |
| Redis unavailable | Relay switches to direct mode: claimed ids go straight to the local pool; readiness reports `degraded`. |
| Consumer dies holding stream messages | `XAUTOCLAIM` recycles idle pending entries; the PG claim makes double-processing impossible. |
| API crashes after commit | Event and deliveries are already committed. |
| API crashes before commit | Nothing persisted, producer saw no 2xx, retries with same idempotency key. |
| PostgreSQL transaction failure while recording a result | Tx rolls back; delivery remains `processing` with its lease → reaper retries it (at-least-once). |
| SIGTERM | Stop claiming → finish in-flight work up to `SHUTDOWN_TIMEOUT` → release leases of work not started → exit. |

**Delivery semantics**: at-least-once, unordered. HookFlow does **not** claim exactly-once.
Every request carries a stable `X-HookFlow-Delivery-Id` and `X-HookFlow-Event-Id`; receivers deduplicate on
the event id (the demo receivers do exactly this). Replays carry the same event id with a new delivery id
so receivers can recognise them.

**Isolation between endpoints**: per-request timeout (default 10 s), per-endpoint concurrency cap and
optional per-endpoint rate limit (Redis token bucket shared across workers). A deferred delivery is
rescheduled shortly without consuming an attempt. This prevents one slow endpoint from occupying the whole pool.

## 7. API contracts

Conventions:

* JSON only; `Content-Type: application/json`; unknown fields rejected.
* Errors: `{"error": {"code": "validation_failed", "message": "…", "details": [{"field": "url", "issue": "…"}], "request_id": "…"}}`.
* Status codes: `200` read/update, `201` create, `202` accepted for async work, `204` delete,
  `400` malformed JSON, `401` unauthenticated, `403` forbidden, `404` not found (also for other tenants'
  resources — never `403`, to avoid leaking existence), `409` conflict, `413` too large, `422` validation, `429`, `5xx`.
* Lists: keyset pagination `?limit=50&cursor=<opaque>` → `{"data": [...], "next_cursor": "…"}`;
  filters such as `status`, `event_type`, `endpoint_id`, `from`, `to`; sort `created_at` desc/asc.
* Auth: `Authorization: Bearer <JWT>` (users, from login) or `Authorization: Bearer hf_…` (API keys).

Endpoints: all those listed in the specification, plus these additions needed by the modules:

| Endpoint | Why |
|---|---|
| `PATCH /api/v1/organizations/me` | org-level retry policy and retention (Module A/F) |
| `GET/POST /api/v1/organizations/me/members`, `PATCH/DELETE …/members/{user_id}` | user management + RBAC |
| `POST /api/v1/endpoints/{id}/rotate-secret` | secret rotation |
| `POST /api/v1/events/{id}/replay` `{endpoint_id}` | replay an event to a specific endpoint (Module H) |
| `POST /api/v1/replays`, `GET /api/v1/replays`, `GET /api/v1/replays/{id}` | date-range replay batches + replay history |
| `POST /api/v1/dead-letters/{id}/cancel` | DLQ cancellation (Module G) |
| `GET /api/v1/deliveries/{id}/attempts` | attempt history |
| `GET /api/v1/audit-logs` | audit visibility |

The OpenAPI document (`api/openapi.yaml`) grows with each phase.

**Webhook request format** (outgoing):

```
POST <endpoint url>
Content-Type: application/json
User-Agent: HookFlow/1.0
X-HookFlow-Event-Id, X-HookFlow-Event-Type, X-HookFlow-Delivery-Id, X-HookFlow-Attempt
X-HookFlow-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>

{"id": "...", "type": "payment.completed", "created_at": "...", "data": {...}, "metadata": {...}}
```

Receivers reject signatures older than 5 minutes and compare with `hmac.Equal` (constant time).

## 8. Repository structure

```
cmd/api, cmd/worker, cmd/migrate, cmd/healthcheck   process entrypoints (wiring only)
cmd/shopsphere, cmd/receiver                        demo producer + mock receivers (Phase 6)
internal/<module>/                                  see §2
pkg/webhook/                                        receiver-side signature verification (public)
migrations/                                         golang-migrate SQL, embedded into the binaries
api/openapi.yaml                                    API contract
tests/integration/                                  testcontainers-based tests (build tag `integration`)
tests/load/                                         k6 scripts (Phase 5)
deployments/docker/                                 Prometheus/Grafana config
scripts/                                            dev helpers (race tests in Docker, demo runner)
docs/architecture, docs/decisions                   design docs and ADRs
```

Deviation from the suggested layout: `internal/httpx`, `internal/health`, `internal/metrics`,
`internal/server`, `internal/logging`, `internal/redisx` were added so that cross-cutting concerns don't
leak into domain packages.

## 9. Implementation milestones

| Phase | Deliverables | Exit criteria (verified by running) |
|---|---|---|
| 1 Foundation | module layout, config, logging, pgx pool, Redis client, migrations (core schema), `/health` `/ready` `/metrics`, graceful shutdown, Dockerfile, Compose, Makefile, CI | unit tests + migration/schema integration tests pass; `docker compose up` gives healthy API and worker |
| 2 Core platform | register/login/JWT, members/RBAC, API keys, endpoint CRUD + SSRF validation + secret encryption, event ingestion + idempotency + fan-out, audit log | auth, tenant-isolation and idempotency integration tests pass |
| 3 Reliable delivery | relay, Redis Stream consumer, atomic claim + lease, worker pool, signer, SSRF-safe HTTP client, attempt recording, state transitions | httptest receivers get signed deliveries; concurrent-claim test proves no double processing |
| 4 Reliability | retry policy + backoff/jitter + Retry-After, DLQ, cancel, replay (single, to-endpoint, date range), lease reaper, Redis-down fallback, graceful shutdown | 500/429/timeout/max-attempt/DLQ/replay/worker-crash/Redis-restart/shutdown tests pass |
| 5 Production engineering | domain metrics, rollups + analytics API, rate limits, retention, security hardening review, Prometheus + Grafana, k6 load tests | measured (not invented) numbers recorded in `docs/performance.md` |
| 6 Demo & docs | ShopSphere producer, 4 mock receivers with failure modes, demo script, complete OpenAPI, diagrams, README, resume summary | the demo script runs end-to-end locally |

Each phase ends with: summary, files changed, actual test output, open issues, next steps.

## 10. Major risks and trade-offs

| Risk / trade-off | Decision |
|---|---|
| Redis as a second moving part vs PostgreSQL-only polling | Keep Redis Streams (spec) but strictly as a transport; correctness never depends on it. A PG-only fallback exists. |
| Polling load on PostgreSQL | Relay polls a tiny partial index; adaptive interval (immediate re-poll when a batch is full, back off when idle). |
| Hot rows (endpoint health, stats rollups) | Updated in the short attempt-recording tx in a fixed lock order (delivery → endpoint → stats) to avoid deadlocks; contention bounded by per-endpoint concurrency. Re-evaluated with load-test data in Phase 5. |
| Head-of-line blocking by slow endpoints | Request timeout + per-endpoint concurrency cap + rate limit; deferral doesn't consume attempts. |
| Duplicate delivery (at-least-once) | Stable event/delivery ids; documented receiver dedup; no exactly-once claims. |
| Ordering | Not guaranteed (parallel retries make it impossible cheaply). Payload carries `created_at`; documented. |
| Signing secrets must be recoverable (HMAC needs plaintext) | Cannot hash them → AES-256-GCM with a key from env (`ENCRYPTION_KEY`), with a key version column for rotation. API keys **are** hashed (SHA-256 is adequate for 256-bit random secrets; bcrypt would only add latency to every request). |
| SSRF / DNS rebinding | Validate on registration **and** check the actually-dialled IP in `net.Dialer.Control` at delivery time; no redirects; no env proxies. Private destinations only allowed via explicit dev allow-list (needed for the Docker demo). |
| Row-level security | Not in v1: composite FKs + mandatory org-scoped repositories + isolation tests. RLS (with `SET LOCAL app.org_id` per tx) is the natural next hardening step. |
| Large tables over time | Retention job now; monthly partitioning documented as the scale-up path. |
| Race detector needs cgo (absent on this Windows host) | `scripts/test-race.ps1` runs `go test -race` inside the `golang` Docker image; CI runs it on Linux. |

## 11. Specification issues found and how they are resolved

1. **`retry_schedules` table** — a separate table would duplicate `deliveries.next_attempt_at` and need
   to be kept consistent with it. Resolved: retry *policy* lives on `organizations`; the *schedule state* is
   `deliveries.next_attempt_at` (indexed). One row update per transition.
2. **"Dead-letter state" vs listed states** — the listed states have no `dead_lettered`. Resolved:
   `failed` is the dead-letter state; `failure_reason` explains why.
3. **Replay vs "delivery uniqueness for an event and endpoint"** — replays need new rows to preserve history.
   Resolved with a *partial* unique index on originals only, plus a link `replay_of_delivery_id`.
4. **Auditing every ingested event** — duplicating each event into `audit_logs` doubles hot-path writes.
   Resolved: `events` is itself an append-only ingestion ledger with `ingested_by_api_key_id` and
   `created_at`; `audit_logs` records control-plane operations.
5. **Event name inconsistency** (`shipment.requested` vs `shipping.requested`, neither in the event list) —
   event types are free-form validated strings, not an enum, so any of them works; the demo uses
   `shipment.requested`.
6. **Endpoint deletion** — a hard delete would cascade-delete delivery history. Resolved: soft delete
   (`deleted_at`) + cancel the endpoint's pending deliveries.

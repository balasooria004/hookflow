# HookFlow: project summary

Repository: https://github.com/balasooria004/hookflow

## One-paragraph description

HookFlow is a multi-tenant webhook delivery platform written in Go. Applications publish business
events to a REST API; HookFlow stores each event and its delivery jobs atomically in PostgreSQL, then
delivers HMAC-signed HTTP requests to every subscribed endpoint through a Redis-Streams-fed worker
pool. Failed deliveries are retried with jittered backoff (honoring `Retry-After`) and
dead-lettered when exhausted, and they can be replayed individually or by date range. A demo
e-commerce application, ShopSphere, publishes order, payment, inventory and shipment events to four
downstream services that verify signatures and deduplicate, with failures injected live.

## Resume bullets

**Short (3 bullets):**

- Built **HookFlow**, a multi-tenant webhook delivery platform in **Go, PostgreSQL and Redis Streams**
  with at-least-once delivery, HMAC-signed requests, jittered retries, a dead-letter queue and replay.
- Designed **crash-safe delivery**: a transactional outbox, lease-based atomic job claiming with
  fencing tokens, a lease reaper and a Redis-down fallback, verified by 15 failure-injection
  integration tests (worker crash, Redis data loss and outage, failed writes) with **zero lost
  deliveries**.
- Load-tested with **k6**, found a row-lock hotspot, and raised single-endpoint throughput from
  **195 to 522 deliveries/s** (end-to-end p50 from 27.4 s to 5.0 s at 10k events). Instrumented with
  Prometheus and Grafana.

**Detailed (pick 4–6):**

- Implemented a **transactional outbox**: events and their per-endpoint delivery jobs are committed
  in one PostgreSQL transaction before the API acknowledges, so an acknowledged event can never be lost.
- Used **PostgreSQL as the queue of record** and Redis Streams as transport only. Workers claim jobs
  with an atomic conditional `UPDATE` plus lease and fencing token, which an integration test with
  3 workers and 900 stream messages for 300 deliveries confirms delivers each job exactly once to the
  receiver.
- Built **retry, dead-letter and replay** semantics: classified retries (5xx, 429, timeouts),
  ±20 % jitter, `Retry-After`, an immutable attempt history, and replays as new rows with a partial
  unique index guaranteeing one active replay per delivery under concurrent requests.
- Enforced **tenant isolation** at two layers (organization-scoped queries and composite foreign keys)
  and secured the platform: SSRF protection checked on the dialed IP (DNS-rebinding safe), SHA-256-hashed
  scoped API keys, AES-256-GCM encrypted signing secrets, RBAC, login throttling and account lockout.
- Added **cross-worker endpoint rate limiting** with an atomic Redis Lua token bucket using Redis'
  clock, plus an analytics API (success rate, p50/p95/p99, backlog) served from **sharded hourly
  rollups** instead of history scans.
- Wrote 100+ tests: unit tests plus **68 integration tests against real PostgreSQL and Redis**
  (testcontainers), run with the race detector in GitHub Actions CI, plus a k6 load-test suite with
  documented, measured results.

**Skills:** Go (concurrency, context, worker pools), PostgreSQL (transactions, row locking,
`SKIP LOCKED`, partial indexes, keyset pagination), Redis Streams and Lua, distributed-systems patterns
(outbox, leases, fencing, idempotency, at-least-once), HTTP API design, application security (SSRF,
HMAC, RBAC), Prometheus/Grafana, Docker Compose, GitHub Actions, k6.

## Interview talking points

**"Why not just use Redis as the queue?"**
Redis is in memory and AOF still has a durability window, so I wanted every guarantee to come from
PostgreSQL. Delivery state, retry time and ownership live in `deliveries` rows. Redis only carries IDs.
If it loses messages, the relay re-publishes rows still due; if it is down, workers dispatch directly.
Losing Redis costs latency, never data (`TestRedisDataLossIsRecovered`, `TestRedisOutageFallsBackToDirectDispatch`).

**"Is delivery exactly-once?"**
No, and I don't claim it. A worker can crash after the receiver processed a request but before the
result is saved, and no system can make a remote side effect atomic with a local write. HookFlow is
at-least-once. Every request carries a stable `X-HookFlow-Event-Id`, and the demo receivers deduplicate
on it. In the worker-kill load test, 9 of 3,000 deliveries were re-sent, exactly the in-flight ones.

**"How do you stop two workers from sending the same delivery?"**
One conditional `UPDATE … SET status='processing', lease_token=$new WHERE id=$1 AND status IN ('pending','retry_scheduled')`.
PostgreSQL row locking makes exactly one statement match. The result write is fenced:
`WHERE lease_token = $mine`, so a stalled worker whose lease was reaped can't overwrite the new owner's
result. Tests: 50 concurrent claims give one winner; a stale worker gets `ErrLeaseLost`.

**"How did you find and fix a performance problem?"**
With 20 workers and a 1 ms receiver, one endpoint plateaued at about 250 deliveries/s, but three
endpoints ran twice as fast. That pointed to per-endpoint contention, not worker capacity. Every
success updated the endpoint's health row, so all workers serialized on one row lock per commit. I
made successes write only when health changes or the timestamp is over a second old (non-matching rows
aren't locked): 195 → 522/s. The analytics counters already used 16-way sharded rows for the same reason.

**"How is tenant data isolated?"**
Every repository method takes the organization ID from the authenticated principal. As a second
layer, child tables reference parents with composite keys `(organization_id, id)`, so even a buggy
query cannot link one tenant's delivery to another tenant's endpoint. Foreign resources return 404,
not 403, so their existence isn't revealed.

**"What is SSRF and how do you prevent it?"**
Tenants choose the URLs HookFlow calls, so someone could point it at `169.254.169.254` or internal
services. URLs are validated at registration, but DNS can change (rebinding), so the HTTP client's
dialer checks the **actual IP** it connects to on every connection. Redirects and proxies are
disabled.

**"What would you do next?"**
Row-level security as a third isolation layer; monthly partitioning so retention becomes
`DROP PARTITION`; a per-endpoint dispatch scheduler so a large backlog behind a low rate limit is not
re-claimed repeatedly; multi-process load tests on separate machines; and email verification and
MFA for dashboard users.

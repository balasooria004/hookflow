# ADR 0008: Analytics, rate limiting, security hardening and retention

Status: accepted (Phase 5)

## Analytics from sharded hourly rollups

**Problem.** Dashboards need success rates, latency percentiles and volumes over arbitrary windows.
Computing them from `delivery_attempts` means scanning history, which gets slower every day.

**Decision.** Two rollup tables (migration 000007) are incremented **inside the transactions that already
exist**:

| Table | Written by | Key |
|---|---|---|
| `delivery_stats_hourly` | `Complete()`, in the same transaction as the attempt row | (org, endpoint, hour, shard) |
| `event_stats_hourly` | ingestion, as the last statement of the event transaction | (org, hour, shard) |

* **Exact, not approximate counts.** Because the counter update is part of the same transaction, a
  rolled-back attempt or event is never counted.
* **Sharded counters.** With one row per endpoint-hour, every worker delivering to that endpoint would
  queue on the same row lock, and every ingestion request for an organization would serialize. Each
  write instead picks a random shard (0–15), and reads `SUM` the shards, so up to 16 writers proceed
  in parallel. The cost is up to 16× more rows, which is trivial at hourly granularity.
* **Latency percentiles from a fixed histogram** (10 ms … 10 s, plus overflow) stored as a `BIGINT[]`
  per row. p50/p95/p99 are interpolated inside the bucket containing the rank, so the error is bounded
  by bucket width. Histograms can be added together, which is why percentiles work over any window;
  individual latencies cannot be combined that way.
* **Backlog** (`due`, `scheduled`, `in_flight`, open dead letters) is read live from the partial and
  status indexes. Its cost is proportional to the live queue, not to history.
* **Granularity is one hour**; the window start is rounded down.

## Endpoint rate limits shared by all workers

`rate_limit_per_second` (already configurable since Phase 2) is now enforced with a **Redis token bucket**
(`internal/ratelimit`):

* One Lua script runs atomically: refill, check, take a token, and set a TTL. It uses Redis `TIME`, so
  clock skew between worker hosts cannot distort the rate.
* Bucket capacity equals the rate (a one-second burst). A refused delivery is handed back with the
  computed wait plus random spread, **without consuming an attempt**.
* **Redis unavailable:** the check falls back to an in-process bucket. The receiver stays protected per
  worker process (the effective limit becomes rate × processes) and delivery continues.
  `hookflow_delivery_rate_limit_fallback_total` counts these decisions.
* Known limitation: a large backlog behind a low limit is re-claimed repeatedly (one claim plus one
  deferral per delivery per wait period). A per-endpoint dispatch scheduler would avoid this churn; it
  is out of scope for v1.

## Security hardening

| Measure | Detail |
|---|---|
| Login and register throttling | Fixed windows in Redis per client IP: login 20 per 5 min, register 10 per hour (configurable). Over the limit → `429` with `Retry-After`. |
| Account lockout | After 10 failed logins for an email in 15 min, further logins for it get `429` until the window ends. Failures are counted for unknown emails too, so a lockout does not reveal whether an account exists. A successful login resets the count. Trade-off: an attacker can temporarily lock a known account; the window is short. |
| Fail open | If Redis is down, authentication still works and the error is logged. bcrypt still makes each guess expensive. |
| `/metrics` protection | `METRICS_TOKEN` bearer token, compared in constant time, on the API and the worker. **Required when `ENVIRONMENT=production`.** |
| Trusted proxies | `TRUSTED_PROXY_CIDRS`: only when the TCP peer is a trusted proxy is `X-Forwarded-For` honored, and then the rightmost untrusted hop is used. Leftmost entries are client-controlled, and trusting them would let anyone dodge per-IP limits. |
| Response headers | `nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `CSP: default-src 'none'`, and `Cache-Control: no-store` on `/api/*`. HSTS is left to the TLS terminator. |

See `docs/security.md` for the full threat model.

## Retention

A worker job (`internal/retention`) runs every `RETENTION_INTERVAL` (1 h):

* events older than the organization's `event_retention_days`, with their deliveries and attempts
  removed by cascade, **except events that still have an active delivery** (for example a recent replay
  of an old event);
* audit logs after `AUDIT_RETENTION_DAYS` (365); rollups after `STATS_RETENTION_DAYS` (400); finished
  replay batches after the audit retention.

Deletes run in batches of 1 000 (short statements, bounded WAL and lock time). A session-level
**advisory lock** on a dedicated connection ensures only one worker runs a pass; the others skip.
At larger scale, monthly partitions would turn this into `DROP PARTITION`.

## Observability

New metrics:

* Ingestion: `hookflow_events_ingested_total{result}`.
* Queue: `hookflow_queue_deliveries{state}`, `hookflow_queue_oldest_due_age_seconds`,
  `hookflow_queue_dead_letters_open`. These are refreshed on a timer, not per scrape, so scrape frequency
  does not add database load.
* Delivery, recovery, auth and retention: rate limiting, rate-limit fallback, auth throttling, and
  retention deletions.

`docker compose --profile monitoring up -d` starts Prometheus and Grafana with a provisioned
16-panel dashboard.

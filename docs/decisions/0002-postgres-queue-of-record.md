# ADR 0002: PostgreSQL is the queue of record; Redis Streams is a transport

Status: accepted

## Context
Deliveries must survive crashes of the API, workers and Redis. The specification suggests Redis
Streams for dispatch but requires PostgreSQL to be authoritative.

## Decision
- Ingestion writes the event **and its delivery rows in one transaction** (transactional outbox).
- Delivery state, retry time (`next_attempt_at`) and ownership (lease) live only in `deliveries`.
- An outbox relay in the worker selects due rows with `FOR UPDATE SKIP LOCKED`, stamps
  `dispatched_at`, and `XADD`s ids to a Redis stream consumed by a consumer group.
- A consumer claims a delivery with one conditional `UPDATE … WHERE status IN ('pending','retry_scheduled')
  AND next_attempt_at <= now() RETURNING …`, setting `status='processing'`, a lease expiry and a fresh
  `lease_token`. Zero rows means someone else has it: acknowledge and skip.
- Results are written with `WHERE id = $1 AND lease_token = $2` (fencing), in a short transaction,
  after the HTTP call has finished — never during it.
- A reaper returns expired leases to `retry_scheduled`/`failed`; the relay re-publishes due rows whose
  `dispatched_at` is older than `REDISPATCH_AFTER`; if Redis is unavailable the relay hands ids
  directly to the local pool.

## Consequences
- Losing Redis loses only latency, never deliveries.
- Duplicate stream messages are harmless; the atomic claim is the only mutual-exclusion mechanism.
- PostgreSQL carries the polling load; partial indexes keep it proportional to *live* work, not history.

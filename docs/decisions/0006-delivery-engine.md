# ADR 0006: Delivery engine design

Status: accepted (Phase 3)

## Pipeline

```
deliveries (PostgreSQL)                     Redis Stream            worker process
pending / retry_scheduled ──relay──XADD──► hookflow:deliveries ──XREADGROUP──► pool ──► HTTP
        ▲                                                                       │
        └────────── Complete(): attempt row + state transition (fenced) ◄───────┘
```

* **Relay** (`internal/scheduler/relay.go`): one statement selects due rows with
  `FOR UPDATE SKIP LOCKED`, stamps `dispatched_at` and returns their IDs; the IDs are then
  `XADD`ed. A full batch triggers an immediate next pass; otherwise it polls every
  `RELAY_POLL_INTERVAL`. Rows whose `dispatched_at` is older than `REDISPATCH_AFTER` and are still
  unclaimed are published again, which recovers messages lost in Redis.
* **Consumer** (`internal/scheduler/consumer.go`): one consumer per worker process in a shared
  consumer group, so each message goes to one process. `Submit` blocks until a pool worker is free
  (backpressure). Messages are acknowledged after processing **whatever the outcome**, because the
  delivery state lives in PostgreSQL. A missing group (`NOGROUP`, e.g. after Redis lost its data) is
  recreated.
* **Claim** (`internal/delivery/store.go`): one conditional `UPDATE … FROM events, webhook_endpoints,
  organizations … RETURNING` takes the lease, increments `attempt_count` and returns everything needed
  to send, in one round trip. Zero rows means duplicate, finished or not yet due: skip.
* **Send** (`internal/delivery/sender.go`): the HTTP call happens outside any transaction, using the
  SSRF-safe client (`internal/netguard/client.go`).
* **Complete**: one short transaction does three things, locking rows in a fixed order (delivery,
  then endpoint): updates the delivery `WHERE lease_token = $token` (fencing), inserts the attempt row,
  and updates endpoint health.

## Decisions

1. **Disabling an endpoint cancels its pending deliveries** (`failure_reason = endpoint_disabled`),
   both eagerly in the PATCH transaction and defensively at claim time (to handle races). They can be
   replayed later (Phase 4). The alternative, *pausing*, would leave due rows that the relay rescans
   on every pass, and the cost would grow with how long an endpoint stays disabled. Stripe and Svix
   behave the same way.
2. **Per-endpoint concurrency cap is per worker process.** If an endpoint is at `max_concurrency`,
   the claimed delivery is handed back with a 1 s delay and `attempt_count` is restored, so a deferral
   never consumes an attempt. A cluster-wide cap needs shared counters (Redis) and belongs with rate
   limiting in Phase 5.
3. **Retries are scheduled in the database**: `next_attempt_at` plus `status = retry_scheduled`, with
   `dispatched_at` cleared. No in-memory timers, so retries survive restarts. The decision is a pure
   function (`internal/retry`). Phase 4 adds jitter and `Retry-After`.
4. **Redirects are never followed** and are treated as permanent failures. Connections to
   forbidden IPs fail with `destination_blocked` and are not retried.
5. **Signing secret decrypt failure counts as a retryable failure** rather than being dropped. It
   indicates a misconfigured `ENCRYPTION_KEY`; the attempt history shows the cause and the delivery
   can succeed after the key is fixed.
6. **Shutdown:** stop the relay and consumer, then let in-flight deliveries finish within
   `SHUTDOWN_TIMEOUT`. After the timeout their contexts are cancelled, the request is recorded as a
   failed attempt and normal retry rules apply. Results are always written with a context detached
   from shutdown.
7. **Request and response storage:** the request headers (including the signature, which is not a
   secret), the response status, at most 30 headers (values truncated to 256 bytes) and at most 4 KiB
   of the response body, sanitized to valid UTF-8. The response body is drained up to 64 KiB so the
   connection can be reused.

## Known limitations (Phase 4)
- No lease reaper yet: a worker that crashes mid-delivery leaves its delivery in `processing`
  until Phase 4 adds the reaper.
- Messages held by a crashed consumer stay in the group's pending list until Phase 4 adds
  `XAUTOCLAIM`. The deliveries themselves are still re-dispatched from PostgreSQL.
- No direct PostgreSQL fallback while Redis is down. Deliveries wait and resume when Redis returns.

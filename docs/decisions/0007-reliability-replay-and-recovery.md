# ADR 0007: Retries, dead letters, replay and crash recovery

Status: accepted (Phase 4)

## Retry policy (`internal/retry`)

* Retry *n* waits `schedule[n-1]` seconds (organization setting, default 5s, 30s, 2m, 10m, 30m),
  **jittered ±20 %** so that deliveries which failed together during a receiver outage do not retry in
  lockstep and knock the receiver over again.
* For **429 and 503**, `Retry-After` (delay-seconds or HTTP-date) can only *extend* the wait:
  `max(jittered delay, min(Retry-After, 1h))`. A receiver cannot shorten the organization's schedule,
  and cannot park a delivery for more than an hour per attempt.
* `max_attempts = 1 + len(schedule)`. An empty schedule means a single attempt.
* The decision is a pure function with randomness injected (`Input.Rand`), which keeps it unit-testable.

## Dead-letter queue (`internal/deadletter`)

* `failed` **is** the dead-letter state. `failure_reason` says why: `non_retryable_status`,
  `max_attempts_exceeded`, `destination_blocked` or `lease_expired_max_attempts`.
* `GET /dead-letters` lists failed deliveries that have not been dismissed, newest failure first
  (served by the partial index on `status = 'failed'`), each with the status of its latest replay.
* **"Cancel" on a dead letter = dismiss.** It sets `dismissed_at`; the status stays `failed` and the
  history is untouched. Rewriting the row to `cancelled` would lose the fact that it failed. A `CHECK`
  constraint allows `dismissed_at` only on failed rows.
* `POST /deliveries/{id}/cancel` is different: it stops a delivery that is still pending or scheduled
  for retry. A delivery in flight cannot be cancelled, because the request may already have reached
  the receiver.

## Replay (`internal/replay`)

| Rule | Enforced by |
|---|---|
| A replay is a **new delivery row**; the original and its attempts are never modified | insert-only design |
| Replays point at the **original**, never at another replay | service resolves the root |
| Only finished deliveries (`delivered`, `failed`, `cancelled`) can be replayed | service check under `FOR UPDATE` |
| **At most one active replay** per original, even with concurrent requests | partial unique index `deliveries_one_active_replay_key` → 409 `replay_in_progress` |
| Endpoint must be enabled | service check → 409 `endpoint_disabled` |
| Receivers can recognize replays | same `X-HookFlow-Event-Id`, new `X-HookFlow-Delivery-Id`, plus `X-HookFlow-Replay-Of` |

Replay is **safe because receivers deduplicate on the event ID**. A receiver that already processed
the event ignores the replay, while one that never processed it (the usual reason for replaying)
handles it normally.

**Event → endpoint replay** (`POST /events/{id}/replay`) sends an event to an endpoint even if the
endpoint was not subscribed, or did not exist, when the event arrived. If no delivery exists for that
pair, an *original* delivery is created; otherwise a replay of it.

**Date-range batches** (`POST /replays`) select the original deliveries of one endpoint in a window
(at most 31 days and 100 000 deliveries) whose status is in `delivery_statuses` (default
`failed`, `cancelled`), optionally filtered by event type. Workers process a batch asynchronously:

* A batch is taken with a lease (`FOR UPDATE SKIP LOCKED`). Each chunk of 500 creates its replays
  **and** advances the batch cursor `(created_at, id)` in one transaction. A crashed worker's batch is
  resumed by another worker from the cursor.
* Replays are inserted with `ON CONFLICT (replay_of_delivery_id) WHERE <active> DO NOTHING`, so
  deliveries that already have an active replay are counted as `skipped` instead of duplicated.
* Progress fields: `matched`, `replays_created`, `skipped`, `status`. Replays carry
  `replay_batch_id`, which serves as the replay history of a batch.

## Crash recovery

| Failure | Recovery | Test |
|---|---|---|
| Worker dies holding a lease | **Reaper** (every `REAPER_INTERVAL`) finds `processing` rows with expired leases in one statement. It records an `abandoned` attempt, then either schedules a retry after the normal delay or dead-letters the delivery with `lease_expired_max_attempts` | `TestWorkerCrashIsRecoveredByLeaseReaper`, `TestPoisonDeliveryExhaustsAttemptsThroughReaper` |
| Result write fails after the HTTP call | Transaction rolls back; the delivery stays leased; the reaper retries it (at-least-once) | `TestFailedResultWriteIsRecovered` |
| Ingestion fails midway | Event and deliveries share one transaction, so nothing is stored and the client gets 500 | `TestIngestionRollsBackOnDatabaseFailure` |
| Consumer dies holding stream messages | `XAUTOCLAIM` after `RECLAIM_MIN_IDLE` (≥ lease duration) | `TestCrashedConsumerMessagesAreReclaimed` |
| Redis loses its data | Consumer recreates its group on `NOGROUP`; the relay re-publishes deliveries still due after `REDISPATCH_AFTER` | `TestRedisDataLossIsRecovered` |
| Redis unavailable | Relay **direct mode**: stamped deliveries go straight to the local pool; it pings Redis each pass and switches back. Metric `hookflow_relay_direct_mode` | `TestRedisOutageFallsBackToDirectDispatch` |
| Shutdown with work in flight | Wait up to `SHUTDOWN_TIMEOUT`, then cancel; the interrupted request is recorded as a retryable attempt | `TestShutdownTimeoutRecordsInterruptedAttempt`, `TestGracefulShutdownCompletesInFlightDelivery` |

A delivery is claimed only by a worker that is free to process it, so shutdown never has *claimed but
unstarted* work to hand back. Messages still in the stream simply stay due in PostgreSQL.

## Trade-offs
* The reaper uses the base schedule without jitter: crashes are rare and not correlated across
  receivers, so it does not need jitter.
* Direct mode loses cross-process load balancing through the stream, but each process still only
  takes rows it stamped (`SKIP LOCKED`), so nothing is processed twice.
* Batch replays create rows in chunks of 500 per transaction to keep locks short. A batch of 100 000
  therefore takes 200 short transactions, not one long one.

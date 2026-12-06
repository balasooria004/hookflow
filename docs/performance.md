# Performance and reliability test results

All numbers on this page were **measured**, not estimated, with `scripts/loadtest.sh` (k6 for
ingestion, then PostgreSQL and the fake receiver for delivery) on the commit that introduced this
file. Each scenario was run **once**, so run-to-run variance was not measured; expect roughly ±20 %
on a laptop.

## Test environment

| Item | Value |
|---|---|
| Host | Windows 11 laptop: AMD Ryzen 5 7535HS (6 cores / 12 threads), 14.8 GiB RAM, NVMe SSD |
| Runtime | Docker Desktop 29.2.1, WSL2 VM with 12 vCPUs and 7.2 GiB |
| Topology | Docker Compose: 1 API, 1 worker, PostgreSQL 17, Redis 7.4 (AOF), fake receiver, k6. All on the same host, so load generator, services and database compete for the same CPUs |
| HookFlow config | defaults: `WORKER_CONCURRENCY=20`, `DB_MAX_CONNS=20` per process, `RELAY_POLL_INTERVAL=500ms`, `LEASE_DURATION=60s`, bcrypt 12 |
| Receiver | Go `cmd/receiver`, responds in about 1 ms unless the scenario adds delay or errors |
| Load | k6 0.55 `shared-iterations`; every request is a new event with a unique idempotency key |

**Definitions:**
* *Ingest rate*: accepted events per second over the k6 run. Each `202` means the event and its
  deliveries are committed.
* *API latency*: client-side `POST /events` latency (p50/p95/p99).
* *Delivery throughput*: delivered ÷ (last completion − first creation).
* *End-to-end latency*: `completed_at − created_at` per delivery. This includes time queued behind
  the backlog, so under sustained overload it grows with the backlog.
* *Duplicates*: the same `X-HookFlow-Delivery-Id` acknowledged twice by the receiver.

## Results

| Scenario | Events → deliveries | Ingest rate | API p50 / p95 / p99 | Delivery throughput | End-to-end p50 / p95 | Outcome | Duplicates |
|---|---|---|---|---|---|---|---|
| 100 events | 100 → 100 | 808/s | 8 / 17 / 28 ms | 161/s* | 516 / 528 ms | all delivered | 0 |
| 1 000 events | 1 000 → 1 000 | 962/s | 15 / 40 / 129 ms | **476/s** | 0.99 / 1.17 s | all delivered | 0 |
| 10 000 events (50 VUs) | 10 000 → 10 000 | 710/s | 66 / 115 / 139 ms | **522/s** | 5.0 / 5.9 s | all delivered | 0 |
| Fan-out to 3 endpoints | 1 000 → 3 000 | 631/s | 20 / 86 / 126 ms | **648/s** | 2.6 / 3.1 s | all delivered | 0 |
| Slow receiver (200 ms) | 1 000 → 1 000 | 1 121/s | 13 / 36 / 92 ms | 92/s | 5.2 / 9.6 s | all delivered | 0 |
| Receiver returns 500, schedule `[1,1]` | 500 → 500 | 1 274/s | 12 / 23 / 64 ms | — | — | 500 dead-lettered after exactly 3 attempts (1 500 attempts) | 0 |
| Large payload (60 KB) | 500 → 500 | 252/s | 29 / 76 / 96 ms | 219/s | 557 / 594 ms | all delivered | 0 |
| Redis restarted at t+3 s | 3 000 → 3 000 | 859/s | 19 / 46 / 71 ms | 343/s | 4.8 / 5.3 s | all delivered | 0 |
| Worker SIGKILLed at t+3 s, restarted 3 s later | 3 000 → 3 000 | 918/s | 18 / 44 / 64 ms | 41/s† | 8.9 / 9.5 s | all delivered (3 015 attempts) | **9** |

\* With 100 events the run is too short for throughput to be meaningful. End-to-end latency at low
load (~0.3–0.5 s) is dominated by the relay's 500 ms poll interval.
† Dominated by the 60 s lease: deliveries in flight on the killed worker wait for the lease to
expire before the reaper hands them out again.

**Resource peaks** (sampled every 2 s): API ≤ 31 MiB RSS (60 KB payloads), worker ≤ 28 MiB,
PostgreSQL ≤ 293 MiB. The worker's 20-connection pool and its 20 workers were saturated in every
throughput scenario. The API pool reached 20 of 20 in the 10 000-event run.

## What the numbers show

**1. A hot row capped delivery at about 250/s per endpoint, now fixed.** The first full run (same
machine, same scenarios) measured:

| Scenario | Before | After |
|---|---|---|
| 1 000 events: delivery throughput | 251/s | 476/s |
| 10 000 events: delivery throughput | 195/s | 522/s |
| 10 000 events: end-to-end p50 | 27.4 s | 5.0 s |
| 10 000 events: ingest rate | 471/s | 710/s |
| Fan-out ×3: delivery throughput | 536/s | 648/s |

Fan-out to three endpoints was about twice as fast as one endpoint with the same 20 workers, which
pointed to per-endpoint contention rather than worker capacity. The cause was the endpoint health
update in the attempt transaction: every successful delivery wrote `last_success_at` on the same
`webhook_endpoints` row, so all workers serialized on its row lock, one commit at a time. Successes
now update the row only when health changes or the timestamp is over a second old; rows that don't
match an `UPDATE`'s `WHERE` are not locked. Analytics counters had already been sharded for the same
reason (ADR 0008).

**2. Under sustained overload, the backlog grows and is drained, nothing is lost.** In the
10 000-event run, ingestion (710/s) outpaced delivery (522/s). The queue peaked at about 3 300 due
deliveries and drained completely. Accepting events faster than they can be delivered, without
dropping them, is the point of the durable queue.

**3. The worker pool is the limit for slow receivers.** With 200 ms responses, 20 workers can do at
most 100 deliveries/s; we measured 92/s. Throughput scales with `WORKER_CONCURRENCY` or more worker
processes, and the per-endpoint concurrency cap keeps one slow receiver from starving others.

**4. Failure handling is exact under load.** 500 deliveries to a receiver returning 500 produced
exactly 1 500 attempts (first attempt plus 2 retries) and 500 dead letters. None were lost or
retried extra times.

**5. Redis restart: no loss, no duplicates.** The Redis Stream (AOF-persisted) and the PostgreSQL
queue of record carried every delivery through the restart.

**6. Worker crash: at-least-once, as designed.** Killing the worker mid-run lost no deliveries. Nine
requests that had reached the receiver, but whose result had not been recorded when the process
died, were delivered again after their leases expired. This is the documented at-least-once
behavior (ADR 0003), and why receivers deduplicate on `X-HookFlow-Event-Id`. Lowering
`LEASE_DURATION` shortens recovery time; it must stay above `DELIVERY_TIMEOUT + 10s`.

## Caveats

* Single host: k6, the API, the worker and PostgreSQL share 12 vCPUs, so absolute numbers understate
  a deployment where they run on separate machines.
* One API and one worker process. Both are stateless and scale horizontally, but multi-process
  scaling was not load-tested here (correctness with three concurrent workers is covered by
  integration tests).
* The queue-depth gauge refreshes every 15 s, so queue peaks are approximate.

## Reproducing

```sh
docker compose up -d --build
docker compose --profile loadtest up -d receiver
# .env must allow the private receiver: ALLOW_INSECURE_HTTP=true, SSRF_ALLOWED_CIDRS=172.16.0.0/12
./scripts/loadtest.sh baseline-10k EVENTS=10000 VUS=50
./scripts/loadtest.sh fanout-3 EVENTS=1000 ENDPOINTS=3
./scripts/loadtest.sh slow RECEIVER='http://receiver:9999/slow?ms=200'
./scripts/loadtest.sh failing RECEIVER=http://receiver:9999/status/500 RETRY_SCHEDULE=1,1 EVENTS=500
./scripts/loadtest.sh large EVENTS=500 VUS=10 PAYLOAD_BYTES=60000
./scripts/loadtest.sh redis-restart EVENTS=3000 RECEIVER='http://receiver:9999/slow?ms=20' CHAOS=redis-restart CHAOS_AFTER=3
./scripts/loadtest.sh worker-kill EVENTS=3000 RECEIVER='http://receiver:9999/slow?ms=20' CHAOS=worker-kill CHAOS_AFTER=3
```

Each run writes a JSON result to `tests/load/results/` (not committed).

# ADR 0001: Modular monolith with two processes

Status: accepted

## Context
HookFlow has distinct concerns (API, delivery engine, retries, analytics) but a single team and
a single datastore. Microservices would add network hops, distributed transactions and deployment
overhead without a scaling need that justifies them.

## Decision
One Go module, two binaries: `hookflow-api` (stateless HTTP) and `hookflow-worker` (background engine),
plus `hookflow-migrate` and a tiny `hookflow-healthcheck` probe. Modules live in `internal/<module>`
with handlers → services → repositories layering. Processes coordinate only through PostgreSQL and Redis.

## Consequences
- API and worker scale independently (API by request rate, worker by delivery throughput).
- Module boundaries are package boundaries, so a module could be extracted later if needed.
- A shared schema means migrations must stay backward compatible across one release.

# ADR 0003: At-least-once, unordered delivery

Status: accepted

## Context
A worker can crash after the receiver processed a request but before the result is recorded.
No webhook system can make the remote side effect and the local record atomic.

## Decision
HookFlow guarantees **at-least-once** delivery and does not claim exactly-once or ordering.
- Every request carries `X-HookFlow-Event-Id` (stable across retries and replays) and
  `X-HookFlow-Delivery-Id` (stable across retries of one delivery, new for each replay).
- Receivers deduplicate on the event id; the demo receivers implement this.
- Ingestion is idempotent per `(organization_id, idempotency_key)`; reusing a key with a different
  payload is a `409`.
- Replays create new delivery rows that reference the original; history is never overwritten.
  At most one replay of a given delivery can be in flight (partial unique index).

## Consequences
- Receivers must be idempotent — documented in the README and the webhook format docs.
- Ordering-sensitive consumers must use the event `created_at`/business versioning.

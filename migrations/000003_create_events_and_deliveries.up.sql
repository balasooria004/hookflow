-- Events, deliveries (the transactional outbox / queue of record) and attempt history.

CREATE TABLE events (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id         UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    event_type              TEXT NOT NULL CHECK (
                                char_length(event_type) <= 128
                                AND event_type ~ '^[a-z0-9_]+(\.[a-z0-9_]+)+$'),
    source                  TEXT NOT NULL DEFAULT '' CHECK (char_length(source) <= 100),
    idempotency_key         TEXT CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    -- SHA-256 of the canonical request; detects reuse of an idempotency key with a different payload.
    payload_hash            BYTEA NOT NULL CHECK (octet_length(payload_hash) = 32),
    data                    JSONB NOT NULL CHECK (jsonb_typeof(data) = 'object'),
    metadata                JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(metadata) = 'object'),
    -- The events table doubles as the append-only ingestion ledger: who ingested it and when.
    ingested_by_api_key_id  UUID,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, ingested_by_api_key_id)
        REFERENCES api_keys (organization_id, id) ON DELETE SET NULL (ingested_by_api_key_id)
);

-- Idempotency keys are unique per organization (for the event retention window).
CREATE UNIQUE INDEX events_org_idempotency_key ON events (organization_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
-- Keyset pagination of the event history.
CREATE INDEX events_org_created_idx ON events (organization_id, created_at DESC, id DESC);
CREATE INDEX events_org_type_created_idx ON events (organization_id, event_type, created_at DESC);

CREATE TABLE deliveries (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id         UUID NOT NULL,
    event_id                UUID NOT NULL,
    endpoint_id             UUID NOT NULL,
    status                  TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
                                'pending', 'processing', 'delivered',
                                'retry_scheduled', 'failed', 'cancelled')),
    -- Incremented when a worker claims the delivery, so crash loops still exhaust attempts.
    attempt_count           INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Last time the outbox relay published this delivery to the Redis stream.
    dispatched_at           TIMESTAMPTZ,
    -- Lease held by the worker currently processing the delivery. lease_token fences stale writers.
    lease_owner             TEXT,
    lease_token             UUID,
    lease_expires_at        TIMESTAMPTZ,
    last_attempt_at         TIMESTAMPTZ,
    last_status_code        INTEGER,
    last_error              TEXT,
    -- Why the delivery ended in failed/cancelled (e.g. max_attempts_exceeded, non_retryable_status).
    failure_reason          TEXT,
    -- Replays are new rows that point at the original delivery (never at another replay).
    replay_of_delivery_id   UUID,
    completed_at            TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    -- Composite foreign keys: a delivery can only reference its own tenant's event and endpoint.
    FOREIGN KEY (organization_id, event_id)
        REFERENCES events (organization_id, id) ON DELETE CASCADE,
    FOREIGN KEY (organization_id, endpoint_id)
        REFERENCES webhook_endpoints (organization_id, id) ON DELETE CASCADE,
    FOREIGN KEY (organization_id, replay_of_delivery_id)
        REFERENCES deliveries (organization_id, id) ON DELETE CASCADE,
    CONSTRAINT deliveries_lease_matches_status CHECK (
        (status = 'processing'
            AND lease_owner IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (status <> 'processing'
            AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL)),
    CONSTRAINT deliveries_completed_at_matches_status CHECK (
        (status IN ('delivered', 'failed', 'cancelled')) = (completed_at IS NOT NULL)),
    CONSTRAINT deliveries_replay_not_self CHECK (replay_of_delivery_id IS DISTINCT FROM id)
);

-- Exactly one original delivery per (event, endpoint); replays are additional rows.
CREATE UNIQUE INDEX deliveries_event_endpoint_original_key ON deliveries (event_id, endpoint_id)
    WHERE replay_of_delivery_id IS NULL;
-- At most one in-flight replay per original delivery (makes concurrent replay requests safe).
CREATE UNIQUE INDEX deliveries_one_active_replay_key ON deliveries (replay_of_delivery_id)
    WHERE replay_of_delivery_id IS NOT NULL
      AND status IN ('pending', 'processing', 'retry_scheduled');
-- Due work for the outbox relay / fallback poller. Partial: only live rows are indexed.
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at)
    WHERE status IN ('pending', 'retry_scheduled');
-- Expired leases for the reaper.
CREATE INDEX deliveries_lease_expiry_idx ON deliveries (lease_expires_at)
    WHERE status = 'processing';
-- History queries.
CREATE INDEX deliveries_org_created_idx ON deliveries (organization_id, created_at DESC, id DESC);
CREATE INDEX deliveries_org_endpoint_created_idx
    ON deliveries (organization_id, endpoint_id, created_at DESC, id DESC);
CREATE INDEX deliveries_org_status_created_idx
    ON deliveries (organization_id, status, created_at DESC, id DESC);
CREATE INDEX deliveries_event_idx ON deliveries (event_id);
-- Dead-letter queue listing.
CREATE INDEX deliveries_dead_letter_idx ON deliveries (organization_id, completed_at DESC, id DESC)
    WHERE status = 'failed';

CREATE TRIGGER deliveries_set_updated_at BEFORE UPDATE ON deliveries
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE delivery_attempts (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id     UUID NOT NULL,
    delivery_id         UUID NOT NULL,
    attempt_number      INTEGER NOT NULL CHECK (attempt_number >= 1),
    outcome             TEXT NOT NULL CHECK (outcome IN (
                            'success', 'retryable_failure', 'permanent_failure', 'abandoned')),
    request_url         TEXT NOT NULL,
    -- Request headers as sent (never contains the signing secret itself).
    request_headers     JSONB NOT NULL DEFAULT '{}',
    response_status     INTEGER,
    response_headers    JSONB,
    -- Truncated by the application (4 KiB).
    response_body       TEXT,
    error               TEXT,
    duration_ms         INTEGER CHECK (duration_ms >= 0),
    worker_id           TEXT NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL,
    completed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id, delivery_id)
        REFERENCES deliveries (organization_id, id) ON DELETE CASCADE,
    -- One record per attempt number; also rejects a stale worker double-recording an attempt.
    UNIQUE (delivery_id, attempt_number)
);

CREATE INDEX delivery_attempts_org_completed_idx
    ON delivery_attempts (organization_id, completed_at DESC);

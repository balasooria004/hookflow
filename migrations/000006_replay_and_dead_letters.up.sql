-- Phase 4: replay batches and dead-letter dismissal.

-- Date-range replay requests, processed asynchronously by workers in chunks.
-- The (cursor_created_at, cursor_id) pair records progress so a batch resumes
-- where it stopped if its worker crashes; lease_expires_at lets another
-- worker take over an abandoned batch.
CREATE TABLE replay_batches (
    id                  UUID PRIMARY KEY DEFAULT hookflow_uuidv7(),
    organization_id     UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    endpoint_id         UUID NOT NULL,
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    -- Statuses of the original deliveries to replay, e.g. {failed,cancelled}.
    delivery_statuses   TEXT[] NOT NULL CHECK (
                            cardinality(delivery_statuses) >= 1
                            AND delivery_statuses <@ ARRAY['delivered', 'failed', 'cancelled']),
    event_types         TEXT[],
    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    matched             INTEGER NOT NULL DEFAULT 0 CHECK (matched >= 0),
    replays_created     INTEGER NOT NULL DEFAULT 0 CHECK (replays_created >= 0),
    skipped             INTEGER NOT NULL DEFAULT 0 CHECK (skipped >= 0),
    cursor_created_at   TIMESTAMPTZ,
    cursor_id           UUID,
    lease_owner         TEXT,
    lease_expires_at    TIMESTAMPTZ,
    error               TEXT,
    requested_by_type   TEXT NOT NULL CHECK (requested_by_type IN ('user', 'api_key', 'system')),
    requested_by_id     TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    FOREIGN KEY (organization_id, endpoint_id)
        REFERENCES webhook_endpoints (organization_id, id) ON DELETE CASCADE,
    CONSTRAINT replay_batches_window_valid CHECK (window_end > window_start)
);

-- Work queue for the batch runner (only unfinished batches are indexed).
CREATE INDEX replay_batches_open_idx ON replay_batches (created_at)
    WHERE status IN ('pending', 'running');
CREATE INDEX replay_batches_org_created_idx ON replay_batches (organization_id, created_at DESC, id DESC);

CREATE TRIGGER replay_batches_set_updated_at BEFORE UPDATE ON replay_batches
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Replays created by a batch point at it (replay history).
ALTER TABLE deliveries ADD COLUMN replay_batch_id UUID;
ALTER TABLE deliveries ADD CONSTRAINT deliveries_replay_batch_fk
    FOREIGN KEY (organization_id, replay_batch_id)
    REFERENCES replay_batches (organization_id, id) ON DELETE SET NULL (replay_batch_id);

-- "Cancel" on a dead letter dismisses it from the dead-letter queue without
-- rewriting its history: status stays 'failed', dismissed_at is set.
ALTER TABLE deliveries ADD COLUMN dismissed_at TIMESTAMPTZ;
ALTER TABLE deliveries ADD CONSTRAINT deliveries_dismissed_only_failed
    CHECK (dismissed_at IS NULL OR status = 'failed');

-- Replay history of a delivery (all replays, not only active ones).
CREATE INDEX deliveries_replay_of_idx ON deliveries (replay_of_delivery_id, created_at DESC)
    WHERE replay_of_delivery_id IS NOT NULL;

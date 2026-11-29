-- Webhook destinations registered by an organization.

CREATE TABLE webhook_endpoints (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id             UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name                        TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 100),
    description                 TEXT NOT NULL DEFAULT '' CHECK (char_length(description) <= 500),
    url                         TEXT NOT NULL CHECK (char_length(url) BETWEEN 1 AND 2048),
    -- Exact event types ("order.created"), prefix wildcards ("order.*") or "*".
    subscribed_events           TEXT[] NOT NULL CHECK (cardinality(subscribed_events) BETWEEN 1 AND 100),
    enabled                     BOOLEAN NOT NULL DEFAULT true,
    -- HMAC signing secret, encrypted with AES-256-GCM (nonce || ciphertext || tag).
    -- It cannot be hashed because the worker needs the plaintext to sign requests.
    signing_secret_ciphertext   BYTEA NOT NULL,
    signing_secret_key_version  SMALLINT NOT NULL DEFAULT 1,
    -- NULL means "no endpoint-specific rate limit".
    rate_limit_per_second       INTEGER CHECK (rate_limit_per_second BETWEEN 1 AND 10000),
    max_concurrency             INTEGER NOT NULL DEFAULT 10 CHECK (max_concurrency BETWEEN 1 AND 1000),
    -- Health, maintained by the delivery engine.
    consecutive_failures        INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_success_at             TIMESTAMPTZ,
    last_failure_at             TIMESTAMPTZ,
    disabled_reason             TEXT,
    -- Soft delete keeps delivery history intact.
    deleted_at                  TIMESTAMPTZ,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id)
);

-- Endpoint listing and fan-out matching are always scoped to one organization,
-- and organizations have few endpoints, so a per-org index is sufficient.
CREATE INDEX webhook_endpoints_org_idx ON webhook_endpoints (organization_id, created_at DESC)
    WHERE deleted_at IS NULL;

CREATE TRIGGER webhook_endpoints_set_updated_at BEFORE UPDATE ON webhook_endpoints
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Phase 5: hourly rollups for analytics.
--
-- Analytics never scan delivery history. Counters are incremented inside the
-- transactions that already record attempts (delivery_stats_hourly) and
-- ingest events (event_stats_hourly).
--
-- Sharded counters: a single row per endpoint-hour would be updated by every
-- worker delivering to that endpoint, and a single row per organization-hour
-- by every ingestion request, serializing them on one row lock. Each write
-- picks a random shard (0-15) instead and reads sum the shards, so up to 16
-- writers proceed in parallel.

CREATE TABLE delivery_stats_hourly (
    organization_id     UUID NOT NULL,
    endpoint_id         UUID NOT NULL,
    bucket_start        TIMESTAMPTZ NOT NULL,
    shard               SMALLINT NOT NULL CHECK (shard BETWEEN 0 AND 15),
    attempts            BIGINT NOT NULL DEFAULT 0,
    successes           BIGINT NOT NULL DEFAULT 0,
    retryable_failures  BIGINT NOT NULL DEFAULT 0,
    permanent_failures  BIGINT NOT NULL DEFAULT 0,
    -- attempts after the first one for a delivery
    retries             BIGINT NOT NULL DEFAULT 0,
    -- deliveries that reached delivered / failed (dead letter) in this hour
    delivered           BIGINT NOT NULL DEFAULT 0,
    dead_lettered       BIGINT NOT NULL DEFAULT 0,
    latency_sum_ms      BIGINT NOT NULL DEFAULT 0,
    -- counts per latency bucket, bounds in internal/stats (10ms ... 10s, overflow)
    latency_buckets     BIGINT[] NOT NULL DEFAULT '{0,0,0,0,0,0,0,0,0,0,0}'
                        CHECK (cardinality(latency_buckets) = 11),
    PRIMARY KEY (organization_id, endpoint_id, bucket_start, shard),
    FOREIGN KEY (organization_id, endpoint_id)
        REFERENCES webhook_endpoints (organization_id, id) ON DELETE CASCADE
);

CREATE INDEX delivery_stats_org_bucket_idx ON delivery_stats_hourly (organization_id, bucket_start);

CREATE TABLE event_stats_hourly (
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    bucket_start    TIMESTAMPTZ NOT NULL,
    shard           SMALLINT NOT NULL CHECK (shard BETWEEN 0 AND 15),
    events          BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (organization_id, bucket_start, shard)
);

-- Retention scans events per organization by age (events_org_created_idx
-- already serves this); audit retention needs an age index.
CREATE INDEX audit_logs_created_idx ON audit_logs (created_at);

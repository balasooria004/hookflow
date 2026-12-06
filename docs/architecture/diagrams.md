# Architecture diagrams

These diagrams are written in Mermaid, which GitHub renders inline. Design rationale is in
[implementation-plan.md](implementation-plan.md) and [the ADRs](../decisions).

## 1. System overview

```mermaid
flowchart LR
    subgraph Producers
        SS["ShopSphere backend<br/>(API key, events:write)"]
        DASH["Dashboard users<br/>(JWT)"]
    end

    subgraph HookFlow
        API["hookflow-api<br/>auth · validation · RBAC<br/>ingestion · queries · replay"]
        PG[("PostgreSQL<br/>queue of record<br/>events · deliveries · attempts<br/>rollups · audit")]
        RS[["Redis<br/>Stream hookflow:deliveries<br/>token buckets · auth limits"]]
        subgraph Worker["hookflow-worker (N processes)"]
            RELAY["Outbox relay"]
            CONS["Stream consumer"]
            POOL["Worker pool<br/>sign · SSRF-safe HTTP"]
            BG["Reaper · replay batches<br/>retention · queue sampler"]
        end
    end

    subgraph Receivers["Webhook receivers"]
        PA["Payment Analytics"]
        INV["Inventory"]
        SHIP["Shipping"]
        NOTIF["Notifications"]
    end

    PROM["Prometheus + Grafana"]

    SS -- "POST /api/v1/events" --> API
    DASH -- "manage, replay, analytics" --> API
    API -- "1 tx: event + deliveries" --> PG
    RELAY -- "claim due rows<br/>SKIP LOCKED" --> PG
    RELAY -- "XADD ids" --> RS
    RS -- "XREADGROUP" --> CONS
    CONS --> POOL
    POOL -- "lease claim / fenced result" --> PG
    POOL -- "token bucket" --> RS
    POOL -- "signed POST" --> PA & INV & SHIP & NOTIF
    BG --> PG
    PROM -. "/metrics" .-> API & Worker
```

## 2. Delivery lifecycle: success, retry, dead letter, replay

```mermaid
sequenceDiagram
    autonumber
    participant SS as ShopSphere
    participant API as hookflow-api
    participant PG as PostgreSQL
    participant R as Relay
    participant RS as Redis Stream
    participant W as Worker
    participant INV as Inventory

    SS->>API: POST /events (idempotency_key)
    API->>PG: BEGIN · INSERT event · INSERT deliveries (pending) · COMMIT
    API-->>SS: 202 Accepted (durable)
    R->>PG: UPDATE … SET dispatched_at WHERE due … FOR UPDATE SKIP LOCKED
    R->>RS: XADD delivery_id
    W->>RS: XREADGROUP
    W->>PG: UPDATE status=processing, lease_token=T WHERE status IN (pending, retry_scheduled)
    W->>INV: POST signed webhook (t=…, v1=HMAC)
    INV-->>W: 500
    W->>PG: attempt 1 + status=retry_scheduled, next_attempt_at=now+2s WHERE lease_token=T
    Note over R,W: …2s later the relay dispatches it again
    W->>INV: POST (attempt 2)
    INV-->>W: 200
    W->>PG: attempt 2 + status=delivered WHERE lease_token=T
    Note over W,PG: If attempts run out → status=failed (dead letter)
    SS->>API: POST /dead-letters/{id}/replay
    API->>PG: INSERT new delivery (replay_of = original) — original untouched
```

## 3. Delivery state machine

```mermaid
stateDiagram-v2
    [*] --> pending: event ingested (fan-out)
    pending --> processing: atomic claim + lease
    retry_scheduled --> processing: atomic claim + lease (when due)
    processing --> delivered: 2xx
    processing --> retry_scheduled: 408/425/429/5xx, timeout,<br/>connection error (attempts left)
    processing --> failed: other 4xx, 3xx, blocked IP,<br/>or attempts exhausted
    processing --> retry_scheduled: lease expired (worker crash) — reaper
    processing --> failed: lease expired, no attempts left — reaper
    processing --> pending: endpoint at capacity / rate limited<br/>(attempt not consumed)
    pending --> cancelled: user cancel · endpoint disabled/deleted
    retry_scheduled --> cancelled: user cancel · endpoint disabled/deleted
    delivered --> [*]
    failed --> [*]: dead letter (replayable)
    cancelled --> [*]
```

## 4. Data model

```mermaid
erDiagram
    organizations ||--o{ organization_members : has
    users ||--o{ organization_members : "belongs to"
    organizations ||--o{ api_keys : owns
    organizations ||--o{ webhook_endpoints : registers
    organizations ||--o{ events : ingests
    organizations ||--o{ audit_logs : records
    events ||--o{ deliveries : "fans out to"
    webhook_endpoints ||--o{ deliveries : receives
    deliveries ||--o{ delivery_attempts : "tried as"
    deliveries ||--o{ deliveries : "replayed as"
    replay_batches ||--o{ deliveries : creates
    webhook_endpoints ||--o{ delivery_stats_hourly : "rolled up in"

    organizations {
        uuid id PK
        text slug UK
        int_array retry_schedule_seconds
        int event_retention_days
    }
    api_keys {
        uuid id PK
        bytea key_hash UK
        text_array scopes
        timestamptz revoked_at
    }
    webhook_endpoints {
        uuid id PK
        text url
        text_array subscribed_events
        bytea signing_secret_ciphertext
        int rate_limit_per_second
        timestamptz deleted_at
    }
    events {
        uuid id PK
        text event_type
        text idempotency_key
        bytea payload_hash
        jsonb data
    }
    deliveries {
        uuid id PK
        text status
        int attempt_count
        timestamptz next_attempt_at
        uuid lease_token
        uuid replay_of_delivery_id
        timestamptz dismissed_at
    }
    delivery_attempts {
        uuid id PK
        int attempt_number
        text outcome
        int response_status
        int duration_ms
    }
    delivery_stats_hourly {
        timestamptz bucket_start
        smallint shard
        bigint attempts
        bigint_array latency_buckets
    }
```

Every tenant table carries `organization_id`, and child rows reference parents through composite
keys `(organization_id, id)`, so the schema itself rejects cross-tenant links.

## 5. ShopSphere demo topology

```mermaid
flowchart TB
    DEMO["demo container<br/>(narrates the scenario)"] -- "places orders" --> SHOP["ShopSphere<br/>(internal/demo/shopsphere)"]
    DEMO -. "admin API: inject 500 / 429 / slow / down" .-> PA & INV & SHIP & NOTIF
    SHOP -- "order.created → payment.completed → order.confirmed<br/>→ inventory.reserved → shipment.requested" --> HF["HookFlow API + worker"]
    HF -- "payment.*" --> PA["payment-analytics"]
    HF -- "order.confirmed · inventory.reserved · order.cancelled" --> INV["inventory-service"]
    HF -- "shipment.*" --> SHIP["shipping-provider"]
    HF -- "order.created · payment.failed · order.cancelled · shipment.requested" --> NOTIF["notification-service"]
```

Each receiver verifies the HMAC signature with its own secret, deduplicates on
`X-HookFlow-Event-Id`, and logs the business action it would take.

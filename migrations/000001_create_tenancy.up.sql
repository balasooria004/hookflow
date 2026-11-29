-- Tenancy: organizations, users, memberships, API keys.

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TABLE organizations (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                    TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    slug                    TEXT NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9][a-z0-9-]{1,62}$'),
    -- Retry policy: delay (seconds) before retry n. max_attempts = 1 + cardinality.
    retry_schedule_seconds  INTEGER[] NOT NULL DEFAULT '{5,30,120,600,1800}',
    event_retention_days    INTEGER NOT NULL DEFAULT 30 CHECK (event_retention_days BETWEEN 1 AND 365),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT organizations_retry_schedule_valid CHECK (
        cardinality(retry_schedule_seconds) <= 20
        AND array_position(retry_schedule_seconds, NULL) IS NULL
        AND 0 < ALL (retry_schedule_seconds)
        AND 86400 >= ALL (retry_schedule_seconds)
    )
);

CREATE TRIGGER organizations_set_updated_at BEFORE UPDATE ON organizations
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email           TEXT NOT NULL CHECK (char_length(email) BETWEEN 3 AND 320),
    password_hash   TEXT NOT NULL,
    full_name       TEXT NOT NULL DEFAULT '' CHECK (char_length(full_name) <= 200),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX users_email_lower_key ON users (lower(email));

CREATE TRIGGER users_set_updated_at BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE organization_members (
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    user_id         UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    role            TEXT NOT NULL CHECK (role IN ('owner', 'admin', 'developer', 'viewer')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, user_id)
);

-- "Which organizations does this user belong to?" (login).
CREATE INDEX organization_members_user_idx ON organization_members (user_id);

CREATE TRIGGER organization_members_set_updated_at BEFORE UPDATE ON organization_members
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE api_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name            TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 100),
    -- Non-secret leading characters shown in listings so users can identify a key.
    prefix          TEXT NOT NULL,
    -- SHA-256 of the full key. The plaintext key is shown exactly once at creation.
    key_hash        BYTEA NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),
    scopes          TEXT[] NOT NULL CHECK (cardinality(scopes) >= 1),
    created_by      UUID REFERENCES users (id) ON DELETE SET NULL,
    last_used_at    TIMESTAMPTZ,
    expires_at      TIMESTAMPTZ,
    revoked_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Target for composite foreign keys that enforce same-tenant references.
    UNIQUE (organization_id, id)
);

CREATE INDEX api_keys_org_created_idx ON api_keys (organization_id, created_at DESC);

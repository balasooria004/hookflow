-- Append-only audit trail of control-plane operations.

CREATE TABLE audit_logs (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    actor_type      TEXT NOT NULL CHECK (actor_type IN ('user', 'api_key', 'system')),
    actor_id        TEXT,
    action          TEXT NOT NULL CHECK (char_length(action) BETWEEN 1 AND 100),
    resource_type   TEXT NOT NULL CHECK (char_length(resource_type) BETWEEN 1 AND 100),
    resource_id     TEXT,
    metadata        JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(metadata) = 'object'),
    ip_address      INET,
    request_id      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX audit_logs_org_created_idx ON audit_logs (organization_id, created_at DESC, id DESC);
CREATE INDEX audit_logs_org_resource_idx ON audit_logs (organization_id, resource_type, resource_id);

-- Audit rows are immutable: reject UPDATEs at the database level.
CREATE OR REPLACE FUNCTION audit_logs_immutable() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_logs rows are immutable';
END;
$$;

CREATE TRIGGER audit_logs_no_update BEFORE UPDATE ON audit_logs
    FOR EACH ROW EXECUTE FUNCTION audit_logs_immutable();

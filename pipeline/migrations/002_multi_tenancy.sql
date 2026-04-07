-- =============================================================================
-- Migration 002: Multi-tenancy
-- Adds: tenants, users, data_sources tables
--       tenant_id column on documents + document_permissions
-- =============================================================================
-- Run:
--   docker exec -i data-ingestion-pg psql -U admin -d data_ingestion \
--     < pipeline/migrations/002_multi_tenancy.sql
-- =============================================================================


-- ---------------------------------------------------------------------------
-- tenants
-- One row per organisation using the system.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tenants (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT        NOT NULL,
    domain      TEXT        UNIQUE,        -- e.g. "acme.com" (optional)
    is_active   BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  tenants            IS 'One row per organisation (tenant).';
COMMENT ON COLUMN tenants.domain     IS 'Primary email domain for the org — used for auto-tenant resolution.';

DROP TRIGGER IF EXISTS trg_tenants_updated_at ON tenants;
CREATE TRIGGER trg_tenants_updated_at
    BEFORE UPDATE ON tenants
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();


-- ---------------------------------------------------------------------------
-- users
-- One row per human user, always scoped to a tenant.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    email           TEXT        NOT NULL,
    name            TEXT,
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_users_tenant_email UNIQUE (tenant_id, email)
);

COMMENT ON TABLE  users           IS 'Users scoped to a tenant. Email is unique per tenant.';
COMMENT ON COLUMN users.tenant_id IS 'Every user belongs to exactly one tenant.';

CREATE INDEX IF NOT EXISTS idx_users_tenant_id ON users (tenant_id);
CREATE INDEX IF NOT EXISTS idx_users_email     ON users (email);

DROP TRIGGER IF EXISTS trg_users_updated_at ON users;
CREATE TRIGGER trg_users_updated_at
    BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();


-- ---------------------------------------------------------------------------
-- data_sources
-- One connected source per tenant (e.g. one OneDrive account).
-- Stores OAuth tokens and incremental sync state.
-- ---------------------------------------------------------------------------
DO $$ BEGIN
    CREATE TYPE data_source_status AS ENUM (
        'active',
        'syncing',
        'error',
        'disconnected'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS data_sources (
    id                  UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID            NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    source_type         source_type     NOT NULL,   -- reuse existing enum

    -- Display
    name                TEXT            NOT NULL,   -- e.g. "Acme OneDrive"
    status              data_source_status NOT NULL DEFAULT 'active',

    -- OAuth credentials (encrypted at rest in production)
    access_token        TEXT,
    refresh_token       TEXT,
    token_expires_at    TIMESTAMPTZ,

    -- Incremental sync state (Microsoft Graph delta token)
    delta_token         TEXT,
    last_synced_at      TIMESTAMPTZ,
    last_sync_error     TEXT,

    -- Config (root folder IDs, scopes, etc.)
    config              JSONB           NOT NULL DEFAULT '{}',

    created_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_data_sources_tenant_source UNIQUE (tenant_id, source_type, name)
);

COMMENT ON TABLE  data_sources               IS 'One connected data source per tenant.';
COMMENT ON COLUMN data_sources.delta_token   IS 'Graph API delta token for incremental sync — persisted between runs.';
COMMENT ON COLUMN data_sources.access_token  IS 'OAuth access token — encrypt at rest in production.';

CREATE INDEX IF NOT EXISTS idx_data_sources_tenant_id   ON data_sources (tenant_id);
CREATE INDEX IF NOT EXISTS idx_data_sources_source_type ON data_sources (source_type);

DROP TRIGGER IF EXISTS trg_data_sources_updated_at ON data_sources;
CREATE TRIGGER trg_data_sources_updated_at
    BEFORE UPDATE ON data_sources
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();


-- ---------------------------------------------------------------------------
-- Add tenant_id to documents
-- ---------------------------------------------------------------------------
ALTER TABLE documents
    ADD COLUMN IF NOT EXISTS tenant_id UUID REFERENCES tenants (id) ON DELETE CASCADE;

COMMENT ON COLUMN documents.tenant_id IS 'Tenant that owns this document — enforced on every query.';

CREATE INDEX IF NOT EXISTS idx_documents_tenant_id
    ON documents (tenant_id)
    WHERE tenant_id IS NOT NULL;

-- Composite index: most retrieval queries filter by (tenant_id, is_deleted)
CREATE INDEX IF NOT EXISTS idx_documents_tenant_deleted
    ON documents (tenant_id, is_deleted)
    WHERE is_deleted = FALSE;


-- ---------------------------------------------------------------------------
-- Add tenant_id to document_permissions
-- ---------------------------------------------------------------------------
ALTER TABLE document_permissions
    ADD COLUMN IF NOT EXISTS tenant_id UUID REFERENCES tenants (id) ON DELETE CASCADE;

COMMENT ON COLUMN document_permissions.tenant_id IS 'Denormalised for fast ACL queries without joining documents.';

CREATE INDEX IF NOT EXISTS idx_doc_permissions_tenant_id
    ON document_permissions (tenant_id)
    WHERE tenant_id IS NOT NULL;

-- Critical index: used on every RAG retrieval to filter accessible docs
CREATE INDEX IF NOT EXISTS idx_doc_permissions_tenant_email
    ON document_permissions (tenant_id, email)
    WHERE email IS NOT NULL;

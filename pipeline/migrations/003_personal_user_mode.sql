-- =============================================================================
-- Migration 003: Personal (Outlook-based) user mode
--
-- Adds OAuth token storage directly on the users table so each user
-- is their own isolated principal — no tenant/org required.
-- Adds user_id columns to documents and document_permissions as the
-- new isolation key alongside (not replacing) tenant_id.
--
-- Run:
--   docker exec -i data-ingestion-pg psql -U admin -d data_ingestion \
--     < pipeline/migrations/003_personal_user_mode.sql
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Add OAuth token columns to users
-- ---------------------------------------------------------------------------
ALTER TABLE users
    ADD COLUMN IF NOT EXISTS access_token      TEXT,
    ADD COLUMN IF NOT EXISTS refresh_token     TEXT,
    ADD COLUMN IF NOT EXISTS token_expires_at  TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS delta_token       TEXT,
    ADD COLUMN IF NOT EXISTS last_synced_at    TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_sync_error   TEXT,
    ADD COLUMN IF NOT EXISTS onedrive_config   JSONB NOT NULL DEFAULT '{}';

COMMENT ON COLUMN users.access_token     IS 'OneDrive OAuth access token for this personal user.';
COMMENT ON COLUMN users.refresh_token    IS 'OAuth refresh token — used to get new access tokens silently.';
COMMENT ON COLUMN users.token_expires_at IS 'When the access_token expires.';
COMMENT ON COLUMN users.delta_token      IS 'Graph API delta token for incremental OneDrive sync.';
COMMENT ON COLUMN users.onedrive_config  IS 'Per-user sync config e.g. root_folder_id, download_files flag.';

-- Make tenant_id nullable on users (personal users have no org tenant)
ALTER TABLE users
    ALTER COLUMN tenant_id DROP NOT NULL;

-- Unique email per personal user (tenant_id IS NULL means personal mode)
CREATE UNIQUE INDEX IF NOT EXISTS uq_users_personal_email
    ON users (email)
    WHERE tenant_id IS NULL;

-- ---------------------------------------------------------------------------
-- Add user_id to documents
-- ---------------------------------------------------------------------------
ALTER TABLE documents
    ADD COLUMN IF NOT EXISTS user_id UUID REFERENCES users (id) ON DELETE CASCADE;

COMMENT ON COLUMN documents.user_id IS 'Personal user who owns this document (personal mode).';

CREATE INDEX IF NOT EXISTS idx_documents_user_id
    ON documents (user_id)
    WHERE user_id IS NOT NULL;

-- Composite index for fast per-user retrieval
CREATE INDEX IF NOT EXISTS idx_documents_user_deleted
    ON documents (user_id, is_deleted)
    WHERE is_deleted = FALSE;

-- ---------------------------------------------------------------------------
-- Add user_id to document_permissions
-- ---------------------------------------------------------------------------
ALTER TABLE document_permissions
    ADD COLUMN IF NOT EXISTS user_id UUID REFERENCES users (id) ON DELETE CASCADE;

COMMENT ON COLUMN document_permissions.user_id IS 'Owning user in personal mode.';

CREATE INDEX IF NOT EXISTS idx_doc_permissions_user_id
    ON document_permissions (user_id)
    WHERE user_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Allow personal users (no org) — make tenant_id nullable on data_sources too
-- ---------------------------------------------------------------------------
ALTER TABLE data_sources
    ALTER COLUMN tenant_id DROP NOT NULL;

ALTER TABLE documents
    ALTER COLUMN tenant_id DROP NOT NULL;

ALTER TABLE document_permissions
    ALTER COLUMN tenant_id DROP NOT NULL;

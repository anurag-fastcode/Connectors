-- =============================================================================
-- Schema Reference — Column-level documentation for all tables
-- =============================================================================
-- This file describes what is stored in each column and how each source
-- (OneDrive, Jira) populates the shared document model.
--
-- Run to apply comments to a live database:
--   docker exec -i data-ingestion-postgres psql -U admin -d data_ingestion \
--     < pipeline/schema_reference.sql
-- =============================================================================


-- ---------------------------------------------------------------------------
-- documents
-- ---------------------------------------------------------------------------

COMMENT ON TABLE documents IS
'One row per ingested document. Shared by all connectors (OneDrive, Jira, etc.).
 Isolation: tenant_id for org mode, user_id for personal/script mode.';

COMMENT ON COLUMN documents.id IS
'Internal PostgreSQL UUID primary key. Never exposed outside the DB.';

COMMENT ON COLUMN documents.doc_id IS
'Pipeline-generated UUID assigned when the document is first created.
 Stable across re-syncs — used as the Milvus doc_id.';

COMMENT ON COLUMN documents.ingested_at IS
'Timestamp when this document was first written to the DB by the pipeline.';

COMMENT ON COLUMN documents.content_type IS
'Type of content:
  pdf            — PDF file (OneDrive)
  document       — .docx / .doc (OneDrive)
  spreadsheet    — .xlsx / .xls (OneDrive)
  presentation   — .pptx / .ppt (OneDrive)
  text           — plain .txt file (OneDrive)
  markdown       — .md file (OneDrive)
  image          — .png / .jpg / .gif (OneDrive)
  jira_issue     — Jira issue (summary + description + comments + attachments)
  unknown        — unsupported mime type';

COMMENT ON COLUMN documents.title IS
'Human-readable name.
  OneDrive : file name e.g. "Contract.pdf"
  Jira     : "SCRUM-1: Task summary text"';

COMMENT ON COLUMN documents.raw_text IS
'Extracted plain text used for embedding.
  OneDrive : text extracted from the downloaded file (PDF→text, DOCX→text, etc.)
  Jira     : EMPTY STRING — text is stored on disk at file_path and read at embed time';

COMMENT ON COLUMN documents.content_hash IS
'SHA-256 fingerprint used to detect changes and skip unchanged documents on re-sync.
  OneDrive : SHA-256 of the raw file bytes
  Jira     : SHA-256 of "ISSUE-KEY + updated_timestamp"';

COMMENT ON COLUMN documents.source IS
'Origin system: onedrive | jira | google_drive | slack | manual_upload';

COMMENT ON COLUMN documents.source_id IS
'Native identifier in the origin system.
  OneDrive : Graph API item ID e.g. "734BBB99C2416641!104"
  Jira     : Issue key e.g. "SCRUM-1"';

COMMENT ON COLUMN documents.source_url IS
'Direct URL back to the original document.
  OneDrive : webUrl from Graph API e.g. "https://1drv.ms/..."
  Jira     : "https://<site>.atlassian.net/browse/SCRUM-1"';

COMMENT ON COLUMN documents.author_id IS
'Platform-specific user ID of the document creator.
  OneDrive : Azure AD object ID
  Jira     : Atlassian accountId';

COMMENT ON COLUMN documents.author_email IS
'Email address of the document creator. Used as fallback in the ACL
 (always included in allowed_emails even if no explicit permission row exists).';

COMMENT ON COLUMN documents.author_name IS
'Display name of the document creator.';

COMMENT ON COLUMN documents.container_id IS
'ID of the parent container in the source system.
  OneDrive : parent folder ID
  Jira     : project key e.g. "SCRUM"';

COMMENT ON COLUMN documents.container_name IS
'Human-readable name of the parent container.
  OneDrive : folder name
  Jira     : project name e.g. "Scrum Project"';

COMMENT ON COLUMN documents.breadcrumb IS
'Ordered array of folder/container names from root to parent.
  OneDrive : ["Engineering", "Contracts"] (from Graph parentReference path)
  Jira     : ["Scrum Project"]';

COMMENT ON COLUMN documents.source_created_at IS
'When the document was originally created in the source system (not when ingested).';

COMMENT ON COLUMN documents.source_modified_at IS
'When the document was last modified in the source system.
 Used in incremental sync queries to detect changes.';

COMMENT ON COLUMN documents.file_path IS
'Absolute local disk path to the stored file.
  OneDrive : path to the downloaded binary file
             e.g. ".../scripts/raw/onedrive/<user>/<folder>/file.pdf"
  Jira     : path to the .txt file containing issue text + attachment text
             e.g. ".../scripts/raw/jira/<user>/<PROJECT>/SCRUM-1.txt"
  NULL if the file has not been saved to disk.';

COMMENT ON COLUMN documents.extra IS
'JSONB blob for source-specific fields that do not fit shared columns.

  OneDrive fields:
    drive_id              — OneDrive drive ID
    file_path             — duplicate of file_path column (legacy)
    mime_type             — MIME type e.g. "application/pdf"
    size_bytes            — file size in bytes
    etag                  — Graph API eTag for change detection
    last_modified_by_email — email of the last editor

  Jira fields:
    issue_type    — "Story", "Task", "Bug", "Subtask", etc.
    status        — "To Do", "In Progress", "Done", etc.
    priority      — "Highest", "High", "Medium", "Low", "Lowest"
    labels        — array of label strings e.g. ["backend", "api"]
    project_key   — Jira project key e.g. "SCRUM"
    cloud_id      — Atlassian cloud site UUID
    file_path     — path to the .txt file on disk
    attachments   — array of attachment filenames e.g. ["doc.docx", "spec.pdf"]';

COMMENT ON COLUMN documents.is_public IS
'true if this document is accessible to everyone in the organisation.
 When true the embed service includes it for all users regardless of ACL.';

COMMENT ON COLUMN documents.is_deleted IS
'Soft-delete flag. Set to true when a file is deleted in OneDrive (delta sync)
 or manually removed. Rows are never hard-deleted so history is preserved.';

COMMENT ON COLUMN documents.tenant_id IS
'Owning tenant in org/multi-tenant mode. NULL for personal (script) mode.';

COMMENT ON COLUMN documents.user_id IS
'Owning user in personal mode (scripts/sync.py, scripts/jira_sync.py).
 NULL in org/tenant mode.';


-- ---------------------------------------------------------------------------
-- document_permissions
-- ---------------------------------------------------------------------------

COMMENT ON TABLE document_permissions IS
'Per-document ACL entries. One row per (document, principal) pair.
 At embed time these rows are collapsed into an allowed_emails array
 stored on every Milvus chunk for fast vector search filtering.';

COMMENT ON COLUMN document_permissions.document_id IS
'References documents.id. All permission rows are cascade-deleted when the document is deleted.';

COMMENT ON COLUMN document_permissions.tenant_id IS
'Denormalised from the document for faster ACL queries without an extra join.';

COMMENT ON COLUMN document_permissions.user_id IS
'Owning personal user (personal mode only).';

COMMENT ON COLUMN document_permissions.email IS
'User email address. PRIMARY field used for ACL filtering at query time:
   array_contains(allowed_emails, querying_user_email)
  OneDrive : populated from Microsoft Graph permission grantedTo.user.email
  Jira     : reporter email (role=owner), assignee email (role=member),
             syncing user email (role=member, always added as fallback)';

COMMENT ON COLUMN document_permissions.group_id IS
'Platform group ID. Used for OneDrive org-wide shared links.';

COMMENT ON COLUMN document_permissions.group_name IS
'Human-readable group name.
  e.g. "organization" for org-wide OneDrive links, "anonymous" for public links.';

COMMENT ON COLUMN document_permissions.role IS
'Access level granted to this principal:
  owner  — document creator (Jira reporter, OneDrive owner)
  write  — can edit (OneDrive)
  read   — read-only (OneDrive)
  member — Jira assignee or syncing user fallback';


-- ---------------------------------------------------------------------------
-- users
-- ---------------------------------------------------------------------------

COMMENT ON TABLE users IS
'One row per authenticated user. Supports both personal mode (tenant_id IS NULL)
 and org mode (tenant_id IS NOT NULL). Stores OAuth tokens for all connectors.';

COMMENT ON COLUMN users.tenant_id IS
'NULL for personal users (script mode). Set for org/tenant users.';

COMMENT ON COLUMN users.email IS
'User email. Unique per personal user (enforced by partial unique index where tenant_id IS NULL).';

COMMENT ON COLUMN users.access_token IS
'Current OAuth access token — OneDrive ONLY.
  OneDrive : Microsoft Graph Bearer token
  Jira     : NOT stored here — lives in onedrive_config->jira_access_token
             (kept separate so a Jira re-auth never overwrites the OneDrive token)';

COMMENT ON COLUMN users.refresh_token IS
'OAuth refresh token — OneDrive ONLY.
  OneDrive : always present (offline_access scope)
  Jira     : NOT stored here — lives in onedrive_config->jira_refresh_token';

COMMENT ON COLUMN users.token_expires_at IS
'Access token expiry — OneDrive ONLY.
  OneDrive : set from expires_in in the token response
  Jira     : NULL (Atlassian does not return expires_in; stored as jira_access_token in JSONB)';

COMMENT ON COLUMN users.delta_token IS
'Incremental sync cursor — OneDrive ONLY.
  OneDrive : Microsoft Graph delta token string (opaque)
  Jira     : NOT stored here — lives in onedrive_config->jira_delta_token as an ISO 8601
             datetime e.g. "2026-04-02T08:16:00+00:00", used in JQL: updated >= "YYYY/MM/DD HH:mm"';

COMMENT ON COLUMN users.last_synced_at IS
'Timestamp of the last completed sync run (success or failure).';

COMMENT ON COLUMN users.last_sync_error IS
'Error message from the last failed sync. NULL when the last sync was clean.';

COMMENT ON COLUMN users.onedrive_config IS
'Per-user connector config stored as JSONB. Used for both OneDrive and Jira users.

  OneDrive user example:
  {
    "download_files":            true,
    "root_folder_id":            null,
    "onedrive_last_embedded_at": "2026-04-02T08:30:00+00:00"
  }

  Jira user example:
  {
    "jira_cloud_id":          "86d20569-8abe-4b3a-813b-138781db9df7",
    "jira_site_url":          "https://yourcompany.atlassian.net",
    "jira_site_name":         "yourcompany",
    "jira_access_token":      "<Atlassian OAuth 2.0 Bearer token>",
    "jira_refresh_token":     "<Atlassian refresh token>",
    "jira_delta_token":       "2026-04-02T08:16:00+00:00",
    "jira_last_embedded_at":  "2026-04-02T08:30:00+00:00",
    "jira_last_sync_error":   null
  }

  A user with BOTH OneDrive and Jira will have all keys present simultaneously.
  The shared access_token / refresh_token / delta_token columns are OneDrive-only.';


-- ---------------------------------------------------------------------------
-- tenants
-- ---------------------------------------------------------------------------

COMMENT ON TABLE tenants IS
'One row per organisation in multi-tenant/org mode. Not used in personal script mode.';

COMMENT ON COLUMN tenants.domain IS
'Primary email domain e.g. "acme.com". Used for auto-tenant resolution on login.';


-- ---------------------------------------------------------------------------
-- data_sources
-- ---------------------------------------------------------------------------

COMMENT ON TABLE data_sources IS
'One connected data source per tenant (org mode only).
 Not used in personal/script mode — users table stores tokens directly instead.';

COMMENT ON COLUMN data_sources.source_type IS
'Connector type: onedrive | jira | google_drive | slack | manual_upload';

COMMENT ON COLUMN data_sources.status IS
'Current sync status: active | syncing | error | disconnected';

COMMENT ON COLUMN data_sources.delta_token IS
'Incremental sync cursor. Same semantics as users.delta_token but scoped to a tenant source.';

COMMENT ON COLUMN data_sources.config IS
'Source-specific configuration JSONB e.g. root folder IDs, OAuth scopes, project filters.';

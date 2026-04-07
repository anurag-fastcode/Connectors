# Google Drive ACL-Aware Integration

## Overview

This implementation provides **ACL-aware** (Access Control List) file syncing from Google Drive, mirroring the OneDrive architecture. Each file's permissions are fetched and stored, enabling user-specific document filtering in the chatbot.

## Architecture

### How It Works

```
user@example.com (Google account)
         ↓
Step 1: Authenticate once → get access token
         ↓
Step 2: Register user in PostgreSQL DB
         ↓
Step 3: Sync runs → downloads all files from Google Drive
         For each file → fetches who has access
         e.g. file "contracts.pdf" shared with → bob@example.com, alice@example.com
         ↓
Step 4: Stored in DB:
         documents row: file downloaded, text extracted
         document_permissions: [bob@example.com, alice@example.com]
         ↓
Step 5: Chatbot query → filter by user email → only their docs
```

### Components Created

1. **`scripts/google_auth.py`** - OAuth authentication flow
2. **`connectors/google_drive_sync.py`** - Core sync connector with ACL fetching
3. **`pipeline/google_drive_sync_service.py`** - Sync orchestration service
4. **`scripts/google_drive_sync.py`** - User-facing sync script
5. **`scripts/google_drive_embed.py`** - Embedding generation script
6. **`permissions/access_control.py`** - Added `normalize_google_drive_permissions()`

## Key Features

### ✅ ACL-Aware Permissions
- Fetches file-level permissions from Google Drive API
- Supports:
  - **User permissions** (individual email addresses)
  - **Group permissions** (Google Groups)
  - **Domain-wide sharing** (anyone@yourdomain.com)
  - **Anyone with link** (public sharing)

### ✅ Incremental Sync
- Uses Google Drive Changes API with page tokens
- Only syncs modified files after first run
- Handles file deletions (soft-delete in DB)

### ✅ Content Extraction
- **Native Google formats**: Docs, Sheets, Slides (exported to Office formats)
- **Office formats**: DOCX, XLSX, PPTX
- **PDFs, images, text files**
- Text extraction via `pipeline/text_extractor.py`

### ✅ Token Management
- Automatic token refresh using refresh tokens
- Tokens stored in `users.onedrive_config` JSONB field:
  - `google_access_token`
  - `google_refresh_token`
  - `google_token_expires_at`
  - `google_drive_page_token` (for incremental sync)
  - `google_drive_last_embedded_at` (skip unchanged embeds)

## Usage

### 1. Prerequisites

Ensure you have Google OAuth credentials in `.env`:

```bash
GOOGLE_CLIENT_ID=your-client-id.apps.googleusercontent.com
GOOGLE_CLIENT_SECRET=GOCSPX-your-secret
```

### 2. Authenticate User

```bash
python scripts/google_auth.py
```

This will:
- Open browser for Google sign-in
- Request Drive read permissions
- Save tokens to PostgreSQL
- Print user ID and email

### 3. Sync Files

```bash
# Sync specific user
python scripts/google_drive_sync.py --email user@example.com

# Sync all authenticated Google Drive users
python scripts/google_drive_sync.py

# Force full re-sync (ignore page token)
python scripts/google_drive_sync.py --email user@example.com --full
```

### 4. Generate Embeddings

```bash
# Embed specific user's documents
python scripts/google_drive_embed.py --email user@example.com

# Embed all users
python scripts/google_drive_embed.py

# Force re-embed everything
python scripts/google_drive_embed.py --email user@example.com --force
```

## Permission Model

### Google Drive Permission Types

The connector normalizes Google Drive permissions into our standard `Permission` model:

```python
class Permission(BaseModel):
    user_id: Optional[str]      # Google permission ID
    email: Optional[str]         # User/group email
    group_id: Optional[str]      # Group ID
    group_name: Optional[str]    # "domain:example.com", "anyone", etc.
    role: Optional[str]          # "owner", "writer", "reader"
```

### Permission Mapping

| Google Drive Type | Our Model |
|------------------|-----------|
| `type: "user"` | `Permission(email=..., role=...)` |
| `type: "group"` | `Permission(group_name=..., email=..., role=...)` |
| `type: "domain"` | `Permission(group_name="domain:example.com", role=...)` |
| `type: "anyone"` | `Permission(group_name="anyone", role=...)` |

### Chatbot Filtering

When a user queries the chatbot:

```python
# Only return documents where user has access
docs = await doc_store.get_for_user(user_email)

# Checks:
# 1. doc.permissions contains user's email
# 2. OR doc.permissions contains their domain
# 3. OR doc.permissions contains "anyone"
```

## File Storage

Files are saved to: `storage/google_drive/<username>/<folder_path>/<filename>`

Example:
```
storage/
  google_drive/
    john/
      Engineering/
        Docs/
          architecture.pdf
      Legal/
        contract.docx
```

## Database Schema

### Documents Table
```sql
documents (
  id UUID PRIMARY KEY,
  user_id UUID,              -- Isolates data per user
  source TEXT,               -- "google_drive"
  source_id TEXT,            -- Google Drive file ID
  title TEXT,
  raw_text TEXT,             -- Extracted text
  content_hash TEXT,         -- SHA-256 for skip logic
  metadata JSONB,            -- breadcrumb, author, timestamps
  is_deleted BOOLEAN,
  ...
)
```

### Document Permissions (via JSONB)
Stored in `documents.metadata.permissions`:
```json
[
  {"email": "alice@example.com", "role": "writer"},
  {"email": "bob@example.com", "role": "reader"},
  {"group_name": "domain:example.com", "role": "reader"}
]
```

## Comparison: OneDrive vs Google Drive

| Feature | OneDrive | Google Drive |
|---------|----------|--------------|
| **Auth** | Microsoft Graph OAuth | Google OAuth 2.0 |
| **API** | Graph API v1.0 | Drive API v3 |
| **Incremental Sync** | Delta tokens | Changes API + page tokens |
| **Native Formats** | Office files | Google Docs/Sheets/Slides (exported) |
| **Permissions API** | `/permissions` endpoint | `/permissions` endpoint |
| **Token Storage** | `users.access_token` + `onedrive_config` | `users.onedrive_config` (reused) |

## Troubleshooting

### "No Google Drive token" error
**Solution**: Run `python scripts/google_auth.py` first

### "Token expired" error
**Solution**: Tokens auto-refresh. If refresh fails, re-run `google_auth.py`

### Files not syncing
**Solution**: 
1. Check user has Drive access
2. Run with `--full` flag to force re-sync
3. Check logs for API errors

### Permissions not showing
**Solution**: Ensure Google Drive API permissions endpoint is accessible (some enterprise accounts restrict this)

## Next Steps

1. **Test the flow**:
   ```bash
   python scripts/google_auth.py
   python scripts/google_drive_sync.py --email your@email.com
   python scripts/google_drive_embed.py --email your@email.com
   ```

2. **Verify in chatbot**: Query should only return files you have access to

3. **Add more users**: Each user's Drive is isolated by `user_id`

## Implementation Notes

### Why Reuse `onedrive_config`?
The `users.onedrive_config` JSONB field is a flexible config store. We use it for both OneDrive and Google Drive tokens to avoid schema changes. Keys are namespaced:
- OneDrive: `access_token`, `refresh_token`, `delta_token`
- Google Drive: `google_access_token`, `google_refresh_token`, `google_drive_page_token`

### Google Docs Export
Google Docs/Sheets/Slides are exported to Office formats for text extraction:
- Docs → DOCX
- Sheets → XLSX  
- Slides → PPTX

### Breadcrumb Building
Unlike OneDrive (which provides full path), Google Drive requires walking up the parent chain to build folder breadcrumbs. This is cached per file during sync.

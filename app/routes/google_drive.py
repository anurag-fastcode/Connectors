"""
Google Drive routes — /users/{user_id}/google-drive/...

Mirrors the OneDrive personal routes but targets Google Drive.
Requires the user to have authenticated via /auth/google/connect first.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import List, Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from pydantic import BaseModel

from pipeline.db import acquire
from pipeline.document_store import DocumentStore

from pipeline.embed_service import EmbedService
from models.document import SourceType
from pipeline.google_drive_sync_service import GoogleDriveSyncService
from pipeline.user_store import UserStore

router = APIRouter()


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class GoogleDriveSyncResponse(BaseModel):
    user_id:  str
    email:    str
    saved:    int
    skipped:  int
    deleted:  int
    success:  bool
    error:    Optional[str]


class GoogleDriveEmbedResponse(BaseModel):
    user_id:       str
    embedded_docs: int
    total_chunks:  int
    success:       bool
    skipped:       bool   # True when nothing changed since last embed
    errors:        List[str]


class GoogleDriveDocResponse(BaseModel):
    doc_id:       str
    user_id:      Optional[str]
    title:        Optional[str]
    content_type: str
    source:       str
    source_url:   Optional[str]
    author_email: Optional[str]
    ingested_at:  datetime
    file_path:    Optional[str]


class GoogleDriveDocListResponse(BaseModel):
    items:  List[GoogleDriveDocResponse]
    total:  int
    limit:  int
    offset: int


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _doc_resp(doc) -> GoogleDriveDocResponse:
    return GoogleDriveDocResponse(
        doc_id=doc.doc_id,
        user_id=doc.user_id,
        title=doc.title,
        content_type=doc.content_type.value,
        source=doc.metadata.source.value,
        source_url=doc.metadata.source_url,
        author_email=doc.metadata.author_email,
        ingested_at=doc.ingested_at,
        file_path=doc.metadata.extra.get("file_path"),
    )


async def _count_new_docs(user_id: str, since: str) -> int:
    """Count google_drive docs updated after `since` (ISO timestamp)."""
    async with acquire() as conn:
        return await conn.fetchval(
            """
            SELECT COUNT(*) FROM documents
             WHERE user_id = $1
               AND is_deleted = FALSE
               AND raw_text IS NOT NULL AND raw_text != ''
               AND source = 'google_drive'
               AND updated_at > $2::timestamptz
            """,
            uuid.UUID(user_id),
            since,
        )


async def _list_google_drive_docs(
    user_id: str, limit: int, offset: int
) -> list:
    """Fetch documents filtered by user_id and source=google_drive."""
    store = DocumentStore()
    return await store.list_for_personal_user_by_source(
        user_id, SourceType.GOOGLE_DRIVE, limit=limit, offset=offset
    )


# ---------------------------------------------------------------------------
# Documents
# ---------------------------------------------------------------------------

@router.get("/{user_id}/google-drive/docs", response_model=GoogleDriveDocListResponse)
async def list_google_drive_docs(
    user_id: str,
    limit:  int = Query(50, ge=1, le=200),
    offset: int = Query(0,  ge=0),
):
    """List all Google Drive documents synced for this user."""
    store = UserStore()
    if not await store.get_user(user_id):
        raise HTTPException(status_code=404, detail="User not found")

    docs = await _list_google_drive_docs(user_id, limit, offset)
    return GoogleDriveDocListResponse(
        items=[_doc_resp(d) for d in docs],
        total=len(docs),
        limit=limit,
        offset=offset,
    )


# ---------------------------------------------------------------------------
# Sync
# ---------------------------------------------------------------------------

@router.post("/{user_id}/google-drive/sync", response_model=GoogleDriveSyncResponse)
async def google_drive_sync(user_id: str):
    """
    Sync Google Drive for this user.
    First run = full sync. Subsequent runs = incremental (uses page token).
    Requires the user to have connected via /auth/google/connect.
    """
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")

    config = user.onedrive_config or {}
    if not config.get("google_access_token"):
        raise HTTPException(
            status_code=400,
            detail="User has not connected Google Drive. Call /auth/google/connect first.",
        )

    service = GoogleDriveSyncService()
    result = await service.sync(user_id)
    return GoogleDriveSyncResponse(
        user_id=result.user_id,
        email=result.email,
        saved=result.saved,
        skipped=result.skipped,
        deleted=result.deleted,
        success=result.success,
        error=result.error,
    )


@router.post("/{user_id}/google-drive/sync/background", status_code=202)
async def google_drive_sync_background(user_id: str, background_tasks: BackgroundTasks):
    """Trigger Google Drive sync in the background — returns 202 immediately."""
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")

    config = user.onedrive_config or {}
    if not config.get("google_access_token"):
        raise HTTPException(
            status_code=400,
            detail="User has not connected Google Drive. Call /auth/google/connect first.",
        )

    service = GoogleDriveSyncService()
    background_tasks.add_task(service.sync, user_id)
    return {"message": "Google Drive sync started", "user_id": user_id}


# ---------------------------------------------------------------------------
# Embed
# ---------------------------------------------------------------------------

@router.post("/{user_id}/google-drive/embed", response_model=GoogleDriveEmbedResponse)
async def google_drive_embed(
    user_id: str,
    force: bool = Query(False, description="Re-embed even if no new documents since last run"),
):
    """
    Chunk + embed all Google Drive documents for this user and store in Milvus.

    Skip logic: if no documents have been updated since the last embed run,
    embedding is skipped (no OpenAI calls made). Use ?force=true to override.
    """
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")

    config = user.onedrive_config or {}
    last_embedded_at = config.get("google_drive_last_embedded_at")

    if last_embedded_at and not force:
        new_count = await _count_new_docs(user_id, last_embedded_at)
        if new_count == 0:
            return GoogleDriveEmbedResponse(
                user_id=user_id,
                embedded_docs=0,
                total_chunks=0,
                success=True,
                skipped=True,
                errors=[],
            )

    service = EmbedService()
    result = await service.embed_user_documents(user_id)

    if not result.errors:
        new_config = {**config}
        new_config["google_drive_last_embedded_at"] = datetime.now(timezone.utc).isoformat()
        await store.update_onedrive_config(user_id, new_config)

    return GoogleDriveEmbedResponse(
        user_id=result.user_id,
        embedded_docs=result.embedded_docs,
        total_chunks=result.total_chunks,
        success=len(result.errors) == 0,
        skipped=False,
        errors=result.errors,
    )

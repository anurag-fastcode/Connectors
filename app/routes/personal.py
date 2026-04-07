"""
Personal user routes — /users/{user_id}/...

These replace the /tenants/{tenant_id}/... routes for personal OneDrive mode.
"""
from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime

from pipeline.user_store import UserStore
from pipeline.document_store import DocumentStore
from pipeline.personal_sync_service import PersonalSyncService
from pipeline.embed_service import EmbedService

router = APIRouter()


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class UserResponse(BaseModel):
    id:             str
    email:          str
    name:           Optional[str]
    is_active:      bool
    last_synced_at: Optional[datetime]
    last_sync_error: Optional[str]
    created_at:     datetime

class DocumentResponse(BaseModel):
    doc_id:       str
    user_id:      Optional[str]
    title:        Optional[str]
    content_type: str
    source:       str
    source_url:   Optional[str]
    author_email: Optional[str]
    ingested_at:  datetime
    file_path:    Optional[str]

class DocumentListResponse(BaseModel):
    items:  List[DocumentResponse]
    total:  int
    limit:  int
    offset: int

class SyncResponse(BaseModel):
    user_id:  str
    email:    str
    saved:    int
    skipped:  int
    deleted:  int
    success:  bool
    error:    Optional[str]

class UpdateConfigRequest(BaseModel):
    root_folder_id: Optional[str] = None
    download_files: bool = True

class EmbedResponse(BaseModel):
    user_id:       str
    embedded_docs: int
    total_chunks:  int
    success:       bool
    errors:        List[str]

class SearchRequest(BaseModel):
    query:          str
    user_email:     str
    top_k:          int   = 5
    min_score:      float = 0.40   # reject results below this cosine similarity

class SearchResult(BaseModel):
    chunk_id:   str
    doc_id:     str
    title:      str
    source_url: Optional[str]
    text_chunk: str
    score:      float

class SearchResponse(BaseModel):
    results: List[SearchResult]
    message: Optional[str] = None


# ---------------------------------------------------------------------------
# User profile
# ---------------------------------------------------------------------------

@router.get("/{user_id}", response_model=UserResponse)
async def get_user(user_id: str):
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return UserResponse(
        id=user.id, email=user.email, name=user.name,
        is_active=user.is_active, last_synced_at=user.last_synced_at,
        last_sync_error=user.last_sync_error, created_at=user.created_at,
    )


# ---------------------------------------------------------------------------
# Config (which folder to sync, etc.)
# ---------------------------------------------------------------------------

@router.put("/{user_id}/config", status_code=200)
async def update_config(user_id: str, body: UpdateConfigRequest):
    """Set which OneDrive folder to sync for this user."""
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    await store.update_onedrive_config(user_id, {
        "root_folder_id": body.root_folder_id,
        "download_files": body.download_files,
    })
    return {"message": "Config updated"}


# ---------------------------------------------------------------------------
# Documents (ACL-enforced: user only sees their own docs)
# ---------------------------------------------------------------------------

@router.get("/{user_id}/docs", response_model=DocumentListResponse)
async def list_documents(
    user_id: str,
    limit:  int = Query(50, ge=1, le=200),
    offset: int = Query(0,  ge=0),
):
    """List all documents synced for this user."""
    store = DocumentStore()
    docs = await store.list_for_personal_user(user_id, limit=limit, offset=offset)
    return DocumentListResponse(
        items=[_doc_resp(d) for d in docs],
        total=len(docs),
        limit=limit,
        offset=offset,
    )


@router.get("/{user_id}/docs/{doc_id}", response_model=DocumentResponse)
async def get_document(user_id: str, doc_id: str):
    """Get a single document — returns 403 if doc doesn't belong to this user."""
    store = DocumentStore()
    doc = await store.get_by_id(tenant_id=None, doc_id=doc_id)
    if not doc:
        raise HTTPException(status_code=404, detail="Document not found")
    if doc.user_id != user_id:
        raise HTTPException(status_code=403, detail="Access denied")
    return _doc_resp(doc)


# ---------------------------------------------------------------------------
# Sync
# ---------------------------------------------------------------------------

@router.post("/{user_id}/sync", response_model=SyncResponse)
async def trigger_sync(user_id: str):
    """
    Trigger OneDrive sync for this user.
    First run = full sync. Subsequent runs = incremental.
    """
    service = PersonalSyncService()
    result = await service.sync(user_id)
    return SyncResponse(
        user_id=result.user_id,
        email=result.email,
        saved=result.saved,
        skipped=result.skipped,
        deleted=result.deleted,
        success=result.success,
        error=result.error,
    )


@router.post("/{user_id}/sync/background", status_code=202)
async def trigger_sync_background(user_id: str, background_tasks: BackgroundTasks):
    """Trigger sync in background — returns 202 immediately."""
    service = PersonalSyncService()
    background_tasks.add_task(service.sync, user_id)
    return {"message": "Sync started", "user_id": user_id}


# ---------------------------------------------------------------------------
# Embed
# ---------------------------------------------------------------------------

@router.post("/{user_id}/embed", response_model=EmbedResponse)
async def embed_documents(user_id: str):
    """
    Chunk + embed all of this user's documents and store in Milvus.
    Each chunk carries the ACL (allowed_emails) so the chatbot can
    filter results at query time.

    Safe to re-run — chunks are upserted (not duplicated).
    Typically called after sync to keep Milvus up to date.
    """
    store = UserStore()
    user = await store.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")

    service = EmbedService()
    result  = await service.embed_user_documents(user_id)
    return EmbedResponse(**result.to_dict())


# ---------------------------------------------------------------------------
# Search (ACL-enforced vector search — used by the chatbot)
# ---------------------------------------------------------------------------

@router.post("/search", response_model=SearchResponse)
async def search_documents(body: SearchRequest):
    """
    Semantic search over all embedded documents.
    Only returns chunks that body.user_email is permitted to see.

    This is the endpoint the chatbot calls to retrieve context before
    generating a response — it enforces ACL at the vector layer.
    """
    service = EmbedService()
    hits    = await service.search(
        query=body.query,
        user_email=body.user_email,
        top_k=body.top_k,
    )

    # Filter out low-confidence results
    hits = [h for h in hits if h["score"] >= body.min_score]

    if not hits:
        return SearchResponse(
            results=[],
            message=(
                f"No relevant documents found for '{body.user_email}'. "
                "Either the information doesn't exist in your documents, "
                "or you don't have access to it."
            ),
        )

    return SearchResponse(
        results=[
            SearchResult(
                chunk_id=h["chunk_id"],
                doc_id=h["doc_id"],
                title=h.get("title", ""),
                source_url=h.get("source_url"),
                text_chunk=h["text_chunk"],
                score=h["score"],
            )
            for h in hits
        ],
        message=f"Found {len(hits)} result(s) accessible to '{body.user_email}'.",
    )


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------

def _doc_resp(doc) -> DocumentResponse:
    return DocumentResponse(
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

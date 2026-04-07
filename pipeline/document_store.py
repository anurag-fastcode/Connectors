from __future__ import annotations

import json
import uuid
from typing import List, Optional

import asyncpg

from models.document import ContentType, Document, Permission, SourceMetadata, SourceType
from pipeline.db import acquire


class DocumentStore:
    """
    Persists and retrieves Document objects in PostgreSQL.

    Every query is scoped to a tenant_id — no cross-tenant data leakage.
    All writes use an upsert on (source, source_id) so re-running
    a connector never creates duplicate rows.
    """

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    async def save(self, doc: Document) -> str:
        """
        Upsert a document and its permissions.
        Returns the internal UUID (documents.id) of the upserted row.
        """
        async with acquire() as conn:
            async with conn.transaction():
                row_id = await self._upsert_document(conn, doc)
                await self._replace_permissions(conn, row_id, doc.permissions, doc.tenant_id)
        return row_id

    async def save_many(self, docs: List[Document]) -> List[str]:
        """Bulk upsert — each document in a single transaction."""
        ids = []
        async with acquire() as conn:
            for doc in docs:
                async with conn.transaction():
                    row_id = await self._upsert_document(conn, doc)
                    await self._replace_permissions(conn, row_id, doc.permissions, doc.tenant_id)
                    ids.append(row_id)
        return ids

    async def soft_delete_by_user(
        self, user_id: str, source: SourceType, source_id: str
    ) -> bool:
        """Soft-delete scoped to a personal user."""
        async with acquire() as conn:
            result = await conn.execute(
                """
                UPDATE documents
                   SET is_deleted = TRUE
                 WHERE user_id = $1 AND source = $2 AND source_id = $3
                   AND is_deleted = FALSE
                """,
                uuid.UUID(user_id), source.value, source_id,
            )
        return result == "UPDATE 1"

    async def list_for_personal_user(
        self,
        user_id: str,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Document]:
        """Return all documents owned by a personal user."""
        async with acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM documents
                 WHERE user_id = $1 AND is_deleted = FALSE
                 ORDER BY ingested_at DESC
                 LIMIT $2 OFFSET $3
                """,
                uuid.UUID(user_id), limit, offset,
            )
            docs = []
            for row in rows:
                permissions = await self._fetch_permissions(conn, row["id"])
                docs.append(_row_to_document(row, permissions))
        return docs

    async def list_for_personal_user_by_source(
        self,
        user_id: str,
        source: SourceType,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Document]:
        """Return documents owned by a personal user filtered by source."""
        async with acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM documents
                 WHERE user_id = $1 AND source = $2 AND is_deleted = FALSE
                 ORDER BY ingested_at DESC
                 LIMIT $3 OFFSET $4
                """,
                uuid.UUID(user_id), source.value, limit, offset,
            )
            docs = []
            for row in rows:
                permissions = await self._fetch_permissions(conn, row["id"])
                docs.append(_row_to_document(row, permissions))
        return docs

    async def get_by_source_for_user(
        self, user_id: str, source: SourceType, source_id: str
    ) -> Optional[Document]:
        async with acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM documents
                 WHERE user_id = $1 AND source = $2 AND source_id = $3
                   AND is_deleted = FALSE
                """,
                uuid.UUID(user_id), source.value, source_id,
            )
            if not row:
                return None
            permissions = await self._fetch_permissions(conn, row["id"])
        return _row_to_document(row, permissions)

    async def soft_delete(
        self, tenant_id: str, source: SourceType, source_id: str
    ) -> bool:
        """Mark a document as deleted. Returns True if a row was updated."""
        async with acquire() as conn:
            result = await conn.execute(
                """
                UPDATE documents
                   SET is_deleted = TRUE
                 WHERE tenant_id = $1
                   AND source = $2
                   AND source_id = $3
                   AND is_deleted = FALSE
                """,
                uuid.UUID(tenant_id),
                source.value,
                source_id,
            )
        return result == "UPDATE 1"

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    async def get_by_id(self, tenant_id: str, doc_id: str) -> Optional[Document]:
        """Fetch a document by its internal doc_id, scoped to tenant."""
        async with acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM documents
                 WHERE tenant_id = $1
                   AND doc_id = $2
                   AND is_deleted = FALSE
                """,
                uuid.UUID(tenant_id),
                uuid.UUID(doc_id),
            )
            if not row:
                return None
            permissions = await self._fetch_permissions(conn, row["id"])
        return _row_to_document(row, permissions)

    async def get_by_source(
        self, tenant_id: str, source: SourceType, source_id: str
    ) -> Optional[Document]:
        """Fetch a document by its origin system identifier, scoped to tenant."""
        async with acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM documents
                 WHERE tenant_id = $1
                   AND source = $2
                   AND source_id = $3
                   AND is_deleted = FALSE
                """,
                uuid.UUID(tenant_id),
                source.value,
                source_id,
            )
            if not row:
                return None
            permissions = await self._fetch_permissions(conn, row["id"])
        return _row_to_document(row, permissions)

    async def list_for_user(
        self,
        tenant_id: str,
        user_email: str,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Document]:
        """
        Return documents accessible to a specific user within a tenant.
        Filters by ACL: only docs where the user's email is in document_permissions.
        """
        async with acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT d.*
                  FROM documents d
                  JOIN document_permissions dp ON dp.document_id = d.id
                 WHERE d.tenant_id = $1
                   AND d.is_deleted = FALSE
                   AND (
                       d.is_public = TRUE
                       OR (dp.tenant_id = $1 AND dp.email = $2)
                   )
                 GROUP BY d.id
                 ORDER BY d.ingested_at DESC
                 LIMIT $3 OFFSET $4
                """,
                uuid.UUID(tenant_id),
                user_email.strip().lower(),
                limit,
                offset,
            )
            docs = []
            for row in rows:
                permissions = await self._fetch_permissions(conn, row["id"])
                docs.append(_row_to_document(row, permissions))
        return docs

    async def list_by_source(
        self,
        tenant_id: str,
        source: SourceType,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Document]:
        """Page through all active documents for a source, scoped to tenant."""
        async with acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM documents
                 WHERE tenant_id = $1
                   AND source = $2
                   AND is_deleted = FALSE
                 ORDER BY ingested_at DESC
                 LIMIT $3 OFFSET $4
                """,
                uuid.UUID(tenant_id),
                source.value,
                limit,
                offset,
            )
            docs = []
            for row in rows:
                permissions = await self._fetch_permissions(conn, row["id"])
                docs.append(_row_to_document(row, permissions))
        return docs

    async def exists(
        self, tenant_id: str, source: SourceType, source_id: str
    ) -> bool:
        """Check whether a (tenant, source, source_id) triplet is already stored."""
        async with acquire() as conn:
            val = await conn.fetchval(
                """
                SELECT 1 FROM documents
                 WHERE tenant_id = $1
                   AND source = $2
                   AND source_id = $3
                   AND is_deleted = FALSE
                LIMIT 1
                """,
                uuid.UUID(tenant_id),
                source.value,
                source_id,
            )
        return val is not None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _upsert_document(
        self, conn: asyncpg.Connection, doc: Document
    ) -> str:
        m = doc.metadata
        row_id = await conn.fetchval(
            """
            INSERT INTO documents (
                tenant_id, user_id,
                doc_id, ingested_at,
                content_type, title, raw_text, content_hash,
                source, source_id, source_url,
                author_id, author_email, author_name,
                container_id, container_name, breadcrumb,
                source_created_at, source_modified_at,
                extra, file_path, is_public, is_deleted
            ) VALUES (
                $1,  $2,
                $3,  $4,
                $5,  $6,  $7,  $8,
                $9,  $10, $11,
                $12, $13, $14,
                $15, $16, $17,
                $18, $19,
                $20, $21, $22, $23
            )
            ON CONFLICT (source, source_id) DO UPDATE SET
                tenant_id          = EXCLUDED.tenant_id,
                user_id            = EXCLUDED.user_id,
                doc_id             = EXCLUDED.doc_id,
                ingested_at        = EXCLUDED.ingested_at,
                content_type       = EXCLUDED.content_type,
                title              = EXCLUDED.title,
                raw_text           = EXCLUDED.raw_text,
                content_hash       = EXCLUDED.content_hash,
                source_url         = EXCLUDED.source_url,
                author_id          = EXCLUDED.author_id,
                author_email       = EXCLUDED.author_email,
                author_name        = EXCLUDED.author_name,
                container_id       = EXCLUDED.container_id,
                container_name     = EXCLUDED.container_name,
                breadcrumb         = EXCLUDED.breadcrumb,
                source_created_at  = EXCLUDED.source_created_at,
                source_modified_at = EXCLUDED.source_modified_at,
                extra              = EXCLUDED.extra,
                file_path          = EXCLUDED.file_path,
                is_public          = EXCLUDED.is_public,
                is_deleted         = EXCLUDED.is_deleted,
                updated_at         = NOW()
            RETURNING id
            """,
            uuid.UUID(doc.tenant_id) if doc.tenant_id else None,
            uuid.UUID(doc.user_id) if hasattr(doc, "user_id") and doc.user_id else None,
            uuid.UUID(doc.doc_id),
            doc.ingested_at,
            doc.content_type.value,
            doc.title,
            doc.raw_text,
            doc.content_hash,
            m.source.value,
            m.source_id,
            m.source_url,
            m.author_id,
            m.author_email,
            m.author_name,
            m.container_id,
            m.container_name,
            m.breadcrumb,
            m.created_at,
            m.modified_at,
            json.dumps(m.extra),
            m.extra.get("file_path"),
            doc.is_public,
            doc.is_deleted,
        )
        return str(row_id)

    async def _replace_permissions(
        self,
        conn: asyncpg.Connection,
        document_row_id: str,
        permissions: List[Permission],
        tenant_id: Optional[str],
    ) -> None:
        await conn.execute(
            "DELETE FROM document_permissions WHERE document_id = $1",
            uuid.UUID(document_row_id),
        )
        if not permissions:
            return

        tid = uuid.UUID(tenant_id) if tenant_id else None
        await conn.executemany(
            """
            INSERT INTO document_permissions
                (document_id, tenant_id, user_id, email, group_id, group_name, role)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            [
                (
                    uuid.UUID(document_row_id),
                    tid,
                    p.user_id,
                    p.email.strip().lower() if p.email else None,
                    p.group_id,
                    p.group_name,
                    p.role,
                )
                for p in permissions
            ],
        )

    @staticmethod
    async def _fetch_permissions(
        conn: asyncpg.Connection, document_row_id: str
    ) -> List[Permission]:
        rows = await conn.fetch(
            """
            SELECT user_id, email, group_id, group_name, role
              FROM document_permissions
             WHERE document_id = $1
            """,
            document_row_id,
        )
        return [
            Permission(
                user_id=r["user_id"],
                email=r["email"],
                group_id=r["group_id"],
                group_name=r["group_name"],
                role=r["role"],
            )
            for r in rows
        ]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_extra(value) -> dict:
    """Safely parse the extra JSONB column — handles dict, JSON string, or None."""
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            import json
            result = json.loads(value)
            return result if isinstance(result, dict) else {}
        except Exception:
            return {}
    return {}


# ---------------------------------------------------------------------------
# Row → Document
# ---------------------------------------------------------------------------

def _row_to_document(row: asyncpg.Record, permissions: List[Permission]) -> Document:
    return Document(
        tenant_id=str(row["tenant_id"]) if row["tenant_id"] else None,
        doc_id=str(row["doc_id"]),
        ingested_at=row["ingested_at"],
        content_type=ContentType(row["content_type"]),
        title=row["title"],
        raw_text=row["raw_text"],
        content_hash=row["content_hash"],
        metadata=SourceMetadata(
            source=SourceType(row["source"]),
            source_id=row["source_id"],
            source_url=row["source_url"],
            author_id=row["author_id"],
            author_email=row["author_email"],
            author_name=row["author_name"],
            container_id=row["container_id"],
            container_name=row["container_name"],
            breadcrumb=list(row["breadcrumb"] or []),
            created_at=row["source_created_at"],
            modified_at=row["source_modified_at"],
            extra=_parse_extra(row["extra"]),
        ),
        permissions=permissions,
        is_public=row["is_public"],
        is_deleted=row["is_deleted"],
    )

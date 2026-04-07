from __future__ import annotations

import hashlib
import logging
import os
from typing import List, Optional

from openai import AsyncOpenAI

from pipeline.chunker import chunk_text
from pipeline.db import acquire
from pipeline.vector_store import (
    delete_chunks_for_doc,
    ensure_collection,
    get_milvus_client,
    insert_chunks,
)

logger = logging.getLogger(__name__)

EMBEDDING_MODEL = "text-embedding-3-small"
EMBEDDING_DIM   = 1536
BATCH_SIZE      = 100   # OpenAI limit is 2048 inputs; 100 keeps requests fast


class EmbedService:
    """
    Reads documents + permissions from PostgreSQL, chunks text,
    generates OpenAI embeddings, and stores everything in Milvus
    with ACL metadata (allowed_emails) on every chunk.

    ACL guarantee:
        Each chunk stores the list of emails that have access to that document.
        At query time the chatbot filters with:
            array_contains(allowed_emails, querying_user_email)
        so users only ever see content they are permitted to access.
    """

    def __init__(self):
        self._openai = AsyncOpenAI(api_key=os.environ["OPENAI_API_KEY"])
        self._milvus = get_milvus_client()
        ensure_collection(self._milvus)

    # ------------------------------------------------------------------
    # Public: embed all docs for a user
    # ------------------------------------------------------------------

    async def embed_user_documents(self, user_id: str) -> EmbedResult:
        """
        Embed all non-deleted documents owned by user_id.
        Safe to re-run — upsert overwrites existing chunks.
        """
        result = EmbedResult(user_id=user_id)

        rows = await self._fetch_docs_with_permissions(user_id=user_id)
        if not rows:
            logger.info("No documents to embed for user=%s", user_id)
            return result

        logger.info("Embedding %d documents for user=%s", len(rows), user_id)

        for row in rows:
            try:
                n = await self._embed_document(row)
                result.embedded_docs += 1
                result.total_chunks  += n
            except Exception as exc:
                logger.error("Failed to embed doc %s: %s", row["doc_id"], exc)
                result.errors.append(f"{row['title']}: {exc}")

        logger.info(
            "Embed complete user=%s docs=%d chunks=%d errors=%d",
            user_id, result.embedded_docs, result.total_chunks, len(result.errors),
        )
        return result

    # ------------------------------------------------------------------
    # Public: search (used by chatbot)
    # ------------------------------------------------------------------

    async def search(
        self,
        query: str,
        user_email: str,
        top_k: int = 5,
    ) -> List[dict]:
        """
        Embed query and return top_k chunks the user is allowed to see.

        Args:
            query:      Natural language question from the chatbot user.
            user_email: The email of the person asking (used for ACL filter).
            top_k:      Number of results to return.

        Returns:
            List of dicts: {chunk_id, doc_id, text_chunk, title, source_url, score}
        """
        from pipeline.vector_store import search_chunks

        resp = await self._openai.embeddings.create(
            model=EMBEDDING_MODEL,
            input=[query],
        )
        query_embedding = resp.data[0].embedding

        return search_chunks(
            client=self._milvus,
            query_embedding=query_embedding,
            user_email=user_email.strip().lower(),
            top_k=top_k,
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _embed_document(self, row: dict) -> int:
        """Chunk → embed → upsert one document. Returns number of chunks inserted."""
        text = row["raw_text"] or ""

        # If raw_text is empty, read content from the file on disk (e.g. Jira .txt files)
        if not text and row.get("file_path"):
            try:
                from pipeline.file_storage import read_file
                text = read_file(row["file_path"]).decode("utf-8")
            except Exception as exc:
                logger.warning("Could not read file %s: %s", row["file_path"], exc)
                return 0

        chunks = chunk_text(text)

        if not chunks:
            logger.debug("Skipping doc %s (%s) — no extractable text", row["doc_id"], row["title"])
            return 0

        # Embed all chunks (batched to respect OpenAI limits)
        all_embeddings: List[List[float]] = []
        for i in range(0, len(chunks), BATCH_SIZE):
            batch = chunks[i:i + BATCH_SIZE]
            resp = await self._openai.embeddings.create(
                model=EMBEDDING_MODEL,
                input=batch,
            )
            all_embeddings.extend([e.embedding for e in resp.data])

        # Build Milvus records — ACL travels with every chunk
        records = []
        for idx, (chunk_text_val, embedding) in enumerate(zip(chunks, all_embeddings)):
            chunk_id = hashlib.sha256(
                f"{row['doc_id']}-{idx}".encode()
            ).hexdigest()[:64]

            records.append({
                "chunk_id":      chunk_id,
                "doc_id":        row["doc_id"],
                "text_chunk":    chunk_text_val[:8000],
                "embedding":     embedding,
                "title":         (row["title"] or "")[:500],
                "source":        row["source"] or "",
                "source_url":    (row["source_url"] or "")[:2000],
                "user_id":       row["user_id"] or "",
                "tenant_id":     row["tenant_id"] or "",
                "allowed_emails": row["allowed_emails"],   # List[str] from PG
            })

        insert_chunks(self._milvus, records)
        logger.debug(
            "Embedded %d chunks for doc '%s' (allowed: %s)",
            len(records), row["title"], row["allowed_emails"],
        )
        return len(records)

    async def _fetch_docs_with_permissions(
        self,
        user_id:   Optional[str] = None,
        tenant_id: Optional[str] = None,
    ) -> List[dict]:
        """
        Fetch documents joined with their ACL from PostgreSQL.
        Returns one row per document; allowed_emails is a list of email strings.

        Only fetches docs that have raw_text (i.e. text was successfully extracted).
        """
        async with acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    d.id::text           AS doc_id,
                    d.title,
                    d.raw_text,
                    d.file_path,
                    d.source::text       AS source,
                    d.source_url,
                    d.user_id::text      AS user_id,
                    d.tenant_id::text    AS tenant_id,
                    -- Collect all explicitly granted emails.
                    -- Always include the document's author_email and the
                    -- owning user's email as a fallback so the owner can
                    -- always find their own documents even when the Graph
                    -- API returned no permission entries.
                    ARRAY(
                        SELECT DISTINCT lower(e) FROM unnest(
                            COALESCE(
                                ARRAY_AGG(dp.email) FILTER (WHERE dp.email IS NOT NULL),
                                '{}'::text[]
                            )
                            || CASE WHEN d.author_email IS NOT NULL
                                    THEN ARRAY[lower(d.author_email)]
                                    ELSE '{}'::text[] END
                            || CASE WHEN u.email IS NOT NULL
                                    THEN ARRAY[lower(u.email)]
                                    ELSE '{}'::text[] END
                        ) AS e
                        WHERE e IS NOT NULL
                    ) AS allowed_emails
                FROM documents d
                LEFT JOIN document_permissions dp ON dp.document_id = d.id
                LEFT JOIN users u ON u.id = d.user_id
                WHERE d.is_deleted = FALSE
                  AND (
                      (d.raw_text IS NOT NULL AND d.raw_text != '')
                      OR (d.file_path IS NOT NULL AND d.file_path != '')
                  )
                  AND ($1::uuid IS NULL OR d.user_id   = $1::uuid)
                  AND ($2::uuid IS NULL OR d.tenant_id = $2::uuid)
                GROUP BY d.id, d.author_email, u.email
                """,
                user_id,
                tenant_id,
            )
        return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Result type
# ---------------------------------------------------------------------------

class EmbedResult:
    def __init__(self, user_id: str):
        self.user_id       = user_id
        self.embedded_docs = 0
        self.total_chunks  = 0
        self.errors: List[str] = []

    @property
    def success(self) -> bool:
        return len(self.errors) == 0

    def to_dict(self) -> dict:
        return {
            "user_id":       self.user_id,
            "embedded_docs": self.embedded_docs,
            "total_chunks":  self.total_chunks,
            "success":       self.success,
            "errors":        self.errors,
        }

from __future__ import annotations

import logging
import os
from typing import List, Optional

from pymilvus import DataType, MilvusClient

logger = logging.getLogger(__name__)

COLLECTION_NAME = "doc_chunks"
EMBEDDING_DIM   = 1536      # OpenAI text-embedding-3-small


def get_milvus_client() -> MilvusClient:
    uri = os.environ.get("MILVUS_URI", "http://localhost:19530")
    return MilvusClient(uri=uri)


def ensure_collection(client: MilvusClient) -> None:
    """Create the doc_chunks collection + HNSW index if it doesn't exist yet."""
    if client.has_collection(COLLECTION_NAME):
        logger.debug("Milvus collection '%s' already exists", COLLECTION_NAME)
        return

    schema = client.create_schema(auto_id=False, enable_dynamic_field=False)

    # Primary key
    schema.add_field("chunk_id",      DataType.VARCHAR, max_length=64,   is_primary=True)

    # Document linkage
    schema.add_field("doc_id",        DataType.VARCHAR, max_length=64)

    # Content
    schema.add_field("text_chunk",    DataType.VARCHAR, max_length=8192)
    schema.add_field("embedding",     DataType.FLOAT_VECTOR, dim=EMBEDDING_DIM)

    # Metadata for display
    schema.add_field("title",         DataType.VARCHAR, max_length=512)
    schema.add_field("source",        DataType.VARCHAR, max_length=64)
    schema.add_field("source_url",    DataType.VARCHAR, max_length=2048)

    # Ownership
    schema.add_field("user_id",       DataType.VARCHAR, max_length=64)
    schema.add_field("tenant_id",     DataType.VARCHAR, max_length=64)

    # ACL — list of emails that can see this chunk
    schema.add_field(
        "allowed_emails",
        DataType.ARRAY,
        element_type=DataType.VARCHAR,
        max_capacity=50,
        max_length=256,
    )

    # HNSW index on the embedding field (cosine similarity)
    index_params = client.prepare_index_params()
    index_params.add_index(
        field_name="embedding",
        index_type="HNSW",
        metric_type="COSINE",
        params={"M": 16, "efConstruction": 200},
    )

    client.create_collection(
        collection_name=COLLECTION_NAME,
        schema=schema,
        index_params=index_params,
    )
    logger.info("Created Milvus collection: %s", COLLECTION_NAME)


def insert_chunks(client: MilvusClient, chunks: List[dict]) -> int:
    """
    Upsert a list of chunk dicts into Milvus.
    Each dict must contain all schema fields.
    Returns the number of upserted records.
    """
    if not chunks:
        return 0
    result = client.upsert(collection_name=COLLECTION_NAME, data=chunks)
    count = result.get("upsert_count", len(chunks))
    logger.debug("Upserted %d chunks into Milvus", count)
    return count


def search_chunks(
    client: MilvusClient,
    query_embedding: List[float],
    user_email: str,
    top_k: int = 5,
    extra_filter: Optional[str] = None,
) -> List[dict]:
    """
    Vector similarity search scoped to what user_email is allowed to see.

    ACL filter: array_contains(allowed_emails, user_email)
    Metric:     COSINE (higher = more similar)
    """
    safe_email = user_email.replace('"', "")    # guard against injection
    acl_filter = f'array_contains(allowed_emails, "{safe_email}")'
    filter_expr = f"({acl_filter}) AND ({extra_filter})" if extra_filter else acl_filter

    results = client.search(
        collection_name=COLLECTION_NAME,
        data=[query_embedding],
        filter=filter_expr,
        output_fields=[
            "doc_id", "text_chunk", "title",
            "source", "source_url", "allowed_emails",
        ],
        limit=top_k,
        search_params={"metric_type": "COSINE", "params": {"ef": 100}},
    )

    hits = []
    for result in results:
        for hit in result:
            entity = hit.get("entity", {}) if isinstance(hit, dict) else getattr(hit, "entity", {})
            hits.append({
                "chunk_id":      hit.id,
                "score":         round(hit.distance, 4),
                "doc_id":        entity.get("doc_id", ""),
                "text_chunk":    entity.get("text_chunk", ""),
                "title":         entity.get("title", ""),
                "source":        entity.get("source", ""),
                "source_url":    entity.get("source_url", ""),
                "allowed_emails": entity.get("allowed_emails", []),
            })
    return hits


def delete_chunks_for_doc(client: MilvusClient, doc_id: str) -> None:
    """Remove all Milvus chunks belonging to a document (call when doc is deleted)."""
    client.delete(
        collection_name=COLLECTION_NAME,
        filter=f'doc_id == "{doc_id}"',
    )
    logger.info("Deleted Milvus chunks for doc_id=%s", doc_id)

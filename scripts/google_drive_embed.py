"""
scripts/google_drive_embed.py
------------------------------
Generate embeddings for synced Google Drive documents and store them in Milvus.

Usage:
    # Embed all authenticated Google Drive users
    python scripts/google_drive_embed.py

    # Embed a specific user
    python scripts/google_drive_embed.py --email you@example.com

    # Force re-embed even if nothing changed
    python scripts/google_drive_embed.py --force

Skip logic:
    Tracks google_drive_last_embedded_at per user in the DB config.
    If no documents were updated since the last embed run, embedding is
    skipped entirely — no OpenAI API calls are made.

Run google_drive_sync.py first to populate documents.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pipeline.db import acquire, close_pool, get_pool, init_pool
from pipeline.embed_service import EmbedService
from pipeline.user_store import PersonalUser, UserStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


async def _resolve_users(store: UserStore, email: str | None) -> list[PersonalUser]:
    """
    Return users to embed.
    - --email given: just that user.
    - No --email: all authenticated Google Drive users.
    """
    if email:
        user = await store.get_user_by_email(email)
        if not user:
            print(f"\nUser '{email}' not found. Run google_auth.py first.\n")
            sys.exit(1)
        return [user]

    rows = await get_pool().fetch(
        """
        SELECT email FROM users 
        WHERE tenant_id IS NULL 
          AND is_active = TRUE 
          AND onedrive_config->>'google_access_token' IS NOT NULL
        ORDER BY created_at
        """
    )
    if not rows:
        print("\nNo authenticated Google Drive users found. Run google_auth.py first.\n")
        sys.exit(1)

    users = [await store.get_user_by_email(r["email"]) for r in rows]
    return [u for u in users if u]


async def _count_new_docs(user_id: str, since: str, source: str = "google_drive") -> int:
    """Count documents updated after `since` (ISO timestamp string) for a specific source."""
    async with acquire() as conn:
        return await conn.fetchval(
            """
            SELECT COUNT(*) FROM documents
            WHERE user_id = $1
              AND is_deleted = FALSE
              AND raw_text IS NOT NULL AND raw_text != ''
              AND source = $2
              AND updated_at > $3::timestamptz
            """,
            uuid.UUID(user_id),
            source,
            since,
        )


async def main(email: str | None, force: bool) -> None:
    await init_pool()

    store   = UserStore()
    users   = await _resolve_users(store, email)
    service = EmbedService()

    for user in users:
        print(f"\n── Embedding Google Drive documents for {user.email} ──────────")
        print(f"  User ID : {user.id}")

        config = user.onedrive_config or {}
        last_embedded_at = config.get("google_drive_last_embedded_at")
        
        if last_embedded_at and not force:
            new_count = await _count_new_docs(user.id, last_embedded_at, "google_drive")
            if new_count == 0:
                print(f"  Status  : Up to date (last embedded {last_embedded_at[:19]})")
                print("  Skipping — no new or updated documents since last embed.")
                print("────────────────────────────────────────────────────────────────")
                continue
            print(f"  Status  : {new_count} document(s) updated since last embed\n")
        else:
            print()

        result = await service.embed_user_documents(user.id)

        print(f"\n── Embedding complete for {user.email} ──────────────────────────")
        print(f"  Documents : {result.embedded_docs}")
        print(f"  Chunks    : {result.total_chunks}")

        if result.errors:
            print(f"\n  Errors ({len(result.errors)}):")
            for err in result.errors:
                print(f"    - {err}")
        else:
            new_config = {**config}
            new_config["google_drive_last_embedded_at"] = datetime.now(timezone.utc).isoformat()
            await store.update_onedrive_config(user.id, new_config)
            print("\n  All documents embedded successfully.")
            print("  Your Google Drive documents are now searchable via the chatbot.")

        print("────────────────────────────────────────────────────────────────")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Embed synced Google Drive documents into Milvus")
    parser.add_argument("--email", help="User email (omit to embed all authenticated users)")
    parser.add_argument("--force", action="store_true", help="Re-embed even if nothing changed")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.force))

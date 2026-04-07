"""
scripts/embed.py
----------------
Generate embeddings for synced OneDrive documents and store them in Milvus.

Usage:
    # Embed all authenticated OneDrive users
    python scripts/embed.py

    # Embed a specific user
    python scripts/embed.py --email you@example.com

    # Force re-embed even if nothing changed
    python scripts/embed.py --force

Skip logic:
    Tracks onedrive_last_embedded_at per user in the DB config.
    If no documents were updated since the last embed run, embedding is
    skipped entirely — no OpenAI API calls are made.

Run sync.py first to populate documents.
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
    - No --email: all authenticated OneDrive users.
    """
    if email:
        user = await store.get_user_by_email(email)
        if not user:
            print(f"\nUser '{email}' not found. Run auth.py first.\n")
            sys.exit(1)
        return [user]

    rows = await get_pool().fetch(
        "SELECT email FROM users WHERE tenant_id IS NULL AND is_active = TRUE ORDER BY created_at"
    )
    if not rows:
        print("\nNo authenticated users found. Run auth.py first.\n")
        sys.exit(1)

    users = [await store.get_user_by_email(r["email"]) for r in rows]
    return [u for u in users if u]


async def _count_new_docs(user_id: str, since: str) -> int:
    """Count documents updated after `since` (ISO timestamp string)."""
    async with acquire() as conn:
        return await conn.fetchval(
            """
            SELECT COUNT(*) FROM documents
            WHERE user_id = $1
              AND is_deleted = FALSE
              AND raw_text IS NOT NULL AND raw_text != ''
              AND updated_at > $2::timestamptz
            """,
            uuid.UUID(user_id),
            since,
        )


async def main(email: str | None, force: bool) -> None:
    await init_pool()

    store   = UserStore()
    users   = await _resolve_users(store, email)
    service = EmbedService()

    for user in users:
        print(f"\n── Embedding documents for {user.email} ──────────────────────────")
        print(f"  User ID : {user.id}")

        # Skip if nothing has changed since last embed
        last_embedded_at = user.onedrive_config.get("onedrive_last_embedded_at")
        if last_embedded_at and not force:
            new_count = await _count_new_docs(user.id, last_embedded_at)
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
            # Store last_embedded_at so next run can skip unchanged docs
            new_config = {
                **user.onedrive_config,
                "onedrive_last_embedded_at": datetime.now(timezone.utc).isoformat(),
            }
            await store.update_onedrive_config(user.id, new_config)
            print("\n  All documents embedded successfully.")
            print("  Your documents are now searchable via the chatbot.")

        print("────────────────────────────────────────────────────────────────")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Embed synced documents into Milvus")
    parser.add_argument("--email", help="User email (omit to embed all authenticated users)")
    parser.add_argument("--force", action="store_true", help="Re-embed even if nothing changed")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.force))

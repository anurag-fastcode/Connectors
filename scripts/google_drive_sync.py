"""
scripts/google_drive_sync.py
-----------------------------
Sync Google Drive files for one or all users into PostgreSQL.

Usage:
    # Sync all authenticated Google Drive users
    python scripts/google_drive_sync.py

    # Sync a specific user
    python scripts/google_drive_sync.py --email you@example.com

    # Force a full re-sync (ignores saved page token)
    python scripts/google_drive_sync.py --full

What it does:
    - Downloads all files from each user's Google Drive
    - Extracts text from DOCX, PDF, XLSX, PPTX, TXT, Google Docs/Sheets/Slides
    - Saves documents + file-level permissions to PostgreSQL
    - Skips files whose content_hash hasn't changed
    - On subsequent runs uses page tokens for incremental sync

Run google_auth.py first to authenticate.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

_RAW_DIR = os.path.join(os.path.dirname(__file__), "raw")
os.environ.setdefault("FILE_STORAGE_PATH", _RAW_DIR)

from pipeline.db import close_pool, get_pool, init_pool
from pipeline.google_drive_sync_service import GoogleDriveSyncService
from pipeline.user_store import PersonalUser, UserStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


async def _resolve_users(store: UserStore, email: str | None) -> list[PersonalUser]:
    """
    Return users to sync.
    - --email given: just that user.
    - No --email: all authenticated Google Drive users.
    """
    if email:
        user = await store.get_user_by_email(email)
        if not user:
            print(f"\nUser '{email}' not found. Run google_auth.py first.\n")
            sys.exit(1)
        config = user.onedrive_config or {}
        if not config.get("google_access_token"):
            print(f"\nUser '{email}' has no Google Drive token. Run google_auth.py first.\n")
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


async def main(email: str | None, force_full: bool) -> None:
    await init_pool()

    store   = UserStore()
    users   = await _resolve_users(store, email)
    service = GoogleDriveSyncService()

    total_saved = total_skipped = total_deleted = 0

    for user in users:
        config = user.onedrive_config or {}
        
        if force_full and config.get("google_drive_page_token"):
            logger.info("--full flag: clearing page token for %s", user.email)
            config["google_drive_page_token"] = None
            await store.update_onedrive_config(user.id, config)
            user = await store.get_user_by_email(user.email)

        page_token = (user.onedrive_config or {}).get("google_drive_page_token")
        sync_type = "incremental" if page_token else "full"
        
        print(f"\n── Syncing Google Drive for {user.email} ─────────────────────────")
        print(f"  Mode    : {sync_type}")
        print(f"  User ID : {user.id}\n")

        result = await service.sync(user.id)

        total_saved   += result.saved
        total_skipped += result.skipped
        total_deleted += result.deleted

        print(f"\n── Sync complete for {user.email} ───────────────────────────────")
        print(f"  Saved   : {result.saved}")
        print(f"  Skipped : {result.skipped}  (unchanged)")
        print(f"  Deleted : {result.deleted}")

        if result.error:
            print(f"\n  Error: {result.error}")
            print("  If token expired, run google_auth.py to re-authenticate.")
        else:
            print(f"\n  Next: python scripts/google_drive_embed.py --email {user.email}")
        print("────────────────────────────────────────────────────────────────")

    if len(users) > 1:
        print(f"\nAll users — saved: {total_saved}  skipped: {total_skipped}  deleted: {total_deleted}\n")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sync Google Drive files to PostgreSQL")
    parser.add_argument("--email", help="User email (omit to sync all authenticated users)")
    parser.add_argument("--full",  action="store_true", help="Force full re-sync")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.full))

"""
scripts/sync.py
---------------
Sync OneDrive files for one or all users into PostgreSQL.

Usage:
    # Sync all authenticated OneDrive users
    python scripts/sync.py

    # Sync a specific user
    python scripts/sync.py --email you@example.com

    # Force a full re-sync (ignores saved delta token)
    python scripts/sync.py --full

What it does:
    - Downloads all files from each user's OneDrive
    - Extracts text from DOCX, PDF, XLSX, PPTX, TXT
    - Saves documents + file-level permissions to PostgreSQL
    - Skips files whose content_hash hasn't changed
    - On subsequent runs uses delta tokens for incremental sync

Run auth.py first to authenticate.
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
from pipeline.personal_sync_service import PersonalSyncService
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


async def main(email: str | None, force_full: bool) -> None:
    await init_pool()

    store   = UserStore()
    users   = await _resolve_users(store, email)
    service = PersonalSyncService()

    total_saved = total_skipped = total_deleted = 0

    for user in users:
        if not user.access_token:
            print(f"\nNo access token for '{user.email}'. Run auth.py to re-authenticate.\n")
            continue

        if force_full and user.delta_token:
            logger.info("--full flag: clearing delta token for %s", user.email)
            await store.update_sync_state(user.id, delta_token=None)
            user = await store.get_user_by_email(user.email)

        sync_type = "incremental" if user.delta_token else "full"
        print(f"\n── Syncing OneDrive for {user.email} ─────────────────────────────────")
        print(f"  Mode    : {sync_type}")
        print(f"  User ID : {user.id}\n")

        result = await service.sync(user.id)

        total_saved   += result.saved
        total_skipped += result.skipped
        total_deleted += result.deleted

        print(f"\n── Sync complete for {user.email} ───────────────────────────────────")
        print(f"  Saved   : {result.saved}")
        print(f"  Skipped : {result.skipped}  (unchanged)")
        print(f"  Deleted : {result.deleted}")

        if result.error:
            print(f"\n  Error: {result.error}")
            print("  If token expired, run auth.py to re-authenticate.")
        else:
            print(f"\n  Next: python scripts/embed.py --email {user.email}")
        print("────────────────────────────────────────────────────────────────────")

    if len(users) > 1:
        print(f"\nAll users — saved: {total_saved}  skipped: {total_skipped}  deleted: {total_deleted}\n")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sync OneDrive files to PostgreSQL")
    parser.add_argument("--email", help="User email (omit to sync all authenticated users)")
    parser.add_argument("--full",  action="store_true", help="Force full re-sync")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.full))

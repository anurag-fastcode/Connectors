"""
scripts/confluence_sync.py
---------------------------
Sync Confluence pages for one or all users into PostgreSQL.

Tokens are read exclusively from onedrive_config JSONB:
  confluence_access_token, confluence_refresh_token,
  confluence_cloud_id, confluence_site_url

Usage:
    # Sync all authenticated Confluence users
    python scripts/confluence_sync.py

    # Sync a specific user
    python scripts/confluence_sync.py --email you@company.com

    # Force full re-sync (ignore last sync timestamp)
    python scripts/confluence_sync.py --full

    # Sync one space only
    python scripts/confluence_sync.py --space ENG

Skip logic:
    - Incremental sync: only fetches pages modified since last run
    - Full sync: skips pages whose content_hash hasn't changed
    Both modes avoid unnecessary DB writes and re-embeddings.

Run confluence_auth.py first to authenticate.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import datetime, timezone

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

_RAW_DIR = os.path.join(os.path.dirname(__file__), "raw")
os.environ.setdefault("FILE_STORAGE_PATH", _RAW_DIR)

from pipeline.db import close_pool, get_pool, init_pool
from pipeline.document_store import DocumentStore
from pipeline.user_store import PersonalUser, UserStore
from connectors.confluence_sync import ConfluenceSyncConnector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

TOKEN_URL = "https://auth.atlassian.com/oauth/token"


async def _resolve_users(store: UserStore, email: str | None) -> list[PersonalUser]:
    """
    Return a list of Confluence-authenticated users to sync.
    Only users who ran confluence_auth.py (have confluence_cloud_id set) are returned.
    """
    if email:
        user = await store.get_user_by_email(email)
        if not user:
            print(f"\nUser '{email}' not found. Run confluence_auth.py first.\n")
            sys.exit(1)
        if not user.onedrive_config.get("confluence_cloud_id"):
            print(f"\n'{email}' has no Confluence config. Run confluence_auth.py first.\n")
            sys.exit(1)
        return [user]

    rows = await get_pool().fetch(
        """
        SELECT email FROM users
        WHERE tenant_id IS NULL AND is_active = TRUE
          AND onedrive_config->>'confluence_cloud_id' IS NOT NULL
        ORDER BY created_at
        """
    )
    if not rows:
        print("\nNo Confluence-authenticated users found. Run confluence_auth.py first.\n")
        sys.exit(1)

    users = [await store.get_user_by_email(r["email"]) for r in rows]
    return [u for u in users if u]


async def _get_valid_token(user: PersonalUser, store: UserStore) -> str:
    """
    Return a valid Confluence access token, refreshing silently if possible.
    Reads and writes only confluence_* keys in onedrive_config JSONB.
    """
    import httpx

    config = user.onedrive_config

    access_token  = config.get("confluence_access_token", "")
    refresh_token = config.get("confluence_refresh_token", "")

    if not refresh_token:
        return access_token

    client_id     = os.environ.get("JIRA_API_KEY", "").strip()
    client_secret = os.environ.get("JIRA_API_SECRET", "").strip()

    if not client_id or not client_secret:
        logger.warning("JIRA_API_KEY / JIRA_API_SECRET not set — skipping token refresh")
        return access_token

    logger.info("Refreshing Confluence OAuth token for user=%s", user.email)
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(TOKEN_URL, json={
            "grant_type":    "refresh_token",
            "client_id":     client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
        })
        if resp.status_code != 200:
            logger.warning(
                "Token refresh failed (%s) — using existing token.", resp.status_code
            )
            return access_token
        tokens = resp.json()

    new_access  = tokens["access_token"]
    new_refresh = tokens.get("refresh_token", refresh_token)
    await store.update_confluence_tokens(user.id, access_token=new_access, refresh_token=new_refresh)
    return new_access


async def _sync_one(
    user: PersonalUser,
    store: UserStore,
    doc_store: DocumentStore,
    force_full: bool,
    space_filter: str | None,
) -> tuple[int, int, str | None]:
    """
    Sync one user. Returns (saved, skipped, error).
    """
    config   = user.onedrive_config
    cloud_id = config.get("confluence_cloud_id", "").strip()
    site_url = config.get("confluence_site_url", "").strip()

    if not cloud_id or not site_url:
        return 0, 0, "Missing Confluence site config — run confluence_auth.py"

    access_token = await _get_valid_token(user, store)
    if not access_token:
        return 0, 0, "Missing Confluence access token — run confluence_auth.py"

    last_sync_dt: datetime | None = None
    confluence_delta = config.get("confluence_delta_token", "")
    if confluence_delta and not force_full:
        try:
            last_sync_dt = datetime.fromisoformat(confluence_delta)
        except ValueError:
            pass

    sync_mode = "incremental" if last_sync_dt else "full"
    print(f"\n── Syncing Confluence for {user.email} ─────────────────────────────")
    print(f"  Site   : {site_url}")
    print(f"  Mode   : {sync_mode}")
    if last_sync_dt:
        print(f"  Since  : {last_sync_dt.strftime('%Y-%m-%d %H:%M UTC')}")
    if space_filter:
        print(f"  Space  : {space_filter}")

    connector = ConfluenceSyncConnector(
        access_token=access_token,
        cloud_id=cloud_id,
        site_url=site_url,
        user_id=user.id,
        user_email=user.email,
    )

    saved = skipped = 0
    latest_updated_at: datetime | None = None
    error: str | None = None

    try:
        if last_sync_dt:
            async for doc, updated_at in connector.incremental_sync(since_dt=last_sync_dt):
                if space_filter and doc.metadata.container_id != space_filter.upper():
                    skipped += 1
                    continue
                existing = await doc_store.get_by_source_for_user(
                    user.id, doc.metadata.source, doc.metadata.source_id
                )
                if existing and existing.content_hash == doc.content_hash:
                    skipped += 1
                else:
                    await doc_store.save(doc)
                    saved += 1
                if latest_updated_at is None or updated_at > latest_updated_at:
                    latest_updated_at = updated_at
        else:
            async for doc in connector.full_sync():
                if space_filter and doc.metadata.container_id != space_filter.upper():
                    skipped += 1
                    continue
                existing = await doc_store.get_by_source_for_user(
                    user.id, doc.metadata.source, doc.metadata.source_id
                )
                if existing and existing.content_hash == doc.content_hash:
                    skipped += 1
                    continue
                await doc_store.save(doc)
                saved += 1
                modified = doc.metadata.modified_at
                if modified and (latest_updated_at is None or modified > latest_updated_at):
                    latest_updated_at = modified

        new_delta = (
            latest_updated_at.isoformat()
            if latest_updated_at
            else datetime.now(timezone.utc).isoformat()
        )
        await store.update_confluence_sync_state(user.id, delta_token=new_delta, clear_error=True)

    except Exception as exc:
        error = str(exc)
        logger.exception("Sync failed for user=%s: %s", user.id, error)
        await store.update_confluence_sync_state(user.id, error=error)

    return saved, skipped, error


async def main(email: str | None, force_full: bool, space_filter: str | None) -> None:
    await init_pool()

    store     = UserStore()
    doc_store = DocumentStore()
    users     = await _resolve_users(store, email)

    total_saved = total_skipped = 0

    for user in users:
        saved, skipped, error = await _sync_one(
            user, store, doc_store, force_full, space_filter
        )
        total_saved   += saved
        total_skipped += skipped

        print(f"\n── Sync complete for {user.email} ──────────────────────────────")
        print(f"  Saved   : {saved}")
        print(f"  Skipped : {skipped}  (unchanged)")
        if error:
            print(f"  Error   : {error}")
            print("  If token expired, run confluence_auth.py to re-authenticate.")
        else:
            print(f"\n  Next: python scripts/confluence_embed.py --email {user.email}")
        print("────────────────────────────────────────────────────────────────")

    if len(users) > 1:
        print(f"\nAll users — total saved: {total_saved}  skipped: {total_skipped}\n")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sync Confluence pages to PostgreSQL")
    parser.add_argument("--email", help="User email (omit to sync all Confluence users)")
    parser.add_argument("--full",  action="store_true", help="Force full re-sync")
    parser.add_argument("--space", help="Sync only this space key, e.g. ENG")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.full, args.space))

"""
scripts/jira_sync.py
---------------------
Sync Jira issues for one or all users into PostgreSQL.

Usage:
    # Sync all authenticated Jira users
    python scripts/jira_sync.py

    # Sync a specific user
    python scripts/jira_sync.py --email you@company.com

    # Force full re-sync (ignore last sync timestamp)
    python scripts/jira_sync.py --full

    # Sync one project only
    python scripts/jira_sync.py --project MYPROJ

Skip logic:
    - Incremental sync: only fetches issues updated since last run
    - Full sync: skips issues whose content_hash hasn't changed
    Both modes avoid unnecessary DB writes and re-embeddings.

Run jira_auth.py first to authenticate.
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
from connectors.jira_sync import JiraSyncConnector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

TOKEN_URL = "https://auth.atlassian.com/oauth/token"


async def _resolve_users(store: UserStore, email: str | None) -> list[PersonalUser]:
    """
    Return a list of Jira-authenticated users to sync.
    - If --email is given: return just that user.
    - Otherwise: return all users that have a Jira cloud_id configured.
    """
    if email:
        user = await store.get_user_by_email(email)
        if not user:
            print(f"\nUser '{email}' not found. Run jira_auth.py first.\n")
            sys.exit(1)
        if not user.onedrive_config.get("jira_cloud_id"):
            print(f"\n'{email}' has no Jira config. Run jira_auth.py first.\n")
            sys.exit(1)
        return [user]

    rows = await get_pool().fetch(
        """
        SELECT email FROM users
        WHERE tenant_id IS NULL AND is_active = TRUE
          AND onedrive_config->>'jira_cloud_id' IS NOT NULL
        ORDER BY created_at
        """
    )
    if not rows:
        print("\nNo Jira-authenticated users found. Run jira_auth.py first.\n")
        sys.exit(1)

    users = [await store.get_user_by_email(r["email"]) for r in rows]
    return [u for u in users if u]


async def _get_valid_token(user: PersonalUser, store: UserStore) -> str:
    """
    Return a valid Jira access token, refreshing silently if possible.
    Tokens are read from / written to onedrive_config JSONB — they never
    touch the shared access_token / refresh_token columns (those are OneDrive-only).
    """
    import httpx

    config = user.onedrive_config

    # Prefer JSONB tokens (new storage). Fall back to the shared columns for
    # users who authenticated before this change was deployed.
    access_token  = config.get("jira_access_token") or user.access_token or ""
    refresh_token = config.get("jira_refresh_token") or user.refresh_token or ""

    if not refresh_token:
        return access_token

    client_id     = os.environ.get("JIRA_API_KEY", "").strip()
    client_secret = os.environ.get("JIRA_API_SECRET", "").strip()

    logger.info("Refreshing Jira OAuth token for user=%s", user.email)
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
    await store.update_jira_tokens(user.id, access_token=new_access, refresh_token=new_refresh)
    return new_access


async def _sync_one(
    user: PersonalUser,
    store: UserStore,
    doc_store: DocumentStore,
    force_full: bool,
    project_filter: str | None,
) -> tuple[int, int, str | None]:
    """
    Sync one user. Returns (saved, skipped, error).
    """
    jira_config = user.onedrive_config
    cloud_id    = jira_config.get("jira_cloud_id", "").strip()
    site_url    = jira_config.get("jira_site_url", "").strip()

    if not cloud_id or not site_url:
        return 0, 0, "Missing Jira site config — run jira_auth.py"

    access_token = await _get_valid_token(user, store)
    if not access_token:
        return 0, 0, "Missing Jira access token — run jira_auth.py"

    # Jira delta token is stored in onedrive_config JSONB, not the shared delta_token column
    last_sync_dt: datetime | None = None
    jira_delta = jira_config.get("jira_delta_token", "")
    if jira_delta and not force_full:
        try:
            last_sync_dt = datetime.fromisoformat(jira_delta)
        except ValueError:
            pass

    sync_mode = "incremental" if last_sync_dt else "full"
    print(f"\n── Syncing Jira for {user.email} ──────────────────────────────────")
    print(f"  Site   : {site_url}")
    print(f"  Mode   : {sync_mode}")
    if last_sync_dt:
        print(f"  Since  : {last_sync_dt.strftime('%Y-%m-%d %H:%M UTC')}")
    if project_filter:
        print(f"  Project: {project_filter}")

    connector = JiraSyncConnector(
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
                if project_filter and doc.metadata.container_id != project_filter.upper():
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
                if project_filter and doc.metadata.container_id != project_filter.upper():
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
        await store.update_jira_sync_state(user.id, delta_token=new_delta, clear_error=True)

    except Exception as exc:
        error = str(exc)
        logger.exception("Sync failed for user=%s: %s", user.id, error)
        await store.update_jira_sync_state(user.id, error=error)

    return saved, skipped, error


async def main(email: str | None, force_full: bool, project_filter: str | None) -> None:
    await init_pool()

    store     = UserStore()
    doc_store = DocumentStore()
    users     = await _resolve_users(store, email)

    total_saved = total_skipped = 0

    for user in users:
        saved, skipped, error = await _sync_one(user, store, doc_store, force_full, project_filter)
        total_saved   += saved
        total_skipped += skipped

        print(f"\n── Sync complete for {user.email} ──────────────────────────────")
        print(f"  Saved   : {saved}")
        print(f"  Skipped : {skipped}  (unchanged)")
        if error:
            print(f"  Error   : {error}")
            print("  If token expired, run jira_auth.py to re-authenticate.")
        else:
            print(f"\n  Next: python scripts/jira_embed.py --email {user.email}")
        print("────────────────────────────────────────────────────────────────")

    if len(users) > 1:
        print(f"\nAll users — total saved: {total_saved}  skipped: {total_skipped}\n")

    await close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sync Jira issues to PostgreSQL")
    parser.add_argument("--email",   help="User email (omit to sync all Jira users)")
    parser.add_argument("--full",    action="store_true", help="Force full re-sync")
    parser.add_argument("--project", help="Sync only this project key, e.g. MYPROJ")
    args = parser.parse_args()

    asyncio.run(main(args.email, args.full, args.project))

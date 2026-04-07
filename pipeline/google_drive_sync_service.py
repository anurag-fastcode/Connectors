from __future__ import annotations

import logging
from typing import Optional

from connectors.google_drive_sync import GoogleDriveSyncConnector
from pipeline.document_store import DocumentStore
from pipeline.user_store import PersonalUser, UserStore
from models.document import SourceType

logger = logging.getLogger(__name__)

TOKEN_URL = "https://oauth2.googleapis.com/token"


class GoogleDriveSyncService:
    """
    Syncs Google Drive files for a personal user.
    Each user's data is fully isolated by user_id.
    """

    def __init__(self):
        self._doc_store  = DocumentStore()
        self._user_store = UserStore()

    async def sync(self, user_id: str) -> GoogleDriveSyncResult:
        user = await self._user_store.get_user(user_id)
        if not user:
            raise ValueError(f"User not found: {user_id}")
        
        config = user.onedrive_config or {}
        access_token = config.get("google_access_token")
        
        if not access_token:
            raise ValueError(
                f"User {user_id} has no Google Drive access token. "
                "They must authenticate first via google_auth.py"
            )

        access_token = await self._get_valid_token(user)

        result = GoogleDriveSyncResult(user_id=user_id, email=user.email)
        page_token = config.get("google_drive_page_token")
        is_incremental = page_token is not None

        username = user.email.split("@")[0] if user.email else user_id

        connector = GoogleDriveSyncConnector(
            access_token=access_token,
            user_id=user_id,
            username=username,
            download_files=config.get("download_files", True),
        )

        folder_id: Optional[str] = config.get("google_drive_root_folder_id")

        logger.info(
            "Starting %s sync for user=%s (%s)",
            "incremental" if is_incremental else "full",
            user_id, user.email,
        )

        try:
            if is_incremental:
                await self._run_incremental(connector, user, result)
            else:
                await self._run_full(connector, folder_id, result)

            new_config = {**config}
            if result.latest_page_token:
                new_config["google_drive_page_token"] = result.latest_page_token
            
            await self._user_store.update_onedrive_config(user_id, new_config)
            
            logger.info(
                "Sync complete user=%s saved=%d skipped=%d deleted=%d",
                user_id, result.saved, result.skipped, result.deleted,
            )

        except Exception as exc:
            error_msg = str(exc)
            logger.exception("Sync failed for user=%s: %s", user_id, error_msg)
            result.error = error_msg

        return result

    async def _run_full(self, connector, folder_id, result):
        async for doc in connector.full_sync(folder_id=folder_id):
            existing = await self._doc_store.get_by_source_for_user(
                result.user_id, doc.metadata.source, doc.metadata.source_id
            )
            if existing and existing.content_hash == doc.content_hash:
                result.skipped += 1
                continue
            await self._doc_store.save(doc)
            result.saved += 1

    async def _run_incremental(self, connector, user: PersonalUser, result):
        config = user.onedrive_config or {}
        page_token = config.get("google_drive_page_token")
        
        async for doc, token in connector.incremental_sync(page_token=page_token):
            if token:
                result.latest_page_token = token
            if doc is None:
                continue
            if doc.is_deleted:
                await self._doc_store.soft_delete_by_user(
                    user.id, doc.metadata.source, doc.metadata.source_id
                )
                result.deleted += 1
            else:
                existing = await self._doc_store.get_by_source_for_user(
                    user.id, doc.metadata.source, doc.metadata.source_id
                )
                if existing and existing.content_hash == doc.content_hash:
                    result.skipped += 1
                    continue
                await self._doc_store.save(doc)
                result.saved += 1

    async def _get_valid_token(self, user: PersonalUser) -> str:
        """Refresh Google Drive access token if expired."""
        from datetime import datetime, timezone, timedelta
        import httpx, os

        config = user.onedrive_config or {}
        access_token = config.get("google_access_token", "")
        refresh_token = config.get("google_refresh_token", "")
        expires_at_str = config.get("google_token_expires_at", "")

        if not refresh_token:
            return access_token

        if expires_at_str:
            try:
                expires_at = datetime.fromisoformat(expires_at_str)
                if expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
                
                if datetime.now(timezone.utc) >= expires_at - timedelta(seconds=300):
                    async with httpx.AsyncClient(timeout=30) as client:
                        resp = await client.post(
                            TOKEN_URL,
                            data={
                                "client_id":     os.environ["GOOGLE_CLIENT_ID"],
                                "client_secret": os.environ["GOOGLE_CLIENT_SECRET"],
                                "grant_type":    "refresh_token",
                                "refresh_token": refresh_token,
                            },
                        )
                        resp.raise_for_status()
                        tokens = resp.json()

                    new_token = tokens["access_token"]
                    new_refresh = tokens.get("refresh_token", refresh_token)
                    new_expires = datetime.now(timezone.utc) + timedelta(seconds=int(tokens.get("expires_in", 3600)))
                    
                    new_config = {**config}
                    new_config["google_access_token"] = new_token
                    new_config["google_refresh_token"] = new_refresh
                    new_config["google_token_expires_at"] = new_expires.isoformat()
                    
                    await self._user_store.update_onedrive_config(user.id, new_config)
                    return new_token
            except Exception as exc:
                logger.warning("Token refresh failed: %s", exc)

        return access_token


class GoogleDriveSyncResult:
    def __init__(self, user_id: str, email: str):
        self.user_id             = user_id
        self.email               = email
        self.saved               = 0
        self.skipped             = 0
        self.deleted             = 0
        self.latest_page_token: Optional[str] = None
        self.error: Optional[str]              = None

    @property
    def success(self) -> bool:
        return self.error is None

    def to_dict(self) -> dict:
        return {
            "user_id":  self.user_id,
            "email":    self.email,
            "saved":    self.saved,
            "skipped":  self.skipped,
            "deleted":  self.deleted,
            "success":  self.success,
            "error":    self.error,
        }

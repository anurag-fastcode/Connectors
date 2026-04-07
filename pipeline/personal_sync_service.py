from __future__ import annotations

import logging
from typing import Optional

from connectors.onedrive_sync import OneDriveSyncConnector
from pipeline.document_store import DocumentStore
from pipeline.user_store import PersonalUser, UserStore
from models.document import SourceType

logger = logging.getLogger(__name__)

TOKEN_URL = "https://login.microsoftonline.com/consumers/oauth2/v2.0/token"


class PersonalSyncService:
    """
    Syncs OneDrive files for a personal (Outlook/Hotmail) user.
    Each user's data is fully isolated by user_id.
    """

    def __init__(self):
        self._doc_store  = DocumentStore()
        self._user_store = UserStore()

    async def sync(self, user_id: str) -> PersonalSyncResult:
        user = await self._user_store.get_user(user_id)
        if not user:
            raise ValueError(f"User not found: {user_id}")
        if not user.access_token:
            raise ValueError(
                f"User {user_id} has no access token. "
                "They must connect their OneDrive first via /auth/onedrive/connect"
            )

        # Refresh token if needed
        access_token = await self._get_valid_token(user)

        result = PersonalSyncResult(user_id=user_id, email=user.email)
        is_incremental = user.delta_token is not None

        # Use the part before @ as folder name: vishal@miai.law → vishal
        username = user.email.split("@")[0] if user.email else user_id

        connector = OneDriveSyncConnector(
            access_token=access_token,
            user_id=user_id,
            username=username,
            download_files=user.onedrive_config.get("download_files", True),
        )

        folder_id: Optional[str] = user.onedrive_config.get("root_folder_id")

        logger.info(
            "Starting %s sync for user=%s (%s)",
            "incremental" if is_incremental else "full",
            user_id, user.email,
        )

        try:
            if is_incremental:
                await self._run_incremental(connector, user, folder_id, result)
            else:
                await self._run_full(connector, folder_id, result)

            await self._user_store.update_sync_state(
                user_id,
                delta_token=result.latest_delta_token,
                clear_error=True,
            )
            logger.info(
                "Sync complete user=%s saved=%d skipped=%d deleted=%d",
                user_id, result.saved, result.skipped, result.deleted,
            )

        except Exception as exc:
            error_msg = str(exc)
            logger.exception("Sync failed for user=%s: %s", user_id, error_msg)
            await self._user_store.update_sync_state(user_id, error=error_msg)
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

    async def _run_incremental(self, connector, user: PersonalUser, folder_id, result):
        async for doc, delta_token in connector.incremental_sync(
            delta_token=user.delta_token,
            folder_id=folder_id,
        ):
            if delta_token:
                result.latest_delta_token = delta_token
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
        """Refresh access token if expired."""
        from datetime import datetime, timezone, timedelta
        import httpx, os

        if user.token_expires_at:
            expires = user.token_expires_at
            if expires.tzinfo is None:
                from datetime import timezone
                expires = expires.replace(tzinfo=timezone.utc)
            if datetime.now(timezone.utc) >= expires - timedelta(seconds=300):
                if not user.refresh_token:
                    raise ValueError("Token expired and no refresh_token available. Re-authenticate.")

                async with httpx.AsyncClient(timeout=30) as client:
                    resp = await client.post(
                        TOKEN_URL,
                        data={
                            "client_id":     os.environ["ONEDRIVE_CLIENT_ID"],
                            "client_secret": os.environ.get("ONEDRIVE_CLIENT_SECRET", ""),
                            "grant_type":    "refresh_token",
                            "refresh_token": user.refresh_token,
                            "scope":         "offline_access Files.Read User.Read",
                        },
                    )
                    resp.raise_for_status()
                    tokens = resp.json()

                new_token = tokens["access_token"]
                await self._user_store.update_tokens(
                    user.id,
                    access_token=new_token,
                    refresh_token=tokens.get("refresh_token"),
                    token_expires_at=datetime.now(timezone.utc) + timedelta(seconds=int(tokens.get("expires_in", 3600))),
                )
                return new_token

        return user.access_token


class PersonalSyncResult:
    def __init__(self, user_id: str, email: str):
        self.user_id             = user_id
        self.email               = email
        self.saved               = 0
        self.skipped             = 0
        self.deleted             = 0
        self.latest_delta_token: Optional[str] = None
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

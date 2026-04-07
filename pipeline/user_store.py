from __future__ import annotations

import json
import uuid
from typing import Any
from datetime import datetime
from typing import Optional

import asyncpg

from pipeline.db import acquire


class PersonalUser:
    """Represents a personal OneDrive user."""
    def __init__(self, **kwargs):
        self.id              = kwargs["id"]
        self.email           = kwargs["email"]
        self.name            = kwargs.get("name")
        self.is_active       = kwargs.get("is_active", True)
        self.access_token    = kwargs.get("access_token")
        self.refresh_token   = kwargs.get("refresh_token")
        self.token_expires_at = kwargs.get("token_expires_at")
        self.delta_token     = kwargs.get("delta_token")
        self.last_synced_at  = kwargs.get("last_synced_at")
        self.last_sync_error = kwargs.get("last_sync_error")
        self.onedrive_config = kwargs.get("onedrive_config", {})
        self.created_at      = kwargs.get("created_at")


class UserStore:
    """
    Manages personal users and their OneDrive credentials.
    Each user is their own isolated data silo — no tenant required.
    """

    # ------------------------------------------------------------------
    # User upsert (called from OAuth callback)
    # ------------------------------------------------------------------

    async def upsert_user(
        self,
        email: str,
        name: Optional[str] = None,
        access_token: Optional[str] = None,
        refresh_token: Optional[str] = None,
        token_expires_at: Optional[datetime] = None,
    ) -> PersonalUser:
        """
        Create or update a user by email.
        Called automatically after successful OAuth — no pre-registration needed.
        """
        async with acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO users (tenant_id, email, name, access_token, refresh_token, token_expires_at)
                VALUES (NULL, $1, $2, $3, $4, $5)
                ON CONFLICT (email) WHERE tenant_id IS NULL DO UPDATE SET
                    name             = COALESCE(EXCLUDED.name, users.name),
                    access_token     = COALESCE(EXCLUDED.access_token, users.access_token),
                    refresh_token    = COALESCE(EXCLUDED.refresh_token, users.refresh_token),
                    token_expires_at = COALESCE(EXCLUDED.token_expires_at, users.token_expires_at),
                    updated_at       = NOW()
                RETURNING *
                """,
                email.strip().lower(),
                name,
                access_token,
                refresh_token,
                token_expires_at,
            )
        return _row_to_user(row)

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    async def get_user(self, user_id: str) -> Optional[PersonalUser]:
        async with acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM users WHERE id = $1 AND tenant_id IS NULL AND is_active = TRUE",
                uuid.UUID(user_id),
            )
        return _row_to_user(row) if row else None

    async def get_user_by_email(self, email: str) -> Optional[PersonalUser]:
        async with acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM users
                 WHERE email = $1 AND tenant_id IS NULL AND is_active = TRUE
                """,
                email.strip().lower(),
            )
        return _row_to_user(row) if row else None

    # ------------------------------------------------------------------
    # Token management
    # ------------------------------------------------------------------

    async def update_tokens(
        self,
        user_id: str,
        access_token: str,
        refresh_token: Optional[str] = None,
        token_expires_at: Optional[datetime] = None,
    ) -> None:
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    access_token     = $2,
                    refresh_token    = COALESCE($3, refresh_token),
                    token_expires_at = COALESCE($4, token_expires_at),
                    updated_at       = NOW()
                 WHERE id = $1
                """,
                uuid.UUID(user_id),
                access_token,
                refresh_token,
                token_expires_at,
            )

    # ------------------------------------------------------------------
    # Sync state
    # ------------------------------------------------------------------

    async def update_sync_state(
        self,
        user_id: str,
        delta_token: Optional[str] = None,
        error: Optional[str] = None,
        clear_error: bool = False,
    ) -> None:
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    delta_token      = COALESCE($2, delta_token),
                    last_synced_at   = NOW(),
                    last_sync_error  = CASE WHEN $4 THEN NULL ELSE COALESCE($3, last_sync_error) END,
                    updated_at       = NOW()
                 WHERE id = $1
                """,
                uuid.UUID(user_id),
                delta_token,
                error,
                clear_error,
            )

    async def update_onedrive_config(
        self, user_id: str, config: dict
    ) -> None:
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    onedrive_config = $2,
                    updated_at      = NOW()
                 WHERE id = $1
                """,
                uuid.UUID(user_id),
                json.dumps(config),
            )

    async def update_jira_tokens(
        self,
        user_id: str,
        access_token: str,
        refresh_token: Optional[str] = None,
    ) -> None:
        """
        Persist refreshed Jira tokens inside onedrive_config JSONB.
        Jira tokens are stored in JSONB (not the shared access_token column)
        so they never collide with OneDrive tokens on the same user row.
        """
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    onedrive_config = onedrive_config
                        || jsonb_build_object('jira_access_token', $2::text)
                        || CASE WHEN $3::text IS NOT NULL
                                THEN jsonb_build_object('jira_refresh_token', $3::text)
                                ELSE '{}'::jsonb END,
                    updated_at = NOW()
                WHERE id = $1
                """,
                uuid.UUID(user_id),
                access_token,
                refresh_token,
            )

    async def update_confluence_tokens(
        self,
        user_id: str,
        access_token: str,
        refresh_token: Optional[str] = None,
    ) -> None:
        """
        Persist refreshed Confluence tokens inside onedrive_config JSONB.
        Confluence shares the same Atlassian OAuth app as Jira, so tokens
        are stored separately to avoid collision with both Jira and OneDrive.
        """
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    onedrive_config = onedrive_config
                        || jsonb_build_object('confluence_access_token', $2::text)
                        || CASE WHEN $3::text IS NOT NULL
                                THEN jsonb_build_object('confluence_refresh_token', $3::text)
                                ELSE '{}'::jsonb END,
                    updated_at = NOW()
                WHERE id = $1
                """,
                uuid.UUID(user_id),
                access_token,
                refresh_token,
            )

    async def update_confluence_sync_state(
        self,
        user_id: str,
        delta_token: Optional[str] = None,
        error: Optional[str] = None,
        clear_error: bool = False,
    ) -> None:
        """
        Update Confluence-specific sync state inside onedrive_config JSONB.
        Keeps confluence_delta_token separate from OneDrive and Jira delta tokens.
        """
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    onedrive_config = onedrive_config
                        || CASE WHEN $2::text IS NOT NULL
                                THEN jsonb_build_object('confluence_delta_token', $2::text)
                                ELSE '{}'::jsonb END
                        || CASE WHEN $4 THEN jsonb_build_object('confluence_last_sync_error', NULL)
                                WHEN $3::text IS NOT NULL
                                THEN jsonb_build_object('confluence_last_sync_error', $3::text)
                                ELSE '{}'::jsonb END,
                    last_synced_at = NOW(),
                    updated_at     = NOW()
                WHERE id = $1
                """,
                uuid.UUID(user_id),
                delta_token,
                error,
                clear_error,
            )

    async def update_jira_sync_state(
        self,
        user_id: str,
        delta_token: Optional[str] = None,
        error: Optional[str] = None,
        clear_error: bool = False,
    ) -> None:
        """
        Update Jira-specific sync state inside onedrive_config JSONB.
        Keeps jira_delta_token separate from the OneDrive delta_token column.
        """
        async with acquire() as conn:
            await conn.execute(
                """
                UPDATE users SET
                    onedrive_config = onedrive_config
                        || CASE WHEN $2::text IS NOT NULL
                                THEN jsonb_build_object('jira_delta_token', $2::text)
                                ELSE '{}'::jsonb END
                        || CASE WHEN $4 THEN jsonb_build_object('jira_last_sync_error', NULL)
                                WHEN $3::text IS NOT NULL
                                THEN jsonb_build_object('jira_last_sync_error', $3::text)
                                ELSE '{}'::jsonb END,
                    last_synced_at = NOW(),
                    updated_at     = NOW()
                WHERE id = $1
                """,
                uuid.UUID(user_id),
                delta_token,
                error,
                clear_error,
            )


def _parse_json(value: Any) -> dict:
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            return json.loads(value)
        except Exception:
            return {}
    return {}


def _row_to_user(row: asyncpg.Record) -> PersonalUser:
    return PersonalUser(
        id=str(row["id"]),
        email=row["email"],
        name=row["name"],
        is_active=row["is_active"],
        access_token=row["access_token"],
        refresh_token=row["refresh_token"],
        token_expires_at=row["token_expires_at"],
        delta_token=row["delta_token"],
        last_synced_at=row["last_synced_at"],
        last_sync_error=row["last_sync_error"],
        onedrive_config=_parse_json(row["onedrive_config"]),
        created_at=row["created_at"],
    )

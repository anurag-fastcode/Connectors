from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from pathlib import Path
from typing import AsyncIterator, List, Optional, Tuple

import httpx

from models.document import ContentType, Document, Permission, SourceMetadata, SourceType
from permissions.access_control import normalize_graph_permissions
from pipeline.file_storage import save_file
from pipeline.text_extractor import extract_text

logger = logging.getLogger(__name__)

GRAPH_BASE = "https://graph.microsoft.com/v1.0"

_MIME_TO_CONTENT_TYPE = {
    "application/pdf": ContentType.PDF,
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ContentType.DOCUMENT,
    "application/msword": ContentType.DOCUMENT,
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ContentType.SPREADSHEET,
    "application/vnd.ms-excel": ContentType.SPREADSHEET,
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ContentType.PRESENTATION,
    "application/vnd.ms-powerpoint": ContentType.PRESENTATION,
    "text/plain": ContentType.TEXT,
    "text/markdown": ContentType.MARKDOWN,
    "image/png": ContentType.IMAGE,
    "image/jpeg": ContentType.IMAGE,
    "image/gif": ContentType.IMAGE,
    "image/webp": ContentType.IMAGE,
}

# File extensions we skip (folders, shortcuts, etc.)
_SKIP_MIME = {
    "application/vnd.google-apps.folder",
}


class OneDriveSyncConnector:
    """
    Fetches files and permissions FROM OneDrive via Microsoft Graph API.

    Supports:
      - Full sync: walk all files under a root folder
      - Incremental sync: use delta tokens to fetch only changed items

    Yields Document objects ready to be passed to DocumentStore.save().

    Usage:
        connector = OneDriveSyncConnector(
            access_token=token,
            tenant_id="<your-tenant-uuid>",
        )

        # Full sync
        async for doc in connector.full_sync():
            await store.save(doc)

        # Incremental sync (pass saved delta token)
        async for doc, delta_token in connector.incremental_sync(delta_token):
            await store.save(doc)
            # persist delta_token after each batch
    """

    def __init__(
        self,
        access_token: str,
        tenant_id: Optional[str] = None,
        user_id: Optional[str] = None,
        username: Optional[str] = None,   # e.g. "vishal" from vishal@miai.law
        download_files: bool = True,
    ):
        self._token = access_token
        self._tenant_id = tenant_id
        self._user_id = user_id
        self._username = username or user_id or "unknown"
        self._download_files = download_files
        self._headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        }

    # ------------------------------------------------------------------
    # Public sync methods
    # ------------------------------------------------------------------

    async def full_sync(
        self, folder_id: Optional[str] = None
    ) -> AsyncIterator[Document]:
        """
        Walk all files under folder_id (or drive root if None).
        Yields a Document for each file found.
        """
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for item in self._list_items_recursive(client, folder_id):
                doc = await self._item_to_document(client, item)
                if doc:
                    yield doc

    async def incremental_sync(
        self, delta_token: Optional[str] = None, folder_id: Optional[str] = None
    ) -> AsyncIterator[Tuple[Document, str]]:
        """
        Fetch only items changed since the last delta_token.
        Yields (Document, latest_delta_token) tuples.

        On first run pass delta_token=None — this behaves like a full sync
        but returns a delta token you should persist for next time.
        """
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for item, token in self._delta_items(client, delta_token, folder_id):
                doc = await self._item_to_document(client, item)
                if doc:
                    yield doc, token
                else:
                    # Still yield token even for skipped/deleted items
                    yield None, token  # type: ignore[misc]

    async def get_current_user_email(self) -> str:
        """Return the email address of the authenticated user."""
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            resp = await client.get(f"{GRAPH_BASE}/me")
            resp.raise_for_status()
            data = resp.json()
            return data.get("mail") or data.get("userPrincipalName", "")

    # ------------------------------------------------------------------
    # Item listing
    # ------------------------------------------------------------------

    async def _list_items_recursive(
        self, client: httpx.AsyncClient, folder_id: Optional[str]
    ) -> AsyncIterator[dict]:
        """Recursively yield all file items under folder_id."""
        url = self._children_url(folder_id)
        async for item in self._paginate(client, url):
            if "folder" in item:
                async for child in self._list_items_recursive(client, item["id"]):
                    yield child
            elif "file" in item:
                yield item

    async def _delta_items(
        self,
        client: httpx.AsyncClient,
        delta_token: Optional[str],
        folder_id: Optional[str],
    ) -> AsyncIterator[Tuple[dict, str]]:
        """
        Use the Graph delta API to get only changed items.
        Yields (item, delta_token) — token updates with every page.
        """
        if delta_token:
            # Resume from saved token
            url = f"{GRAPH_BASE}/me/drive/root/delta?$deltaToken={delta_token}"
        elif folder_id:
            url = f"{GRAPH_BASE}/me/drive/items/{folder_id}/delta"
        else:
            url = f"{GRAPH_BASE}/me/drive/root/delta"

        current_token = delta_token or ""

        while url:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()

            for item in data.get("value", []):
                # Update token as we process each page
                yield item, current_token

            # Next page
            next_link = data.get("@odata.nextLink")
            delta_link = data.get("@odata.deltaLink")

            if delta_link:
                # Extract token from the delta link URL
                current_token = delta_link.split("$deltaToken=")[-1]
                yield {"_final_token": True}, current_token  # sentinel
                url = None
            else:
                url = next_link

    # ------------------------------------------------------------------
    # Document builder
    # ------------------------------------------------------------------

    async def _item_to_document(
        self, client: httpx.AsyncClient, item: dict
    ) -> Optional[Document]:
        """
        Convert a Graph API item into a Document.

        If download_files=True (default):
          1. Downloads the file bytes from Graph API
          2. Saves to:  storage/onedrive/<tenant_id>/<folder_path>/<filename>
          3. Extracts text (PDF / DOCX / XLSX / PPTX / plain text)
        """
        # Skip folders and sentinel items
        if "folder" in item or "_final_token" in item:
            return None

        # Skip deleted items (tombstones from delta API)
        if item.get("deleted"):
            return None

        file_meta = item.get("file", {})
        mime = file_meta.get("mimeType", "")

        if mime in _SKIP_MIME:
            return None

        content_type = _MIME_TO_CONTENT_TYPE.get(mime, ContentType.UNKNOWN)
        filename = item.get("name", "unknown")

        # Build folder breadcrumb from parentReference path
        # Graph returns path like "/drive/root:/Engineering/Docs"
        parent_ref = item.get("parentReference", {})
        path_str = parent_ref.get("path", "")
        breadcrumb: List[str] = []
        if ":" in path_str:
            trail = path_str.split(":", 1)[1]
            breadcrumb = [p for p in trail.strip("/").split("/") if p]

        creator  = item.get("createdBy", {}).get("user", {})
        modifier = item.get("lastModifiedBy", {}).get("user", {})

        # Fetch file-level permissions (who can see this file)
        permissions = await self._fetch_permissions(client, item["id"])

        # ------------------------------------------------------------------
        # Download file bytes + save to local disk + extract text
        # ------------------------------------------------------------------
        raw_text  = ""
        file_path: Optional[str] = None
        file_bytes: Optional[bytes] = None

        if self._download_files:
            file_bytes = await self._download_file(client, item["id"], filename)
            if file_bytes:
                # Mirror the OneDrive folder structure on disk:
                # storage/onedrive/<username>/<folder_path>/<filename>
                # e.g. storage/onedrive/vishal/Legal/Contracts/contract.pdf
                folder_path = "/".join(breadcrumb) if breadcrumb else ""

                file_path = save_file(
                    doc_id=item["id"],
                    source=f"onedrive/{self._username}/{folder_path}".rstrip("/"),
                    filename=filename,
                    data=file_bytes,
                )

                raw_text = extract_text(file_bytes, mime, filename)
                logger.info(
                    "Downloaded & extracted: %s (%d bytes, %d chars of text)",
                    filename, len(file_bytes), len(raw_text),
                )

        # Content hash: SHA-256 of actual bytes if downloaded, else eTag-based
        content_hash = (
            hashlib.sha256(file_bytes).hexdigest()
            if file_bytes
            else _hash_item(item)
        )

        return Document(
            tenant_id=self._tenant_id,
            user_id=self._user_id,
            content_type=content_type,
            title=filename,
            raw_text=raw_text,
            metadata=SourceMetadata(
                source=SourceType.ONEDRIVE,
                source_id=item["id"],
                source_url=item.get("webUrl"),
                author_id=creator.get("id"),
                author_email=creator.get("email"),
                author_name=creator.get("displayName"),
                container_id=parent_ref.get("id"),
                container_name=parent_ref.get("name"),
                breadcrumb=breadcrumb,
                created_at=_parse_dt(item.get("createdDateTime")),
                modified_at=_parse_dt(item.get("lastModifiedDateTime")),
                extra={
                    "drive_id": parent_ref.get("driveId"),
                    "size_bytes": item.get("size"),
                    "mime_type": mime,
                    "etag": item.get("eTag"),
                    "last_modified_by_email": modifier.get("email"),
                    "file_path": file_path,         # local disk path
                },
            ),
            permissions=permissions,
            is_public=False,
            content_hash=content_hash,
        )

    # ------------------------------------------------------------------
    # File download
    # ------------------------------------------------------------------

    async def _download_file(
        self, client: httpx.AsyncClient, item_id: str, filename: str
    ) -> Optional[bytes]:
        """
        Download the raw bytes of a file from Graph API.
        Returns None if the download fails (e.g. OneNote files, locked items).
        """
        url = f"{GRAPH_BASE}/me/drive/items/{item_id}/content"
        try:
            resp = await client.get(url, follow_redirects=True, timeout=120)
            if resp.status_code == 200:
                return resp.content
            # 404 = file deleted between list and download (race condition)
            # 403 = no download permission — store metadata only
            logger.warning(
                "Skipping download for %s — HTTP %s", filename, resp.status_code
            )
        except Exception as exc:
            logger.warning("Download error for %s: %s", filename, exc)
        return None

    # ------------------------------------------------------------------
    # Permissions
    # ------------------------------------------------------------------

    async def _fetch_permissions(
        self, client: httpx.AsyncClient, item_id: str
    ) -> List[Permission]:
        url = f"{GRAPH_BASE}/me/drive/items/{item_id}/permissions"
        resp = await client.get(url)
        if resp.status_code == 403:
            return []   # no permission to read ACL — treat as private
        resp.raise_for_status()
        return normalize_graph_permissions(resp.json().get("value", []))

    # ------------------------------------------------------------------
    # Utilities
    # ------------------------------------------------------------------

    def _children_url(self, folder_id: Optional[str]) -> str:
        if folder_id:
            return f"{GRAPH_BASE}/me/drive/items/{folder_id}/children"
        return f"{GRAPH_BASE}/me/drive/root/children"

    @staticmethod
    async def _paginate(
        client: httpx.AsyncClient, url: str
    ) -> AsyncIterator[dict]:
        """Follow @odata.nextLink pages and yield every item."""
        while url:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()
            for item in data.get("value", []):
                yield item
            url = data.get("@odata.nextLink")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    return datetime.fromisoformat(value.rstrip("Z"))


def _hash_item(item: dict) -> str:
    """Stable content hash using Graph API eTag + lastModifiedDateTime."""
    key = f"{item.get('eTag', '')}-{item.get('lastModifiedDateTime', '')}"
    return hashlib.sha256(key.encode()).hexdigest()

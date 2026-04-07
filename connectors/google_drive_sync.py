from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from pathlib import Path
from typing import AsyncIterator, List, Optional, Tuple

import httpx

from models.document import ContentType, Document, Permission, SourceMetadata, SourceType
from permissions.access_control import normalize_google_drive_permissions
from pipeline.file_storage import save_file
from pipeline.text_extractor import extract_text

logger = logging.getLogger(__name__)

DRIVE_API_BASE = "https://www.googleapis.com/drive/v3"

_MIME_TO_CONTENT_TYPE = {
    "application/pdf": ContentType.PDF,
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ContentType.DOCUMENT,
    "application/msword": ContentType.DOCUMENT,
    "application/vnd.google-apps.document": ContentType.DOCUMENT,
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ContentType.SPREADSHEET,
    "application/vnd.ms-excel": ContentType.SPREADSHEET,
    "application/vnd.google-apps.spreadsheet": ContentType.SPREADSHEET,
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ContentType.PRESENTATION,
    "application/vnd.ms-powerpoint": ContentType.PRESENTATION,
    "application/vnd.google-apps.presentation": ContentType.PRESENTATION,
    "text/plain": ContentType.TEXT,
    "text/markdown": ContentType.MARKDOWN,
}

_SKIP_MIME = {
    "application/vnd.google-apps.folder",
    "application/vnd.google-apps.shortcut",
}

# MIME type prefixes that produce no useful text — skip download entirely
_SKIP_MIME_PREFIXES = ("image/", "video/", "audio/")

_GOOGLE_EXPORT_FORMATS = {
    "application/vnd.google-apps.document": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.google-apps.spreadsheet": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.google-apps.presentation": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}


class GoogleDriveSyncConnector:
    """
    Fetches files and permissions FROM Google Drive via Google Drive API v3.

    Supports:
      - Full sync: walk all files accessible to the user
      - Incremental sync: use page tokens to fetch only changed items

    Yields Document objects ready to be passed to DocumentStore.save().

    Usage:
        connector = GoogleDriveSyncConnector(
            access_token=token,
            user_id="<user-uuid>",
        )

        # Full sync
        async for doc in connector.full_sync():
            await store.save(doc)

        # Incremental sync (pass saved page token)
        async for doc, page_token in connector.incremental_sync(page_token):
            await store.save(doc)
    """

    def __init__(
        self,
        access_token: str,
        tenant_id: Optional[str] = None,
        user_id: Optional[str] = None,
        username: Optional[str] = None,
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

    async def full_sync(
        self, folder_id: Optional[str] = None
    ) -> AsyncIterator[Document]:
        """
        Walk all files accessible to the user.
        Yields a Document for each file found.
        """
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for item in self._list_items(client, folder_id):
                doc = await self._item_to_document(client, item)
                if doc:
                    yield doc

    async def incremental_sync(
        self, page_token: Optional[str] = None
    ) -> AsyncIterator[Tuple[Document, str]]:
        """
        Fetch only items changed since the last page_token.
        Yields (Document, latest_page_token) tuples.

        On first run pass page_token=None — this behaves like a full sync
        but returns a page token you should persist for next time.
        """
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for item, token in self._changes_items(client, page_token):
                doc = await self._item_to_document(client, item)
                if doc:
                    yield doc, token
                else:
                    yield None, token  # type: ignore[misc]

    async def get_current_user_email(self) -> str:
        """Return the email address of the authenticated user."""
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            resp = await client.get("https://www.googleapis.com/oauth2/v2/userinfo")
            resp.raise_for_status()
            data = resp.json()
            return data.get("email", "")

    async def _list_items(
        self, client: httpx.AsyncClient, folder_id: Optional[str]
    ) -> AsyncIterator[dict]:
        """List all file items accessible to the user."""
        query = "trashed=false"
        if folder_id:
            query = f"'{folder_id}' in parents and trashed=false"

        fields = "nextPageToken,files(id,name,mimeType,size,createdTime,modifiedTime,owners,webViewLink,parents,md5Checksum,version)"
        url = f"{DRIVE_API_BASE}/files?q={query}&fields={fields}&pageSize=100&supportsAllDrives=true&includeItemsFromAllDrives=true"

        async for item in self._paginate(client, url):
            mime = item.get("mimeType", "")
            if mime not in _SKIP_MIME and not mime.startswith(_SKIP_MIME_PREFIXES):
                yield item

    async def _changes_items(
        self,
        client: httpx.AsyncClient,
        page_token: Optional[str],
    ) -> AsyncIterator[Tuple[dict, str]]:
        """
        Use the Drive changes API to get only changed items.
        Yields (item, page_token) — token updates with every page.
        """
        if not page_token:
            start_resp = await client.get(f"{DRIVE_API_BASE}/changes/startPageToken")
            start_resp.raise_for_status()
            page_token = start_resp.json()["startPageToken"]

        fields = "nextPageToken,newStartPageToken,changes(fileId,removed,file(id,name,mimeType,size,createdTime,modifiedTime,owners,webViewLink,parents,md5Checksum,version))"
        url = f"{DRIVE_API_BASE}/changes?pageToken={page_token}&fields={fields}&pageSize=100&supportsAllDrives=true&includeItemsFromAllDrives=true"

        current_token = page_token

        while url:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()

            for change in data.get("changes", []):
                if change.get("removed"):
                    item = {"id": change["fileId"], "deleted": True}
                    yield item, current_token
                else:
                    file_data = change.get("file", {})
                    mime = file_data.get("mimeType", "")
                    if mime not in _SKIP_MIME and not mime.startswith(_SKIP_MIME_PREFIXES):
                        yield file_data, current_token

            next_page = data.get("nextPageToken")
            new_start = data.get("newStartPageToken")

            if new_start:
                current_token = new_start
                yield {"_final_token": True}, current_token
                url = None
            elif next_page:
                url = f"{DRIVE_API_BASE}/changes?pageToken={next_page}&fields={fields}&pageSize=100&supportsAllDrives=true&includeItemsFromAllDrives=true"
            else:
                url = None

    async def _item_to_document(
        self, client: httpx.AsyncClient, item: dict
    ) -> Optional[Document]:
        """
        Convert a Drive API item into a Document.

        If download_files=True (default):
          1. Downloads the file bytes from Drive API
          2. Saves to:  storage/google_drive/<username>/<folder_path>/<filename>
          3. Extracts text (PDF / DOCX / XLSX / PPTX / plain text / Google Docs)
        """
        if "_final_token" in item:
            return None

        if item.get("deleted"):
            return None

        mime = item.get("mimeType", "")
        if mime in _SKIP_MIME:
            return None

        content_type = _MIME_TO_CONTENT_TYPE.get(mime, ContentType.UNKNOWN)
        filename = item.get("name", "unknown")

        parents = item.get("parents", [])
        breadcrumb: List[str] = []
        if parents:
            breadcrumb = await self._build_breadcrumb(client, parents[0])

        owners = item.get("owners", [])
        owner = owners[0] if owners else {}

        permissions = await self._fetch_permissions(client, item["id"])

        raw_text  = ""
        file_path: Optional[str] = None
        file_bytes: Optional[bytes] = None

        if self._download_files:
            file_bytes = await self._download_file(client, item["id"], mime, filename)
            if file_bytes:
                folder_path = "/".join(breadcrumb) if breadcrumb else ""

                file_path = save_file(
                    doc_id=item["id"],
                    source=f"google_drive/{self._username}/{folder_path}".rstrip("/"),
                    filename=filename,
                    data=file_bytes,
                )

                export_mime = _GOOGLE_EXPORT_FORMATS.get(mime, mime)
                raw_text = extract_text(file_bytes, export_mime, filename)
                logger.info(
                    "Downloaded & extracted: %s (%d bytes, %d chars of text)",
                    filename, len(file_bytes), len(raw_text),
                )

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
                source=SourceType.GOOGLE_DRIVE,
                source_id=item["id"],
                source_url=item.get("webViewLink"),
                author_id=owner.get("permissionId"),
                author_email=owner.get("emailAddress"),
                author_name=owner.get("displayName"),
                container_id=parents[0] if parents else None,
                container_name=breadcrumb[-1] if breadcrumb else None,
                breadcrumb=breadcrumb,
                created_at=_parse_dt(item.get("createdTime")),
                modified_at=_parse_dt(item.get("modifiedTime")),
                extra={
                    "size_bytes": item.get("size"),
                    "mime_type": mime,
                    "md5_checksum": item.get("md5Checksum"),
                    "version": item.get("version"),
                    "file_path": file_path,
                },
            ),
            permissions=permissions,
            is_public=False,
            content_hash=content_hash,
        )

    async def _download_file(
        self, client: httpx.AsyncClient, file_id: str, mime: str, filename: str
    ) -> Optional[bytes]:
        """
        Download the raw bytes of a file from Drive API.
        For Google Docs/Sheets/Slides, exports to Office format.
        Returns None if the download fails.
        """
        try:
            if mime in _GOOGLE_EXPORT_FORMATS:
                export_mime = _GOOGLE_EXPORT_FORMATS[mime]
                url = f"{DRIVE_API_BASE}/files/{file_id}/export?mimeType={export_mime}"
            else:
                url = f"{DRIVE_API_BASE}/files/{file_id}?alt=media"

            resp = await client.get(url, follow_redirects=True, timeout=120)
            if resp.status_code == 200:
                return resp.content

            logger.warning(
                "Skipping download for %s — HTTP %s", filename, resp.status_code
            )
        except Exception as exc:
            logger.warning("Download error for %s: %s", filename, exc)
        return None

    async def _fetch_permissions(
        self, client: httpx.AsyncClient, file_id: str
    ) -> List[Permission]:
        """Fetch file-level permissions (who can see this file)."""
        url = f"{DRIVE_API_BASE}/files/{file_id}/permissions?fields=permissions(id,emailAddress,role,type,domain,displayName)&supportsAllDrives=true"
        try:
            resp = await client.get(url)
            if resp.status_code == 403:
                return []
            resp.raise_for_status()
            return normalize_google_drive_permissions(resp.json().get("permissions", []))
        except Exception as exc:
            logger.warning("Failed to fetch permissions for file %s: %s", file_id, exc)
            return []

    async def _build_breadcrumb(
        self, client: httpx.AsyncClient, folder_id: str
    ) -> List[str]:
        """Build folder breadcrumb by walking up parent chain."""
        breadcrumb = []
        current_id = folder_id

        while current_id:
            try:
                resp = await client.get(
                    f"{DRIVE_API_BASE}/files/{current_id}?fields=name,parents&supportsAllDrives=true"
                )
                if resp.status_code != 200:
                    break
                data = resp.json()
                name = data.get("name")
                if name:
                    breadcrumb.insert(0, name)
                parents = data.get("parents", [])
                current_id = parents[0] if parents else None
            except Exception:
                break

        return breadcrumb

    @staticmethod
    async def _paginate(
        client: httpx.AsyncClient, url: str
    ) -> AsyncIterator[dict]:
        """Follow nextPageToken pages and yield every item."""
        while url:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()
            for item in data.get("files", []):
                yield item
            
            next_token = data.get("nextPageToken")
            if next_token:
                if "?" in url:
                    base_url = url.split("&pageToken=")[0]
                    url = f"{base_url}&pageToken={next_token}"
                else:
                    url = f"{url}&pageToken={next_token}"
            else:
                url = None


def _parse_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    return datetime.fromisoformat(value.rstrip("Z"))


def _hash_item(item: dict) -> str:
    """Stable content hash using Drive API md5Checksum + modifiedTime."""
    key = f"{item.get('md5Checksum', '')}-{item.get('modifiedTime', '')}-{item.get('version', '')}"
    return hashlib.sha256(key.encode()).hexdigest()

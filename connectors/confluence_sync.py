from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from html.parser import HTMLParser
from typing import AsyncIterator, List, Optional, Tuple

import httpx

from models.document import ContentType, Document, Permission, SourceMetadata, SourceType
from pipeline.file_storage import save_file
from pipeline.text_extractor import extract_text

logger = logging.getLogger(__name__)

CONFLUENCE_API_BASE = "https://api.atlassian.com/ex/confluence/{cloud_id}/wiki/rest/api"

_PAGE_SIZE = 50  # Confluence uses offset-based pagination


def _api_base(cloud_id: str) -> str:
    return f"https://api.atlassian.com/ex/confluence/{cloud_id}/wiki/rest/api"


# ---------------------------------------------------------------------------
# HTML → plain text
# ---------------------------------------------------------------------------

class _HTMLStripper(HTMLParser):
    """Minimal tag-stripping HTML parser — no external dependencies."""

    _BLOCK_TAGS = frozenset({
        "p", "div", "br", "h1", "h2", "h3", "h4", "h5", "h6",
        "li", "tr", "td", "th", "blockquote", "pre", "hr",
    })
    _SKIP_TAGS = frozenset({"script", "style"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in self._SKIP_TAGS:
            self._skip_depth += 1
        elif tag in self._BLOCK_TAGS and self._parts and not self._parts[-1].endswith("\n"):
            self._parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in self._SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
        elif tag in self._BLOCK_TAGS:
            self._parts.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        raw = "".join(self._parts)
        # Collapse runs of blank lines to at most two
        import re
        return re.sub(r"\n{3,}", "\n\n", raw).strip()


def _html_to_text(html: Optional[str]) -> str:
    if not html:
        return ""
    stripper = _HTMLStripper()
    try:
        stripper.feed(html)
        return stripper.get_text()
    except Exception:
        # Last-resort: crude tag removal
        import re
        return re.sub(r"<[^>]+>", " ", html or "").strip()


# ---------------------------------------------------------------------------
# Page text builder
# ---------------------------------------------------------------------------

def _build_page_text(page: dict) -> str:
    """
    Produce a single readable text block from a Confluence page.
    Includes: header metadata, title, and body text.
    """
    title       = page.get("title", "")
    page_id     = page.get("id", "")
    space       = (page.get("space") or {})
    space_key   = space.get("key", "")
    space_name  = space.get("name", space_key)

    history     = page.get("history") or {}
    created_by  = (history.get("createdBy") or {})
    creator     = created_by.get("displayName") or created_by.get("email", "")

    version     = page.get("version") or {}
    last_by     = (version.get("by") or {})
    last_editor = last_by.get("displayName") or last_by.get("email", "")
    last_when   = version.get("when", "")[:10]
    version_num = version.get("number", "")

    body_html = (
        (page.get("body") or {})
        .get("storage", {})
        .get("value", "")
    )
    body_text = _html_to_text(body_html)

    lines = [
        f"Page: {page_id}",
        f"Space: {space_name} ({space_key})",
        f"Version: {version_num}  |  Last edited: {last_when}  |  By: {last_editor}",
        f"Created by: {creator}",
        f"\nTitle: {title}",
    ]

    if body_text:
        lines.append(f"\n{body_text}")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Permissions
# ---------------------------------------------------------------------------

def _extract_permissions(page: dict, syncing_user_email: str) -> List[Permission]:
    """Creator → owner. Syncing user always included as fallback."""
    perms: List[Permission] = []
    seen: set[str] = set()

    def _add(email: str, role: str) -> None:
        e = email.strip().lower()
        if e and e not in seen:
            seen.add(e)
            perms.append(Permission(email=e, role=role))

    history    = page.get("history") or {}
    created_by = history.get("createdBy") or {}
    creator_email = (created_by.get("email") or "").strip().lower()

    version  = page.get("version") or {}
    last_by  = version.get("by") or {}
    editor_email = (last_by.get("email") or "").strip().lower()

    _add(creator_email, "owner")
    _add(editor_email, "member")
    _add(syncing_user_email, "member")  # fallback: syncing user always has access

    return perms


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_confluence_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _hash_page(page: dict) -> str:
    page_id  = page.get("id", "")
    when     = (page.get("version") or {}).get("when", "")
    return hashlib.sha256(f"{page_id}-{when}".encode()).hexdigest()


# ---------------------------------------------------------------------------
# Connector
# ---------------------------------------------------------------------------

class ConfluenceSyncConnector:
    """
    Fetches Confluence pages via the Atlassian OAuth API gateway and yields Documents.

    Uses Bearer token auth (OAuth 2.0) — credentials come from the same Atlassian
    OAuth app used by JiraSyncConnector. Reuses existing tokens; no new auth flow.

    Supports:
      - Full sync      : all visible pages (ORDER BY created ASC via CQL)
      - Incremental    : pages modified since a given datetime

    Usage:
        connector = ConfluenceSyncConnector(
            access_token=token,
            cloud_id="your-cloud-id",
            site_url="https://yourcompany.atlassian.net",
            user_id=user_id,
            user_email="you@company.com",
        )

        async for doc in connector.full_sync():
            await store.save(doc)

        async for doc, updated_at in connector.incremental_sync(since_dt):
            await store.save(doc)
    """

    # Fields to expand in every page response
    _EXPAND = "body.storage,version,space,history,history.lastUpdated"

    def __init__(
        self,
        access_token: str,
        cloud_id: str,
        site_url: str,
        user_id: str,
        user_email: str,
    ):
        self._cloud_id   = cloud_id
        self._site_url   = site_url.rstrip("/")
        self._user_id    = user_id
        self._user_email = user_email
        self._username   = user_email.split("@")[0]
        self._api_base   = _api_base(cloud_id)
        self._headers    = {
            "Authorization": f"Bearer {access_token}",
            "Accept":        "application/json",
        }

    # ------------------------------------------------------------------
    # Public sync methods
    # ------------------------------------------------------------------

    async def full_sync(self) -> AsyncIterator[Document]:
        """Yield a Document for every Confluence page visible to this user."""
        cql = 'type = "page" ORDER BY created ASC'
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for page in self._paginate_cql(client, cql):
                doc = await self._page_to_document(client, page)
                if doc:
                    yield doc

    async def incremental_sync(
        self, since_dt: datetime
    ) -> AsyncIterator[Tuple[Document, datetime]]:
        """
        Yield (Document, updated_at) for pages modified since since_dt.
        Caller should persist the latest updated_at as the new delta_token.
        """
        since_str = since_dt.strftime("%Y/%m/%d %H:%M")
        cql = f'type = "page" AND lastModified >= "{since_str}" ORDER BY lastModified ASC'

        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for page in self._paginate_cql(client, cql):
                doc = await self._page_to_document(client, page)
                updated_at = _parse_confluence_dt(
                    (page.get("version") or {}).get("when")
                ) or datetime.utcnow()
                if doc:
                    yield doc, updated_at

    async def get_current_user(self) -> dict:
        """Return the /wiki/rest/api/user/current response dict."""
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            resp = await client.get(f"{self._api_base}/user/current")
            resp.raise_for_status()
            return resp.json()

    # ------------------------------------------------------------------
    # Pagination (offset-based — Confluence does not use cursor tokens)
    # ------------------------------------------------------------------

    async def _paginate_cql(
        self, client: httpx.AsyncClient, cql: str
    ) -> AsyncIterator[dict]:
        """
        GET /wiki/rest/api/content/search — CQL-based search with offset pagination.
        Each page returned already contains the expanded fields defined in _EXPAND.
        """
        start = 0

        while True:
            params = {
                "cql":    cql,
                "expand": self._EXPAND,
                "limit":  _PAGE_SIZE,
                "start":  start,
            }

            resp = await client.get(
                f"{self._api_base}/content/search",
                params=params,
            )
            if not resp.is_success:
                logger.error(
                    "Confluence search error %s: %s", resp.status_code, resp.text
                )
            resp.raise_for_status()
            data = resp.json()

            results = data.get("results", [])
            if not results:
                break

            for page in results:
                yield page

            total_size = data.get("totalSize", 0)
            start += len(results)
            if start >= total_size:
                break

            logger.debug(
                "Confluence search: fetched %d/%d pages", start, total_size
            )

    # ------------------------------------------------------------------
    # Fetch full page body (if not already expanded)
    # ------------------------------------------------------------------

    async def _fetch_page_body(
        self, client: httpx.AsyncClient, page_id: str
    ) -> dict:
        """
        GET /wiki/rest/api/content/{id}?expand=...
        Used when the search result doesn't include body.storage inline.
        """
        resp = await client.get(
            f"{self._api_base}/content/{page_id}",
            params={"expand": self._EXPAND},
        )
        resp.raise_for_status()
        return resp.json()

    # ------------------------------------------------------------------
    # Attachments
    # ------------------------------------------------------------------

    async def _fetch_attachments(
        self, client: httpx.AsyncClient, page_id: str
    ) -> list[dict]:
        """
        GET /wiki/rest/api/content/{id}/child/attachment
        Returns all attachment metadata objects for the given page.
        """
        attachments: list[dict] = []
        start = 0

        while True:
            resp = await client.get(
                f"{self._api_base}/content/{page_id}/child/attachment",
                params={"limit": 50, "start": start},
            )
            if resp.status_code == 404:
                break
            resp.raise_for_status()
            data = resp.json()

            results = data.get("results", [])
            attachments.extend(results)

            total_size = data.get("size", 0)
            start += len(results)
            if start >= total_size or not results:
                break

        return attachments

    async def _download_attachment(
        self,
        client: httpx.AsyncClient,
        att: dict,
        page_id: str,
        space_key: str,
    ) -> Tuple[str, str]:
        """
        Download one Confluence attachment, save it to disk, extract its text.
        Returns (extracted_text, filename). Returns ("", filename) on failure.

        Download URL is constructed from the attachment's _links.download field.
        Saved at: confluence/<username>/<space_key>/attachments/<page_id>/<filename>
        """
        filename  = att.get("title", "unknown")
        mime_type = att.get("mediaType", "")

        links        = att.get("_links") or {}
        download_path = links.get("download", "")
        if not download_path:
            return "", filename

        # Confluence Cloud download URLs are relative paths — prefix with the API host
        base_host = f"https://api.atlassian.com/ex/confluence/{self._cloud_id}"
        url = download_path if download_path.startswith("http") else f"{base_host}{download_path}"

        try:
            resp = await client.get(url, timeout=120, follow_redirects=True)
            if resp.status_code != 200:
                logger.warning(
                    "Attachment download failed for %s (page %s): HTTP %s",
                    filename, page_id, resp.status_code,
                )
                return "", filename

            file_bytes = resp.content

            save_file(
                doc_id=f"{page_id}-{filename}",
                source=f"confluence/{self._username}/{space_key}/attachments/{page_id}",
                filename=filename,
                data=file_bytes,
            )

            text = extract_text(file_bytes, mime_type, filename)
            if text:
                logger.info(
                    "Extracted %d chars from attachment %s (page %s)",
                    len(text), filename, page_id,
                )
            else:
                logger.debug(
                    "No text extracted from attachment %s (mime: %s)", filename, mime_type
                )

            return text, filename

        except Exception as exc:
            logger.warning(
                "Failed to process attachment %s (page %s): %s", filename, page_id, exc
            )
            return "", filename

    # ------------------------------------------------------------------
    # Document builder
    # ------------------------------------------------------------------

    async def _page_to_document(
        self, client: httpx.AsyncClient, page: dict
    ) -> Optional[Document]:
        page_id = page.get("id", "")
        if not page_id:
            return None

        # If body.storage is missing (e.g. CQL didn't inline it), fetch explicitly
        if not (page.get("body") or {}).get("storage"):
            try:
                page = await self._fetch_page_body(client, page_id)
            except Exception as exc:
                logger.warning("Failed to fetch body for page %s: %s", page_id, exc)
                return None

        title      = page.get("title", page_id)
        space      = page.get("space") or {}
        space_key  = space.get("key", "")
        space_name = space.get("name", space_key)

        history    = page.get("history") or {}
        created_by = history.get("createdBy") or {}
        creator_id    = created_by.get("accountId")
        creator_email = (created_by.get("email") or "").strip().lower() or None
        creator_name  = created_by.get("displayName", "")

        version    = page.get("version") or {}
        created_dt = _parse_confluence_dt(
            (history.get("createdDate") or "")
        )
        modified_dt = _parse_confluence_dt(version.get("when"))

        # Build page text (title + body)
        page_text = _build_page_text(page)

        # Fetch and process attachments
        attachment_names: list[str] = []
        try:
            attachments = await self._fetch_attachments(client, page_id)
        except Exception as exc:
            logger.warning("Failed to fetch attachments for page %s: %s", page_id, exc)
            attachments = []

        for att in attachments:
            att_text, att_filename = await self._download_attachment(
                client, att, page_id, space_key
            )
            if att_text:
                page_text += f"\n\nAttachment: {att_filename}\n{att_text}"
            if att_filename:
                attachment_names.append(att_filename)

        # Save combined page text (+ attachments) as a .txt file:
        #   storage/confluence/<username>/<space_key>/<page_id>.txt
        file_path = save_file(
            doc_id=page_id,
            source=f"confluence/{self._username}/{space_key}",
            filename=f"{page_id}.txt",
            data=page_text.encode("utf-8"),
        )
        logger.info(
            "Saved page %s (%s) to disk (%d attachments): %s",
            page_id, title, len(attachment_names), file_path,
        )

        # Construct web URL for this page
        page_links  = page.get("_links") or {}
        web_ui_path = page_links.get("webui", "")
        source_url  = (
            f"{self._site_url}/wiki{web_ui_path}"
            if web_ui_path
            else f"{self._site_url}/wiki/spaces/{space_key}/pages/{page_id}"
        )

        return Document(
            user_id=self._user_id,
            content_type=ContentType.CONFLUENCE_PAGE,
            title=title,
            raw_text="",  # text lives on disk — embed_service reads via file_path
            metadata=SourceMetadata(
                source=SourceType.CONFLUENCE,
                source_id=page_id,
                source_url=source_url,
                author_id=creator_id,
                author_email=creator_email,
                author_name=creator_name,
                container_id=space_key,
                container_name=space_name,
                breadcrumb=[space_name] if space_name else [],
                created_at=created_dt,
                modified_at=modified_dt,
                extra={
                    "space_key":    space_key,
                    "cloud_id":     self._cloud_id,
                    "version":      version.get("number"),
                    "file_path":    file_path,
                    "attachments":  attachment_names,
                },
            ),
            permissions=_extract_permissions(page, self._user_email),
            is_public=False,
            content_hash=_hash_page(page),
        )

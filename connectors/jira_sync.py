from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from typing import AsyncIterator, List, Optional, Tuple

import httpx

from models.document import ContentType, Document, Permission, SourceMetadata, SourceType
from pipeline.file_storage import save_file
from pipeline.text_extractor import extract_text

logger = logging.getLogger(__name__)

ATLASSIAN_API_BASE = "https://api.atlassian.com/ex/jira/{cloud_id}"
JIRA_API_VERSION   = "3"


def _api_base(cloud_id: str) -> str:
    return f"https://api.atlassian.com/ex/jira/{cloud_id}/rest/api/{JIRA_API_VERSION}"


# ---------------------------------------------------------------------------
# Atlassian Document Format (ADF) → plain text
# ---------------------------------------------------------------------------

def _adf_to_text(node: Optional[dict]) -> str:
    """Recursively extract plain text from an ADF node."""
    if not node:
        return ""

    node_type = node.get("type", "")
    children  = node.get("content", [])

    if node_type == "text":
        marks = {m["type"] for m in node.get("marks", [])}
        text  = node.get("text", "")
        return f"`{text}`" if "code" in marks else text

    if node_type == "hardBreak":
        return "\n"

    if node_type == "inlineCard":
        return node.get("attrs", {}).get("url", "")

    parts = [_adf_to_text(c) for c in children]

    if node_type in ("doc", "blockquote"):
        return "\n".join(p for p in parts if p)

    if node_type in ("paragraph", "heading"):
        return " ".join(p for p in parts if p) + "\n"

    if node_type in ("bulletList", "orderedList"):
        return "\n".join(p.strip() for p in parts if p.strip())

    if node_type == "listItem":
        return "• " + " ".join(p for p in parts if p)

    if node_type == "codeBlock":
        lang = node.get("attrs", {}).get("language", "")
        return f"```{lang}\n{''.join(parts)}\n```\n"

    if node_type == "rule":
        return "\n---\n"

    if node_type in ("table",):
        return "\n".join(p for p in parts if p)

    if node_type in ("tableRow", "tableHeader", "tableCell"):
        return " | ".join(p.strip() for p in parts if p.strip())

    if node_type == "mediaSingle":
        return ""

    return " ".join(p for p in parts if p)


def _field_to_text(value) -> str:
    """Convert a Jira description/comment body field (ADF or plain string) to text."""
    if not value:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return _adf_to_text(value).strip()
    return ""


# ---------------------------------------------------------------------------
# Issue text builder
# ---------------------------------------------------------------------------

def _build_issue_text(issue: dict) -> str:
    """
    Produce a single readable text block from a Jira issue.
    Includes: header metadata, summary, description, and all comments.
    """
    fields = issue.get("fields", {})
    key    = issue.get("key", "")

    issue_type   = (fields.get("issuetype") or {}).get("name", "Issue")
    status       = (fields.get("status")    or {}).get("name", "")
    priority     = (fields.get("priority")  or {}).get("name", "")
    summary      = fields.get("summary", "")
    project_name = (fields.get("project")   or {}).get("name", "")
    labels       = ", ".join(fields.get("labels") or [])

    reporter_obj = fields.get("reporter") or {}
    reporter     = reporter_obj.get("displayName") or reporter_obj.get("emailAddress", "")

    assignee_obj = fields.get("assignee") or {}
    assignee     = assignee_obj.get("displayName") or assignee_obj.get("emailAddress", "")

    desc_text = _field_to_text(fields.get("description"))

    lines = [
        f"Issue: {key}",
        f"Project: {project_name}",
        f"Type: {issue_type}  |  Status: {status}  |  Priority: {priority}",
        f"Reporter: {reporter}  |  Assignee: {assignee}",
    ]
    if labels:
        lines.append(f"Labels: {labels}")
    lines.append(f"\nSummary: {summary}")

    if desc_text:
        lines.append(f"\nDescription:\n{desc_text}")

    comment_list = (fields.get("comment") or {}).get("comments", [])
    if comment_list:
        lines.append(f"\nComments ({len(comment_list)}):")
        for c in comment_list:
            author_obj = c.get("author") or {}
            author     = author_obj.get("displayName") or author_obj.get("emailAddress", "Unknown")
            created    = c.get("created", "")[:10]
            body_text  = _field_to_text(c.get("body"))
            lines.append(f"\n[{author} — {created}]:\n{body_text}")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Permissions
# ---------------------------------------------------------------------------

def _extract_permissions(issue: dict, syncing_user_email: str) -> List[Permission]:
    """Reporter → owner, assignee → member. Syncing user always included."""
    fields = issue.get("fields", {})
    perms: List[Permission] = []
    seen: set[str] = set()

    def _add(email: str, role: str) -> None:
        e = email.strip().lower()
        if e and e not in seen:
            seen.add(e)
            perms.append(Permission(email=e, role=role))

    reporter_email = ((fields.get("reporter") or {}).get("emailAddress") or "")
    assignee_email = ((fields.get("assignee") or {}).get("emailAddress") or "")

    _add(reporter_email, "owner")
    _add(assignee_email, "member")
    _add(syncing_user_email, "member")   # fallback: syncing user always has access

    return perms


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_jira_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _hash_issue(issue: dict) -> str:
    key     = issue.get("key", "")
    updated = (issue.get("fields") or {}).get("updated", "")
    return hashlib.sha256(f"{key}-{updated}".encode()).hexdigest()


# ---------------------------------------------------------------------------
# Connector
# ---------------------------------------------------------------------------

class JiraSyncConnector:
    """
    Fetches Jira issues via the Atlassian OAuth API gateway and yields Documents.

    Uses Bearer token auth (OAuth 2.0) — credentials come from jira_auth.py.

    Supports:
      - Full sync      : all visible issues (ORDER BY created ASC)
      - Incremental    : issues updated since a given datetime

    Usage:
        connector = JiraSyncConnector(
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

    _FIELDS = (
        "summary,description,status,priority,issuetype,"
        "assignee,reporter,labels,project,parent,"
        "created,updated,comment,attachment"
    )
    _PAGE_SIZE = 100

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
        self._username   = user_email.split("@")[0]  # e.g. "anurag" from anurag@fastcode.ai
        self._api_base   = _api_base(cloud_id)
        self._headers    = {
            "Authorization": f"Bearer {access_token}",
            "Accept":        "application/json",
        }

    # ------------------------------------------------------------------
    # Public sync methods
    # ------------------------------------------------------------------

    async def full_sync(self) -> AsyncIterator[Document]:
        """Yield a Document for every Jira issue visible to this user."""
        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for issue in self._paginate_search(client, "project is not EMPTY ORDER BY created ASC"):
                doc = await self._issue_to_document(client, issue)
                if doc:
                    yield doc

    async def incremental_sync(
        self, since_dt: datetime
    ) -> AsyncIterator[Tuple[Document, datetime]]:
        """
        Yield (Document, updated_at) for issues updated since since_dt.
        Caller should persist the latest updated_at as the new delta_token.
        """
        since_str = since_dt.strftime("%Y/%m/%d %H:%M")
        jql = f'updated >= "{since_str}" ORDER BY updated ASC'

        async with httpx.AsyncClient(headers=self._headers, timeout=60) as client:
            async for issue in self._paginate_search(client, jql):
                doc = await self._issue_to_document(client, issue)
                updated_at = _parse_jira_dt(
                    (issue.get("fields") or {}).get("updated")
                ) or datetime.utcnow()
                if doc:
                    yield doc, updated_at

    async def get_current_user(self) -> dict:
        """Return the /rest/api/3/myself response dict."""
        async with httpx.AsyncClient(headers=self._headers, timeout=30) as client:
            resp = await client.get(f"{self._api_base}/myself")
            resp.raise_for_status()
            return resp.json()

    # ------------------------------------------------------------------
    # Pagination
    # ------------------------------------------------------------------

    async def _paginate_search(
        self, client: httpx.AsyncClient, jql: str
    ) -> AsyncIterator[dict]:
        """
        POST /rest/api/3/search/jql — the current Jira Cloud search endpoint.
        Uses cursor-based pagination via nextPageToken.
        (GET /rest/api/3/search was removed — returns 410 Gone)
        """
        next_page_token: str | None = None

        while True:
            body: dict = {
                "jql":        jql,
                "fields":     self._FIELDS.split(","),
                "maxResults": self._PAGE_SIZE,
            }
            if next_page_token:
                body["nextPageToken"] = next_page_token

            resp = await client.post(
                f"{self._api_base}/search/jql",
                json=body,
            )
            if not resp.is_success:
                logger.error("Jira search error %s: %s", resp.status_code, resp.text)
            resp.raise_for_status()
            data = resp.json()

            issues = data.get("issues", [])
            if not issues:
                break

            for issue in issues:
                yield issue

            next_page_token = data.get("nextPageToken")
            if not next_page_token:
                break

            logger.debug("Jira search: fetched next page, token=%s", next_page_token)

    # ------------------------------------------------------------------
    # Document builder
    # ------------------------------------------------------------------

    async def _issue_to_document(
        self, client: httpx.AsyncClient, issue: dict
    ) -> Optional[Document]:
        fields = issue.get("fields") or {}
        key    = issue.get("key", "")
        if not key:
            return None

        summary      = fields.get("summary", key)
        project_obj  = fields.get("project") or {}
        project_key  = project_obj.get("key", "")
        project_name = project_obj.get("name", project_key)

        reporter_obj   = fields.get("reporter") or {}
        reporter_email = (reporter_obj.get("emailAddress") or "").strip().lower() or None
        reporter_name  = reporter_obj.get("displayName", "")
        reporter_id    = reporter_obj.get("accountId")

        # Build issue text (summary + description + comments)
        issue_text = _build_issue_text(issue)

        # Download attachments, extract text, save files to disk
        attachments      = fields.get("attachment") or []
        attachment_names = []
        for att in attachments:
            att_text, att_filename = await self._download_attachment(
                client, att, key, project_key
            )
            if att_text:
                issue_text += f"\n\nAttachment: {att_filename}\n{att_text}"
            if att_filename:
                attachment_names.append(att_filename)

        # Save combined issue text (+ attachments) as a .txt file:
        #   scripts/raw/jira/<username>/<project_key>/<ISSUE-KEY>.txt
        file_path = save_file(
            doc_id=key,
            source=f"jira/{self._username}/{project_key}",
            filename=f"{key}.txt",
            data=issue_text.encode("utf-8"),
        )
        logger.info(
            "Saved %s to disk (%d attachments): %s",
            key, len(attachment_names), file_path,
        )

        return Document(
            user_id=self._user_id,
            content_type=ContentType.JIRA_ISSUE,
            title=f"{key}: {summary}",
            raw_text="",  # text lives on disk — embed_service reads via file_path
            metadata=SourceMetadata(
                source=SourceType.JIRA,
                source_id=key,
                source_url=f"{self._site_url}/browse/{key}",
                author_id=reporter_id,
                author_email=reporter_email,
                author_name=reporter_name,
                container_id=project_key,
                container_name=project_name,
                breadcrumb=[project_name] if project_name else [],
                created_at=_parse_jira_dt(fields.get("created")),
                modified_at=_parse_jira_dt(fields.get("updated")),
                extra={
                    "issue_type":   (fields.get("issuetype") or {}).get("name"),
                    "status":       (fields.get("status")    or {}).get("name"),
                    "priority":     (fields.get("priority")  or {}).get("name"),
                    "labels":       fields.get("labels") or [],
                    "project_key":  project_key,
                    "cloud_id":     self._cloud_id,
                    "file_path":    file_path,
                    "attachments":  attachment_names,
                },
            ),
            permissions=_extract_permissions(issue, self._user_email),
            is_public=False,
            content_hash=_hash_issue(issue),
        )

    async def _download_attachment(
        self,
        client: httpx.AsyncClient,
        att: dict,
        issue_key: str,
        project_key: str,
    ) -> Tuple[str, str]:
        """
        Download one Jira attachment, save it to disk, extract its text.
        Returns (extracted_text, filename). Returns ("", filename) on failure.

        Saved at: jira/<username>/<project_key>/attachments/<ISSUE-KEY>/<filename>
        """
        filename  = att.get("filename", "unknown")
        mime_type = att.get("mimeType", "")
        url       = att.get("content", "")

        if not url:
            return "", filename

        try:
            resp = await client.get(url, timeout=120, follow_redirects=True)
            if resp.status_code != 200:
                logger.warning("Attachment download failed for %s (%s): HTTP %s", filename, issue_key, resp.status_code)
                return "", filename

            file_bytes = resp.content

            # Save raw attachment file to disk
            save_file(
                doc_id=f"{issue_key}-{filename}",
                source=f"jira/{self._username}/{project_key}/attachments/{issue_key}",
                filename=filename,
                data=file_bytes,
            )

            # Extract text content
            text = extract_text(file_bytes, mime_type, filename)
            if text:
                logger.info("Extracted %d chars from attachment %s (%s)", len(text), filename, issue_key)
            else:
                logger.debug("No text extracted from attachment %s (mime: %s)", filename, mime_type)

            return text, filename

        except Exception as exc:
            logger.warning("Failed to process attachment %s (%s): %s", filename, issue_key, exc)
            return "", filename

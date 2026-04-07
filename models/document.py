from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import uuid4

from pydantic import BaseModel, Field


class SourceType(str, Enum):
    GOOGLE_DRIVE = "google_drive"
    JIRA = "jira"
    CONFLUENCE = "confluence"
    ONEDRIVE = "onedrive"
    SLACK = "slack"
    MANUAL_UPLOAD = "manual_upload"


class ContentType(str, Enum):
    PDF = "pdf"
    IMAGE = "image"
    DOCUMENT = "document"          # .docx, .gdoc, Google Doc
    SPREADSHEET = "spreadsheet"
    PRESENTATION = "presentation"
    TEXT = "text"
    MARKDOWN = "markdown"
    JIRA_ISSUE = "jira_issue"
    CONFLUENCE_PAGE = "confluence_page"
    SLACK_MESSAGE = "slack_message"
    UNKNOWN = "unknown"


class Permission(BaseModel):
    """Represents a single ACL entry — who can access this document."""

    user_id: Optional[str] = None       # platform-specific user ID
    email: Optional[str] = None         # user email (preferred for cross-source matching)
    group_id: Optional[str] = None      # platform-specific group/role ID
    group_name: Optional[str] = None
    role: Optional[str] = None          # e.g. "reader", "writer", "owner", "member"


class SourceMetadata(BaseModel):
    """Source-specific metadata preserved from the origin system."""

    source: SourceType
    source_id: str                      # native ID in the source system (file ID, issue key, message ts)
    source_url: Optional[str] = None    # direct link back to the original

    # Authorship
    author_id: Optional[str] = None
    author_email: Optional[str] = None
    author_name: Optional[str] = None

    # Location within source (folder path, Jira project, Slack channel, etc.)
    container_id: Optional[str] = None      # folder ID, project key, channel ID
    container_name: Optional[str] = None    # human-readable name
    breadcrumb: List[str] = Field(default_factory=list)  # e.g. ["Engineering", "Docs", "API"]

    # Timestamps from the source system
    created_at: Optional[datetime] = None
    modified_at: Optional[datetime] = None

    # Extra source-specific fields (Jira status, Slack thread_ts, Drive mime_type, etc.)
    extra: Dict[str, Any] = Field(default_factory=dict)


class Document(BaseModel):
    """
    Common intermediate format for all ingested documents.
    Every connector produces Documents; the pipeline consumes them.
    """

    # Isolation keys — tenant_id for org mode, user_id for personal mode
    tenant_id: Optional[str] = None
    user_id:   Optional[str] = None

    # Internal identity
    doc_id: str = Field(default_factory=lambda: str(uuid4()))
    ingested_at: datetime = Field(default_factory=datetime.utcnow)

    # Content
    content_type: ContentType
    title: Optional[str] = None
    raw_text: str                        # extracted plain text — connectors are responsible for extraction
    raw_bytes: Optional[bytes] = None    # original binary (PDFs, images) — stored separately if large

    # Source provenance
    metadata: SourceMetadata

    # Access control — list of entities that can see this document
    permissions: List[Permission] = Field(default_factory=list)
    is_public: bool = False              # true if accessible to everyone in the org

    # Sync state
    content_hash: Optional[str] = None  # hash of raw_text, used to skip unchanged docs on re-sync
    is_deleted: bool = False            # soft-delete flag for incremental sync tombstones

    def has_access(self, user_email: str) -> bool:
        """Check whether a given user can access this document."""
        if self.is_public:
            return True
        return any(p.email == user_email for p in self.permissions)

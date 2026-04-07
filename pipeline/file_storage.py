from __future__ import annotations

import os
from pathlib import Path


# Default storage root — can be overridden via FILE_STORAGE_PATH env var
_DEFAULT_ROOT = Path(__file__).resolve().parent.parent / "storage"


def get_storage_root() -> Path:
    root = Path(os.environ.get("FILE_STORAGE_PATH", _DEFAULT_ROOT))
    root.mkdir(parents=True, exist_ok=True)
    return root


def save_file(doc_id: str, source: str, filename: str, data: bytes) -> str:
    """
    Save raw bytes to:  storage/<source>/<filename>

    For OneDrive, source already encodes the full folder path:
      onedrive/vishal/Legal/Contracts  →  storage/onedrive/vishal/Legal/Contracts/contract.pdf

    For manual uploads, source = manual_upload/<doc_id> to avoid collisions.

    Returns the absolute path as a string.
    """
    dest_dir = get_storage_root() / source
    dest_dir.mkdir(parents=True, exist_ok=True)

    dest = dest_dir / filename
    dest.write_bytes(data)
    return str(dest)


def read_file(file_path: str) -> bytes:
    """Read and return the bytes at the given stored path."""
    return Path(file_path).read_bytes()


def delete_file(file_path: str) -> None:
    """Delete a stored file. Silent if it doesn't exist."""
    path = Path(file_path)
    if path.exists():
        path.unlink()

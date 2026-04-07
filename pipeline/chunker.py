from __future__ import annotations

from typing import List


def chunk_text(text: str, chunk_size: int = 400, overlap: int = 50) -> List[str]:
    """
    Split text into overlapping chunks by word count.

    chunk_size=400 words ≈ ~500 tokens for typical English text.
    overlap=50 words ensures context continuity at chunk boundaries.

    Returns [] for empty/whitespace-only text.
    """
    if not text or not text.strip():
        return []

    words = text.split()

    # Short doc fits in one chunk
    if len(words) <= chunk_size:
        return [text.strip()]

    chunks: List[str] = []
    start = 0
    while start < len(words):
        end = min(start + chunk_size, len(words))
        chunk = " ".join(words[start:end]).strip()
        if chunk:
            chunks.append(chunk)
        if end == len(words):
            break
        start += chunk_size - overlap

    return chunks

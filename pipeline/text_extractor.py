from __future__ import annotations

import io
import logging
from typing import Optional

logger = logging.getLogger(__name__)


def extract_text(file_bytes: bytes, mime_type: str, filename: str = "") -> str:
    """
    Extract text as structured Markdown from file bytes.

    Preserves document structure (headings, tables, lists, slides)
    so the embedding model has richer context per chunk.

    Returns empty string if extraction fails or type is unsupported.
    """
    try:
        if mime_type == "application/pdf":
            return _extract_pdf(file_bytes)

        if mime_type in (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/msword",
        ):
            return _extract_docx(file_bytes)

        if mime_type in (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "application/vnd.ms-excel",
        ):
            return _extract_xlsx(file_bytes)

        if mime_type in (
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            "application/vnd.ms-powerpoint",
        ):
            return _extract_pptx(file_bytes)

        if mime_type.startswith("text/"):
            return file_bytes.decode("utf-8", errors="replace")

    except Exception as exc:
        logger.warning("Text extraction failed for %s (%s): %s", filename, mime_type, exc)

    return ""


# ---------------------------------------------------------------------------
# PDF → Markdown (preserve page structure)
# ---------------------------------------------------------------------------

def _extract_pdf(data: bytes) -> str:
    import pdfminer.high_level as pdfminer
    import pdfminer.layout as layout

    output = io.StringIO()
    pdfminer.extract_text_to_fp(
        io.BytesIO(data),
        output,
        laparams=layout.LAParams(line_margin=0.5),
    )
    raw = output.getvalue()

    # Split into pages and wrap each as a Markdown section
    pages = [p.strip() for p in raw.split("\x0c") if p.strip()]
    if not pages:
        return raw.strip()

    lines = []
    for i, page in enumerate(pages, 1):
        if len(pages) > 1:
            lines.append(f"## Page {i}")
        lines.append(page)
        lines.append("")

    return "\n".join(lines).strip()


# ---------------------------------------------------------------------------
# DOCX → Markdown (headings, paragraphs, tables, lists)
# ---------------------------------------------------------------------------

def _extract_docx(data: bytes) -> str:
    import docx
    from docx.oxml.ns import qn

    doc = docx.Document(io.BytesIO(data))
    lines = []

    # Map Word heading styles to Markdown heading levels
    _HEADING_MAP = {
        "heading 1": "#",
        "heading 2": "##",
        "heading 3": "###",
        "heading 4": "####",
        "heading 5": "#####",
        "heading 6": "######",
        "title": "#",
        "subtitle": "##",
    }

    # Iterate body elements in document order (paragraphs + tables interleaved)
    body = doc.element.body
    for child in body:
        tag = child.tag.split("}")[-1] if "}" in child.tag else child.tag

        if tag == "p":
            para = docx.text.paragraph.Paragraph(child, doc)
            text = para.text.strip()
            if not text:
                continue

            style = para.style.name.lower() if para.style else ""
            prefix = _HEADING_MAP.get(style)

            if prefix:
                lines.append(f"{prefix} {text}")
            elif style in ("list paragraph", "list bullet", "list number"):
                lines.append(f"- {text}")
            else:
                lines.append(text)

        elif tag == "tbl":
            table = docx.table.Table(child, doc)
            lines.append(_table_to_markdown(table))

    return "\n\n".join(lines).strip()


def _table_to_markdown(table) -> str:
    """Convert a python-docx Table object to a Markdown table string."""
    rows = []
    for i, row in enumerate(table.rows):
        cells = [cell.text.strip().replace("\n", " ") for cell in row.cells]
        rows.append("| " + " | ".join(cells) + " |")
        if i == 0:
            # Header separator
            rows.append("| " + " | ".join(["---"] * len(cells)) + " |")
    return "\n".join(rows)


# ---------------------------------------------------------------------------
# XLSX → Markdown (one section per sheet)
# ---------------------------------------------------------------------------

def _extract_xlsx(data: bytes) -> str:
    import openpyxl

    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    sections = []

    for sheet in wb.worksheets:
        lines = [f"## Sheet: {sheet.title}", ""]
        rows = list(sheet.iter_rows(values_only=True))

        if not rows:
            continue

        # First row as Markdown table header
        headers = [str(v) if v is not None else "" for v in rows[0]]
        lines.append("| " + " | ".join(headers) + " |")
        lines.append("| " + " | ".join(["---"] * len(headers)) + " |")

        for row in rows[1:]:
            cells = [str(v) if v is not None else "" for v in row]
            if any(c.strip() for c in cells):
                lines.append("| " + " | ".join(cells) + " |")

        sections.append("\n".join(lines))

    return "\n\n".join(sections).strip()


# ---------------------------------------------------------------------------
# PPTX → Markdown (one section per slide)
# ---------------------------------------------------------------------------

def _extract_pptx(data: bytes) -> str:
    from pptx import Presentation
    from pptx.util import Pt

    prs = Presentation(io.BytesIO(data))
    sections = []

    for i, slide in enumerate(prs.slides, 1):
        lines = []
        title_text = ""

        # Extract title shape first
        if slide.shapes.title and slide.shapes.title.text.strip():
            title_text = slide.shapes.title.text.strip()
            lines.append(f"## Slide {i}: {title_text}")
        else:
            lines.append(f"## Slide {i}")

        for shape in slide.shapes:
            if shape == slide.shapes.title:
                continue
            if not hasattr(shape, "text") or not shape.text.strip():
                continue

            text = shape.text.strip()
            # Treat shapes with large font as sub-headings
            try:
                if shape.text_frame.paragraphs[0].runs:
                    font_size = shape.text_frame.paragraphs[0].runs[0].font.size
                    if font_size and font_size >= Pt(20):
                        lines.append(f"### {text}")
                        continue
            except Exception:
                pass

            # Preserve bullet structure
            for para in shape.text_frame.paragraphs:
                para_text = para.text.strip()
                if not para_text:
                    continue
                level = para.level or 0
                indent = "  " * level
                lines.append(f"{indent}- {para_text}")

        if len(lines) > 1:
            sections.append("\n".join(lines))

    return "\n\n".join(sections).strip()

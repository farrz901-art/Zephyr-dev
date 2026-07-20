from __future__ import annotations

import hashlib
import html
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal, TypeAlias

from zephyr_core.contracts.v2.doctree_contracts import (
    DocTreeNodeV1,
    compute_doc_tree_sha256_v1,
    validate_doc_tree_v1,
)

DocTreeDerivedExportFormatV1: TypeAlias = Literal["html", "markdown", "text", "latex"]

_FORMAT_ORDER: Final[tuple[DocTreeDerivedExportFormatV1, ...]] = (
    "html",
    "markdown",
    "text",
    "latex",
)
_FORMAT_MEDIA_TYPES: Final[dict[DocTreeDerivedExportFormatV1, str]] = {
    "html": "text/html",
    "markdown": "text/markdown",
    "text": "text/plain",
    "latex": "application/x-latex",
}
_FORMAT_EXTENSIONS: Final[dict[DocTreeDerivedExportFormatV1, str]] = {
    "html": ".html",
    "markdown": ".md",
    "text": ".txt",
    "latex": ".tex",
}
_MARKDOWN_SPECIALS: Final[re.Pattern[str]] = re.compile(r"([\\`*_{}\[\]()#+.!|>~-])")
_LATEX_ESCAPES: Final[dict[str, str]] = {
    "\\": r"\textbackslash{}",
    "{": r"\{",
    "}": r"\}",
    "$": r"\$",
    "&": r"\&",
    "#": r"\#",
    "^": r"\textasciicircum{}",
    "_": r"\_",
    "%": r"\%",
    "~": r"\textasciitilde{}",
}


class DocTreeDerivedExportError(ValueError):
    """Raised when a DocTree cannot be safely projected as a derived export."""


@dataclass(frozen=True, slots=True)
class DocTreeDerivedExportLimitsV1:
    max_nodes: int = 100_000
    max_text_chars: int = 5_000_000
    max_output_bytes: int = 20_000_000


@dataclass(frozen=True, slots=True)
class DocTreeDerivedExportV1:
    export_format: DocTreeDerivedExportFormatV1
    media_type: str
    file_extension: str
    content: str
    content_sha256: str
    document_id: str
    document_tree_sha256: str
    source_ref: str
    rendered_node_ids: tuple[str, ...]


def supported_doc_tree_derived_export_formats_v1() -> tuple[DocTreeDerivedExportFormatV1, ...]:
    return _FORMAT_ORDER


def validate_doc_tree_derived_export_limits_v1(
    limits: DocTreeDerivedExportLimitsV1,
) -> DocTreeDerivedExportLimitsV1:
    for field_name in ("max_nodes", "max_text_chars", "max_output_bytes"):
        value = getattr(limits, field_name)
        if type(value) is not int or value <= 0:
            raise DocTreeDerivedExportError(f"{field_name} must be a positive integer")
    return limits


def render_doc_tree_derived_export_v1(
    payload: Mapping[str, object],
    *,
    export_format: DocTreeDerivedExportFormatV1,
    limits: DocTreeDerivedExportLimitsV1 | None = None,
) -> DocTreeDerivedExportV1:
    if export_format not in _FORMAT_ORDER:
        raise DocTreeDerivedExportError("derived export format is unsupported")
    effective_limits = validate_doc_tree_derived_export_limits_v1(
        limits or DocTreeDerivedExportLimitsV1()
    )
    try:
        tree = validate_doc_tree_v1(payload)
    except (TypeError, ValueError) as exc:
        raise DocTreeDerivedExportError("derived export requires a valid DocTreeV1") from exc
    if len(tree["nodes"]) > effective_limits.max_nodes:
        raise DocTreeDerivedExportError("DocTree node count exceeds the derived export cap")

    nodes_by_id = {node["node_id"]: node for node in tree["nodes"]}
    ordered_nodes = [nodes_by_id[node_id] for node_id in tree["reading_order"]]
    normalized_text_by_id = {
        node["node_id"]: _normalize_text(node["text"] or "") for node in ordered_nodes
    }
    if sum(len(text) for text in normalized_text_by_id.values()) > effective_limits.max_text_chars:
        raise DocTreeDerivedExportError("DocTree text exceeds the derived export cap")

    renderer = {
        "html": _render_html,
        "markdown": _render_markdown,
        "text": _render_text,
        "latex": _render_latex,
    }[export_format]
    content = renderer(ordered_nodes, normalized_text_by_id)
    if not content.endswith("\n"):
        content += "\n"
    encoded = content.encode("utf-8")
    if len(encoded) > effective_limits.max_output_bytes:
        raise DocTreeDerivedExportError("derived export exceeds the output byte cap")
    return DocTreeDerivedExportV1(
        export_format=export_format,
        media_type=_FORMAT_MEDIA_TYPES[export_format],
        file_extension=_FORMAT_EXTENSIONS[export_format],
        content=content,
        content_sha256=hashlib.sha256(encoded).hexdigest(),
        document_id=tree["document_id"],
        document_tree_sha256=compute_doc_tree_sha256_v1(tree),
        source_ref=tree["source_ref"],
        rendered_node_ids=tuple(tree["reading_order"]),
    )


def _normalize_text(value: str) -> str:
    normalized = value.replace("\r\n", "\n").replace("\r", "\n")
    if any(ord(char) < 32 and char not in {"\n", "\t"} for char in normalized):
        raise DocTreeDerivedExportError("DocTree text contains unsupported control characters")
    return normalized


def _html_text(value: str) -> str:
    return "<br>\n".join(html.escape(line, quote=True) for line in value.split("\n"))


def _render_html(
    nodes: Sequence[DocTreeNodeV1],
    text_by_id: Mapping[str, str],
) -> str:
    lines = [
        "<!doctype html>",
        '<html lang="en">',
        "<head>",
        '<meta charset="utf-8">',
        '<meta name="generator" content="Zephyr DocTree derived export">',
        "<title>Derived document</title>",
        "</head>",
        "<body>",
        '<main data-artifact-role="derived" data-canonical-output="false">',
    ]
    list_open = False
    for node in nodes:
        node_type = node["node_type"]
        text = _html_text(text_by_id[node["node_id"]])
        if node_type != "list_item" and list_open:
            lines.append("</ul>")
            list_open = False
        if node_type == "title":
            lines.append(f"<h1>{text}</h1>")
        elif node_type == "list_item":
            if not list_open:
                lines.append("<ul>")
                list_open = True
            lines.append(f"<li>{text}</li>")
        elif node_type == "page_break":
            lines.append('<hr data-node-type="page-break">')
        elif node_type == "table":
            lines.append(f'<p data-node-type="table">{text}</p>')
        elif node_type == "image":
            lines.append(f'<p data-node-type="image">{text}</p>')
        else:
            lines.append(f"<p>{text}</p>")
    if list_open:
        lines.append("</ul>")
    lines.extend(("</main>", "</body>", "</html>"))
    return "\n".join(lines) + "\n"


def _markdown_text(value: str) -> str:
    escaped = html.escape(value, quote=False)
    return "  \n".join(_MARKDOWN_SPECIALS.sub(r"\\\1", line) for line in escaped.split("\n"))


def _render_markdown(
    nodes: Sequence[DocTreeNodeV1],
    text_by_id: Mapping[str, str],
) -> str:
    blocks: list[str] = []
    for node in nodes:
        node_type = node["node_type"]
        text = _markdown_text(text_by_id[node["node_id"]])
        if node_type == "title":
            blocks.append(f"# {text}")
        elif node_type == "list_item":
            blocks.append(f"- {text}")
        elif node_type == "page_break":
            blocks.append("---")
        elif node_type == "table":
            blocks.append(f"**Table:** {text}")
        elif node_type == "image":
            blocks.append(f"**Image:** {text}")
        else:
            blocks.append(text)
    return "\n\n".join(blocks) + "\n"


def _render_text(
    nodes: Sequence[DocTreeNodeV1],
    text_by_id: Mapping[str, str],
) -> str:
    blocks: list[str] = []
    for node in nodes:
        node_type = node["node_type"]
        text = text_by_id[node["node_id"]]
        if node_type == "title":
            blocks.append(text)
        elif node_type == "list_item":
            blocks.append(f"- {text}")
        elif node_type == "page_break":
            blocks.append("--- PAGE BREAK ---")
        elif node_type == "table":
            blocks.append(f"TABLE: {text}")
        elif node_type == "image":
            blocks.append(f"IMAGE: {text}")
        else:
            blocks.append(text)
    return "\n\n".join(blocks) + "\n"


def _latex_text(value: str) -> str:
    return "".join(_LATEX_ESCAPES.get(char, char) for char in value).replace("\n", r"\\" + "\n")


def _render_latex(
    nodes: Sequence[DocTreeNodeV1],
    text_by_id: Mapping[str, str],
) -> str:
    lines = [
        r"\documentclass{article}",
        r"\usepackage[T1]{fontenc}",
        r"\begin{document}",
    ]
    list_open = False
    for node in nodes:
        node_type = node["node_type"]
        text = _latex_text(text_by_id[node["node_id"]])
        if node_type != "list_item" and list_open:
            lines.append(r"\end{itemize}")
            list_open = False
        if node_type == "title":
            lines.append(r"\section*{" + text + "}")
        elif node_type == "list_item":
            if not list_open:
                lines.append(r"\begin{itemize}")
                list_open = True
            lines.append(r"\item " + text)
        elif node_type == "page_break":
            lines.append(r"\newpage")
        elif node_type == "table":
            lines.append(r"\paragraph{Table} " + text)
        elif node_type == "image":
            lines.append(r"\paragraph{Image} " + text)
        else:
            lines.append(text + r"\par")
    if list_open:
        lines.append(r"\end{itemize}")
    lines.append(r"\end{document}")
    return "\n".join(lines) + "\n"


__all__ = [
    "DocTreeDerivedExportError",
    "DocTreeDerivedExportFormatV1",
    "DocTreeDerivedExportLimitsV1",
    "DocTreeDerivedExportV1",
    "render_doc_tree_derived_export_v1",
    "supported_doc_tree_derived_export_formats_v1",
    "validate_doc_tree_derived_export_limits_v1",
]

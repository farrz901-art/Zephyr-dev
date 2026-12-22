from __future__ import annotations

import hashlib
from copy import deepcopy
from html.parser import HTMLParser
from typing import cast

import pytest

from uns_stream.postprocess.derived_export import (
    DocTreeDerivedExportError,
    DocTreeDerivedExportFormatV1,
    DocTreeDerivedExportLimitsV1,
    render_doc_tree_derived_export_v1,
    supported_doc_tree_derived_export_formats_v1,
)
from uns_stream.postprocess.doctree import reconcile_doc_tree_v1
from zephyr_core.contracts.v2.doctree_contracts import DocTreeV1
from zephyr_core.contracts.v2.public_element_contracts import PublicElementV1

pytestmark = [pytest.mark.contract, pytest.mark.uns]

_SOURCE_REF = "source:p5-g10-fixture"
_SOURCE_SHA256 = "a" * 64


class _TagCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tags: list[str] = []
        self.attributes: list[tuple[str, str | None]] = []

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        self.tags.append(tag)
        self.attributes.extend(attrs)

    def handle_startendtag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        self.handle_starttag(tag, attrs)


def _elements(*, body: str | None = None) -> list[PublicElementV1]:
    return [
        {
            "schema_version": 1,
            "type": "Title",
            "element_id": "element-title",
            "text": "Derived title",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "NarrativeText",
            "element_id": "element-body",
            "text": body or "A deterministic paragraph.",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "ListItem",
            "element_id": "element-list",
            "text": "List item",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "Table",
            "element_id": "element-table",
            "text": "A | B",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "Image",
            "element_id": "element-image",
            "text": "Image caption",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "PageBreak",
            "element_id": "element-page-break",
            "text": "Page break",
            "metadata": {"page_number": 1},
        },
    ]


def _tree(*, body: str | None = None) -> DocTreeV1:
    return reconcile_doc_tree_v1(
        source_ref=_SOURCE_REF,
        source_sha256=_SOURCE_SHA256,
        public_elements=_elements(body=body),
        public_elements_artifact_ref="artifact:p5-g10-elements",
    ).tree


def test_selected_derived_export_formats_are_deterministic_and_doctree_bound() -> None:
    tree = _tree()

    assert supported_doc_tree_derived_export_formats_v1() == (
        "html",
        "markdown",
        "text",
        "latex",
    )
    for export_format in supported_doc_tree_derived_export_formats_v1():
        first = render_doc_tree_derived_export_v1(tree, export_format=export_format)
        second = render_doc_tree_derived_export_v1(tree, export_format=export_format)

        assert first == second
        assert first.document_id == tree["document_id"]
        assert first.source_ref == tree["source_ref"]
        assert first.rendered_node_ids == tuple(tree["reading_order"])
        assert first.content.endswith("\n")
        assert first.content_sha256 == hashlib.sha256(first.content.encode("utf-8")).hexdigest()
        assert "Derived title" in first.content
        assert "A deterministic paragraph" in first.content
        assert "List item" in first.content
        assert "A | B" in first.content or "A \\| B" in first.content
        assert "Image caption" in first.content
        assert "artifact:p5-g10-elements" not in first.content
        assert not any(ref["evidence_ref_id"] in first.content for ref in tree["evidence_refs"])


def test_html_and_markup_exports_neutralize_injection() -> None:
    dangerous = (
        '<script>alert("x")</script><img src=x onerror=steal()>'
        r"\input{private_key} # heading [link](file:///internal/path)"
    )
    tree = _tree(body=dangerous)

    html_export = render_doc_tree_derived_export_v1(tree, export_format="html")
    parser = _TagCollector()
    parser.feed(html_export.content)
    assert set(parser.tags) <= {
        "html",
        "head",
        "meta",
        "title",
        "body",
        "main",
        "h1",
        "p",
        "ul",
        "li",
        "hr",
    }
    assert "script" not in parser.tags
    assert "img" not in parser.tags
    assert all(not name.lower().startswith("on") for name, _value in parser.attributes)
    assert "<script>" not in html_export.content
    assert "&lt;script&gt;" in html_export.content

    markdown = render_doc_tree_derived_export_v1(tree, export_format="markdown").content
    assert "<script>" not in markdown
    assert "&lt;script&gt;" in markdown
    assert "[link](file:///internal/path)" not in markdown

    latex = render_doc_tree_derived_export_v1(tree, export_format="latex").content
    assert r"\input{private_key}" not in latex
    assert r"\textbackslash{}input\{private\_key\}" in latex


def test_renderer_rejects_invalid_tree_unknown_format_and_resource_overflow() -> None:
    tree = _tree()
    invalid_tree = deepcopy(tree)
    invalid_tree["reading_order"].pop()

    with pytest.raises(DocTreeDerivedExportError, match="valid DocTreeV1"):
        render_doc_tree_derived_export_v1(invalid_tree, export_format="text")
    with pytest.raises(DocTreeDerivedExportError, match="unsupported"):
        render_doc_tree_derived_export_v1(
            tree,
            export_format=cast("DocTreeDerivedExportFormatV1", "pdf"),
        )
    with pytest.raises(DocTreeDerivedExportError, match="node count"):
        render_doc_tree_derived_export_v1(
            tree,
            export_format="text",
            limits=DocTreeDerivedExportLimitsV1(max_nodes=1),
        )
    with pytest.raises(DocTreeDerivedExportError, match="text exceeds"):
        render_doc_tree_derived_export_v1(
            tree,
            export_format="text",
            limits=DocTreeDerivedExportLimitsV1(max_text_chars=1),
        )
    with pytest.raises(DocTreeDerivedExportError, match="output byte cap"):
        render_doc_tree_derived_export_v1(
            tree,
            export_format="html",
            limits=DocTreeDerivedExportLimitsV1(max_output_bytes=1),
        )


@pytest.mark.parametrize("field_name", ["max_nodes", "max_text_chars", "max_output_bytes"])
def test_renderer_rejects_invalid_limit_shapes(field_name: str) -> None:
    values = {
        "max_nodes": 10,
        "max_text_chars": 10,
        "max_output_bytes": 10,
    }
    values[field_name] = 0
    limits = DocTreeDerivedExportLimitsV1(**values)

    with pytest.raises(DocTreeDerivedExportError, match=field_name):
        render_doc_tree_derived_export_v1(_tree(), export_format="text", limits=limits)

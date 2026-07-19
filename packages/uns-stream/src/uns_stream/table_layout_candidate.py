"""Provider-neutral table and layout candidates for Kernel-P Phase5 P5-G04."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal, TypeGuard, cast

if TYPE_CHECKING:
    from uns_stream.mineru_candidate import MineruInvocationResult

TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION: Final[int] = 1
TABLE_LAYOUT_CANDIDATE_PHASE: Final[str] = "Kernel-P-Phase5-P5-G04"
MINERU_TABLE_LAYOUT_PROVIDER_ID: Final[str] = "mineru2.5-pro-local"

_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_PROVIDER_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_PROVIDER_CANDIDATE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9:._-]{0,127}$")
_SOURCE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^source:[a-z0-9][a-z0-9-]{0,63}$")
_ARTIFACT_REF_RE: Final[re.Pattern[str]] = re.compile(r"^artifact:[a-z0-9][a-z0-9-]{0,63}$")
_REGION_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g04-region-[0-9a-f]{24}$")
_TABLE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g04-table-[0-9a-f]{24}$")
_CELL_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g04-cell-[0-9a-f]{24}$")
_CANDIDATE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g04-candidate-[0-9a-f]{32}$")

RegionKind = Literal[
    "title",
    "text",
    "list",
    "table",
    "figure",
    "formula",
    "header",
    "footer",
    "unknown",
]
TableStructureStatus = Literal["text_only_unverified", "provider_structured_unverified"]

_REGION_KINDS: Final[frozenset[str]] = frozenset(
    {"title", "text", "list", "table", "figure", "formula", "header", "footer", "unknown"}
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "table_structure_truth_not_claimed",
    "reading_order_truth_not_claimed",
    "layout_quality_authority_not_claimed",
    "PublicElementV1_replacement_not_claimed",
    "DocTree_truth_not_claimed",
    "direct_public_output_not_claimed",
    "derived_HTML_Markdown_not_claimed",
)
_TOP_LEVEL_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "candidate_id",
        "candidate_kind",
        "truth_status",
        "visibility",
        "provider_id",
        "provider_candidate_ref",
        "provider_evidence_sha256",
        "source_ref",
        "artifact_ref",
        "page_indices",
        "element_ref_status",
        "layout_regions",
        "reading_order_candidates",
        "table_candidates",
        "counts",
        "caps_applied",
        "nonclaims",
    }
)


class TableLayoutCandidateValidationError(ValueError):
    """Raised when untrusted table or layout candidate evidence is invalid."""


@dataclass(frozen=True, slots=True)
class TableLayoutCandidateLimits:
    """Closed resource bounds applied before candidate payload construction."""

    max_pages: int = 8
    max_regions_per_page: int = 1024
    max_tables_per_page: int = 64
    max_cells_per_table: int = 4096
    max_rows_per_table: int = 512
    max_columns_per_table: int = 128
    max_cell_chars: int = 8192
    max_total_text_chars: int = 2_000_000


@dataclass(frozen=True, slots=True)
class ProviderLayoutBlockV1:
    """Bounded provider evidence used to derive one layout-region candidate."""

    block_index: int
    page_index: int
    block_kind: str
    text: str
    bbox: tuple[float, float, float, float] | None
    exact_content_status: str = "unverified_exact_content"


@dataclass(frozen=True, slots=True)
class ProviderTableCellV1:
    """Explicit provider cell evidence; Zephyr does not infer missing cells from text."""

    row_index: int
    column_index: int
    row_span: int
    column_span: int
    text: str


@dataclass(frozen=True, slots=True)
class ProviderStructuredTableV1:
    """Explicit provider structure bound to one table block."""

    provider_id: str
    provider_candidate_ref: str
    provider_evidence_sha256: str
    source_block_index: int
    cells: tuple[ProviderTableCellV1, ...]


def default_table_layout_candidate_limits_v1() -> TableLayoutCandidateLimits:
    return TableLayoutCandidateLimits()


def validate_table_layout_candidate_limits_v1(
    limits: TableLayoutCandidateLimits,
) -> TableLayoutCandidateLimits:
    """Validate caller-supplied resource bounds through the public contract."""

    return _validate_limits(limits)


def provider_layout_blocks_from_mineru_v1(
    invocation: MineruInvocationResult,
) -> tuple[ProviderLayoutBlockV1, ...]:
    """Adapt accepted G03 MinerU blocks without inventing table structure."""

    return tuple(
        ProviderLayoutBlockV1(
            block_index=block.block_index,
            page_index=block.page_index,
            block_kind=block.block_kind,
            text=block.text,
            bbox=block.bbox,
            exact_content_status=block.exact_content_status,
        )
        for block in invocation.blocks
    )


def build_mineru_table_layout_candidate_v1(
    *,
    invocation: MineruInvocationResult,
    provider_candidate_ref: str,
    source_ref: str,
    artifact_ref: str,
    limits: TableLayoutCandidateLimits | None = None,
) -> Mapping[str, object]:
    """Build G04 candidates from G03 evidence while preserving candidate-only semantics."""

    return build_table_layout_candidate_v1(
        provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
        provider_candidate_ref=provider_candidate_ref,
        provider_evidence_sha256=invocation.raw_output_sha256,
        source_ref=source_ref,
        artifact_ref=artifact_ref,
        blocks=provider_layout_blocks_from_mineru_v1(invocation),
        limits=limits,
    )


def build_table_layout_candidate_v1(
    *,
    provider_id: str,
    provider_candidate_ref: str,
    provider_evidence_sha256: str,
    source_ref: str,
    artifact_ref: str,
    blocks: Sequence[ProviderLayoutBlockV1],
    structured_tables: Sequence[ProviderStructuredTableV1] = (),
    limits: TableLayoutCandidateLimits | None = None,
) -> Mapping[str, object]:
    """Build deterministic provider-neutral layout, order, and table candidates."""

    effective_limits = _validate_limits(limits or default_table_layout_candidate_limits_v1())
    _validate_ref("provider_id", provider_id, _PROVIDER_ID_RE)
    _validate_ref("provider_candidate_ref", provider_candidate_ref, _PROVIDER_CANDIDATE_REF_RE)
    _validate_ref("provider_evidence_sha256", provider_evidence_sha256, _SHA256_RE)
    _validate_ref("source_ref", source_ref, _SOURCE_REF_RE)
    _validate_ref("artifact_ref", artifact_ref, _ARTIFACT_REF_RE)

    ordered_blocks = tuple(sorted(blocks, key=lambda block: block.block_index))
    block_by_index = _validate_blocks(ordered_blocks, limits=effective_limits)
    structures = _validate_structured_tables(
        structured_tables,
        provider_id=provider_id,
        provider_candidate_ref=provider_candidate_ref,
        provider_evidence_sha256=provider_evidence_sha256,
        block_by_index=block_by_index,
        limits=effective_limits,
    )

    regions: list[dict[str, object]] = []
    region_by_block: dict[int, dict[str, object]] = {}
    total_text_chars = 0
    for block in ordered_blocks:
        total_text_chars += len(block.text)
        region_kind = _normalize_region_kind(block.block_kind)
        source_block_ref = (
            f"provider-block:{_sha256_json([provider_candidate_ref, block.block_index])[:24]}"
        )
        identity = {
            "provider_candidate_ref": provider_candidate_ref,
            "source_block_ref": source_block_ref,
            "page_index": block.page_index,
            "block_kind": block.block_kind,
            "bbox": list(block.bbox) if block.bbox is not None else None,
            "text_sha256": _sha256_text(block.text),
        }
        region: dict[str, object] = {
            "region_id": f"p5g04-region-{_sha256_json(identity)[:24]}",
            "page_index": block.page_index,
            "page_ref": f"page:{block.page_index}",
            "region_kind": region_kind,
            "provider_block_kind": block.block_kind,
            "source_block_ref": source_block_ref,
            "element_refs": [],
            "bbox": list(block.bbox) if block.bbox is not None else None,
            "reading_order_rank": 0,
            "text": block.text,
            "text_sha256": _sha256_text(block.text),
            "exact_content_status": block.exact_content_status,
            "quality_status": "provider_layout_unverified",
        }
        regions.append(region)
        region_by_block[block.block_index] = region

    regions_by_page: dict[int, list[dict[str, object]]] = defaultdict(list)
    for region in regions:
        regions_by_page[cast("int", region["page_index"])].append(region)
    reading_orders: list[dict[str, object]] = []
    for page_index in sorted(regions_by_page):
        page_regions = regions_by_page[page_index]
        for rank, region in enumerate(page_regions):
            region["reading_order_rank"] = rank
        reading_orders.append(
            {
                "page_index": page_index,
                "page_ref": f"page:{page_index}",
                "region_refs": [region["region_id"] for region in page_regions],
                "order_status": "provider_block_order_unverified",
            }
        )

    tables: list[dict[str, object]] = []
    tables_per_page: dict[int, int] = defaultdict(int)
    for block in ordered_blocks:
        region = region_by_block[block.block_index]
        if region["region_kind"] != "table":
            continue
        tables_per_page[block.page_index] += 1
        if tables_per_page[block.page_index] > effective_limits.max_tables_per_page:
            raise TableLayoutCandidateValidationError("table count exceeds max_tables_per_page")
        structure = structures.get(block.block_index)
        cells: list[dict[str, object]] = []
        structure_status: TableStructureStatus = "text_only_unverified"
        candidate_text: str | None = block.text
        if structure is not None:
            structure_status = "provider_structured_unverified"
            candidate_text = None
            ordered_cells = sorted(
                structure.cells,
                key=lambda cell: (
                    cell.row_index,
                    cell.column_index,
                    cell.row_span,
                    cell.column_span,
                    _sha256_text(cell.text),
                ),
            )
            for cell in ordered_cells:
                total_text_chars += len(cell.text)
                cell_identity = {
                    "provider_candidate_ref": provider_candidate_ref,
                    "source_region_ref": region["region_id"],
                    "row_index": cell.row_index,
                    "column_index": cell.column_index,
                    "row_span": cell.row_span,
                    "column_span": cell.column_span,
                    "text_sha256": _sha256_text(cell.text),
                }
                cells.append(
                    {
                        "cell_id": f"p5g04-cell-{_sha256_json(cell_identity)[:24]}",
                        "row_index": cell.row_index,
                        "column_index": cell.column_index,
                        "row_span": cell.row_span,
                        "column_span": cell.column_span,
                        "text": cell.text,
                        "text_sha256": _sha256_text(cell.text),
                        "risk_flags": _text_risk_flags(cell.text),
                    }
                )
        table_identity = {
            "provider_candidate_ref": provider_candidate_ref,
            "source_region_ref": region["region_id"],
            "structure_status": structure_status,
            "candidate_text_sha256": (
                _sha256_text(candidate_text) if candidate_text is not None else None
            ),
            "cells_sha256": _sha256_json(cells),
        }
        risk_source = (
            candidate_text
            if candidate_text is not None
            else "\n".join(cast("str", cell["text"]) for cell in cells)
        )
        tables.append(
            {
                "table_id": f"p5g04-table-{_sha256_json(table_identity)[:24]}",
                "page_index": block.page_index,
                "page_ref": f"page:{block.page_index}",
                "source_region_ref": region["region_id"],
                "element_refs": [],
                "bbox": list(block.bbox) if block.bbox is not None else None,
                "structure_status": structure_status,
                "quality_status": "not_benchmarked",
                "candidate_text": candidate_text,
                "candidate_text_sha256": (
                    _sha256_text(candidate_text) if candidate_text is not None else None
                ),
                "cells": cells,
                "risk_flags": _text_risk_flags(risk_source),
            }
        )

    if total_text_chars > effective_limits.max_total_text_chars:
        raise TableLayoutCandidateValidationError("candidate text exceeds max_total_text_chars")
    page_indices = sorted(regions_by_page)
    structured_count = sum(
        table["structure_status"] == "provider_structured_unverified" for table in tables
    )
    body: dict[str, object] = {
        "schema_version": TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION,
        "phase": TABLE_LAYOUT_CANDIDATE_PHASE,
        "candidate_kind": "provider_table_layout_candidates",
        "truth_status": "candidate_not_truth",
        "visibility": "evidence",
        "provider_id": provider_id,
        "provider_candidate_ref": provider_candidate_ref,
        "provider_evidence_sha256": provider_evidence_sha256,
        "source_ref": source_ref,
        "artifact_ref": artifact_ref,
        "page_indices": page_indices,
        "element_ref_status": "not_available",
        "layout_regions": regions,
        "reading_order_candidates": reading_orders,
        "table_candidates": tables,
        "counts": {
            "page_count": len(page_indices),
            "region_count": len(regions),
            "table_count": len(tables),
            "structured_table_count": structured_count,
            "text_only_table_count": len(tables) - structured_count,
            "cell_count": sum(len(cast("list[object]", table["cells"])) for table in tables),
            "total_text_chars": total_text_chars,
        },
        "caps_applied": _limits_payload(effective_limits),
        "nonclaims": list(_NONCLAIMS),
    }
    payload = {"candidate_id": f"p5g04-candidate-{_sha256_json(body)[:32]}", **body}
    return validate_table_layout_candidate_v1(payload)


def validate_table_layout_candidate_v1(payload: Mapping[str, object]) -> Mapping[str, object]:
    """Validate the closed G04 candidate payload and all cross-references."""

    if not _is_exact_json_object(payload) or frozenset(payload) != _TOP_LEVEL_FIELDS:
        raise TableLayoutCandidateValidationError("table/layout candidate fields are invalid")
    _require_equal(payload, "schema_version", TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION)
    _require_equal(payload, "phase", TABLE_LAYOUT_CANDIDATE_PHASE)
    _require_equal(payload, "candidate_kind", "provider_table_layout_candidates")
    _require_equal(payload, "truth_status", "candidate_not_truth")
    _require_equal(payload, "visibility", "evidence")
    _validate_ref("candidate_id", payload.get("candidate_id"), _CANDIDATE_ID_RE)
    _validate_ref("provider_id", payload.get("provider_id"), _PROVIDER_ID_RE)
    provider_candidate_ref = _validated_ref_value(
        "provider_candidate_ref",
        payload.get("provider_candidate_ref"),
        _PROVIDER_CANDIDATE_REF_RE,
    )
    _validate_ref("provider_evidence_sha256", payload.get("provider_evidence_sha256"), _SHA256_RE)
    _validate_ref("source_ref", payload.get("source_ref"), _SOURCE_REF_RE)
    _validate_ref("artifact_ref", payload.get("artifact_ref"), _ARTIFACT_REF_RE)
    nonclaims = _require_list("nonclaims", payload.get("nonclaims"))
    if nonclaims != list(_NONCLAIMS):
        raise TableLayoutCandidateValidationError("table/layout nonclaims are invalid")

    limits = _limits_from_payload(_require_mapping("caps_applied", payload.get("caps_applied")))
    pages = _require_list("page_indices", payload.get("page_indices"))
    if any(type(page) is not int or page < 0 for page in pages):
        raise TableLayoutCandidateValidationError("page_indices are invalid")
    typed_pages = cast("list[int]", pages)
    if typed_pages != sorted(set(typed_pages)) or len(typed_pages) > limits.max_pages:
        raise TableLayoutCandidateValidationError("page_indices are invalid")

    regions = _require_list("layout_regions", payload.get("layout_regions"))
    region_by_id: dict[str, Mapping[str, object]] = {}
    source_block_refs: set[str] = set()
    regions_by_page: dict[int, list[str]] = defaultdict(list)
    total_text_chars = 0
    for value in regions:
        region = _require_mapping("layout_region", value)
        if frozenset(region) != frozenset(
            {
                "region_id",
                "page_index",
                "page_ref",
                "region_kind",
                "provider_block_kind",
                "source_block_ref",
                "element_refs",
                "bbox",
                "reading_order_rank",
                "text",
                "text_sha256",
                "exact_content_status",
                "quality_status",
            }
        ):
            raise TableLayoutCandidateValidationError("layout region fields are invalid")
        region_id = _validated_ref_value("region_id", region.get("region_id"), _REGION_ID_RE)
        if region_id in region_by_id:
            raise TableLayoutCandidateValidationError("layout region ids are duplicated")
        page_index = _require_nonnegative_int("layout_region.page_index", region.get("page_index"))
        if page_index not in typed_pages or region.get("page_ref") != f"page:{page_index}":
            raise TableLayoutCandidateValidationError("layout region page binding is invalid")
        kind = region.get("region_kind")
        if kind not in _REGION_KINDS:
            raise TableLayoutCandidateValidationError("layout region kind is invalid")
        provider_kind = region.get("provider_block_kind")
        if not isinstance(provider_kind, str) or not re.fullmatch(
            r"[a-z][a-z0-9_]{0,63}", provider_kind
        ):
            raise TableLayoutCandidateValidationError("provider block kind is invalid")
        source_block_ref = region.get("source_block_ref")
        if not isinstance(source_block_ref, str) or not re.fullmatch(
            r"provider-block:[0-9a-f]{24}", source_block_ref
        ):
            raise TableLayoutCandidateValidationError("source block ref is invalid")
        if source_block_ref in source_block_refs:
            raise TableLayoutCandidateValidationError("source block refs are duplicated")
        source_block_refs.add(source_block_ref)
        _validate_element_ref_list(region.get("element_refs"))
        _validate_bbox(region.get("bbox"))
        _require_nonnegative_int(
            "layout_region.reading_order_rank",
            region.get("reading_order_rank"),
        )
        text = region.get("text")
        if not isinstance(text, str) or region.get("text_sha256") != _sha256_text(text):
            raise TableLayoutCandidateValidationError("layout region text hash is invalid")
        total_text_chars += len(text)
        if region.get("exact_content_status") != "unverified_exact_content":
            raise TableLayoutCandidateValidationError("layout exact-content status is invalid")
        if region.get("quality_status") != "provider_layout_unverified":
            raise TableLayoutCandidateValidationError("layout quality status is invalid")
        region_identity = {
            "provider_candidate_ref": provider_candidate_ref,
            "source_block_ref": source_block_ref,
            "page_index": page_index,
            "block_kind": provider_kind,
            "bbox": region.get("bbox"),
            "text_sha256": region.get("text_sha256"),
        }
        if region_id != f"p5g04-region-{_sha256_json(region_identity)[:24]}":
            raise TableLayoutCandidateValidationError("layout region identity is invalid")
        region_by_id[region_id] = region
        regions_by_page[page_index].append(region_id)

    if any(
        len(page_regions) > limits.max_regions_per_page for page_regions in regions_by_page.values()
    ):
        raise TableLayoutCandidateValidationError("region count exceeds max_regions_per_page")
    if sorted(regions_by_page) != typed_pages:
        raise TableLayoutCandidateValidationError("page_indices do not match layout regions")

    orders = _require_list("reading_order_candidates", payload.get("reading_order_candidates"))
    if len(orders) != len(typed_pages):
        raise TableLayoutCandidateValidationError("reading order page coverage is invalid")
    for expected_page, value in zip(typed_pages, orders, strict=True):
        order = _require_mapping("reading_order_candidate", value)
        if frozenset(order) != frozenset({"page_index", "page_ref", "region_refs", "order_status"}):
            raise TableLayoutCandidateValidationError("reading order fields are invalid")
        refs = _require_list("reading_order.region_refs", order.get("region_refs"))
        if (
            not _strict_json_equal(order.get("page_index"), expected_page)
            or order.get("page_ref") != f"page:{expected_page}"
            or order.get("order_status") != "provider_block_order_unverified"
            or refs != regions_by_page[expected_page]
            or len(refs) != len(set(cast("list[str]", refs)))
        ):
            raise TableLayoutCandidateValidationError("reading order binding is invalid")
        for rank, region_ref in enumerate(cast("list[str]", refs)):
            ordered_region = region_by_id.get(region_ref)
            if ordered_region is None or ordered_region.get("reading_order_rank") != rank:
                raise TableLayoutCandidateValidationError("reading order rank is invalid")

    tables = _require_list("table_candidates", payload.get("table_candidates"))
    tables_per_page: dict[int, int] = defaultdict(int)
    structured_count = 0
    text_only_count = 0
    cell_count = 0
    for value in tables:
        table = _require_mapping("table_candidate", value)
        _validate_table_candidate(
            table,
            provider_candidate_ref=provider_candidate_ref,
            region_by_id=region_by_id,
            limits=limits,
        )
        page_index = cast("int", table["page_index"])
        tables_per_page[page_index] += 1
        cells = cast("list[object]", table["cells"])
        cell_count += len(cells)
        if table["structure_status"] == "provider_structured_unverified":
            structured_count += 1
            total_text_chars += sum(
                len(cast("str", _require_mapping("table_cell", cell)["text"])) for cell in cells
            )
        else:
            text_only_count += 1
    if any(count > limits.max_tables_per_page for count in tables_per_page.values()):
        raise TableLayoutCandidateValidationError("table count exceeds max_tables_per_page")
    table_region_ids = {
        region_id for region_id, region in region_by_id.items() if region["region_kind"] == "table"
    }
    table_source_refs: set[str] = set()
    for value in tables:
        table = _require_mapping("table", value)
        table_source_refs.add(cast("str", table["source_region_ref"]))
    if table_source_refs != table_region_ids or len(tables) != len(table_source_refs):
        raise TableLayoutCandidateValidationError("table candidates do not cover table regions")
    if total_text_chars > limits.max_total_text_chars:
        raise TableLayoutCandidateValidationError("candidate text exceeds max_total_text_chars")

    counts = _require_mapping("counts", payload.get("counts"))
    expected_counts = {
        "page_count": len(typed_pages),
        "region_count": len(regions),
        "table_count": len(tables),
        "structured_table_count": structured_count,
        "text_only_table_count": text_only_count,
        "cell_count": cell_count,
        "total_text_chars": total_text_chars,
    }
    if not _strict_json_equal(counts, expected_counts):
        raise TableLayoutCandidateValidationError("table/layout counts are invalid")
    element_status = payload.get("element_ref_status")
    if element_status != "not_available":
        raise TableLayoutCandidateValidationError("element ref status is invalid")

    body = {key: value for key, value in payload.items() if key != "candidate_id"}
    expected_id = f"p5g04-candidate-{_sha256_json(body)[:32]}"
    if payload.get("candidate_id") != expected_id:
        raise TableLayoutCandidateValidationError("table/layout candidate identity is invalid")
    return payload


def table_layout_candidate_provider_matrix_v1() -> tuple[Mapping[str, object], ...]:
    """Describe actual G04 adapter maturity without promoting dependency-gated providers."""

    return (
        {
            "provider_id": MINERU_TABLE_LAYOUT_PROVIDER_ID,
            "status": "selected_candidate_adapter",
            "structure_scope": "layout_and_table_text_with_explicit_cells_only",
        },
        {
            "provider_id": "pp-structurev3-local",
            "status": "dependency_gated_not_configured",
            "structure_scope": "not_behavior_proven_in_g04",
        },
        {
            "provider_id": "docling-local",
            "status": "dependency_gated_not_configured",
            "structure_scope": "not_behavior_proven_in_g04",
        },
    )


def _validate_blocks(
    blocks: Sequence[ProviderLayoutBlockV1],
    *,
    limits: TableLayoutCandidateLimits,
) -> dict[int, ProviderLayoutBlockV1]:
    block_by_index: dict[int, ProviderLayoutBlockV1] = {}
    regions_per_page: dict[int, int] = defaultdict(int)
    pages: set[int] = set()
    total_chars = 0
    for block in blocks:
        if type(block.block_index) is not int or block.block_index < 0:
            raise TableLayoutCandidateValidationError("provider block index is invalid")
        if block.block_index in block_by_index:
            raise TableLayoutCandidateValidationError("provider block indexes are duplicated")
        if type(block.page_index) is not int or block.page_index < 0:
            raise TableLayoutCandidateValidationError("provider block page index is invalid")
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", block.block_kind):
            raise TableLayoutCandidateValidationError("provider block kind is invalid")
        if block.exact_content_status != "unverified_exact_content":
            raise TableLayoutCandidateValidationError("provider exact-content status is invalid")
        _validate_bbox(block.bbox)
        regions_per_page[block.page_index] += 1
        if regions_per_page[block.page_index] > limits.max_regions_per_page:
            raise TableLayoutCandidateValidationError("region count exceeds max_regions_per_page")
        pages.add(block.page_index)
        if len(pages) > limits.max_pages:
            raise TableLayoutCandidateValidationError("page count exceeds max_pages")
        total_chars += len(block.text)
        if total_chars > limits.max_total_text_chars:
            raise TableLayoutCandidateValidationError("provider text exceeds max_total_text_chars")
        block_by_index[block.block_index] = block
    return block_by_index


def _validate_structured_tables(
    tables: Sequence[ProviderStructuredTableV1],
    *,
    provider_id: str,
    provider_candidate_ref: str,
    provider_evidence_sha256: str,
    block_by_index: Mapping[int, ProviderLayoutBlockV1],
    limits: TableLayoutCandidateLimits,
) -> dict[int, ProviderStructuredTableV1]:
    result: dict[int, ProviderStructuredTableV1] = {}
    for table in tables:
        if (
            table.provider_id != provider_id
            or table.provider_candidate_ref != provider_candidate_ref
            or table.provider_evidence_sha256 != provider_evidence_sha256
        ):
            raise TableLayoutCandidateValidationError(
                "structured table provider evidence binding is invalid"
            )
        block = block_by_index.get(table.source_block_index)
        if block is None or _normalize_region_kind(block.block_kind) != "table":
            raise TableLayoutCandidateValidationError(
                "structured table must reference an existing table block"
            )
        if table.source_block_index in result:
            raise TableLayoutCandidateValidationError("structured table block refs are duplicated")
        if not table.cells or len(table.cells) > limits.max_cells_per_table:
            raise TableLayoutCandidateValidationError("structured table cell count is invalid")
        occupied: set[tuple[int, int]] = set()
        for cell in table.cells:
            if (
                type(cell.row_index) is not int
                or type(cell.column_index) is not int
                or type(cell.row_span) is not int
                or type(cell.column_span) is not int
                or cell.row_index < 0
                or cell.column_index < 0
                or cell.row_span < 1
                or cell.column_span < 1
                or cell.row_index + cell.row_span > limits.max_rows_per_table
                or cell.column_index + cell.column_span > limits.max_columns_per_table
                or len(cell.text) > limits.max_cell_chars
            ):
                raise TableLayoutCandidateValidationError("structured table cell is invalid")
            coordinates = {
                (row, column)
                for row in range(cell.row_index, cell.row_index + cell.row_span)
                for column in range(cell.column_index, cell.column_index + cell.column_span)
            }
            if occupied.intersection(coordinates):
                raise TableLayoutCandidateValidationError("structured table cells overlap")
            occupied.update(coordinates)
        result[table.source_block_index] = table
    return result


def _validate_table_candidate(
    table: Mapping[str, object],
    *,
    provider_candidate_ref: str,
    region_by_id: Mapping[str, Mapping[str, object]],
    limits: TableLayoutCandidateLimits,
) -> None:
    if frozenset(table) != frozenset(
        {
            "table_id",
            "page_index",
            "page_ref",
            "source_region_ref",
            "element_refs",
            "bbox",
            "structure_status",
            "quality_status",
            "candidate_text",
            "candidate_text_sha256",
            "cells",
            "risk_flags",
        }
    ):
        raise TableLayoutCandidateValidationError("table candidate fields are invalid")
    table_id = _validated_ref_value("table_id", table.get("table_id"), _TABLE_ID_RE)
    page_index = _require_nonnegative_int("table.page_index", table.get("page_index"))
    if table.get("page_ref") != f"page:{page_index}":
        raise TableLayoutCandidateValidationError("table page binding is invalid")
    source_region_ref = table.get("source_region_ref")
    region = region_by_id.get(cast("str", source_region_ref))
    if (
        region is None
        or region.get("region_kind") != "table"
        or region.get("page_index") != page_index
        or table.get("bbox") != region.get("bbox")
        or table.get("element_refs") != region.get("element_refs")
    ):
        raise TableLayoutCandidateValidationError("table source region binding is invalid")
    _validate_element_ref_list(table.get("element_refs"))
    _validate_bbox(table.get("bbox"))
    if table.get("quality_status") != "not_benchmarked":
        raise TableLayoutCandidateValidationError("table quality status is invalid")
    status = table.get("structure_status")
    cells = _require_list("table.cells", table.get("cells"))
    candidate_text = table.get("candidate_text")
    if status == "text_only_unverified":
        if not isinstance(candidate_text, str) or cells:
            raise TableLayoutCandidateValidationError("text-only table candidate is invalid")
        if table.get("candidate_text_sha256") != _sha256_text(candidate_text):
            raise TableLayoutCandidateValidationError("table candidate text hash is invalid")
        risk_source = candidate_text
    elif status == "provider_structured_unverified":
        if candidate_text is not None or table.get("candidate_text_sha256") is not None:
            raise TableLayoutCandidateValidationError("structured table candidate text is invalid")
        if not cells or len(cells) > limits.max_cells_per_table:
            raise TableLayoutCandidateValidationError("structured table cells are invalid")
        occupied: set[tuple[int, int]] = set()
        cell_ids: set[str] = set()
        cell_texts: list[str] = []
        cell_order_keys: list[tuple[int, int, int, int, str]] = []
        for value in cells:
            cell = _require_mapping("table_cell", value)
            if frozenset(cell) != frozenset(
                {
                    "cell_id",
                    "row_index",
                    "column_index",
                    "row_span",
                    "column_span",
                    "text",
                    "text_sha256",
                    "risk_flags",
                }
            ):
                raise TableLayoutCandidateValidationError("table cell fields are invalid")
            cell_id = _validated_ref_value("cell_id", cell.get("cell_id"), _CELL_ID_RE)
            if cell_id in cell_ids:
                raise TableLayoutCandidateValidationError("table cell ids are duplicated")
            cell_ids.add(cell_id)
            row_index = _require_nonnegative_int("cell.row_index", cell.get("row_index"))
            column_index = _require_nonnegative_int("cell.column_index", cell.get("column_index"))
            row_span = _require_positive_int("cell.row_span", cell.get("row_span"))
            column_span = _require_positive_int("cell.column_span", cell.get("column_span"))
            if (
                row_index + row_span > limits.max_rows_per_table
                or column_index + column_span > limits.max_columns_per_table
            ):
                raise TableLayoutCandidateValidationError("table cell bounds are invalid")
            coordinates = {
                (row, column)
                for row in range(row_index, row_index + row_span)
                for column in range(column_index, column_index + column_span)
            }
            if occupied.intersection(coordinates):
                raise TableLayoutCandidateValidationError("table cells overlap")
            occupied.update(coordinates)
            text = cell.get("text")
            if (
                not isinstance(text, str)
                or len(text) > limits.max_cell_chars
                or cell.get("text_sha256") != _sha256_text(text)
                or not _strict_json_equal(cell.get("risk_flags"), _text_risk_flags(text))
            ):
                raise TableLayoutCandidateValidationError("table cell text evidence is invalid")
            text_sha256 = cast("str", cell["text_sha256"])
            cell_identity = {
                "provider_candidate_ref": provider_candidate_ref,
                "source_region_ref": source_region_ref,
                "row_index": row_index,
                "column_index": column_index,
                "row_span": row_span,
                "column_span": column_span,
                "text_sha256": text_sha256,
            }
            if cell_id != f"p5g04-cell-{_sha256_json(cell_identity)[:24]}":
                raise TableLayoutCandidateValidationError("table cell identity is invalid")
            cell_order_keys.append((row_index, column_index, row_span, column_span, text_sha256))
            cell_texts.append(text)
        if cell_order_keys != sorted(cell_order_keys):
            raise TableLayoutCandidateValidationError("table cells are not canonically ordered")
        risk_source = "\n".join(cell_texts)
    else:
        raise TableLayoutCandidateValidationError("table structure status is invalid")
    if not _strict_json_equal(table.get("risk_flags"), _text_risk_flags(risk_source)):
        raise TableLayoutCandidateValidationError("table risk flags are invalid")
    table_identity = {
        "provider_candidate_ref": provider_candidate_ref,
        "source_region_ref": source_region_ref,
        "structure_status": status,
        "candidate_text_sha256": table.get("candidate_text_sha256"),
        "cells_sha256": _sha256_json(cells),
    }
    if table_id != f"p5g04-table-{_sha256_json(table_identity)[:24]}":
        raise TableLayoutCandidateValidationError("table candidate identity is invalid")


def _validate_limits(limits: TableLayoutCandidateLimits) -> TableLayoutCandidateLimits:
    fields = (
        ("max_pages", limits.max_pages, 1, 64),
        ("max_regions_per_page", limits.max_regions_per_page, 1, 20_000),
        ("max_tables_per_page", limits.max_tables_per_page, 1, 1024),
        ("max_cells_per_table", limits.max_cells_per_table, 1, 50_000),
        ("max_rows_per_table", limits.max_rows_per_table, 1, 10_000),
        ("max_columns_per_table", limits.max_columns_per_table, 1, 1024),
        ("max_cell_chars", limits.max_cell_chars, 1, 1_000_000),
        ("max_total_text_chars", limits.max_total_text_chars, 1, 8_000_000),
    )
    for field, value, minimum, maximum in fields:
        if type(value) is not int or not minimum <= value <= maximum:
            raise TableLayoutCandidateValidationError(f"{field} is outside the accepted bound")
    return limits


def _limits_payload(limits: TableLayoutCandidateLimits) -> dict[str, int]:
    return {
        "max_pages": limits.max_pages,
        "max_regions_per_page": limits.max_regions_per_page,
        "max_tables_per_page": limits.max_tables_per_page,
        "max_cells_per_table": limits.max_cells_per_table,
        "max_rows_per_table": limits.max_rows_per_table,
        "max_columns_per_table": limits.max_columns_per_table,
        "max_cell_chars": limits.max_cell_chars,
        "max_total_text_chars": limits.max_total_text_chars,
    }


def _limits_from_payload(payload: Mapping[str, object]) -> TableLayoutCandidateLimits:
    expected_fields = frozenset(_limits_payload(default_table_layout_candidate_limits_v1()))
    if frozenset(payload) != expected_fields:
        raise TableLayoutCandidateValidationError("candidate caps are invalid")
    limits = TableLayoutCandidateLimits(
        max_pages=_require_positive_int("max_pages", payload.get("max_pages")),
        max_regions_per_page=_require_positive_int(
            "max_regions_per_page", payload.get("max_regions_per_page")
        ),
        max_tables_per_page=_require_positive_int(
            "max_tables_per_page", payload.get("max_tables_per_page")
        ),
        max_cells_per_table=_require_positive_int(
            "max_cells_per_table", payload.get("max_cells_per_table")
        ),
        max_rows_per_table=_require_positive_int(
            "max_rows_per_table", payload.get("max_rows_per_table")
        ),
        max_columns_per_table=_require_positive_int(
            "max_columns_per_table", payload.get("max_columns_per_table")
        ),
        max_cell_chars=_require_positive_int("max_cell_chars", payload.get("max_cell_chars")),
        max_total_text_chars=_require_positive_int(
            "max_total_text_chars", payload.get("max_total_text_chars")
        ),
    )
    return _validate_limits(limits)


def _normalize_region_kind(value: str) -> RegionKind:
    if value in {"title", "heading"}:
        return "title"
    if value in {"text", "paragraph", "plain_text", "caption"}:
        return "text"
    if value in {"list", "list_item"}:
        return "list"
    if value in {"table", "table_body"}:
        return "table"
    if value in {"image", "figure"}:
        return "figure"
    if value in {"formula", "equation", "interline_equation", "inline_equation"}:
        return "formula"
    if value in {"header", "page_header"}:
        return "header"
    if value in {"footer", "page_footer"}:
        return "footer"
    return "unknown"


def _text_risk_flags(value: str) -> dict[str, bool]:
    lowered = value.lower()
    stripped = value.lstrip()
    return {
        "formula_like": bool(stripped) and stripped[0] in "=+-@",
        "script_like": any(
            marker in lowered
            for marker in (
                "<script",
                "javascript:",
                "onerror=",
                "onload=",
                "<iframe",
                "<style",
            )
        ),
        "html_like": "<" in value and ">" in value,
    }


def _validate_bbox(value: object) -> None:
    if value is None:
        return
    if not isinstance(value, (list, tuple)):
        raise TableLayoutCandidateValidationError("candidate bbox is invalid")
    typed_value = cast("list[object] | tuple[object, ...]", value)
    if len(typed_value) != 4:
        raise TableLayoutCandidateValidationError("candidate bbox is invalid")
    coordinates: list[float] = []
    for item in typed_value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise TableLayoutCandidateValidationError("candidate bbox coordinate is invalid")
        numeric = float(item)
        if not math.isfinite(numeric) or not 0.0 <= numeric <= 1000.0:
            raise TableLayoutCandidateValidationError("candidate bbox coordinate is invalid")
        coordinates.append(numeric)
    if coordinates[2] < coordinates[0] or coordinates[3] < coordinates[1]:
        raise TableLayoutCandidateValidationError("candidate bbox order is invalid")


def _validate_element_ref_list(value: object) -> None:
    refs = _require_list("element_refs", value)
    if refs:
        raise TableLayoutCandidateValidationError(
            "element refs require a verified PublicElement binding"
        )


def _require_mapping(name: str, value: object) -> Mapping[str, object]:
    if not _is_exact_json_object(value):
        raise TableLayoutCandidateValidationError(f"{name} must be an object")
    return value


def _require_list(name: str, value: object) -> list[object]:
    if not _is_exact_json_array(value):
        raise TableLayoutCandidateValidationError(f"{name} must be a list")
    return value


def _require_nonnegative_int(name: str, value: object) -> int:
    if type(value) is not int or value < 0:
        raise TableLayoutCandidateValidationError(f"{name} must be a non-negative integer")
    return value


def _require_positive_int(name: str, value: object) -> int:
    if type(value) is not int or value < 1:
        raise TableLayoutCandidateValidationError(f"{name} must be a positive integer")
    return value


def _require_equal(payload: Mapping[str, object], field: str, expected: object) -> None:
    if not _strict_json_equal(payload.get(field), expected):
        raise TableLayoutCandidateValidationError(f"{field} is invalid")


def _strict_json_equal(actual: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        if not _is_exact_json_object(actual):
            return False
        actual_mapping = cast("Mapping[object, object]", actual)
        expected_mapping = cast("Mapping[object, object]", expected)
        if frozenset(actual_mapping) != frozenset(expected_mapping):
            return False
        return all(
            _strict_json_equal(actual_mapping[key], value)
            for key, value in expected_mapping.items()
        )
    if isinstance(expected, list):
        if not _is_exact_json_array(actual):
            return False
        actual_list = actual
        expected_list = cast("list[object]", expected)
        if len(actual_list) != len(expected_list):
            return False
        return all(
            _strict_json_equal(actual_value, expected_value)
            for actual_value, expected_value in zip(actual_list, expected_list, strict=True)
        )
    return type(actual) is type(expected) and actual == expected


def _is_exact_json_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_json_array(value: object) -> TypeGuard[list[object]]:
    return type(value) is list


def _validated_ref_value(name: str, value: object, pattern: re.Pattern[str]) -> str:
    _validate_ref(name, value, pattern)
    return cast("str", value)


def _validate_ref(name: str, value: object, pattern: re.Pattern[str]) -> None:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise TableLayoutCandidateValidationError(f"{name} is invalid")


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


__all__ = [
    "MINERU_TABLE_LAYOUT_PROVIDER_ID",
    "ProviderLayoutBlockV1",
    "ProviderStructuredTableV1",
    "ProviderTableCellV1",
    "TABLE_LAYOUT_CANDIDATE_PHASE",
    "TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION",
    "TableLayoutCandidateLimits",
    "TableLayoutCandidateValidationError",
    "build_mineru_table_layout_candidate_v1",
    "build_table_layout_candidate_v1",
    "default_table_layout_candidate_limits_v1",
    "provider_layout_blocks_from_mineru_v1",
    "table_layout_candidate_provider_matrix_v1",
    "validate_table_layout_candidate_v1",
    "validate_table_layout_candidate_limits_v1",
]

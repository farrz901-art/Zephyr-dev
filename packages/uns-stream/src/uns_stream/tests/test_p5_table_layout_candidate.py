from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, ItemsView
from copy import deepcopy
from inspect import signature
from types import MappingProxyType
from typing import cast

import pytest

from uns_stream.mineru_candidate import (
    MineruCandidateBlock,
    MineruInvocationResult,
    MineruRuntimeProfile,
)
from uns_stream.table_layout_candidate import (
    ProviderLayoutBlockV1,
    ProviderStructuredTableV1,
    ProviderTableCellV1,
    TableLayoutCandidateLimits,
    TableLayoutCandidateValidationError,
    build_mineru_table_layout_candidate_v1,
    build_table_layout_candidate_v1,
    table_layout_candidate_provider_matrix_v1,
    validate_table_layout_candidate_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]

_PROVIDER_ID = "mineru2.5-pro-local"
_PROVIDER_CANDIDATE_REF = "p5g03-candidate-" + "1" * 32
_PROVIDER_EVIDENCE_SHA256 = "a" * 64


class _SerializationDriftDict(dict[str, object]):
    pass


def _serialization_drift_items(_value: object) -> ItemsView[str, object]:
    leaked: dict[str, object] = {"secret": "leaked"}
    return leaked.items()


setattr(_SerializationDriftDict, "items", _serialization_drift_items)


class _ListSubclass(list[object]):
    pass


def _blocks() -> tuple[ProviderLayoutBlockV1, ...]:
    return (
        ProviderLayoutBlockV1(
            block_index=0,
            page_index=0,
            block_kind="title",
            text="Quarterly results",
            bbox=(20.0, 20.0, 980.0, 90.0),
        ),
        ProviderLayoutBlockV1(
            block_index=1,
            page_index=0,
            block_kind="table",
            text="Item | Amount",
            bbox=(20.0, 120.0, 980.0, 700.0),
        ),
        ProviderLayoutBlockV1(
            block_index=2,
            page_index=1,
            block_kind="paragraph",
            text="Notes",
            bbox=(20.0, 20.0, 980.0, 200.0),
        ),
    )


def _structured_table(*, dangerous: bool = False) -> ProviderStructuredTableV1:
    return ProviderStructuredTableV1(
        provider_id=_PROVIDER_ID,
        provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
        provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
        source_block_index=1,
        cells=(
            ProviderTableCellV1(0, 0, 1, 1, "Item"),
            ProviderTableCellV1(0, 1, 1, 1, "Amount"),
            ProviderTableCellV1(1, 0, 1, 1, '<script onload="steal()">' if dangerous else "A"),
            ProviderTableCellV1(1, 1, 1, 1, "=1+1" if dangerous else "100"),
        ),
    )


def _build(
    *,
    structured_tables: tuple[ProviderStructuredTableV1, ...] = (),
    blocks: tuple[ProviderLayoutBlockV1, ...] | None = None,
    limits: TableLayoutCandidateLimits | None = None,
) -> dict[str, object]:
    payload = build_table_layout_candidate_v1(
        provider_id=_PROVIDER_ID,
        provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
        provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
        source_ref="source:selected-document",
        artifact_ref="artifact:selected-document",
        blocks=blocks or _blocks(),
        structured_tables=structured_tables,
        limits=limits,
    )
    return cast("dict[str, object]", payload)


def _runtime_profile() -> MineruRuntimeProfile:
    return MineruRuntimeProfile(
        provider_version="3.4.0",
        inference_engine="lmdeploy",
        inference_engine_version="0.11.1",
        torch_version="2.8.0+cu128",
        torchvision_version="0.23.0+cu128",
        torch_cuda_build_version="12.8",
        cuda_toolkit_version="11.8.0",
        cuda_runtime_operational=True,
        cuda_device_count=1,
        cuda_device_index=0,
        cuda_device_name="selected-device",
        cuda_device_capability=(8, 9),
    )


def _invocation() -> MineruInvocationResult:
    return MineruInvocationResult(
        blocks=(
            MineruCandidateBlock(0, 0, "title", "Quarterly results", (20, 20, 980, 90)),
            MineruCandidateBlock(1, 0, "table", "Item | Amount", (20, 120, 980, 700)),
        ),
        page_count=1,
        raw_output_sha256="b" * 64,
        provider_version="3.4.0",
        runtime_profile=_runtime_profile(),
    )


def test_candidate_is_deterministic_and_binds_source_page_refs() -> None:
    first = _build(structured_tables=(_structured_table(),))
    second = _build(structured_tables=(_structured_table(),))

    assert first == second
    assert first["truth_status"] == "candidate_not_truth"
    assert first["visibility"] == "evidence"
    assert first["source_ref"] == "source:selected-document"
    assert first["artifact_ref"] == "artifact:selected-document"
    assert first["page_indices"] == [0, 1]
    assert first["element_ref_status"] == "not_available"
    regions = cast("list[dict[str, object]]", first["layout_regions"])
    assert [region["reading_order_rank"] for region in regions] == [0, 1, 0]
    assert cast("list[str]", regions[1]["element_refs"]) == []
    orders = cast("list[dict[str, object]]", first["reading_order_candidates"])
    assert [order["page_ref"] for order in orders] == ["page:0", "page:1"]
    validate_table_layout_candidate_v1(first)


def test_structured_table_requires_explicit_cells_and_retains_candidate_risk_flags() -> None:
    payload = _build(structured_tables=(_structured_table(dangerous=True),))
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    table = tables[0]

    assert table["structure_status"] == "provider_structured_unverified"
    assert table["quality_status"] == "not_benchmarked"
    assert table["candidate_text"] is None
    cells = cast("list[dict[str, object]]", table["cells"])
    assert len(cells) == 4
    assert cast("dict[str, bool]", cells[2]["risk_flags"])["script_like"] is True
    assert cast("dict[str, bool]", cells[3]["risk_flags"])["formula_like"] is True
    assert cast("dict[str, bool]", table["risk_flags"]) == {
        "formula_like": False,
        "script_like": True,
        "html_like": True,
    }
    counts = cast("dict[str, int]", payload["counts"])
    assert counts["structured_table_count"] == 1
    assert counts["cell_count"] == 4


def test_mineru_table_text_is_not_inferred_into_cells() -> None:
    payload = build_mineru_table_layout_candidate_v1(
        invocation=_invocation(),
        provider_candidate_ref="p5g03-candidate-" + "2" * 32,
        source_ref="source:selected-document",
        artifact_ref="artifact:selected-document",
    )
    tables = cast("list[dict[str, object]]", payload["table_candidates"])

    assert len(tables) == 1
    assert tables[0]["structure_status"] == "text_only_unverified"
    assert tables[0]["candidate_text"] == "Item | Amount"
    assert tables[0]["cells"] == []
    assert cast("dict[str, int]", payload["counts"])["text_only_table_count"] == 1


def test_mineru_adapter_has_no_unbound_structure_or_element_injection() -> None:
    parameters = signature(build_mineru_table_layout_candidate_v1).parameters

    assert "structured_tables" not in parameters
    assert "element_refs_by_block" not in parameters


def test_provider_matrix_does_not_overclaim_dependency_gated_providers() -> None:
    matrix = {
        cast("str", row["provider_id"]): row for row in table_layout_candidate_provider_matrix_v1()
    }

    assert matrix["mineru2.5-pro-local"]["status"] == "selected_candidate_adapter"
    assert matrix["pp-structurev3-local"]["status"] == "dependency_gated_not_configured"
    assert matrix["docling-local"]["status"] == "dependency_gated_not_configured"


@pytest.mark.parametrize(
    ("structured_table", "message"),
    [
        (
            ProviderStructuredTableV1(
                provider_id=_PROVIDER_ID,
                provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
                provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
                source_block_index=0,
                cells=(ProviderTableCellV1(0, 0, 1, 1, "not a table"),),
            ),
            "existing table block",
        ),
        (
            ProviderStructuredTableV1(
                provider_id=_PROVIDER_ID,
                provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
                provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
                source_block_index=1,
                cells=(
                    ProviderTableCellV1(0, 0, 1, 2, "wide"),
                    ProviderTableCellV1(0, 1, 1, 1, "overlap"),
                ),
            ),
            "overlap",
        ),
        (
            ProviderStructuredTableV1(
                provider_id=_PROVIDER_ID,
                provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
                provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
                source_block_index=1,
                cells=(),
            ),
            "cell count",
        ),
    ],
)
def test_malformed_table_structure_is_rejected(
    structured_table: ProviderStructuredTableV1,
    message: str,
) -> None:
    with pytest.raises(TableLayoutCandidateValidationError, match=message):
        _build(structured_tables=(structured_table,))


def test_invalid_bbox_and_unverified_element_refs_are_rejected() -> None:
    invalid_blocks = (ProviderLayoutBlockV1(0, 0, "table", "bad", (10.0, 10.0, 5.0, 20.0)),)
    with pytest.raises(TableLayoutCandidateValidationError, match="bbox order"):
        _build(blocks=invalid_blocks)

    payload = _build()
    regions = cast("list[dict[str, object]]", payload["layout_regions"])
    regions[1]["element_refs"] = ["element:does-not-exist"]
    payload["element_ref_status"] = "bounded_refs_supplied"
    _refresh_candidate_id(payload)
    with pytest.raises(TableLayoutCandidateValidationError, match="verified PublicElement"):
        validate_table_layout_candidate_v1(payload)


def test_structured_table_provider_evidence_mismatch_is_rejected() -> None:
    mismatched = ProviderStructuredTableV1(
        provider_id=_PROVIDER_ID,
        provider_candidate_ref="p5g03-candidate-" + "f" * 32,
        provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
        source_block_index=1,
        cells=_structured_table().cells,
    )
    with pytest.raises(TableLayoutCandidateValidationError, match="evidence binding"):
        _build(structured_tables=(mismatched,))


def test_page_table_cell_and_text_caps_fail_closed() -> None:
    with pytest.raises(TableLayoutCandidateValidationError, match="page count"):
        _build(limits=TableLayoutCandidateLimits(max_pages=1))
    with pytest.raises(TableLayoutCandidateValidationError, match="max_tables_per_page"):
        _build(
            limits=TableLayoutCandidateLimits(max_tables_per_page=1),
            blocks=(
                ProviderLayoutBlockV1(0, 0, "table", "A", None),
                ProviderLayoutBlockV1(1, 0, "table", "B", None),
            ),
        )
    with pytest.raises(TableLayoutCandidateValidationError, match="cell count"):
        _build(
            structured_tables=(_structured_table(),),
            limits=TableLayoutCandidateLimits(max_cells_per_table=2),
        )
    with pytest.raises(TableLayoutCandidateValidationError, match="max_total_text_chars"):
        _build(limits=TableLayoutCandidateLimits(max_total_text_chars=10))


def _mutate_candidate_id(payload: dict[str, object]) -> None:
    payload["candidate_id"] = "p5g04-candidate-" + "0" * 32


def _mutate_counts(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["counts"])["table_count"] = 99


def _mutate_schema_version_to_bool(payload: dict[str, object]) -> None:
    payload["schema_version"] = True
    _refresh_candidate_id(payload)


def _mutate_count_to_bool(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["counts"])["table_count"] = True
    _refresh_candidate_id(payload)


def _mutate_count_to_float(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["counts"])["table_count"] = 1.0
    _refresh_candidate_id(payload)


def _mutate_reading_order_page_to_bool(payload: dict[str, object]) -> None:
    orders = cast("list[dict[str, object]]", payload["reading_order_candidates"])
    orders[0]["page_index"] = False
    _refresh_candidate_id(payload)


def _mutate_risk_flag_to_int(payload: dict[str, object]) -> None:
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    flags = cast("dict[str, object]", tables[0]["risk_flags"])
    flags["formula_like"] = 0
    _refresh_candidate_id(payload)


def _mutate_source_region_ref(payload: dict[str, object]) -> None:
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    tables[0]["source_region_ref"] = "p5g04-region-" + "0" * 24


def _refresh_candidate_id(payload: dict[str, object]) -> None:
    body = {key: value for key, value in payload.items() if key != "candidate_id"}
    encoded = json.dumps(
        body,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    payload["candidate_id"] = f"p5g04-candidate-{hashlib.sha256(encoded).hexdigest()[:32]}"


def _mutate_region_derived_id(payload: dict[str, object]) -> None:
    regions = cast("list[dict[str, object]]", payload["layout_regions"])
    table_region = next(region for region in regions if region["region_kind"] == "table")
    old_id = cast("str", table_region["region_id"])
    new_id = "p5g04-region-" + "f" * 24
    table_region["region_id"] = new_id
    orders = cast("list[dict[str, object]]", payload["reading_order_candidates"])
    for order in orders:
        refs = cast("list[str]", order["region_refs"])
        order["region_refs"] = [new_id if ref == old_id else ref for ref in refs]
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    tables[0]["source_region_ref"] = new_id
    _refresh_candidate_id(payload)


def _mutate_table_derived_id(payload: dict[str, object]) -> None:
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    tables[0]["table_id"] = "p5g04-table-" + "f" * 24
    _refresh_candidate_id(payload)


def _mutate_cell_derived_id(payload: dict[str, object]) -> None:
    tables = cast("list[dict[str, object]]", payload["table_candidates"])
    cells = cast("list[dict[str, object]]", tables[0]["cells"])
    cells[0]["cell_id"] = "p5g04-cell-" + "f" * 24
    _refresh_candidate_id(payload)


def test_validator_rejects_mutated_identity_counts_and_refs() -> None:
    mutators: tuple[Callable[[dict[str, object]], None], ...] = (
        _mutate_candidate_id,
        _mutate_counts,
        _mutate_source_region_ref,
        _mutate_region_derived_id,
        _mutate_table_derived_id,
        _mutate_cell_derived_id,
    )
    for mutator in mutators:
        payload = deepcopy(_build(structured_tables=(_structured_table(),)))
        mutator(payload)
        with pytest.raises(TableLayoutCandidateValidationError):
            validate_table_layout_candidate_v1(payload)


def test_validator_rejects_json_scalar_type_confusion() -> None:
    mutators: tuple[Callable[[dict[str, object]], None], ...] = (
        _mutate_schema_version_to_bool,
        _mutate_count_to_bool,
        _mutate_count_to_float,
        _mutate_reading_order_page_to_bool,
        _mutate_risk_flag_to_int,
    )
    for mutator in mutators:
        payload = deepcopy(_build())
        mutator(payload)
        with pytest.raises(TableLayoutCandidateValidationError):
            validate_table_layout_candidate_v1(payload)


def test_validator_rejects_non_json_mapping_containers() -> None:
    payload = _build()
    with pytest.raises(TableLayoutCandidateValidationError, match="candidate fields"):
        validate_table_layout_candidate_v1(MappingProxyType(payload))

    payload = _build()
    caps = cast("dict[str, object]", payload["caps_applied"])
    payload["caps_applied"] = MappingProxyType(caps)
    with pytest.raises(TableLayoutCandidateValidationError, match="caps_applied must be an object"):
        validate_table_layout_candidate_v1(payload)


def test_validator_rejects_behavior_overridable_json_container_subclasses() -> None:
    payload = _build()
    with pytest.raises(TableLayoutCandidateValidationError, match="candidate fields"):
        validate_table_layout_candidate_v1(_SerializationDriftDict(payload))

    payload = _build()
    payload["caps_applied"] = _SerializationDriftDict(
        cast("dict[str, object]", payload["caps_applied"])
    )
    with pytest.raises(TableLayoutCandidateValidationError, match="caps_applied must be an object"):
        validate_table_layout_candidate_v1(payload)

    payload = _build()
    payload["layout_regions"] = _ListSubclass(cast("list[object]", payload["layout_regions"]))
    with pytest.raises(TableLayoutCandidateValidationError, match="layout_regions must be a list"):
        validate_table_layout_candidate_v1(payload)


def test_structured_cells_are_canonically_ordered_and_reordering_is_rejected() -> None:
    structure = ProviderStructuredTableV1(
        provider_id=_PROVIDER_ID,
        provider_candidate_ref=_PROVIDER_CANDIDATE_REF,
        provider_evidence_sha256=_PROVIDER_EVIDENCE_SHA256,
        source_block_index=1,
        cells=tuple(reversed(_structured_table().cells)),
    )
    payload = _build(structured_tables=(structure,))
    table = cast("list[dict[str, object]]", payload["table_candidates"])[0]
    cells = cast("list[dict[str, object]]", table["cells"])
    coordinates = [(cell["row_index"], cell["column_index"]) for cell in cells]
    assert coordinates == sorted(coordinates)

    cells.reverse()
    _refresh_candidate_id(payload)
    with pytest.raises(TableLayoutCandidateValidationError, match="canonically ordered"):
        validate_table_layout_candidate_v1(payload)


def test_candidate_nonclaims_keep_truth_public_and_derived_boundaries() -> None:
    payload = _build()
    nonclaims = cast("list[str]", payload["nonclaims"])

    assert "table_structure_truth_not_claimed" in nonclaims
    assert "reading_order_truth_not_claimed" in nonclaims
    assert "PublicElementV1_replacement_not_claimed" in nonclaims
    assert "DocTree_truth_not_claimed" in nonclaims
    assert "direct_public_output_not_claimed" in nonclaims
    assert "derived_HTML_Markdown_not_claimed" in nonclaims

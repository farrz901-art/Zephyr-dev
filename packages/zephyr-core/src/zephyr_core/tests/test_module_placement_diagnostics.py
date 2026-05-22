from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import diagnose_module_placement_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_valid_source_partition_chunk_embed_stage_destination_sequence_passes() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "chunker",
            "embedder",
            "vector_stager",
            "destination_boundary",
        ],
        lane_kind="vector",
    )

    assert result["ok"] is True
    assert result["errors"] == []


def test_invalid_chunker_before_partition_rejected() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "chunker",
            "uns_partitioner",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any("chunker" in error and "partition" in error for error in result["errors"])


def test_invalid_destination_not_at_end_rejected() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "destination_boundary",
            "chunker",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any(
        "destination_boundary" in error and "lane end" in error for error in result["errors"]
    )


def test_invalid_source_not_at_start_rejected() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "uns_partitioner",
            "source_file_loader",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any(
        "source_file_loader" in error and "lane start" in error for error in result["errors"]
    )


def test_invalid_extract_before_chunker_rejected_when_chunker_present() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "extract",
            "chunker",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any("extract" in error and "chunker" in error for error in result["errors"])


def test_valid_extract_after_chunker_passes() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "chunker",
            "extract",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is True
    assert result["errors"] == []


def test_invalid_enrichment_before_partition_rejected() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "table_description",
            "uns_partitioner",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any("table_description" in error and "partition" in error for error in result["errors"])


def test_unknown_module_returns_clear_error() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=["source_file_loader", "mystery_module", "destination_boundary"],
        lane_kind="uns",
    )

    assert result["ok"] is False
    assert any(
        "Unknown module placement rule 'mystery_module'" in error for error in result["errors"]
    )


def test_wrong_lane_kind_rejected() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=["source_file_loader", "uns_partitioner", "destination_boundary"],
        lane_kind="it",
    )

    assert result["ok"] is False
    assert any("does not allow lane kind 'it'" in error for error in result["errors"])


def test_diagnostic_does_not_execute_runtime() -> None:
    result = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "chunker",
            "destination_boundary",
        ],
        lane_kind="uns",
    )

    assert result["ok"] is True
    assert any("not runtime-ready" in warning for warning in result["warnings"])

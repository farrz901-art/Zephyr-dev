from __future__ import annotations

import hashlib
import inspect
import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from typing import cast

import pytest

import uns_stream.chunking.layout_aware as layout_chunker
from uns_stream.chunking.layout_aware import (
    LayoutAwareChunkerLimits,
    build_layout_aware_chunks_v1,
    default_layout_aware_chunking_config_v1,
    layout_aware_chunker_limits_from_snapshot_v1,
    layout_aware_chunker_limits_snapshot_v1,
    run_layout_aware_chunker_v1,
)
from uns_stream.chunking.rule_based_strategies import build_chunk_id_v1
from uns_stream.table_layout_candidate import (
    MINERU_TABLE_LAYOUT_PROVIDER_ID,
    ProviderLayoutBlockV1,
    build_table_layout_candidate_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.uns]


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_p5_g08",
        "workflow_id": "wf_p5_g08",
        "workflow_plan_id": "wfplan_v1_p5g08abcdef1234567890",
        "compile_id": "wfcompile_v1_p5g08abcdef123456",
        "lane_id": "lane_uns",
        "node_id": "node_layout_chunker",
        "module_id": "chunker",
        "pipeline_version": "p5-g08",
    }


def _candidate() -> dict[str, object]:
    return dict(
        build_table_layout_candidate_v1(
            provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
            provider_candidate_ref="p5g03-candidate-selected",
            provider_evidence_sha256="b" * 64,
            source_ref="source:selected-document",
            artifact_ref="artifact:selected-document",
            blocks=(
                ProviderLayoutBlockV1(0, 0, "title", "Quarterly title", (0, 0, 100, 10)),
                ProviderLayoutBlockV1(1, 0, "paragraph", "duplicate", (0, 20, 100, 30)),
                ProviderLayoutBlockV1(2, 0, "paragraph", "duplicate", (0, 40, 100, 50)),
                ProviderLayoutBlockV1(3, 1, "paragraph", "abcdefghijk", (0, 0, 100, 20)),
                ProviderLayoutBlockV1(4, 1, "paragraph", "", (0, 30, 100, 40)),
            ),
        )
    )


def test_layout_aware_chunks_are_deterministic_and_preserve_layout_refs(tmp_path: Path) -> None:
    config = default_layout_aware_chunking_config_v1(max_chars=5)
    first = run_layout_aware_chunker_v1(
        candidate_payload=_candidate(),
        context=_context(),
        config=config,
        output_dir=tmp_path / "first",
    )
    second = run_layout_aware_chunker_v1(
        candidate_payload=_candidate(),
        context=_context(),
        config=config,
        output_dir=tmp_path / "second",
    )

    assert first["chunks"] == second["chunks"]
    assert first["manifest"]["chunks_sha256"] == second["manifest"]["chunks_sha256"]
    assert all(chunk["strategy"] == "layout_aware" for chunk in first["chunks"])
    assert all(chunk["source"].get("source_node_ids") for chunk in first["chunks"])
    assert all(chunk["source"].get("source_page_refs") for chunk in first["chunks"])
    assert all(chunk["source"]["source_element_ids"] == [] for chunk in first["chunks"])
    assert {chunk["source"]["page_number"] for chunk in first["chunks"]} == {1, 2}
    assert all(
        chunk.get("metadata", {}).get("config_sha256") == first["manifest"]["config_sha256"]
        for chunk in first["chunks"]
    )
    manifest_metadata = first["manifest"].get("metadata", {})
    expected_limits = layout_aware_chunker_limits_snapshot_v1(LayoutAwareChunkerLimits())
    assert manifest_metadata.get("chunking_config") == config
    assert manifest_metadata.get("layout_aware_limits") == expected_limits
    assert (
        manifest_metadata.get("layout_aware_limits_sha256")
        == hashlib.sha256(
            json.dumps(expected_limits, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
    )
    assert first["receipt"]["input"].get("parameters") == {
        **config,
        "layout_aware_limits": expected_limits,
        "layout_aware_limits_sha256": manifest_metadata["layout_aware_limits_sha256"],
    }


def test_layout_chunker_rejects_unsafe_config_metadata_before_persistence(
    tmp_path: Path,
) -> None:
    config = default_layout_aware_chunking_config_v1()
    config["metadata"] = {
        "api_key": "sk-review-secret",
        "runtime_path": "C:/internal/models/private",
    }
    output_dir = tmp_path / "unsafe"

    with pytest.raises(ValueError, match="does not persist arbitrary config metadata"):
        run_layout_aware_chunker_v1(
            candidate_payload=_candidate(),
            context=_context(),
            config=config,
            output_dir=output_dir,
        )

    assert not output_dir.exists()


def test_layout_chunker_limit_snapshot_is_strict_and_round_trips() -> None:
    limits = LayoutAwareChunkerLimits(
        max_pages=8,
        max_regions=20_000,
        max_chunks=40_000,
        max_total_text_chars=4_000_000,
    )
    snapshot = layout_aware_chunker_limits_snapshot_v1(limits)

    assert layout_aware_chunker_limits_from_snapshot_v1(snapshot) == limits
    with pytest.raises(ValueError, match="fields are invalid"):
        layout_aware_chunker_limits_from_snapshot_v1({**snapshot, "unexpected": 1})
    with pytest.raises(ValueError, match="values must be integers"):
        layout_aware_chunker_limits_from_snapshot_v1({**snapshot, "max_pages": True})
    with pytest.raises(ValueError, match="positive integers"):
        layout_aware_chunker_limits_from_snapshot_v1({**snapshot, "max_chunks": 0})


def test_long_empty_and_duplicate_regions_have_explicit_behavior() -> None:
    candidate = _candidate()
    chunks = build_layout_aware_chunks_v1(
        candidate_payload=candidate,
        config=default_layout_aware_chunking_config_v1(max_chars=5),
    )
    regions = {
        cast("str", region["region_id"]): cast("str", region["text"])
        for region in cast("list[dict[str, object]]", candidate["layout_regions"])
    }
    chunks_by_node: dict[str, list[dict[str, object]]] = defaultdict(list)
    for chunk in chunks:
        node_ids = chunk["source"].get("source_node_ids")
        assert node_ids is not None
        node_id = node_ids[0]
        chunks_by_node[node_id].append(cast("dict[str, object]", chunk))

    for node_id, text in regions.items():
        if not text.strip():
            assert node_id not in chunks_by_node
            continue
        ordered = sorted(
            chunks_by_node[node_id],
            key=lambda chunk: cast("int", chunk["char_start"]),
        )
        assert "".join(cast("str", chunk["text"]) for chunk in ordered) == text

    layout_regions = cast("list[dict[str, object]]", candidate["layout_regions"])
    duplicate_first = layout_regions[1]["region_id"]
    duplicate_second = layout_regions[2]["region_id"]
    assert (
        chunks_by_node[cast("str", duplicate_first)][0]["chunk_id"]
        != chunks_by_node[cast("str", duplicate_second)][0]["chunk_id"]
    )


def test_layout_aware_chunker_caps_and_candidate_validation_fail_closed() -> None:
    with pytest.raises(ValueError, match="max_chunks"):
        build_layout_aware_chunks_v1(
            candidate_payload=_candidate(),
            config=default_layout_aware_chunking_config_v1(max_chars=1),
            limits=LayoutAwareChunkerLimits(max_chunks=2),
        )

    candidate = _candidate()
    orders = cast("list[dict[str, object]]", candidate["reading_order_candidates"])
    refs = cast("list[str]", orders[0]["region_refs"])
    refs.reverse()
    with pytest.raises(ValueError, match="reading order"):
        build_layout_aware_chunks_v1(
            candidate_payload=candidate,
            config=default_layout_aware_chunking_config_v1(),
        )


def test_legacy_chunk_id_material_is_unchanged() -> None:
    material = {
        "chunk_index": 0,
        "config_sha256": "c" * 64,
        "source_artifact_id": "artifact",
        "source_artifact_kind": "partition_elements",
        "source_element_ids": ["element-1"],
        "strategy": "by_character",
        "text_sha256": "t" * 64,
    }
    expected = (
        "chunk_v1_"
        + hashlib.sha256(
            json.dumps(material, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
    )

    actual = build_chunk_id_v1(
        strategy="by_character",
        chunk_index=0,
        text_sha256="t" * 64,
        source_artifact_kind="partition_elements",
        source_artifact_id="artifact",
        source_element_ids=["element-1"],
        config_sha256="c" * 64,
    )

    assert actual == expected


def test_layout_chunker_has_no_model_provider_or_network_imports() -> None:
    source = inspect.getsource(layout_chunker)
    for forbidden in (
        "transformers",
        "sentence_transformers",
        "torch",
        "paddleocr",
        "requests",
        "httpx",
    ):
        assert forbidden not in source


def test_layout_chunker_import_does_not_load_provider_runtime_module() -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; import uns_stream.chunking.layout_aware; "
                "raise SystemExit(int('uns_stream.mineru_candidate' in sys.modules))"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 0, completed.stderr


def test_large_layout_candidate_has_bounded_deterministic_chunk_count() -> None:
    candidate = build_table_layout_candidate_v1(
        provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
        provider_candidate_ref="p5g03-candidate-large",
        provider_evidence_sha256="d" * 64,
        source_ref="source:large-document",
        artifact_ref="artifact:large-document",
        blocks=tuple(
            ProviderLayoutBlockV1(
                block_index=index,
                page_index=0,
                block_kind="paragraph",
                text=f"region-{index:04d}-" + ("x" * 80),
                bbox=(0.0, float(index), 100.0, float(index + 1)),
            )
            for index in range(500)
        ),
    )

    chunks = build_layout_aware_chunks_v1(
        candidate_payload=candidate,
        config=default_layout_aware_chunking_config_v1(max_chars=100),
    )

    assert len(chunks) == 500
    assert len({chunk["chunk_id"] for chunk in chunks}) == 500

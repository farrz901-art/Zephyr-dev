from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_ingest.workflow.controlled_runner import (
    default_controlled_workflow_run_spec_v1,
    run_controlled_workflow_v1,
)
from zephyr_ingest.workflow.run_manifest_store import (
    build_workflow_run_evidence_bundle_v1,
    read_controlled_workflow_manifest_v1,
    read_controlled_workflow_result_v1,
    verify_workflow_run_manifest_v1,
    write_workflow_run_evidence_bundle_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _chunk_source(page_number: int) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": [f"el_{page_number}"],
        "source_sha256": None,
        "page_number": page_number,
    }


def _pipeline_input_chunks() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_demo",
        "payload": {
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_alpha",
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "Alpha growth held steady.",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 25,
                    "source": _chunk_source(1),
                },
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_beta",
                    "chunk_index": 1,
                    "strategy": "by_character",
                    "text": "Beta demand remained stable.",
                    "text_sha256": _TEXT_SHA_BETA,
                    "char_start": 26,
                    "char_end": 54,
                    "source": _chunk_source(2),
                },
            ]
        },
    }


def _direct_spec(output_dir: Path) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id="wf_run_pipe4_store",
            workflow_id="wf_pipe4_store",
            input=cast(
                "Any",
                {
                    "schema_version": 1,
                    "input_kind": "pipeline_input_artifact",
                    "source_id": "src_direct",
                    "payload": _pipeline_input_chunks(),
                    "path": None,
                    "artifact_id": "chunks_v1_demo",
                },
            ),
            lane=cast(
                "Any",
                {
                    "schema_version": 1,
                    "lane_id": "lane_vector",
                    "source_kind": "manual_static_lane",
                    "selected_modules": ["embedder", "vector_stager"],
                    "destination_id": "local_vector",
                    "final_output": "vector_payload",
                    "provider_mode": "deterministic_local",
                    "contract_path_reachable": True,
                    "module_runtime_ready": True,
                    "destination_runtime_ready": True,
                },
            ),
            output_dir=output_dir,
        ),
    )


def test_manifest_store_reads_and_verifies_fresh_pipe3_run(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    result = run_controlled_workflow_v1(spec=cast("Any", _direct_spec(run_dir)))

    manifest = read_controlled_workflow_manifest_v1(run_dir=run_dir)
    stored_result = read_controlled_workflow_result_v1(run_dir=run_dir)
    verification = verify_workflow_run_manifest_v1(run_dir=run_dir)
    bundle = build_workflow_run_evidence_bundle_v1(run_dir=run_dir)
    bundle_ref = write_workflow_run_evidence_bundle_v1(bundle=bundle, output_dir=run_dir)

    assert result["status"] == "success"
    assert manifest["status"] == "success"
    assert stored_result["manifest"]["result_sha256"] == manifest["result_sha256"]
    assert verification["ok"] is True
    assert bundle["bundle_sha256"]
    assert {item["evidence_kind"] for item in bundle["evidence_refs"]} >= {
        "controlled_workflow_run_spec",
        "controlled_workflow_manifest",
        "controlled_workflow_result",
        "pipeline_manifest",
        "pipeline_result",
    }
    assert bundle_ref["artifact_kind"] == "workflow_run_evidence_bundle"
    assert (
        json.loads((run_dir / "workflow_run_evidence_bundle.json").read_text(encoding="utf-8"))[
            "workflow_run_id"
        ]
        == "wf_run_pipe4_store"
    )

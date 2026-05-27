from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    validate_controlled_workflow_run_spec_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _chunks_pipeline_input() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_demo",
        "payload": {
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_demo",
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "Alpha growth held steady.",
                    "text_sha256": (
                        "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
                    ),
                    "char_start": 0,
                    "char_end": 25,
                    "source": {
                        "schema_version": 1,
                        "source_artifact_kind": "partition_elements",
                        "source_artifact_id": "part_demo",
                        "source_element_ids": ["el_1"],
                        "source_sha256": None,
                        "page_number": 1,
                    },
                }
            ]
        },
    }


def _valid_spec() -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_run_id": "wf_run_pipe3_a",
        "workflow_id": "wf_pipe3",
        "mode": "controlled_local",
        "input": {
            "schema_version": 1,
            "input_kind": "pipeline_input_artifact",
            "source_id": "src_pipeline_input",
            "payload": _chunks_pipeline_input(),
            "path": None,
            "artifact_id": "chunks_v1_demo",
        },
        "lane": {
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
        "output_dir": "tmp/pipe3",
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }


def test_controlled_workflow_run_spec_validates_direct_chunks() -> None:
    validated = validate_controlled_workflow_run_spec_v1(cast("Any", _valid_spec()))

    assert validated["input"]["input_kind"] == "pipeline_input_artifact"
    assert validated["lane"]["selected_modules"] == ["embedder", "vector_stager"]


def test_controlled_workflow_run_spec_rejects_src1_path_and_live_flags() -> None:
    bad_path = _valid_spec()
    bad_path["input"] = {
        "schema_version": 1,
        "input_kind": "src1_inline_chunks",
        "source_id": "src_inline",
        "payload": {"chunks": []},
        "path": "demo.txt",
        "artifact_id": None,
    }
    with pytest.raises(ValueError):
        validate_controlled_workflow_run_spec_v1(cast("Any", bad_path))

    bad_live = _valid_spec()
    bad_live["allow_network"] = True
    with pytest.raises(ValueError):
        validate_controlled_workflow_run_spec_v1(cast("Any", bad_live))

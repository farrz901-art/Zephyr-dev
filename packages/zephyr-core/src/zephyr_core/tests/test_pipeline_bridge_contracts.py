from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    validate_pipeline_bridge_decision_v1,
    validate_pipeline_bridge_input_v1,
    validate_pipeline_bridge_result_v1,
    validate_pipeline_run_spec_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"


def _input_artifact() -> dict[str, object]:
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
                    "text": "alpha",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 5,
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


def test_pipeline_bridge_input_validation_normalizes_module_order() -> None:
    bridge_input = validate_pipeline_bridge_input_v1(
        {
            "schema_version": 1,
            "bridge_id": "bridge_a",
            "source_kind": "workflow_plan_diagnostic",
            "lane_id": None,
            "input_artifact": _input_artifact(),
            "selected_modules": ["vector_stager", "embedder", "embedder"],
            "destination_id": "local_vector",
            "final_output": "vector_payload",
            "contract_path_reachable": True,
            "module_runtime_ready": True,
            "destination_runtime_ready": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
            "provider_mode": "deterministic_local",
        }
    )

    assert bridge_input["selected_modules"] == ["embedder", "vector_stager"]


def test_pipeline_bridge_contracts_reject_secret_like_metadata() -> None:
    with pytest.raises(ValueError, match="secret-like"):
        validate_pipeline_bridge_input_v1(
            {
                "schema_version": 1,
                "bridge_id": "bridge_secret",
                "source_kind": "workflow_plan_diagnostic",
                "lane_id": None,
                "input_artifact": _input_artifact(),
                "selected_modules": ["embedder", "vector_stager"],
                "destination_id": "local_vector",
                "final_output": "vector_payload",
                "contract_path_reachable": True,
                "module_runtime_ready": True,
                "destination_runtime_ready": True,
                "allow_network": False,
                "allow_credentials": False,
                "allow_live_remote": False,
                "provider_mode": "deterministic_local",
                "metadata": {"api_key": "sk-secret"},
            }
        )


def test_pipeline_bridge_result_validation_requires_spec_when_ok() -> None:
    spec = validate_pipeline_run_spec_v1(
        {
            "schema_version": 1,
            "run_id": "run_pipe2",
            "pipeline_id": "pipe2",
            "mode": "local_deterministic",
            "input_artifact": _input_artifact(),
            "steps": [
                {
                    "schema_version": 1,
                    "step_id": "embed",
                    "step_kind": "module",
                    "runtime_id": "embedder",
                    "input_artifact_kind": "chunks",
                    "output_artifact_kind": "embedded_chunks",
                    "required": True,
                    "config": {
                        "schema_version": 1,
                        "provider_id": "deterministic_local",
                        "model": "deterministic-hash-v1",
                        "dimensions": 16,
                        "batch_size": 64,
                        "normalize": True,
                        "timeout_seconds": None,
                        "base_url": None,
                        "api_key_env_var": None,
                        "api_key_ref": None,
                        "live_enabled": False,
                        "preserve_metadata": True,
                    },
                }
            ],
            "output_dir": "out",
            "fail_fast": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )
    decision = validate_pipeline_bridge_decision_v1(
        {
            "schema_version": 1,
            "ok": True,
            "bridge_id": "bridge_ok",
            "eligible": True,
            "reason_code": None,
            "message": "eligible",
            "required_runtime_ids": ["embedder", "local_vector", "vector_stager"],
            "rejected_runtime_ids": [],
            "missing_runtime_ids": [],
            "input_artifact_kind": "chunks",
            "destination_id": "local_vector",
            "final_output": "vector_payload",
            "warnings": [],
            "errors": [],
        }
    )

    result = validate_pipeline_bridge_result_v1(
        {
            "schema_version": 1,
            "ok": True,
            "bridge_id": "bridge_ok",
            "decision": cast("Any", decision),
            "pipeline_spec": cast("Any", spec),
            "compile_id": None,
            "workflow_plan_id": None,
            "lane_id": None,
        }
    )

    assert result["pipeline_spec"] is not None

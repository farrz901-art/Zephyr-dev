from __future__ import annotations

import pytest

from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
    validate_pipeline_run_result_v1,
    validate_pipeline_run_spec_v1,
    validate_pipeline_step_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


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
                    "text_sha256": (
                        "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
                    ),
                    "char_start": 0,
                    "char_end": 5,
                    "source": {
                        "schema_version": 1,
                        "source_artifact_kind": "partition_elements",
                        "source_artifact_id": "part_v1_demo",
                        "source_element_ids": ["el_1"],
                        "source_sha256": None,
                        "page_number": 1,
                    },
                }
            ]
        },
    }


def _steps() -> list[dict[str, object]]:
    return [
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
        },
        {
            "schema_version": 1,
            "step_id": "stage",
            "step_kind": "module",
            "runtime_id": "vector_stager",
            "input_artifact_kind": "embedded_chunks",
            "output_artifact_kind": "vector_payload",
            "required": True,
            "config": {
                "schema_version": 1,
                "payload_format": "generic_vector_payload_v1",
                "id_namespace": "default",
                "include_text": True,
                "include_source": True,
                "metadata_mode": "preserve",
            },
        },
    ]


def test_pipeline_run_spec_round_trip() -> None:
    spec = validate_pipeline_run_spec_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "run_id": "run_pipe1",
            "pipeline_id": "pipe1_demo",
            "mode": "local_deterministic",
            "input_artifact": _input_artifact(),
            "steps": _steps(),
            "output_dir": "/tmp/pipe1",
            "fail_fast": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )

    assert spec["steps"][0]["input_artifact_kind"] == "chunks"
    assert spec["steps"][1]["input_artifact_kind"] == "embedded_chunks"


def test_pipeline_run_spec_rejects_duplicate_step_ids() -> None:
    steps = _steps()
    steps[1]["step_id"] = "embed"

    with pytest.raises(ValueError, match="step_id values must be unique"):
        validate_pipeline_run_spec_v1(
            {
                "schema_version": 1,
                "run_id": "run_pipe1",
                "pipeline_id": "pipe1_demo",
                "mode": "local_deterministic",
                "input_artifact": _input_artifact(),
                "steps": steps,
                "output_dir": "/tmp/pipe1",
                "fail_fast": True,
                "allow_network": False,
                "allow_credentials": False,
                "allow_live_remote": False,
            }
        )


def test_pipeline_run_spec_rejects_chain_mismatch() -> None:
    steps = _steps()
    steps[1]["input_artifact_kind"] = "chunks"

    with pytest.raises(ValueError, match="must match previous output_artifact_kind"):
        validate_pipeline_run_spec_v1(
            {
                "schema_version": 1,
                "run_id": "run_pipe1",
                "pipeline_id": "pipe1_demo",
                "mode": "local_deterministic",
                "input_artifact": _input_artifact(),
                "steps": steps,
                "output_dir": "/tmp/pipe1",
                "fail_fast": True,
                "allow_network": False,
                "allow_credentials": False,
                "allow_live_remote": False,
            }
        )


def test_pipeline_step_result_rejects_secret_error_message() -> None:
    with pytest.raises(ValueError, match="must not contain secrets"):
        validate_pipeline_step_result_v1(
            {
                "schema_version": 1,
                "step_id": "embed",
                "step_kind": "module",
                "runtime_id": "embedder",
                "status": "failed",
                "input_artifact_kind": "chunks",
                "output_artifact_kind": None,
                "input_artifact_id": "chunks_v1_demo",
                "output_artifact_id": None,
                "output_payload_ref": None,
                "artifact_descriptors": [],
                "receipt": None,
                "error_code": "bad",
                "error_message": "authorization bearer sk-demo",
                "started_at_utc": None,
                "finished_at_utc": None,
                "duration_ms": None,
            }
        )


def test_pipeline_run_result_round_trip() -> None:
    payload: dict[str, object] = {
        "schema_version": 1,
        "run_id": "run_pipe1",
        "pipeline_id": "pipe1_demo",
        "status": "success",
        "input_artifact_kind": "chunks",
        "final_artifact_kind": "vector_payload",
        "final_payload_ref": "/tmp/pipe1/steps/002_stage_vector_stager/step_output.json",
        "step_results": [
            {
                "schema_version": 1,
                "step_id": "embed",
                "step_kind": "module",
                "runtime_id": "embedder",
                "status": "success",
                "input_artifact_kind": "chunks",
                "output_artifact_kind": "embedded_chunks",
                "input_artifact_id": "chunks_v1_demo",
                "output_artifact_id": "embedded_chunks_v1_demo",
                "output_payload_ref": "/tmp/pipe1/steps/001_embed_embedder/step_output.json",
                "artifact_descriptors": [],
                "receipt": {"status": "success"},
                "error_code": None,
                "error_message": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "duration_ms": None,
            },
            {
                "schema_version": 1,
                "step_id": "stage",
                "step_kind": "module",
                "runtime_id": "vector_stager",
                "status": "success",
                "input_artifact_kind": "embedded_chunks",
                "output_artifact_kind": "vector_payload",
                "input_artifact_id": "embedded_chunks_v1_demo",
                "output_artifact_id": "vector_payload_v1_demo",
                "output_payload_ref": ("/tmp/pipe1/steps/002_stage_vector_stager/step_output.json"),
                "artifact_descriptors": [],
                "receipt": {"status": "success"},
                "error_code": None,
                "error_message": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "duration_ms": None,
            },
        ],
        "manifest": {
            "schema_version": 1,
            "run_id": "run_pipe1",
            "pipeline_id": "pipe1_demo",
            "mode": "local_deterministic",
            "status": "success",
            "input_artifact_kind": "chunks",
            "final_artifact_kind": "vector_payload",
            "step_count": 2,
            "succeeded_steps": 2,
            "failed_steps": 0,
            "skipped_steps": 0,
            "pipeline_result_sha256": "1" * 64,
            "step_result_sha256": "2" * 64,
            "output_dir": "/tmp/pipe1",
        },
        "artifact_descriptors": [],
        "error_code": None,
        "error_message": None,
    }
    result = validate_pipeline_run_result_v1(payload)

    assert result["manifest"]["step_count"] == 2

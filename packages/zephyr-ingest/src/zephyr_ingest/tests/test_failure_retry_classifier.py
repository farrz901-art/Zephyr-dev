from __future__ import annotations

import json
import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import canonical_controlled_workflow_json_v1
from zephyr_ingest.workflow import (
    build_artifact_registry_from_run_dirs_v1,
    classify_failure_retry_from_run_dir_v1,
    default_artifact_registry_build_request_v1,
    default_controlled_workflow_run_spec_v1,
    default_failure_retry_classification_request_v1,
    default_workflow_run_replay_request_v1,
    replay_controlled_workflow_run_v1,
    run_controlled_workflow_v1,
    verify_failure_retry_files_v1,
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


def _direct_spec(output_dir: Path, *, workflow_run_id: str, workflow_id: str) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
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


def _write_json(path: Path, payload: object) -> None:
    path.write_text(
        canonical_controlled_workflow_json_v1(payload, pretty=True),
        encoding="utf-8",
        newline="\n",
    )


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _tamper_result_hash(run_dir: Path) -> None:
    result_path = run_dir / "controlled_workflow_result.json"
    result = cast("dict[str, object]", _read_json(result_path))
    result["error_message"] = "tampered result payload"
    _write_json(result_path, result)


def test_failure_retry_classifier_success_run_needs_no_retry(tmp_path: Path) -> None:
    run_dir = tmp_path / "source_run"
    registry_dir = tmp_path / "registry"
    output_dir = tmp_path / "classification"

    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                run_dir,
                workflow_run_id="wf_run_pipe6_success",
                workflow_id="wf_pipe6_success",
            ),
        )
    )
    build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe6_success",
            workflow_id="wf_pipe6_success",
            run_dirs=[run_dir],
            output_dir=registry_dir,
        )
    )
    result = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_success",
            workflow_id="wf_pipe6_success",
            run_dir=run_dir,
            registry_dir=registry_dir,
            output_dir=output_dir,
        )
    )
    verification = verify_failure_retry_files_v1(output_dir=output_dir)

    assert result["status"] == "success"
    assert result["classification"] is not None
    assert result["retry_decision"] is not None
    assert result["retry_plan"] is not None
    assert result["classification"]["failure_class"] == "none"
    assert result["retry_decision"]["eligibility"] == "not_needed"
    assert result["retry_plan"]["execution_allowed_now"] is False
    assert (output_dir / "failure_classification.json").exists()
    assert (output_dir / "retry_decision.json").exists()
    assert (output_dir / "retry_plan.json").exists()
    assert verification["ok"] is True


def test_failure_retry_classifier_handles_missing_and_corrupt_evidence(tmp_path: Path) -> None:
    run_dir = tmp_path / "source_run"
    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                run_dir,
                workflow_run_id="wf_run_pipe6_missing",
                workflow_id="wf_pipe6_missing",
            ),
        )
    )

    missing_run_dir = tmp_path / "missing_result_run"
    shutil.copytree(run_dir, missing_run_dir)
    (missing_run_dir / "controlled_workflow_result.json").unlink()
    missing_result = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_missing",
            workflow_id="wf_pipe6_missing",
            run_dir=missing_run_dir,
            output_dir=tmp_path / "missing_output",
        )
    )

    corrupt_run_dir = tmp_path / "corrupt_run"
    shutil.copytree(run_dir, corrupt_run_dir)
    _tamper_result_hash(corrupt_run_dir)
    corrupt_result = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_corrupt",
            workflow_id="wf_pipe6_missing",
            run_dir=corrupt_run_dir,
            output_dir=tmp_path / "corrupt_output",
        )
    )

    assert missing_result["classification"] is not None
    assert missing_result["retry_decision"] is not None
    assert missing_result["classification"]["failure_class"] == "missing_required_evidence"
    assert missing_result["retry_decision"]["eligibility"] in {
        "retry_blocked",
        "manual_review_required",
    }
    assert corrupt_result["classification"] is not None
    assert corrupt_result["retry_decision"] is not None
    assert corrupt_result["classification"]["failure_class"] == "corrupt_evidence"
    assert corrupt_result["retry_decision"]["execution_mode"] == "future_manual_retry"


def test_failure_retry_classifier_handles_replay_mismatch_and_invalid_flags(tmp_path: Path) -> None:
    source_run_dir = tmp_path / "source_run"
    replay_run_dir = tmp_path / "replay_run"
    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                source_run_dir,
                workflow_run_id="wf_run_pipe6_replay_source",
                workflow_id="wf_pipe6_replay",
            ),
        )
    )
    replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe6",
            source_workflow_run_id="wf_run_pipe6_replay_source",
            workflow_id="wf_pipe6_replay",
            source_run_dir=source_run_dir,
            replay_output_dir=replay_run_dir,
        )
    )
    replay_result_path = replay_run_dir / "workflow_run_replay_result.json"
    replay_result_payload = cast("dict[str, object]", _read_json(replay_result_path))
    replay_result_payload["deterministic_match"] = False
    replay_result_payload["error_code"] = "replay_mismatch"
    replay_result_payload["error_message"] = "Deterministic replay mismatch."
    _write_json(replay_result_path, replay_result_payload)

    replay_result = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_replay",
            workflow_id="wf_pipe6_replay",
            run_dir=replay_run_dir,
            output_dir=tmp_path / "replay_output",
        )
    )
    invalid_request = classify_failure_retry_from_run_dir_v1(
        request=cast(
            "Any",
            {
                "schema_version": 1,
                "request_id": "request_pipe6_invalid",
                "workflow_id": "wf_pipe6_replay",
                "run_dir": str(replay_run_dir),
                "registry_dir": None,
                "output_dir": str(tmp_path / "invalid_output"),
                "allow_missing_registry": True,
                "allow_network": True,
                "allow_credentials": False,
                "allow_live_remote": False,
            },
        )
    )

    assert replay_result["classification"] is not None
    assert replay_result["retry_decision"] is not None
    assert replay_result["classification"]["failure_class"] == "replay_mismatch"
    assert replay_result["retry_decision"]["eligibility"] == "manual_review_required"
    assert replay_result["retry_plan"] is not None
    assert replay_result["retry_plan"]["execution_allowed_now"] is False
    assert invalid_request["status"] == "failed"
    assert invalid_request["error_code"] == "invalid_failure_retry_request"


def test_failure_retry_classifier_handles_registry_inconsistency_and_deterministic_repeat(
    tmp_path: Path,
) -> None:
    run_dir = tmp_path / "source_run"
    good_registry_dir = tmp_path / "registry"
    corrupt_registry_dir = tmp_path / "registry_corrupt"

    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                run_dir,
                workflow_run_id="wf_run_pipe6_registry",
                workflow_id="wf_pipe6_registry",
            ),
        )
    )
    build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe6",
            workflow_id="wf_pipe6_registry",
            run_dirs=[run_dir],
            output_dir=good_registry_dir,
        )
    )
    shutil.copytree(good_registry_dir, corrupt_registry_dir)
    corrupt_registry_path = corrupt_registry_dir / "artifact_registry.json"
    corrupt_registry_payload = cast("dict[str, object]", _read_json(corrupt_registry_path))
    corrupt_registry_payload["workflow_run_ids"] = ["wf_run_pipe6_tampered"]
    _write_json(corrupt_registry_path, corrupt_registry_payload)

    corrupt_result = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_registry_corrupt",
            workflow_id="wf_pipe6_registry",
            run_dir=run_dir,
            registry_dir=corrupt_registry_dir,
            output_dir=tmp_path / "registry_corrupt_output",
        )
    )
    left = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_repeat",
            workflow_id="wf_pipe6_registry",
            run_dir=run_dir,
            registry_dir=good_registry_dir,
            output_dir=tmp_path / "repeat_left",
        )
    )
    right = classify_failure_retry_from_run_dir_v1(
        request=default_failure_retry_classification_request_v1(
            request_id="request_pipe6_repeat",
            workflow_id="wf_pipe6_registry",
            run_dir=run_dir,
            registry_dir=good_registry_dir,
            output_dir=tmp_path / "repeat_right",
        )
    )

    assert corrupt_result["classification"] is not None
    assert corrupt_result["retry_decision"] is not None
    assert corrupt_result["classification"]["failure_class"] == "registry_inconsistency"
    assert corrupt_result["retry_decision"]["eligibility"] == "manual_review_required"
    assert left["classification"] is not None
    assert left["retry_decision"] is not None
    assert left["retry_plan"] is not None
    assert right["classification"] is not None
    assert right["retry_decision"] is not None
    assert right["retry_plan"] is not None
    assert (
        left["classification"]["classification_id"] == right["classification"]["classification_id"]
    )
    assert left["retry_decision"]["decision_id"] == right["retry_decision"]["decision_id"]
    assert left["retry_plan"]["plan_sha256"] == right["retry_plan"]["plan_sha256"]

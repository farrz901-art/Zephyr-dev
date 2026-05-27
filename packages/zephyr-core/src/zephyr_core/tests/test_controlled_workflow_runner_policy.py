from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import evaluate_controlled_workflow_run_spec_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _chunks_pipeline_input(artifact_kind: str = "chunks") -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": artifact_kind,
        "artifact_id": f"{artifact_kind}_v1_demo",
        "payload": {"chunks": []} if artifact_kind == "chunks" else {"existing_vectors": []},
    }


def _spec() -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_run_id": "wf_run_policy",
        "workflow_id": "wf_policy",
        "mode": "controlled_local",
        "input": {
            "schema_version": 1,
            "input_kind": "pipeline_input_artifact",
            "source_id": "src_pipeline",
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
        "output_dir": "tmp/pipe3_policy",
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }


def test_controlled_workflow_policy_accepts_chunks_path() -> None:
    decision = evaluate_controlled_workflow_run_spec_v1(spec=cast("Any", _spec()))

    assert decision["ok"] is True
    assert decision["eligible"] is True


def test_controlled_workflow_policy_rejects_invalid_chain_and_existing_vector() -> None:
    invalid_chain: dict[str, Any] = cast("dict[str, Any]", _spec())
    invalid_chain["lane"]["selected_modules"] = ["vector_stager"]
    chain_decision = evaluate_controlled_workflow_run_spec_v1(spec=cast("Any", invalid_chain))
    assert chain_decision["ok"] is False
    assert chain_decision["reason_code"] == "invalid_selected_module_chain"

    existing_vector: dict[str, Any] = cast("dict[str, Any]", _spec())
    existing_vector["input"]["payload"] = _chunks_pipeline_input("existing_vector")
    existing_vector["input"]["artifact_id"] = "existing_vector_v1_demo"
    vector_decision = evaluate_controlled_workflow_run_spec_v1(spec=cast("Any", existing_vector))
    assert vector_decision["ok"] is False
    assert vector_decision["reason_code"] in {
        "existing_vector_not_supported",
        "unsupported_pipeline_input_artifact_kind",
    }

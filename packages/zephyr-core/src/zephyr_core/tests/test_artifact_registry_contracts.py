from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
    validate_artifact_lineage_edge_v1,
    validate_artifact_registry_build_request_v1,
    validate_artifact_registry_index_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _artifact_entry(*, artifact_id: str, artifact_path: str) -> dict[str, object]:
    return {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "artifact_id": artifact_id,
        "artifact_kind": "controlled_workflow_manifest",
        "artifact_role": "manifest",
        "workflow_run_id": "wf_run_demo",
        "workflow_id": "wf_demo",
        "producer_stage_id": None,
        "producer_stage_kind": None,
        "artifact_path": artifact_path,
        "content_sha256": "1" * 64,
        "logical_sha256": "2" * 64,
        "media_type": "application/json",
        "size_bytes": 12,
    }


def test_artifact_registry_contract_validates_and_rejects_network_flags() -> None:
    request = validate_artifact_registry_build_request_v1(
        {
            "schema_version": 1,
            "registry_id": "registry_demo",
            "workflow_id": "wf_demo",
            "run_dirs": ["runs/direct"],
            "output_dir": "registry/out",
            "include_replay_links": True,
            "allow_missing_optional_evidence": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )
    edge = validate_artifact_lineage_edge_v1(
        {
            "schema_version": 1,
            "edge_id": "edge_demo",
            "source_artifact_id": "artifact_source",
            "target_artifact_id": "artifact_target",
            "relation_type": "derived_from",
            "workflow_run_id": "wf_run_demo",
            "workflow_id": "wf_demo",
            "stage_id": "stage_demo",
        }
    )

    assert request["registry_id"] == "registry_demo"
    assert edge["relation_type"] == "derived_from"

    with pytest.raises(ValueError, match="not allowed"):
        validate_artifact_registry_build_request_v1(
            {
                **request,
                "allow_network": True,
            }
        )


def test_artifact_registry_contract_rejects_duplicate_ids() -> None:
    duplicate_artifact = _artifact_entry(
        artifact_id="artifact_duplicate",
        artifact_path="controlled_workflow_manifest.json",
    )
    registry = {
        "schema_version": 1,
        "registry_id": "registry_demo",
        "workflow_id": "wf_demo",
        "workflow_run_ids": ["wf_run_demo"],
        "artifacts": [duplicate_artifact, dict(duplicate_artifact)],
        "edges": [],
        "run_lineages": [
            {
                "schema_version": 1,
                "workflow_run_id": "wf_run_demo",
                "workflow_id": "wf_demo",
                "source_workflow_run_id": None,
                "lineage_kind": "source_run",
                "artifact_ids": ["artifact_duplicate"],
                "edge_ids": [],
                "stage_ids": [],
                "root_artifact_ids": ["artifact_duplicate"],
                "final_artifact_ids": ["artifact_duplicate"],
                "lineage_sha256": "3" * 64,
            }
        ],
        "registry_sha256": "4" * 64,
    }

    with pytest.raises(ValueError, match="artifacts"):
        validate_artifact_registry_index_v1(registry)

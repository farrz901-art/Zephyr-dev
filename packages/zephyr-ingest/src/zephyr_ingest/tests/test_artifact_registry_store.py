from __future__ import annotations

import json
from pathlib import Path

import pytest

from zephyr_core.contracts.v2 import (
    ArtifactRegistryIndexV1,
    WorkflowRunLineageV1,
    build_artifact_registry_sha256_v1,
    build_workflow_run_lineage_sha256_v1,
)
from zephyr_ingest.workflow.artifact_registry_store import (
    read_artifact_registry_index_v1,
    read_run_lineage_index_v1,
    verify_artifact_registry_files_v1,
    write_artifact_registry_index_v1,
    write_run_lineage_index_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _lineage() -> WorkflowRunLineageV1:
    lineage: WorkflowRunLineageV1 = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_demo",
        "workflow_id": "wf_demo",
        "source_workflow_run_id": None,
        "lineage_kind": "source_run",
        "artifact_ids": ["artifact_manifest"],
        "edge_ids": [],
        "stage_ids": [],
        "root_artifact_ids": ["artifact_manifest"],
        "final_artifact_ids": ["artifact_manifest"],
        "lineage_sha256": "0" * 64,
    }
    lineage["lineage_sha256"] = build_workflow_run_lineage_sha256_v1(lineage=lineage)
    return lineage


def _registry() -> ArtifactRegistryIndexV1:
    registry: ArtifactRegistryIndexV1 = {
        "schema_version": 1,
        "registry_id": "registry_demo",
        "workflow_id": "wf_demo",
        "workflow_run_ids": ["wf_run_demo"],
        "artifacts": [
            {
                "schema_version": 1,
                "artifact_id": "artifact_manifest",
                "artifact_kind": "controlled_workflow_manifest",
                "artifact_role": "manifest",
                "workflow_run_id": "wf_run_demo",
                "workflow_id": "wf_demo",
                "producer_stage_id": None,
                "producer_stage_kind": None,
                "artifact_path": "controlled_workflow_manifest.json",
                "content_sha256": "1" * 64,
                "logical_sha256": "2" * 64,
                "media_type": "application/json",
                "size_bytes": 100,
            }
        ],
        "edges": [],
        "run_lineages": [_lineage()],
        "registry_sha256": "0" * 64,
    }
    registry["registry_sha256"] = build_artifact_registry_sha256_v1(registry=registry)
    return registry


def test_artifact_registry_store_round_trip_and_verify(tmp_path: Path) -> None:
    registry = _registry()
    lineage = registry["run_lineages"]

    registry_ref = write_artifact_registry_index_v1(registry=registry, output_dir=tmp_path)
    lineage_ref = write_run_lineage_index_v1(lineage=lineage, output_dir=tmp_path)
    stored_registry = read_artifact_registry_index_v1(output_dir=tmp_path)
    stored_lineage = read_run_lineage_index_v1(output_dir=tmp_path)
    verification = verify_artifact_registry_files_v1(output_dir=tmp_path)

    assert registry_ref["artifact_kind"] == "artifact_registry_index"
    assert lineage_ref["artifact_kind"] == "workflow_run_lineage_index"
    assert stored_registry["registry_sha256"] == registry["registry_sha256"]
    assert stored_lineage[0]["lineage_sha256"] == lineage[0]["lineage_sha256"]
    assert verification["ok"] is True


def test_artifact_registry_store_rejects_tampered_registry(tmp_path: Path) -> None:
    registry = _registry()
    write_artifact_registry_index_v1(registry=registry, output_dir=tmp_path)
    write_run_lineage_index_v1(lineage=registry["run_lineages"], output_dir=tmp_path)

    registry_path = tmp_path / "artifact_registry.json"
    tampered = json.loads(registry_path.read_text(encoding="utf-8"))
    tampered["workflow_run_ids"] = ["wf_run_tampered"]
    registry_path.write_text(
        json.dumps(tampered, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )

    verification = verify_artifact_registry_files_v1(output_dir=tmp_path)

    assert verification["ok"] is False
    assert verification["artifact_hashes_ok"] is False

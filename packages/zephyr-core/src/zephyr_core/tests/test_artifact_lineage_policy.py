from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    ArtifactLineageEdgeV1,
    ArtifactRegistryEntryV1,
    ArtifactRegistryIndexV1,
    WorkflowRunLineageV1,
    build_artifact_registry_sha256_v1,
    build_workflow_run_lineage_sha256_v1,
    query_artifact_lineage_v1,
    verify_artifact_registry_index_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _registry() -> ArtifactRegistryIndexV1:
    source_manifest: ArtifactRegistryEntryV1 = {
        "schema_version": 1,
        "artifact_id": "artifact_source_manifest",
        "artifact_kind": "controlled_workflow_manifest",
        "artifact_role": "manifest",
        "workflow_run_id": "wf_run_source",
        "workflow_id": "wf_demo",
        "producer_stage_id": None,
        "producer_stage_kind": None,
        "artifact_path": "controlled_workflow_manifest.json",
        "content_sha256": "1" * 64,
        "logical_sha256": "2" * 64,
        "media_type": "application/json",
        "size_bytes": 100,
    }
    source_output: ArtifactRegistryEntryV1 = {
        "schema_version": 1,
        "artifact_id": "artifact_source_output",
        "artifact_kind": "vector_payload",
        "artifact_role": "output",
        "workflow_run_id": "wf_run_source",
        "workflow_id": "wf_demo",
        "producer_stage_id": "stage_vector",
        "producer_stage_kind": "pipeline_execution",
        "artifact_path": "pipeline/vector_payload.jsonl",
        "content_sha256": "3" * 64,
        "logical_sha256": None,
        "media_type": "application/jsonl",
        "size_bytes": 200,
    }
    replay_manifest: ArtifactRegistryEntryV1 = {
        "schema_version": 1,
        "artifact_id": "artifact_replay_manifest",
        "artifact_kind": "controlled_workflow_manifest",
        "artifact_role": "manifest",
        "workflow_run_id": "wf_run_replay",
        "workflow_id": "wf_demo",
        "producer_stage_id": None,
        "producer_stage_kind": None,
        "artifact_path": "controlled_workflow_manifest.json",
        "content_sha256": "4" * 64,
        "logical_sha256": "5" * 64,
        "media_type": "application/json",
        "size_bytes": 100,
    }
    edges: list[ArtifactLineageEdgeV1] = [
        {
            "schema_version": 1,
            "edge_id": "edge_source_chain",
            "source_artifact_id": "artifact_source_manifest",
            "target_artifact_id": "artifact_source_output",
            "relation_type": "derived_from",
            "workflow_run_id": "wf_run_source",
            "workflow_id": "wf_demo",
            "stage_id": "stage_vector",
        },
        {
            "schema_version": 1,
            "edge_id": "edge_replay_link",
            "source_artifact_id": "artifact_source_manifest",
            "target_artifact_id": "artifact_replay_manifest",
            "relation_type": "replay_of",
            "workflow_run_id": "wf_run_replay",
            "workflow_id": "wf_demo",
            "stage_id": None,
        },
    ]
    source_lineage: WorkflowRunLineageV1 = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_source",
        "workflow_id": "wf_demo",
        "source_workflow_run_id": None,
        "lineage_kind": "source_run",
        "artifact_ids": ["artifact_source_manifest", "artifact_source_output"],
        "edge_ids": ["edge_source_chain"],
        "stage_ids": ["stage_vector"],
        "root_artifact_ids": ["artifact_source_manifest"],
        "final_artifact_ids": ["artifact_source_output"],
        "lineage_sha256": "0" * 64,
    }
    source_lineage["lineage_sha256"] = build_workflow_run_lineage_sha256_v1(lineage=source_lineage)
    replay_lineage: WorkflowRunLineageV1 = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_replay",
        "workflow_id": "wf_demo",
        "source_workflow_run_id": "wf_run_source",
        "lineage_kind": "replay_run",
        "artifact_ids": ["artifact_replay_manifest"],
        "edge_ids": ["edge_replay_link"],
        "stage_ids": [],
        "root_artifact_ids": ["artifact_replay_manifest"],
        "final_artifact_ids": ["artifact_replay_manifest"],
        "lineage_sha256": "0" * 64,
    }
    replay_lineage["lineage_sha256"] = build_workflow_run_lineage_sha256_v1(lineage=replay_lineage)
    registry: ArtifactRegistryIndexV1 = {
        "schema_version": 1,
        "registry_id": "registry_demo",
        "workflow_id": "wf_demo",
        "workflow_run_ids": ["wf_run_source", "wf_run_replay"],
        "artifacts": [source_manifest, source_output, replay_manifest],
        "edges": edges,
        "run_lineages": [source_lineage, replay_lineage],
        "registry_sha256": "0" * 64,
    }
    registry["registry_sha256"] = build_artifact_registry_sha256_v1(registry=registry)
    return registry


def test_artifact_lineage_policy_verifies_and_queries_registry() -> None:
    registry = _registry()

    verification = verify_artifact_registry_index_v1(registry=registry)
    by_run = query_artifact_lineage_v1(
        registry=registry,
        query={
            "schema_version": 1,
            "query_id": "q_run",
            "registry_id": "registry_demo",
            "query_kind": "artifacts_by_run",
            "workflow_run_id": "wf_run_source",
            "artifact_id": None,
            "artifact_kind": None,
        },
    )
    parents = query_artifact_lineage_v1(
        registry=registry,
        query={
            "schema_version": 1,
            "query_id": "q_parent",
            "registry_id": "registry_demo",
            "query_kind": "parents_of_artifact",
            "workflow_run_id": None,
            "artifact_id": "artifact_source_output",
            "artifact_kind": None,
        },
    )
    replay_links = query_artifact_lineage_v1(
        registry=registry,
        query={
            "schema_version": 1,
            "query_id": "q_replay",
            "registry_id": "registry_demo",
            "query_kind": "replay_links",
            "workflow_run_id": None,
            "artifact_id": None,
            "artifact_kind": None,
        },
    )

    assert verification["ok"] is True
    assert by_run["ok"] is True
    assert "artifact_source_output" in by_run["result_artifact_ids"]
    assert parents["result_artifact_ids"] == ["artifact_source_manifest"]
    assert replay_links["result_edge_ids"] == ["edge_replay_link"]


def test_artifact_lineage_policy_rejects_missing_references() -> None:
    registry = _registry()
    registry["edges"][0]["target_artifact_id"] = "artifact_missing"
    registry["registry_sha256"] = build_artifact_registry_sha256_v1(registry=registry)

    verification = verify_artifact_registry_index_v1(registry=registry)

    assert verification["ok"] is False
    assert verification["edge_references_ok"] is False
    assert "missing_edge_artifact_reference" in verification["errors"]

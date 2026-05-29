from __future__ import annotations

import hashlib
import json

from zephyr_core.contracts.v2.artifact_registry_contracts import (
    ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
    ArtifactLineageQueryResultV1,
    ArtifactLineageQueryV1,
    ArtifactLineageVerificationV1,
    ArtifactRegistryIndexV1,
    WorkflowRunLineageV1,
    validate_artifact_lineage_query_result_v1,
    validate_artifact_lineage_query_v1,
    validate_artifact_lineage_verification_v1,
    validate_artifact_registry_index_v1,
    validate_workflow_run_lineage_v1,
)


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def build_artifact_lineage_edge_id_v1(
    *,
    source_artifact_id: str,
    target_artifact_id: str,
    relation_type: str,
    workflow_run_id: str,
    stage_id: str | None = None,
) -> str:
    material = {
        "source_artifact_id": source_artifact_id,
        "target_artifact_id": target_artifact_id,
        "relation_type": relation_type,
        "workflow_run_id": workflow_run_id,
        "stage_id": stage_id,
    }
    return f"edge_{_sha256_text(_canonical_json_text(material))[:24]}"


def build_workflow_run_lineage_sha256_v1(
    *,
    lineage: WorkflowRunLineageV1,
) -> str:
    validated = validate_workflow_run_lineage_v1(lineage)
    material = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": validated["workflow_run_id"],
        "workflow_id": validated["workflow_id"],
        "source_workflow_run_id": validated["source_workflow_run_id"],
        "lineage_kind": validated["lineage_kind"],
        "artifact_ids": validated["artifact_ids"],
        "edge_ids": validated["edge_ids"],
        "stage_ids": validated["stage_ids"],
        "root_artifact_ids": validated["root_artifact_ids"],
        "final_artifact_ids": validated["final_artifact_ids"],
        "metadata": validated.get("metadata"),
    }
    return _sha256_text(_canonical_json_text(material))


def build_artifact_registry_sha256_v1(
    *,
    registry: ArtifactRegistryIndexV1,
) -> str:
    validated = validate_artifact_registry_index_v1(registry)
    material = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": validated["registry_id"],
        "workflow_id": validated["workflow_id"],
        "workflow_run_ids": validated["workflow_run_ids"],
        "artifacts": validated["artifacts"],
        "edges": validated["edges"],
        "run_lineages": validated["run_lineages"],
        "metadata": validated.get("metadata"),
    }
    return _sha256_text(_canonical_json_text(material))


def verify_artifact_registry_index_v1(
    *,
    registry: ArtifactRegistryIndexV1,
) -> ArtifactLineageVerificationV1:
    validated = validate_artifact_registry_index_v1(registry)
    artifact_ids = {entry["artifact_id"] for entry in validated["artifacts"]}
    edge_ids = {edge["edge_id"] for edge in validated["edges"]}
    run_ids = set(validated["workflow_run_ids"])
    warnings: list[str] = []
    errors: list[str] = []

    artifact_hashes_ok = validated["registry_sha256"] == build_artifact_registry_sha256_v1(
        registry=validated
    )
    edge_references_ok = True
    for edge in validated["edges"]:
        if (
            edge["source_artifact_id"] not in artifact_ids
            or edge["target_artifact_id"] not in artifact_ids
        ):
            edge_references_ok = False
            errors.append("missing_edge_artifact_reference")
            break

    run_lineages_ok = True
    replay_links_ok = True
    artifact_run_lookup = {
        entry["artifact_id"]: entry["workflow_run_id"] for entry in validated["artifacts"]
    }
    for lineage in validated["run_lineages"]:
        expected_sha256 = build_workflow_run_lineage_sha256_v1(lineage=lineage)
        if lineage["lineage_sha256"] != expected_sha256:
            run_lineages_ok = False
            errors.append("lineage_sha256_mismatch")
            break
        if lineage["workflow_run_id"] not in run_ids:
            run_lineages_ok = False
            errors.append("lineage_run_not_indexed")
            break
        if not set(lineage["artifact_ids"]).issubset(artifact_ids):
            run_lineages_ok = False
            errors.append("lineage_artifact_reference_missing")
            break
        if not set(lineage["edge_ids"]).issubset(edge_ids):
            run_lineages_ok = False
            errors.append("lineage_edge_reference_missing")
            break
        if lineage["lineage_kind"] == "replay_run":
            source_run_id = lineage["source_workflow_run_id"]
            if source_run_id is None:
                replay_links_ok = False
                errors.append("replay_lineage_missing_source_run")
                break
            has_replay_edge = any(
                edge["relation_type"] == "replay_of"
                and artifact_run_lookup.get(edge["source_artifact_id"]) == source_run_id
                and artifact_run_lookup.get(edge["target_artifact_id"])
                == lineage["workflow_run_id"]
                for edge in validated["edges"]
            )
            if not has_replay_edge:
                replay_links_ok = False
                errors.append("missing_replay_of_edge")
                break

    ok = artifact_hashes_ok and edge_references_ok and run_lineages_ok and replay_links_ok
    return validate_artifact_lineage_verification_v1(
        {
            "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "registry_id": validated["registry_id"],
            "workflow_id": validated["workflow_id"],
            "ok": ok,
            "registry_present": True,
            "lineage_present": True,
            "artifact_hashes_ok": artifact_hashes_ok,
            "edge_references_ok": edge_references_ok,
            "run_lineages_ok": run_lineages_ok,
            "replay_links_ok": replay_links_ok,
            "warnings": warnings,
            "errors": errors,
        }
    )


def query_artifact_lineage_v1(
    *,
    registry: ArtifactRegistryIndexV1,
    query: ArtifactLineageQueryV1,
) -> ArtifactLineageQueryResultV1:
    validated_registry = validate_artifact_registry_index_v1(registry)
    validated_query = validate_artifact_lineage_query_v1(query)
    result_artifact_ids: list[str] = []
    result_edge_ids: list[str] = []
    result_run_ids: list[str] = []
    errors: list[str] = []

    if validated_query["registry_id"] != validated_registry["registry_id"]:
        errors.append("registry_id_mismatch")
    else:
        kind = validated_query["query_kind"]
        if kind == "artifacts_by_run":
            run_id = validated_query["workflow_run_id"]
            if run_id is None:
                errors.append("workflow_run_id_required")
            else:
                result_artifact_ids = [
                    entry["artifact_id"]
                    for entry in validated_registry["artifacts"]
                    if entry["workflow_run_id"] == run_id
                ]
                result_run_ids = [run_id] if result_artifact_ids else []
        elif kind == "artifacts_by_kind":
            artifact_kind = validated_query["artifact_kind"]
            if artifact_kind is None:
                errors.append("artifact_kind_required")
            else:
                result_artifact_ids = [
                    entry["artifact_id"]
                    for entry in validated_registry["artifacts"]
                    if entry["artifact_kind"] == artifact_kind
                ]
                result_run_ids = sorted(
                    {
                        entry["workflow_run_id"]
                        for entry in validated_registry["artifacts"]
                        if entry["artifact_kind"] == artifact_kind
                    }
                )
        elif kind == "parents_of_artifact":
            artifact_id = validated_query["artifact_id"]
            if artifact_id is None:
                errors.append("artifact_id_required")
            else:
                parent_edges = [
                    edge
                    for edge in validated_registry["edges"]
                    if edge["target_artifact_id"] == artifact_id
                ]
                result_edge_ids = [edge["edge_id"] for edge in parent_edges]
                result_artifact_ids = [edge["source_artifact_id"] for edge in parent_edges]
                result_run_ids = sorted({edge["workflow_run_id"] for edge in parent_edges})
        elif kind == "children_of_artifact":
            artifact_id = validated_query["artifact_id"]
            if artifact_id is None:
                errors.append("artifact_id_required")
            else:
                child_edges = [
                    edge
                    for edge in validated_registry["edges"]
                    if edge["source_artifact_id"] == artifact_id
                ]
                result_edge_ids = [edge["edge_id"] for edge in child_edges]
                result_artifact_ids = [edge["target_artifact_id"] for edge in child_edges]
                result_run_ids = sorted({edge["workflow_run_id"] for edge in child_edges})
        elif kind == "run_lineage":
            run_id = validated_query["workflow_run_id"]
            if run_id is None:
                errors.append("workflow_run_id_required")
            else:
                lineages = [
                    lineage
                    for lineage in validated_registry["run_lineages"]
                    if lineage["workflow_run_id"] == run_id
                ]
                result_artifact_ids = [
                    artifact_id for lineage in lineages for artifact_id in lineage["artifact_ids"]
                ]
                result_edge_ids = [
                    edge_id for lineage in lineages for edge_id in lineage["edge_ids"]
                ]
                result_run_ids = [lineage["workflow_run_id"] for lineage in lineages]
        elif kind == "replay_links":
            replay_edges = [
                edge for edge in validated_registry["edges"] if edge["relation_type"] == "replay_of"
            ]
            result_edge_ids = [edge["edge_id"] for edge in replay_edges]
            result_artifact_ids = [
                artifact_id
                for edge in replay_edges
                for artifact_id in (edge["source_artifact_id"], edge["target_artifact_id"])
            ]
            result_run_ids = sorted({edge["workflow_run_id"] for edge in replay_edges})

    return validate_artifact_lineage_query_result_v1(
        {
            "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "query_id": validated_query["query_id"],
            "ok": not errors,
            "result_artifact_ids": result_artifact_ids,
            "result_edge_ids": result_edge_ids,
            "result_run_ids": result_run_ids,
            "message": "Artifact lineage query completed."
            if not errors
            else "Artifact lineage query failed.",
            "errors": errors,
        }
    )


__all__ = [
    "build_artifact_lineage_edge_id_v1",
    "build_workflow_run_lineage_sha256_v1",
    "build_artifact_registry_sha256_v1",
    "verify_artifact_registry_index_v1",
    "query_artifact_lineage_v1",
]

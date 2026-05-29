from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ArtifactRegistryRoleV1 = Literal[
    "input",
    "intermediate",
    "output",
    "manifest",
    "result",
    "evidence",
    "registry",
    "lineage",
]
ArtifactLineageRelationTypeV1 = Literal[
    "produced_from",
    "consumed_by",
    "produced_by_stage",
    "included_in_bundle",
    "verified_by",
    "replay_of",
    "derived_from",
]
ArtifactLineageQueryKindV1 = Literal[
    "artifacts_by_run",
    "artifacts_by_kind",
    "parents_of_artifact",
    "children_of_artifact",
    "run_lineage",
    "replay_links",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_ROLE_VALUES = {
    "input",
    "intermediate",
    "output",
    "manifest",
    "result",
    "evidence",
    "registry",
    "lineage",
}
_RELATION_TYPE_VALUES = {
    "produced_from",
    "consumed_by",
    "produced_by_stage",
    "included_in_bundle",
    "verified_by",
    "replay_of",
    "derived_from",
}
_QUERY_KIND_VALUES = {
    "artifacts_by_run",
    "artifacts_by_kind",
    "parents_of_artifact",
    "children_of_artifact",
    "run_lineage",
    "replay_links",
}
_BUILD_STATUS_VALUES = {"success", "failed", "partial"}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")


class ArtifactRegistryEntryV1(TypedDict):
    schema_version: Literal[1]
    artifact_id: str
    artifact_kind: str
    artifact_role: ArtifactRegistryRoleV1
    workflow_run_id: str
    workflow_id: str
    producer_stage_id: str | None
    producer_stage_kind: str | None
    artifact_path: str
    content_sha256: str
    logical_sha256: str | None
    media_type: str | None
    size_bytes: int | None
    metadata: NotRequired[dict[str, Any]]


class ArtifactLineageEdgeV1(TypedDict):
    schema_version: Literal[1]
    edge_id: str
    source_artifact_id: str
    target_artifact_id: str
    relation_type: ArtifactLineageRelationTypeV1
    workflow_run_id: str
    workflow_id: str
    stage_id: str | None
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunLineageV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    source_workflow_run_id: str | None
    lineage_kind: Literal["source_run", "replay_run", "derived_run"]
    artifact_ids: list[str]
    edge_ids: list[str]
    stage_ids: list[str]
    root_artifact_ids: list[str]
    final_artifact_ids: list[str]
    lineage_sha256: str
    metadata: NotRequired[dict[str, Any]]


class ArtifactRegistryIndexV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    workflow_id: str
    workflow_run_ids: list[str]
    artifacts: list[ArtifactRegistryEntryV1]
    edges: list[ArtifactLineageEdgeV1]
    run_lineages: list[WorkflowRunLineageV1]
    registry_sha256: str
    metadata: NotRequired[dict[str, Any]]


class ArtifactRegistryBuildRequestV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    workflow_id: str
    run_dirs: list[str]
    output_dir: str
    include_replay_links: bool
    allow_missing_optional_evidence: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class ArtifactRegistryBuildResultV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    workflow_id: str
    status: Literal["success", "failed", "partial"]
    artifact_registry_path: str | None
    run_lineage_path: str | None
    registry_index: ArtifactRegistryIndexV1 | None
    artifact_count: int
    edge_count: int
    run_lineage_count: int
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class ArtifactLineageQueryV1(TypedDict):
    schema_version: Literal[1]
    query_id: str
    registry_id: str
    query_kind: ArtifactLineageQueryKindV1
    workflow_run_id: str | None
    artifact_id: str | None
    artifact_kind: str | None
    metadata: NotRequired[dict[str, Any]]


class ArtifactLineageQueryResultV1(TypedDict):
    schema_version: Literal[1]
    query_id: str
    ok: bool
    result_artifact_ids: list[str]
    result_edge_ids: list[str]
    result_run_ids: list[str]
    message: str
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class ArtifactLineageVerificationV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    workflow_id: str
    ok: bool
    registry_present: bool
    lineage_present: bool
    artifact_hashes_ok: bool
    edge_references_ok: bool
    run_lineages_ok: bool
    replay_links_ok: bool
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Artifact registry field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Artifact registry field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Artifact registry field '{key}' must be a boolean")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Artifact registry field '{key}' must be an integer or null")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Artifact registry field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Artifact registry field '{key}' must be a list")
    items: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Artifact registry field '{key}' entries must be objects")
        items.append(cast("Mapping[str, object]", item))
    return items


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Artifact registry field '{key}' must be a list")
    items: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Artifact registry field '{key}' entries must be strings")
        if not item.strip():
            raise ValueError(f"Artifact registry field '{key}' entries must be non-empty")
        items.append(item)
    return items


def _validate_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Artifact registry field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Artifact registry field '{key}' must not contain secret-like data")
    return metadata


def _validate_message(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if _contains_secret_like_data(value):
        raise ValueError(f"Artifact registry field '{field_name}' must not contain secrets")
    return value


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"Artifact registry field '{field_name}' must be path-safe")
    return value


def _validate_sha256(value: str, *, field_name: str) -> str:
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(f"Artifact registry field '{field_name}' must be lowercase sha256")
    return value


def _validate_unique_ids(values: list[str], *, field_name: str) -> None:
    if len(values) != len(set(values)):
        raise ValueError(f"Artifact registry field '{field_name}' must not contain duplicates")


def validate_artifact_registry_entry_v1(
    payload: Mapping[str, object],
) -> ArtifactRegistryEntryV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact registry entry schema_version must be 1")
    artifact_role = payload.get("artifact_role")
    if artifact_role not in _ARTIFACT_ROLE_VALUES:
        raise ValueError("Artifact registry entry artifact_role must be supported")
    artifact_path = _require_str(payload, "artifact_path")
    if not artifact_path.strip():
        raise ValueError("Artifact registry entry artifact_path must be non-empty")
    entry: ArtifactRegistryEntryV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "artifact_id": _validate_safe_id(
            _require_str(payload, "artifact_id"), field_name="artifact_id"
        ),
        "artifact_kind": _require_str(payload, "artifact_kind"),
        "artifact_role": cast("ArtifactRegistryRoleV1", artifact_role),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "producer_stage_id": _require_optional_str(payload, "producer_stage_id"),
        "producer_stage_kind": _require_optional_str(payload, "producer_stage_kind"),
        "artifact_path": artifact_path,
        "content_sha256": _validate_sha256(
            _require_str(payload, "content_sha256"),
            field_name="content_sha256",
        ),
        "logical_sha256": _require_optional_str(payload, "logical_sha256"),
        "media_type": _require_optional_str(payload, "media_type"),
        "size_bytes": _require_optional_int(payload, "size_bytes"),
    }
    if entry["logical_sha256"] is not None:
        _validate_sha256(entry["logical_sha256"], field_name="logical_sha256")
    if entry["size_bytes"] is not None and entry["size_bytes"] < 0:
        raise ValueError("Artifact registry entry size_bytes must be >= 0")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        entry["metadata"] = metadata
    return entry


def validate_artifact_lineage_edge_v1(
    payload: Mapping[str, object],
) -> ArtifactLineageEdgeV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact lineage edge schema_version must be 1")
    relation_type = payload.get("relation_type")
    if relation_type not in _RELATION_TYPE_VALUES:
        raise ValueError("Artifact lineage edge relation_type must be supported")
    edge: ArtifactLineageEdgeV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "edge_id": _validate_safe_id(_require_str(payload, "edge_id"), field_name="edge_id"),
        "source_artifact_id": _validate_safe_id(
            _require_str(payload, "source_artifact_id"),
            field_name="source_artifact_id",
        ),
        "target_artifact_id": _validate_safe_id(
            _require_str(payload, "target_artifact_id"),
            field_name="target_artifact_id",
        ),
        "relation_type": cast("ArtifactLineageRelationTypeV1", relation_type),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "stage_id": _require_optional_str(payload, "stage_id"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        edge["metadata"] = metadata
    return edge


def validate_workflow_run_lineage_v1(
    payload: Mapping[str, object],
) -> WorkflowRunLineageV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run lineage schema_version must be 1")
    lineage_kind = payload.get("lineage_kind")
    if lineage_kind not in {"source_run", "replay_run", "derived_run"}:
        raise ValueError("Workflow run lineage lineage_kind must be supported")
    lineage: WorkflowRunLineageV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "source_workflow_run_id": _require_optional_str(payload, "source_workflow_run_id"),
        "lineage_kind": cast('Literal["source_run", "replay_run", "derived_run"]', lineage_kind),
        "artifact_ids": _require_str_list(payload, "artifact_ids"),
        "edge_ids": _require_str_list(payload, "edge_ids"),
        "stage_ids": _require_str_list(payload, "stage_ids"),
        "root_artifact_ids": _require_str_list(payload, "root_artifact_ids"),
        "final_artifact_ids": _require_str_list(payload, "final_artifact_ids"),
        "lineage_sha256": _validate_sha256(
            _require_str(payload, "lineage_sha256"),
            field_name="lineage_sha256",
        ),
    }
    for field_name in (
        "artifact_ids",
        "edge_ids",
        "stage_ids",
        "root_artifact_ids",
        "final_artifact_ids",
    ):
        _validate_unique_ids(lineage[field_name], field_name=field_name)
    metadata = _validate_metadata(payload)
    if metadata is not None:
        lineage["metadata"] = metadata
    return lineage


def validate_artifact_registry_index_v1(
    payload: Mapping[str, object],
) -> ArtifactRegistryIndexV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact registry index schema_version must be 1")
    artifacts = [
        validate_artifact_registry_entry_v1(item)
        for item in _require_mapping_list(payload, "artifacts")
    ]
    edges = [
        validate_artifact_lineage_edge_v1(item) for item in _require_mapping_list(payload, "edges")
    ]
    run_lineages = [
        validate_workflow_run_lineage_v1(item)
        for item in _require_mapping_list(payload, "run_lineages")
    ]
    registry: ArtifactRegistryIndexV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "workflow_run_ids": _require_str_list(payload, "workflow_run_ids"),
        "artifacts": artifacts,
        "edges": edges,
        "run_lineages": run_lineages,
        "registry_sha256": _validate_sha256(
            _require_str(payload, "registry_sha256"),
            field_name="registry_sha256",
        ),
    }
    _validate_unique_ids(registry["workflow_run_ids"], field_name="workflow_run_ids")
    _validate_unique_ids([item["artifact_id"] for item in artifacts], field_name="artifacts")
    _validate_unique_ids([item["edge_id"] for item in edges], field_name="edges")
    _validate_unique_ids(
        [item["workflow_run_id"] for item in run_lineages], field_name="run_lineages"
    )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        registry["metadata"] = metadata
    return registry


def validate_artifact_registry_build_request_v1(
    payload: Mapping[str, object],
) -> ArtifactRegistryBuildRequestV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact registry build request schema_version must be 1")
    request: ArtifactRegistryBuildRequestV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "run_dirs": _require_str_list(payload, "run_dirs"),
        "output_dir": _require_str(payload, "output_dir"),
        "include_replay_links": _require_bool(payload, "include_replay_links"),
        "allow_missing_optional_evidence": _require_bool(
            payload, "allow_missing_optional_evidence"
        ),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if request["allow_network"] or request["allow_credentials"] or request["allow_live_remote"]:
        raise ValueError("Artifact registry build request live or network flags are not allowed")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_artifact_registry_build_result_v1(
    payload: Mapping[str, object],
) -> ArtifactRegistryBuildResultV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact registry build result schema_version must be 1")
    status = payload.get("status")
    if status not in _BUILD_STATUS_VALUES:
        raise ValueError("Artifact registry build result status must be supported")
    registry_value = payload.get("registry_index")
    result: ArtifactRegistryBuildResultV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "status": cast('Literal["success", "failed", "partial"]', status),
        "artifact_registry_path": _require_optional_str(payload, "artifact_registry_path"),
        "run_lineage_path": _require_optional_str(payload, "run_lineage_path"),
        "registry_index": (
            None
            if registry_value is None
            else validate_artifact_registry_index_v1(_require_mapping(payload, "registry_index"))
        ),
        "artifact_count": _require_optional_int(payload, "artifact_count") or 0,
        "edge_count": _require_optional_int(payload, "edge_count") or 0,
        "run_lineage_count": _require_optional_int(payload, "run_lineage_count") or 0,
        "error_code": _validate_message(
            _require_optional_str(payload, "error_code"), field_name="error_code"
        ),
        "error_message": _validate_message(
            _require_optional_str(payload, "error_message"), field_name="error_message"
        ),
    }
    for field_name in ("artifact_count", "edge_count", "run_lineage_count"):
        if result[field_name] < 0:
            raise ValueError(f"Artifact registry build result {field_name} must be >= 0")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_artifact_lineage_query_v1(
    payload: Mapping[str, object],
) -> ArtifactLineageQueryV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact lineage query schema_version must be 1")
    query_kind = payload.get("query_kind")
    if query_kind not in _QUERY_KIND_VALUES:
        raise ValueError("Artifact lineage query query_kind must be supported")
    query: ArtifactLineageQueryV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "query_id": _validate_safe_id(_require_str(payload, "query_id"), field_name="query_id"),
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "query_kind": cast("ArtifactLineageQueryKindV1", query_kind),
        "workflow_run_id": _require_optional_str(payload, "workflow_run_id"),
        "artifact_id": _require_optional_str(payload, "artifact_id"),
        "artifact_kind": _require_optional_str(payload, "artifact_kind"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        query["metadata"] = metadata
    return query


def validate_artifact_lineage_query_result_v1(
    payload: Mapping[str, object],
) -> ArtifactLineageQueryResultV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact lineage query result schema_version must be 1")
    result: ArtifactLineageQueryResultV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "query_id": _validate_safe_id(_require_str(payload, "query_id"), field_name="query_id"),
        "ok": _require_bool(payload, "ok"),
        "result_artifact_ids": _require_str_list(payload, "result_artifact_ids"),
        "result_edge_ids": _require_str_list(payload, "result_edge_ids"),
        "result_run_ids": _require_str_list(payload, "result_run_ids"),
        "message": cast(
            "str",
            _validate_message(_require_str(payload, "message"), field_name="message"),
        ),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_artifact_lineage_verification_v1(
    payload: Mapping[str, object],
) -> ArtifactLineageVerificationV1:
    if payload.get("schema_version") != ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact lineage verification schema_version must be 1")
    verification: ArtifactLineageVerificationV1 = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "ok": _require_bool(payload, "ok"),
        "registry_present": _require_bool(payload, "registry_present"),
        "lineage_present": _require_bool(payload, "lineage_present"),
        "artifact_hashes_ok": _require_bool(payload, "artifact_hashes_ok"),
        "edge_references_ok": _require_bool(payload, "edge_references_ok"),
        "run_lineages_ok": _require_bool(payload, "run_lineages_ok"),
        "replay_links_ok": _require_bool(payload, "replay_links_ok"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        verification["metadata"] = metadata
    return verification


__all__ = [
    "ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION",
    "ArtifactRegistryEntryV1",
    "ArtifactLineageEdgeV1",
    "WorkflowRunLineageV1",
    "ArtifactRegistryIndexV1",
    "ArtifactRegistryBuildRequestV1",
    "ArtifactRegistryBuildResultV1",
    "ArtifactLineageQueryV1",
    "ArtifactLineageQueryResultV1",
    "ArtifactLineageVerificationV1",
    "validate_artifact_registry_entry_v1",
    "validate_artifact_lineage_edge_v1",
    "validate_workflow_run_lineage_v1",
    "validate_artifact_registry_index_v1",
    "validate_artifact_registry_build_request_v1",
    "validate_artifact_registry_build_result_v1",
    "validate_artifact_lineage_query_v1",
    "validate_artifact_lineage_query_result_v1",
    "validate_artifact_lineage_verification_v1",
]

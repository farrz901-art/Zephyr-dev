from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    validate_pipeline_input_artifact_v1,
)

CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ControlledWorkflowInputKindV1 = Literal[
    "pipeline_input_artifact",
    "src1_inline_text_documents",
    "src1_inline_partition_elements",
    "src1_inline_chunks",
    "src1_existing_chunk_records",
    "src2_local_text_file_partition",
    "src2_local_markdown_file_partition",
]
ControlledWorkflowLaneSourceKindV1 = Literal[
    "planning_diagnostic",
    "compiled_workflow",
    "manual_static_lane",
]
ControlledWorkflowDestinationIdV1 = Literal["local_vector", "fake_remote_vector"]
ControlledWorkflowProviderModeV1 = Literal["deterministic_local", "fake_semantic"]
ControlledWorkflowStageKindV1 = Literal[
    "source_artifact",
    "file_partition",
    "pipeline_bridge",
    "pipeline_execution",
]

_INPUT_KIND_VALUES = {
    "pipeline_input_artifact",
    "src1_inline_text_documents",
    "src1_inline_partition_elements",
    "src1_inline_chunks",
    "src1_existing_chunk_records",
    "src2_local_text_file_partition",
    "src2_local_markdown_file_partition",
}
_SOURCE_KIND_VALUES = {"planning_diagnostic", "compiled_workflow", "manual_static_lane"}
_DESTINATION_VALUES = {"local_vector", "fake_remote_vector"}
_PROVIDER_MODE_VALUES = {"deterministic_local", "fake_semantic"}
_STAGE_KIND_VALUES = {
    "source_artifact",
    "file_partition",
    "pipeline_bridge",
    "pipeline_execution",
}
_STATUS_VALUES = {"success", "failed", "skipped"}
_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-", "bearer ")


class ControlledWorkflowInputV1(TypedDict):
    schema_version: Literal[1]
    input_kind: ControlledWorkflowInputKindV1
    source_id: str
    payload: dict[str, Any] | list[dict[str, Any]] | None
    path: str | None
    artifact_id: str | None
    metadata: NotRequired[dict[str, Any]]


class ControlledWorkflowLaneSpecV1(TypedDict):
    schema_version: Literal[1]
    lane_id: str
    source_kind: ControlledWorkflowLaneSourceKindV1
    selected_modules: list[str]
    destination_id: ControlledWorkflowDestinationIdV1
    final_output: Literal["vector_payload"]
    provider_mode: ControlledWorkflowProviderModeV1
    contract_path_reachable: bool
    module_runtime_ready: bool
    destination_runtime_ready: bool
    metadata: NotRequired[dict[str, Any]]


class ControlledWorkflowRunSpecV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    mode: Literal["controlled_local"]
    input: ControlledWorkflowInputV1
    lane: ControlledWorkflowLaneSpecV1
    output_dir: str
    fail_fast: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class ControlledWorkflowStageResultV1(TypedDict):
    schema_version: Literal[1]
    stage_id: str
    stage_kind: ControlledWorkflowStageKindV1
    status: Literal["success", "failed", "skipped"]
    output_artifact_kind: str | None
    output_artifact_id: str | None
    output_ref: str | None
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class ControlledWorkflowRunManifestV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    mode: Literal["controlled_local"]
    status: Literal["success", "failed", "partial"]
    input_kind: str
    lane_id: str
    destination_id: str
    provider_mode: str
    final_artifact_kind: str | None
    stage_count: int
    succeeded_stages: int
    failed_stages: int
    skipped_stages: int
    result_sha256: str
    stage_result_sha256: str
    metadata: NotRequired[dict[str, Any]]


class ControlledWorkflowRunResultV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    status: Literal["success", "failed", "partial"]
    final_artifact_kind: str | None
    final_payload_ref: str | None
    stage_results: list[ControlledWorkflowStageResultV1]
    manifest: ControlledWorkflowRunManifestV1
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


def canonical_controlled_workflow_json_v1(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_controlled_workflow_text_v1(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return lowered.startswith(_SECRET_VALUE_PREFIXES) or any(
            marker in lowered
            for marker in ("api_key", "password", "authorization", "bearer ", "secret token")
        )
    return False


def _validate_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Controlled workflow runner field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(
            f"Controlled workflow runner field '{key}' must not contain secret-like data"
        )
    return metadata


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Controlled workflow runner field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Controlled workflow runner field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Controlled workflow runner field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Controlled workflow runner field '{key}' must be an integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Controlled workflow runner field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Controlled workflow runner field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Controlled workflow runner field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Controlled workflow runner field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Controlled workflow runner field '{key}' entries must be strings")
        if not item.strip():
            raise ValueError(f"Controlled workflow runner field '{key}' entries must be non-empty")
        values.append(item)
    return values


def _validate_message(value: str, *, field_name: str) -> str:
    if _contains_secret_like_data(value):
        raise ValueError(
            f"Controlled workflow runner field '{field_name}' must not contain secrets"
        )
    return value


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            f"Controlled workflow runner field '{field_name}' must be lowercase sha256"
        )


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(
            f"Controlled workflow runner field '{field_name}' must be non-empty and path-safe"
        )
    return value


def _normalized_modules(values: list[str]) -> list[str]:
    return sorted(set(values))


def _path_allowed_for_input_kind(input_kind: str) -> bool:
    return input_kind in {
        "src2_local_text_file_partition",
        "src2_local_markdown_file_partition",
    }


def _artifact_kind_for_input(input_value: ControlledWorkflowInputV1) -> str:
    input_kind = input_value["input_kind"]
    if input_kind == "pipeline_input_artifact":
        payload = input_value["payload"]
        if not isinstance(payload, Mapping):
            raise TypeError(
                "pipeline_input_artifact payload must be a PipelineInputArtifactV1 object"
            )
        validated = validate_pipeline_input_artifact_v1(cast("Mapping[str, object]", payload))
        if (
            input_value["artifact_id"] is not None
            and input_value["artifact_id"] != validated["artifact_id"]
        ):
            raise ValueError(
                "Controlled workflow runner pipeline_input_artifact artifact_id must match "
                "payload artifact_id"
            )
        return validated["artifact_kind"]
    return {
        "src1_inline_text_documents": "text_documents",
        "src1_inline_partition_elements": "partition_elements",
        "src1_inline_chunks": "chunks",
        "src1_existing_chunk_records": "chunks",
        "src2_local_text_file_partition": "partition_elements",
        "src2_local_markdown_file_partition": "partition_elements",
    }[input_kind]


def _expected_modules_for_artifact_kind(artifact_kind: str) -> list[str]:
    if artifact_kind == "chunks":
        return ["embedder", "vector_stager"]
    if artifact_kind in {"partition_elements", "text_documents"}:
        return ["chunker", "embedder", "vector_stager"]
    raise ValueError(
        "Controlled workflow runner supports only chunks, partition_elements, and text_documents"
    )


def validate_controlled_workflow_input_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowInputV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow input schema_version must be 1")
    input_kind = payload.get("input_kind")
    if input_kind not in _INPUT_KIND_VALUES:
        raise ValueError("Controlled workflow input input_kind must be a supported value")
    normalized: ControlledWorkflowInputV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "input_kind": cast("ControlledWorkflowInputKindV1", input_kind),
        "source_id": _validate_safe_id(_require_str(payload, "source_id"), field_name="source_id"),
        "payload": cast("dict[str, Any] | list[dict[str, Any]] | None", payload.get("payload")),
        "path": _require_optional_str(payload, "path"),
        "artifact_id": _require_optional_str(payload, "artifact_id"),
    }
    if normalized["path"] is not None and not _path_allowed_for_input_kind(
        normalized["input_kind"]
    ):
        raise ValueError(
            "Controlled workflow input path is allowed only for SRC2 local text/markdown "
            "file inputs"
        )
    if normalized["path"] is None and _path_allowed_for_input_kind(normalized["input_kind"]):
        raise ValueError("Controlled workflow input path is required for SRC2 local file inputs")
    if normalized["input_kind"] == "pipeline_input_artifact":
        if not isinstance(normalized["payload"], Mapping):
            raise TypeError(
                "Controlled workflow input pipeline_input_artifact payload must be an object"
            )
        validate_pipeline_input_artifact_v1(cast("Mapping[str, object]", normalized["payload"]))
    elif normalized["payload"] is None and not _path_allowed_for_input_kind(
        normalized["input_kind"]
    ):
        raise ValueError("Controlled workflow input payload is required for non-SRC2 input kinds")
    if normalized["payload"] is not None and _contains_secret_like_data(normalized["payload"]):
        raise ValueError("Controlled workflow input payload must not contain secret-like data")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        normalized["metadata"] = metadata
    return normalized


def validate_controlled_workflow_lane_spec_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowLaneSpecV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow lane spec schema_version must be 1")
    source_kind = payload.get("source_kind")
    if source_kind not in _SOURCE_KIND_VALUES:
        raise ValueError("Controlled workflow lane source_kind must be a supported value")
    destination_id = payload.get("destination_id")
    if destination_id not in _DESTINATION_VALUES:
        raise ValueError(
            "Controlled workflow lane destination_id must be local_vector or fake_remote_vector"
        )
    provider_mode = payload.get("provider_mode")
    if provider_mode not in _PROVIDER_MODE_VALUES:
        raise ValueError(
            "Controlled workflow lane provider_mode must be deterministic_local or fake_semantic"
        )
    if payload.get("final_output") != "vector_payload":
        raise ValueError("Controlled workflow lane final_output must be vector_payload")
    lane: ControlledWorkflowLaneSpecV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "lane_id": _validate_safe_id(_require_str(payload, "lane_id"), field_name="lane_id"),
        "source_kind": cast("ControlledWorkflowLaneSourceKindV1", source_kind),
        "selected_modules": _normalized_modules(_require_str_list(payload, "selected_modules")),
        "destination_id": cast("ControlledWorkflowDestinationIdV1", destination_id),
        "final_output": "vector_payload",
        "provider_mode": cast("ControlledWorkflowProviderModeV1", provider_mode),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "module_runtime_ready": _require_bool(payload, "module_runtime_ready"),
        "destination_runtime_ready": _require_bool(payload, "destination_runtime_ready"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        lane["metadata"] = metadata
    return lane


def validate_controlled_workflow_run_spec_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowRunSpecV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow run spec schema_version must be 1")
    if payload.get("mode") != "controlled_local":
        raise ValueError("Controlled workflow run spec mode must be controlled_local")
    spec: ControlledWorkflowRunSpecV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "mode": "controlled_local",
        "input": validate_controlled_workflow_input_v1(_require_mapping(payload, "input")),
        "lane": validate_controlled_workflow_lane_spec_v1(_require_mapping(payload, "lane")),
        "output_dir": _require_str(payload, "output_dir"),
        "fail_fast": _require_bool(payload, "fail_fast"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if not spec["output_dir"].strip():
        raise ValueError("Controlled workflow run spec output_dir must be non-empty")
    if spec["allow_network"]:
        raise ValueError("Controlled workflow run spec allow_network must be false")
    if spec["allow_credentials"]:
        raise ValueError("Controlled workflow run spec allow_credentials must be false")
    if spec["allow_live_remote"]:
        raise ValueError("Controlled workflow run spec allow_live_remote must be false")
    artifact_kind = _artifact_kind_for_input(spec["input"])
    expected_modules = _expected_modules_for_artifact_kind(artifact_kind)
    if spec["lane"]["selected_modules"] != expected_modules:
        raise ValueError(
            "Controlled workflow run spec selected_modules must match the eligible local-safe chain"
        )
    if artifact_kind not in {"chunks", "partition_elements", "text_documents"}:
        raise ValueError(
            "Controlled workflow run spec supports only chunks, partition_elements, "
            "and text_documents inputs"
        )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        spec["metadata"] = metadata
    return spec


def validate_controlled_workflow_stage_result_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowStageResultV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow stage result schema_version must be 1")
    stage_kind = payload.get("stage_kind")
    if stage_kind not in _STAGE_KIND_VALUES:
        raise ValueError("Controlled workflow stage result stage_kind must be a supported value")
    status = payload.get("status")
    if status not in _STATUS_VALUES:
        raise ValueError(
            "Controlled workflow stage result status must be success, failed, or skipped"
        )
    result: ControlledWorkflowStageResultV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "stage_id": _require_str(payload, "stage_id"),
        "stage_kind": cast("ControlledWorkflowStageKindV1", stage_kind),
        "status": cast('Literal["success", "failed", "skipped"]', status),
        "output_artifact_kind": _require_optional_str(payload, "output_artifact_kind"),
        "output_artifact_id": _require_optional_str(payload, "output_artifact_id"),
        "output_ref": _require_optional_str(payload, "output_ref"),
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if not result["stage_id"].strip():
        raise ValueError("Controlled workflow stage result stage_id must be non-empty")
    if result["error_message"] is not None:
        _validate_message(result["error_message"], field_name="error_message")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_controlled_workflow_run_manifest_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowRunManifestV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow run manifest schema_version must be 1")
    mode = payload.get("mode")
    status = payload.get("status")
    if mode != "controlled_local":
        raise ValueError("Controlled workflow run manifest mode must be controlled_local")
    if status not in {"success", "failed", "partial"}:
        raise ValueError(
            "Controlled workflow run manifest status must be success, failed, or partial"
        )
    manifest: ControlledWorkflowRunManifestV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "mode": "controlled_local",
        "status": cast('Literal["success", "failed", "partial"]', status),
        "input_kind": _require_str(payload, "input_kind"),
        "lane_id": _validate_safe_id(_require_str(payload, "lane_id"), field_name="lane_id"),
        "destination_id": _require_str(payload, "destination_id"),
        "provider_mode": _require_str(payload, "provider_mode"),
        "final_artifact_kind": _require_optional_str(payload, "final_artifact_kind"),
        "stage_count": _require_int(payload, "stage_count"),
        "succeeded_stages": _require_int(payload, "succeeded_stages"),
        "failed_stages": _require_int(payload, "failed_stages"),
        "skipped_stages": _require_int(payload, "skipped_stages"),
        "result_sha256": _require_str(payload, "result_sha256"),
        "stage_result_sha256": _require_str(payload, "stage_result_sha256"),
    }
    for field_name in ("stage_count", "succeeded_stages", "failed_stages", "skipped_stages"):
        value = manifest[field_name]
        if value < 0:
            raise ValueError(f"Controlled workflow run manifest {field_name} must be >= 0")
    if (
        manifest["stage_count"]
        != manifest["succeeded_stages"] + manifest["failed_stages"] + manifest["skipped_stages"]
    ):
        raise ValueError("Controlled workflow run manifest stage counts must sum to stage_count")
    if manifest["destination_id"] not in _DESTINATION_VALUES:
        raise ValueError("Controlled workflow run manifest destination_id must be supported")
    if manifest["provider_mode"] not in _PROVIDER_MODE_VALUES:
        raise ValueError("Controlled workflow run manifest provider_mode must be supported")
    _validate_sha256(manifest["result_sha256"], field_name="result_sha256")
    _validate_sha256(manifest["stage_result_sha256"], field_name="stage_result_sha256")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_controlled_workflow_run_result_v1(
    payload: Mapping[str, object],
) -> ControlledWorkflowRunResultV1:
    if payload.get("schema_version") != CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Controlled workflow run result schema_version must be 1")
    status = payload.get("status")
    if status not in {"success", "failed", "partial"}:
        raise ValueError(
            "Controlled workflow run result status must be success, failed, or partial"
        )
    stage_results = [
        validate_controlled_workflow_stage_result_v1(item)
        for item in _require_mapping_list(payload, "stage_results")
    ]
    manifest = validate_controlled_workflow_run_manifest_v1(_require_mapping(payload, "manifest"))
    artifact_descriptors = [
        validate_module_artifact_ref_v1(item)
        for item in _require_mapping_list(payload, "artifact_descriptors")
    ]
    result: ControlledWorkflowRunResultV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "status": cast('Literal["success", "failed", "partial"]', status),
        "final_artifact_kind": _require_optional_str(payload, "final_artifact_kind"),
        "final_payload_ref": _require_optional_str(payload, "final_payload_ref"),
        "stage_results": stage_results,
        "manifest": manifest,
        "artifact_descriptors": artifact_descriptors,
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if result["workflow_run_id"] != manifest["workflow_run_id"]:
        raise ValueError("Controlled workflow run result workflow_run_id must match manifest")
    if result["workflow_id"] != manifest["workflow_id"]:
        raise ValueError("Controlled workflow run result workflow_id must match manifest")
    if result["status"] != manifest["status"]:
        raise ValueError("Controlled workflow run result status must match manifest")
    if len(stage_results) != manifest["stage_count"]:
        raise ValueError("Controlled workflow run result stage_results length must match manifest")
    if result["error_message"] is not None:
        _validate_message(result["error_message"], field_name="error_message")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


__all__ = [
    "CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION",
    "ControlledWorkflowDestinationIdV1",
    "ControlledWorkflowInputKindV1",
    "ControlledWorkflowInputV1",
    "ControlledWorkflowLaneSourceKindV1",
    "ControlledWorkflowLaneSpecV1",
    "ControlledWorkflowProviderModeV1",
    "ControlledWorkflowRunManifestV1",
    "ControlledWorkflowRunResultV1",
    "ControlledWorkflowRunSpecV1",
    "ControlledWorkflowStageKindV1",
    "ControlledWorkflowStageResultV1",
    "canonical_controlled_workflow_json_v1",
    "sha256_controlled_workflow_text_v1",
    "validate_controlled_workflow_input_v1",
    "validate_controlled_workflow_lane_spec_v1",
    "validate_controlled_workflow_run_manifest_v1",
    "validate_controlled_workflow_run_result_v1",
    "validate_controlled_workflow_run_spec_v1",
    "validate_controlled_workflow_stage_result_v1",
]

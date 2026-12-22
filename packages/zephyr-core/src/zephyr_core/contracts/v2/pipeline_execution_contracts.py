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

PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-", "bearer ")
_SAFE_ENV_VAR_KEY_PATTERN = re.compile(r".*_env_var$")
_ENV_VAR_VALUE_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*$")


class PipelineInputArtifactV1(TypedDict):
    schema_version: Literal[1]
    artifact_kind: str
    artifact_id: str | None
    payload: dict[str, Any] | list[dict[str, Any]]
    metadata: NotRequired[dict[str, Any]]


class PipelineStepConfigV1(TypedDict):
    schema_version: Literal[1]
    step_id: str
    step_kind: Literal["module", "destination"]
    runtime_id: str
    input_artifact_kind: str
    output_artifact_kind: str
    required: bool
    config: dict[str, Any]
    metadata: NotRequired[dict[str, Any]]


class PipelineStepResultV1(TypedDict):
    schema_version: Literal[1]
    step_id: str
    step_kind: Literal["module", "destination"]
    runtime_id: str
    status: Literal["success", "failed", "skipped"]
    input_artifact_kind: str
    output_artifact_kind: str | None
    input_artifact_id: str | None
    output_artifact_id: str | None
    output_payload_ref: str | None
    artifact_descriptors: list[ModuleArtifactRefV1]
    receipt: dict[str, Any] | None
    error_code: str | None
    error_message: str | None
    started_at_utc: str | None
    finished_at_utc: str | None
    duration_ms: int | None
    metadata: NotRequired[dict[str, Any]]


class PipelineRunSpecV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    pipeline_id: str
    mode: Literal["local_deterministic"]
    input_artifact: PipelineInputArtifactV1
    steps: list[PipelineStepConfigV1]
    output_dir: str
    fail_fast: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class PipelineRunManifestV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    pipeline_id: str
    mode: str
    status: Literal["success", "failed", "partial"]
    input_artifact_kind: str
    final_artifact_kind: str | None
    step_count: int
    succeeded_steps: int
    failed_steps: int
    skipped_steps: int
    pipeline_result_sha256: str
    step_result_sha256: str
    output_dir: str
    metadata: NotRequired[dict[str, Any]]


class PipelineRunResultV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    pipeline_id: str
    status: Literal["success", "failed", "partial"]
    input_artifact_kind: str
    final_artifact_kind: str | None
    final_payload_ref: str | None
    step_results: list[PipelineStepResultV1]
    manifest: PipelineRunManifestV1
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


def canonical_pipeline_json_v1(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_pipeline_text_v1(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _contains_secret_like_data(value: object, *, key_hint: str | None = None) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            item_object: object = item
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                if _SAFE_ENV_VAR_KEY_PATTERN.fullmatch(key_text) is not None and (
                    item_object is None
                    or (
                        isinstance(item_object, str)
                        and _ENV_VAR_VALUE_PATTERN.fullmatch(item_object) is not None
                    )
                ):
                    continue
                if key_text.endswith("_ref") and (
                    item_object is None
                    or (
                        isinstance(item_object, str)
                        and (not item_object.strip() or not _contains_secret_like_data(item_object))
                    )
                ):
                    continue
                return True
            if _contains_secret_like_data(item_object, key_hint=key_text):
                return True
        return False
    if isinstance(value, list):
        items = cast("list[object]", value)
        return any(_contains_secret_like_data(item, key_hint=key_hint) for item in items)
    if isinstance(value, str):
        lowered = value.lower()
        if key_hint is not None and _SAFE_ENV_VAR_KEY_PATTERN.fullmatch(key_hint):
            return _ENV_VAR_VALUE_PATTERN.fullmatch(value) is None
        return lowered.startswith(_SECRET_VALUE_PREFIXES) or any(
            marker in lowered
            for marker in (
                "api_key",
                "password",
                "secret token",
                "authorization",
                "bearer ",
            )
        )
    return False


def _optional_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Pipeline execution contract field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(
            f"Pipeline execution contract field '{key}' must not contain secret-like data"
        )
    return metadata


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Pipeline execution contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Pipeline execution contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Pipeline execution contract field '{key}' must be a boolean")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Pipeline execution contract field '{key}' must be an integer or null")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Pipeline execution contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Pipeline execution contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Pipeline execution contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            f"Pipeline execution contract field '{field_name}' must be a lowercase sha256 hex"
        )


def validate_pipeline_input_artifact_v1(payload: Mapping[str, object]) -> PipelineInputArtifactV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline input artifact schema_version must be 1")
    artifact_kind = _require_str(payload, "artifact_kind")
    if not artifact_kind.strip():
        raise ValueError("Pipeline input artifact artifact_kind must be non-empty")
    raw_payload = payload.get("payload")
    if not isinstance(raw_payload, (dict, list)):
        raise TypeError("Pipeline input artifact payload must be an object or list")
    normalized_payload = cast("dict[str, Any] | list[dict[str, Any]]", raw_payload)
    if _contains_secret_like_data(normalized_payload):
        raise ValueError("Pipeline input artifact payload must not contain secret-like data")
    artifact: PipelineInputArtifactV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": _require_optional_str(payload, "artifact_id"),
        "payload": normalized_payload,
    }
    metadata = _optional_metadata(payload)
    if metadata is not None:
        artifact["metadata"] = metadata
    return artifact


def validate_pipeline_step_config_v1(payload: Mapping[str, object]) -> PipelineStepConfigV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline step config schema_version must be 1")
    step_kind = payload.get("step_kind")
    if step_kind not in {"module", "destination"}:
        raise ValueError("Pipeline step config step_kind must be module or destination")
    config_mapping = _require_mapping(payload, "config")
    config = dict(cast("Mapping[str, Any]", config_mapping))
    if _contains_secret_like_data(config):
        raise ValueError("Pipeline step config config must not contain secret-like data")
    step: PipelineStepConfigV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": _require_str(payload, "step_id"),
        "step_kind": cast('Literal["module", "destination"]', step_kind),
        "runtime_id": _require_str(payload, "runtime_id"),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "output_artifact_kind": _require_str(payload, "output_artifact_kind"),
        "required": _require_bool(payload, "required"),
        "config": config,
    }
    for field_name in ("step_id", "runtime_id", "input_artifact_kind", "output_artifact_kind"):
        if not step[field_name].strip():
            raise ValueError(f"Pipeline step config {field_name} must be non-empty")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        step["metadata"] = metadata
    return step


def validate_pipeline_step_result_v1(payload: Mapping[str, object]) -> PipelineStepResultV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline step result schema_version must be 1")
    step_kind = payload.get("step_kind")
    if step_kind not in {"module", "destination"}:
        raise ValueError("Pipeline step result step_kind must be module or destination")
    status = payload.get("status")
    if status not in {"success", "failed", "skipped"}:
        raise ValueError("Pipeline step result status must be success, failed, or skipped")
    artifact_descriptors = [
        validate_module_artifact_ref_v1(item)
        for item in _require_mapping_list(payload, "artifact_descriptors")
    ]
    receipt_value = payload.get("receipt")
    if receipt_value is not None and not isinstance(receipt_value, Mapping):
        raise TypeError("Pipeline step result receipt must be an object or null")
    result: PipelineStepResultV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": _require_str(payload, "step_id"),
        "step_kind": cast('Literal["module", "destination"]', step_kind),
        "runtime_id": _require_str(payload, "runtime_id"),
        "status": cast('Literal["success", "failed", "skipped"]', status),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "output_artifact_kind": _require_optional_str(payload, "output_artifact_kind"),
        "input_artifact_id": _require_optional_str(payload, "input_artifact_id"),
        "output_artifact_id": _require_optional_str(payload, "output_artifact_id"),
        "output_payload_ref": _require_optional_str(payload, "output_payload_ref"),
        "artifact_descriptors": artifact_descriptors,
        "receipt": dict(cast("Mapping[str, Any]", receipt_value))
        if receipt_value is not None
        else None,
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
        "started_at_utc": _require_optional_str(payload, "started_at_utc"),
        "finished_at_utc": _require_optional_str(payload, "finished_at_utc"),
        "duration_ms": _require_optional_int(payload, "duration_ms"),
    }
    if not result["step_id"].strip():
        raise ValueError("Pipeline step result step_id must be non-empty")
    if not result["runtime_id"].strip():
        raise ValueError("Pipeline step result runtime_id must be non-empty")
    if result["error_message"] is not None and _contains_secret_like_data(result["error_message"]):
        raise ValueError("Pipeline step result error_message must not contain secrets")
    if result["receipt"] is not None and _contains_secret_like_data(result["receipt"]):
        raise ValueError("Pipeline step result receipt must not contain secret-like data")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_pipeline_run_spec_v1(payload: Mapping[str, object]) -> PipelineRunSpecV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline run spec schema_version must be 1")
    mode = payload.get("mode")
    if mode != "local_deterministic":
        raise ValueError("Pipeline run spec mode must be local_deterministic")
    steps = [
        validate_pipeline_step_config_v1(item) for item in _require_mapping_list(payload, "steps")
    ]
    if not steps:
        raise ValueError("Pipeline run spec steps must be non-empty")
    input_artifact = validate_pipeline_input_artifact_v1(
        _require_mapping(payload, "input_artifact")
    )
    spec: PipelineRunSpecV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "pipeline_id": _require_str(payload, "pipeline_id"),
        "mode": "local_deterministic",
        "input_artifact": input_artifact,
        "steps": steps,
        "output_dir": _require_str(payload, "output_dir"),
        "fail_fast": _require_bool(payload, "fail_fast"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if not spec["run_id"].strip():
        raise ValueError("Pipeline run spec run_id must be non-empty")
    if not spec["pipeline_id"].strip():
        raise ValueError("Pipeline run spec pipeline_id must be non-empty")
    if not spec["output_dir"].strip():
        raise ValueError("Pipeline run spec output_dir must be non-empty")
    seen_step_ids: set[str] = set()
    previous_output_kind = input_artifact["artifact_kind"]
    for index, step in enumerate(steps):
        if step["step_id"] in seen_step_ids:
            raise ValueError("Pipeline run spec step_id values must be unique")
        seen_step_ids.add(step["step_id"])
        if index == 0 and step["input_artifact_kind"] != input_artifact["artifact_kind"]:
            raise ValueError(
                "Pipeline run spec first step input_artifact_kind must match input artifact kind"
            )
        if step["input_artifact_kind"] != previous_output_kind:
            raise ValueError(
                "Pipeline run spec step input_artifact_kind must match previous "
                "output_artifact_kind"
            )
        previous_output_kind = step["output_artifact_kind"]
    metadata = _optional_metadata(payload)
    if metadata is not None:
        spec["metadata"] = metadata
    return spec


def validate_pipeline_run_manifest_v1(payload: Mapping[str, object]) -> PipelineRunManifestV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline run manifest schema_version must be 1")
    status = payload.get("status")
    if status not in {"success", "failed", "partial"}:
        raise ValueError("Pipeline run manifest status must be success, failed, or partial")
    manifest: PipelineRunManifestV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "pipeline_id": _require_str(payload, "pipeline_id"),
        "mode": _require_str(payload, "mode"),
        "status": cast('Literal["success", "failed", "partial"]', status),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "final_artifact_kind": _require_optional_str(payload, "final_artifact_kind"),
        "step_count": cast("int", payload.get("step_count")),
        "succeeded_steps": cast("int", payload.get("succeeded_steps")),
        "failed_steps": cast("int", payload.get("failed_steps")),
        "skipped_steps": cast("int", payload.get("skipped_steps")),
        "pipeline_result_sha256": _require_str(payload, "pipeline_result_sha256"),
        "step_result_sha256": _require_str(payload, "step_result_sha256"),
        "output_dir": _require_str(payload, "output_dir"),
    }
    for count_name in ("step_count", "succeeded_steps", "failed_steps", "skipped_steps"):
        value = manifest[count_name]
        if value < 0:
            raise ValueError(f"Pipeline run manifest {count_name} must be >= 0")
    if (
        manifest["succeeded_steps"] + manifest["failed_steps"] + manifest["skipped_steps"]
        != manifest["step_count"]
    ):
        raise ValueError("Pipeline run manifest step counts must sum to step_count")
    _validate_sha256(manifest["pipeline_result_sha256"], field_name="pipeline_result_sha256")
    _validate_sha256(manifest["step_result_sha256"], field_name="step_result_sha256")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_pipeline_run_result_v1(payload: Mapping[str, object]) -> PipelineRunResultV1:
    if payload.get("schema_version") != PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline run result schema_version must be 1")
    status = payload.get("status")
    if status not in {"success", "failed", "partial"}:
        raise ValueError("Pipeline run result status must be success, failed, or partial")
    step_results = [
        validate_pipeline_step_result_v1(item)
        for item in _require_mapping_list(payload, "step_results")
    ]
    manifest = validate_pipeline_run_manifest_v1(_require_mapping(payload, "manifest"))
    artifact_descriptors = [
        validate_module_artifact_ref_v1(item)
        for item in _require_mapping_list(payload, "artifact_descriptors")
    ]
    result: PipelineRunResultV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "pipeline_id": _require_str(payload, "pipeline_id"),
        "status": cast('Literal["success", "failed", "partial"]', status),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "final_artifact_kind": _require_optional_str(payload, "final_artifact_kind"),
        "final_payload_ref": _require_optional_str(payload, "final_payload_ref"),
        "step_results": step_results,
        "manifest": manifest,
        "artifact_descriptors": artifact_descriptors,
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if result["run_id"] != manifest["run_id"] or result["pipeline_id"] != manifest["pipeline_id"]:
        raise ValueError("Pipeline run result run_id and pipeline_id must match manifest")
    if len(step_results) != manifest["step_count"]:
        raise ValueError("Pipeline run result step_results must match manifest step_count")
    if result["error_message"] is not None and _contains_secret_like_data(result["error_message"]):
        raise ValueError("Pipeline run result error_message must not contain secrets")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


__all__ = [
    "PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION",
    "PipelineInputArtifactV1",
    "PipelineRunManifestV1",
    "PipelineRunResultV1",
    "PipelineRunSpecV1",
    "PipelineStepConfigV1",
    "PipelineStepResultV1",
    "canonical_pipeline_json_v1",
    "sha256_pipeline_text_v1",
    "validate_pipeline_input_artifact_v1",
    "validate_pipeline_run_manifest_v1",
    "validate_pipeline_run_result_v1",
    "validate_pipeline_run_spec_v1",
    "validate_pipeline_step_config_v1",
    "validate_pipeline_step_result_v1",
]

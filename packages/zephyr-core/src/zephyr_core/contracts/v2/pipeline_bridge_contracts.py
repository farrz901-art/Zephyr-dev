from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PipelineInputArtifactV1,
    PipelineRunSpecV1,
    validate_pipeline_input_artifact_v1,
    validate_pipeline_run_spec_v1,
)

PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
PipelineBridgeSourceKindV1 = Literal[
    "workflow_plan_diagnostic",
    "compiled_workflow_plan",
    "manual_static_lane",
]
PipelineBridgeProviderModeV1 = Literal["deterministic_local", "fake_semantic"]
_SOURCE_KIND_VALUES = {
    "workflow_plan_diagnostic",
    "compiled_workflow_plan",
    "manual_static_lane",
}
_PROVIDER_MODE_VALUES = {"deterministic_local", "fake_semantic"}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")


class PipelineBridgeInputV1(TypedDict):
    schema_version: Literal[1]
    bridge_id: str
    source_kind: PipelineBridgeSourceKindV1
    lane_id: str | None
    input_artifact: PipelineInputArtifactV1
    selected_modules: list[str]
    destination_id: str
    final_output: str
    contract_path_reachable: bool
    module_runtime_ready: bool
    destination_runtime_ready: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    provider_mode: PipelineBridgeProviderModeV1
    metadata: NotRequired[dict[str, Any]]


class PipelineBridgeDecisionV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    bridge_id: str
    eligible: bool
    reason_code: str | None
    message: str
    required_runtime_ids: list[str]
    rejected_runtime_ids: list[str]
    missing_runtime_ids: list[str]
    input_artifact_kind: str
    destination_id: str
    final_output: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class PipelineBridgeResultV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    bridge_id: str
    decision: PipelineBridgeDecisionV1
    pipeline_spec: PipelineRunSpecV1 | None
    compile_id: str | None
    workflow_plan_id: str | None
    lane_id: str | None
    metadata: NotRequired[dict[str, Any]]


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Pipeline bridge contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Pipeline bridge contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Pipeline bridge contract field '{key}' must be a boolean")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Pipeline bridge contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Pipeline bridge contract field '{key}' entries must be strings")
        if not item.strip():
            raise ValueError(f"Pipeline bridge contract field '{key}' entries must be non-empty")
        values.append(item)
    return values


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
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS + _SECRET_KEY_MARKERS)
    return False


def _validate_metadata(
    payload: Mapping[str, object],
    *,
    key: str = "metadata",
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Pipeline bridge contract field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(
            f"Pipeline bridge contract field '{key}' must not contain secret-like data"
        )
    return metadata


def _validate_message(value: str, *, field_name: str) -> str:
    if _contains_secret_like_data(value):
        raise ValueError(
            f"Pipeline bridge contract field '{field_name}' must not contain secret-like data"
        )
    return value


def _normalize_runtime_ids(values: list[str], *, field_name: str) -> list[str]:
    normalized = sorted(set(values))
    if any(not value.strip() for value in normalized):
        raise ValueError(f"Pipeline bridge contract field '{field_name}' entries must be non-empty")
    return normalized


def validate_pipeline_bridge_input_v1(payload: Mapping[str, object]) -> PipelineBridgeInputV1:
    if payload.get("schema_version") != PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline bridge input schema_version must be 1")
    source_kind = payload.get("source_kind")
    if source_kind not in _SOURCE_KIND_VALUES:
        raise ValueError("Pipeline bridge input source_kind must be a known value")
    provider_mode = payload.get("provider_mode")
    if provider_mode not in _PROVIDER_MODE_VALUES:
        raise ValueError(
            "Pipeline bridge input provider_mode must be deterministic_local or fake_semantic"
        )
    bridge_input: PipelineBridgeInputV1 = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "bridge_id": _require_str(payload, "bridge_id"),
        "source_kind": cast("PipelineBridgeSourceKindV1", source_kind),
        "lane_id": _require_optional_str(payload, "lane_id"),
        "input_artifact": validate_pipeline_input_artifact_v1(
            cast("Mapping[str, object]", payload.get("input_artifact", {}))
        ),
        "selected_modules": _normalize_runtime_ids(
            _require_str_list(payload, "selected_modules"),
            field_name="selected_modules",
        ),
        "destination_id": _require_str(payload, "destination_id"),
        "final_output": _require_str(payload, "final_output"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "module_runtime_ready": _require_bool(payload, "module_runtime_ready"),
        "destination_runtime_ready": _require_bool(payload, "destination_runtime_ready"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
        "provider_mode": cast("PipelineBridgeProviderModeV1", provider_mode),
    }
    if not bridge_input["bridge_id"].strip():
        raise ValueError("Pipeline bridge input bridge_id must be non-empty")
    if not bridge_input["destination_id"].strip():
        raise ValueError("Pipeline bridge input destination_id must be non-empty")
    if not bridge_input["final_output"].strip():
        raise ValueError("Pipeline bridge input final_output must be non-empty")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        bridge_input["metadata"] = metadata
    return bridge_input


def validate_pipeline_bridge_decision_v1(
    payload: Mapping[str, object],
) -> PipelineBridgeDecisionV1:
    if payload.get("schema_version") != PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline bridge decision schema_version must be 1")
    warnings = _require_str_list(payload, "warnings")
    errors = _require_str_list(payload, "errors")
    for field_name, values in (("warnings", warnings), ("errors", errors)):
        for value in values:
            _validate_message(value, field_name=field_name)
    decision: PipelineBridgeDecisionV1 = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "bridge_id": _require_str(payload, "bridge_id"),
        "eligible": _require_bool(payload, "eligible"),
        "reason_code": _require_optional_str(payload, "reason_code"),
        "message": _validate_message(_require_str(payload, "message"), field_name="message"),
        "required_runtime_ids": _normalize_runtime_ids(
            _require_str_list(payload, "required_runtime_ids"),
            field_name="required_runtime_ids",
        ),
        "rejected_runtime_ids": _normalize_runtime_ids(
            _require_str_list(payload, "rejected_runtime_ids"),
            field_name="rejected_runtime_ids",
        ),
        "missing_runtime_ids": _normalize_runtime_ids(
            _require_str_list(payload, "missing_runtime_ids"),
            field_name="missing_runtime_ids",
        ),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "destination_id": _require_str(payload, "destination_id"),
        "final_output": _require_str(payload, "final_output"),
        "warnings": warnings,
        "errors": errors,
    }
    if not decision["bridge_id"].strip():
        raise ValueError("Pipeline bridge decision bridge_id must be non-empty")
    if not decision["input_artifact_kind"].strip():
        raise ValueError("Pipeline bridge decision input_artifact_kind must be non-empty")
    if not decision["destination_id"].strip():
        raise ValueError("Pipeline bridge decision destination_id must be non-empty")
    if not decision["final_output"].strip():
        raise ValueError("Pipeline bridge decision final_output must be non-empty")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        decision["metadata"] = metadata
    if decision["ok"] and not decision["eligible"]:
        raise ValueError("Pipeline bridge decision ok=true requires eligible=true")
    if decision["eligible"] and decision["reason_code"] is not None:
        raise ValueError("Pipeline bridge decision eligible=true requires reason_code=null")
    return decision


def validate_pipeline_bridge_result_v1(payload: Mapping[str, object]) -> PipelineBridgeResultV1:
    if payload.get("schema_version") != PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Pipeline bridge result schema_version must be 1")
    decision = validate_pipeline_bridge_decision_v1(
        cast("Mapping[str, object]", payload.get("decision", {}))
    )
    raw_pipeline_spec = payload.get("pipeline_spec")
    pipeline_spec: PipelineRunSpecV1 | None
    if raw_pipeline_spec is None:
        pipeline_spec = None
    elif isinstance(raw_pipeline_spec, Mapping):
        pipeline_spec = validate_pipeline_run_spec_v1(
            cast("Mapping[str, object]", raw_pipeline_spec)
        )
    else:
        raise TypeError("Pipeline bridge result pipeline_spec must be an object or null")
    result: PipelineBridgeResultV1 = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "bridge_id": _require_str(payload, "bridge_id"),
        "decision": decision,
        "pipeline_spec": pipeline_spec,
        "compile_id": _require_optional_str(payload, "compile_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "lane_id": _require_optional_str(payload, "lane_id"),
    }
    if result["bridge_id"] != decision["bridge_id"]:
        raise ValueError("Pipeline bridge result bridge_id must match decision.bridge_id")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    if result["ok"] != decision["ok"]:
        raise ValueError("Pipeline bridge result ok must match decision.ok")
    if result["ok"] and pipeline_spec is None:
        raise ValueError("Pipeline bridge result ok=true requires pipeline_spec")
    if not result["ok"] and pipeline_spec is not None:
        raise ValueError("Pipeline bridge result ok=false requires pipeline_spec=null")
    return result


__all__ = [
    "PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION",
    "PipelineBridgeSourceKindV1",
    "PipelineBridgeProviderModeV1",
    "PipelineBridgeInputV1",
    "PipelineBridgeDecisionV1",
    "PipelineBridgeResultV1",
    "validate_pipeline_bridge_input_v1",
    "validate_pipeline_bridge_decision_v1",
    "validate_pipeline_bridge_result_v1",
]

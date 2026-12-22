from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

MINIMAL_ROUTE_DECISION_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_ROUTE_DECISION_KIND: Literal["minimal_route_decision_v1"] = "minimal_route_decision_v1"

MinimalRouteDecisionFlowKindV1 = Literal["uns", "it"]
MinimalRouteDecisionStatusV1 = Literal["selected", "unavailable", "skipped"]
MinimalRouteDecisionPolicyV1 = Literal["local_source_contract_v1"]

_FLOW_KIND_VALUES: set[str] = {"uns", "it"}
_STATUS_VALUES: set[str] = {"selected", "unavailable", "skipped"}
_POLICY_VALUES: set[str] = {"local_source_contract_v1"}
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret",
    "password",
    "passwd",
    "private_key",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = (
    "sk-",
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "access_token=",
    "refresh_token=",
)


class MinimalRouteDecisionV1(TypedDict):
    schema_version: Literal[1]
    decision_kind: Literal["minimal_route_decision_v1"]
    route_decision_id: str
    run_id: str
    task_id: str
    workflow_id: str | None
    workflow_run_id: str | None
    decision_status: MinimalRouteDecisionStatusV1
    selected_flow_kind: MinimalRouteDecisionFlowKindV1 | None
    candidate_flow_kinds: list[MinimalRouteDecisionFlowKindV1]
    decision_reason: str
    route_policy: MinimalRouteDecisionPolicyV1
    route_runtime_available: bool
    source_ref: str | None
    source_identity_ref: str | None
    source_identity_sha256: str | None
    artifact_manifest_ref: str | None
    input_refs: list[str]
    evidence_refs: list[str]
    created_at_utc: str
    route_decision_sha256: str | None
    metadata: NotRequired[dict[str, Any]]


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
    if isinstance(value, tuple):
        return any(_contains_secret_like_data(item) for item in cast("tuple[object, ...]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _looks_like_absolute_local_path(value: str) -> bool:
    stripped = value.strip()
    if stripped.lower().startswith("file://"):
        return True
    if stripped.startswith("/") or stripped.startswith("\\"):
        return True
    return (
        len(stripped) >= 3
        and stripped[0].isalpha()
        and stripped[1] == ":"
        and stripped[2] in {"/", "\\"}
    )


def _require_str(data: Mapping[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or value == "":
        raise TypeError(f"Minimal route decision field '{key}' must be a non-empty string")
    return value


def _require_optional_str(data: Mapping[str, object], key: str) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Minimal route decision field '{key}' must be a string or null")
    return value


def _require_ref(data: Mapping[str, object], key: str) -> str | None:
    value = _require_optional_str(data, key)
    if value is None:
        return None
    if value == "":
        raise TypeError(f"Minimal route decision ref '{key}' must be non-empty or null")
    if _contains_secret_like_data(value):
        raise ValueError(f"Minimal route decision ref '{key}' must not contain secret-like data")
    if _looks_like_absolute_local_path(value):
        raise ValueError(f"Minimal route decision ref '{key}' must not be an absolute local path")
    return value


def _require_bool(data: Mapping[str, object], key: str) -> bool:
    value = data.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Minimal route decision field '{key}' must be a boolean")
    return value


def _require_ref_list(data: Mapping[str, object], key: str) -> list[str]:
    value = data.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Minimal route decision field '{key}' must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or item == "":
            raise TypeError(f"Minimal route decision field '{key}' entries must be strings")
        if _contains_secret_like_data(item):
            raise ValueError(f"Minimal route decision field '{key}' must not contain secret data")
        if _looks_like_absolute_local_path(item):
            raise ValueError(f"Minimal route decision field '{key}' must not contain local paths")
        result.append(item)
    return result


def _require_candidate_flow_kinds(
    data: Mapping[str, object],
) -> list[MinimalRouteDecisionFlowKindV1]:
    value = data.get("candidate_flow_kinds")
    if not isinstance(value, list):
        raise TypeError("Minimal route decision candidate_flow_kinds must be a list")
    result: list[MinimalRouteDecisionFlowKindV1] = []
    for item in cast("list[object]", value):
        if item not in _FLOW_KIND_VALUES:
            raise ValueError("Minimal route decision candidate_flow_kinds must be uns or it")
        result.append(cast("MinimalRouteDecisionFlowKindV1", item))
    if result != sorted(result) or len(result) != len(set(result)):
        raise ValueError("Minimal route decision candidate_flow_kinds must be sorted unique")
    return result


def _require_metadata(data: Mapping[str, object]) -> dict[str, Any] | None:
    value = data.get("metadata")
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError("Minimal route decision metadata must be an object or null")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError("Minimal route decision metadata must not contain secret-like data")
    return metadata


def _validate_sha256(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if len(value) != 64 or any(ch not in "0123456789abcdef" for ch in value):
        raise ValueError(f"{field_name} must be a lowercase sha256 hex digest")
    return value


def validate_minimal_route_decision_v1(
    payload: Mapping[str, object],
) -> MinimalRouteDecisionV1:
    if payload.get("schema_version") != MINIMAL_ROUTE_DECISION_SCHEMA_VERSION:
        raise ValueError("Minimal route decision schema_version must be 1")
    if payload.get("decision_kind") != MINIMAL_ROUTE_DECISION_KIND:
        raise ValueError("Minimal route decision_kind must be minimal_route_decision_v1")
    status = payload.get("decision_status")
    if status not in _STATUS_VALUES:
        raise ValueError("Minimal route decision status must be selected, unavailable, or skipped")
    route_policy = payload.get("route_policy")
    if route_policy not in _POLICY_VALUES:
        raise ValueError("Minimal route decision route_policy must be local_source_contract_v1")

    selected_flow_kind_obj = payload.get("selected_flow_kind")
    if selected_flow_kind_obj is not None and selected_flow_kind_obj not in _FLOW_KIND_VALUES:
        raise ValueError("Minimal route decision selected_flow_kind must be uns, it, or null")
    selected_flow_kind = cast("MinimalRouteDecisionFlowKindV1 | None", selected_flow_kind_obj)
    candidate_flow_kinds = _require_candidate_flow_kinds(payload)
    route_available = _require_bool(payload, "route_runtime_available")

    if status == "selected":
        if selected_flow_kind is None:
            raise ValueError("Selected minimal route decisions require selected_flow_kind")
        if selected_flow_kind not in candidate_flow_kinds:
            raise ValueError("Selected flow kind must be present in candidate_flow_kinds")
        if route_available is not True:
            raise ValueError("Selected minimal route decisions require route availability")
    else:
        if selected_flow_kind is not None:
            raise ValueError("Unavailable or skipped route decisions require null flow kind")
        if route_available is not False:
            raise ValueError("Unavailable or skipped route decisions require unavailable route")

    decision: MinimalRouteDecisionV1 = {
        "schema_version": MINIMAL_ROUTE_DECISION_SCHEMA_VERSION,
        "decision_kind": MINIMAL_ROUTE_DECISION_KIND,
        "route_decision_id": _require_str(payload, "route_decision_id"),
        "run_id": _require_str(payload, "run_id"),
        "task_id": _require_str(payload, "task_id"),
        "workflow_id": _require_optional_str(payload, "workflow_id"),
        "workflow_run_id": _require_optional_str(payload, "workflow_run_id"),
        "decision_status": cast("MinimalRouteDecisionStatusV1", status),
        "selected_flow_kind": selected_flow_kind,
        "candidate_flow_kinds": candidate_flow_kinds,
        "decision_reason": _require_str(payload, "decision_reason"),
        "route_policy": cast("MinimalRouteDecisionPolicyV1", route_policy),
        "route_runtime_available": route_available,
        "source_ref": _require_ref(payload, "source_ref"),
        "source_identity_ref": _require_ref(payload, "source_identity_ref"),
        "source_identity_sha256": _validate_sha256(
            _require_optional_str(payload, "source_identity_sha256"),
            field_name="MinimalRouteDecisionV1.source_identity_sha256",
        ),
        "artifact_manifest_ref": _require_ref(payload, "artifact_manifest_ref"),
        "input_refs": _require_ref_list(payload, "input_refs"),
        "evidence_refs": _require_ref_list(payload, "evidence_refs"),
        "created_at_utc": _require_str(payload, "created_at_utc"),
        "route_decision_sha256": _validate_sha256(
            _require_optional_str(payload, "route_decision_sha256"),
            field_name="MinimalRouteDecisionV1.route_decision_sha256",
        ),
    }
    metadata = _require_metadata(payload)
    if metadata is not None:
        decision["metadata"] = metadata
    return decision


def canonical_minimal_route_decision_json_v1(
    decision: Mapping[str, object],
    *,
    pretty: bool = True,
) -> str:
    separators = None if pretty else (",", ":")
    indent = 2 if pretty else None
    return (
        json.dumps(
            decision,
            ensure_ascii=False,
            sort_keys=True,
            indent=indent,
            separators=separators,
        )
        + "\n"
    )


def compute_minimal_route_decision_sha256_v1(decision: MinimalRouteDecisionV1) -> str:
    payload = dict(decision)
    payload["route_decision_sha256"] = None
    return hashlib.sha256(
        canonical_minimal_route_decision_json_v1(
            cast("Mapping[str, object]", payload),
            pretty=True,
        ).encode("utf-8")
    ).hexdigest()


__all__ = [
    "MINIMAL_ROUTE_DECISION_KIND",
    "MINIMAL_ROUTE_DECISION_SCHEMA_VERSION",
    "MinimalRouteDecisionFlowKindV1",
    "MinimalRouteDecisionPolicyV1",
    "MinimalRouteDecisionStatusV1",
    "MinimalRouteDecisionV1",
    "canonical_minimal_route_decision_json_v1",
    "compute_minimal_route_decision_sha256_v1",
    "validate_minimal_route_decision_v1",
]

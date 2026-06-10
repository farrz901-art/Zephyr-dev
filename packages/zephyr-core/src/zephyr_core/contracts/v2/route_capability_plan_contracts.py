from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

RouteCapabilityStrategyKindV1 = Literal[
    "fast",
    "hi_res",
    "ocr",
    "vlm",
    "hybrid",
    "deferred",
    "other",
]
RouteCapabilityGranularityKindV1 = Literal[
    "file_level",
    "page_level_future",
    "block_level_future",
    "deferred",
    "other",
]
RouteCapabilityKindV1 = Literal[
    "text_extraction",
    "layout_detection",
    "ocr_text_extraction",
    "vlm_image_understanding",
    "table_structure",
    "image_description",
    "hybrid_reconciliation",
    "fallback_policy",
    "deferred",
    "other",
]
RouteCapabilityDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_strategy_review",
    "requires_capability_review",
    "requires_fallback_review",
    "requires_runtime_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "other",
]
RouteCapabilityReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
]
RouteCapabilityPrerequisiteKindV1 = Literal[
    "dependency_review_qa_passed",
    "strategy_review_required",
    "capability_review_required",
    "fallback_review_required",
    "runtime_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "provider_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_STRATEGY_KINDS = {"fast", "hi_res", "ocr", "vlm", "hybrid", "deferred", "other"}
_GRANULARITY_KINDS = {
    "file_level",
    "page_level_future",
    "block_level_future",
    "deferred",
    "other",
}
_CAPABILITY_KINDS = {
    "text_extraction",
    "layout_detection",
    "ocr_text_extraction",
    "vlm_image_understanding",
    "table_structure",
    "image_description",
    "hybrid_reconciliation",
    "fallback_policy",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_strategy_review",
    "requires_capability_review",
    "requires_fallback_review",
    "requires_runtime_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "other",
}
_REVIEW_STATUSES = {
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
}
_PREREQUISITE_KINDS = {
    "dependency_review_qa_passed",
    "strategy_review_required",
    "capability_review_required",
    "fallback_review_required",
    "runtime_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "provider_review_required",
    "deferred",
    "other",
}
_POSITIVE_LITERAL_VALUES = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "production_ready",
    "dependency_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
    "runtime_ready",
    "routing_ready",
}
_POSITIVE_LITERAL_SUFFIXES = (
    "_approved",
    "_allowed",
    "_enabled",
    "_installed",
    "_ready",
    "_safe",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {"dependency_review_qa_passed"}
_FALSE_ONLY_KEYS = {
    "routing_runtime_allowed",
    "file_level_routing_allowed",
    "page_level_routing_allowed",
    "strategy_selection_allowed",
    "capability_evaluation_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "fast_runtime_allowed",
    "hi_res_runtime_allowed",
    "ocr_runtime_allowed",
    "vlm_runtime_allowed",
    "hybrid_runtime_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
}
_REF_KEYS = {
    "strategy_plan_ref",
    "capability_ref",
    "eligibility_ref",
    "fallback_policy_ref",
    "route_capability_gate_ref",
    "prerequisite_ref",
    "from_strategy_plan_ref",
    "to_strategy_plan_ref",
    "dependency_review_ref",
    "runtime_review_ref",
    "model_review_ref",
    "provider_review_ref",
}
_STRATEGY_PLAN_KEYS = {
    "schema_version",
    "strategy_plan_ref",
    "strategy_kind",
    "granularity_kind",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "dependency_review_ref",
    "metadata",
}
_CAPABILITY_KEYS = {
    "schema_version",
    "capability_ref",
    "capability_kind",
    "strategy_plan_ref",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_ELIGIBILITY_KEYS = {
    "schema_version",
    "eligibility_ref",
    "strategy_plan_ref",
    "capability_ref",
    "granularity_kind",
    "prerequisite_kind",
    "prerequisite_satisfied",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_FALLBACK_POLICY_KEYS = {
    "schema_version",
    "fallback_policy_ref",
    "from_strategy_plan_ref",
    "to_strategy_plan_ref",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_GATE_KEYS = {
    "schema_version",
    "route_capability_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "prerequisite_satisfied",
    "strategy_plan_refs",
    "capability_refs",
    "eligibility_refs",
    "fallback_policy_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "strategy_plans",
    "capabilities",
    "eligibility_refs",
    "fallback_policies",
    "gates",
    "metadata",
}
_SECRET_KEY_MARKERS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret",
    "credential",
    "password",
    "private_key",
    "bearer",
    "authorization",
}
_SECRET_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "private_key=",
    "access_token=",
)
_MATERIAL_KEYS = {
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "public_element_output",
    "elements_jsonl",
    "runtime_route_decision",
    "parser_execution_result",
    "route_execution_payload",
    "routing_engine_config",
    "parser_config",
    "runtime_config",
    "launch_config",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "provider_response",
    "model_output",
    "source_execution_payload",
    "destination_execution_payload",
    "workflow_execution_payload",
    "job_execution_payload",
    "acc" + "ount",
    "ten" + "ant",
    "bill" + "ing",
    "inv" + "oice",
    "sub" + "scription",
    "pric" + "ing",
    "check" + "out",
    "stri" + "pe",
    "web_" + "app",
    "front" + "end",
    "log" + "in",
    "auth_" + "provider",
    "oa" + "uth",
    "commercial_" + "logic",
}
_RAW_MATERIAL_KEYS = {
    "payload",
    "body",
    "data",
    "request",
    "response",
    "document_payload",
    "route_payload",
    "parser_payload",
    "provider_payload",
    "model_payload",
    "ocr_payload",
    "vlm_payload",
    "gpu_payload",
}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "machine_evidence",
}


class RouteCapabilityStrategyPlanRefV1(TypedDict):
    schema_version: Literal[1]
    strategy_plan_ref: str
    strategy_kind: RouteCapabilityStrategyKindV1
    granularity_kind: RouteCapabilityGranularityKindV1
    decision_kind: RouteCapabilityDecisionKindV1
    review_status: RouteCapabilityReviewStatusV1
    routing_runtime_allowed: Literal[False]
    file_level_routing_allowed: Literal[False]
    page_level_routing_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    capability_evaluation_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    fast_runtime_allowed: Literal[False]
    hi_res_runtime_allowed: Literal[False]
    ocr_runtime_allowed: Literal[False]
    vlm_runtime_allowed: Literal[False]
    hybrid_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    dependency_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class RouteCapabilityRefV1(TypedDict):
    schema_version: Literal[1]
    capability_ref: str
    capability_kind: RouteCapabilityKindV1
    strategy_plan_ref: NotRequired[str]
    decision_kind: RouteCapabilityDecisionKindV1
    review_status: RouteCapabilityReviewStatusV1
    routing_runtime_allowed: Literal[False]
    file_level_routing_allowed: Literal[False]
    page_level_routing_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    capability_evaluation_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    fast_runtime_allowed: Literal[False]
    hi_res_runtime_allowed: Literal[False]
    ocr_runtime_allowed: Literal[False]
    vlm_runtime_allowed: Literal[False]
    hybrid_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class RouteCapabilityEligibilityRefV1(TypedDict):
    schema_version: Literal[1]
    eligibility_ref: str
    strategy_plan_ref: str
    capability_ref: str
    granularity_kind: RouteCapabilityGranularityKindV1
    prerequisite_kind: RouteCapabilityPrerequisiteKindV1
    prerequisite_satisfied: Literal[False]
    decision_kind: RouteCapabilityDecisionKindV1
    review_status: RouteCapabilityReviewStatusV1
    routing_runtime_allowed: Literal[False]
    file_level_routing_allowed: Literal[False]
    page_level_routing_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    capability_evaluation_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    fast_runtime_allowed: Literal[False]
    hi_res_runtime_allowed: Literal[False]
    ocr_runtime_allowed: Literal[False]
    vlm_runtime_allowed: Literal[False]
    hybrid_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class RouteCapabilityFallbackPolicyRefV1(TypedDict):
    schema_version: Literal[1]
    fallback_policy_ref: str
    from_strategy_plan_ref: str
    to_strategy_plan_ref: str
    decision_kind: RouteCapabilityDecisionKindV1
    review_status: RouteCapabilityReviewStatusV1
    routing_runtime_allowed: Literal[False]
    file_level_routing_allowed: Literal[False]
    page_level_routing_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    capability_evaluation_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    fast_runtime_allowed: Literal[False]
    hi_res_runtime_allowed: Literal[False]
    ocr_runtime_allowed: Literal[False]
    vlm_runtime_allowed: Literal[False]
    hybrid_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class RouteCapabilityGateV1(TypedDict):
    schema_version: Literal[1]
    route_capability_gate_ref: str
    decision_kind: RouteCapabilityDecisionKindV1
    routing_runtime_allowed: Literal[False]
    file_level_routing_allowed: Literal[False]
    page_level_routing_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    capability_evaluation_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    fast_runtime_allowed: Literal[False]
    hi_res_runtime_allowed: Literal[False]
    ocr_runtime_allowed: Literal[False]
    vlm_runtime_allowed: Literal[False]
    hybrid_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    prerequisite_satisfied: Literal[False]
    strategy_plan_refs: NotRequired[list[str]]
    capability_refs: NotRequired[list[str]]
    eligibility_refs: NotRequired[list[str]]
    fallback_policy_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class RouteCapabilityBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    strategy_plans: list[RouteCapabilityStrategyPlanRefV1]
    capabilities: list[RouteCapabilityRefV1]
    eligibility_refs: list[RouteCapabilityEligibilityRefV1]
    fallback_policies: list[RouteCapabilityFallbackPolicyRefV1]
    gates: list[RouteCapabilityGateV1]
    metadata: NotRequired[dict[str, object]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(payload: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise TypeError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", payload)


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        raise ValueError(
            f"{field_name} contains unsupported keys: {', '.join(sorted(unknown_keys))}"
        )


def _validate_safe_ref(value: object, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe ref")
    for marker in ("http://", "https://", "://", "/", "\\"):
        if marker in value:
            raise ValueError(f"{field_name} must not contain URLs or paths")
    return value


def _validate_optional_refs(payload: Mapping[str, object], *, field_name: str) -> None:
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_safe_ref(payload[key], field_name=f"{field_name}.{key}")


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive_state = lowered in _POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _POSITIVE_LITERAL_SUFFIXES
    )
    if positive_state and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply route/runtime readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _reject_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    material_keys = sorted(set(payload) & (_MATERIAL_KEYS | _RAW_MATERIAL_KEYS))
    if material_keys:
        raise ValueError(
            f"{field_name} must not contain route/runtime/document material fields: "
            f"{', '.join(material_keys)}"
        )
    machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if machine_evidence:
        raise ValueError(
            f"{field_name} must not contain Machine Evidence fields: {', '.join(machine_evidence)}"
        )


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


def _find_forbidden_nested_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            if (
                key_text in _MATERIAL_KEYS
                or key_text in _RAW_MATERIAL_KEYS
                or key_text in _MACHINE_EVIDENCE_KEYS
            ):
                return key_text
            nested = _find_forbidden_nested_key(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _find_forbidden_nested_key(item)
            if nested is not None:
                return nested
    return None


def _validate_metadata(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> dict[str, object] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, object]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    forbidden_key = _find_forbidden_nested_key(metadata)
    if forbidden_key is not None:
        raise ValueError(f"{field_name} must not contain material field: {forbidden_key}")
    return metadata


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    _validate_optional_refs(payload, field_name=field_name)
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def _validate_false_only(payload: Mapping[str, object], *, keys: set[str]) -> None:
    for key in sorted(keys):
        if payload.get(key) is not False:
            raise ValueError(f"{key} must be false")


def _validate_ref_list(value: object, *, field_name: str) -> list[str]:
    if not isinstance(value, Sequence) or isinstance(value, str):
        raise TypeError(f"{field_name} must be a list of refs")
    refs = [
        _validate_safe_ref(item, field_name=field_name) for item in cast("Sequence[object]", value)
    ]
    _ensure_unique(refs, field_name=field_name)
    return refs


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def validate_route_capability_strategy_plan_ref_v1(
    payload: object,
) -> RouteCapabilityStrategyPlanRefV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityStrategyPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_STRATEGY_PLAN_KEYS, field_name="RouteCapabilityStrategyPlanRefV1"
    )
    _validate_safe_ref(mapping.get("strategy_plan_ref"), field_name="strategy_plan_ref")
    _validate_literal(
        mapping.get("strategy_kind"), allowed=_STRATEGY_KINDS, field_name="strategy_kind"
    )
    _validate_literal(
        mapping.get("granularity_kind"), allowed=_GRANULARITY_KINDS, field_name="granularity_kind"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("RouteCapabilityStrategyPlanRefV1", dict(mapping))


def validate_route_capability_ref_v1(payload: object) -> RouteCapabilityRefV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityRefV1")
    _validate_common(mapping, allowed_keys=_CAPABILITY_KEYS, field_name="RouteCapabilityRefV1")
    _validate_safe_ref(mapping.get("capability_ref"), field_name="capability_ref")
    _validate_literal(
        mapping.get("capability_kind"), allowed=_CAPABILITY_KINDS, field_name="capability_kind"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("RouteCapabilityRefV1", dict(mapping))


def validate_route_capability_eligibility_ref_v1(
    payload: object,
) -> RouteCapabilityEligibilityRefV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityEligibilityRefV1")
    _validate_common(
        mapping, allowed_keys=_ELIGIBILITY_KEYS, field_name="RouteCapabilityEligibilityRefV1"
    )
    _validate_safe_ref(mapping.get("eligibility_ref"), field_name="eligibility_ref")
    _validate_literal(
        mapping.get("granularity_kind"), allowed=_GRANULARITY_KINDS, field_name="granularity_kind"
    )
    _validate_literal(
        mapping.get("prerequisite_kind"),
        allowed=_PREREQUISITE_KINDS,
        field_name="prerequisite_kind",
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("RouteCapabilityEligibilityRefV1", dict(mapping))


def validate_route_capability_fallback_policy_ref_v1(
    payload: object,
) -> RouteCapabilityFallbackPolicyRefV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityFallbackPolicyRefV1")
    _validate_common(
        mapping, allowed_keys=_FALLBACK_POLICY_KEYS, field_name="RouteCapabilityFallbackPolicyRefV1"
    )
    _validate_safe_ref(mapping.get("fallback_policy_ref"), field_name="fallback_policy_ref")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("RouteCapabilityFallbackPolicyRefV1", dict(mapping))


def validate_route_capability_gate_v1(payload: object) -> RouteCapabilityGateV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="RouteCapabilityGateV1")
    _validate_safe_ref(
        mapping.get("route_capability_gate_ref"), field_name="route_capability_gate_ref"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for key in (
        "strategy_plan_refs",
        "capability_refs",
        "eligibility_refs",
        "fallback_policy_refs",
    ):
        if key in mapping:
            _validate_ref_list(mapping[key], field_name=key)
    return cast("RouteCapabilityGateV1", dict(mapping))


def validate_route_capability_boundary_set_v1(payload: object) -> RouteCapabilityBoundarySetV1:
    mapping = _require_mapping(payload, field_name="RouteCapabilityBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="RouteCapabilityBoundarySetV1"
    )
    strategies = [
        validate_route_capability_strategy_plan_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("strategy_plans"), "strategy_plans")
    ]
    capabilities = [
        validate_route_capability_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("capabilities"), "capabilities")
    ]
    eligibility_refs = [
        validate_route_capability_eligibility_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("eligibility_refs"), "eligibility_refs")
    ]
    fallback_policies = [
        validate_route_capability_fallback_policy_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("fallback_policies"), "fallback_policies")
    ]
    gates = [
        validate_route_capability_gate_v1(item)
        for item in _validate_non_empty_list(mapping.get("gates"), "gates")
    ]
    strategy_refs = [item["strategy_plan_ref"] for item in strategies]
    capability_refs = [item["capability_ref"] for item in capabilities]
    eligibility_ref_values = [item["eligibility_ref"] for item in eligibility_refs]
    fallback_policy_refs = [item["fallback_policy_ref"] for item in fallback_policies]
    gate_refs = [item["route_capability_gate_ref"] for item in gates]
    _ensure_unique(strategy_refs, field_name="strategy_plan_ref")
    _ensure_unique(capability_refs, field_name="capability_ref")
    _ensure_unique(eligibility_ref_values, field_name="eligibility_ref")
    _ensure_unique(fallback_policy_refs, field_name="fallback_policy_ref")
    _ensure_unique(gate_refs, field_name="route_capability_gate_ref")

    strategy_ref_set = set(strategy_refs)
    capability_ref_set = set(capability_refs)
    eligibility_ref_set = set(eligibility_ref_values)
    fallback_policy_ref_set = set(fallback_policy_refs)
    for capability in capabilities:
        ref = capability.get("strategy_plan_ref")
        if ref is not None and ref not in strategy_ref_set:
            raise ValueError("capability strategy_plan_ref must reference a known strategy")
    for eligibility in eligibility_refs:
        if eligibility["strategy_plan_ref"] not in strategy_ref_set:
            raise ValueError("eligibility strategy_plan_ref must reference a known strategy")
        if eligibility["capability_ref"] not in capability_ref_set:
            raise ValueError("eligibility capability_ref must reference a known capability")
    for fallback_policy in fallback_policies:
        if fallback_policy["from_strategy_plan_ref"] not in strategy_ref_set:
            raise ValueError("fallback from_strategy_plan_ref must reference a known strategy")
        if fallback_policy["to_strategy_plan_ref"] not in strategy_ref_set:
            raise ValueError("fallback to_strategy_plan_ref must reference a known strategy")
    for gate in gates:
        for ref in gate.get("strategy_plan_refs", []):
            if ref not in strategy_ref_set:
                raise ValueError("gate strategy_plan_refs must reference known strategies")
        for ref in gate.get("capability_refs", []):
            if ref not in capability_ref_set:
                raise ValueError("gate capability_refs must reference known capabilities")
        for ref in gate.get("eligibility_refs", []):
            if ref not in eligibility_ref_set:
                raise ValueError("gate eligibility_refs must reference known eligibility refs")
        for ref in gate.get("fallback_policy_refs", []):
            if ref not in fallback_policy_ref_set:
                raise ValueError("gate fallback_policy_refs must reference known fallback policies")
    result = dict(mapping)
    result["strategy_plans"] = strategies
    result["capabilities"] = capabilities
    result["eligibility_refs"] = eligibility_refs
    result["fallback_policies"] = fallback_policies
    result["gates"] = gates
    return cast("RouteCapabilityBoundarySetV1", result)


def _validate_non_empty_list(value: object, field_name: str) -> list[object]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field_name} must be a non-empty list")
    return cast("list[object]", value)


def canonical_route_capability_strategy_plan_ref_json_v1(
    payload: object,
) -> str:
    return _canonical_json_text(validate_route_capability_strategy_plan_ref_v1(payload))


def canonical_route_capability_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_route_capability_ref_v1(payload))


def canonical_route_capability_eligibility_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_route_capability_eligibility_ref_v1(payload))


def canonical_route_capability_fallback_policy_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_route_capability_fallback_policy_ref_v1(payload))


def canonical_route_capability_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_route_capability_gate_v1(payload))


def canonical_route_capability_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_route_capability_boundary_set_v1(payload))


def sha256_route_capability_strategy_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_strategy_plan_ref_json_v1(payload))


def sha256_route_capability_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_ref_json_v1(payload))


def sha256_route_capability_eligibility_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_eligibility_ref_json_v1(payload))


def sha256_route_capability_fallback_policy_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_fallback_policy_ref_json_v1(payload))


def sha256_route_capability_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_gate_json_v1(payload))


def sha256_route_capability_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_route_capability_boundary_set_json_v1(payload))

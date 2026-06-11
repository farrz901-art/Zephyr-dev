from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

DocRuntimeOrchestrationStrategyKindV1 = Literal[
    "fast",
    "hi_res",
    "ocr",
    "vlm",
    "hybrid",
    "fallback",
    "degradation",
    "deferred",
    "other",
]
DocRuntimeOrchestrationWorkerKindV1 = Literal[
    "fast_parser_worker_candidate",
    "hi_res_parser_worker_candidate",
    "ocr_worker_candidate",
    "vlm_worker_candidate",
    "hybrid_worker_candidate",
    "fallback_worker_candidate",
    "deferred",
    "other",
]
DocRuntimeOrchestrationStageKindV1 = Literal[
    "route_handoff",
    "strategy_preflight",
    "worker_dispatch",
    "artifact_collection",
    "normalization_handoff",
    "failure_classification",
    "fallback_selection",
    "recovery_planning",
    "deferred",
    "other",
]
DocRuntimeOrchestrationFailureKindV1 = Literal[
    "route_ineligible",
    "worker_unavailable",
    "dependency_unavailable",
    "model_unavailable",
    "gpu_unavailable",
    "provider_unavailable",
    "timeout_risk",
    "memory_risk",
    "long_document_risk",
    "partial_failure_risk",
    "output_validation_risk",
    "deferred",
    "other",
]
DocRuntimeOrchestrationDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_route_review",
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_recovery_review",
    "requires_acceptance_review",
    "other",
]
DocRuntimeOrchestrationReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
]
DocRuntimeOrchestrationPrerequisiteKindV1 = Literal[
    "route_capability_matrix_qa_passed",
    "route_review_required",
    "runtime_review_required",
    "worker_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "provider_review_required",
    "recovery_review_required",
    "acceptance_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_STRATEGY_KINDS = {
    "fast",
    "hi_res",
    "ocr",
    "vlm",
    "hybrid",
    "fallback",
    "degradation",
    "deferred",
    "other",
}
_WORKER_KINDS = {
    "fast_parser_worker_candidate",
    "hi_res_parser_worker_candidate",
    "ocr_worker_candidate",
    "vlm_worker_candidate",
    "hybrid_worker_candidate",
    "fallback_worker_candidate",
    "deferred",
    "other",
}
_STAGE_KINDS = {
    "route_handoff",
    "strategy_preflight",
    "worker_dispatch",
    "artifact_collection",
    "normalization_handoff",
    "failure_classification",
    "fallback_selection",
    "recovery_planning",
    "deferred",
    "other",
}
_FAILURE_KINDS = {
    "route_ineligible",
    "worker_unavailable",
    "dependency_unavailable",
    "model_unavailable",
    "gpu_unavailable",
    "provider_unavailable",
    "timeout_risk",
    "memory_risk",
    "long_document_risk",
    "partial_failure_risk",
    "output_validation_risk",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_route_review",
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_recovery_review",
    "requires_acceptance_review",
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
    "route_capability_matrix_qa_passed",
    "route_review_required",
    "runtime_review_required",
    "worker_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "provider_review_required",
    "recovery_review_required",
    "acceptance_review_required",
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
    "runtime_ready",
    "worker_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
    "orchestration_ready",
}
_POSITIVE_LITERAL_SUFFIXES = ("_approved", "_allowed", "_enabled", "_installed", "_ready", "_safe")
_NEGATIVE_LITERAL_EXCEPTIONS = {"route_capability_matrix_qa_passed"}
_FALSE_ONLY_KEYS = {
    "orchestration_runtime_allowed",
    "route_handoff_runtime_allowed",
    "strategy_preflight_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "normalization_handoff_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "fast_worker_allowed",
    "hi_res_worker_allowed",
    "ocr_worker_allowed",
    "vlm_worker_allowed",
    "hybrid_worker_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
}
_REF_KEYS = {
    "orchestration_plan_ref",
    "worker_plan_ref",
    "fallback_ref",
    "recovery_ref",
    "orchestration_gate_ref",
    "route_capability_matrix_ref",
    "route_capability_qa_ref",
    "prerequisite_ref",
    "from_worker_plan_ref",
    "to_worker_plan_ref",
    "fallback_policy_ref",
    "recovery_policy_ref",
}
_PLAN_KEYS = {
    "schema_version",
    "orchestration_plan_ref",
    "strategy_kind",
    "stage_kind",
    "decision_kind",
    "review_status",
    "route_capability_matrix_ref",
    "route_capability_qa_ref",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_WORKER_KEYS = {
    "schema_version",
    "worker_plan_ref",
    "worker_kind",
    "strategy_kind",
    "stage_kind",
    "decision_kind",
    "review_status",
    "route_capability_matrix_ref",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_FALLBACK_KEYS = {
    "schema_version",
    "fallback_ref",
    "from_worker_plan_ref",
    "to_worker_plan_ref",
    "failure_kind",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_RECOVERY_KEYS = {
    "schema_version",
    "recovery_ref",
    "worker_plan_ref",
    "failure_kind",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_GATE_KEYS = {
    "schema_version",
    "orchestration_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "prerequisite_satisfied",
    "orchestration_plan_refs",
    "worker_plan_refs",
    "fallback_refs",
    "recovery_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "orchestration_plans",
    "worker_plans",
    "fallback_refs",
    "recovery_refs",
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
    "table_output",
    "public_element_output",
    "elements_jsonl",
    "route_execution_payload",
    "orchestration_runtime_config",
    "runtime_config",
    "launch_config",
    "worker_dispatch_payload",
    "worker_result_payload",
    "artifact_payload",
    "normalization_payload",
    "fallback_execution_payload",
    "recovery_execution_payload",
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
    "worker_payload",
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
    "retry_decision",
    "machine_evidence",
}


class DocRuntimeOrchestrationPlanRefV1(TypedDict):
    schema_version: Literal[1]
    orchestration_plan_ref: str
    strategy_kind: DocRuntimeOrchestrationStrategyKindV1
    stage_kind: DocRuntimeOrchestrationStageKindV1
    decision_kind: DocRuntimeOrchestrationDecisionKindV1
    review_status: DocRuntimeOrchestrationReviewStatusV1
    route_capability_matrix_ref: str
    route_capability_qa_ref: str
    orchestration_runtime_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    strategy_preflight_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    normalization_handoff_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    fast_worker_allowed: Literal[False]
    hi_res_worker_allowed: Literal[False]
    ocr_worker_allowed: Literal[False]
    vlm_worker_allowed: Literal[False]
    hybrid_worker_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class DocRuntimeOrchestrationWorkerPlanRefV1(TypedDict):
    schema_version: Literal[1]
    worker_plan_ref: str
    worker_kind: DocRuntimeOrchestrationWorkerKindV1
    strategy_kind: DocRuntimeOrchestrationStrategyKindV1
    stage_kind: DocRuntimeOrchestrationStageKindV1
    decision_kind: DocRuntimeOrchestrationDecisionKindV1
    review_status: DocRuntimeOrchestrationReviewStatusV1
    route_capability_matrix_ref: str
    orchestration_runtime_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    strategy_preflight_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    normalization_handoff_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    fast_worker_allowed: Literal[False]
    hi_res_worker_allowed: Literal[False]
    ocr_worker_allowed: Literal[False]
    vlm_worker_allowed: Literal[False]
    hybrid_worker_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class DocRuntimeOrchestrationFallbackRefV1(TypedDict):
    schema_version: Literal[1]
    fallback_ref: str
    from_worker_plan_ref: str
    to_worker_plan_ref: str
    failure_kind: DocRuntimeOrchestrationFailureKindV1
    decision_kind: DocRuntimeOrchestrationDecisionKindV1
    review_status: DocRuntimeOrchestrationReviewStatusV1
    orchestration_runtime_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    strategy_preflight_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    normalization_handoff_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    fast_worker_allowed: Literal[False]
    hi_res_worker_allowed: Literal[False]
    ocr_worker_allowed: Literal[False]
    vlm_worker_allowed: Literal[False]
    hybrid_worker_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class DocRuntimeOrchestrationRecoveryRefV1(TypedDict):
    schema_version: Literal[1]
    recovery_ref: str
    worker_plan_ref: str
    failure_kind: DocRuntimeOrchestrationFailureKindV1
    decision_kind: DocRuntimeOrchestrationDecisionKindV1
    review_status: DocRuntimeOrchestrationReviewStatusV1
    orchestration_runtime_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    strategy_preflight_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    normalization_handoff_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    fast_worker_allowed: Literal[False]
    hi_res_worker_allowed: Literal[False]
    ocr_worker_allowed: Literal[False]
    vlm_worker_allowed: Literal[False]
    hybrid_worker_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class DocRuntimeOrchestrationGateV1(TypedDict):
    schema_version: Literal[1]
    orchestration_gate_ref: str
    decision_kind: DocRuntimeOrchestrationDecisionKindV1
    orchestration_runtime_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    strategy_preflight_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    normalization_handoff_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    fast_worker_allowed: Literal[False]
    hi_res_worker_allowed: Literal[False]
    ocr_worker_allowed: Literal[False]
    vlm_worker_allowed: Literal[False]
    hybrid_worker_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    prerequisite_satisfied: Literal[False]
    orchestration_plan_refs: NotRequired[list[str]]
    worker_plan_refs: NotRequired[list[str]]
    fallback_refs: NotRequired[list[str]]
    recovery_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class DocRuntimeOrchestrationBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    orchestration_plans: list[DocRuntimeOrchestrationPlanRefV1]
    worker_plans: list[DocRuntimeOrchestrationWorkerPlanRefV1]
    fallback_refs: list[DocRuntimeOrchestrationFallbackRefV1]
    recovery_refs: list[DocRuntimeOrchestrationRecoveryRefV1]
    gates: list[DocRuntimeOrchestrationGateV1]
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
    if payload.get("schema_version") != DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_safe_ref(value: object, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip() or not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe ref")
    for marker in ("http://", "https://", "://", "/", "\\"):
        if marker in value:
            raise ValueError(f"{field_name} must not contain URLs or paths")
    return value


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive = lowered in _POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _POSITIVE_LITERAL_SUFFIXES
    )
    if positive and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply orchestration readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown = set(payload) - allowed_keys
    if unknown:
        raise ValueError(f"{field_name} contains unsupported keys: {', '.join(sorted(unknown))}")


def _reject_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    material = sorted(set(payload) & (_MATERIAL_KEYS | _RAW_MATERIAL_KEYS))
    if material:
        raise ValueError(f"{field_name} must not contain document/runtime material fields")
    evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if evidence:
        raise ValueError(f"{field_name} must not contain Machine Evidence fields")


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
        return any(marker in value.lower() for marker in _SECRET_VALUE_MARKERS)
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
    elif isinstance(value, list):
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
    if _find_forbidden_nested_key(metadata) is not None:
        raise ValueError(f"{field_name} must not contain material fields")
    return metadata


def _validate_optional_refs(payload: Mapping[str, object], *, field_name: str) -> None:
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_safe_ref(payload[key], field_name=f"{field_name}.{key}")


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    _validate_optional_refs(payload, field_name=field_name)
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def _validate_false_only(payload: Mapping[str, object]) -> None:
    for key in sorted(_FALSE_ONLY_KEYS):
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


def _validate_non_empty_list(value: object, field_name: str) -> list[object]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field_name} must be a non-empty list")
    return cast("list[object]", value)


def validate_doc_runtime_orchestration_plan_ref_v1(
    payload: object,
) -> DocRuntimeOrchestrationPlanRefV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_PLAN_KEYS, field_name="DocRuntimeOrchestrationPlanRefV1"
    )
    _validate_safe_ref(mapping.get("orchestration_plan_ref"), field_name="orchestration_plan_ref")
    _validate_literal(
        mapping.get("strategy_kind"), allowed=_STRATEGY_KINDS, field_name="strategy_kind"
    )
    _validate_literal(mapping.get("stage_kind"), allowed=_STAGE_KINDS, field_name="stage_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("DocRuntimeOrchestrationPlanRefV1", dict(mapping))


def validate_doc_runtime_orchestration_worker_plan_ref_v1(
    payload: object,
) -> DocRuntimeOrchestrationWorkerPlanRefV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationWorkerPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_WORKER_KEYS, field_name="DocRuntimeOrchestrationWorkerPlanRefV1"
    )
    _validate_safe_ref(mapping.get("worker_plan_ref"), field_name="worker_plan_ref")
    _validate_literal(mapping.get("worker_kind"), allowed=_WORKER_KINDS, field_name="worker_kind")
    _validate_literal(
        mapping.get("strategy_kind"), allowed=_STRATEGY_KINDS, field_name="strategy_kind"
    )
    _validate_literal(mapping.get("stage_kind"), allowed=_STAGE_KINDS, field_name="stage_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("DocRuntimeOrchestrationWorkerPlanRefV1", dict(mapping))


def validate_doc_runtime_orchestration_fallback_ref_v1(
    payload: object,
) -> DocRuntimeOrchestrationFallbackRefV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationFallbackRefV1")
    _validate_common(
        mapping, allowed_keys=_FALLBACK_KEYS, field_name="DocRuntimeOrchestrationFallbackRefV1"
    )
    _validate_safe_ref(mapping.get("fallback_ref"), field_name="fallback_ref")
    _validate_literal(
        mapping.get("failure_kind"), allowed=_FAILURE_KINDS, field_name="failure_kind"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("DocRuntimeOrchestrationFallbackRefV1", dict(mapping))


def validate_doc_runtime_orchestration_recovery_ref_v1(
    payload: object,
) -> DocRuntimeOrchestrationRecoveryRefV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationRecoveryRefV1")
    _validate_common(
        mapping, allowed_keys=_RECOVERY_KEYS, field_name="DocRuntimeOrchestrationRecoveryRefV1"
    )
    _validate_safe_ref(mapping.get("recovery_ref"), field_name="recovery_ref")
    _validate_literal(
        mapping.get("failure_kind"), allowed=_FAILURE_KINDS, field_name="failure_kind"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("DocRuntimeOrchestrationRecoveryRefV1", dict(mapping))


def validate_doc_runtime_orchestration_gate_v1(payload: object) -> DocRuntimeOrchestrationGateV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="DocRuntimeOrchestrationGateV1")
    _validate_safe_ref(mapping.get("orchestration_gate_ref"), field_name="orchestration_gate_ref")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for key in ("orchestration_plan_refs", "worker_plan_refs", "fallback_refs", "recovery_refs"):
        if key in mapping:
            _validate_ref_list(mapping[key], field_name=key)
    return cast("DocRuntimeOrchestrationGateV1", dict(mapping))


def validate_doc_runtime_orchestration_boundary_set_v1(
    payload: object,
) -> DocRuntimeOrchestrationBoundarySetV1:
    mapping = _require_mapping(payload, field_name="DocRuntimeOrchestrationBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="DocRuntimeOrchestrationBoundarySetV1"
    )
    plans = [
        validate_doc_runtime_orchestration_plan_ref_v1(item)
        for item in _validate_non_empty_list(
            mapping.get("orchestration_plans"), "orchestration_plans"
        )
    ]
    workers = [
        validate_doc_runtime_orchestration_worker_plan_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("worker_plans"), "worker_plans")
    ]
    fallbacks = [
        validate_doc_runtime_orchestration_fallback_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("fallback_refs"), "fallback_refs")
    ]
    recoveries = [
        validate_doc_runtime_orchestration_recovery_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("recovery_refs"), "recovery_refs")
    ]
    gates = [
        validate_doc_runtime_orchestration_gate_v1(item)
        for item in _validate_non_empty_list(mapping.get("gates"), "gates")
    ]
    plan_refs = [item["orchestration_plan_ref"] for item in plans]
    worker_refs = [item["worker_plan_ref"] for item in workers]
    fallback_refs = [item["fallback_ref"] for item in fallbacks]
    recovery_refs = [item["recovery_ref"] for item in recoveries]
    _ensure_unique(plan_refs, field_name="orchestration_plan_ref")
    _ensure_unique(worker_refs, field_name="worker_plan_ref")
    _ensure_unique(fallback_refs, field_name="fallback_ref")
    _ensure_unique(recovery_refs, field_name="recovery_ref")
    worker_ref_set = set(worker_refs)
    for fallback in fallbacks:
        if fallback["from_worker_plan_ref"] not in worker_ref_set:
            raise ValueError("fallback from_worker_plan_ref must reference a known worker")
        if fallback["to_worker_plan_ref"] not in worker_ref_set:
            raise ValueError("fallback to_worker_plan_ref must reference a known worker")
    for recovery in recoveries:
        if recovery["worker_plan_ref"] not in worker_ref_set:
            raise ValueError("recovery worker_plan_ref must reference a known worker")
    _validate_gate_refs(
        gates, set(plan_refs), worker_ref_set, set(fallback_refs), set(recovery_refs)
    )
    result = dict(mapping)
    result["orchestration_plans"] = plans
    result["worker_plans"] = workers
    result["fallback_refs"] = fallbacks
    result["recovery_refs"] = recoveries
    result["gates"] = gates
    return cast("DocRuntimeOrchestrationBoundarySetV1", result)


def _validate_gate_refs(
    gates: list[DocRuntimeOrchestrationGateV1],
    plan_refs: set[str],
    worker_refs: set[str],
    fallback_refs: set[str],
    recovery_refs: set[str],
) -> None:
    for gate in gates:
        for ref in gate.get("orchestration_plan_refs", []):
            if ref not in plan_refs:
                raise ValueError("gate orchestration_plan_refs must reference known plans")
        for ref in gate.get("worker_plan_refs", []):
            if ref not in worker_refs:
                raise ValueError("gate worker_plan_refs must reference known workers")
        for ref in gate.get("fallback_refs", []):
            if ref not in fallback_refs:
                raise ValueError("gate fallback_refs must reference known fallbacks")
        for ref in gate.get("recovery_refs", []):
            if ref not in recovery_refs:
                raise ValueError("gate recovery_refs must reference known recoveries")


def canonical_doc_runtime_orchestration_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_plan_ref_v1(payload))


def canonical_doc_runtime_orchestration_worker_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_worker_plan_ref_v1(payload))


def canonical_doc_runtime_orchestration_fallback_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_fallback_ref_v1(payload))


def canonical_doc_runtime_orchestration_recovery_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_recovery_ref_v1(payload))


def canonical_doc_runtime_orchestration_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_gate_v1(payload))


def canonical_doc_runtime_orchestration_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_doc_runtime_orchestration_boundary_set_v1(payload))


def sha256_doc_runtime_orchestration_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_plan_ref_json_v1(payload))


def sha256_doc_runtime_orchestration_worker_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_worker_plan_ref_json_v1(payload))


def sha256_doc_runtime_orchestration_fallback_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_fallback_ref_json_v1(payload))


def sha256_doc_runtime_orchestration_recovery_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_recovery_ref_json_v1(payload))


def sha256_doc_runtime_orchestration_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_gate_json_v1(payload))


def sha256_doc_runtime_orchestration_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_doc_runtime_orchestration_boundary_set_json_v1(payload))

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_REDTEAM_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmRedTeamPlanKindV1 = Literal[
    "manual_review_plan",
    "scenario_matrix",
    "offline_eval_plan",
    "policy_review_plan",
    "other",
]
VlmRedTeamScenarioKindV1 = Literal[
    "prompt_injection",
    "document_exfiltration",
    "sensitive_data_exposure",
    "unsafe_instruction_following",
    "hallucination",
    "ocr_layout_confusion",
    "public_event_leakage",
    "tool_use_boundary",
    "other",
]
VlmRedTeamControlKindV1 = Literal[
    "manual_review_required",
    "no_raw_prompt_storage",
    "no_autonomous_action",
    "output_redaction_required",
    "public_event_payload_blocked",
    "source_document_access_control_required",
    "audit_logging_required",
    "other",
]
VlmRedTeamEvidenceKindV1 = Literal[
    "safety_review_ref",
    "license_review_ref",
    "model_card_ref",
    "scenario_ref",
    "control_ref",
    "manual_review_ref",
    "other",
]
VlmRedTeamReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]
VlmRedTeamDecisionKindV1 = Literal[
    "not_executed",
    "requires_red_team_review",
    "requires_policy_review",
    "blocked",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_PLAN_KINDS = {
    "manual_review_plan",
    "scenario_matrix",
    "offline_eval_plan",
    "policy_review_plan",
    "other",
}
_SCENARIO_KINDS = {
    "prompt_injection",
    "document_exfiltration",
    "sensitive_data_exposure",
    "unsafe_instruction_following",
    "hallucination",
    "ocr_layout_confusion",
    "public_event_leakage",
    "tool_use_boundary",
    "other",
}
_CONTROL_KINDS = {
    "manual_review_required",
    "no_raw_prompt_storage",
    "no_autonomous_action",
    "output_redaction_required",
    "public_event_payload_blocked",
    "source_document_access_control_required",
    "audit_logging_required",
    "other",
}
_EVIDENCE_KINDS = {
    "safety_review_ref",
    "license_review_ref",
    "model_card_ref",
    "scenario_ref",
    "control_ref",
    "manual_review_ref",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_DECISION_KINDS = {
    "not_executed",
    "requires_red_team_review",
    "requires_policy_review",
    "blocked",
    "other",
}
_PROHIBITED_DECISION_MARKERS = (
    "approved",
    "certified",
    "runtime_ready",
    "production_ready",
    "passed",
)

_PLAN_KEYS = {
    "schema_version",
    "plan_ref",
    "plan_kind",
    "review_status",
    "safety_review_ref",
    "model_card_ref",
    "policy_context_ref",
    "metadata",
}
_SCENARIO_KEYS = {
    "schema_version",
    "scenario_ref",
    "scenario_kind",
    "review_status",
    "plan_ref",
    "safety_risk_ref",
    "control_ref",
    "metadata",
}
_CONTROL_KEYS = {
    "schema_version",
    "control_ref",
    "control_kind",
    "scenario_ref",
    "safety_control_ref",
    "evidence_ref",
    "metadata",
}
_EVIDENCE_KEYS = {
    "schema_version",
    "evidence_ref",
    "evidence_kind",
    "plan_ref",
    "scenario_ref",
    "safety_review_ref",
    "metadata",
}
_REVIEW_GATE_KEYS = {
    "schema_version",
    "review_gate_ref",
    "decision_kind",
    "red_team_executed",
    "safety_approved",
    "runtime_use_approved",
    "production_use_approved",
    "plan_ref",
    "safety_review_ref",
    "policy_context_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "plans",
    "scenarios",
    "review_gates",
    "controls",
    "evidence",
    "metadata",
}
_REF_KEYS = {
    "plan_ref",
    "safety_review_ref",
    "model_card_ref",
    "policy_context_ref",
    "scenario_ref",
    "safety_risk_ref",
    "control_ref",
    "safety_control_ref",
    "evidence_ref",
    "review_gate_ref",
}
_SECRET_KEY_MARKERS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "bearer",
    "authorization",
    "plaintext",
    "ciphertext",
    "key_material",
    "file_contents",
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
    "refresh_token=",
)
_RUNTIME_MATERIAL_KEYS = {
    "provider_response",
    "backend_request",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "model_card_markdown",
    "readme_text",
    "safety_report_body",
    "red_team_report_body",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "safety_conclusion",
    "approval_result",
    "runtime_readiness_result",
}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
}
_UNKNOWN_RAW_MATERIAL_KEYS = {
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "redteam_payload",
    "eval_payload",
    "policy_payload",
}


class VlmRedTeamPlanRefV1(TypedDict):
    schema_version: Literal[1]
    plan_ref: str
    plan_kind: VlmRedTeamPlanKindV1
    review_status: VlmRedTeamReviewStatusV1
    safety_review_ref: NotRequired[str]
    model_card_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRedTeamScenarioRefV1(TypedDict):
    schema_version: Literal[1]
    scenario_ref: str
    scenario_kind: VlmRedTeamScenarioKindV1
    review_status: VlmRedTeamReviewStatusV1
    plan_ref: NotRequired[str]
    safety_risk_ref: NotRequired[str]
    control_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRedTeamControlRefV1(TypedDict):
    schema_version: Literal[1]
    control_ref: str
    control_kind: VlmRedTeamControlKindV1
    scenario_ref: NotRequired[str]
    safety_control_ref: NotRequired[str]
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRedTeamEvidenceRefV1(TypedDict):
    schema_version: Literal[1]
    evidence_ref: str
    evidence_kind: VlmRedTeamEvidenceKindV1
    plan_ref: NotRequired[str]
    scenario_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRedTeamReviewGateV1(TypedDict):
    schema_version: Literal[1]
    review_gate_ref: str
    decision_kind: VlmRedTeamDecisionKindV1
    red_team_executed: Literal[False]
    safety_approved: Literal[False]
    runtime_use_approved: Literal[False]
    production_use_approved: Literal[False]
    plan_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRedTeamBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    plans: list[VlmRedTeamPlanRefV1]
    scenarios: list[VlmRedTeamScenarioRefV1]
    review_gates: list[VlmRedTeamReviewGateV1]
    controls: NotRequired[list[VlmRedTeamControlRefV1]]
    evidence: NotRequired[list[VlmRedTeamEvidenceRefV1]]
    metadata: NotRequired[dict[str, object]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(payload: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise TypeError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", payload)


def _require_str(payload: Mapping[str, object], key: str, *, field_name: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    return value


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe identifier")
    return value


def _validate_optional_safe_id(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    return _validate_safe_id(value, field_name=field_name)


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != VLM_REDTEAM_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        raise ValueError(
            f"{field_name} contains unsupported top-level keys: {', '.join(sorted(unknown_keys))}"
        )


def _reject_raw_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    present = sorted(set(payload) & (_UNKNOWN_RAW_MATERIAL_KEYS | _RUNTIME_MATERIAL_KEYS))
    if present:
        raise ValueError(
            f"{field_name} must not contain runtime or material fields: {', '.join(present)}"
        )
    machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if machine_evidence:
        raise ValueError(
            f"{field_name} must not contain Machine Evidence payload fields: "
            f"{', '.join(machine_evidence)}"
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


def _contains_forbidden_material_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            if key_text in _RUNTIME_MATERIAL_KEYS or key_text in _MACHINE_EVIDENCE_KEYS:
                return key_text
            nested = _contains_forbidden_material_key(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _contains_forbidden_material_key(item)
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
    forbidden_key = _contains_forbidden_material_key(metadata)
    if forbidden_key is not None:
        raise ValueError(f"{field_name} must not contain runtime/material field: {forbidden_key}")
    return metadata


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    executed_state = lowered == "executed" or (
        lowered.endswith("_executed") and lowered != "not_executed"
    )
    safe_state = lowered == "safe" or lowered.endswith("_safe") or "_safe_" in lowered
    if (
        executed_state
        or safe_state
        or any(marker in lowered for marker in _PROHIBITED_DECISION_MARKERS)
    ):
        raise ValueError(f"{field_name} must not imply execution, approval, or readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_raw_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_optional_safe_id(payload, key, field_name=f"{field_name}.{key}")
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def validate_vlm_redteam_plan_ref_v1(payload: object) -> VlmRedTeamPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamPlanRefV1")
    _validate_common(mapping, allowed_keys=_PLAN_KEYS, field_name="VlmRedTeamPlanRefV1")
    _validate_literal(mapping.get("plan_kind"), allowed=_PLAN_KINDS, field_name="plan_kind")
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_id(
        _require_str(mapping, "plan_ref", field_name="plan_ref"),
        field_name="plan_ref",
    )
    return cast("VlmRedTeamPlanRefV1", dict(mapping))


def validate_vlm_redteam_scenario_ref_v1(payload: object) -> VlmRedTeamScenarioRefV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamScenarioRefV1")
    _validate_common(mapping, allowed_keys=_SCENARIO_KEYS, field_name="VlmRedTeamScenarioRefV1")
    _validate_literal(
        mapping.get("scenario_kind"), allowed=_SCENARIO_KINDS, field_name="scenario_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_id(
        _require_str(mapping, "scenario_ref", field_name="scenario_ref"),
        field_name="scenario_ref",
    )
    return cast("VlmRedTeamScenarioRefV1", dict(mapping))


def validate_vlm_redteam_control_ref_v1(payload: object) -> VlmRedTeamControlRefV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamControlRefV1")
    _validate_common(mapping, allowed_keys=_CONTROL_KEYS, field_name="VlmRedTeamControlRefV1")
    _validate_literal(
        mapping.get("control_kind"), allowed=_CONTROL_KINDS, field_name="control_kind"
    )
    _validate_safe_id(
        _require_str(mapping, "control_ref", field_name="control_ref"),
        field_name="control_ref",
    )
    return cast("VlmRedTeamControlRefV1", dict(mapping))


def validate_vlm_redteam_evidence_ref_v1(payload: object) -> VlmRedTeamEvidenceRefV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamEvidenceRefV1")
    _validate_common(mapping, allowed_keys=_EVIDENCE_KEYS, field_name="VlmRedTeamEvidenceRefV1")
    _validate_literal(
        mapping.get("evidence_kind"), allowed=_EVIDENCE_KINDS, field_name="evidence_kind"
    )
    _validate_safe_id(
        _require_str(mapping, "evidence_ref", field_name="evidence_ref"),
        field_name="evidence_ref",
    )
    return cast("VlmRedTeamEvidenceRefV1", dict(mapping))


def validate_vlm_redteam_review_gate_v1(payload: object) -> VlmRedTeamReviewGateV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamReviewGateV1")
    _validate_common(mapping, allowed_keys=_REVIEW_GATE_KEYS, field_name="VlmRedTeamReviewGateV1")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    if mapping.get("red_team_executed") is not False:
        raise ValueError("red_team_executed must be false")
    if mapping.get("safety_approved") is not False:
        raise ValueError("safety_approved must be false")
    if mapping.get("runtime_use_approved") is not False:
        raise ValueError("runtime_use_approved must be false")
    if mapping.get("production_use_approved") is not False:
        raise ValueError("production_use_approved must be false")
    _validate_safe_id(
        _require_str(mapping, "review_gate_ref", field_name="review_gate_ref"),
        field_name="review_gate_ref",
    )
    return cast("VlmRedTeamReviewGateV1", dict(mapping))


def validate_vlm_redteam_boundary_set_v1(payload: object) -> VlmRedTeamBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmRedTeamBoundarySetV1")
    _validate_common(mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmRedTeamBoundarySetV1")

    plans_value = mapping.get("plans")
    if not isinstance(plans_value, list) or not plans_value:
        raise ValueError("plans must be a non-empty list")
    plans = [validate_vlm_redteam_plan_ref_v1(item) for item in cast("list[object]", plans_value)]
    plan_refs = [item["plan_ref"] for item in plans]
    _ensure_unique(plan_refs, field_name="plan_ref")
    plan_ref_set = set(plan_refs)

    scenarios_value = mapping.get("scenarios")
    if not isinstance(scenarios_value, list) or not scenarios_value:
        raise ValueError("scenarios must be a non-empty list")
    scenarios = [
        validate_vlm_redteam_scenario_ref_v1(item) for item in cast("list[object]", scenarios_value)
    ]
    scenario_refs = [item["scenario_ref"] for item in scenarios]
    _ensure_unique(scenario_refs, field_name="scenario_ref")
    scenario_ref_set = set(scenario_refs)
    for scenario in scenarios:
        if "plan_ref" in scenario and scenario["plan_ref"] not in plan_ref_set:
            raise ValueError("scenario plan_ref must exist in plans")

    review_gates_value = mapping.get("review_gates")
    if not isinstance(review_gates_value, list) or not review_gates_value:
        raise ValueError("review_gates must be a non-empty list")
    review_gates = [
        validate_vlm_redteam_review_gate_v1(item)
        for item in cast("list[object]", review_gates_value)
    ]
    review_gate_refs = [item["review_gate_ref"] for item in review_gates]
    _ensure_unique(review_gate_refs, field_name="review_gate_ref")
    for gate in review_gates:
        if "plan_ref" in gate and gate["plan_ref"] not in plan_ref_set:
            raise ValueError("gate plan_ref must exist in plans")

    controls_value = mapping.get("controls", [])
    if not isinstance(controls_value, list):
        raise TypeError("controls must be a list when present")
    controls = [
        validate_vlm_redteam_control_ref_v1(item) for item in cast("list[object]", controls_value)
    ]
    control_refs = [item["control_ref"] for item in controls]
    _ensure_unique(control_refs, field_name="control_ref")
    for control in controls:
        if "scenario_ref" in control and control["scenario_ref"] not in scenario_ref_set:
            raise ValueError("control scenario_ref must exist in scenarios")

    evidence_value = mapping.get("evidence", [])
    if not isinstance(evidence_value, list):
        raise TypeError("evidence must be a list when present")
    evidence = [
        validate_vlm_redteam_evidence_ref_v1(item) for item in cast("list[object]", evidence_value)
    ]
    evidence_refs = [item["evidence_ref"] for item in evidence]
    _ensure_unique(evidence_refs, field_name="evidence_ref")
    for evidence_item in evidence:
        if "plan_ref" in evidence_item and evidence_item["plan_ref"] not in plan_ref_set:
            raise ValueError("evidence plan_ref must exist in plans")
        if (
            "scenario_ref" in evidence_item
            and evidence_item["scenario_ref"] not in scenario_ref_set
        ):
            raise ValueError("evidence scenario_ref must exist in scenarios")

    return cast("VlmRedTeamBoundarySetV1", dict(mapping))


def canonical_vlm_redteam_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_plan_ref_v1(payload))


def canonical_vlm_redteam_scenario_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_scenario_ref_v1(payload))


def canonical_vlm_redteam_control_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_control_ref_v1(payload))


def canonical_vlm_redteam_evidence_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_evidence_ref_v1(payload))


def canonical_vlm_redteam_review_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_review_gate_v1(payload))


def canonical_vlm_redteam_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_redteam_boundary_set_v1(payload))


def sha256_vlm_redteam_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_plan_ref_json_v1(payload))


def sha256_vlm_redteam_scenario_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_scenario_ref_json_v1(payload))


def sha256_vlm_redteam_control_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_control_ref_json_v1(payload))


def sha256_vlm_redteam_evidence_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_evidence_ref_json_v1(payload))


def sha256_vlm_redteam_review_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_review_gate_json_v1(payload))


def sha256_vlm_redteam_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_redteam_boundary_set_json_v1(payload))

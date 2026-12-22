from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmPackageRegistrationPlanKindV1 = Literal[
    "root_dependency_wiring_plan",
    "workspace_source_wiring_plan",
    "dependency_group_wiring_plan",
    "import_exposure_plan",
    "ci_check_plan",
    "deferred",
    "other",
]
VlmRootWorkspaceWiringKindV1 = Literal[
    "workspace_member_metadata_existing",
    "root_tool_uv_sources_deferred",
    "root_dependency_wiring_deferred",
    "no_root_source_added",
    "other",
]
VlmRootDependencyGroupKindV1 = Literal[
    "dev_group_deferred",
    "test_group_deferred",
    "runtime_group_deferred",
    "no_dependency_group_added",
    "other",
]
VlmPackageImportExposureKindV1 = Literal[
    "no_import_exposure",
    "future_core_tests_exposure",
    "future_runtime_import_exposure",
    "future_worker_import_exposure",
    "deferred",
    "other",
]
VlmPackageRegistrationDecisionKindV1 = Literal[
    "not_registered",
    "requires_registration_review",
    "requires_dependency_review",
    "requires_ci_review",
    "requires_runtime_review",
    "blocked",
    "other",
]
VlmPackageRegistrationReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_REGISTRATION_PLAN_KINDS = {
    "root_dependency_wiring_plan",
    "workspace_source_wiring_plan",
    "dependency_group_wiring_plan",
    "import_exposure_plan",
    "ci_check_plan",
    "deferred",
    "other",
}
_WORKSPACE_WIRING_KINDS = {
    "workspace_member_metadata_existing",
    "root_tool_uv_sources_deferred",
    "root_dependency_wiring_deferred",
    "no_root_source_added",
    "other",
}
_DEPENDENCY_GROUP_KINDS = {
    "dev_group_deferred",
    "test_group_deferred",
    "runtime_group_deferred",
    "no_dependency_group_added",
    "other",
}
_IMPORT_EXPOSURE_KINDS = {
    "no_import_exposure",
    "future_core_tests_exposure",
    "future_runtime_import_exposure",
    "future_worker_import_exposure",
    "deferred",
    "other",
}
_REGISTRATION_DECISION_KINDS = {
    "not_registered",
    "requires_registration_review",
    "requires_dependency_review",
    "requires_ci_review",
    "requires_runtime_review",
    "blocked",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_PROHIBITED_POSITIVE_LITERAL_VALUES = {
    "registered",
    "wired",
    "approved",
    "ready",
    "enabled",
    "installed",
    "executed",
    "passed",
    "safe",
    "production_ready",
}
_PROHIBITED_LITERAL_SUFFIXES = (
    "_registered",
    "_wired",
    "_approved",
    "_ready",
    "_enabled",
    "_installed",
    "_executed",
    "_passed",
    "_safe",
)
_PROHIBITED_DECISION_MARKERS = (
    "registered",
    "wired",
    "approved",
    "ready",
    "enabled",
    "installed",
    "executed",
    "passed",
    "safe",
    "production_ready",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {
    "not_registered",
    "no_root_source_added",
    "no_dependency_group_added",
    "no_import_exposure",
}

_REGISTRATION_PLAN_KEYS = {
    "schema_version",
    "registration_plan_ref",
    "registration_plan_kind",
    "review_status",
    "package_registered",
    "package_ref",
    "skeleton_ref",
    "runtime_plan_ref",
    "metadata",
}
_WORKSPACE_WIRING_PLAN_KEYS = {
    "schema_version",
    "workspace_wiring_plan_ref",
    "workspace_wiring_kind",
    "root_source_added",
    "root_dependency_added",
    "package_ref",
    "workspace_member_ref",
    "metadata",
}
_DEPENDENCY_GROUP_PLAN_KEYS = {
    "schema_version",
    "dependency_group_plan_ref",
    "dependency_group_kind",
    "dependency_group_added",
    "dependency_install_allowed",
    "package_ref",
    "dependency_group_ref",
    "metadata",
}
_IMPORT_EXPOSURE_PLAN_KEYS = {
    "schema_version",
    "import_exposure_plan_ref",
    "import_exposure_kind",
    "import_exposure_approved",
    "package_ref",
    "exposure_scope_ref",
    "metadata",
}
_REGISTRATION_GATE_KEYS = {
    "schema_version",
    "registration_gate_ref",
    "decision_kind",
    "package_registration_allowed",
    "root_dependency_wiring_allowed",
    "root_source_wiring_allowed",
    "dependency_group_wiring_allowed",
    "import_exposure_allowed",
    "dependency_install_allowed",
    "runtime_import_allowed",
    "registration_plan_ref",
    "workspace_wiring_plan_ref",
    "dependency_group_plan_ref",
    "import_exposure_plan_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "registration_plans",
    "registration_gates",
    "workspace_wiring_plans",
    "dependency_group_plans",
    "import_exposure_plans",
    "metadata",
}
_REF_KEYS = {
    "registration_plan_ref",
    "package_ref",
    "skeleton_ref",
    "runtime_plan_ref",
    "workspace_wiring_plan_ref",
    "workspace_member_ref",
    "dependency_group_plan_ref",
    "dependency_group_ref",
    "import_exposure_plan_ref",
    "exposure_scope_ref",
    "registration_gate_ref",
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
    "root_pyproject_snippet",
    "uv_lock_entry",
    "dependency_spec",
    "dependency_group_payload",
    "tool_uv_sources_payload",
    "import_statement",
    "runtime_import",
    "package_source",
    "module_source",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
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
    "package_payload",
    "dependency_payload",
    "registration_payload",
    "wiring_payload",
}


class VlmPackageRegistrationPlanRefV1(TypedDict):
    schema_version: Literal[1]
    registration_plan_ref: str
    registration_plan_kind: VlmPackageRegistrationPlanKindV1
    review_status: VlmPackageRegistrationReviewStatusV1
    package_registered: Literal[False]
    package_ref: NotRequired[str]
    skeleton_ref: NotRequired[str]
    runtime_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRootWorkspaceWiringPlanRefV1(TypedDict):
    schema_version: Literal[1]
    workspace_wiring_plan_ref: str
    workspace_wiring_kind: VlmRootWorkspaceWiringKindV1
    root_source_added: Literal[False]
    root_dependency_added: Literal[False]
    package_ref: NotRequired[str]
    workspace_member_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRootDependencyGroupPlanRefV1(TypedDict):
    schema_version: Literal[1]
    dependency_group_plan_ref: str
    dependency_group_kind: VlmRootDependencyGroupKindV1
    dependency_group_added: Literal[False]
    dependency_install_allowed: Literal[False]
    package_ref: NotRequired[str]
    dependency_group_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageImportExposurePlanRefV1(TypedDict):
    schema_version: Literal[1]
    import_exposure_plan_ref: str
    import_exposure_kind: VlmPackageImportExposureKindV1
    import_exposure_approved: Literal[False]
    package_ref: NotRequired[str]
    exposure_scope_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageRegistrationGateV1(TypedDict):
    schema_version: Literal[1]
    registration_gate_ref: str
    decision_kind: VlmPackageRegistrationDecisionKindV1
    package_registration_allowed: Literal[False]
    root_dependency_wiring_allowed: Literal[False]
    root_source_wiring_allowed: Literal[False]
    dependency_group_wiring_allowed: Literal[False]
    import_exposure_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    runtime_import_allowed: Literal[False]
    registration_plan_ref: NotRequired[str]
    workspace_wiring_plan_ref: NotRequired[str]
    dependency_group_plan_ref: NotRequired[str]
    import_exposure_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageRegistrationBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    registration_plans: list[VlmPackageRegistrationPlanRefV1]
    registration_gates: list[VlmPackageRegistrationGateV1]
    workspace_wiring_plans: NotRequired[list[VlmRootWorkspaceWiringPlanRefV1]]
    dependency_group_plans: NotRequired[list[VlmRootDependencyGroupPlanRefV1]]
    import_exposure_plans: NotRequired[list[VlmPackageImportExposurePlanRefV1]]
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
    if payload.get("schema_version") != VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION:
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
            if (
                key_text in _RUNTIME_MATERIAL_KEYS
                or key_text in _MACHINE_EVIDENCE_KEYS
                or key_text in _UNKNOWN_RAW_MATERIAL_KEYS
            ):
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
    positive_state = lowered in _PROHIBITED_POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _PROHIBITED_LITERAL_SUFFIXES
    )
    if positive_state and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply registration, wiring, or approval")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_decision_kind(value: object) -> str:
    decision = _validate_literal(
        value, allowed=_REGISTRATION_DECISION_KINDS, field_name="decision_kind"
    )
    lowered = decision.lower()
    if lowered != "not_registered" and any(
        marker in lowered for marker in _PROHIBITED_DECISION_MARKERS
    ):
        raise ValueError("decision_kind must not imply registration, wiring, or approval")
    return decision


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


def validate_vlm_package_registration_plan_ref_v1(
    payload: object,
) -> VlmPackageRegistrationPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageRegistrationPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_REGISTRATION_PLAN_KEYS,
        field_name="VlmPackageRegistrationPlanRefV1",
    )
    _validate_literal(
        mapping.get("registration_plan_kind"),
        allowed=_REGISTRATION_PLAN_KINDS,
        field_name="registration_plan_kind",
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    if mapping.get("package_registered") is not False:
        raise ValueError("package_registered must be false")
    _validate_safe_id(
        _require_str(mapping, "registration_plan_ref", field_name="registration_plan_ref"),
        field_name="registration_plan_ref",
    )
    return cast("VlmPackageRegistrationPlanRefV1", dict(mapping))


def validate_vlm_root_workspace_wiring_plan_ref_v1(
    payload: object,
) -> VlmRootWorkspaceWiringPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRootWorkspaceWiringPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_WORKSPACE_WIRING_PLAN_KEYS,
        field_name="VlmRootWorkspaceWiringPlanRefV1",
    )
    _validate_literal(
        mapping.get("workspace_wiring_kind"),
        allowed=_WORKSPACE_WIRING_KINDS,
        field_name="workspace_wiring_kind",
    )
    if mapping.get("root_source_added") is not False:
        raise ValueError("root_source_added must be false")
    if mapping.get("root_dependency_added") is not False:
        raise ValueError("root_dependency_added must be false")
    _validate_safe_id(
        _require_str(mapping, "workspace_wiring_plan_ref", field_name="workspace_wiring_plan_ref"),
        field_name="workspace_wiring_plan_ref",
    )
    return cast("VlmRootWorkspaceWiringPlanRefV1", dict(mapping))


def validate_vlm_root_dependency_group_plan_ref_v1(
    payload: object,
) -> VlmRootDependencyGroupPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRootDependencyGroupPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_DEPENDENCY_GROUP_PLAN_KEYS,
        field_name="VlmRootDependencyGroupPlanRefV1",
    )
    _validate_literal(
        mapping.get("dependency_group_kind"),
        allowed=_DEPENDENCY_GROUP_KINDS,
        field_name="dependency_group_kind",
    )
    if mapping.get("dependency_group_added") is not False:
        raise ValueError("dependency_group_added must be false")
    if mapping.get("dependency_install_allowed") is not False:
        raise ValueError("dependency_install_allowed must be false")
    _validate_safe_id(
        _require_str(mapping, "dependency_group_plan_ref", field_name="dependency_group_plan_ref"),
        field_name="dependency_group_plan_ref",
    )
    return cast("VlmRootDependencyGroupPlanRefV1", dict(mapping))


def validate_vlm_package_import_exposure_plan_ref_v1(
    payload: object,
) -> VlmPackageImportExposurePlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageImportExposurePlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_IMPORT_EXPOSURE_PLAN_KEYS,
        field_name="VlmPackageImportExposurePlanRefV1",
    )
    _validate_literal(
        mapping.get("import_exposure_kind"),
        allowed=_IMPORT_EXPOSURE_KINDS,
        field_name="import_exposure_kind",
    )
    if mapping.get("import_exposure_approved") is not False:
        raise ValueError("import_exposure_approved must be false")
    _validate_safe_id(
        _require_str(mapping, "import_exposure_plan_ref", field_name="import_exposure_plan_ref"),
        field_name="import_exposure_plan_ref",
    )
    return cast("VlmPackageImportExposurePlanRefV1", dict(mapping))


def validate_vlm_package_registration_gate_v1(payload: object) -> VlmPackageRegistrationGateV1:
    mapping = _require_mapping(payload, field_name="VlmPackageRegistrationGateV1")
    _validate_common(
        mapping,
        allowed_keys=_REGISTRATION_GATE_KEYS,
        field_name="VlmPackageRegistrationGateV1",
    )
    _validate_decision_kind(mapping.get("decision_kind"))
    for key in (
        "package_registration_allowed",
        "root_dependency_wiring_allowed",
        "root_source_wiring_allowed",
        "dependency_group_wiring_allowed",
        "import_exposure_allowed",
        "dependency_install_allowed",
        "runtime_import_allowed",
    ):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    _validate_safe_id(
        _require_str(mapping, "registration_gate_ref", field_name="registration_gate_ref"),
        field_name="registration_gate_ref",
    )
    return cast("VlmPackageRegistrationGateV1", dict(mapping))


def validate_vlm_package_registration_boundary_set_v1(
    payload: object,
) -> VlmPackageRegistrationBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmPackageRegistrationBoundarySetV1")
    _validate_common(
        mapping,
        allowed_keys=_BOUNDARY_SET_KEYS,
        field_name="VlmPackageRegistrationBoundarySetV1",
    )

    registration_plans_value = mapping.get("registration_plans")
    if not isinstance(registration_plans_value, list) or not registration_plans_value:
        raise ValueError("registration_plans must be a non-empty list")
    registration_plans = [
        validate_vlm_package_registration_plan_ref_v1(item)
        for item in cast("list[object]", registration_plans_value)
    ]
    registration_plan_refs = [item["registration_plan_ref"] for item in registration_plans]
    _ensure_unique(registration_plan_refs, field_name="registration_plan_ref")
    registration_plan_ref_set = set(registration_plan_refs)

    workspace_wiring_plans_value = mapping.get("workspace_wiring_plans", [])
    if not isinstance(workspace_wiring_plans_value, list):
        raise TypeError("workspace_wiring_plans must be a list when present")
    workspace_wiring_plans = [
        validate_vlm_root_workspace_wiring_plan_ref_v1(item)
        for item in cast("list[object]", workspace_wiring_plans_value)
    ]
    workspace_wiring_plan_refs = [
        item["workspace_wiring_plan_ref"] for item in workspace_wiring_plans
    ]
    _ensure_unique(workspace_wiring_plan_refs, field_name="workspace_wiring_plan_ref")
    workspace_wiring_plan_ref_set = set(workspace_wiring_plan_refs)

    dependency_group_plans_value = mapping.get("dependency_group_plans", [])
    if not isinstance(dependency_group_plans_value, list):
        raise TypeError("dependency_group_plans must be a list when present")
    dependency_group_plans = [
        validate_vlm_root_dependency_group_plan_ref_v1(item)
        for item in cast("list[object]", dependency_group_plans_value)
    ]
    dependency_group_plan_refs = [
        item["dependency_group_plan_ref"] for item in dependency_group_plans
    ]
    _ensure_unique(dependency_group_plan_refs, field_name="dependency_group_plan_ref")
    dependency_group_plan_ref_set = set(dependency_group_plan_refs)

    import_exposure_plans_value = mapping.get("import_exposure_plans", [])
    if not isinstance(import_exposure_plans_value, list):
        raise TypeError("import_exposure_plans must be a list when present")
    import_exposure_plans = [
        validate_vlm_package_import_exposure_plan_ref_v1(item)
        for item in cast("list[object]", import_exposure_plans_value)
    ]
    import_exposure_plan_refs = [item["import_exposure_plan_ref"] for item in import_exposure_plans]
    _ensure_unique(import_exposure_plan_refs, field_name="import_exposure_plan_ref")
    import_exposure_plan_ref_set = set(import_exposure_plan_refs)

    registration_gates_value = mapping.get("registration_gates")
    if not isinstance(registration_gates_value, list) or not registration_gates_value:
        raise ValueError("registration_gates must be a non-empty list")
    registration_gates = [
        validate_vlm_package_registration_gate_v1(item)
        for item in cast("list[object]", registration_gates_value)
    ]
    registration_gate_refs = [item["registration_gate_ref"] for item in registration_gates]
    _ensure_unique(registration_gate_refs, field_name="registration_gate_ref")
    for gate in registration_gates:
        if (
            "registration_plan_ref" in gate
            and gate["registration_plan_ref"] not in registration_plan_ref_set
        ):
            raise ValueError("gate registration_plan_ref must exist in registration_plans")
        if (
            "workspace_wiring_plan_ref" in gate
            and gate["workspace_wiring_plan_ref"] not in workspace_wiring_plan_ref_set
        ):
            raise ValueError("gate workspace_wiring_plan_ref must exist in workspace_wiring_plans")
        if (
            "dependency_group_plan_ref" in gate
            and gate["dependency_group_plan_ref"] not in dependency_group_plan_ref_set
        ):
            raise ValueError("gate dependency_group_plan_ref must exist in dependency_group_plans")
        if (
            "import_exposure_plan_ref" in gate
            and gate["import_exposure_plan_ref"] not in import_exposure_plan_ref_set
        ):
            raise ValueError("gate import_exposure_plan_ref must exist in import_exposure_plans")

    return cast("VlmPackageRegistrationBoundarySetV1", dict(mapping))


def canonical_vlm_package_registration_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_registration_plan_ref_v1(payload))


def canonical_vlm_root_workspace_wiring_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_root_workspace_wiring_plan_ref_v1(payload))


def canonical_vlm_root_dependency_group_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_root_dependency_group_plan_ref_v1(payload))


def canonical_vlm_package_import_exposure_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_import_exposure_plan_ref_v1(payload))


def canonical_vlm_package_registration_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_registration_gate_v1(payload))


def canonical_vlm_package_registration_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_registration_boundary_set_v1(payload))


def sha256_vlm_package_registration_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_registration_plan_ref_json_v1(payload))


def sha256_vlm_root_workspace_wiring_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_root_workspace_wiring_plan_ref_json_v1(payload))


def sha256_vlm_root_dependency_group_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_root_dependency_group_plan_ref_json_v1(payload))


def sha256_vlm_package_import_exposure_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_import_exposure_plan_ref_json_v1(payload))


def sha256_vlm_package_registration_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_registration_gate_json_v1(payload))


def sha256_vlm_package_registration_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_registration_boundary_set_json_v1(payload))

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmPackagePlanKindV1 = Literal[
    "future_package",
    "future_worker_package",
    "module_layout_plan",
    "import_policy_plan",
    "dependency_boundary_plan",
    "entrypoint_plan",
    "deferred",
    "other",
]
VlmPackageModuleKindV1 = Literal[
    "provider_adapter_module",
    "runtime_facade_module",
    "worker_entrypoint_module",
    "artifact_writer_module",
    "model_asset_resolver_module",
    "configuration_module",
    "test_module",
    "deferred",
    "other",
]
VlmPackageImportPolicyKindV1 = Literal[
    "core_contracts_only",
    "no_ingest_runtime_import",
    "no_it_stream_import",
    "no_uns_stream_import",
    "no_direct_provider_sdk_import",
    "no_model_runtime_import",
    "no_gpu_runtime_import",
    "deferred",
    "other",
]
VlmPackageDependencyBoundaryKindV1 = Literal[
    "no_dependency_added",
    "dependency_category_ref_only",
    "runtime_dependency_deferred",
    "gpu_dependency_deferred",
    "provider_sdk_deferred",
    "eval_dependency_deferred",
    "other",
]
VlmPackageEntrypointKindV1 = Literal[
    "no_entrypoint_created",
    "future_worker_entrypoint",
    "future_runtime_facade",
    "future_cli_entrypoint",
    "future_service_entrypoint",
    "deferred",
    "other",
]
VlmPackageImplementationDecisionKindV1 = Literal[
    "not_created",
    "requires_package_review",
    "requires_dependency_review",
    "requires_runtime_review",
    "requires_security_review",
    "blocked",
    "other",
]
VlmPackagePlanReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_PACKAGE_PLAN_KINDS = {
    "future_package",
    "future_worker_package",
    "module_layout_plan",
    "import_policy_plan",
    "dependency_boundary_plan",
    "entrypoint_plan",
    "deferred",
    "other",
}
_MODULE_KINDS = {
    "provider_adapter_module",
    "runtime_facade_module",
    "worker_entrypoint_module",
    "artifact_writer_module",
    "model_asset_resolver_module",
    "configuration_module",
    "test_module",
    "deferred",
    "other",
}
_IMPORT_POLICY_KINDS = {
    "core_contracts_only",
    "no_ingest_runtime_import",
    "no_it_stream_import",
    "no_uns_stream_import",
    "no_direct_provider_sdk_import",
    "no_model_runtime_import",
    "no_gpu_runtime_import",
    "deferred",
    "other",
}
_DEPENDENCY_BOUNDARY_KINDS = {
    "no_dependency_added",
    "dependency_category_ref_only",
    "runtime_dependency_deferred",
    "gpu_dependency_deferred",
    "provider_sdk_deferred",
    "eval_dependency_deferred",
    "other",
}
_ENTRYPOINT_KINDS = {
    "no_entrypoint_created",
    "future_worker_entrypoint",
    "future_runtime_facade",
    "future_cli_entrypoint",
    "future_service_entrypoint",
    "deferred",
    "other",
}
_IMPLEMENTATION_DECISION_KINDS = {
    "not_created",
    "requires_package_review",
    "requires_dependency_review",
    "requires_runtime_review",
    "requires_security_review",
    "blocked",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_PROHIBITED_POSITIVE_LITERAL_VALUES = {
    "created",
    "approved",
    "installed",
    "ready",
    "enabled",
    "executed",
    "passed",
    "safe",
    "production_ready",
}
_PROHIBITED_DECISION_MARKERS = (
    "approved",
    "installed",
    "ready",
    "enabled",
    "executed",
    "passed",
    "safe",
    "production_ready",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {
    "not_created",
    "no_entrypoint_created",
    "no_dependency_added",
}

_OWNERSHIP_PLAN_KEYS = {
    "schema_version",
    "package_plan_ref",
    "package_plan_kind",
    "review_status",
    "package_created",
    "future_package_ref",
    "owner_ref",
    "runtime_plan_ref",
    "metadata",
}
_MODULE_PLAN_KEYS = {
    "schema_version",
    "module_plan_ref",
    "module_kind",
    "module_created",
    "package_plan_ref",
    "module_ref",
    "dependency_boundary_ref",
    "metadata",
}
_IMPORT_POLICY_KEYS = {
    "schema_version",
    "import_policy_ref",
    "import_policy_kind",
    "import_policy_approved",
    "package_plan_ref",
    "module_plan_ref",
    "metadata",
}
_DEPENDENCY_BOUNDARY_KEYS = {
    "schema_version",
    "dependency_boundary_ref",
    "dependency_boundary_kind",
    "dependency_added",
    "dependency_install_allowed",
    "package_plan_ref",
    "dependency_category_ref",
    "metadata",
}
_ENTRYPOINT_PLAN_KEYS = {
    "schema_version",
    "entrypoint_plan_ref",
    "entrypoint_kind",
    "entrypoint_created",
    "package_plan_ref",
    "module_plan_ref",
    "runtime_plan_ref",
    "metadata",
}
_IMPLEMENTATION_GATE_KEYS = {
    "schema_version",
    "implementation_gate_ref",
    "decision_kind",
    "package_creation_allowed",
    "module_creation_allowed",
    "dependency_install_allowed",
    "runtime_implementation_allowed",
    "worker_implementation_allowed",
    "provider_sdk_import_allowed",
    "model_download_allowed",
    "package_plan_ref",
    "runtime_plan_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_review_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "package_plans",
    "implementation_gates",
    "module_plans",
    "import_policies",
    "dependency_boundaries",
    "entrypoint_plans",
    "metadata",
}
_REF_KEYS = {
    "package_plan_ref",
    "future_package_ref",
    "owner_ref",
    "runtime_plan_ref",
    "module_plan_ref",
    "module_ref",
    "dependency_boundary_ref",
    "import_policy_ref",
    "dependency_category_ref",
    "entrypoint_plan_ref",
    "implementation_gate_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_review_ref",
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
    "package_source",
    "package_file",
    "module_source",
    "module_file",
    "package_path",
    "module_path",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "runtime_config",
    "launch_config",
    "import_statement",
    "provider_sdk_import",
    "model_runtime_import",
    "gpu_runtime_import",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "red_team_prompt",
    "attack_prompt",
    "exploit_payload",
    "eval_result_body",
    "eval_log",
    "document_text",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "safety_conclusion",
    "license_conclusion",
    "approval_result",
    "runtime_readiness_result",
    "resolved_credential",
    "resolved_secret",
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
    "module_payload",
    "entrypoint_payload",
}


class VlmPackageOwnershipPlanRefV1(TypedDict):
    schema_version: Literal[1]
    package_plan_ref: str
    package_plan_kind: VlmPackagePlanKindV1
    review_status: VlmPackagePlanReviewStatusV1
    package_created: Literal[False]
    future_package_ref: NotRequired[str]
    owner_ref: NotRequired[str]
    runtime_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageModulePlanRefV1(TypedDict):
    schema_version: Literal[1]
    module_plan_ref: str
    module_kind: VlmPackageModuleKindV1
    module_created: Literal[False]
    package_plan_ref: NotRequired[str]
    module_ref: NotRequired[str]
    dependency_boundary_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageImportPolicyRefV1(TypedDict):
    schema_version: Literal[1]
    import_policy_ref: str
    import_policy_kind: VlmPackageImportPolicyKindV1
    import_policy_approved: Literal[False]
    package_plan_ref: NotRequired[str]
    module_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageDependencyBoundaryRefV1(TypedDict):
    schema_version: Literal[1]
    dependency_boundary_ref: str
    dependency_boundary_kind: VlmPackageDependencyBoundaryKindV1
    dependency_added: Literal[False]
    dependency_install_allowed: Literal[False]
    package_plan_ref: NotRequired[str]
    dependency_category_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageEntrypointPlanRefV1(TypedDict):
    schema_version: Literal[1]
    entrypoint_plan_ref: str
    entrypoint_kind: VlmPackageEntrypointKindV1
    entrypoint_created: Literal[False]
    package_plan_ref: NotRequired[str]
    module_plan_ref: NotRequired[str]
    runtime_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageImplementationGateV1(TypedDict):
    schema_version: Literal[1]
    implementation_gate_ref: str
    decision_kind: VlmPackageImplementationDecisionKindV1
    package_creation_allowed: Literal[False]
    module_creation_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    runtime_implementation_allowed: Literal[False]
    worker_implementation_allowed: Literal[False]
    provider_sdk_import_allowed: Literal[False]
    model_download_allowed: Literal[False]
    package_plan_ref: NotRequired[str]
    runtime_plan_ref: NotRequired[str]
    license_review_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    redteam_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackagePlanBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    package_plans: list[VlmPackageOwnershipPlanRefV1]
    implementation_gates: list[VlmPackageImplementationGateV1]
    module_plans: NotRequired[list[VlmPackageModulePlanRefV1]]
    import_policies: NotRequired[list[VlmPackageImportPolicyRefV1]]
    dependency_boundaries: NotRequired[list[VlmPackageDependencyBoundaryRefV1]]
    entrypoint_plans: NotRequired[list[VlmPackageEntrypointPlanRefV1]]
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
    if payload.get("schema_version") != VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION:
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
    positive_state = (
        lowered in _PROHIBITED_POSITIVE_LITERAL_VALUES
        or lowered.endswith("_approved")
        or lowered.endswith("_installed")
        or lowered.endswith("_ready")
        or lowered.endswith("_enabled")
        or lowered.endswith("_executed")
        or lowered.endswith("_passed")
        or lowered.endswith("_safe")
        or lowered == "production_ready"
    )
    if positive_state and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply readiness, approval, or execution")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_decision_kind(value: object) -> str:
    decision = _validate_literal(
        value, allowed=_IMPLEMENTATION_DECISION_KINDS, field_name="decision_kind"
    )
    lowered = decision.lower()
    if lowered != "not_created" and any(
        marker in lowered for marker in _PROHIBITED_DECISION_MARKERS
    ):
        raise ValueError("decision_kind must not imply readiness, approval, or execution")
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


def validate_vlm_package_ownership_plan_ref_v1(
    payload: object,
) -> VlmPackageOwnershipPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageOwnershipPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_OWNERSHIP_PLAN_KEYS, field_name="VlmPackageOwnershipPlanRefV1"
    )
    _validate_literal(
        mapping.get("package_plan_kind"),
        allowed=_PACKAGE_PLAN_KINDS,
        field_name="package_plan_kind",
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    if mapping.get("package_created") is not False:
        raise ValueError("package_created must be false")
    _validate_safe_id(
        _require_str(mapping, "package_plan_ref", field_name="package_plan_ref"),
        field_name="package_plan_ref",
    )
    return cast("VlmPackageOwnershipPlanRefV1", dict(mapping))


def validate_vlm_package_module_plan_ref_v1(payload: object) -> VlmPackageModulePlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageModulePlanRefV1")
    _validate_common(
        mapping, allowed_keys=_MODULE_PLAN_KEYS, field_name="VlmPackageModulePlanRefV1"
    )
    _validate_literal(mapping.get("module_kind"), allowed=_MODULE_KINDS, field_name="module_kind")
    if mapping.get("module_created") is not False:
        raise ValueError("module_created must be false")
    _validate_safe_id(
        _require_str(mapping, "module_plan_ref", field_name="module_plan_ref"),
        field_name="module_plan_ref",
    )
    return cast("VlmPackageModulePlanRefV1", dict(mapping))


def validate_vlm_package_import_policy_ref_v1(payload: object) -> VlmPackageImportPolicyRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageImportPolicyRefV1")
    _validate_common(
        mapping, allowed_keys=_IMPORT_POLICY_KEYS, field_name="VlmPackageImportPolicyRefV1"
    )
    _validate_literal(
        mapping.get("import_policy_kind"),
        allowed=_IMPORT_POLICY_KINDS,
        field_name="import_policy_kind",
    )
    if mapping.get("import_policy_approved") is not False:
        raise ValueError("import_policy_approved must be false")
    _validate_safe_id(
        _require_str(mapping, "import_policy_ref", field_name="import_policy_ref"),
        field_name="import_policy_ref",
    )
    return cast("VlmPackageImportPolicyRefV1", dict(mapping))


def validate_vlm_package_dependency_boundary_ref_v1(
    payload: object,
) -> VlmPackageDependencyBoundaryRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageDependencyBoundaryRefV1")
    _validate_common(
        mapping,
        allowed_keys=_DEPENDENCY_BOUNDARY_KEYS,
        field_name="VlmPackageDependencyBoundaryRefV1",
    )
    _validate_literal(
        mapping.get("dependency_boundary_kind"),
        allowed=_DEPENDENCY_BOUNDARY_KINDS,
        field_name="dependency_boundary_kind",
    )
    if mapping.get("dependency_added") is not False:
        raise ValueError("dependency_added must be false")
    if mapping.get("dependency_install_allowed") is not False:
        raise ValueError("dependency_install_allowed must be false")
    _validate_safe_id(
        _require_str(mapping, "dependency_boundary_ref", field_name="dependency_boundary_ref"),
        field_name="dependency_boundary_ref",
    )
    return cast("VlmPackageDependencyBoundaryRefV1", dict(mapping))


def validate_vlm_package_entrypoint_plan_ref_v1(payload: object) -> VlmPackageEntrypointPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageEntrypointPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_ENTRYPOINT_PLAN_KEYS, field_name="VlmPackageEntrypointPlanRefV1"
    )
    _validate_literal(
        mapping.get("entrypoint_kind"), allowed=_ENTRYPOINT_KINDS, field_name="entrypoint_kind"
    )
    if mapping.get("entrypoint_created") is not False:
        raise ValueError("entrypoint_created must be false")
    _validate_safe_id(
        _require_str(mapping, "entrypoint_plan_ref", field_name="entrypoint_plan_ref"),
        field_name="entrypoint_plan_ref",
    )
    return cast("VlmPackageEntrypointPlanRefV1", dict(mapping))


def validate_vlm_package_implementation_gate_v1(payload: object) -> VlmPackageImplementationGateV1:
    mapping = _require_mapping(payload, field_name="VlmPackageImplementationGateV1")
    _validate_common(
        mapping,
        allowed_keys=_IMPLEMENTATION_GATE_KEYS,
        field_name="VlmPackageImplementationGateV1",
    )
    _validate_decision_kind(mapping.get("decision_kind"))
    for key in (
        "package_creation_allowed",
        "module_creation_allowed",
        "dependency_install_allowed",
        "runtime_implementation_allowed",
        "worker_implementation_allowed",
        "provider_sdk_import_allowed",
        "model_download_allowed",
    ):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    _validate_safe_id(
        _require_str(mapping, "implementation_gate_ref", field_name="implementation_gate_ref"),
        field_name="implementation_gate_ref",
    )
    return cast("VlmPackageImplementationGateV1", dict(mapping))


def validate_vlm_package_plan_boundary_set_v1(payload: object) -> VlmPackagePlanBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmPackagePlanBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmPackagePlanBoundarySetV1"
    )

    package_plans_value = mapping.get("package_plans")
    if not isinstance(package_plans_value, list) or not package_plans_value:
        raise ValueError("package_plans must be a non-empty list")
    package_plans = [
        validate_vlm_package_ownership_plan_ref_v1(item)
        for item in cast("list[object]", package_plans_value)
    ]
    package_plan_refs = [item["package_plan_ref"] for item in package_plans]
    _ensure_unique(package_plan_refs, field_name="package_plan_ref")
    package_plan_ref_set = set(package_plan_refs)

    module_plans_value = mapping.get("module_plans", [])
    if not isinstance(module_plans_value, list):
        raise TypeError("module_plans must be a list when present")
    module_plans = [
        validate_vlm_package_module_plan_ref_v1(item)
        for item in cast("list[object]", module_plans_value)
    ]
    module_plan_refs = [item["module_plan_ref"] for item in module_plans]
    _ensure_unique(module_plan_refs, field_name="module_plan_ref")
    module_plan_ref_set = set(module_plan_refs)
    for module in module_plans:
        if "package_plan_ref" in module and module["package_plan_ref"] not in package_plan_ref_set:
            raise ValueError("module package_plan_ref must exist in package_plans")

    import_policies_value = mapping.get("import_policies", [])
    if not isinstance(import_policies_value, list):
        raise TypeError("import_policies must be a list when present")
    import_policies = [
        validate_vlm_package_import_policy_ref_v1(item)
        for item in cast("list[object]", import_policies_value)
    ]
    import_policy_refs = [item["import_policy_ref"] for item in import_policies]
    _ensure_unique(import_policy_refs, field_name="import_policy_ref")
    for policy in import_policies:
        if "package_plan_ref" in policy and policy["package_plan_ref"] not in package_plan_ref_set:
            raise ValueError("import policy package_plan_ref must exist in package_plans")
        if "module_plan_ref" in policy and policy["module_plan_ref"] not in module_plan_ref_set:
            raise ValueError("import policy module_plan_ref must exist in module_plans")

    dependency_boundaries_value = mapping.get("dependency_boundaries", [])
    if not isinstance(dependency_boundaries_value, list):
        raise TypeError("dependency_boundaries must be a list when present")
    dependency_boundaries = [
        validate_vlm_package_dependency_boundary_ref_v1(item)
        for item in cast("list[object]", dependency_boundaries_value)
    ]
    dependency_boundary_refs = [item["dependency_boundary_ref"] for item in dependency_boundaries]
    _ensure_unique(dependency_boundary_refs, field_name="dependency_boundary_ref")
    for dependency in dependency_boundaries:
        if (
            "package_plan_ref" in dependency
            and dependency["package_plan_ref"] not in package_plan_ref_set
        ):
            raise ValueError("dependency package_plan_ref must exist in package_plans")

    entrypoint_plans_value = mapping.get("entrypoint_plans", [])
    if not isinstance(entrypoint_plans_value, list):
        raise TypeError("entrypoint_plans must be a list when present")
    entrypoint_plans = [
        validate_vlm_package_entrypoint_plan_ref_v1(item)
        for item in cast("list[object]", entrypoint_plans_value)
    ]
    entrypoint_plan_refs = [item["entrypoint_plan_ref"] for item in entrypoint_plans]
    _ensure_unique(entrypoint_plan_refs, field_name="entrypoint_plan_ref")
    for entrypoint in entrypoint_plans:
        if (
            "package_plan_ref" in entrypoint
            and entrypoint["package_plan_ref"] not in package_plan_ref_set
        ):
            raise ValueError("entrypoint package_plan_ref must exist in package_plans")
        if (
            "module_plan_ref" in entrypoint
            and entrypoint["module_plan_ref"] not in module_plan_ref_set
        ):
            raise ValueError("entrypoint module_plan_ref must exist in module_plans")

    implementation_gates_value = mapping.get("implementation_gates")
    if not isinstance(implementation_gates_value, list) or not implementation_gates_value:
        raise ValueError("implementation_gates must be a non-empty list")
    implementation_gates = [
        validate_vlm_package_implementation_gate_v1(item)
        for item in cast("list[object]", implementation_gates_value)
    ]
    implementation_gate_refs = [item["implementation_gate_ref"] for item in implementation_gates]
    _ensure_unique(implementation_gate_refs, field_name="implementation_gate_ref")
    for gate in implementation_gates:
        if "package_plan_ref" in gate and gate["package_plan_ref"] not in package_plan_ref_set:
            raise ValueError("gate package_plan_ref must exist in package_plans")

    return cast("VlmPackagePlanBoundarySetV1", dict(mapping))


def canonical_vlm_package_ownership_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_ownership_plan_ref_v1(payload))


def canonical_vlm_package_module_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_module_plan_ref_v1(payload))


def canonical_vlm_package_import_policy_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_import_policy_ref_v1(payload))


def canonical_vlm_package_dependency_boundary_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_dependency_boundary_ref_v1(payload))


def canonical_vlm_package_entrypoint_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_entrypoint_plan_ref_v1(payload))


def canonical_vlm_package_implementation_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_implementation_gate_v1(payload))


def canonical_vlm_package_plan_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_plan_boundary_set_v1(payload))


def sha256_vlm_package_ownership_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_ownership_plan_ref_json_v1(payload))


def sha256_vlm_package_module_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_module_plan_ref_json_v1(payload))


def sha256_vlm_package_import_policy_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_import_policy_ref_json_v1(payload))


def sha256_vlm_package_dependency_boundary_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_dependency_boundary_ref_json_v1(payload))


def sha256_vlm_package_entrypoint_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_entrypoint_plan_ref_json_v1(payload))


def sha256_vlm_package_implementation_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_implementation_gate_json_v1(payload))


def sha256_vlm_package_plan_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_plan_boundary_set_json_v1(payload))

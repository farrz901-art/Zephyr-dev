from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_registration_plan_contracts import (
    validate_vlm_package_import_exposure_plan_ref_v1,
    validate_vlm_package_registration_boundary_set_v1,
    validate_vlm_package_registration_gate_v1,
    validate_vlm_package_registration_plan_ref_v1,
    validate_vlm_root_dependency_group_plan_ref_v1,
    validate_vlm_root_workspace_wiring_plan_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_registration_plan_fixtures import (
    valid_vlm_package_import_exposure_plan_ref_fixture_v1,
    valid_vlm_package_registration_boundary_set_fixture_v1,
    valid_vlm_package_registration_gate_fixture_v1,
    valid_vlm_package_registration_plan_ref_fixture_v1,
    valid_vlm_root_dependency_group_plan_ref_fixture_v1,
    valid_vlm_root_workspace_wiring_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "package_registered",
    "root_source_added",
    "root_dependency_added",
    "dependency_group_added",
    "dependency_install_allowed",
    "import_exposure_approved",
    "package_registration_allowed",
    "root_dependency_wiring_allowed",
    "root_source_wiring_allowed",
    "dependency_group_wiring_allowed",
    "import_exposure_allowed",
    "runtime_import_allowed",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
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
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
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
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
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
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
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
    "vector_db",
    "gpu_runtime",
    "runtime_object",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FALSE_ONLY_KEYS:
                if item is not False:
                    return True
                continue
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
    return False


def test_vlm_package_registration_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_registration_plan_ref_fixture_v1()

    validated = validate_vlm_package_registration_plan_ref_v1(fixture)

    assert validated["registration_plan_kind"] == "root_dependency_wiring_plan"
    assert validated["package_registered"] is False
    assert validated.get("package_ref") == "zephyr_vlm_inert_skeleton_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_root_workspace_wiring_plan_fixture_is_false_only() -> None:
    fixture = valid_vlm_root_workspace_wiring_plan_ref_fixture_v1()

    validated = validate_vlm_root_workspace_wiring_plan_ref_v1(fixture)

    assert validated["workspace_wiring_kind"] == "workspace_member_metadata_existing"
    assert validated["root_source_added"] is False
    assert validated["root_dependency_added"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_root_dependency_group_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_root_dependency_group_plan_ref_fixture_v1()

    validated = validate_vlm_root_dependency_group_plan_ref_v1(fixture)

    assert validated["dependency_group_kind"] == "no_dependency_group_added"
    assert validated["dependency_group_added"] is False
    assert validated["dependency_install_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_import_exposure_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_import_exposure_plan_ref_fixture_v1()

    validated = validate_vlm_package_import_exposure_plan_ref_v1(fixture)

    assert validated["import_exposure_kind"] == "no_import_exposure"
    assert validated["import_exposure_approved"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_registration_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_registration_gate_fixture_v1()

    validated = validate_vlm_package_registration_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_registration_review"
    assert validated["package_registration_allowed"] is False
    assert validated["root_dependency_wiring_allowed"] is False
    assert validated["root_source_wiring_allowed"] is False
    assert validated["dependency_group_wiring_allowed"] is False
    assert validated["import_exposure_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["runtime_import_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_registration_boundary_set_fixture_validates_and_remains_planning_only() -> (
    None
):
    fixture = valid_vlm_package_registration_boundary_set_fixture_v1()

    validated = validate_vlm_package_registration_boundary_set_v1(fixture)

    assert validated["registration_plans"]
    assert validated["registration_gates"]
    workspace_plans = validated.get("workspace_wiring_plans", [])
    dependency_group_plans = validated.get("dependency_group_plans", [])
    import_exposure_plans = validated.get("import_exposure_plans", [])
    assert all(plan["package_registered"] is False for plan in validated["registration_plans"])
    assert all(plan["root_source_added"] is False for plan in workspace_plans)
    assert all(plan["root_dependency_added"] is False for plan in workspace_plans)
    assert all(plan["dependency_group_added"] is False for plan in dependency_group_plans)
    assert all(plan["dependency_install_allowed"] is False for plan in dependency_group_plans)
    assert all(plan["import_exposure_approved"] is False for plan in import_exposure_plans)
    assert all(
        gate["package_registration_allowed"] is False for gate in validated["registration_gates"]
    )
    assert all(
        gate["root_dependency_wiring_allowed"] is False for gate in validated["registration_gates"]
    )
    assert all(
        gate["root_source_wiring_allowed"] is False for gate in validated["registration_gates"]
    )
    assert all(
        gate["dependency_group_wiring_allowed"] is False for gate in validated["registration_gates"]
    )
    assert all(gate["import_exposure_allowed"] is False for gate in validated["registration_gates"])
    assert all(
        gate["dependency_install_allowed"] is False for gate in validated["registration_gates"]
    )
    assert all(gate["runtime_import_allowed"] is False for gate in validated["registration_gates"])
    assert {
        plan.get("package_ref") for plan in validated["registration_plans"] if "package_ref" in plan
    } == {"zephyr_vlm_inert_skeleton_ref"}
    assert not _contains_forbidden_fixture_data(fixture)

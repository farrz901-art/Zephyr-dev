from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_registration_plan_contracts import (
    VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageImportExposurePlanRefV1,
    VlmPackageRegistrationBoundarySetV1,
    VlmPackageRegistrationGateV1,
    VlmPackageRegistrationPlanRefV1,
    VlmRootDependencyGroupPlanRefV1,
    VlmRootWorkspaceWiringPlanRefV1,
)


def valid_vlm_package_registration_plan_ref_fixture_v1() -> VlmPackageRegistrationPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "registration_plan_ref": "vlm_package_registration_plan_root_wiring_deferred",
        "registration_plan_kind": "root_dependency_wiring_plan",
        "review_status": "planned",
        "package_registered": False,
        "package_ref": "zephyr_vlm_inert_skeleton_ref",
        "skeleton_ref": "zephyr_vlm_inert_skeleton_ref",
        "runtime_plan_ref": "vlm_runtime_plan_deferred_ref",
        "metadata": {"fixture": "vlm_package_registration_plan_ref_v1"},
    }


def valid_vlm_root_workspace_wiring_plan_ref_fixture_v1() -> VlmRootWorkspaceWiringPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "workspace_wiring_plan_ref": "vlm_root_workspace_wiring_plan_sources_deferred",
        "workspace_wiring_kind": "workspace_member_metadata_existing",
        "root_source_added": False,
        "root_dependency_added": False,
        "package_ref": "zephyr_vlm_inert_skeleton_ref",
        "workspace_member_ref": "zephyr_vlm_workspace_member_metadata_ref",
        "metadata": {"fixture": "vlm_root_workspace_wiring_plan_ref_v1"},
    }


def valid_vlm_root_dependency_group_plan_ref_fixture_v1() -> VlmRootDependencyGroupPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_group_plan_ref": "vlm_root_dependency_group_plan_deferred",
        "dependency_group_kind": "no_dependency_group_added",
        "dependency_group_added": False,
        "dependency_install_allowed": False,
        "package_ref": "zephyr_vlm_inert_skeleton_ref",
        "dependency_group_ref": "vlm_dependency_group_review_deferred_ref",
        "metadata": {"fixture": "vlm_root_dependency_group_plan_ref_v1"},
    }


def valid_vlm_package_import_exposure_plan_ref_fixture_v1() -> VlmPackageImportExposurePlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "import_exposure_plan_ref": "vlm_package_import_exposure_plan_deferred",
        "import_exposure_kind": "no_import_exposure",
        "import_exposure_approved": False,
        "package_ref": "zephyr_vlm_inert_skeleton_ref",
        "exposure_scope_ref": "vlm_import_exposure_review_deferred_ref",
        "metadata": {"fixture": "vlm_package_import_exposure_plan_ref_v1"},
    }


def valid_vlm_package_registration_gate_fixture_v1() -> VlmPackageRegistrationGateV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "registration_gate_ref": "vlm_package_registration_gate_deferred",
        "decision_kind": "requires_registration_review",
        "package_registration_allowed": False,
        "root_dependency_wiring_allowed": False,
        "root_source_wiring_allowed": False,
        "dependency_group_wiring_allowed": False,
        "import_exposure_allowed": False,
        "dependency_install_allowed": False,
        "runtime_import_allowed": False,
        "registration_plan_ref": "vlm_package_registration_plan_root_wiring_deferred",
        "workspace_wiring_plan_ref": "vlm_root_workspace_wiring_plan_sources_deferred",
        "dependency_group_plan_ref": "vlm_root_dependency_group_plan_deferred",
        "import_exposure_plan_ref": "vlm_package_import_exposure_plan_deferred",
        "metadata": {"fixture": "vlm_package_registration_gate_v1"},
    }


def valid_vlm_package_registration_boundary_set_fixture_v1() -> VlmPackageRegistrationBoundarySetV1:
    return {
        "schema_version": VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "registration_plans": [valid_vlm_package_registration_plan_ref_fixture_v1()],
        "workspace_wiring_plans": [valid_vlm_root_workspace_wiring_plan_ref_fixture_v1()],
        "dependency_group_plans": [valid_vlm_root_dependency_group_plan_ref_fixture_v1()],
        "import_exposure_plans": [valid_vlm_package_import_exposure_plan_ref_fixture_v1()],
        "registration_gates": [valid_vlm_package_registration_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_registration_boundary_set_v1"},
    }

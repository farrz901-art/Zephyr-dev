from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

ExportPolicyTier = Literal[
    "stable_runtime",
    "internal_support",
    "fixture_test_support",
    "planning_governance",
    "legacy_or_compatibility",
    "unknown_needs_review",
]

_STABLE_RUNTIME: Final[ExportPolicyTier] = "stable_runtime"
_INTERNAL_SUPPORT: Final[ExportPolicyTier] = "internal_support"
_FIXTURE_TEST_SUPPORT: Final[ExportPolicyTier] = "fixture_test_support"
_PLANNING_GOVERNANCE: Final[ExportPolicyTier] = "planning_governance"
_LEGACY_OR_COMPATIBILITY: Final[ExportPolicyTier] = "legacy_or_compatibility"
_UNKNOWN_NEEDS_REVIEW: Final[ExportPolicyTier] = "unknown_needs_review"


@dataclass(frozen=True)
class ExportPolicyEntry:
    pattern: str
    tier: ExportPolicyTier
    rationale: str


_PLANNING_MODULE_PREFIXES: Final[tuple[str, ...]] = (
    "doc_runtime_actual_implementation_plan",
    "doc_runtime_implementation_plan",
    "doc_runtime_orchestration_plan",
    "doc_runtime_readiness_plan",
    "doc_runtime_runtime_implementation_plan",
    "it_stream_public_sync_plan",
    "job_worker_public_status_plan",
    "plat_public_contract_plan",
    "production_acceptance_plan",
    "route_capability_plan",
    "source_destination_public_view_plan",
    "vlm_package_api_surface_plan",
    "vlm_package_dependency_review_plan",
    "vlm_package_import_exposure_plan",
    "vlm_package_plan",
    "vlm_package_provider_plan",
    "vlm_package_registration_plan",
    "vlm_package_runtime_skeleton_plan",
    "vlm_runtime_plan",
)

_STABLE_RUNTIME_MODULES: Final[tuple[str, ...]] = (
    "batch_report",
    "artifact_manifest",
    "chunk_contracts",
    "config_snapshot",
    "controlled_workflow_runner_contracts",
    "controlled_workflow_runner_policy",
    "delivery_payload",
    "delivery_receipt",
    "embedding_contracts",
    "embedding_provider_contracts",
    "embedding_provider_registry",
    "failure_retry_contracts",
    "failure_retry_policy",
    "healthz",
    "lifecycle",
    "minimal_workflow_runtime",
    "module_contracts",
    "module_runtime_contracts",
    "package_display",
    "package_identity",
    "package_manifest",
    "package_manifest_builder",
    "pipeline_execution_contracts",
    "route_decision",
    "run_index",
    "source_artifact_contracts",
    "source_artifact_pipeline",
    "source_artifact_runtime_contracts",
    "spec",
    "workflow_compile",
    "workflow_compile_contracts",
    "workflow_contracts",
    "workflow_run_replay_contracts",
    "workflow_run_replay_policy",
)

_INTERNAL_SUPPORT_MODULES: Final[tuple[str, ...]] = (
    "artifact_contracts",
    "artifact_lineage_policy",
    "artifact_registry_contracts",
    "chunking_strategy_contracts",
    "chunking_strategy_registry_contracts",
    "chunking_strategy_registry_policy",
    "contract_diagnostics",
    "destination_contracts",
    "destination_identity_contracts",
    "destination_runtime_contracts",
    "export_policy",
    "file_artifact_partition_contracts",
    "file_artifact_pipeline",
    "module_placement_contracts",
    "module_placement_diagnostics",
    "package_delivery_policy",
    "pipeline_bridge",
    "pipeline_bridge_contracts",
    "public_element_contracts",
    "public_element_policy",
    "remote_vector_destination_contracts",
    "remote_vector_destination_registry",
    "rule_based_chunker",
    "source_identity_contracts",
    "vector_destination_contracts",
    "vector_payload_contracts",
    "webhook_event_contracts",
    "workflow_dry_run",
)

_LEGACY_OR_COMPATIBILITY_MODULE_PREFIXES: Final[tuple[str, ...]] = (
    "model_provider",
    "ocr_agent",
    "planning_contracts",
    "planning_dry_run",
    "platform_api",
    "platform_credential_secret",
    "platform_job_run_artifact",
    "platform_policy_reference",
    "runtime_readiness",
    "runtime_readiness_contracts",
    "vlm_license",
    "vlm_modelcard",
    "vlm_provider",
    "vlm_redteam",
    "vlm_safety",
)

_STABLE_RUNTIME_NAME_MARKERS: Final[tuple[str, ...]] = (
    "artifact",
    "batchreport",
    "batch_report",
    "chunk",
    "configsnapshot",
    "config_snapshot",
    "controlledworkflow",
    "controlled_workflow",
    "deliverypayload",
    "delivery_payload",
    "deliveryreceipt",
    "delivery_receipt",
    "embedding",
    "failure",
    "health",
    "lifecycle",
    "module",
    "package",
    "pipeline",
    "retry",
    "runindex",
    "run_index",
    "routedecision",
    "route_decision",
    "sourceartifact",
    "source_artifact",
    "workerphase",
    "workflow",
)

_INTERNAL_SUPPORT_NAME_MARKERS: Final[tuple[str, ...]] = (
    "contractmismatch",
    "contract_mismatch",
    "destination",
    "identity",
    "publicelement",
    "public_element",
    "remotevector",
    "remote_vector",
    "sourceidentity",
    "source_identity",
    "vector",
    "webhook",
)

_PLANNING_NAME_MARKERS: Final[tuple[str, ...]] = (
    "actualimplementationplan",
    "actual_implementation_plan",
    "docruntimeactualimplementation",
    "docruntimeimplementationplan",
    "docruntimeorchestrationplan",
    "docruntimereadinessplan",
    "docruntimeruntimeimplementationplan",
    "doc_runtime_actual_implementation",
    "doc_runtime_implementation_plan",
    "doc_runtime_orchestration_plan",
    "doc_runtime_readiness_plan",
    "doc_runtime_runtime_implementation_plan",
    "itstreampublicsyncplan",
    "it_stream_public_sync_plan",
    "jobworkerpublicstatusplan",
    "job_worker_public_status_plan",
    "platpubliccontractplan",
    "plat_public_contract_plan",
    "productionacceptanceplan",
    "production_acceptance_plan",
    "routecapabilityplan",
    "route_capability_plan",
    "sourcedestinationpublicviewplan",
    "source_destination_public_view_plan",
    "vlmpackageplan",
    "vlmpackageruntime",
    "vlmruntimeplan",
    "vlm_package",
    "vlm_runtime_plan",
)

_LEGACY_NAME_MARKERS: Final[tuple[str, ...]] = (
    "modelprovider",
    "model_provider",
    "ocragent",
    "ocr_agent",
    "planningcontract",
    "planning_contract",
    "dryrunplan",
    "dry_run_plan",
    "platform",
    "runtimereadiness",
    "runtime_readiness",
    "vlmlicense",
    "vlm_license",
    "vlmmodelcard",
    "vlm_modelcard",
    "vlmprovider",
    "vlm_provider",
    "vlmredteam",
    "vlm_redteam",
    "vlmsafety",
    "vlm_safety",
)

EXPORT_POLICY_ENTRIES: Final[tuple[ExportPolicyEntry, ...]] = (
    ExportPolicyEntry(
        "doc_runtime_*_plan*",
        _PLANNING_GOVERNANCE,
        "historical planning compatibility surface",
    ),
    ExportPolicyEntry("vlm_package_*_plan*", _PLANNING_GOVERNANCE, "VLM package plan surface"),
    ExportPolicyEntry("*_fixtures", _FIXTURE_TEST_SUPPORT, "fixture/test helper surface"),
    ExportPolicyEntry("healthz/lifecycle/batch_report", _STABLE_RUNTIME, "real runtime consumers"),
    ExportPolicyEntry("chunk/embedding/vector/source_artifact", _STABLE_RUNTIME, "flow consumers"),
    ExportPolicyEntry("artifact/pipeline/package/run/workflow", _INTERNAL_SUPPORT, "support layer"),
    ExportPolicyEntry(
        "platform/vlm/ocr/model readiness", _LEGACY_OR_COMPATIBILITY, "compat surface"
    ),
)


def _module_leaf(module_name: str) -> str:
    return module_name.rsplit(".", maxsplit=1)[-1]


def _compact(value: str) -> str:
    return "".join(value.split("_")).lower()


def classify_contract_module_name(module_name: str) -> ExportPolicyTier:
    leaf = _module_leaf(module_name)
    if leaf == "__init__":
        return _INTERNAL_SUPPORT
    if leaf.endswith("_fixtures"):
        return _FIXTURE_TEST_SUPPORT
    if leaf in _STABLE_RUNTIME_MODULES:
        return _STABLE_RUNTIME
    if leaf in _INTERNAL_SUPPORT_MODULES:
        return _INTERNAL_SUPPORT
    if leaf.startswith(_PLANNING_MODULE_PREFIXES):
        return _PLANNING_GOVERNANCE
    if leaf.startswith(_LEGACY_OR_COMPATIBILITY_MODULE_PREFIXES):
        return _LEGACY_OR_COMPATIBILITY
    return _UNKNOWN_NEEDS_REVIEW


def classify_contract_export_name(name: str) -> ExportPolicyTier:
    normalized = name.lower()
    compact = _compact(name)
    if name.startswith("valid_") or "fixture" in normalized:
        return _FIXTURE_TEST_SUPPORT
    if any(marker in normalized or marker in compact for marker in _PLANNING_NAME_MARKERS):
        return _PLANNING_GOVERNANCE
    if any(marker in normalized or marker in compact for marker in _LEGACY_NAME_MARKERS):
        return _LEGACY_OR_COMPATIBILITY
    if any(marker in normalized or marker in compact for marker in _STABLE_RUNTIME_NAME_MARKERS):
        return _STABLE_RUNTIME
    if any(marker in normalized or marker in compact for marker in _INTERNAL_SUPPORT_NAME_MARKERS):
        return _INTERNAL_SUPPORT
    if name.startswith(
        ("validate_", "canonical_", "sha256_", "default_", "build_", "read_", "write_")
    ):
        return _INTERNAL_SUPPORT
    if name.endswith(("V1", "KindV1", "ConfigV1", "ResultV1", "PolicyV1")):
        return _INTERNAL_SUPPORT
    return _UNKNOWN_NEEDS_REVIEW


def is_planning_governance_export(name: str) -> bool:
    return classify_contract_export_name(name) == _PLANNING_GOVERNANCE


def is_fixture_test_support_export(name: str) -> bool:
    return classify_contract_export_name(name) == _FIXTURE_TEST_SUPPORT


def is_stable_runtime_export(name: str) -> bool:
    return classify_contract_export_name(name) == _STABLE_RUNTIME


__all__ = [
    "EXPORT_POLICY_ENTRIES",
    "ExportPolicyEntry",
    "ExportPolicyTier",
    "classify_contract_export_name",
    "classify_contract_module_name",
    "is_fixture_test_support_export",
    "is_planning_governance_export",
    "is_stable_runtime_export",
]

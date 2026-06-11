from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

ProductionAcceptanceDomainKindV1 = Literal[
    "file_type_strategy_provider_matrix",
    "quality_benchmark",
    "canonical_output_validation",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_risk",
    "partial_failure_recovery",
    "fallback_degradation_acceptance",
    "route_capability_handoff",
    "orchestration_handoff",
    "dependency_review",
    "model_review",
    "provider_review",
    "production_readiness_review",
    "deferred",
    "other",
]
ProductionAcceptanceFileTypeKindV1 = Literal[
    "pdf_text",
    "pdf_scanned",
    "image_document",
    "office_document",
    "html_document",
    "text_document",
    "mixed_document",
    "long_document",
    "table_heavy_document",
    "image_heavy_document",
    "deferred",
    "other",
]
ProductionAcceptanceStrategyKindV1 = Literal[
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
ProductionAcceptanceProviderKindV1 = Literal[
    "none",
    "local_candidate",
    "remote_candidate",
    "local_document_vlm_candidate",
    "ocr_layout_candidate",
    "parser_candidate",
    "deferred",
    "other",
]
ProductionAcceptanceMetricKindV1 = Literal[
    "text_extraction_quality",
    "layout_quality",
    "ocr_quality",
    "vlm_quality",
    "table_quality",
    "image_description_quality",
    "hybrid_reconciliation_quality",
    "canonical_output_validity",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_recovery",
    "partial_failure_recovery",
    "fallback_degradation_quality",
    "deferred",
    "other",
]
ProductionAcceptanceBudgetKindV1 = Literal[
    "latency_ms_budget",
    "memory_mb_budget",
    "gpu_memory_mb_budget",
    "cpu_budget",
    "worker_concurrency_budget",
    "document_length_budget",
    "page_count_budget",
    "artifact_size_budget",
    "deferred",
    "other",
]
ProductionAcceptanceStressKindV1 = Literal[
    "long_document",
    "many_pages",
    "mixed_modal_pages",
    "table_heavy",
    "image_heavy",
    "timeout_risk",
    "memory_risk",
    "partial_failure_risk",
    "output_validation_risk",
    "deferred",
    "other",
]
ProductionAcceptanceFailureRecoveryKindV1 = Literal[
    "timeout_recovery",
    "worker_unavailable_recovery",
    "dependency_unavailable_recovery",
    "model_unavailable_recovery",
    "gpu_unavailable_recovery",
    "provider_unavailable_recovery",
    "partial_output_recovery",
    "fallback_recovery",
    "degradation_recovery",
    "output_validation_recovery",
    "deferred",
    "other",
]
ProductionAcceptanceDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_quality_review",
    "requires_budget_review",
    "requires_stress_review",
    "requires_recovery_review",
    "requires_output_review",
    "requires_acceptance_review",
    "other",
]
ProductionAcceptanceReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
]
ProductionAcceptancePrerequisiteKindV1 = Literal[
    "route_capability_matrix_qa_passed",
    "doc_runtime_orchestration_matrix_qa_passed",
    "dependency_review_required",
    "model_review_required",
    "provider_review_required",
    "quality_review_required",
    "budget_review_required",
    "stress_review_required",
    "recovery_review_required",
    "output_review_required",
    "acceptance_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_DOMAIN_KINDS = {
    "file_type_strategy_provider_matrix",
    "quality_benchmark",
    "canonical_output_validation",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_risk",
    "partial_failure_recovery",
    "fallback_degradation_acceptance",
    "route_capability_handoff",
    "orchestration_handoff",
    "dependency_review",
    "model_review",
    "provider_review",
    "production_readiness_review",
    "deferred",
    "other",
}
_FILE_TYPE_KINDS = {
    "pdf_text",
    "pdf_scanned",
    "image_document",
    "office_document",
    "html_document",
    "text_document",
    "mixed_document",
    "long_document",
    "table_heavy_document",
    "image_heavy_document",
    "deferred",
    "other",
}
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
_PROVIDER_KINDS = {
    "none",
    "local_candidate",
    "remote_candidate",
    "local_document_vlm_candidate",
    "ocr_layout_candidate",
    "parser_candidate",
    "deferred",
    "other",
}
_METRIC_KINDS = {
    "text_extraction_quality",
    "layout_quality",
    "ocr_quality",
    "vlm_quality",
    "table_quality",
    "image_description_quality",
    "hybrid_reconciliation_quality",
    "canonical_output_validity",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_recovery",
    "partial_failure_recovery",
    "fallback_degradation_quality",
    "deferred",
    "other",
}
_BUDGET_KINDS = {
    "latency_ms_budget",
    "memory_mb_budget",
    "gpu_memory_mb_budget",
    "cpu_budget",
    "worker_concurrency_budget",
    "document_length_budget",
    "page_count_budget",
    "artifact_size_budget",
    "deferred",
    "other",
}
_STRESS_KINDS = {
    "long_document",
    "many_pages",
    "mixed_modal_pages",
    "table_heavy",
    "image_heavy",
    "timeout_risk",
    "memory_risk",
    "partial_failure_risk",
    "output_validation_risk",
    "deferred",
    "other",
}
_FAILURE_RECOVERY_KINDS = {
    "timeout_recovery",
    "worker_unavailable_recovery",
    "dependency_unavailable_recovery",
    "model_unavailable_recovery",
    "gpu_unavailable_recovery",
    "provider_unavailable_recovery",
    "partial_output_recovery",
    "fallback_recovery",
    "degradation_recovery",
    "output_validation_recovery",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_quality_review",
    "requires_budget_review",
    "requires_stress_review",
    "requires_recovery_review",
    "requires_output_review",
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
    "acceptance_ready",
    "benchmark_ready",
}
_POSITIVE_LITERAL_SUFFIXES = ("_approved", "_allowed", "_enabled", "_installed", "_ready", "_safe")
_NEGATIVE_LITERAL_EXCEPTIONS = {
    "route_capability_matrix_qa_passed",
    "doc_runtime_orchestration_matrix_qa_passed",
}
_FALSE_ONLY_KEYS = {
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "benchmark_dataset_allowed",
    "benchmark_scoring_allowed",
    "quality_scoring_allowed",
    "budget_measurement_allowed",
    "stress_test_execution_allowed",
    "recovery_test_execution_allowed",
    "route_handoff_runtime_allowed",
    "orchestration_runtime_allowed",
    "strategy_selection_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
}
_REF_KEYS = {
    "matrix_ref",
    "benchmark_plan_ref",
    "quality_gate_ref",
    "budget_gate_ref",
    "stress_gate_ref",
    "recovery_gate_ref",
    "output_gate_ref",
    "production_acceptance_gate_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "prerequisite_ref",
}
_COMMON_COMPONENT_KEYS = {
    "schema_version",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_MATRIX_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "matrix_ref",
    "domain_kind",
    "file_type_kind",
    "strategy_kind",
    "provider_kind",
    "metric_kind",
}
_BENCHMARK_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "benchmark_plan_ref",
    "domain_kind",
    "file_type_kind",
    "strategy_kind",
    "provider_kind",
    "metric_kind",
}
_QUALITY_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "quality_gate_ref",
    "benchmark_plan_ref",
    "metric_kind",
}
_BUDGET_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "budget_gate_ref",
    "benchmark_plan_ref",
    "metric_kind",
    "budget_kind",
}
_STRESS_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "stress_gate_ref",
    "benchmark_plan_ref",
    "metric_kind",
    "stress_kind",
}
_RECOVERY_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "recovery_gate_ref",
    "benchmark_plan_ref",
    "metric_kind",
    "failure_recovery_kind",
}
_OUTPUT_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "output_gate_ref",
    "benchmark_plan_ref",
    "metric_kind",
}
_GATE_KEYS = {
    "schema_version",
    "production_acceptance_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "prerequisite_satisfied",
    "matrix_refs",
    "benchmark_plan_refs",
    "quality_gate_refs",
    "budget_gate_refs",
    "stress_gate_refs",
    "recovery_gate_refs",
    "output_gate_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "matrix_refs",
    "benchmark_plans",
    "quality_gates",
    "budget_gates",
    "stress_gates",
    "recovery_gates",
    "output_gates",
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
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_dataset_payload",
    "benchmark_output",
    "benchmark_result",
    "benchmark_score",
    "benchmark_scoring_output",
    "scoring_output",
    "quality_score_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
    "stress_test_result",
    "recovery_execution_result",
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


class ProductionAcceptanceMatrixRefV1(TypedDict):
    schema_version: Literal[1]
    matrix_ref: str
    domain_kind: ProductionAcceptanceDomainKindV1
    file_type_kind: ProductionAcceptanceFileTypeKindV1
    strategy_kind: ProductionAcceptanceStrategyKindV1
    provider_kind: ProductionAcceptanceProviderKindV1
    metric_kind: ProductionAcceptanceMetricKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceBenchmarkPlanRefV1(TypedDict):
    schema_version: Literal[1]
    benchmark_plan_ref: str
    domain_kind: ProductionAcceptanceDomainKindV1
    file_type_kind: ProductionAcceptanceFileTypeKindV1
    strategy_kind: ProductionAcceptanceStrategyKindV1
    provider_kind: ProductionAcceptanceProviderKindV1
    metric_kind: ProductionAcceptanceMetricKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceQualityGateRefV1(TypedDict):
    schema_version: Literal[1]
    quality_gate_ref: str
    benchmark_plan_ref: str
    metric_kind: ProductionAcceptanceMetricKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceBudgetGateRefV1(TypedDict):
    schema_version: Literal[1]
    budget_gate_ref: str
    benchmark_plan_ref: str
    metric_kind: ProductionAcceptanceMetricKindV1
    budget_kind: ProductionAcceptanceBudgetKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceStressGateRefV1(TypedDict):
    schema_version: Literal[1]
    stress_gate_ref: str
    benchmark_plan_ref: str
    metric_kind: ProductionAcceptanceMetricKindV1
    stress_kind: ProductionAcceptanceStressKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceRecoveryGateRefV1(TypedDict):
    schema_version: Literal[1]
    recovery_gate_ref: str
    benchmark_plan_ref: str
    metric_kind: ProductionAcceptanceMetricKindV1
    failure_recovery_kind: ProductionAcceptanceFailureRecoveryKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceOutputGateRefV1(TypedDict):
    schema_version: Literal[1]
    output_gate_ref: str
    benchmark_plan_ref: str
    metric_kind: ProductionAcceptanceMetricKindV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    review_status: ProductionAcceptanceReviewStatusV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceGateV1(TypedDict):
    schema_version: Literal[1]
    production_acceptance_gate_ref: str
    decision_kind: ProductionAcceptanceDecisionKindV1
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    benchmark_dataset_allowed: Literal[False]
    benchmark_scoring_allowed: Literal[False]
    quality_scoring_allowed: Literal[False]
    budget_measurement_allowed: Literal[False]
    stress_test_execution_allowed: Literal[False]
    recovery_test_execution_allowed: Literal[False]
    route_handoff_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    strategy_selection_allowed: Literal[False]
    worker_dispatch_allowed: Literal[False]
    artifact_collection_allowed: Literal[False]
    fallback_execution_allowed: Literal[False]
    degradation_execution_allowed: Literal[False]
    recovery_execution_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]
    prerequisite_satisfied: Literal[False]
    matrix_refs: NotRequired[list[str]]
    benchmark_plan_refs: NotRequired[list[str]]
    quality_gate_refs: NotRequired[list[str]]
    budget_gate_refs: NotRequired[list[str]]
    stress_gate_refs: NotRequired[list[str]]
    recovery_gate_refs: NotRequired[list[str]]
    output_gate_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class ProductionAcceptanceBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    matrix_refs: list[ProductionAcceptanceMatrixRefV1]
    benchmark_plans: list[ProductionAcceptanceBenchmarkPlanRefV1]
    quality_gates: list[ProductionAcceptanceQualityGateRefV1]
    budget_gates: list[ProductionAcceptanceBudgetGateRefV1]
    stress_gates: list[ProductionAcceptanceStressGateRefV1]
    recovery_gates: list[ProductionAcceptanceRecoveryGateRefV1]
    output_gates: list[ProductionAcceptanceOutputGateRefV1]
    gates: list[ProductionAcceptanceGateV1]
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
    if payload.get("schema_version") != PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION:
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
        raise ValueError(f"{field_name} must not imply production acceptance readiness")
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
        raise ValueError(f"{field_name} must not contain benchmark/runtime material fields")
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


def validate_production_acceptance_matrix_ref_v1(
    payload: object,
) -> ProductionAcceptanceMatrixRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceMatrixRefV1")
    _validate_common(
        mapping, allowed_keys=_MATRIX_KEYS, field_name="ProductionAcceptanceMatrixRefV1"
    )
    _validate_safe_ref(mapping.get("matrix_ref"), field_name="matrix_ref")
    _validate_literal(mapping.get("domain_kind"), allowed=_DOMAIN_KINDS, field_name="domain_kind")
    _validate_literal(
        mapping.get("file_type_kind"), allowed=_FILE_TYPE_KINDS, field_name="file_type_kind"
    )
    _validate_literal(
        mapping.get("strategy_kind"), allowed=_STRATEGY_KINDS, field_name="strategy_kind"
    )
    _validate_literal(
        mapping.get("provider_kind"), allowed=_PROVIDER_KINDS, field_name="provider_kind"
    )
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceMatrixRefV1", dict(mapping))


def validate_production_acceptance_benchmark_plan_ref_v1(
    payload: object,
) -> ProductionAcceptanceBenchmarkPlanRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceBenchmarkPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_BENCHMARK_KEYS, field_name="ProductionAcceptanceBenchmarkPlanRefV1"
    )
    _validate_safe_ref(mapping.get("benchmark_plan_ref"), field_name="benchmark_plan_ref")
    _validate_literal(mapping.get("domain_kind"), allowed=_DOMAIN_KINDS, field_name="domain_kind")
    _validate_literal(
        mapping.get("file_type_kind"), allowed=_FILE_TYPE_KINDS, field_name="file_type_kind"
    )
    _validate_literal(
        mapping.get("strategy_kind"), allowed=_STRATEGY_KINDS, field_name="strategy_kind"
    )
    _validate_literal(
        mapping.get("provider_kind"), allowed=_PROVIDER_KINDS, field_name="provider_kind"
    )
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceBenchmarkPlanRefV1", dict(mapping))


def validate_production_acceptance_quality_gate_ref_v1(
    payload: object,
) -> ProductionAcceptanceQualityGateRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceQualityGateRefV1")
    _validate_common(
        mapping, allowed_keys=_QUALITY_KEYS, field_name="ProductionAcceptanceQualityGateRefV1"
    )
    _validate_safe_ref(mapping.get("quality_gate_ref"), field_name="quality_gate_ref")
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceQualityGateRefV1", dict(mapping))


def validate_production_acceptance_budget_gate_ref_v1(
    payload: object,
) -> ProductionAcceptanceBudgetGateRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceBudgetGateRefV1")
    _validate_common(
        mapping, allowed_keys=_BUDGET_KEYS, field_name="ProductionAcceptanceBudgetGateRefV1"
    )
    _validate_safe_ref(mapping.get("budget_gate_ref"), field_name="budget_gate_ref")
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(mapping.get("budget_kind"), allowed=_BUDGET_KINDS, field_name="budget_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceBudgetGateRefV1", dict(mapping))


def validate_production_acceptance_stress_gate_ref_v1(
    payload: object,
) -> ProductionAcceptanceStressGateRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceStressGateRefV1")
    _validate_common(
        mapping, allowed_keys=_STRESS_KEYS, field_name="ProductionAcceptanceStressGateRefV1"
    )
    _validate_safe_ref(mapping.get("stress_gate_ref"), field_name="stress_gate_ref")
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(mapping.get("stress_kind"), allowed=_STRESS_KINDS, field_name="stress_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceStressGateRefV1", dict(mapping))


def validate_production_acceptance_recovery_gate_ref_v1(
    payload: object,
) -> ProductionAcceptanceRecoveryGateRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceRecoveryGateRefV1")
    _validate_common(
        mapping, allowed_keys=_RECOVERY_KEYS, field_name="ProductionAcceptanceRecoveryGateRefV1"
    )
    _validate_safe_ref(mapping.get("recovery_gate_ref"), field_name="recovery_gate_ref")
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(
        mapping.get("failure_recovery_kind"),
        allowed=_FAILURE_RECOVERY_KINDS,
        field_name="failure_recovery_kind",
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceRecoveryGateRefV1", dict(mapping))


def validate_production_acceptance_output_gate_ref_v1(
    payload: object,
) -> ProductionAcceptanceOutputGateRefV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceOutputGateRefV1")
    _validate_common(
        mapping, allowed_keys=_OUTPUT_KEYS, field_name="ProductionAcceptanceOutputGateRefV1"
    )
    _validate_safe_ref(mapping.get("output_gate_ref"), field_name="output_gate_ref")
    _validate_literal(mapping.get("metric_kind"), allowed=_METRIC_KINDS, field_name="metric_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)
    return cast("ProductionAcceptanceOutputGateRefV1", dict(mapping))


def validate_production_acceptance_gate_v1(payload: object) -> ProductionAcceptanceGateV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="ProductionAcceptanceGateV1")
    _validate_safe_ref(
        mapping.get("production_acceptance_gate_ref"), field_name="production_acceptance_gate_ref"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for key in (
        "matrix_refs",
        "benchmark_plan_refs",
        "quality_gate_refs",
        "budget_gate_refs",
        "stress_gate_refs",
        "recovery_gate_refs",
        "output_gate_refs",
    ):
        if key in mapping:
            _validate_ref_list(mapping[key], field_name=key)
    return cast("ProductionAcceptanceGateV1", dict(mapping))


def validate_production_acceptance_boundary_set_v1(
    payload: object,
) -> ProductionAcceptanceBoundarySetV1:
    mapping = _require_mapping(payload, field_name="ProductionAcceptanceBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="ProductionAcceptanceBoundarySetV1"
    )
    matrices = [
        validate_production_acceptance_matrix_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("matrix_refs"), "matrix_refs")
    ]
    benchmarks = [
        validate_production_acceptance_benchmark_plan_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("benchmark_plans"), "benchmark_plans")
    ]
    quality = [
        validate_production_acceptance_quality_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("quality_gates"), "quality_gates")
    ]
    budgets = [
        validate_production_acceptance_budget_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("budget_gates"), "budget_gates")
    ]
    stress = [
        validate_production_acceptance_stress_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("stress_gates"), "stress_gates")
    ]
    recoveries = [
        validate_production_acceptance_recovery_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("recovery_gates"), "recovery_gates")
    ]
    outputs = [
        validate_production_acceptance_output_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("output_gates"), "output_gates")
    ]
    gates = [
        validate_production_acceptance_gate_v1(item)
        for item in _validate_non_empty_list(mapping.get("gates"), "gates")
    ]
    matrix_refs = [item["matrix_ref"] for item in matrices]
    benchmark_refs = [item["benchmark_plan_ref"] for item in benchmarks]
    quality_refs = [item["quality_gate_ref"] for item in quality]
    budget_refs = [item["budget_gate_ref"] for item in budgets]
    stress_refs = [item["stress_gate_ref"] for item in stress]
    recovery_refs = [item["recovery_gate_ref"] for item in recoveries]
    output_refs = [item["output_gate_ref"] for item in outputs]
    _ensure_unique(matrix_refs, field_name="matrix_ref")
    _ensure_unique(benchmark_refs, field_name="benchmark_plan_ref")
    _ensure_unique(quality_refs, field_name="quality_gate_ref")
    _ensure_unique(budget_refs, field_name="budget_gate_ref")
    _ensure_unique(stress_refs, field_name="stress_gate_ref")
    _ensure_unique(recovery_refs, field_name="recovery_gate_ref")
    _ensure_unique(output_refs, field_name="output_gate_ref")
    _validate_benchmark_links(quality, budgets, stress, recoveries, outputs, set(benchmark_refs))
    _validate_gate_refs(
        gates,
        set(matrix_refs),
        set(benchmark_refs),
        set(quality_refs),
        set(budget_refs),
        set(stress_refs),
        set(recovery_refs),
        set(output_refs),
    )
    result = dict(mapping)
    result["matrix_refs"] = matrices
    result["benchmark_plans"] = benchmarks
    result["quality_gates"] = quality
    result["budget_gates"] = budgets
    result["stress_gates"] = stress
    result["recovery_gates"] = recoveries
    result["output_gates"] = outputs
    result["gates"] = gates
    return cast("ProductionAcceptanceBoundarySetV1", result)


def _validate_benchmark_links(
    quality: list[ProductionAcceptanceQualityGateRefV1],
    budgets: list[ProductionAcceptanceBudgetGateRefV1],
    stress: list[ProductionAcceptanceStressGateRefV1],
    recoveries: list[ProductionAcceptanceRecoveryGateRefV1],
    outputs: list[ProductionAcceptanceOutputGateRefV1],
    benchmark_refs: set[str],
) -> None:
    for item in [*quality, *budgets, *stress, *recoveries, *outputs]:
        if item["benchmark_plan_ref"] not in benchmark_refs:
            raise ValueError("gate benchmark_plan_ref must reference a known benchmark plan")


def _validate_gate_refs(
    gates: list[ProductionAcceptanceGateV1],
    matrix_refs: set[str],
    benchmark_refs: set[str],
    quality_refs: set[str],
    budget_refs: set[str],
    stress_refs: set[str],
    recovery_refs: set[str],
    output_refs: set[str],
) -> None:
    for gate in gates:
        for ref in gate.get("matrix_refs", []):
            if ref not in matrix_refs:
                raise ValueError("gate matrix_refs must reference known matrices")
        for ref in gate.get("benchmark_plan_refs", []):
            if ref not in benchmark_refs:
                raise ValueError("gate benchmark_plan_refs must reference known benchmark plans")
        for ref in gate.get("quality_gate_refs", []):
            if ref not in quality_refs:
                raise ValueError("gate quality_gate_refs must reference known quality gates")
        for ref in gate.get("budget_gate_refs", []):
            if ref not in budget_refs:
                raise ValueError("gate budget_gate_refs must reference known budget gates")
        for ref in gate.get("stress_gate_refs", []):
            if ref not in stress_refs:
                raise ValueError("gate stress_gate_refs must reference known stress gates")
        for ref in gate.get("recovery_gate_refs", []):
            if ref not in recovery_refs:
                raise ValueError("gate recovery_gate_refs must reference known recovery gates")
        for ref in gate.get("output_gate_refs", []):
            if ref not in output_refs:
                raise ValueError("gate output_gate_refs must reference known output gates")


def canonical_production_acceptance_matrix_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_matrix_ref_v1(payload))


def canonical_production_acceptance_benchmark_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_benchmark_plan_ref_v1(payload))


def canonical_production_acceptance_quality_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_quality_gate_ref_v1(payload))


def canonical_production_acceptance_budget_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_budget_gate_ref_v1(payload))


def canonical_production_acceptance_stress_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_stress_gate_ref_v1(payload))


def canonical_production_acceptance_recovery_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_recovery_gate_ref_v1(payload))


def canonical_production_acceptance_output_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_output_gate_ref_v1(payload))


def canonical_production_acceptance_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_gate_v1(payload))


def canonical_production_acceptance_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_production_acceptance_boundary_set_v1(payload))


def sha256_production_acceptance_matrix_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_matrix_ref_json_v1(payload))


def sha256_production_acceptance_benchmark_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_benchmark_plan_ref_json_v1(payload))


def sha256_production_acceptance_quality_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_quality_gate_ref_json_v1(payload))


def sha256_production_acceptance_budget_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_budget_gate_ref_json_v1(payload))


def sha256_production_acceptance_stress_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_stress_gate_ref_json_v1(payload))


def sha256_production_acceptance_recovery_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_recovery_gate_ref_json_v1(payload))


def sha256_production_acceptance_output_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_output_gate_ref_json_v1(payload))


def sha256_production_acceptance_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_gate_json_v1(payload))


def sha256_production_acceptance_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_production_acceptance_boundary_set_json_v1(payload))

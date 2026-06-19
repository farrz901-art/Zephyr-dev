from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

StructuredFlowSupportLevel = Literal[
    "local_operator_supported",
    "internal_support",
    "diagnostics_or_staging_only",
    "public_contract_candidate",
    "production_candidate_requires_phase",
    "not_supported_without_phase",
    "unknown_needs_review",
]
StructuredFlowRisk = Literal["low", "medium", "high"]
StructuredFlowSeparatePhaseReason = Literal[
    "distributed_sync_runtime",
    "connector_catalog_platform",
    "source_connector_runtime",
    "cursor_checkpoint_semantics",
    "exactly_once_or_global_idempotency",
    "ordering_guarantee_semantics",
    "retry_recovery_runtime_policy",
    "vector_runtime_platform",
    "public_api_or_product_surface",
    "public_output_behavior",
    "dependency_or_manifest",
    "benchmark_scoring_authority",
]


@dataclass(frozen=True)
class StructuredFlowBoundarySurface:
    surface_id: str
    support_level: StructuredFlowSupportLevel
    risk: StructuredFlowRisk
    current_scope: str
    not_supported_claims: tuple[str, ...]
    requires_separate_phase_for: tuple[StructuredFlowSeparatePhaseReason, ...]
    evidence_paths: tuple[str, ...]
    future_repair_batch: str
    notes: str

    def to_dict(self) -> dict[str, object]:
        return {
            "surface_id": self.surface_id,
            "support_level": self.support_level,
            "risk": self.risk,
            "current_scope": self.current_scope,
            "not_supported_claims": list(self.not_supported_claims),
            "requires_separate_phase_for": list(self.requires_separate_phase_for),
            "evidence_paths": list(self.evidence_paths),
            "future_repair_batch": self.future_repair_batch,
            "notes": self.notes,
        }


_SURFACES: Final[tuple[StructuredFlowBoundarySurface, ...]] = (
    StructuredFlowBoundarySurface(
        surface_id="source_readers",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Bounded source readers for the current HTTP cursor, PostgreSQL, ClickHouse, Kafka, "
            "and MongoDB structured source set."
        ),
        not_supported_claims=(
            "hosted_connector_marketplace",
            "hosted_connector_platform",
            "distributed_source_runtime",
            "dependency_manifest_authority",
        ),
        requires_separate_phase_for=(
            "source_connector_runtime",
            "connector_catalog_platform",
            "distributed_sync_runtime",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/sources",
            "packages/it-stream/src/it_stream/tests/test_http_source.py",
            "packages/it-stream/src/it_stream/tests/test_second_round_source_batch.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Source readers are real and bounded, not a connector marketplace.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="source_specific_inputs",
        support_level="internal_support",
        risk="high",
        current_scope=(
            "Source-specific config and input shapes for the current retained source kinds and "
            "legacy Airbyte message-json input path."
        ),
        not_supported_claims=(
            "generalized_connector_framework",
            "hosted_connector_platform",
            "source_family_expansion_authority",
            "dependency_manifest_authority",
        ),
        requires_separate_phase_for=(
            "source_connector_runtime",
            "connector_catalog_platform",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/service.py",
            "packages/it-stream/src/it_stream/sources/__init__.py",
            "packages/it-stream/AGENTS.md",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Input shapes stay source-local and bounded until a connector phase promotes them.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="discover_catalog",
        support_level="public_contract_candidate",
        risk="medium",
        current_scope=(
            "Typed discover request/result and catalog contract validators and fixtures for local "
            "structured sync metadata."
        ),
        not_supported_claims=(
            "hosted_catalog_platform",
            "connector_marketplace_catalog",
            "public_catalog_api",
            "product_connector_ui",
        ),
        requires_separate_phase_for=(
            "connector_catalog_platform",
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/structured_sync_contracts.py",
            "packages/it-stream/src/it_stream/tests/test_structured_sync_contracts.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Discover/catalog is contract support, not hosted catalog platform behavior.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="catalog_selection",
        support_level="internal_support",
        risk="medium",
        current_scope=(
            "Catalog, stream, schema, sync mode, cursor field, and primary key selection facts "
            "for current local structured read requests."
        ),
        not_supported_claims=(
            "product_connector_selection_ui",
            "public_catalog_selection_api",
            "hosted_catalog_platform",
            "connector_marketplace_workflow",
        ),
        requires_separate_phase_for=(
            "connector_catalog_platform",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/structured_sync_contracts.py",
            "packages/it-stream/src/it_stream/sync_runtime.py",
            "packages/it-stream/src/it_stream/tests/test_structured_sync_fixtures.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Catalog selection remains internal support, not product connector UI/API.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="cursor_checkpoint",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local cursor checkpoint identity, final cursor state, checkpoint lineage, and "
            "checkpoint artifacts for the supported cursor_v1 subset."
        ),
        not_supported_claims=(
            "distributed_exactly_once_sync",
            "global_checkpoint_service",
            "multi_host_checkpoint_coordination",
            "global_idempotency_runtime",
        ),
        requires_separate_phase_for=(
            "cursor_checkpoint_semantics",
            "exactly_once_or_global_idempotency",
            "distributed_sync_runtime",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/sync_runtime.py",
            "packages/it-stream/src/it_stream/artifacts.py",
            "packages/it-stream/src/it_stream/tests/test_sync_runtime.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Cursor checkpoints are real local semantics, not distributed exactly-once sync.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="incremental_read",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Bounded incremental reads filter records beyond a previous cursor and advance local "
            "cursor checkpoints."
        ),
        not_supported_claims=(
            "global_incremental_sync_guarantee",
            "distributed_exactly_once_sync",
            "cdc_or_changefeed_runtime",
            "consumer_group_rebalance_runtime",
        ),
        requires_separate_phase_for=(
            "distributed_sync_runtime",
            "exactly_once_or_global_idempotency",
            "ordering_guarantee_semantics",
            "source_connector_runtime",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/sync_runtime.py",
            "packages/it-stream/src/it_stream/sources/postgresql_source.py",
            "packages/it-stream/src/it_stream/tests/test_sync_runtime.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Incremental read is local cursor progression, not global sync authority.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="resume_state",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local resume selection and cursor continuation for compatible checkpoint artifacts, "
            "with distinct malformed, incompatible, unsupported, and blocked errors."
        ),
        not_supported_claims=(
            "distributed_recovery_platform",
            "global_exactly_once_resume",
            "fleet_recovery_runtime",
            "non_cursor_progress_resume",
        ),
        requires_separate_phase_for=(
            "retry_recovery_runtime_policy",
            "distributed_sync_runtime",
            "cursor_checkpoint_semantics",
            "exactly_once_or_global_idempotency",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/resume.py",
            "packages/it-stream/src/it_stream/artifacts.py",
            "packages/it-stream/src/it_stream/tests/test_http_source.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Resume state is bounded local recovery, not a distributed recovery platform.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="sync_runtime",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local structured sync runtime builds read requests, record envelopes, batches, final "
            "checkpoints, and read results."
        ),
        not_supported_claims=(
            "production_distributed_scheduler",
            "distributed_sync_runtime",
            "autoscaling_sync_worker",
            "global_exactly_once_runtime",
        ),
        requires_separate_phase_for=(
            "distributed_sync_runtime",
            "exactly_once_or_global_idempotency",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/sync_runtime.py",
            "packages/it-stream/src/it_stream/tests/test_sync_runtime.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Sync runtime is local execution support, not a production distributed scheduler.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="service_runtime",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Local service path normalizes legacy, message-json, and source-backed inputs into "
            "ItProcessResultV1 records, states, and logs."
        ),
        not_supported_claims=(
            "hosted_platform_service",
            "production_distributed_scheduler",
            "public_service_api",
            "connector_marketplace_runtime",
        ),
        requires_separate_phase_for=(
            "distributed_sync_runtime",
            "public_api_or_product_surface",
            "source_connector_runtime",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/service.py",
            "packages/it-stream/src/it_stream/tests/test_service.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Service runtime remains local package behavior, not a hosted service platform.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="batch_projection",
        support_level="diagnostics_or_staging_only",
        risk="medium",
        current_scope=(
            "Projection converts read-result record envelopes into local text document and chunk "
            "artifacts for downstream staging."
        ),
        not_supported_claims=(
            "public_output_authority",
            "vector_runtime_platform",
            "product_export_surface",
            "benchmark_scoring_output",
        ),
        requires_separate_phase_for=(
            "public_output_behavior",
            "vector_runtime_platform",
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/projection.py",
            "packages/it-stream/src/it_stream/tests/test_projection.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Projection is local staging, not public output or vector platform authority.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="vector_handoff",
        support_level="diagnostics_or_staging_only",
        risk="high",
        current_scope=(
            "Vector handoff converts projection chunks into local handoff items and artifacts with "
            "a gate status but no external vector execution."
        ),
        not_supported_claims=(
            "vector_runtime_platform",
            "hosted_vector_service",
            "vector_database_execution",
            "public_output_api",
        ),
        requires_separate_phase_for=(
            "vector_runtime_platform",
            "public_output_behavior",
            "public_api_or_product_surface",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/vector_handoff.py",
            "packages/it-stream/src/it_stream/tests/test_vector_handoff.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Vector handoff is artifact/staging handoff, not vector runtime platform behavior.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="staging_artifacts",
        support_level="diagnostics_or_staging_only",
        risk="medium",
        current_scope=(
            "Local staging artifacts persist read result records, batches, checkpoints, final "
            "checkpoint, manifest, and summary files."
        ),
        not_supported_claims=(
            "durable_production_artifact_store",
            "public_output_api",
            "vector_runtime_platform",
            "product_export_surface",
        ),
        requires_separate_phase_for=(
            "public_output_behavior",
            "public_api_or_product_surface",
            "vector_runtime_platform",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/staging.py",
            "packages/it-stream/src/it_stream/tests/test_staging.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Staging artifacts are local diagnostics/staging, not durable production output.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="error_recovery",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Local recovery errors distinguish malformed, incompatible, unsupported, and blocked "
            "checkpoint/resume conditions."
        ),
        not_supported_claims=(
            "production_recovery_policy",
            "distributed_retry_orchestrator",
            "fleet_recovery_runtime",
            "automatic_compensation_runtime",
        ),
        requires_separate_phase_for=(
            "retry_recovery_runtime_policy",
            "distributed_sync_runtime",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/resume.py",
            "packages/it-stream/src/it_stream/artifacts.py",
            "packages/it-stream/src/it_stream/tests/test_http_source.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Recovery classes are useful locally; production recovery policy needs a phase.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="ordering_idempotency",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Current sources enforce local cursor/offset advancement and deterministic identities "
            "within bounded source reads."
        ),
        not_supported_claims=(
            "global_ordering_guarantee",
            "global_exactly_once_runtime",
            "distributed_idempotency_service",
            "multi_partition_ordering_policy",
        ),
        requires_separate_phase_for=(
            "ordering_guarantee_semantics",
            "exactly_once_or_global_idempotency",
            "distributed_sync_runtime",
            "source_connector_runtime",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/sources/kafka_source.py",
            "packages/it-stream/src/it_stream/sources/mongodb_source.py",
            "packages/it-stream/src/it_stream/identity.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Ordering/idempotency remains local and bounded, not global exactly-once behavior.",
    ),
    StructuredFlowBoundarySurface(
        surface_id="public_sync_view",
        support_level="not_supported_without_phase",
        risk="high",
        current_scope=(
            "No current it-stream surface defines a public product sync/status view; local "
            "reports and artifacts remain internal/operator-facing."
        ),
        not_supported_claims=(
            "public_sync_api",
            "product_status_dashboard",
            "tenant_visible_sync_contract",
            "public_output_authority",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "public_output_behavior",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/it-stream/src/it_stream/staging.py",
            "packages/it-stream/src/it_stream/projection.py",
            "packages/it-stream/src/it_stream/vector_handoff.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-005",
        notes="Public sync/status view is absent and requires an explicit API/product phase.",
    ),
)

_SURFACE_BY_ID: Final[dict[str, StructuredFlowBoundarySurface]] = {
    surface.surface_id: surface for surface in _SURFACES
}


def list_structured_flow_boundary_surfaces() -> tuple[StructuredFlowBoundarySurface, ...]:
    return _SURFACES


def get_structured_flow_boundary_surface(
    surface_id: str,
) -> StructuredFlowBoundarySurface | None:
    return _SURFACE_BY_ID.get(surface_id)


def require_structured_flow_boundary_surface(surface_id: str) -> StructuredFlowBoundarySurface:
    surface = get_structured_flow_boundary_surface(surface_id)
    if surface is None:
        raise KeyError(f"unknown it-stream structured flow boundary surface: {surface_id}")
    return surface


def surfaces_requiring_structured_flow_phase() -> tuple[StructuredFlowBoundarySurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.requires_separate_phase_for)


def surfaces_local_operator_supported() -> tuple[StructuredFlowBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "local_operator_supported"
    )


def surfaces_diagnostics_or_staging_only() -> tuple[StructuredFlowBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "diagnostics_or_staging_only"
    )


def surfaces_not_supported_without_phase() -> tuple[StructuredFlowBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "not_supported_without_phase"
    )


__all__ = [
    "StructuredFlowBoundarySurface",
    "StructuredFlowRisk",
    "StructuredFlowSeparatePhaseReason",
    "StructuredFlowSupportLevel",
    "get_structured_flow_boundary_surface",
    "list_structured_flow_boundary_surfaces",
    "require_structured_flow_boundary_surface",
    "surfaces_diagnostics_or_staging_only",
    "surfaces_local_operator_supported",
    "surfaces_not_supported_without_phase",
    "surfaces_requiring_structured_flow_phase",
]

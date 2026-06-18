from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

DeliverySupportLevel = Literal[
    "local_operator_supported",
    "best_effort_supported",
    "diagnostics_only",
    "compatibility_supported",
    "production_candidate_requires_phase",
    "not_supported_without_phase",
    "unknown_needs_review",
]
DeliveryRisk = Literal["low", "medium", "high"]
DeliverySeparatePhaseReason = Literal[
    "delivery_transaction_semantics",
    "fanout_compensation_semantics",
    "public_receipt_schema",
    "exactly_once_or_global_idempotency",
    "retry_or_replay_runtime_policy",
    "lock_or_concurrency_semantics",
    "public_api_or_product_surface",
    "output_behavior",
    "dependency_or_manifest",
    "queue_worker_scheduler_semantics",
]


@dataclass(frozen=True)
class DeliveryBoundarySurface:
    surface_id: str
    support_level: DeliverySupportLevel
    risk: DeliveryRisk
    current_scope: str
    not_supported_claims: tuple[str, ...]
    requires_separate_phase_for: tuple[DeliverySeparatePhaseReason, ...]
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


_SURFACES: Final[tuple[DeliveryBoundarySurface, ...]] = (
    DeliveryBoundarySurface(
        surface_id="destination_delivery",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Current destinations accept one Zephyr delivery payload at a time and return a "
            "DeliveryReceipt for local/operator delivery reporting."
        ),
        not_supported_claims=(
            "multi_destination_transaction",
            "compensation_workflow",
            "public_output_api",
            "production_delivery_platform",
        ),
        requires_separate_phase_for=(
            "delivery_transaction_semantics",
            "public_api_or_product_surface",
            "output_behavior",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_stats.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Destination delivery is local/operator supported, not transactional.",
    ),
    DeliveryBoundarySurface(
        surface_id="fanout_delivery",
        support_level="best_effort_supported",
        risk="high",
        current_scope=(
            "Fanout invokes child destinations sequentially and aggregates child receipts into a "
            "fanout receipt."
        ),
        not_supported_claims=(
            "atomic_fanout_transaction",
            "compensation_workflow",
            "all_or_nothing_delivery",
            "distributed_commit",
        ),
        requires_separate_phase_for=(
            "delivery_transaction_semantics",
            "fanout_compensation_semantics",
            "queue_worker_scheduler_semantics",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_stats.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Fanout is best-effort aggregation and must not be read as atomic fanout.",
    ),
    DeliveryBoundarySurface(
        surface_id="delivery_receipt",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "DeliveryReceipt captures destination, ok, optional details, and stable shared summary "
            "fields for local/operator reporting."
        ),
        not_supported_claims=(
            "public_receipt_schema",
            "tenant_visible_status_contract",
            "output_contract_authority",
        ),
        requires_separate_phase_for=(
            "public_receipt_schema",
            "public_api_or_product_surface",
            "output_behavior",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_stats.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Shared receipt summary is useful locally; public schema promotion needs a phase.",
    ),
    DeliveryBoundarySurface(
        surface_id="delivery_receipt_details",
        support_level="diagnostics_only",
        risk="medium",
        current_scope=(
            "Receipt details carry backend-specific diagnostic dictionaries used by local reports "
            "and tests."
        ),
        not_supported_claims=(
            "stable_public_details_schema",
            "cross_destination_details_contract",
            "product_api_payload",
        ),
        requires_separate_phase_for=(
            "public_receipt_schema",
            "public_api_or_product_surface",
            "output_behavior",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py",
            "packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Details remain diagnostics-only and are not a public stable schema.",
    ),
    DeliveryBoundarySurface(
        surface_id="delivery_idempotency",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Local deterministic idempotency key normalization from delivery identity facts, plus "
            "destination-specific use where implemented."
        ),
        not_supported_claims=(
            "global_exactly_once_delivery",
            "cross_system_deduplication_guarantee",
            "distributed_idempotency_service",
        ),
        requires_separate_phase_for=(
            "exactly_once_or_global_idempotency",
            "lock_or_concurrency_semantics",
            "delivery_transaction_semantics",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/delivery_idempotency.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_idempotency.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Idempotency keys are deterministic local facts, not exactly-once delivery.",
    ),
    DeliveryBoundarySurface(
        surface_id="replay_delivery",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local replay/DLQ delivery path that rebuilds payloads, marks replay provenance, and "
            "routes through current replay sinks."
        ),
        not_supported_claims=(
            "full_production_recovery_platform",
            "distributed_replay_orchestrator",
            "automatic_compensation_runtime",
        ),
        requires_separate_phase_for=(
            "retry_or_replay_runtime_policy",
            "queue_worker_scheduler_semantics",
            "delivery_transaction_semantics",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_delivery.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Replay delivery is local/operator supported, not full production recovery.",
    ),
    DeliveryBoundarySurface(
        surface_id="lock_idempotency",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Local file and SQLite lock providers expose acquire/contention/stale recovery facts "
            "for current queue and worker paths."
        ),
        not_supported_claims=(
            "global_duplicate_prevention",
            "distributed_lock_service",
            "lease_protocol",
            "exactly_once_runtime",
        ),
        requires_separate_phase_for=(
            "lock_or_concurrency_semantics",
            "exactly_once_or_global_idempotency",
            "queue_worker_scheduler_semantics",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/lock_provider.py",
            "packages/zephyr-ingest/src/zephyr_ingest/sqlite_lock_provider.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_lock_provider.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes=(
            "Lock/idempotency coupling requires a separate concurrency phase before broad claims."
        ),
    ),
    DeliveryBoundarySurface(
        surface_id="retry_classification",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Destinations and receipt summaries classify retryable/non-retryable failures and "
            "shared failure kinds for local reporting."
        ),
        not_supported_claims=(
            "production_retry_orchestrator",
            "global_retry_policy",
            "scheduler_owned_retry_runtime",
        ),
        requires_separate_phase_for=(
            "retry_or_replay_runtime_policy",
            "queue_worker_scheduler_semantics",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/webhook.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_stats.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes=(
            "Retry classification is local/reporting support, not production retry orchestration."
        ),
    ),
    DeliveryBoundarySurface(
        surface_id="partial_failure_policy",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Current fanout and backend batch details can expose partial child/backend failure "
            "facts for diagnostics."
        ),
        not_supported_claims=(
            "stable_partial_commit_policy",
            "compensation_policy",
            "public_partial_failure_contract",
        ),
        requires_separate_phase_for=(
            "delivery_transaction_semantics",
            "fanout_compensation_semantics",
            "public_receipt_schema",
            "output_behavior",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_stats.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Partial failure facts are diagnostic until a semantics phase defines policy.",
    ),
    DeliveryBoundarySurface(
        surface_id="transaction_compensation_policy",
        support_level="not_supported_without_phase",
        risk="high",
        current_scope=(
            "No current delivery surface defines transaction, rollback, or compensation semantics."
        ),
        not_supported_claims=(
            "transaction_semantics",
            "rollback_semantics",
            "compensation_workflow",
            "atomic_multi_destination_delivery",
        ),
        requires_separate_phase_for=(
            "delivery_transaction_semantics",
            "fanout_compensation_semantics",
            "queue_worker_scheduler_semantics",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py",
            "packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-003",
        notes="Transaction and compensation semantics are absent and require explicit future work.",
    ),
)

_SURFACE_BY_ID: Final[dict[str, DeliveryBoundarySurface]] = {
    surface.surface_id: surface for surface in _SURFACES
}


def list_delivery_boundary_surfaces() -> tuple[DeliveryBoundarySurface, ...]:
    return _SURFACES


def get_delivery_boundary_surface(surface_id: str) -> DeliveryBoundarySurface | None:
    return _SURFACE_BY_ID.get(surface_id)


def require_delivery_boundary_surface(surface_id: str) -> DeliveryBoundarySurface:
    surface = get_delivery_boundary_surface(surface_id)
    if surface is None:
        raise KeyError(f"unknown zephyr-ingest delivery boundary surface: {surface_id}")
    return surface


def surfaces_requiring_delivery_semantics_phase() -> tuple[DeliveryBoundarySurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.requires_separate_phase_for)


def surfaces_best_effort_only() -> tuple[DeliveryBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "best_effort_supported"
    )


def surfaces_diagnostics_only() -> tuple[DeliveryBoundarySurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.support_level == "diagnostics_only")

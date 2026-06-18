from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

SupportLevel = Literal[
    "local_dev_only",
    "local_operator_supported",
    "internal_diagnostics",
    "production_candidate_requires_phase",
    "production_supported",
    "unknown_needs_review",
]
SupportRisk = Literal["low", "medium", "high"]
SeparatePhaseReason = Literal[
    "runtime_scheduler",
    "queue_durability_or_concurrency",
    "sqlite_persistence_policy",
    "worker_process_model",
    "delivery_or_fanout_semantics",
    "public_api_or_product_surface",
    "public_output_behavior",
    "dependency_or_manifest",
    "provider_model_gpu",
    "benchmark_scoring_authority",
]


@dataclass(frozen=True)
class IngestSupportSurface:
    surface_id: str
    support_level: SupportLevel
    risk: SupportRisk
    current_scope: str
    not_supported_claims: tuple[str, ...]
    requires_separate_phase_for: tuple[SeparatePhaseReason, ...]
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


_SURFACES: Final[tuple[IngestSupportSurface, ...]] = (
    IngestSupportSurface(
        surface_id="runner",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Local/operator run orchestration over the existing TaskV1 to FlowProcessor to "
            "Delivery path, including batch_report and artifact writes."
        ),
        not_supported_claims=(
            "production_scheduler",
            "fleet_supervisor",
            "autoscaling_runtime",
            "production_benchmark_authority",
            "public_platform_api",
        ),
        requires_separate_phase_for=(
            "runtime_scheduler",
            "worker_process_model",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/runner.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_runner_workers.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_runner_writes_artifacts.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="Runner support is real local orchestration, not production scheduler authority.",
    ),
    IngestSupportSurface(
        surface_id="cli",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Argparse operator CLI for run, worker, queue, config, spec, metrics, replay, and "
            "local bench commands."
        ),
        not_supported_claims=(
            "public_api",
            "product_shell",
            "web_surface",
            "production_benchmark_authority",
            "dependency_install_authority",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "dependency_or_manifest",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/cli.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_cli.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_bench_cli.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="CLI behavior remains an operator convenience surface unless separately promoted.",
    ),
    IngestSupportSurface(
        surface_id="sqlite_persistence",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Local SQLite queue, lock, inspection, and destination-backed persistence used by "
            "bounded local/operator workflows."
        ),
        not_supported_claims=(
            "production_default_persistence_policy",
            "distributed_database_queue",
            "migration_policy",
            "fleet_lock_service",
        ),
        requires_separate_phase_for=(
            "sqlite_persistence_policy",
            "queue_durability_or_concurrency",
            "worker_process_model",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/sqlite_queue.py",
            "packages/zephyr-ingest/src/zephyr_ingest/sqlite_lock_provider.py",
            "packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py",
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/sqlite.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="SQLite is a useful local backend; production policy requires an explicit phase.",
    ),
    IngestSupportSurface(
        surface_id="queue_spool",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local spool queue protocol with pending, inflight, done, failed, poison, orphan "
            "requeue, and stale inflight recovery states."
        ),
        not_supported_claims=(
            "distributed_queue",
            "multi_host_scheduler",
            "broker_owned_ack_runtime",
            "global_backpressure",
        ),
        requires_separate_phase_for=(
            "queue_durability_or_concurrency",
            "runtime_scheduler",
            "worker_process_model",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/queue_backend.py",
            "packages/zephyr-ingest/src/zephyr_ingest/spool_queue.py",
            "packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes=(
            "Spool queue semantics are local and bounded; distributed queue guarantees are absent."
        ),
    ),
    IngestSupportSurface(
        surface_id="worker_runtime",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Local polling worker runtime with drain-on-empty behavior, queue work source, "
            "lifecycle health wiring, and local metrics export hooks."
        ),
        not_supported_claims=(
            "fleet_worker_supervisor",
            "autoscaling_worker_pool",
            "global_backpressure",
            "distributed_scheduler",
        ),
        requires_separate_phase_for=(
            "worker_process_model",
            "runtime_scheduler",
            "queue_durability_or_concurrency",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/worker_runtime.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_worker_runtime.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="Worker runtime is real local execution, not fleet process management.",
    ),
    IngestSupportSurface(
        surface_id="config_spec",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Typed local config, TOML file loading, environment overlays, CLI projection, and "
            "connector spec rendering for current operator workflows."
        ),
        not_supported_claims=(
            "hosted_configuration_api",
            "tenant_configuration_store",
            "remote_secret_manager",
            "package_manifest_authority",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/config",
            "packages/zephyr-ingest/src/zephyr_ingest/spec",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_config_file_overlay.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_spec_consistency.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="Config/spec support is local operator-facing and must not imply product config API.",
    ),
    IngestSupportSurface(
        surface_id="observability",
        support_level="internal_diagnostics",
        risk="medium",
        current_scope=(
            "Batch report contracts, stable event lines, Prometheus text rendering, and worker "
            "queue/lock snapshots for local inspection."
        ),
        not_supported_claims=(
            "production_telemetry_platform",
            "alerting_system",
            "tracing_system",
            "production_benchmark_authority",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/obs/batch_report_v1.py",
            "packages/zephyr-ingest/src/zephyr_ingest/obs/events.py",
            "packages/zephyr-ingest/src/zephyr_ingest/obs/prom_export.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="Observability is diagnostic and operator-facing, not a managed telemetry product.",
    ),
    IngestSupportSurface(
        surface_id="artifact_storage",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Local out_root artifact layout, run index, package summaries, and runner-written "
            "document/run artifacts."
        ),
        not_supported_claims=(
            "durable_production_artifact_store",
            "retention_policy",
            "public_output_api",
            "destination_owned_artifact_lifecycle",
        ),
        requires_separate_phase_for=(
            "public_output_behavior",
            "delivery_or_fanout_semantics",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/runner.py",
            "packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_runner_writes_artifacts.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes=(
            "Artifact storage remains local out_root behavior without production store guarantees."
        ),
    ),
    IngestSupportSurface(
        surface_id="max_inflight_rate_limit",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Destination config fields and snapshot/report projection for max_inflight and "
            "rate_limit values where current destinations accept them."
        ),
        not_supported_claims=(
            "global_scheduler_enforcement",
            "fleet_rate_limiter",
            "cross_destination_backpressure",
            "production_slo_policy",
        ),
        requires_separate_phase_for=(
            "runtime_scheduler",
            "worker_process_model",
            "queue_durability_or_concurrency",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/cli.py",
            "packages/zephyr-ingest/src/zephyr_ingest/config/models.py",
            "packages/zephyr-ingest/src/zephyr_ingest/config/file_toml_v1.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes="Current fields must not be read as proof of global scheduling or backpressure.",
    ),
    IngestSupportSurface(
        surface_id="public_job_view_internal_report",
        support_level="production_candidate_requires_phase",
        risk="high",
        current_scope=(
            "Internal run index, queue inspection, recovery receipts, and batch reports for "
            "operator diagnostics and local job visibility."
        ),
        not_supported_claims=(
            "public_job_api",
            "tenant_visible_status_contract",
            "product_dashboard",
            "production_benchmark_authority",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "public_output_behavior",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py",
            "packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py",
            "packages/zephyr-ingest/src/zephyr_ingest/obs/prom_export.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-001",
        notes=(
            "Public job view must be separated from internal diagnostics before product/API work."
        ),
    ),
)

_SURFACE_BY_ID: Final[dict[str, IngestSupportSurface]] = {
    surface.surface_id: surface for surface in _SURFACES
}


def list_ingest_support_surfaces() -> tuple[IngestSupportSurface, ...]:
    return _SURFACES


def get_ingest_support_surface(surface_id: str) -> IngestSupportSurface | None:
    return _SURFACE_BY_ID.get(surface_id)


def require_ingest_support_surface(surface_id: str) -> IngestSupportSurface:
    surface = get_ingest_support_surface(surface_id)
    if surface is None:
        raise KeyError(f"unknown zephyr-ingest support surface: {surface_id}")
    return surface


def surfaces_requiring_separate_phase() -> tuple[IngestSupportSurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.requires_separate_phase_for)


def surfaces_safe_for_local_operator_support() -> tuple[IngestSupportSurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "local_operator_supported"
    )

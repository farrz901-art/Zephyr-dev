from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

DocumentRuntimeSupportLevel = Literal[
    "local_operator_supported",
    "backend_internal",
    "public_contract_supported",
    "public_adapter_supported",
    "diagnostics_or_staging_only",
    "future_provider_candidate",
    "not_supported_without_phase",
    "unknown_needs_review",
]
DocumentRuntimeRisk = Literal["low", "medium", "high"]
DocumentRuntimeSeparatePhaseReason = Literal[
    "parser_backend_semantics",
    "ocr_runtime_semantics",
    "vlm_provider_runtime",
    "provider_model_gpu_dependency",
    "public_output_schema",
    "public_api_or_product_surface",
    "markdown_export_semantics",
    "vector_runtime_platform",
    "embedding_provider_runtime",
    "source_connector_runtime",
    "dependency_or_manifest",
    "benchmark_scoring_authority",
]


@dataclass(frozen=True)
class DocumentRuntimeBoundarySurface:
    surface_id: str
    support_level: DocumentRuntimeSupportLevel
    risk: DocumentRuntimeRisk
    current_scope: str
    not_supported_claims: tuple[str, ...]
    requires_separate_phase_for: tuple[DocumentRuntimeSeparatePhaseReason, ...]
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


_SURFACES: Final[tuple[DocumentRuntimeBoundarySurface, ...]] = (
    DocumentRuntimeBoundarySurface(
        surface_id="source_dispatch",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Suffix and source-spec based dispatch for bounded document source kinds that hand "
            "selected documents into current UNS partition paths."
        ),
        not_supported_claims=(
            "production_route_capability_platform",
            "hosted_connector_router",
            "public_product_api",
            "benchmark_scoring_authority",
        ),
        requires_separate_phase_for=(
            "source_connector_runtime",
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/sources/__init__.py",
            "packages/uns-stream/src/uns_stream/tests/test_source_dispatch.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Dispatch is local document-source routing, not a production route platform.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="local_file_partition",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Safe local text and Markdown file partition path with local artifact writes and "
            "explicit OCR-disabled default config."
        ),
        not_supported_claims=(
            "general_document_runtime_platform",
            "production_parser_runtime",
            "ocr_runtime",
            "public_output_schema_authority",
        ),
        requires_separate_phase_for=(
            "parser_backend_semantics",
            "ocr_runtime_semantics",
            "public_output_schema",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py",
            "packages/uns-stream/src/uns_stream/tests/test_local_file_partition.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes=("Local file partition remains a bounded path, not generalized runtime approval."),
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="unstructured_backend_adapter",
        support_level="backend_internal",
        risk="high",
        current_scope=(
            "Local and HTTP Unstructured backends implement partition backend details behind "
            "UNS-owned adapter boundaries."
        ),
        not_supported_claims=(
            "public_backend_api",
            "stable_product_route",
            "dependency_install_authority",
            "provider_model_runtime",
        ),
        requires_separate_phase_for=(
            "parser_backend_semantics",
            "dependency_or_manifest",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/backends/base.py",
            "packages/uns-stream/src/uns_stream/backends/local_unstructured.py",
            "packages/uns-stream/src/uns_stream/backends/http_uns_api.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Backend behavior is real but backend detail is not a public document-runtime API.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="partition_option_surface",
        support_level="backend_internal",
        risk="high",
        current_scope=(
            "Enhanced partition profiles and kwargs map local parser, metadata, image, and OCR "
            "backend options for current UNS processing."
        ),
        not_supported_claims=(
            "product_route_guarantees",
            "public_partition_options_api",
            "provider_model_gpu_runtime",
            "dependency_manifest_authority",
        ),
        requires_separate_phase_for=(
            "parser_backend_semantics",
            "ocr_runtime_semantics",
            "provider_model_gpu_dependency",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/_internal/enhanced_partition.py",
            "packages/uns-stream/src/uns_stream/tests/test_enhanced_partition_profiles.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes=("Broad partition options stay backend-internal until a phase promotes them."),
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="ingest_public_adapter",
        support_level="public_adapter_supported",
        risk="medium",
        current_scope=(
            "Narrow public adapter seam used by zephyr-ingest to construct current UNS processing "
            "and local file partition behavior."
        ),
        not_supported_claims=(
            "general_public_api",
            "product_surface",
            "document_runtime_framework",
            "public_route_capability",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "parser_backend_semantics",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/ingest_adapter.py",
            "packages/uns-stream/src/uns_stream/tests/test_ingest_adapter.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="The ingest adapter is a stable package seam for ingest, not a public product API.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="public_element_output",
        support_level="public_contract_supported",
        risk="medium",
        current_scope=(
            "PublicElementV1 serialized as elements.jsonl remains the canonical public UNS "
            "element output shape."
        ),
        not_supported_claims=(
            "markdown_canonical_output",
            "provider_model_output",
            "public_api_product_payload",
            "benchmark_scoring_output",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/_internal/artifacts.py",
            "packages/uns-stream/src/uns_stream/tests/test_artifacts_writer.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Public element output is canonical today; product/API exposure still needs a phase.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="markdown_derived_export",
        support_level="not_supported_without_phase",
        risk="medium",
        current_scope=(
            "Markdown is accepted as an input format in bounded local paths; Markdown export is "
            "not a canonical public output behavior."
        ),
        not_supported_claims=(
            "canonical_public_output",
            "markdown_output_runtime",
            "public_markdown_export_api",
            "product_export_surface",
        ),
        requires_separate_phase_for=(
            "markdown_export_semantics",
            "public_output_schema",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py",
            "packages/uns-stream/src/uns_stream/_internal/artifacts.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Markdown remains a future derived export candidate, not canonical output.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="ocr_runtime_seam",
        support_level="backend_internal",
        risk="high",
        current_scope=(
            "OCR agent aliases and PaddleOCR helper paths support OCR/Layout/OCR-agent backend "
            "integration where current partition code uses them."
        ),
        not_supported_claims=(
            "vlm_runtime",
            "local_document_vlm_runtime",
            "provider_model_gpu_runtime",
            "deepseek_ocr_implementation",
        ),
        requires_separate_phase_for=(
            "ocr_runtime_semantics",
            "provider_model_gpu_dependency",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/_internal/ocr_agents.py",
            "packages/uns-stream/src/uns_stream/_internal/paddleocr_runtime.py",
            "packages/uns-stream/src/uns_stream/tests/test_ocr_agents.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="The OCR seam is not a VLM/provider/model/GPU runtime approval.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="vlm_document_runtime",
        support_level="future_provider_candidate",
        risk="high",
        current_scope=(
            "No current UNS VLM document runtime is implemented; DeepSeek-OCR and DeepSeek-OCR-2 "
            "remain future LocalDocumentVLM or VLMProvider candidates only."
        ),
        not_supported_claims=(
            "current_vlm_runtime",
            "local_document_vlm_runtime",
            "provider_model_gpu_runtime",
            "model_download_runtime",
        ),
        requires_separate_phase_for=(
            "vlm_provider_runtime",
            "provider_model_gpu_dependency",
            "dependency_or_manifest",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
            "packages/uns-stream/src/uns_stream/_internal/ocr_agents.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="VLM and DeepSeek-OCR candidates remain future planning candidates only.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="chunking_strategy",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Rule-based chunking and strategy registry behavior for local UNS processing and tests."
        ),
        not_supported_claims=(
            "platform_route_planner",
            "production_chunking_policy_service",
            "benchmark_scoring_authority",
            "public_product_api",
        ),
        requires_separate_phase_for=(
            "parser_backend_semantics",
            "public_api_or_product_surface",
            "benchmark_scoring_authority",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/chunking",
            "packages/uns-stream/src/uns_stream/tests/test_chunking_strategy_registry.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Chunking is real local behavior, not a route-planning platform.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="embedding_provider_surface",
        support_level="diagnostics_or_staging_only",
        risk="high",
        current_scope=(
            "Deterministic and provider embedder surfaces support local embedding-related staging "
            "and tests without provider runtime authority."
        ),
        not_supported_claims=(
            "production_embedding_provider_runtime",
            "provider_model_runtime",
            "gpu_runtime",
            "model_download_runtime",
        ),
        requires_separate_phase_for=(
            "embedding_provider_runtime",
            "provider_model_gpu_dependency",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/embedding/providers.py",
            "packages/uns-stream/src/uns_stream/embedding/provider_embedder.py",
            "packages/uns-stream/src/uns_stream/tests/test_embedding_providers.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Embedding support is bounded and must not imply production provider/model runtime.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="vector_staging",
        support_level="diagnostics_or_staging_only",
        risk="high",
        current_scope=(
            "Vector payload JSONL and manifest staging for embedded chunks, with local validation "
            "against current vector payload contracts."
        ),
        not_supported_claims=(
            "vector_runtime_platform",
            "hosted_vector_service",
            "public_output_api",
            "provider_model_runtime",
        ),
        requires_separate_phase_for=(
            "vector_runtime_platform",
            "embedding_provider_runtime",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/vector_staging/payload.py",
            "packages/uns-stream/src/uns_stream/tests/test_vector_stager.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Vector staging is local artifact staging, not vector runtime platform authority.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="source_connectors",
        support_level="local_operator_supported",
        risk="high",
        current_scope=(
            "Bounded HTTP, S3, git, Google Drive, and Confluence document sources feed current "
            "UNS document partition entry paths."
        ),
        not_supported_claims=(
            "hosted_connector_platform",
            "long_lived_sync_runtime",
            "workspace_mirroring_platform",
            "provider_dependency_authority",
        ),
        requires_separate_phase_for=(
            "source_connector_runtime",
            "public_api_or_product_surface",
            "dependency_or_manifest",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/sources",
            "packages/uns-stream/src/uns_stream/tests/test_second_round_uns_source_batch.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="UNS sources are bounded local/operator source adapters, not a hosted platform.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="observability_logging",
        support_level="diagnostics_or_staging_only",
        risk="medium",
        current_scope=(
            "Partition logging, warning normalization, and local diagnostics around current UNS "
            "processing paths."
        ),
        not_supported_claims=(
            "managed_telemetry_platform",
            "production_tracing_system",
            "benchmark_scoring_authority",
            "public_dashboard_surface",
        ),
        requires_separate_phase_for=(
            "benchmark_scoring_authority",
            "public_api_or_product_surface",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/service.py",
            "packages/uns-stream/src/uns_stream/tests/test_observability_logging.py",
            "packages/uns-stream/src/uns_stream/tests/test_partition_logging_contracts.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Logging is diagnostic and local/operator-facing, not managed telemetry.",
    ),
    DocumentRuntimeBoundarySurface(
        surface_id="artifact_writer",
        support_level="local_operator_supported",
        risk="medium",
        current_scope=(
            "Local artifact writers persist elements.jsonl, normalized text, run metadata, "
            "file-partition artifacts, and vector staging artifacts."
        ),
        not_supported_claims=(
            "durable_production_artifact_store",
            "public_output_api",
            "markdown_canonical_output",
            "vector_runtime_platform",
        ),
        requires_separate_phase_for=(
            "public_api_or_product_surface",
            "public_output_schema",
            "vector_runtime_platform",
        ),
        evidence_paths=(
            "packages/uns-stream/src/uns_stream/_internal/artifacts.py",
            "packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py",
            "packages/uns-stream/src/uns_stream/vector_staging/payload.py",
        ),
        future_repair_batch="DEBT-CUT-BATCH-004",
        notes="Artifact writing is local behavior; public/durable output promotion is phase-gated.",
    ),
)

_SURFACE_BY_ID: Final[dict[str, DocumentRuntimeBoundarySurface]] = {
    surface.surface_id: surface for surface in _SURFACES
}


def list_document_runtime_boundary_surfaces() -> tuple[DocumentRuntimeBoundarySurface, ...]:
    return _SURFACES


def get_document_runtime_boundary_surface(
    surface_id: str,
) -> DocumentRuntimeBoundarySurface | None:
    return _SURFACE_BY_ID.get(surface_id)


def require_document_runtime_boundary_surface(surface_id: str) -> DocumentRuntimeBoundarySurface:
    surface = get_document_runtime_boundary_surface(surface_id)
    if surface is None:
        raise KeyError(f"unknown uns-stream document runtime boundary surface: {surface_id}")
    return surface


def surfaces_requiring_document_runtime_phase() -> tuple[DocumentRuntimeBoundarySurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.requires_separate_phase_for)


def surfaces_future_provider_candidates() -> tuple[DocumentRuntimeBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "future_provider_candidate"
    )


def surfaces_public_contract_supported() -> tuple[DocumentRuntimeBoundarySurface, ...]:
    return tuple(
        surface for surface in _SURFACES if surface.support_level == "public_contract_supported"
    )


def surfaces_backend_internal() -> tuple[DocumentRuntimeBoundarySurface, ...]:
    return tuple(surface for surface in _SURFACES if surface.support_level == "backend_internal")


__all__ = [
    "DocumentRuntimeBoundarySurface",
    "DocumentRuntimeRisk",
    "DocumentRuntimeSeparatePhaseReason",
    "DocumentRuntimeSupportLevel",
    "get_document_runtime_boundary_surface",
    "list_document_runtime_boundary_surfaces",
    "require_document_runtime_boundary_surface",
    "surfaces_backend_internal",
    "surfaces_future_provider_candidates",
    "surfaces_public_contract_supported",
    "surfaces_requiring_document_runtime_phase",
]

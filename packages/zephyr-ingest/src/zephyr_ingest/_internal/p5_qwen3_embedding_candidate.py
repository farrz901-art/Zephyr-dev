"""Qwen3 embedding evidence gate for Kernel-P Phase5 P5-G07."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, TypeGuard, cast

from uns_stream.embedding.deterministic import build_embedded_chunk_id_v1
from uns_stream.qwen3_embedding_candidate import (
    QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
    QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
    QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
    QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
    QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256,
    QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION,
    QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
    QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
    QWEN3_EMBEDDING_DIMENSIONS,
    QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT_ENV,
    QWEN3_EMBEDDING_MODEL_ID,
    QWEN3_EMBEDDING_MODEL_ROOT_ENV,
    QWEN3_EMBEDDING_PROVIDER_ID,
    QWEN3_EMBEDDING_PROVIDER_PROFILE,
    QWEN3_EMBEDDING_RUNTIME_PYTHON_ENV,
    QWEN3_EMBEDDING_TEMP_ROOT_ENV,
    LocalQwen3EmbeddingProvider,
    Qwen3EmbeddingCandidateExecutionError,
    Qwen3EmbeddingCandidateTimeoutError,
    Qwen3EmbeddingCandidateValidationError,
    Qwen3EmbeddingDistributionIdentity,
    Qwen3EmbeddingInput,
    Qwen3EmbeddingInvocationRequest,
    Qwen3EmbeddingInvocationResult,
    Qwen3EmbeddingLimits,
    Qwen3EmbeddingRuntimeProfile,
    default_qwen3_embedding_limits_v1,
    resolve_qwen3_embedding_external_path_v1,
    validate_qwen3_embedding_invocation_request_v1,
    validate_qwen3_embedding_invocation_result_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import ChunkV1, validate_chunk_v1
from zephyr_core.contracts.v2.embedding_contracts import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddedChunkSourceRefV1,
    EmbeddedChunkV1,
    EmbeddingManifestV1,
    validate_embedded_chunk_v1,
    validate_embedding_manifest_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateTimeoutError,
    P5ProviderGateValidationError,
)

P5_QWEN3_EMBEDDING_SCHEMA_VERSION: Final[int] = 1
P5_QWEN3_EMBEDDING_PHASE: Final[str] = "Kernel-P-Phase5-P5-G07"
P5_QWEN3_EMBEDDED_CHUNKS_FILENAME: Final[str] = "embedded_chunks.jsonl"
P5_QWEN3_EMBEDDING_MANIFEST_FILENAME: Final[str] = "embedding_manifest.json"
P5_QWEN3_EMBEDDING_CANDIDATE_FILENAME: Final[str] = "p5_qwen3_embedding_candidate.json"
P5_QWEN3_EMBEDDING_EVIDENCE_FILENAME: Final[str] = "p5_qwen3_embedding_evidence.json"
P5_QWEN3_EMBEDDING_PUBLIC_PROJECTION_FILENAME: Final[str] = (
    "p5_qwen3_embedding_public_projection.json"
)
P5_QWEN3_EMBEDDING_RECEIPT_FILENAME: Final[str] = "p5_qwen3_embedding_receipt.json"
P5_QWEN3_EMBEDDING_LICENSE_ID: Final[str] = "Apache-2.0"
P5_QWEN3_EMBEDDING_SAFETY_PROFILE: Final[str] = "private-vector-offline-local-v1"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MANIFEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SAFE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_SECRET_RE = re.compile(
    r"(?:api[_-]?key|authorization|bearer|cookie|password|private[_-]?key|secret|token)",
    re.IGNORECASE,
)
_WINDOWS_ABSOLUTE_PATH_RE = re.compile(r"^[A-Za-z]:[/\\]")
_CONCRETE_PATH_TYPE: Final[type[Path]] = type(Path())
_NONCLAIMS: Final[tuple[str, ...]] = (
    "vector_DB_runtime",
    "retrieval_API",
    "embedding_quality_authority",
    "production_readiness",
    "network_provider_runtime",
)
_CANDIDATE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "candidate_id",
        "provider_id",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "dimensions",
        "normalize",
        "source_ref",
        "source_artifact_id",
        "input_sha256",
        "vector_sha256s",
        "runtime_profile",
        "runtime_profile_sha256",
        "truth_status",
        "visibility",
        "nonclaims",
    }
)
_EVIDENCE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "plane",
        "candidate_id",
        "candidate_sha256",
        "source_ref",
        "source_artifact_id",
        "input_sha256",
        "embedded_chunks_sha256",
        "embedded_chunk_count",
        "provider_id",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "runtime_profile_sha256",
        "license_id",
        "safety_profile",
        "private_text_omitted",
        "private_vectors_omitted",
        "vector_runtime_output",
        "visibility",
    }
)
_RECEIPT_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "plane",
        "gate_status",
        "provider_executed",
        "candidate_id",
        "embedded_chunk_count",
        "embedding_material_visibility",
        "public_projection_content_free",
        "vector_runtime_output",
        "retrieval_performed",
        "model_download_authority_granted",
        "network_authority_granted",
        "GPU_authority_granted",
        "visibility",
    }
)
_RUNTIME_PROFILE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "provider_version",
        "python_version",
        "runtime_python_sha256",
        "sentence_transformers_version",
        "sentence_transformers_record_sha256",
        "transformers_version",
        "transformers_record_sha256",
        "torch_version",
        "torch_record_sha256",
        "base_runtime_manifest_sha256",
        "base_runtime_integrity_verified",
        "venv_runtime_manifest_sha256",
        "venv_runtime_integrity_verified",
        "distribution_count",
        "distribution_inventory",
        "distribution_inventory_sha256",
        "distribution_integrity_verified",
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "site_activation_disabled",
        "pth_files_absent",
        "third_party_bytecode_absent",
        "bytecode_writes_disabled",
        "execution_device",
        "observed_model_device",
        "observed_parameter_devices",
        "gpu_visibility_blocked",
        "gpu_used",
        "cuda_available",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    }
)
_MANIFEST_METADATA_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "provider_profile",
        "model_revision",
        "model_tree_sha256",
        "vector_runtime_output",
        "visibility",
    }
)


@dataclass(frozen=True, slots=True)
class P5Qwen3EmbeddingGateConfig:
    enabled: bool = False
    model_revision: str = QWEN3_EMBEDDING_APPROVED_MODEL_REVISION
    expected_model_tree_sha256: str = QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256
    expected_provider_version: str = "1"
    expected_python_version: str = QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION
    expected_runtime_python_sha256: str = QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256
    expected_pyvenv_config_sha256: str = QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256
    expected_base_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
    )
    expected_venv_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
    )
    expected_distribution_count: int = QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT
    expected_distribution_inventory_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
    )
    expected_sentence_transformers_version: str = (
        QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
    )
    expected_transformers_version: str = QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION
    expected_torch_version: str = QWEN3_EMBEDDING_APPROVED_TORCH_VERSION
    external_runtime_root: Path | None = None
    runtime_python: Path | None = None
    model_root: Path | None = None
    temp_root: Path | None = None
    license_id: str = P5_QWEN3_EMBEDDING_LICENSE_ID
    safety_profile: str = P5_QWEN3_EMBEDDING_SAFETY_PROFILE
    allow_network: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 2_700_000
    limits: Qwen3EmbeddingLimits = field(default_factory=default_qwen3_embedding_limits_v1)
    max_result_payload_chars: int = 20_000_000


@dataclass(frozen=True, slots=True)
class P5Qwen3EmbeddingRequest:
    run_id: str
    source_ref: str
    source_artifact_id: str
    chunks: tuple[Mapping[str, object], ...]


@dataclass(frozen=True, slots=True)
class P5Qwen3EmbeddingResult:
    embedded_chunks: tuple[EmbeddedChunkV1, ...]
    embedding_manifest: EmbeddingManifestV1
    candidate_payload: Mapping[str, object]
    evidence_payload: Mapping[str, object]
    public_projection: Mapping[str, object]
    receipt_payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class P5Qwen3EmbeddingArtifactWriteResult:
    out_dir: Path
    embedded_chunks_path: Path
    embedding_manifest_path: Path
    candidate_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_qwen3_embedding_gate_config_v1() -> P5Qwen3EmbeddingGateConfig:
    return P5Qwen3EmbeddingGateConfig()


def enabled_p5_qwen3_embedding_gate_config_v1(
    *,
    model_revision: str = QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
    expected_model_tree_sha256: str = QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
    expected_python_version: str = QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
    expected_runtime_python_sha256: str = QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
    expected_pyvenv_config_sha256: str = QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256,
    expected_base_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
    ),
    expected_venv_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
    ),
    expected_distribution_count: int = QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
    expected_distribution_inventory_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
    ),
    expected_sentence_transformers_version: str = (
        QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
    ),
    expected_transformers_version: str = QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
    expected_torch_version: str = QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
    external_runtime_root: Path | None = None,
    runtime_python: Path | None = None,
    model_root: Path | None = None,
    temp_root: Path | None = None,
    timeout_ms: int = 2_700_000,
    limits: Qwen3EmbeddingLimits | None = None,
) -> P5Qwen3EmbeddingGateConfig:
    return P5Qwen3EmbeddingGateConfig(
        enabled=True,
        model_revision=model_revision,
        expected_model_tree_sha256=expected_model_tree_sha256,
        expected_python_version=expected_python_version,
        expected_runtime_python_sha256=expected_runtime_python_sha256,
        expected_pyvenv_config_sha256=expected_pyvenv_config_sha256,
        expected_base_runtime_manifest_sha256=expected_base_runtime_manifest_sha256,
        expected_venv_runtime_manifest_sha256=expected_venv_runtime_manifest_sha256,
        expected_distribution_count=expected_distribution_count,
        expected_distribution_inventory_sha256=expected_distribution_inventory_sha256,
        expected_sentence_transformers_version=expected_sentence_transformers_version,
        expected_transformers_version=expected_transformers_version,
        expected_torch_version=expected_torch_version,
        external_runtime_root=external_runtime_root,
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        timeout_ms=timeout_ms,
        limits=limits or default_qwen3_embedding_limits_v1(),
    )


def validate_p5_qwen3_embedding_gate_config_v1(
    config: P5Qwen3EmbeddingGateConfig,
) -> P5Qwen3EmbeddingGateConfig:
    if type(config.enabled) is not bool:
        raise P5ProviderGateValidationError("Qwen3 embedding gate enablement is invalid")
    if config.allow_network or config.allow_model_download or config.allow_gpu:
        raise P5ProviderGateBlockedError(
            "P5-G07 forbids network, model download, and GPU authority"
        )
    if config.license_id != P5_QWEN3_EMBEDDING_LICENSE_ID:
        raise P5ProviderGateValidationError("Qwen3 embedding license identity is not approved")
    if config.safety_profile != P5_QWEN3_EMBEDDING_SAFETY_PROFILE:
        raise P5ProviderGateValidationError("Qwen3 embedding safety profile is not approved")
    if config.expected_provider_version != "1":
        raise P5ProviderGateValidationError("Qwen3 embedding provider version is not approved")
    if type(config.timeout_ms) is not int or not 100 <= config.timeout_ms <= 3_600_000:
        raise P5ProviderGateValidationError("Qwen3 embedding timeout is outside the bound")
    if (
        type(config.max_result_payload_chars) is not int
        or not 65_536 <= config.max_result_payload_chars <= 64_000_000
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding result payload cap is invalid")
    for path_name, path_value in (
        ("runtime_python", config.runtime_python),
        ("model_root", config.model_root),
        ("temp_root", config.temp_root),
        ("external_runtime_root", config.external_runtime_root),
    ):
        if path_value is not None and type(path_value) is not _CONCRETE_PATH_TYPE:
            raise P5ProviderGateValidationError(f"Qwen3 embedding {path_name} path type is invalid")
    if config.enabled:
        approved = (
            ("model revision", config.model_revision, QWEN3_EMBEDDING_APPROVED_MODEL_REVISION),
            (
                "model tree",
                config.expected_model_tree_sha256,
                QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
            ),
            (
                "Python version",
                config.expected_python_version,
                QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
            ),
            (
                "runtime Python",
                config.expected_runtime_python_sha256,
                QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
            ),
            (
                "pyvenv config",
                config.expected_pyvenv_config_sha256,
                QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256,
            ),
            (
                "base runtime manifest",
                config.expected_base_runtime_manifest_sha256,
                QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
            ),
            (
                "virtual environment manifest",
                config.expected_venv_runtime_manifest_sha256,
                QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
            ),
            (
                "distribution count",
                config.expected_distribution_count,
                QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
            ),
            (
                "distribution inventory",
                config.expected_distribution_inventory_sha256,
                QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
            ),
            (
                "sentence-transformers version",
                config.expected_sentence_transformers_version,
                QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION,
            ),
            (
                "transformers version",
                config.expected_transformers_version,
                QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
            ),
            (
                "torch version",
                config.expected_torch_version,
                QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
            ),
        )
        for name, observed, expected in approved:
            if observed != expected:
                raise P5ProviderGateValidationError(f"Qwen3 embedding {name} is not code-approved")
    return config


def run_p5_qwen3_embedding_candidate_v1(
    *,
    config: P5Qwen3EmbeddingGateConfig,
    request: P5Qwen3EmbeddingRequest,
) -> P5Qwen3EmbeddingResult:
    config = validate_p5_qwen3_embedding_gate_config_v1(config)
    chunks = _validate_request(request)
    invocation_request = _invocation_request(request=request, chunks=chunks)
    try:
        validate_qwen3_embedding_invocation_request_v1(invocation_request, limits=config.limits)
    except Qwen3EmbeddingCandidateValidationError as exc:
        raise P5ProviderGateValidationError(
            "Qwen3 embedding invocation request is invalid"
        ) from exc
    if not config.enabled:
        raise P5ProviderGateBlockedError("Qwen3 embedding candidate gate is disabled by default")
    try:
        provider = _local_provider_from_config(config)
    except Qwen3EmbeddingCandidateValidationError as exc:
        raise P5ProviderGateValidationError(
            "Qwen3 embedding local runtime configuration is invalid"
        ) from exc
    try:
        invocation = provider.invoke(invocation_request)
    except Qwen3EmbeddingCandidateTimeoutError as exc:
        raise P5ProviderGateTimeoutError("Qwen3 embedding candidate timed out") from exc
    except Qwen3EmbeddingCandidateExecutionError as exc:
        raise P5ProviderGateExecutionError("Qwen3 embedding candidate execution failed") from exc
    except Qwen3EmbeddingCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen3 embedding result is invalid") from exc
    try:
        validate_qwen3_embedding_invocation_result_v1(request=invocation_request, result=invocation)
    except Qwen3EmbeddingCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen3 embedding result is invalid") from exc
    _validate_runtime_against_config(invocation.runtime_profile, config=config)
    try:
        result = _build_result(request=request, chunks=chunks, invocation=invocation, config=config)
    except (TypeError, ValueError) as exc:
        raise P5ProviderGateValidationError("Qwen3 embedding candidate binding is invalid") from exc
    validate_p5_qwen3_embedding_result_binding_v1(request=request, result=result)
    payload_chars = sum(
        len(_canonical_json(payload))
        for payload in (
            list(result.embedded_chunks),
            result.embedding_manifest,
            result.candidate_payload,
            result.evidence_payload,
            result.public_projection,
            result.receipt_payload,
        )
    )
    if payload_chars > config.max_result_payload_chars:
        raise P5ProviderGateValidationError("Qwen3 embedding result exceeds payload cap")
    return result


def validate_p5_qwen3_embedding_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    expected_fields = {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "embedded_chunk_count",
        "private_text_omitted",
        "private_vectors_omitted",
        "vector_runtime_output",
        "visibility",
    }
    if set(payload) != expected_fields:
        raise P5ProviderGateValidationError("Qwen3 embedding public projection fields are invalid")
    if (
        payload.get("schema_version") != 1
        or payload.get("phase") != P5_QWEN3_EMBEDDING_PHASE
        or payload.get("projection_kind") != "embedding_candidate_content_free_summary"
        or payload.get("provider_class") != "candidate_embedding_provider"
        or type(payload.get("embedded_chunk_count")) is not int
        or payload.get("private_text_omitted") is not True
        or payload.get("private_vectors_omitted") is not True
        or payload.get("vector_runtime_output") is not False
        or payload.get("visibility") != "public"
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding public projection is invalid")
    candidate_id = payload.get("candidate_id")
    if not isinstance(candidate_id, str) or not re.fullmatch(
        r"p5g07-candidate-[0-9a-f]{32}", candidate_id
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding public candidate id is invalid")
    return payload


def validate_p5_qwen3_embedding_result_binding_v1(
    *,
    request: P5Qwen3EmbeddingRequest,
    result: P5Qwen3EmbeddingResult,
) -> None:
    chunks = _validate_request(request)
    if len(result.embedded_chunks) != len(chunks):
        raise P5ProviderGateValidationError("Qwen3 embedding output count is invalid")
    for chunk, embedded in zip(chunks, result.embedded_chunks, strict=True):
        try:
            validated = validate_embedded_chunk_v1(embedded)
        except (TypeError, ValueError) as exc:
            raise P5ProviderGateValidationError("Qwen3 embedded chunk contract is invalid") from exc
        if (
            validated["chunk_id"] != chunk["chunk_id"]
            or validated["chunk_index"] != chunk["chunk_index"]
            or validated["text"] != chunk["text"]
            or validated["text_sha256"] != chunk["text_sha256"]
            or validated["embedding_provider"] != QWEN3_EMBEDDING_PROVIDER_ID
            or validated["embedding_model"] != QWEN3_EMBEDDING_MODEL_ID
            or validated["source"]["source_artifact_id"] != request.source_artifact_id
            or validated["source"]["source_artifact_kind"]
            != chunk["source"]["source_artifact_kind"]
            or validated["source"]["source_element_ids"] != chunk["source"]["source_element_ids"]
            or validated["source"]["page_number"] != chunk["source"]["page_number"]
            or "metadata" in validated
            or "metadata" in validated["source"]
        ):
            raise P5ProviderGateValidationError("Qwen3 embedding chunk binding is invalid")
    try:
        manifest = validate_embedding_manifest_v1(result.embedding_manifest)
    except (TypeError, ValueError) as exc:
        raise P5ProviderGateValidationError("Qwen3 embedding manifest is invalid") from exc
    encoded_chunks = _encode_jsonl(result.embedded_chunks)
    manifest_metadata = manifest.get("metadata")
    if (
        not _is_exact_object(manifest_metadata)
        or frozenset(manifest_metadata) != _MANIFEST_METADATA_FIELDS
        or manifest_metadata.get("provider_profile") != QWEN3_EMBEDDING_PROVIDER_PROFILE
        or manifest_metadata.get("model_tree_sha256")
        != result.candidate_payload.get("model_tree_sha256")
        or manifest_metadata.get("model_revision") != result.candidate_payload.get("model_revision")
        or manifest_metadata.get("vector_runtime_output") is not False
        or manifest_metadata.get("visibility") != "operator"
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding manifest metadata is invalid")
    if (
        manifest["provider"] != QWEN3_EMBEDDING_PROVIDER_ID
        or manifest["model"] != QWEN3_EMBEDDING_MODEL_ID
        or manifest["dimensions"] != QWEN3_EMBEDDING_DIMENSIONS
        or manifest["embedded_chunk_count"] != len(chunks)
        or manifest["embedded_chunks_sha256"] != _sha256_bytes(encoded_chunks)
        or manifest["source_artifact_id"] != request.source_artifact_id
        or manifest["source_artifact_kind"] != chunks[0]["source"]["source_artifact_kind"]
        or manifest["run_id"] != request.run_id
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding manifest binding is invalid")
    candidate = result.candidate_payload
    evidence = result.evidence_payload
    receipt = result.receipt_payload
    public = validate_p5_qwen3_embedding_public_projection_v1(result.public_projection)
    if frozenset(candidate) != _CANDIDATE_FIELDS:
        raise P5ProviderGateValidationError("Qwen3 embedding candidate fields are invalid")
    if frozenset(evidence) != _EVIDENCE_FIELDS:
        raise P5ProviderGateValidationError("Qwen3 embedding evidence fields are invalid")
    if frozenset(receipt) != _RECEIPT_FIELDS:
        raise P5ProviderGateValidationError("Qwen3 embedding receipt fields are invalid")
    candidate_id = candidate.get("candidate_id")
    if not isinstance(candidate_id, str) or not re.fullmatch(
        r"p5g07-candidate-[0-9a-f]{32}", candidate_id
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding candidate id is invalid")
    vector_hashes = [item["embedding"]["vector_sha256"] for item in result.embedded_chunks]
    runtime_profile = candidate.get("runtime_profile")
    if (
        not _is_exact_object(runtime_profile)
        or frozenset(runtime_profile) != _RUNTIME_PROFILE_FIELDS
        or runtime_profile.get("provider_version") != "1"
        or runtime_profile.get("python_version") != QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION
        or runtime_profile.get("runtime_python_sha256")
        != QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256
        or runtime_profile.get("sentence_transformers_version")
        != QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
        or runtime_profile.get("sentence_transformers_record_sha256")
        != QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
        or runtime_profile.get("transformers_version")
        != QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION
        or runtime_profile.get("transformers_record_sha256")
        != QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256
        or runtime_profile.get("torch_version") != QWEN3_EMBEDDING_APPROVED_TORCH_VERSION
        or runtime_profile.get("torch_record_sha256")
        != QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256
        or runtime_profile.get("base_runtime_manifest_sha256")
        != QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
        or runtime_profile.get("base_runtime_integrity_verified") is not True
        or runtime_profile.get("venv_runtime_manifest_sha256")
        != QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
        or runtime_profile.get("venv_runtime_integrity_verified") is not True
        or runtime_profile.get("distribution_count") != QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT
        or runtime_profile.get("distribution_inventory")
        != _distribution_inventory_payload(QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY)
        or runtime_profile.get("distribution_inventory_sha256")
        != QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
        or runtime_profile.get("distribution_integrity_verified") is not True
        or runtime_profile.get("network_guard_installed_before_site") is not True
        or runtime_profile.get("python_network_guard_operational") is not True
        or runtime_profile.get("site_activation_disabled") is not True
        or runtime_profile.get("pth_files_absent") is not True
        or runtime_profile.get("third_party_bytecode_absent") is not True
        or runtime_profile.get("bytecode_writes_disabled") is not True
        or runtime_profile.get("execution_device") != "cpu"
        or runtime_profile.get("observed_model_device") != "cpu"
        or runtime_profile.get("observed_parameter_devices") != ["cpu"]
        or runtime_profile.get("gpu_visibility_blocked") is not True
        or runtime_profile.get("gpu_used") is not False
        or runtime_profile.get("cuda_available") is not False
        or runtime_profile.get("model_id") != QWEN3_EMBEDDING_MODEL_ID
        or runtime_profile.get("model_revision") != candidate.get("model_revision")
        or runtime_profile.get("model_tree_sha256") != candidate.get("model_tree_sha256")
        or candidate.get("runtime_profile_sha256") != _sha256_json(runtime_profile)
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding candidate runtime profile is invalid")
    if (
        candidate.get("schema_version") != 1
        or candidate.get("phase") != P5_QWEN3_EMBEDDING_PHASE
        or candidate.get("provider_id") != QWEN3_EMBEDDING_PROVIDER_ID
        or candidate.get("model_id") != QWEN3_EMBEDDING_MODEL_ID
        or candidate.get("dimensions") != QWEN3_EMBEDDING_DIMENSIONS
        or candidate.get("normalize") is not True
        or candidate.get("vector_sha256s") != vector_hashes
        or candidate.get("source_ref") != request.source_ref
        or candidate.get("source_artifact_id") != request.source_artifact_id
        or candidate.get("input_sha256") != evidence.get("input_sha256")
        or candidate.get("truth_status") != "candidate_not_retrieval_truth"
        or candidate.get("visibility") != "internal"
        or candidate.get("nonclaims") != list(_NONCLAIMS)
        or evidence.get("schema_version") != 1
        or evidence.get("phase") != P5_QWEN3_EMBEDDING_PHASE
        or evidence.get("plane") != "evidence"
        or evidence.get("candidate_id") != candidate_id
        or evidence.get("candidate_sha256") != _sha256_json(candidate)
        or evidence.get("embedded_chunks_sha256") != manifest["embedded_chunks_sha256"]
        or evidence.get("source_ref") != request.source_ref
        or evidence.get("source_artifact_id") != request.source_artifact_id
        or evidence.get("embedded_chunk_count") != len(chunks)
        or evidence.get("provider_id") != QWEN3_EMBEDDING_PROVIDER_ID
        or evidence.get("provider_profile") != QWEN3_EMBEDDING_PROVIDER_PROFILE
        or evidence.get("model_id") != QWEN3_EMBEDDING_MODEL_ID
        or evidence.get("model_revision") != candidate.get("model_revision")
        or evidence.get("model_tree_sha256") != candidate.get("model_tree_sha256")
        or evidence.get("runtime_profile_sha256") != candidate.get("runtime_profile_sha256")
        or evidence.get("license_id") != P5_QWEN3_EMBEDDING_LICENSE_ID
        or evidence.get("safety_profile") != P5_QWEN3_EMBEDDING_SAFETY_PROFILE
        or evidence.get("private_text_omitted") is not True
        or evidence.get("private_vectors_omitted") is not True
        or evidence.get("vector_runtime_output") is not False
        or evidence.get("visibility") != "evidence"
        or receipt.get("schema_version") != 1
        or receipt.get("phase") != P5_QWEN3_EMBEDDING_PHASE
        or receipt.get("plane") != "receipt"
        or receipt.get("gate_status") != "candidate_emitted"
        or receipt.get("candidate_id") != candidate_id
        or receipt.get("embedded_chunk_count") != len(chunks)
        or receipt.get("provider_executed") is not True
        or receipt.get("embedding_material_visibility") != "internal"
        or receipt.get("public_projection_content_free") is not True
        or receipt.get("vector_runtime_output") is not False
        or receipt.get("retrieval_performed") is not False
        or receipt.get("model_download_authority_granted") is not False
        or receipt.get("network_authority_granted") is not False
        or receipt.get("GPU_authority_granted") is not False
        or receipt.get("visibility") != "evidence"
        or public.get("candidate_id") != candidate_id
        or public.get("embedded_chunk_count") != len(chunks)
    ):
        raise P5ProviderGateValidationError("Qwen3 embedding result planes are not bound")
    for content_free in (evidence, receipt, public):
        encoded = _canonical_json(content_free)
        if any(chunk["text"] in encoded for chunk in chunks):
            raise P5ProviderGateValidationError(
                "Qwen3 embedding private text leaked into a content-free plane"
            )
        if '"values"' in encoded:
            raise P5ProviderGateValidationError(
                "Qwen3 embedding vectors leaked into a content-free plane"
            )
    candidate_encoded = _canonical_json(candidate)
    if (
        any(chunk["text"] in candidate_encoded for chunk in chunks)
        or '"values"' in candidate_encoded
    ):
        raise P5ProviderGateValidationError(
            "Qwen3 embedding private material leaked into candidate metadata"
        )


def write_p5_qwen3_embedding_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    request: P5Qwen3EmbeddingRequest,
    result: P5Qwen3EmbeddingResult,
) -> P5Qwen3EmbeddingArtifactWriteResult:
    _validate_manifest_identity("run_id", run_id)
    _validate_manifest_identity("task_id", task_id)
    if run_id != request.run_id:
        raise P5ProviderGateValidationError(
            "Qwen3 embedding writer run_id does not match the request"
        )
    validate_p5_qwen3_embedding_result_binding_v1(request=request, result=result)
    if out_dir.exists() and any(out_dir.iterdir()):
        raise P5ProviderGateValidationError("Qwen3 embedding output directory must be empty")
    out_dir.mkdir(parents=True, exist_ok=True)
    embedded_chunks_path = out_dir / P5_QWEN3_EMBEDDED_CHUNKS_FILENAME
    embedded_chunks_path.write_bytes(_encode_jsonl(result.embedded_chunks))
    embedding_manifest_path = _write_json(
        out_dir / P5_QWEN3_EMBEDDING_MANIFEST_FILENAME,
        result.embedding_manifest,
    )
    candidate_path = _write_json(
        out_dir / P5_QWEN3_EMBEDDING_CANDIDATE_FILENAME,
        result.candidate_payload,
    )
    evidence_path = _write_json(
        out_dir / P5_QWEN3_EMBEDDING_EVIDENCE_FILENAME,
        result.evidence_payload,
    )
    public_path = _write_json(
        out_dir / P5_QWEN3_EMBEDDING_PUBLIC_PROJECTION_FILENAME,
        result.public_projection,
    )
    receipt_path = _write_json(
        out_dir / P5_QWEN3_EMBEDDING_RECEIPT_FILENAME,
        result.receipt_payload,
    )
    source_sha256 = _sha256_json([chunk["text_sha256"] for chunk in _validate_request(request)])
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        flow_kind="uns",
        profile="operator",
        source_ref={
            "schema_version": 1,
            "source_uri": None,
            "source_sha256": source_sha256,
            "source_id": request.source_ref,
            "source_kind": "chunk_embedding_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=embedded_chunks_path,
                artifact_kind="qwen3_embedded_chunks",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/jsonl",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=embedding_manifest_path,
                artifact_kind="qwen3_embedding_manifest",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_qwen3_embedding_candidate",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_qwen3_embedding_evidence",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_path,
                artifact_kind="p5_qwen3_embedding_public_safe_projection",
                visibility="public",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_qwen3_embedding_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_QWEN3_EMBEDDING_PHASE,
            "candidate_only": True,
            "vectors_public": False,
            "vector_runtime_output": False,
            "model_download_authority_granted": False,
        },
    )
    decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(decoded, Mapping):
        raise P5ProviderGateExecutionError("Qwen3 embedding artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("Qwen3 embedding output has unregistered artifacts")
    return P5Qwen3EmbeddingArtifactWriteResult(
        out_dir=out_dir,
        embedded_chunks_path=embedded_chunks_path,
        embedding_manifest_path=embedding_manifest_path,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
        public_projection_path=public_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _validate_request(request: P5Qwen3EmbeddingRequest) -> tuple[ChunkV1, ...]:
    _validate_manifest_identity("run_id", request.run_id)
    _validate_safe_ref("source_ref", request.source_ref, required_prefix="source:")
    _validate_safe_ref("source_artifact_id", request.source_artifact_id)
    if not request.chunks:
        raise P5ProviderGateValidationError("Qwen3 embedding requires at least one chunk")
    chunks: list[ChunkV1] = []
    source_artifact_kind: str | None = None
    for expected_index, raw_chunk in enumerate(request.chunks):
        try:
            chunk = validate_chunk_v1(raw_chunk)
        except (TypeError, ValueError) as exc:
            raise P5ProviderGateValidationError("Qwen3 embedding ChunkV1 input is invalid") from exc
        if chunk["chunk_index"] != expected_index:
            raise P5ProviderGateValidationError("Qwen3 embedding chunk indexes must be contiguous")
        if chunk["source"]["source_artifact_id"] != request.source_artifact_id:
            raise P5ProviderGateValidationError(
                "Qwen3 embedding source artifact binding is invalid"
            )
        if source_artifact_kind is None:
            source_artifact_kind = chunk["source"]["source_artifact_kind"]
        elif chunk["source"]["source_artifact_kind"] != source_artifact_kind:
            raise P5ProviderGateValidationError(
                "Qwen3 embedding source artifact kind binding is invalid"
            )
        chunks.append(chunk)
    return tuple(chunks)


def _invocation_request(
    *, request: P5Qwen3EmbeddingRequest, chunks: Sequence[ChunkV1]
) -> Qwen3EmbeddingInvocationRequest:
    return Qwen3EmbeddingInvocationRequest(
        items=tuple(
            Qwen3EmbeddingInput(
                source_ref=request.source_ref,
                chunk_id=chunk["chunk_id"],
                chunk_index=chunk["chunk_index"],
                text=chunk["text"],
                text_sha256=chunk["text_sha256"],
                source_element_ids=tuple(chunk["source"]["source_element_ids"]),
            )
            for chunk in chunks
        )
    )


def _local_provider_from_config(
    config: P5Qwen3EmbeddingGateConfig,
) -> LocalQwen3EmbeddingProvider:
    return LocalQwen3EmbeddingProvider(
        external_runtime_root=resolve_qwen3_embedding_external_path_v1(
            config.external_runtime_root,
            env_name=QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT_ENV,
        ),
        runtime_python=resolve_qwen3_embedding_external_path_v1(
            config.runtime_python, env_name=QWEN3_EMBEDDING_RUNTIME_PYTHON_ENV
        ),
        model_root=resolve_qwen3_embedding_external_path_v1(
            config.model_root, env_name=QWEN3_EMBEDDING_MODEL_ROOT_ENV
        ),
        temp_root=resolve_qwen3_embedding_external_path_v1(
            config.temp_root, env_name=QWEN3_EMBEDDING_TEMP_ROOT_ENV
        ),
        model_revision=config.model_revision,
        expected_model_tree_sha256=config.expected_model_tree_sha256,
        expected_python_version=config.expected_python_version,
        expected_runtime_python_sha256=config.expected_runtime_python_sha256,
        expected_pyvenv_config_sha256=config.expected_pyvenv_config_sha256,
        expected_base_runtime_manifest_sha256=config.expected_base_runtime_manifest_sha256,
        expected_venv_runtime_manifest_sha256=config.expected_venv_runtime_manifest_sha256,
        expected_distribution_count=config.expected_distribution_count,
        expected_distribution_inventory_sha256=config.expected_distribution_inventory_sha256,
        expected_sentence_transformers_version=config.expected_sentence_transformers_version,
        expected_transformers_version=config.expected_transformers_version,
        expected_torch_version=config.expected_torch_version,
        timeout_ms=config.timeout_ms,
        limits=config.limits,
    )


def _build_result(
    *,
    request: P5Qwen3EmbeddingRequest,
    chunks: Sequence[ChunkV1],
    invocation: Qwen3EmbeddingInvocationResult,
    config: P5Qwen3EmbeddingGateConfig,
) -> P5Qwen3EmbeddingResult:
    config_payload = {
        "provider_id": QWEN3_EMBEDDING_PROVIDER_ID,
        "provider_profile": QWEN3_EMBEDDING_PROVIDER_PROFILE,
        "model_id": QWEN3_EMBEDDING_MODEL_ID,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "python_version": config.expected_python_version,
        "runtime_python_sha256": config.expected_runtime_python_sha256,
        "pyvenv_config_sha256": config.expected_pyvenv_config_sha256,
        "base_runtime_manifest_sha256": config.expected_base_runtime_manifest_sha256,
        "venv_runtime_manifest_sha256": config.expected_venv_runtime_manifest_sha256,
        "distribution_count": config.expected_distribution_count,
        "distribution_inventory_sha256": config.expected_distribution_inventory_sha256,
        "dimensions": QWEN3_EMBEDDING_DIMENSIONS,
        "normalize": True,
        "batch_size": len(chunks),
        "network_authority_granted": False,
        "model_download_authority_granted": False,
        "GPU_authority_granted": False,
    }
    config_sha256 = _sha256_json(config_payload)
    embedded_chunks: list[EmbeddedChunkV1] = []
    for chunk, vector in zip(chunks, invocation.vectors, strict=True):
        source: EmbeddedChunkSourceRefV1 = {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "chunk_id": chunk["chunk_id"],
            "chunk_index": chunk["chunk_index"],
            "chunk_text_sha256": chunk["text_sha256"],
            "source_artifact_kind": chunk["source"]["source_artifact_kind"],
            "source_artifact_id": request.source_artifact_id,
            "source_element_ids": list(chunk["source"]["source_element_ids"]),
            "page_number": chunk["source"]["page_number"],
        }
        embedded_chunks.append(
            validate_embedded_chunk_v1(
                {
                    "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
                    "embedded_chunk_id": build_embedded_chunk_id_v1(
                        chunk_id=chunk["chunk_id"],
                        text_sha256=chunk["text_sha256"],
                        embedding_config_sha256=config_sha256,
                        vector_sha256=vector["vector_sha256"],
                    ),
                    "chunk_id": chunk["chunk_id"],
                    "chunk_index": chunk["chunk_index"],
                    "text": chunk["text"],
                    "text_sha256": chunk["text_sha256"],
                    "embedding": vector,
                    "embedding_model": QWEN3_EMBEDDING_MODEL_ID,
                    "embedding_provider": QWEN3_EMBEDDING_PROVIDER_ID,
                    "embedding_config_sha256": config_sha256,
                    "source": source,
                }
            )
        )
    encoded_chunks = _encode_jsonl(embedded_chunks)
    embedded_chunks_sha256 = _sha256_bytes(encoded_chunks)
    manifest = validate_embedding_manifest_v1(
        {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "module_id": "embedder",
            "provider": QWEN3_EMBEDDING_PROVIDER_ID,
            "model": QWEN3_EMBEDDING_MODEL_ID,
            "dimensions": QWEN3_EMBEDDING_DIMENSIONS,
            "embedded_chunk_count": len(embedded_chunks),
            "embedded_chunks_sha256": embedded_chunks_sha256,
            "embedded_chunks_path": P5_QWEN3_EMBEDDED_CHUNKS_FILENAME,
            "config_sha256": config_sha256,
            "source_artifact_kind": chunks[0]["source"]["source_artifact_kind"],
            "source_artifact_id": request.source_artifact_id,
            "run_id": request.run_id,
            "workflow_plan_id": None,
            "compile_id": None,
            "metadata": {
                "provider_profile": QWEN3_EMBEDDING_PROVIDER_PROFILE,
                "model_revision": config.model_revision,
                "model_tree_sha256": config.expected_model_tree_sha256,
                "vector_runtime_output": False,
                "visibility": "operator",
            },
        }
    )
    runtime_payload = _runtime_profile_payload(invocation.runtime_profile)
    candidate_identity = {
        "source_ref": request.source_ref,
        "source_artifact_id": request.source_artifact_id,
        "vector_sha256s": [item["embedding"]["vector_sha256"] for item in embedded_chunks],
        "runtime_profile": runtime_payload,
    }
    candidate_id = f"p5g07-candidate-{_sha256_json(candidate_identity)[:32]}"
    candidate: Mapping[str, object] = {
        "schema_version": 1,
        "phase": P5_QWEN3_EMBEDDING_PHASE,
        "candidate_id": candidate_id,
        "provider_id": QWEN3_EMBEDDING_PROVIDER_ID,
        "provider_profile": QWEN3_EMBEDDING_PROVIDER_PROFILE,
        "model_id": QWEN3_EMBEDDING_MODEL_ID,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "dimensions": QWEN3_EMBEDDING_DIMENSIONS,
        "normalize": True,
        "source_ref": request.source_ref,
        "source_artifact_id": request.source_artifact_id,
        "input_sha256": invocation.input_sha256,
        "vector_sha256s": candidate_identity["vector_sha256s"],
        "runtime_profile": runtime_payload,
        "runtime_profile_sha256": _sha256_json(runtime_payload),
        "truth_status": "candidate_not_retrieval_truth",
        "visibility": "internal",
        "nonclaims": list(_NONCLAIMS),
    }
    evidence: Mapping[str, object] = {
        "schema_version": 1,
        "phase": P5_QWEN3_EMBEDDING_PHASE,
        "plane": "evidence",
        "candidate_id": candidate_id,
        "candidate_sha256": _sha256_json(candidate),
        "source_ref": request.source_ref,
        "source_artifact_id": request.source_artifact_id,
        "input_sha256": invocation.input_sha256,
        "embedded_chunks_sha256": embedded_chunks_sha256,
        "embedded_chunk_count": len(embedded_chunks),
        "provider_id": QWEN3_EMBEDDING_PROVIDER_ID,
        "provider_profile": QWEN3_EMBEDDING_PROVIDER_PROFILE,
        "model_id": QWEN3_EMBEDDING_MODEL_ID,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "runtime_profile_sha256": _sha256_json(runtime_payload),
        "license_id": P5_QWEN3_EMBEDDING_LICENSE_ID,
        "safety_profile": P5_QWEN3_EMBEDDING_SAFETY_PROFILE,
        "private_text_omitted": True,
        "private_vectors_omitted": True,
        "vector_runtime_output": False,
        "visibility": "evidence",
    }
    public: Mapping[str, object] = {
        "schema_version": 1,
        "phase": P5_QWEN3_EMBEDDING_PHASE,
        "projection_kind": "embedding_candidate_content_free_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_embedding_provider",
        "embedded_chunk_count": len(embedded_chunks),
        "private_text_omitted": True,
        "private_vectors_omitted": True,
        "vector_runtime_output": False,
        "visibility": "public",
    }
    receipt: Mapping[str, object] = {
        "schema_version": 1,
        "phase": P5_QWEN3_EMBEDDING_PHASE,
        "plane": "receipt",
        "gate_status": "candidate_emitted",
        "provider_executed": True,
        "candidate_id": candidate_id,
        "embedded_chunk_count": len(embedded_chunks),
        "embedding_material_visibility": "internal",
        "public_projection_content_free": True,
        "vector_runtime_output": False,
        "retrieval_performed": False,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "GPU_authority_granted": False,
        "visibility": "evidence",
    }
    return P5Qwen3EmbeddingResult(
        embedded_chunks=tuple(embedded_chunks),
        embedding_manifest=manifest,
        candidate_payload=candidate,
        evidence_payload=evidence,
        public_projection=public,
        receipt_payload=receipt,
    )


def _validate_runtime_against_config(
    runtime: Qwen3EmbeddingRuntimeProfile, *, config: P5Qwen3EmbeddingGateConfig
) -> None:
    if (
        runtime.provider_version != config.expected_provider_version
        or runtime.python_version != config.expected_python_version
        or runtime.runtime_python_sha256 != config.expected_runtime_python_sha256
        or runtime.sentence_transformers_version != config.expected_sentence_transformers_version
        or runtime.sentence_transformers_record_sha256
        != QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
        or runtime.transformers_version != config.expected_transformers_version
        or runtime.transformers_record_sha256 != QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256
        or runtime.torch_version != config.expected_torch_version
        or runtime.torch_record_sha256 != QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256
        or runtime.base_runtime_manifest_sha256 != config.expected_base_runtime_manifest_sha256
        or runtime.base_runtime_integrity_verified is not True
        or runtime.venv_runtime_manifest_sha256 != config.expected_venv_runtime_manifest_sha256
        or runtime.venv_runtime_integrity_verified is not True
        or runtime.distribution_count != config.expected_distribution_count
        or runtime.distribution_inventory != QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY
        or runtime.distribution_inventory_sha256 != config.expected_distribution_inventory_sha256
        or runtime.distribution_integrity_verified is not True
        or runtime.network_guard_installed_before_site is not True
        or runtime.python_network_guard_operational is not True
        or runtime.site_activation_disabled is not True
        or runtime.pth_files_absent is not True
        or runtime.third_party_bytecode_absent is not True
        or runtime.bytecode_writes_disabled is not True
        or runtime.execution_device != "cpu"
        or runtime.observed_model_device != "cpu"
        or runtime.observed_parameter_devices != ("cpu",)
        or runtime.gpu_visibility_blocked is not True
        or runtime.gpu_used is not False
        or runtime.cuda_available is not False
        or runtime.model_id != QWEN3_EMBEDDING_MODEL_ID
        or runtime.model_revision != config.model_revision
        or runtime.model_tree_sha256 != config.expected_model_tree_sha256
    ):
        raise P5ProviderGateExecutionError("Qwen3 embedding runtime profile is not approved")


def _runtime_profile_payload(profile: Qwen3EmbeddingRuntimeProfile) -> dict[str, object]:
    return {
        "provider_version": profile.provider_version,
        "python_version": profile.python_version,
        "runtime_python_sha256": profile.runtime_python_sha256,
        "sentence_transformers_version": profile.sentence_transformers_version,
        "sentence_transformers_record_sha256": profile.sentence_transformers_record_sha256,
        "transformers_version": profile.transformers_version,
        "transformers_record_sha256": profile.transformers_record_sha256,
        "torch_version": profile.torch_version,
        "torch_record_sha256": profile.torch_record_sha256,
        "base_runtime_manifest_sha256": profile.base_runtime_manifest_sha256,
        "base_runtime_integrity_verified": profile.base_runtime_integrity_verified,
        "venv_runtime_manifest_sha256": profile.venv_runtime_manifest_sha256,
        "venv_runtime_integrity_verified": profile.venv_runtime_integrity_verified,
        "distribution_count": profile.distribution_count,
        "distribution_inventory": _distribution_inventory_payload(profile.distribution_inventory),
        "distribution_inventory_sha256": profile.distribution_inventory_sha256,
        "distribution_integrity_verified": profile.distribution_integrity_verified,
        "network_guard_installed_before_site": profile.network_guard_installed_before_site,
        "python_network_guard_operational": profile.python_network_guard_operational,
        "site_activation_disabled": profile.site_activation_disabled,
        "pth_files_absent": profile.pth_files_absent,
        "third_party_bytecode_absent": profile.third_party_bytecode_absent,
        "bytecode_writes_disabled": profile.bytecode_writes_disabled,
        "execution_device": profile.execution_device,
        "observed_model_device": profile.observed_model_device,
        "observed_parameter_devices": list(profile.observed_parameter_devices),
        "gpu_visibility_blocked": profile.gpu_visibility_blocked,
        "gpu_used": profile.gpu_used,
        "cuda_available": profile.cuda_available,
        "model_id": profile.model_id,
        "model_revision": profile.model_revision,
        "model_tree_sha256": profile.model_tree_sha256,
    }


def _distribution_inventory_payload(
    inventory: Sequence[Qwen3EmbeddingDistributionIdentity],
) -> list[dict[str, object]]:
    return [
        {
            "name": identity.name,
            "version": identity.version,
            "record_sha256": identity.record_sha256,
        }
        for identity in inventory
    ]


def _validate_safe_ref(name: str, value: str, *, required_prefix: str | None = None) -> None:
    if (
        type(value) is not str
        or not _SAFE_REF_RE.fullmatch(value)
        or (required_prefix is not None and not value.startswith(required_prefix))
        or _SECRET_RE.search(value)
        or _WINDOWS_ABSOLUTE_PATH_RE.match(value)
        or ".." in value.split("/")
    ):
        raise P5ProviderGateValidationError(f"Qwen3 embedding {name} is invalid")


def _validate_manifest_identity(name: str, value: object) -> None:
    if not isinstance(value, str) or not _MANIFEST_ID_RE.fullmatch(value):
        raise P5ProviderGateValidationError(f"Qwen3 embedding {name} is invalid")


def _encode_jsonl(items: Sequence[Mapping[str, object]]) -> bytes:
    return ("".join(f"{_canonical_json(item)}\n" for item in items)).encode("utf-8")


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    encoded = (
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    )
    path.write_text(encoded, encoding="utf-8")
    return path


def _canonical_json(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _is_exact_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


__all__ = [
    "P5_QWEN3_EMBEDDING_CANDIDATE_FILENAME",
    "P5_QWEN3_EMBEDDING_EVIDENCE_FILENAME",
    "P5_QWEN3_EMBEDDING_LICENSE_ID",
    "P5_QWEN3_EMBEDDING_MANIFEST_FILENAME",
    "P5_QWEN3_EMBEDDING_PHASE",
    "P5_QWEN3_EMBEDDING_PUBLIC_PROJECTION_FILENAME",
    "P5_QWEN3_EMBEDDING_RECEIPT_FILENAME",
    "P5_QWEN3_EMBEDDING_SAFETY_PROFILE",
    "P5_QWEN3_EMBEDDED_CHUNKS_FILENAME",
    "P5Qwen3EmbeddingArtifactWriteResult",
    "P5Qwen3EmbeddingGateConfig",
    "P5Qwen3EmbeddingRequest",
    "P5Qwen3EmbeddingResult",
    "default_p5_qwen3_embedding_gate_config_v1",
    "enabled_p5_qwen3_embedding_gate_config_v1",
    "run_p5_qwen3_embedding_candidate_v1",
    "validate_p5_qwen3_embedding_gate_config_v1",
    "validate_p5_qwen3_embedding_public_projection_v1",
    "validate_p5_qwen3_embedding_result_binding_v1",
    "write_p5_qwen3_embedding_artifacts_v1",
]

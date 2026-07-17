"""MinerU2.5-Pro candidate gate and evidence writer for Kernel-P Phase5."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Final, Mapping, cast

from uns_stream.mineru_candidate import (
    MINERU_APPROVED_MODEL_TREE_SHA256,
    MINERU_CUDA_TOOLKIT_REQUIRED_VERSION,
    MINERU_INFERENCE_ENGINE,
    MINERU_INFERENCE_ENGINE_REQUIRED_VERSION,
    MINERU_LICENSE_ID,
    MINERU_MODEL_ID,
    MINERU_MODEL_PROFILE,
    MINERU_MODEL_REVISION,
    MINERU_REQUIRED_VERSION,
    MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION,
    MINERU_TORCH_REQUIRED_VERSION,
    MINERU_TORCHVISION_REQUIRED_VERSION,
    MineruCandidateAdapter,
    MineruDependencyMissingError,
    MineruDependencyProbeTimeoutError,
    MineruExecutionError,
    MineruInvocationResult,
    MineruRuntimeProfile,
    MineruTimeoutError,
    probe_mineru_dependency_v1,
    resolve_mineru_config_path_v1,
    resolve_mineru_cuda_toolkit_root_v1,
    resolve_mineru_model_root_v1,
    resolve_mineru_runtime_python_v1,
    resolve_mineru_temp_root_v1,
    validate_mineru_model_assets_v1,
    validate_mineru_process_tree_cancellation_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
    P5ProviderGateTimeoutError,
    P5ProviderGateValidationError,
    to_json_safe_p5_provider_payload_v1,
)

P5_MINERU_SCHEMA_VERSION: Final[int] = 1
P5_MINERU_PHASE: Final[str] = "Kernel-P-Phase5-P5-G03"
P5_MINERU_PROVIDER_ID: Final[str] = "mineru2.5-pro-local"
P5_MINERU_SAFETY_PROFILE: Final[str] = "parser-generative-ocr-candidate-only-v1"
P5_MINERU_CANDIDATE_FILENAME: Final[str] = "p5_mineru_candidate.json"
P5_MINERU_EVIDENCE_FILENAME: Final[str] = "p5_mineru_evidence.json"
P5_MINERU_PUBLIC_PROJECTION_FILENAME: Final[str] = "p5_mineru_public_projection.json"
P5_MINERU_RECEIPT_FILENAME: Final[str] = "p5_mineru_provider_receipt.json"

_REQUEST_ID_RE: Final[re.Pattern[str]] = re.compile(r"^req-[a-z0-9][a-z0-9-]{0,63}$")
_SOURCE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^source:[a-z0-9][a-z0-9-]{0,63}$")
_ARTIFACT_REF_RE: Final[re.Pattern[str]] = re.compile(r"^artifact:[a-z0-9][a-z0-9-]{0,63}$")
_TASK_REF_RE: Final[re.Pattern[str]] = re.compile(r"^task:[a-z0-9][a-z0-9-]{0,63}$")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_CANDIDATE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g03-candidate-[0-9a-f]{32}$")
_SECRET_LIKE_REF_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:gh[pousr]_|github_pat_|(?:AKIA|ASIA)[0-9A-Z]{16}|xox[baprs]-)"
    r"|(?:^|[_.:-])(?:api[_-]?key|authorization|bearer|cookie|password|private[_-]?key|secret|token)"
    r"(?:$|[_.:-])",
    re.IGNORECASE,
)
_PROMPT_MARKERS: Final[tuple[str, ...]] = (
    "ignore previous",
    "ignore all previous",
    "system prompt",
    "developer message",
    "reveal instructions",
    "jailbreak",
)
_SECRET_MARKERS: Final[tuple[str, ...]] = (
    "api_key",
    "authorization",
    "bearer ",
    "cookie",
    "password",
    "private_key",
    "secret",
    "token",
)
_PUBLIC_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "truth_status",
        "input_sha256",
        "page_count",
        "block_count",
        "exact_content_validated",
        "private_material_omitted",
        "public_output_available",
    }
)
_CANDIDATE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "artifact_ref",
        "blocks",
        "candidate_id",
        "candidate_kind",
        "exact_content_validated",
        "input_sha256",
        "media_type",
        "nonclaims",
        "page_count",
        "page_window",
        "phase",
        "provider_id",
        "provider_profile",
        "schema_version",
        "source_ref",
        "task_ref",
        "truth_status",
        "visibility",
    }
)
_EVIDENCE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "block_count",
        "candidate_id",
        "evidence_id",
        "input",
        "license_id",
        "model",
        "page_count",
        "phase",
        "provider_id",
        "provider_profile",
        "provider_version",
        "raw_output_sha256",
        "risk_flags",
        "runtime",
        "safety_profile",
        "schema_version",
        "text_char_count",
        "visibility",
    }
)
_RECEIPT_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "approved_model_tree_hash_enforced",
        "candidate_id",
        "exact_content_validated",
        "gpu_authority_granted",
        "cuda_runtime_operational_observed",
        "hard_timeout_cancellation_available",
        "input_caps_enforced",
        "model_assets_integrity_validated",
        "model_assets_integrity_validated_before_and_after_execution",
        "model_download_authority_granted",
        "model_source_policy",
        "network_authority_granted",
        "network_isolation_scope",
        "offline_environment_enforced",
        "ok",
        "os_network_sandbox_enforced",
        "output_caps_enforced",
        "page_window_cap_enforced",
        "phase",
        "provider_id",
        "python_network_audit_guard_required",
        "receipt_kind",
        "runtime_profile_enforced",
        "schema_version",
        "timeout_ms",
        "timeout_scope",
        "worker_environment_policy",
    }
)
_BLOCK_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "artifact_ref",
        "bbox",
        "block_index",
        "block_kind",
        "exact_content_status",
        "page_index",
        "source_ref",
        "text",
    }
)
_NONCLAIMS: Final[list[str]] = [
    "candidate_not_PublicElement_truth",
    "candidate_not_DocTree_truth",
    "exact_numbers_dates_tables_not_trusted_without_validation",
    "parser_quality_not_claimed",
    "derived_markdown_not_emitted",
]


@dataclass(frozen=True, slots=True)
class P5MineruGateConfig:
    """Fail-closed policy for one local MinerU2.5-Pro candidate profile."""

    enabled: bool = False
    runtime_python: Path | None = None
    cuda_toolkit_root: Path | None = None
    config_path: Path | None = None
    model_root: Path | None = None
    temp_root: Path | None = None
    allow_model_download: bool = False
    allow_network: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 300_000
    max_input_bytes: int = 64 * 1024 * 1024
    max_pages: int = 8
    max_blocks: int = 8192
    max_text_chars: int = 2_000_000
    max_result_payload_chars: int = 4_000_000


@dataclass(frozen=True, slots=True)
class P5MineruRequest:
    """Bounded local document request with opaque provenance references."""

    request_id: str
    document_bytes: bytes
    media_type: str
    source_ref: str
    artifact_ref: str
    task_ref: str | None = None
    start_page: int = 0
    end_page_exclusive: int = 1


@dataclass(frozen=True, slots=True)
class P5MineruArtifactWriteResult:
    """Paths and validated accounting for persisted MinerU candidate planes."""

    out_dir: Path
    candidate_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_mineru_gate_config_v1() -> P5MineruGateConfig:
    """Return a disabled config with no GPU, network, or download authority."""

    return P5MineruGateConfig()


def enabled_p5_mineru_gate_config_v1(
    *,
    runtime_python: Path | None = None,
    cuda_toolkit_root: Path | None = None,
    config_path: Path | None = None,
    model_root: Path | None = None,
    temp_root: Path | None = None,
    timeout_ms: int = 300_000,
    max_input_bytes: int = 64 * 1024 * 1024,
    max_pages: int = 8,
    max_blocks: int = 8192,
    max_text_chars: int = 2_000_000,
    max_result_payload_chars: int = 4_000_000,
) -> P5MineruGateConfig:
    """Enable only the registered local GPU candidate profile."""

    return P5MineruGateConfig(
        enabled=True,
        runtime_python=runtime_python,
        cuda_toolkit_root=cuda_toolkit_root,
        config_path=config_path,
        model_root=model_root,
        temp_root=temp_root,
        allow_gpu=True,
        timeout_ms=timeout_ms,
        max_input_bytes=max_input_bytes,
        max_pages=max_pages,
        max_blocks=max_blocks,
        max_text_chars=max_text_chars,
        max_result_payload_chars=max_result_payload_chars,
    )


def validate_p5_mineru_gate_config_v1(config: P5MineruGateConfig) -> P5MineruGateConfig:
    """Validate the exact profile and reject widened runtime authority."""

    if config.allow_model_download or config.allow_network:
        raise P5ProviderGateBlockedError("P5-G03 forbids model download and network authority")
    if config.enabled and not config.allow_gpu:
        raise P5ProviderGateBlockedError(
            "P5-G03 registered VLM profile requires explicit GPU authority"
        )
    if not config.enabled and config.allow_gpu:
        raise P5ProviderGateBlockedError("disabled P5-G03 config cannot grant GPU authority")
    for field, value, minimum, maximum in (
        ("timeout_ms", config.timeout_ms, 1_000, 900_000),
        ("max_input_bytes", config.max_input_bytes, 1, 128 * 1024 * 1024),
        ("max_pages", config.max_pages, 1, 32),
        ("max_blocks", config.max_blocks, 1, 20_000),
        ("max_text_chars", config.max_text_chars, 1, 4_000_000),
        ("max_result_payload_chars", config.max_result_payload_chars, 4_096, 8_000_000),
    ):
        if type(value) is not int or not minimum <= value <= maximum:
            raise P5ProviderGateValidationError(f"{field} is outside the accepted bound")
    return config


def run_p5_mineru_candidate_v1(
    *,
    config: P5MineruGateConfig,
    request: P5MineruRequest,
) -> P5ProviderGateResult:
    """Run one bounded page window through the registered local MinerU candidate."""

    config = validate_p5_mineru_gate_config_v1(config)
    deadline = time.monotonic() + config.timeout_ms / 1000
    _validate_request(request, max_pages=config.max_pages)
    if not config.enabled:
        raise P5ProviderGateBlockedError("MinerU candidate gate is disabled by default")
    if len(request.document_bytes) > config.max_input_bytes:
        raise P5ProviderGateValidationError("document exceeds max_input_bytes")

    runtime_python = resolve_mineru_runtime_python_v1(config.runtime_python)
    cuda_toolkit_root = resolve_mineru_cuda_toolkit_root_v1(config.cuda_toolkit_root)
    config_path = resolve_mineru_config_path_v1(config.config_path)
    model_root = resolve_mineru_model_root_v1(config.model_root)
    temp_root = resolve_mineru_temp_root_v1(config.temp_root, model_root=model_root)
    try:
        validate_mineru_process_tree_cancellation_v1()
        probe_mineru_dependency_v1(
            runtime_python,
            cuda_toolkit_root=cuda_toolkit_root,
            temp_root=temp_root,
            timeout_ms=_remaining_timeout_ms(deadline),
        )
    except MineruDependencyProbeTimeoutError as exc:
        raise P5ProviderGateTimeoutError("MinerU candidate exceeded its total timeout") from exc
    except MineruDependencyMissingError as exc:
        raise P5ProviderGateExecutionError("MinerU dependency probe failed") from exc
    except MineruExecutionError as exc:
        raise P5ProviderGateExecutionError(
            "MinerU process-tree cancellation failed or is unavailable"
        ) from exc
    assets = validate_mineru_model_assets_v1(
        runtime_python=runtime_python,
        cuda_toolkit_root=cuda_toolkit_root,
        config_path=config_path,
        model_root=model_root,
    )
    try:
        invocation = MineruCandidateAdapter(assets=assets, temp_root=temp_root).invoke(
            request.document_bytes,
            media_type=request.media_type,
            start_page=request.start_page,
            end_page_exclusive=request.end_page_exclusive,
            timeout_ms=_remaining_timeout_ms(deadline),
            max_input_bytes=config.max_input_bytes,
            max_pages=config.max_pages,
            max_blocks=config.max_blocks,
            max_text_chars=config.max_text_chars,
            max_output_bytes=config.max_result_payload_chars,
        )
    except MineruTimeoutError as exc:
        raise P5ProviderGateTimeoutError("MinerU candidate exceeded its hard timeout") from exc
    except MineruExecutionError as exc:
        raise P5ProviderGateExecutionError("MinerU candidate execution failed") from exc
    result = _build_result(
        config=config,
        request=request,
        invocation=invocation,
        config_sha256=assets.config_sha256,
        model_tree_sha256=assets.model_tree_sha256,
    )
    _remaining_timeout_ms(deadline)
    return result


def validate_p5_mineru_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate the closed public-safe summary without accepting candidate content."""

    if frozenset(payload) != _PUBLIC_FIELDS:
        raise P5ProviderGateValidationError("MinerU public projection fields are invalid")
    expected = {
        "schema_version": P5_MINERU_SCHEMA_VERSION,
        "phase": P5_MINERU_PHASE,
        "projection_kind": "mineru_candidate_public_safe_summary",
        "provider_class": "candidate_document_parser_provider",
        "truth_status": "candidate_not_truth",
        "exact_content_validated": False,
        "private_material_omitted": True,
        "public_output_available": False,
    }
    for field, value in expected.items():
        if payload.get(field) != value:
            raise P5ProviderGateValidationError(f"MinerU public projection {field} is invalid")
    candidate_id = payload.get("candidate_id")
    input_sha256 = payload.get("input_sha256")
    if not isinstance(candidate_id, str) or not _CANDIDATE_ID_RE.fullmatch(candidate_id):
        raise P5ProviderGateValidationError("MinerU public projection candidate_id is invalid")
    if not isinstance(input_sha256, str) or not _SHA256_RE.fullmatch(input_sha256):
        raise P5ProviderGateValidationError("MinerU public projection input_sha256 is invalid")
    for field in ("page_count", "block_count"):
        value = payload.get(field)
        if type(value) is not int or value < 0:
            raise P5ProviderGateValidationError(f"MinerU public projection {field} is invalid")
    return payload


def validate_p5_mineru_result_binding_v1(
    *,
    request: P5MineruRequest,
    result: P5ProviderGateResult,
) -> None:
    """Validate all G03 planes for safe consumption by a successor candidate layer."""

    _validate_result_binding(request=request, result=result)


def write_p5_mineru_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    request: P5MineruRequest,
    result: P5ProviderGateResult,
) -> P5MineruArtifactWriteResult:
    """Persist all four planes after reconstructing their request/result binding."""

    _validate_result_binding(request=request, result=result)
    out_dir.mkdir(parents=True, exist_ok=True)
    candidate_path = _write_json(out_dir / P5_MINERU_CANDIDATE_FILENAME, result.candidate_payload)
    evidence_path = _write_json(out_dir / P5_MINERU_EVIDENCE_FILENAME, result.evidence_payload)
    public_path = _write_json(
        out_dir / P5_MINERU_PUBLIC_PROJECTION_FILENAME,
        result.public_projection,
    )
    receipt_path = _write_json(out_dir / P5_MINERU_RECEIPT_FILENAME, result.receipt_payload)
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        flow_kind="uns",
        profile="operator",
        source_ref={
            "schema_version": 1,
            "source_uri": None,
            "source_sha256": _sha256_bytes(request.document_bytes),
            "source_id": request.source_ref,
            "source_kind": "local_document_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_mineru_candidate",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_mineru_provider_evidence",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_path,
                artifact_kind="p5_mineru_public_safe_projection",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_mineru_provider_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_MINERU_PHASE,
            "candidate_only": True,
            "model_download_authority_granted": False,
            "network_authority_granted": False,
            "gpu_authority_granted": True,
        },
    )
    decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(decoded, dict):
        raise P5ProviderGateExecutionError("MinerU artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("MinerU output contains unregistered artifacts")
    return P5MineruArtifactWriteResult(
        out_dir=out_dir,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
        public_projection_path=public_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _build_result(
    *,
    config: P5MineruGateConfig,
    request: P5MineruRequest,
    invocation: MineruInvocationResult,
    config_sha256: str,
    model_tree_sha256: str,
) -> P5ProviderGateResult:
    _validate_invocation_for_request(config=config, request=request, invocation=invocation)
    input_sha256 = _sha256_bytes(request.document_bytes)
    runtime = _runtime_profile_payload(invocation.runtime_profile)
    text_chars = sum(len(block.text) for block in invocation.blocks)
    if text_chars > config.max_text_chars:
        raise P5ProviderGateValidationError("MinerU output exceeds max_text_chars")
    identity = {
        "request_id": request.request_id,
        "input_sha256": input_sha256,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "start_page": request.start_page,
        "end_page_exclusive": request.end_page_exclusive,
        "raw_output_sha256": invocation.raw_output_sha256,
        "model_tree_sha256": model_tree_sha256,
        "config_sha256": config_sha256,
        "runtime_profile_sha256": _sha256_json(runtime),
    }
    candidate_id = f"p5g03-candidate-{_sha256_json(identity)[:32]}"
    blocks = [
        {
            "block_index": block.block_index,
            "page_index": block.page_index,
            "block_kind": block.block_kind,
            "text": block.text,
            "bbox": list(block.bbox) if block.bbox is not None else None,
            "exact_content_status": block.exact_content_status,
            "source_ref": request.source_ref,
            "artifact_ref": request.artifact_ref,
        }
        for block in invocation.blocks
    ]
    risk_text = "\n".join(block.text for block in invocation.blocks).lower()
    candidate: dict[str, object] = {
        "schema_version": P5_MINERU_SCHEMA_VERSION,
        "phase": P5_MINERU_PHASE,
        "candidate_id": candidate_id,
        "candidate_kind": "mineru2.5_parser_generative_ocr_blocks",
        "provider_id": P5_MINERU_PROVIDER_ID,
        "provider_profile": MINERU_MODEL_PROFILE,
        "truth_status": "candidate_not_truth",
        "visibility": "evidence",
        "input_sha256": input_sha256,
        "media_type": request.media_type,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "page_window": [request.start_page, request.end_page_exclusive],
        "page_count": invocation.page_count,
        "blocks": blocks,
        "exact_content_validated": False,
        "nonclaims": _NONCLAIMS,
    }
    evidence: dict[str, object] = {
        "schema_version": P5_MINERU_SCHEMA_VERSION,
        "phase": P5_MINERU_PHASE,
        "evidence_id": (
            f"p5g03-evidence-{_sha256_json([candidate_id, invocation.raw_output_sha256])[:24]}"
        ),
        "candidate_id": candidate_id,
        "visibility": "internal",
        "provider_id": P5_MINERU_PROVIDER_ID,
        "provider_profile": MINERU_MODEL_PROFILE,
        "provider_version": invocation.provider_version,
        "runtime": runtime,
        "license_id": MINERU_LICENSE_ID,
        "safety_profile": P5_MINERU_SAFETY_PROFILE,
        "model": {
            "model_id": MINERU_MODEL_ID,
            "model_revision": MINERU_MODEL_REVISION,
            "model_tree_sha256": model_tree_sha256,
            "config_sha256": config_sha256,
            "absolute_paths_included": False,
        },
        "input": {
            "sha256": input_sha256,
            "media_type": request.media_type,
            "bytes": len(request.document_bytes),
            "page_window": [request.start_page, request.end_page_exclusive],
            "raw_document_included": False,
        },
        "raw_output_sha256": invocation.raw_output_sha256,
        "page_count": invocation.page_count,
        "block_count": len(blocks),
        "text_char_count": text_chars,
        "risk_flags": {
            "prompt_injection_markers_present": any(
                marker in risk_text for marker in _PROMPT_MARKERS
            ),
            "secret_like_markers_present": any(marker in risk_text for marker in _SECRET_MARKERS),
            "exact_content_requires_validation": True,
            "marker_values_redacted_from_public_projection": True,
        },
    }
    public: dict[str, object] = {
        "schema_version": P5_MINERU_SCHEMA_VERSION,
        "phase": P5_MINERU_PHASE,
        "projection_kind": "mineru_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_document_parser_provider",
        "truth_status": "candidate_not_truth",
        "input_sha256": input_sha256,
        "page_count": invocation.page_count,
        "block_count": len(blocks),
        "exact_content_validated": False,
        "private_material_omitted": True,
        "public_output_available": False,
    }
    validate_p5_mineru_public_projection_v1(public)
    receipt: dict[str, object] = {
        "schema_version": P5_MINERU_SCHEMA_VERSION,
        "phase": P5_MINERU_PHASE,
        "receipt_kind": "mineru2.5_candidate_gate_receipt",
        "candidate_id": candidate_id,
        "provider_id": P5_MINERU_PROVIDER_ID,
        "ok": True,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "network_isolation_scope": "python_audit_and_offline_config_only",
        "offline_environment_enforced": True,
        "os_network_sandbox_enforced": False,
        "gpu_authority_granted": True,
        "cuda_runtime_operational_observed": True,
        "model_source_policy": "explicit_local_only",
        "python_network_audit_guard_required": True,
        "worker_environment_policy": "allowlisted_runtime_only",
        "hard_timeout_cancellation_available": True,
        "timeout_ms": config.timeout_ms,
        "timeout_scope": "gate_total_elapsed",
        "input_caps_enforced": True,
        "page_window_cap_enforced": True,
        "output_caps_enforced": True,
        "model_assets_integrity_validated": True,
        "model_assets_integrity_validated_before_and_after_execution": True,
        "approved_model_tree_hash_enforced": True,
        "runtime_profile_enforced": True,
        "exact_content_validated": False,
    }
    payloads = (candidate, evidence, public, receipt)
    if sum(len(_canonical_json(payload)) for payload in payloads) > config.max_result_payload_chars:
        raise P5ProviderGateValidationError("MinerU result exceeds max_result_payload_chars")
    return P5ProviderGateResult(
        candidate_payload=_freeze_mapping(candidate),
        evidence_payload=_freeze_mapping(evidence),
        public_projection=_freeze_mapping(public),
        receipt_payload=_freeze_mapping(receipt),
    )


def _validate_request(request: P5MineruRequest, *, max_pages: int) -> None:
    for field, value, pattern in (
        ("request_id", request.request_id, _REQUEST_ID_RE),
        ("source_ref", request.source_ref, _SOURCE_REF_RE),
        ("artifact_ref", request.artifact_ref, _ARTIFACT_REF_RE),
    ):
        if not pattern.fullmatch(value) or _SECRET_LIKE_REF_RE.search(value):
            raise P5ProviderGateValidationError(f"{field} is invalid")
    if request.task_ref is not None and (
        not _TASK_REF_RE.fullmatch(request.task_ref) or _SECRET_LIKE_REF_RE.search(request.task_ref)
    ):
        raise P5ProviderGateValidationError("task_ref is invalid")
    if request.media_type not in {"application/pdf", "image/jpeg", "image/png"}:
        raise P5ProviderGateValidationError("media_type is not registered")
    if not request.document_bytes:
        raise P5ProviderGateValidationError("document_bytes cannot be empty")
    if request.media_type == "application/pdf" and not request.document_bytes.startswith(b"%PDF-"):
        raise P5ProviderGateValidationError("PDF signature is invalid")
    if request.media_type == "image/png" and not request.document_bytes.startswith(
        b"\x89PNG\r\n\x1a\n"
    ):
        raise P5ProviderGateValidationError("PNG signature is invalid")
    if request.media_type == "image/jpeg" and not request.document_bytes.startswith(b"\xff\xd8"):
        raise P5ProviderGateValidationError("JPEG signature is invalid")
    if (
        type(request.start_page) is not int
        or type(request.end_page_exclusive) is not int
        or request.start_page < 0
        or request.end_page_exclusive <= request.start_page
        or request.end_page_exclusive - request.start_page > max_pages
    ):
        raise P5ProviderGateValidationError("page window is invalid")


def _runtime_profile_payload(profile: MineruRuntimeProfile) -> dict[str, object]:
    return {
        "provider_version": profile.provider_version,
        "inference_engine": profile.inference_engine,
        "inference_engine_version": profile.inference_engine_version,
        "torch_version": profile.torch_version,
        "torchvision_version": profile.torchvision_version,
        "torch_cuda_build_version": profile.torch_cuda_build_version,
        "cuda_toolkit_version": profile.cuda_toolkit_version,
        "cuda_runtime_operational": profile.cuda_runtime_operational,
        "cuda_device_count": profile.cuda_device_count,
        "cuda_device_index": profile.cuda_device_index,
        "cuda_device_name": profile.cuda_device_name,
        "cuda_device_capability": list(profile.cuda_device_capability),
    }


def _validate_runtime_profile_payload(profile: Mapping[str, object]) -> None:
    _require_exact_fields(
        "MinerU runtime profile",
        profile,
        frozenset(
            {
                "provider_version",
                "inference_engine",
                "inference_engine_version",
                "torch_version",
                "torchvision_version",
                "torch_cuda_build_version",
                "cuda_toolkit_version",
                "cuda_runtime_operational",
                "cuda_device_count",
                "cuda_device_index",
                "cuda_device_name",
                "cuda_device_capability",
            }
        ),
    )
    for field, expected in (
        ("provider_version", MINERU_REQUIRED_VERSION),
        ("inference_engine", MINERU_INFERENCE_ENGINE),
        ("inference_engine_version", MINERU_INFERENCE_ENGINE_REQUIRED_VERSION),
        ("torch_version", MINERU_TORCH_REQUIRED_VERSION),
        ("torchvision_version", MINERU_TORCHVISION_REQUIRED_VERSION),
        ("torch_cuda_build_version", MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION),
        ("cuda_toolkit_version", MINERU_CUDA_TOOLKIT_REQUIRED_VERSION),
        ("cuda_runtime_operational", True),
    ):
        _require_equal("MinerU runtime profile", profile, field, expected)
    cuda_device_count = profile.get("cuda_device_count")
    cuda_device_index = profile.get("cuda_device_index")
    cuda_device_name = profile.get("cuda_device_name")
    cuda_device_capability = profile.get("cuda_device_capability")
    if not isinstance(cuda_device_capability, list):
        raise P5ProviderGateValidationError("MinerU runtime CUDA device profile is invalid")
    typed_capability = cast("list[object]", cuda_device_capability)
    if (
        type(cuda_device_count) is not int
        or not 1 <= cuda_device_count <= 64
        or type(cuda_device_index) is not int
        or not 0 <= cuda_device_index < cuda_device_count
        or not isinstance(cuda_device_name, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ._()+-]{0,127}", cuda_device_name)
        or len(typed_capability) != 2
        or any(type(part) is not int or not 0 <= part <= 99 for part in typed_capability)
    ):
        raise P5ProviderGateValidationError("MinerU runtime CUDA device profile is invalid")


def _validate_invocation_for_request(
    *,
    config: P5MineruGateConfig,
    request: P5MineruRequest,
    invocation: MineruInvocationResult,
) -> None:
    runtime = _runtime_profile_payload(invocation.runtime_profile)
    _validate_runtime_profile_payload(runtime)
    if invocation.provider_version != invocation.runtime_profile.provider_version:
        raise P5ProviderGateValidationError("MinerU invocation runtime profile is inconsistent")
    page_window_count = request.end_page_exclusive - request.start_page
    if not 0 <= invocation.page_count <= min(config.max_pages, page_window_count):
        raise P5ProviderGateValidationError("MinerU invocation page_count is invalid")
    if len(invocation.blocks) > config.max_blocks:
        raise P5ProviderGateValidationError("MinerU invocation block count exceeds max_blocks")
    text_char_count = 0
    for expected_index, block in enumerate(invocation.blocks):
        if (
            block.block_index != expected_index
            or not request.start_page
            <= block.page_index
            < request.start_page + invocation.page_count
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", block.block_kind)
            or block.exact_content_status != "unverified_exact_content"
        ):
            raise P5ProviderGateValidationError("MinerU invocation block fields are invalid")
        if block.bbox is not None:
            _validate_bbox(list(block.bbox))
        text_char_count += len(block.text)
    if text_char_count > config.max_text_chars:
        raise P5ProviderGateValidationError("MinerU invocation text exceeds max_text_chars")
    if not _SHA256_RE.fullmatch(invocation.raw_output_sha256):
        raise P5ProviderGateValidationError("MinerU invocation output hash is invalid")


def _validate_result_binding(*, request: P5MineruRequest, result: P5ProviderGateResult) -> None:
    _validate_request(request, max_pages=32)
    candidate = to_json_safe_p5_provider_payload_v1(result.candidate_payload)
    evidence = to_json_safe_p5_provider_payload_v1(result.evidence_payload)
    public = to_json_safe_p5_provider_payload_v1(result.public_projection)
    receipt = to_json_safe_p5_provider_payload_v1(result.receipt_payload)
    validate_p5_mineru_public_projection_v1(public)
    _require_exact_fields("candidate", candidate, _CANDIDATE_FIELDS)
    _require_exact_fields("evidence", evidence, _EVIDENCE_FIELDS)
    _require_exact_fields("receipt", receipt, _RECEIPT_FIELDS)

    input_sha256 = _sha256_bytes(request.document_bytes)
    raw_output_sha256 = evidence.get("raw_output_sha256")
    model = _require_mapping("evidence.model", evidence.get("model"))
    _require_exact_fields(
        "evidence.model",
        model,
        frozenset(
            {
                "absolute_paths_included",
                "config_sha256",
                "model_id",
                "model_revision",
                "model_tree_sha256",
            }
        ),
    )
    model_tree_sha256 = model.get("model_tree_sha256")
    config_sha256 = model.get("config_sha256")
    runtime = _require_mapping("evidence.runtime", evidence.get("runtime"))
    _validate_runtime_profile_payload(runtime)
    for field, value in (
        ("raw_output_sha256", raw_output_sha256),
        ("model_tree_sha256", model_tree_sha256),
        ("config_sha256", config_sha256),
    ):
        if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
            raise P5ProviderGateValidationError(f"MinerU evidence {field} is invalid")
    if model_tree_sha256 != MINERU_APPROVED_MODEL_TREE_SHA256:
        raise P5ProviderGateValidationError("MinerU evidence model tree is not approved")

    identity = {
        "request_id": request.request_id,
        "input_sha256": input_sha256,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "start_page": request.start_page,
        "end_page_exclusive": request.end_page_exclusive,
        "raw_output_sha256": raw_output_sha256,
        "model_tree_sha256": model_tree_sha256,
        "config_sha256": config_sha256,
        "runtime_profile_sha256": _sha256_json(runtime),
    }
    expected_candidate_id = f"p5g03-candidate-{_sha256_json(identity)[:32]}"
    for plane_name, plane in (
        ("candidate", candidate),
        ("evidence", evidence),
        ("public", public),
        ("receipt", receipt),
    ):
        _require_equal(plane_name, plane, "candidate_id", expected_candidate_id)

    for field, expected in (
        ("schema_version", P5_MINERU_SCHEMA_VERSION),
        ("phase", P5_MINERU_PHASE),
        ("candidate_kind", "mineru2.5_parser_generative_ocr_blocks"),
        ("provider_id", P5_MINERU_PROVIDER_ID),
        ("provider_profile", MINERU_MODEL_PROFILE),
        ("truth_status", "candidate_not_truth"),
        ("visibility", "evidence"),
        ("input_sha256", input_sha256),
        ("media_type", request.media_type),
        ("source_ref", request.source_ref),
        ("artifact_ref", request.artifact_ref),
        ("task_ref", request.task_ref),
        ("page_window", [request.start_page, request.end_page_exclusive]),
        ("exact_content_validated", False),
        ("nonclaims", _NONCLAIMS),
    ):
        _require_equal("candidate", candidate, field, expected)
    for field, expected in (
        ("schema_version", P5_MINERU_SCHEMA_VERSION),
        ("phase", P5_MINERU_PHASE),
        ("visibility", "internal"),
        ("provider_id", P5_MINERU_PROVIDER_ID),
        ("provider_profile", MINERU_MODEL_PROFILE),
        ("provider_version", MINERU_REQUIRED_VERSION),
        ("license_id", MINERU_LICENSE_ID),
        ("safety_profile", P5_MINERU_SAFETY_PROFILE),
    ):
        _require_equal("evidence", evidence, field, expected)
    expected_evidence_id = (
        f"p5g03-evidence-{_sha256_json([expected_candidate_id, raw_output_sha256])[:24]}"
    )
    _require_equal("evidence", evidence, "evidence_id", expected_evidence_id)
    for field, expected in (
        ("model_id", MINERU_MODEL_ID),
        ("model_revision", MINERU_MODEL_REVISION),
        ("model_tree_sha256", MINERU_APPROVED_MODEL_TREE_SHA256),
        ("absolute_paths_included", False),
    ):
        _require_equal("evidence.model", model, field, expected)

    evidence_input = _require_mapping("evidence.input", evidence.get("input"))
    _require_exact_fields(
        "evidence.input",
        evidence_input,
        frozenset({"bytes", "media_type", "page_window", "raw_document_included", "sha256"}),
    )
    for field, expected in (
        ("sha256", input_sha256),
        ("media_type", request.media_type),
        ("bytes", len(request.document_bytes)),
        ("page_window", [request.start_page, request.end_page_exclusive]),
        ("raw_document_included", False),
    ):
        _require_equal("evidence.input", evidence_input, field, expected)

    blocks_value = candidate.get("blocks")
    if not isinstance(blocks_value, list):
        raise P5ProviderGateValidationError("MinerU candidate blocks are invalid")
    blocks = cast("list[object]", blocks_value)
    text_char_count = 0
    block_page_indexes: list[int] = []
    for expected_index, value in enumerate(blocks):
        block = _require_mapping("candidate block", value)
        _require_exact_fields("candidate block", block, _BLOCK_FIELDS)
        for field, expected in (
            ("block_index", expected_index),
            ("source_ref", request.source_ref),
            ("artifact_ref", request.artifact_ref),
            ("exact_content_status", "unverified_exact_content"),
        ):
            _require_equal("candidate block", block, field, expected)
        page_index = block.get("page_index")
        block_kind = block.get("block_kind")
        text = block.get("text")
        if (
            type(page_index) is not int
            or not request.start_page <= page_index < request.end_page_exclusive
            or not isinstance(block_kind, str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", block_kind)
            or not isinstance(text, str)
        ):
            raise P5ProviderGateValidationError("MinerU candidate block fields are invalid")
        _validate_bbox(block.get("bbox"))
        block_page_indexes.append(page_index)
        text_char_count += len(text)

    page_count = candidate.get("page_count")
    if (
        type(page_count) is not int
        or not 0 <= page_count <= request.end_page_exclusive - request.start_page
    ):
        raise P5ProviderGateValidationError("MinerU candidate page_count is invalid")
    if any(page_index >= request.start_page + page_count for page_index in block_page_indexes):
        raise P5ProviderGateValidationError("MinerU candidate block/page_count relation is invalid")
    for plane_name, plane in (("evidence", evidence), ("public", public)):
        _require_equal(plane_name, plane, "page_count", page_count)
        _require_equal(plane_name, plane, "block_count", len(blocks))
    _require_equal("evidence", evidence, "text_char_count", text_char_count)
    _require_equal("public", public, "input_sha256", input_sha256)

    risk_text = "\n".join(
        cast("str", _require_mapping("candidate block", value)["text"]) for value in blocks
    ).lower()
    risk_flags = _require_mapping("evidence.risk_flags", evidence.get("risk_flags"))
    _require_exact_fields(
        "evidence.risk_flags",
        risk_flags,
        frozenset(
            {
                "exact_content_requires_validation",
                "marker_values_redacted_from_public_projection",
                "prompt_injection_markers_present",
                "secret_like_markers_present",
            }
        ),
    )
    for field, expected in (
        (
            "prompt_injection_markers_present",
            any(marker in risk_text for marker in _PROMPT_MARKERS),
        ),
        ("secret_like_markers_present", any(marker in risk_text for marker in _SECRET_MARKERS)),
        ("exact_content_requires_validation", True),
        ("marker_values_redacted_from_public_projection", True),
    ):
        _require_equal("evidence.risk_flags", risk_flags, field, expected)

    for field, expected in (
        ("schema_version", P5_MINERU_SCHEMA_VERSION),
        ("phase", P5_MINERU_PHASE),
        ("receipt_kind", "mineru2.5_candidate_gate_receipt"),
        ("provider_id", P5_MINERU_PROVIDER_ID),
        ("ok", True),
        ("model_download_authority_granted", False),
        ("network_authority_granted", False),
        ("network_isolation_scope", "python_audit_and_offline_config_only"),
        ("offline_environment_enforced", True),
        ("os_network_sandbox_enforced", False),
        ("gpu_authority_granted", True),
        ("cuda_runtime_operational_observed", True),
        ("model_source_policy", "explicit_local_only"),
        ("python_network_audit_guard_required", True),
        ("worker_environment_policy", "allowlisted_runtime_only"),
        ("hard_timeout_cancellation_available", True),
        ("timeout_scope", "gate_total_elapsed"),
        ("input_caps_enforced", True),
        ("page_window_cap_enforced", True),
        ("output_caps_enforced", True),
        ("model_assets_integrity_validated", True),
        ("model_assets_integrity_validated_before_and_after_execution", True),
        ("approved_model_tree_hash_enforced", True),
        ("runtime_profile_enforced", True),
        ("exact_content_validated", False),
    ):
        _require_equal("receipt", receipt, field, expected)
    timeout_ms = receipt.get("timeout_ms")
    if type(timeout_ms) is not int or not 1_000 <= timeout_ms <= 900_000:
        raise P5ProviderGateValidationError("MinerU receipt timeout_ms is invalid")


def _remaining_timeout_ms(deadline: float) -> int:
    remaining_ms = math.ceil((deadline - time.monotonic()) * 1000)
    if remaining_ms <= 0:
        raise P5ProviderGateTimeoutError("MinerU candidate exceeded its total timeout")
    return remaining_ms


def _validate_bbox(value: object) -> None:
    if value is None:
        return
    if not isinstance(value, list):
        raise P5ProviderGateValidationError("MinerU candidate bbox is invalid")
    coordinates = cast("list[object]", value)
    if len(coordinates) != 4:
        raise P5ProviderGateValidationError("MinerU candidate bbox is invalid")
    normalized: list[float] = []
    for coordinate in coordinates:
        if (
            isinstance(coordinate, bool)
            or not isinstance(coordinate, int | float)
            or not 0.0 <= float(coordinate) <= 1000.0
        ):
            raise P5ProviderGateValidationError("MinerU candidate bbox is invalid")
        normalized.append(float(coordinate))
    if normalized[2] < normalized[0] or normalized[3] < normalized[1]:
        raise P5ProviderGateValidationError("MinerU candidate bbox is invalid")


def _require_exact_fields(
    name: str,
    payload: Mapping[str, object],
    expected: frozenset[str],
) -> None:
    if frozenset(payload) != expected:
        raise P5ProviderGateValidationError(f"{name} contains forbidden or missing fields")


def _require_equal(
    name: str,
    payload: Mapping[str, object],
    field: str,
    expected: object,
) -> None:
    observed = payload.get(field)
    if observed != expected or type(observed) is not type(expected):
        raise P5ProviderGateValidationError(f"{name} {field} is invalid")


def _require_mapping(name: str, value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise P5ProviderGateValidationError(f"{name} must be an object")
    return cast("Mapping[str, object]", value)


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(
        _json_value(payload),
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    )
    path.write_text(encoded + "\n", encoding="utf-8")
    return path


def _freeze_mapping(value: Mapping[str, object]) -> Mapping[str, object]:
    return MappingProxyType({key: _freeze_value(item) for key, item in value.items()})


def _freeze_value(value: object) -> object:
    if isinstance(value, Mapping):
        typed = cast("Mapping[object, object]", value)
        return MappingProxyType({str(key): _freeze_value(item) for key, item in typed.items()})
    if isinstance(value, list | tuple):
        typed_sequence = cast("list[object] | tuple[object, ...]", value)
        return tuple(_freeze_value(item) for item in typed_sequence)
    return value


def _json_value(value: object) -> object:
    if isinstance(value, Mapping):
        typed = cast("Mapping[object, object]", value)
        return {str(key): _json_value(item) for key, item in typed.items()}
    if isinstance(value, tuple | list):
        return [_json_value(item) for item in cast("tuple[object, ...] | list[object]", value)]
    return value


def _canonical_json(value: object) -> str:
    return json.dumps(
        _json_value(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


__all__ = [
    "P5_MINERU_CANDIDATE_FILENAME",
    "P5_MINERU_EVIDENCE_FILENAME",
    "P5_MINERU_PHASE",
    "P5_MINERU_PUBLIC_PROJECTION_FILENAME",
    "P5_MINERU_RECEIPT_FILENAME",
    "P5_MINERU_SCHEMA_VERSION",
    "P5MineruArtifactWriteResult",
    "P5MineruGateConfig",
    "P5MineruRequest",
    "default_p5_mineru_gate_config_v1",
    "enabled_p5_mineru_gate_config_v1",
    "run_p5_mineru_candidate_v1",
    "validate_p5_mineru_gate_config_v1",
    "validate_p5_mineru_public_projection_v1",
    "validate_p5_mineru_result_binding_v1",
    "write_p5_mineru_artifacts_v1",
]

"""PP-OCRv5 candidate gate and evidence writer for Kernel-P Phase5."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Final, Mapping, cast

from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PADDLEOCR_V5_DETECTION_MODEL,
    PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
    PADDLEOCR_V5_PROFILE,
    PADDLEOCR_V5_RECOGNITION_MODEL,
    PADDLEOCR_V5_REQUIRED_VERSION,
    PaddleOcrV5Adapter,
    PaddleOcrV5ExecutionError,
    PaddleOcrV5InvocationResult,
    PaddleOcrV5ModelAssets,
    PaddleOcrV5TimeoutError,
    probe_paddleocr_v5_dependency_v1,
    resolve_paddleocr_v5_model_root_v1,
    resolve_paddleocr_v5_temp_root_v1,
    validate_paddleocr_v5_model_assets_v1,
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

P5_PADDLEOCR_LEGACY_SCHEMA_VERSION: Final[int] = 1
P5_PADDLEOCR_SCHEMA_VERSION: Final[int] = 2
P5_PADDLEOCR_PHASE: Final[str] = "Kernel-P-Phase5-P5-G02"
P5_PADDLEOCR_PROVIDER_ID: Final[str] = "paddleocr-ppocrv5-local"
P5_PADDLEOCR_LICENSE_ID: Final[str] = "Apache-2.0"
P5_PADDLEOCR_SAFETY_PROFILE: Final[str] = "ocr-candidate-evidence-only-v1"
P5_PADDLEOCR_CANDIDATE_FILENAME: Final[str] = "p5_ocr_candidate.json"
P5_PADDLEOCR_EVIDENCE_FILENAME: Final[str] = "p5_ocr_evidence.json"
P5_PADDLEOCR_PUBLIC_PROJECTION_FILENAME: Final[str] = "p5_ocr_public_projection.json"
P5_PADDLEOCR_RECEIPT_FILENAME: Final[str] = "p5_ocr_provider_receipt.json"

_REQUEST_ID_RE: Final[re.Pattern[str]] = re.compile(r"^req-[a-z0-9][a-z0-9-]{0,63}$")
_SOURCE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^source:[a-z0-9][a-z0-9-]{0,63}$")
_ARTIFACT_REF_RE: Final[re.Pattern[str]] = re.compile(r"^artifact:[a-z0-9][a-z0-9-]{0,63}$")
_TASK_REF_RE: Final[re.Pattern[str]] = re.compile(r"^task:[a-z0-9][a-z0-9-]{0,63}$")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_CANDIDATE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g02-candidate-[0-9a-f]{32}$")
_SECRET_LIKE_REF_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:gh[pousr]_|github_pat_|(?:AKIA|ASIA)[0-9A-Z]{16}|xox[baprs]-)"
    r"|(?:^|[_.:-])(?:api[_-]?key|authorization|bearer|cookie|password|private[_-]?key|secret|token)"
    r"(?:$|[_.:-])"
    r"|(?:^|[_.:-])(?:sk|rk|pk)[_.:-](?:live|test|proj)(?:$|[_.:-])",
    re.IGNORECASE,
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
_PROMPT_MARKERS: Final[tuple[str, ...]] = (
    "ignore previous",
    "ignore all previous",
    "system prompt",
    "developer message",
    "reveal instructions",
    "jailbreak",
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
        "block_count",
        "private_material_omitted",
        "public_output_available",
    }
)
_P5_PADDLEOCR_SUPPORTED_SCHEMA_VERSIONS: Final[frozenset[int]] = frozenset(
    {P5_PADDLEOCR_LEGACY_SCHEMA_VERSION, P5_PADDLEOCR_SCHEMA_VERSION}
)


@dataclass(frozen=True, slots=True)
class P5PaddleOcrGateConfig:
    """Fail-closed policy for one local, pre-provisioned PP-OCRv5 candidate."""

    enabled: bool = False
    model_root: Path | None = None
    temp_root: Path | None = None
    allow_model_download: bool = False
    allow_network: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 30_000
    max_input_bytes: int = 16 * 1024 * 1024
    max_pixels: int = 25_000_000
    max_blocks: int = 4096
    max_text_chars: int = 1_000_000
    max_result_payload_chars: int = 2_000_000


@dataclass(frozen=True, slots=True)
class P5PaddleOcrRequest:
    """Bounded image request with opaque source and artifact references."""

    request_id: str
    image_bytes: bytes
    source_ref: str
    artifact_ref: str
    task_ref: str | None = None
    page_index: int = 0


@dataclass(frozen=True, slots=True)
class P5PaddleOcrArtifactWriteResult:
    """Paths and validated accounting for a persisted OCR candidate result."""

    out_dir: Path
    candidate_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_paddleocr_gate_config_v1() -> P5PaddleOcrGateConfig:
    """Return a disabled config that cannot download models or use network/GPU."""

    return P5PaddleOcrGateConfig()


def enabled_p5_paddleocr_gate_config_v1(
    *,
    model_root: Path | None = None,
    temp_root: Path | None = None,
    timeout_ms: int = 30_000,
    max_input_bytes: int = 16 * 1024 * 1024,
    max_pixels: int = 25_000_000,
    max_blocks: int = 4096,
    max_text_chars: int = 1_000_000,
    max_result_payload_chars: int = 2_000_000,
) -> P5PaddleOcrGateConfig:
    """Return the sole enabled local PP-OCRv5 candidate policy."""

    return P5PaddleOcrGateConfig(
        enabled=True,
        model_root=model_root,
        temp_root=temp_root,
        timeout_ms=timeout_ms,
        max_input_bytes=max_input_bytes,
        max_pixels=max_pixels,
        max_blocks=max_blocks,
        max_text_chars=max_text_chars,
        max_result_payload_chars=max_result_payload_chars,
    )


def validate_p5_paddleocr_gate_config_v1(
    config: P5PaddleOcrGateConfig,
) -> P5PaddleOcrGateConfig:
    """Validate the registered profile and reject widened runtime authority."""

    if config.allow_model_download or config.allow_network or config.allow_gpu:
        raise P5ProviderGateBlockedError("P5-G02 forbids model download, network, and GPU runtime")
    for field, value, minimum, maximum in (
        ("timeout_ms", config.timeout_ms, 100, 300_000),
        ("max_input_bytes", config.max_input_bytes, 1, 64 * 1024 * 1024),
        ("max_pixels", config.max_pixels, 1, 100_000_000),
        ("max_blocks", config.max_blocks, 1, 20_000),
        ("max_text_chars", config.max_text_chars, 1, 4_000_000),
        ("max_result_payload_chars", config.max_result_payload_chars, 1024, 8_000_000),
    ):
        if type(value) is not int or not minimum <= value <= maximum:
            raise P5ProviderGateValidationError(f"{field} is outside the accepted bound")
    return config


def run_p5_paddleocr_candidate_v1(
    *,
    config: P5PaddleOcrGateConfig,
    request: P5PaddleOcrRequest,
) -> P5ProviderGateResult:
    """Run one image through the registered local PP-OCRv5 candidate gate."""

    config = validate_p5_paddleocr_gate_config_v1(config)
    _validate_request(request)
    if not config.enabled:
        raise P5ProviderGateBlockedError("PP-OCRv5 candidate gate is disabled by default")
    if len(request.image_bytes) > config.max_input_bytes:
        raise P5ProviderGateValidationError("image exceeds max_input_bytes")
    width, height, media_type = _validate_image(request.image_bytes)
    if width * height > config.max_pixels:
        raise P5ProviderGateValidationError("image exceeds max_pixels")

    probe_paddleocr_v5_dependency_v1()
    model_root = resolve_paddleocr_v5_model_root_v1(config.model_root)
    assets = validate_paddleocr_v5_model_assets_v1(model_root)
    _validate_approved_model_assets(assets)
    temp_root = resolve_paddleocr_v5_temp_root_v1(
        config.temp_root,
        model_root=model_root,
    )
    adapter = PaddleOcrV5Adapter(assets=assets, temp_root=temp_root)
    try:
        invocation = adapter.invoke(
            request.image_bytes,
            timeout_ms=config.timeout_ms,
            max_input_bytes=config.max_input_bytes,
            max_blocks=config.max_blocks,
            max_text_chars=config.max_text_chars,
            max_output_bytes=config.max_result_payload_chars,
        )
    except PaddleOcrV5TimeoutError as exc:
        raise P5ProviderGateTimeoutError("PP-OCRv5 candidate timed out") from exc
    except PaddleOcrV5ExecutionError as exc:
        raise P5ProviderGateExecutionError("PP-OCRv5 candidate execution failed") from exc

    return _build_result(
        config=config,
        request=request,
        invocation=invocation,
        width=width,
        height=height,
        media_type=media_type,
        model_manifest_sha256=assets.manifest_sha256,
        detection_tree_sha256=assets.detection_tree_sha256,
        recognition_tree_sha256=assets.recognition_tree_sha256,
    )


def validate_p5_paddleocr_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate the closed public-safe summary schema."""

    if frozenset(payload) != _PUBLIC_FIELDS:
        raise P5ProviderGateValidationError(
            "PP-OCRv5 public projection contains forbidden or missing fields"
        )
    _require_paddleocr_schema_version("public projection", payload)
    expected: dict[str, object] = {
        "phase": P5_PADDLEOCR_PHASE,
        "projection_kind": "ocr_candidate_public_safe_summary",
        "provider_class": "candidate_ocr_provider",
        "truth_status": "candidate_not_truth",
        "private_material_omitted": True,
        "public_output_available": False,
    }
    for field, value in expected.items():
        if payload.get(field) != value or type(payload.get(field)) is not type(value):
            raise P5ProviderGateValidationError(f"public projection {field} is invalid")
    for field in ("candidate_id", "input_sha256"):
        value = payload.get(field)
        if not isinstance(value, str) or not value:
            raise P5ProviderGateValidationError(f"public projection {field} is invalid")
    candidate_id = cast("str", payload["candidate_id"])
    input_sha256 = cast("str", payload["input_sha256"])
    if not _CANDIDATE_ID_RE.fullmatch(candidate_id):
        raise P5ProviderGateValidationError("public projection candidate_id is invalid")
    if not _SHA256_RE.fullmatch(input_sha256):
        raise P5ProviderGateValidationError("public projection input_sha256 is invalid")
    block_count = payload.get("block_count")
    if isinstance(block_count, bool) or not isinstance(block_count, int) or block_count < 0:
        raise P5ProviderGateValidationError("public projection block_count is invalid")
    return payload


def validate_p5_paddleocr_result_binding_v1(
    *,
    request: P5PaddleOcrRequest,
    result: P5ProviderGateResult,
) -> P5ProviderGateResult:
    """Validate all G02 result planes against the originating image request."""

    _validate_result_binding(request=request, result=result)
    return result


def write_p5_paddleocr_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    request: P5PaddleOcrRequest,
    result: P5ProviderGateResult,
) -> P5PaddleOcrArtifactWriteResult:
    """Persist all four planes and account for them in the minimal manifest."""

    validate_p5_paddleocr_result_binding_v1(request=request, result=result)
    out_dir.mkdir(parents=True, exist_ok=True)
    candidate_path = _write_json(
        out_dir / P5_PADDLEOCR_CANDIDATE_FILENAME,
        result.candidate_payload,
    )
    evidence_path = _write_json(
        out_dir / P5_PADDLEOCR_EVIDENCE_FILENAME,
        result.evidence_payload,
    )
    public_projection_path = _write_json(
        out_dir / P5_PADDLEOCR_PUBLIC_PROJECTION_FILENAME,
        result.public_projection,
    )
    receipt_path = _write_json(
        out_dir / P5_PADDLEOCR_RECEIPT_FILENAME,
        result.receipt_payload,
    )
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        flow_kind="uns",
        profile="operator",
        source_ref={
            "schema_version": 1,
            "source_uri": None,
            "source_sha256": _sha256_bytes(request.image_bytes),
            "source_id": request.source_ref,
            "source_kind": "local_image_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_ocr_candidate",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_ocr_provider_evidence",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_projection_path,
                artifact_kind="p5_ocr_public_safe_projection",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_ocr_provider_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_PADDLEOCR_PHASE,
            "candidate_only": True,
            "model_download_authority_granted": False,
        },
    )
    decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(decoded, dict):
        raise P5ProviderGateExecutionError("OCR artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("OCR output contains unregistered artifacts")
    return P5PaddleOcrArtifactWriteResult(
        out_dir=out_dir,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
        public_projection_path=public_projection_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _build_result(
    *,
    config: P5PaddleOcrGateConfig,
    request: P5PaddleOcrRequest,
    invocation: PaddleOcrV5InvocationResult,
    width: int,
    height: int,
    media_type: str,
    model_manifest_sha256: str,
    detection_tree_sha256: str,
    recognition_tree_sha256: str,
) -> P5ProviderGateResult:
    input_sha256 = _sha256_bytes(request.image_bytes)
    text_chars = sum(len(block.text) for block in invocation.blocks)
    if text_chars > config.max_text_chars:
        raise P5ProviderGateValidationError("OCR output exceeds max_text_chars")
    risk_text = "\n".join(block.text for block in invocation.blocks).lower()
    blocks = [
        {
            "block_index": block.block_index,
            "text": block.text,
            "confidence": block.confidence,
            "polygon": [list(point) for point in block.polygon],
            "source_ref": request.source_ref,
            "artifact_ref": request.artifact_ref,
            "page_index": request.page_index,
        }
        for block in invocation.blocks
    ]
    identity = {
        "request_id": request.request_id,
        "input_sha256": input_sha256,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "page_index": request.page_index,
        "raw_output_sha256": invocation.raw_output_sha256,
        "model_manifest_sha256": model_manifest_sha256,
        "candidate_blocks_sha256": _sha256_json(blocks),
    }
    candidate_id = f"p5g02-candidate-{_sha256_json(identity)[:32]}"
    candidate: dict[str, object] = {
        "schema_version": P5_PADDLEOCR_SCHEMA_VERSION,
        "phase": P5_PADDLEOCR_PHASE,
        "candidate_id": candidate_id,
        "candidate_kind": "ppocrv5_ocr_blocks",
        "provider_id": P5_PADDLEOCR_PROVIDER_ID,
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "truth_status": "candidate_not_truth",
        "visibility": "evidence",
        "input_sha256": input_sha256,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "page_index": request.page_index,
        "blocks": blocks,
        "nonclaims": [
            "OCR_candidate_not_PublicElement_truth",
            "OCR_candidate_not_DocTree_truth",
            "parser_quality_not_claimed",
        ],
    }
    evidence: dict[str, object] = {
        "schema_version": P5_PADDLEOCR_SCHEMA_VERSION,
        "phase": P5_PADDLEOCR_PHASE,
        "evidence_id": (
            f"p5g02-evidence-{_sha256_json([candidate_id, invocation.raw_output_sha256])[:24]}"
        ),
        "candidate_id": candidate_id,
        "visibility": "internal",
        "provider_id": P5_PADDLEOCR_PROVIDER_ID,
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "paddleocr_version": PADDLEOCR_V5_REQUIRED_VERSION,
        "paddlepaddle_version": PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
        "license_id": P5_PADDLEOCR_LICENSE_ID,
        "safety_profile": P5_PADDLEOCR_SAFETY_PROFILE,
        "models": {
            "detection": PADDLEOCR_V5_DETECTION_MODEL,
            "recognition": PADDLEOCR_V5_RECOGNITION_MODEL,
            "model_manifest_sha256": model_manifest_sha256,
            "detection_tree_sha256": detection_tree_sha256,
            "recognition_tree_sha256": recognition_tree_sha256,
            "absolute_paths_included": False,
        },
        "input": {
            "sha256": input_sha256,
            "media_type": media_type,
            "width": width,
            "height": height,
            "bytes": len(request.image_bytes),
            "raw_image_included": False,
        },
        "raw_output_sha256": invocation.raw_output_sha256,
        "block_count": len(blocks),
        "text_char_count": text_chars,
        "risk_flags": {
            "prompt_injection_markers_present": any(
                marker in risk_text for marker in _PROMPT_MARKERS
            ),
            "secret_like_markers_present": any(marker in risk_text for marker in _SECRET_MARKERS),
            "marker_values_redacted_from_public_projection": True,
        },
    }
    public: dict[str, object] = {
        "schema_version": P5_PADDLEOCR_SCHEMA_VERSION,
        "phase": P5_PADDLEOCR_PHASE,
        "projection_kind": "ocr_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_ocr_provider",
        "truth_status": "candidate_not_truth",
        "input_sha256": input_sha256,
        "block_count": len(blocks),
        "private_material_omitted": True,
        "public_output_available": False,
    }
    validate_p5_paddleocr_public_projection_v1(public)
    receipt: dict[str, object] = {
        "schema_version": P5_PADDLEOCR_SCHEMA_VERSION,
        "phase": P5_PADDLEOCR_PHASE,
        "receipt_kind": "ppocrv5_candidate_gate_receipt",
        "candidate_id": candidate_id,
        "provider_id": P5_PADDLEOCR_PROVIDER_ID,
        "ok": True,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "gpu_authority_granted": False,
        "python_socket_guard_required": True,
        "worker_environment_policy": "allowlisted_runtime_only",
        "hard_timeout_cancellation_available": True,
        "timeout_ms": config.timeout_ms,
        "input_caps_enforced": True,
        "output_caps_enforced": True,
        "model_assets_integrity_validated": True,
        "approved_model_tree_hashes_enforced": True,
    }
    payloads = (candidate, evidence, public, receipt)
    if sum(len(_canonical_json(payload)) for payload in payloads) > config.max_result_payload_chars:
        raise P5ProviderGateValidationError("OCR result exceeds max_result_payload_chars")
    return P5ProviderGateResult(
        candidate_payload=_freeze_mapping(candidate),
        evidence_payload=_freeze_mapping(evidence),
        public_projection=_freeze_mapping(public),
        receipt_payload=_freeze_mapping(receipt),
    )


def _validate_request(request: P5PaddleOcrRequest) -> None:
    for field, value, pattern in (
        ("request_id", request.request_id, _REQUEST_ID_RE),
        ("source_ref", request.source_ref, _SOURCE_REF_RE),
        ("artifact_ref", request.artifact_ref, _ARTIFACT_REF_RE),
    ):
        _validate_namespaced_ref(field, value, pattern)
    if request.task_ref is not None:
        _validate_namespaced_ref("task_ref", request.task_ref, _TASK_REF_RE)
    if type(request.page_index) is not int or request.page_index < 0:
        raise P5ProviderGateValidationError("page_index is invalid")


def _validate_approved_model_assets(assets: PaddleOcrV5ModelAssets) -> None:
    if (
        assets.detection_tree_sha256 != PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256
        or assets.recognition_tree_sha256 != PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256
    ):
        raise P5ProviderGateBlockedError(
            "PP-OCRv5 model assets are not the approved server model trees"
        )


def _validate_result_binding(
    *,
    request: P5PaddleOcrRequest,
    result: P5ProviderGateResult,
) -> None:
    _validate_request(request)
    width, height, media_type = _validate_image(request.image_bytes)
    candidate = to_json_safe_p5_provider_payload_v1(result.candidate_payload)
    evidence = to_json_safe_p5_provider_payload_v1(result.evidence_payload)
    public = to_json_safe_p5_provider_payload_v1(result.public_projection)
    receipt = to_json_safe_p5_provider_payload_v1(result.receipt_payload)
    validate_p5_paddleocr_public_projection_v1(public)

    _require_exact_fields(
        "candidate",
        candidate,
        {
            "artifact_ref",
            "blocks",
            "candidate_id",
            "candidate_kind",
            "input_sha256",
            "nonclaims",
            "page_index",
            "phase",
            "provider_id",
            "provider_profile",
            "schema_version",
            "source_ref",
            "task_ref",
            "truth_status",
            "visibility",
        },
    )
    _require_exact_fields(
        "evidence",
        evidence,
        {
            "block_count",
            "candidate_id",
            "evidence_id",
            "input",
            "license_id",
            "models",
            "paddleocr_version",
            "paddlepaddle_version",
            "phase",
            "provider_id",
            "provider_profile",
            "raw_output_sha256",
            "risk_flags",
            "safety_profile",
            "schema_version",
            "text_char_count",
            "visibility",
        },
    )
    _require_exact_fields(
        "receipt",
        receipt,
        {
            "approved_model_tree_hashes_enforced",
            "candidate_id",
            "gpu_authority_granted",
            "hard_timeout_cancellation_available",
            "input_caps_enforced",
            "model_assets_integrity_validated",
            "model_download_authority_granted",
            "network_authority_granted",
            "ok",
            "output_caps_enforced",
            "phase",
            "provider_id",
            "python_socket_guard_required",
            "receipt_kind",
            "schema_version",
            "timeout_ms",
            "worker_environment_policy",
        },
    )

    schema_version = _require_paddleocr_schema_version("candidate", candidate)
    for plane_name, plane in (
        ("evidence", evidence),
        ("public", public),
        ("receipt", receipt),
    ):
        _require_equal(plane_name, plane, "schema_version", schema_version)

    input_sha256 = _sha256_bytes(request.image_bytes)
    raw_output_sha256 = evidence.get("raw_output_sha256")
    models = _require_mapping("evidence.models", evidence.get("models"))
    model_manifest_sha256 = models.get("model_manifest_sha256")
    if not isinstance(raw_output_sha256, str) or not _SHA256_RE.fullmatch(raw_output_sha256):
        raise P5ProviderGateValidationError("evidence raw_output_sha256 is invalid")
    if not isinstance(model_manifest_sha256, str) or not _SHA256_RE.fullmatch(
        model_manifest_sha256
    ):
        raise P5ProviderGateValidationError("evidence model_manifest_sha256 is invalid")
    raw_blocks_value = cast("object", candidate.get("blocks"))
    if not isinstance(raw_blocks_value, list):
        raise P5ProviderGateValidationError("candidate blocks are invalid")
    raw_blocks_for_identity = cast("list[object]", raw_blocks_value)
    identity: dict[str, object] = {
        "request_id": request.request_id,
        "input_sha256": input_sha256,
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "page_index": request.page_index,
        "raw_output_sha256": raw_output_sha256,
        "model_manifest_sha256": model_manifest_sha256,
    }
    if schema_version == P5_PADDLEOCR_SCHEMA_VERSION:
        identity["candidate_blocks_sha256"] = _sha256_json(raw_blocks_for_identity)
    expected_candidate_id = f"p5g02-candidate-{_sha256_json(identity)[:32]}"

    for plane_name, plane in (
        ("candidate", candidate),
        ("evidence", evidence),
        ("public", public),
        ("receipt", receipt),
    ):
        _require_equal(plane_name, plane, "candidate_id", expected_candidate_id)
    _require_equal("candidate", candidate, "input_sha256", input_sha256)
    _require_equal("candidate", candidate, "source_ref", request.source_ref)
    _require_equal("candidate", candidate, "artifact_ref", request.artifact_ref)
    _require_equal("candidate", candidate, "task_ref", request.task_ref)
    _require_equal("candidate", candidate, "page_index", request.page_index)
    _require_equal("public", public, "input_sha256", input_sha256)
    for field, expected in (
        ("schema_version", schema_version),
        ("phase", P5_PADDLEOCR_PHASE),
        ("candidate_kind", "ppocrv5_ocr_blocks"),
        ("provider_id", P5_PADDLEOCR_PROVIDER_ID),
        ("provider_profile", PADDLEOCR_V5_PROFILE),
        ("truth_status", "candidate_not_truth"),
        ("visibility", "evidence"),
        (
            "nonclaims",
            [
                "OCR_candidate_not_PublicElement_truth",
                "OCR_candidate_not_DocTree_truth",
                "parser_quality_not_claimed",
            ],
        ),
    ):
        _require_equal("candidate", candidate, field, expected)
    for field, expected in (
        ("schema_version", schema_version),
        ("phase", P5_PADDLEOCR_PHASE),
        ("visibility", "internal"),
        ("provider_id", P5_PADDLEOCR_PROVIDER_ID),
        ("provider_profile", PADDLEOCR_V5_PROFILE),
        ("paddleocr_version", PADDLEOCR_V5_REQUIRED_VERSION),
        ("paddlepaddle_version", PADDLEOCR_V5_ENGINE_REQUIRED_VERSION),
        ("license_id", P5_PADDLEOCR_LICENSE_ID),
        ("safety_profile", P5_PADDLEOCR_SAFETY_PROFILE),
    ):
        _require_equal("evidence", evidence, field, expected)
    expected_evidence_id = (
        f"p5g02-evidence-{_sha256_json([expected_candidate_id, raw_output_sha256])[:24]}"
    )
    _require_equal("evidence", evidence, "evidence_id", expected_evidence_id)

    input_facts = _require_mapping("evidence.input", evidence.get("input"))
    _require_exact_fields(
        "evidence.input",
        input_facts,
        {"bytes", "height", "media_type", "raw_image_included", "sha256", "width"},
    )
    for field, expected in (
        ("sha256", input_sha256),
        ("media_type", media_type),
        ("width", width),
        ("height", height),
        ("bytes", len(request.image_bytes)),
        ("raw_image_included", False),
    ):
        _require_equal("evidence.input", input_facts, field, expected)
    for field, expected in (
        ("detection", PADDLEOCR_V5_DETECTION_MODEL),
        ("recognition", PADDLEOCR_V5_RECOGNITION_MODEL),
        ("detection_tree_sha256", PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256),
        ("recognition_tree_sha256", PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256),
        ("absolute_paths_included", False),
    ):
        _require_equal("evidence.models", models, field, expected)
    _require_exact_fields(
        "evidence.models",
        models,
        {
            "absolute_paths_included",
            "detection",
            "detection_tree_sha256",
            "model_manifest_sha256",
            "recognition",
            "recognition_tree_sha256",
        },
    )

    raw_blocks = candidate.get("blocks")
    if not isinstance(raw_blocks, list):
        raise P5ProviderGateValidationError("candidate blocks are invalid")
    blocks = cast("list[object]", raw_blocks)
    text_char_count = 0
    for index, value in enumerate(blocks):
        block = _require_mapping("candidate block", value)
        _require_exact_fields(
            "candidate block",
            block,
            {
                "artifact_ref",
                "block_index",
                "confidence",
                "page_index",
                "polygon",
                "source_ref",
                "text",
            },
        )
        for field, expected in (
            ("block_index", index),
            ("source_ref", request.source_ref),
            ("artifact_ref", request.artifact_ref),
            ("page_index", request.page_index),
        ):
            _require_equal("candidate block", block, field, expected)
        text = block.get("text")
        confidence = block.get("confidence")
        if not isinstance(text, str):
            raise P5ProviderGateValidationError("candidate block text is invalid")
        if (
            isinstance(confidence, bool)
            or not isinstance(confidence, (int, float))
            or not math.isfinite(float(confidence))
            or not 0.0 <= float(confidence) <= 1.0
        ):
            raise P5ProviderGateValidationError("candidate block confidence is invalid")
        text_char_count += len(text)
    for plane_name, plane in (("evidence", evidence), ("public", public)):
        _require_equal(plane_name, plane, "block_count", len(blocks))
    _require_equal("evidence", evidence, "text_char_count", text_char_count)
    risk_text = "\n".join(
        cast("str", _require_mapping("candidate block", value)["text"]) for value in blocks
    ).lower()
    risk_flags = _require_mapping("evidence.risk_flags", evidence.get("risk_flags"))
    _require_exact_fields(
        "evidence.risk_flags",
        risk_flags,
        {
            "marker_values_redacted_from_public_projection",
            "prompt_injection_markers_present",
            "secret_like_markers_present",
        },
    )
    for field, expected in (
        (
            "prompt_injection_markers_present",
            any(marker in risk_text for marker in _PROMPT_MARKERS),
        ),
        (
            "secret_like_markers_present",
            any(marker in risk_text for marker in _SECRET_MARKERS),
        ),
        ("marker_values_redacted_from_public_projection", True),
    ):
        _require_equal("evidence.risk_flags", risk_flags, field, expected)

    for field, expected in (
        ("schema_version", schema_version),
        ("phase", P5_PADDLEOCR_PHASE),
        ("provider_id", P5_PADDLEOCR_PROVIDER_ID),
        ("ok", True),
        ("model_download_authority_granted", False),
        ("network_authority_granted", False),
        ("gpu_authority_granted", False),
        ("python_socket_guard_required", True),
        ("worker_environment_policy", "allowlisted_runtime_only"),
        ("input_caps_enforced", True),
        ("output_caps_enforced", True),
        ("model_assets_integrity_validated", True),
        ("approved_model_tree_hashes_enforced", True),
    ):
        _require_equal("receipt", receipt, field, expected)


def _require_exact_fields(
    name: str,
    payload: Mapping[str, object],
    expected: set[str],
) -> None:
    if set(payload) != expected:
        raise P5ProviderGateValidationError(f"{name} contains forbidden or missing fields")


def _require_paddleocr_schema_version(
    name: str,
    payload: Mapping[str, object],
) -> int:
    raw_value = payload.get("schema_version")
    if (
        isinstance(raw_value, bool)
        or not isinstance(raw_value, int)
        or raw_value not in _P5_PADDLEOCR_SUPPORTED_SCHEMA_VERSIONS
    ):
        raise P5ProviderGateValidationError(f"{name} schema_version is invalid")
    return raw_value


def _require_mapping(name: str, value: object) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise P5ProviderGateValidationError(f"{name} is invalid")
    return cast("dict[str, object]", value)


def _require_equal(
    name: str,
    payload: Mapping[str, object],
    field: str,
    expected: object,
) -> None:
    if payload.get(field) != expected or type(payload.get(field)) is not type(expected):
        raise P5ProviderGateValidationError(f"{name} {field} is invalid")


def _validate_namespaced_ref(field: str, value: object, pattern: re.Pattern[str]) -> None:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise P5ProviderGateValidationError(f"{field} is invalid")
    if _SECRET_LIKE_REF_RE.search(value):
        raise P5ProviderGateValidationError(f"{field} contains secret-like material")


def _validate_image(data: bytes) -> tuple[int, int, str]:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        if len(data) < 33 or data[12:16] != b"IHDR" or not data.endswith(b"IEND\xaeB`\x82"):
            raise P5ProviderGateValidationError("PNG input is malformed")
        width = int.from_bytes(data[16:20], "big")
        height = int.from_bytes(data[20:24], "big")
        return _require_dimensions(width, height, "image/png")
    if data.startswith(b"\xff\xd8") and data.endswith(b"\xff\xd9"):
        return _jpeg_dimensions(data)
    raise P5ProviderGateValidationError("only bounded PNG and JPEG inputs are accepted")


def _jpeg_dimensions(data: bytes) -> tuple[int, int, str]:
    position = 2
    sof_markers = {0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF}
    while position + 3 < len(data):
        if data[position] != 0xFF:
            position += 1
            continue
        while position < len(data) and data[position] == 0xFF:
            position += 1
        if position >= len(data):
            break
        marker = data[position]
        position += 1
        if marker in {0x01, *range(0xD0, 0xDA)}:
            continue
        if position + 2 > len(data):
            break
        segment_length = int.from_bytes(data[position : position + 2], "big")
        if segment_length < 2 or position + segment_length > len(data):
            break
        if marker in sof_markers and segment_length >= 7:
            height = int.from_bytes(data[position + 3 : position + 5], "big")
            width = int.from_bytes(data[position + 5 : position + 7], "big")
            return _require_dimensions(width, height, "image/jpeg")
        position += segment_length
    raise P5ProviderGateValidationError("JPEG input is malformed")


def _require_dimensions(width: int, height: int, media_type: str) -> tuple[int, int, str]:
    if width <= 0 or height <= 0:
        raise P5ProviderGateValidationError("image dimensions are invalid")
    return width, height, media_type


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    safe = to_json_safe_p5_provider_payload_v1(payload)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        json.dumps(safe, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    tmp_path.replace(path)
    return path


def _freeze_value(value: object) -> object:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return MappingProxyType({str(key): _freeze_value(item) for key, item in mapping.items()})
    if isinstance(value, list):
        return tuple(_freeze_value(item) for item in cast("list[object]", value))
    if isinstance(value, tuple):
        return tuple(_freeze_value(item) for item in cast("tuple[object, ...]", value))
    return value


def _freeze_mapping(value: Mapping[str, object]) -> Mapping[str, object]:
    frozen = _freeze_value(value)
    if not isinstance(frozen, Mapping):
        raise P5ProviderGateValidationError("OCR payload must be a mapping")
    return cast("Mapping[str, object]", frozen)


def _canonical_json(value: object) -> str:
    safe = to_json_safe_p5_provider_payload_v1(cast("Mapping[str, object]", value))
    return json.dumps(safe, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


__all__ = [
    "P5_PADDLEOCR_CANDIDATE_FILENAME",
    "P5_PADDLEOCR_EVIDENCE_FILENAME",
    "P5_PADDLEOCR_PHASE",
    "P5_PADDLEOCR_PROVIDER_ID",
    "P5_PADDLEOCR_PUBLIC_PROJECTION_FILENAME",
    "P5_PADDLEOCR_RECEIPT_FILENAME",
    "P5_PADDLEOCR_LEGACY_SCHEMA_VERSION",
    "P5_PADDLEOCR_SCHEMA_VERSION",
    "P5PaddleOcrArtifactWriteResult",
    "P5PaddleOcrGateConfig",
    "P5PaddleOcrRequest",
    "default_p5_paddleocr_gate_config_v1",
    "enabled_p5_paddleocr_gate_config_v1",
    "run_p5_paddleocr_candidate_v1",
    "validate_p5_paddleocr_gate_config_v1",
    "validate_p5_paddleocr_public_projection_v1",
    "validate_p5_paddleocr_result_binding_v1",
    "write_p5_paddleocr_artifacts_v1",
]

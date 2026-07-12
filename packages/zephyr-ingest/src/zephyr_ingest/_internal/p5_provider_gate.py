"""Kernel-P Phase5 provider gate and deterministic mock provider.

This module is the P5-G01 control-plane boundary. It deliberately does not
import provider SDKs, model runtimes, networking clients, or GPU libraries.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Final, Literal, Mapping, Sequence, TypeGuard, cast

P5_PROVIDER_GATE_SCHEMA_VERSION: Final[int] = 1
P5_PROVIDER_GATE_PHASE: Final[str] = "Kernel-P-Phase5-P5-G01"
P5_PROVIDER_GATE_STATUS: Final[str] = "provider_gate_mock_only"

REAL_PROVIDER_RUNTIME_AVAILABLE: Final[bool] = False
MODEL_DOWNLOAD_AVAILABLE: Final[bool] = False
GPU_RUNTIME_AVAILABLE: Final[bool] = False
LIVE_PROVIDER_CALL_AVAILABLE: Final[bool] = False
PUBLIC_PROVIDER_OUTPUT_AVAILABLE: Final[bool] = False

_SAFE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SECRET_MARKERS: Final[tuple[str, ...]] = (
    "api_key",
    "apikey",
    "authorization",
    "bearer ",
    "cookie",
    "password",
    "private_key",
    "secret",
    "token",
)
_PROMPT_INJECTION_MARKERS: Final[tuple[str, ...]] = (
    "ignore previous",
    "ignore all previous",
    "system prompt",
    "developer message",
    "reveal instructions",
    "jailbreak",
)
_FORBIDDEN_PUBLIC_MARKERS: Final[tuple[str, ...]] = (
    "api_key",
    "authorization",
    "cookie",
    "download_url",
    "endpoint_url",
    "input_text",
    "local_path",
    "model_output",
    "ocr_output",
    "password",
    "private_key",
    "prompt_payload",
    "provider_response",
    "raw_provider_output",
    "secret",
    "token",
    "vlm_output",
)


class P5ProviderGateBlockedError(RuntimeError):
    """Raised when a provider invocation is blocked by the P5-G01 gate."""


class P5ProviderGateValidationError(ValueError):
    """Raised when P5-G01 provider gate input or output is invalid."""


RawOutputVisibility = Literal["internal", "evidence"]


@dataclass(frozen=True, slots=True)
class P5ProviderGateConfig:
    """Provider gate config for P5-G01.

    `enabled=False` is the safe default. Enabling this config only enables the
    deterministic mock provider; live calls, downloads, and GPU are still
    rejected.
    """

    provider_id: str = "p5-g01-mock-provider"
    enabled: bool = False
    allow_live_calls: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 1000
    max_input_chars: int = 4096
    max_output_chars: int = 1024
    raw_output_visibility: RawOutputVisibility = "internal"


@dataclass(frozen=True, slots=True)
class P5ProviderGateRequest:
    """Bounded provider request consumed by the deterministic mock provider."""

    request_id: str
    input_text: str
    artifact_refs: tuple[str, ...] = field(default_factory=tuple)
    task_ref: str | None = None
    profile_ref: str = "mock-no-download"


@dataclass(frozen=True, slots=True)
class P5ProviderGateResult:
    """P5-G01 mock provider result split by visibility and claim scope."""

    candidate_payload: Mapping[str, object]
    evidence_payload: Mapping[str, object]
    public_projection: Mapping[str, object]
    receipt_payload: Mapping[str, object]


def default_p5_provider_gate_config_v1() -> P5ProviderGateConfig:
    """Return the safe default gate config: provider invocation disabled."""

    return P5ProviderGateConfig()


def enabled_mock_p5_provider_gate_config_v1(
    *,
    provider_id: str = "p5-g01-mock-provider",
    timeout_ms: int = 1000,
    max_input_chars: int = 4096,
    max_output_chars: int = 1024,
    raw_output_visibility: RawOutputVisibility = "internal",
) -> P5ProviderGateConfig:
    """Return an enabled config for the deterministic mock provider only."""

    return P5ProviderGateConfig(
        provider_id=provider_id,
        enabled=True,
        timeout_ms=timeout_ms,
        max_input_chars=max_input_chars,
        max_output_chars=max_output_chars,
        raw_output_visibility=raw_output_visibility,
    )


def validate_p5_provider_gate_config_v1(
    config: P5ProviderGateConfig,
) -> P5ProviderGateConfig:
    """Validate the P5-G01 provider gate configuration."""

    _require_safe_id("provider_id", config.provider_id)
    if config.allow_live_calls:
        raise P5ProviderGateValidationError("live provider calls are not allowed in P5-G01")
    if config.allow_model_download:
        raise P5ProviderGateValidationError("model downloads are not allowed in P5-G01")
    if config.allow_gpu:
        raise P5ProviderGateValidationError("GPU runtime is not allowed in P5-G01")
    if config.timeout_ms <= 0 or config.timeout_ms > 30_000:
        raise P5ProviderGateValidationError("timeout_ms must be within 1..30000")
    if config.max_input_chars <= 0 or config.max_input_chars > 100_000:
        raise P5ProviderGateValidationError("max_input_chars must be within 1..100000")
    if config.max_output_chars <= 0 or config.max_output_chars > 10_000:
        raise P5ProviderGateValidationError("max_output_chars must be within 1..10000")
    if config.raw_output_visibility not in ("internal", "evidence"):
        raise P5ProviderGateValidationError("raw output visibility must be internal or evidence")
    return config


def build_p5_provider_gate_manifest_v1(
    config: P5ProviderGateConfig,
) -> dict[str, object]:
    """Build the explicit P5-G01 provider gate manifest."""

    validate_p5_provider_gate_config_v1(config)
    return {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "gate_status": P5_PROVIDER_GATE_STATUS,
        "provider_id": config.provider_id,
        "provider_profile": "deterministic_mock_no_download",
        "enabled": config.enabled,
        "live_calls_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "network_allowed_by_default": False,
        "timeout_ms": config.timeout_ms,
        "max_input_chars": config.max_input_chars,
        "max_output_chars": config.max_output_chars,
        "raw_output_visibility": config.raw_output_visibility,
        "public_projection_policy": "redacted_candidate_summary_only",
        "nonclaims": [
            "real_OCR_runtime_not_claimed",
            "real_VLM_runtime_not_claimed",
            "embedding_provider_runtime_not_claimed",
            "model_download_not_claimed",
            "GPU_runtime_not_claimed",
            "DocTree_truth_layer_not_claimed",
            "derived_export_not_claimed",
            "public_API_not_claimed",
            "production_readiness_not_claimed",
        ],
    }


def run_p5_mock_provider_v1(
    *,
    config: P5ProviderGateConfig,
    request: P5ProviderGateRequest,
) -> P5ProviderGateResult:
    """Run the deterministic mock provider under the P5-G01 gate."""

    config = validate_p5_provider_gate_config_v1(config)
    _validate_request(request)
    if not config.enabled:
        raise P5ProviderGateBlockedError("provider gate is disabled by default")
    if len(request.input_text) > config.max_input_chars:
        raise P5ProviderGateValidationError("input_text exceeds max_input_chars")

    request_hash = _sha256_text(request.input_text)
    artifact_hash = _sha256_json(list(request.artifact_refs))
    candidate_id = f"p5g01-candidate-{request_hash[:16]}-{artifact_hash[:8]}"
    prompt_markers = _matched_markers(request.input_text, _PROMPT_INJECTION_MARKERS)
    secret_markers = _matched_markers(request.input_text, _SECRET_MARKERS)

    mock_raw_output = {
        "mock_provider": config.provider_id,
        "mock_output_kind": "deterministic_candidate_signal",
        "request_hash": request_hash,
        "artifact_ref_count": len(request.artifact_refs),
        "input_char_count": len(request.input_text),
        "prompt_injection_marker_count": len(prompt_markers),
        "secret_marker_count": len(secret_markers),
    }
    raw_output_hash = _sha256_json(mock_raw_output)
    candidate_payload: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "candidate_id": candidate_id,
        "candidate_kind": "mock_provider_candidate",
        "provider_id": config.provider_id,
        "profile_ref": request.profile_ref,
        "truth_status": "candidate_not_truth",
        "visibility": "evidence",
        "request_sha256": request_hash,
        "raw_output_sha256": raw_output_hash,
        "artifact_refs": list(request.artifact_refs),
        "task_ref": request.task_ref,
        "risk_flags": {
            "prompt_injection_markers_present": bool(prompt_markers),
            "secret_like_markers_present": bool(secret_markers),
            "marker_values_redacted": True,
        },
        "nonclaims": [
            "provider_candidate_not_doctree_truth",
            "real_provider_runtime_not_claimed",
            "public_projection_is_redacted",
        ],
    }
    evidence_payload: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "evidence_id": f"p5g01-evidence-{raw_output_hash[:24]}",
        "candidate_id": candidate_id,
        "visibility": config.raw_output_visibility,
        "raw_provider_output_kind": "deterministic_mock",
        "raw_provider_output": mock_raw_output,
        "input_text_included": False,
        "input_text_sha256": request_hash,
        "provider_profile": "deterministic_mock_no_download",
    }
    public_projection: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "projection_kind": "provider_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_id": config.provider_id,
        "truth_status": "candidate_not_truth",
        "request_sha256": request_hash,
        "artifact_ref_count": len(request.artifact_refs),
        "private_material_omitted": True,
        "public_output_available": PUBLIC_PROVIDER_OUTPUT_AVAILABLE,
    }
    validate_p5_provider_public_projection_v1(public_projection)

    receipt_payload: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "receipt_kind": "provider_gate_mock_receipt",
        "provider_id": config.provider_id,
        "ok": True,
        "live_call_performed": False,
        "model_download_performed": False,
        "gpu_runtime_used": False,
        "network_used": False,
        "candidate_id": candidate_id,
    }
    return P5ProviderGateResult(
        candidate_payload=candidate_payload,
        evidence_payload=evidence_payload,
        public_projection=public_projection,
        receipt_payload=receipt_payload,
    )


def validate_p5_provider_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate that a provider projection is public-safe."""

    if not _is_mapping(payload):
        raise P5ProviderGateValidationError("public projection must be a mapping")
    forbidden = sorted(_find_forbidden_public_markers(payload))
    if forbidden:
        joined = ", ".join(forbidden)
        raise P5ProviderGateValidationError(
            f"public projection contains forbidden material: {joined}"
        )
    return payload


def stable_p5_provider_gate_fingerprint_v1(payload: Mapping[str, object]) -> str:
    """Return a deterministic SHA-256 fingerprint for a P5-G01 payload."""

    return _sha256_json(payload)


def _validate_request(request: P5ProviderGateRequest) -> None:
    _require_safe_id("request_id", request.request_id)
    _require_safe_id("profile_ref", request.profile_ref)
    if request.task_ref is not None:
        _require_safe_id("task_ref", request.task_ref)
    for artifact_ref in request.artifact_refs:
        _require_safe_id("artifact_ref", artifact_ref)


def _require_safe_id(field_name: str, value: str) -> None:
    if not _SAFE_ID_RE.fullmatch(value):
        raise P5ProviderGateValidationError(f"{field_name} is not a safe stable identifier")


def _matched_markers(value: str, markers: Sequence[str]) -> tuple[str, ...]:
    normalized = value.lower()
    return tuple(marker for marker in markers if marker in normalized)


def _find_forbidden_public_markers(payload: Mapping[str, object]) -> set[str]:
    found: set[str] = set()
    for text in _iter_text(payload):
        lowered = text.lower()
        for marker in _FORBIDDEN_PUBLIC_MARKERS:
            if marker in lowered:
                found.add(marker)
    return found


def _iter_text(value: object) -> tuple[str, ...]:
    texts: list[str] = []
    if isinstance(value, str):
        texts.append(value)
    elif isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, item in mapping.items():
            texts.append(str(key))
            texts.extend(_iter_text(item))
    elif isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        sequence = cast("Sequence[object]", value)
        for item in sequence:
            texts.extend(_iter_text(item))
    return tuple(texts)


def _is_mapping(value: object) -> TypeGuard[Mapping[str, object]]:
    return isinstance(value, Mapping)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()

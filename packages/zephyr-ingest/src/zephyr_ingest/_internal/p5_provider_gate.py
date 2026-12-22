"""Kernel-P Phase5 provider gate and deterministic mock provider.

This module is the P5-G01 control-plane boundary. It deliberately does not
import provider SDKs, model runtimes, networking clients, or GPU libraries.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from time import monotonic_ns
from types import MappingProxyType
from typing import Final, Literal, Mapping, Protocol, Sequence, cast, runtime_checkable

P5_PROVIDER_GATE_SCHEMA_VERSION: Final[int] = 1
P5_PROVIDER_GATE_PHASE: Final[str] = "Kernel-P-Phase5-P5-G01"
P5_PROVIDER_GATE_STATUS: Final[str] = "provider_gate_mock_only"
P5_PUBLIC_PROVIDER_CLASS: Final[str] = "candidate_provider"
P5_REGISTERED_MOCK_PROVIDER_ID: Final[str] = "p5-g01-mock-provider"
P5_REGISTERED_MOCK_PROVIDER_PROFILE: Final[str] = "deterministic-mock-no-download"
P5_REGISTERED_MOCK_LICENSE_ID: Final[str] = "zephyr-internal-test-fixture"
P5_REGISTERED_MOCK_SAFETY_PROFILE: Final[str] = "candidate-evidence-only-v1"
P5_REFERENCE_ENCODING: Final[str] = "opaque_sha256_v1"

REAL_PROVIDER_RUNTIME_AVAILABLE: Final[bool] = False
MODEL_DOWNLOAD_AVAILABLE: Final[bool] = False
GPU_RUNTIME_AVAILABLE: Final[bool] = False
LIVE_PROVIDER_CALL_AVAILABLE: Final[bool] = False
PUBLIC_PROVIDER_OUTPUT_AVAILABLE: Final[bool] = False

_SAFE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_REQUEST_ID_RE: Final[re.Pattern[str]] = re.compile(r"^req-[a-z0-9][a-z0-9-]{0,63}$")
_PROFILE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^mock-[a-z0-9][a-z0-9-]{0,63}$")
_TASK_REF_RE: Final[re.Pattern[str]] = re.compile(r"^task:[a-z0-9][a-z0-9-]{0,63}$")
_ARTIFACT_REF_RE: Final[re.Pattern[str]] = re.compile(r"^artifact:[a-z0-9][a-z0-9-]{0,63}$")
_SECRET_LIKE_METADATA_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:gh[pousr]_|github_pat_|(?:AKIA|ASIA)[0-9A-Z]{16}|xox[baprs]-)"
    r"|(?:^|[_.:-])(?:api[_-]?key|authorization|bearer|cookie|password|private[_-]?key|secret|token)"
    r"(?:$|[_.:-])"
    r"|(?:^|[_.:-])(?:sk|rk|pk)[_.:-](?:live|test|proj)(?:$|[_.:-])",
    re.IGNORECASE,
)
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
_PUBLIC_PROJECTION_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "truth_status",
        "request_sha256",
        "artifact_ref_count",
        "private_material_omitted",
        "public_output_available",
    }
)


class P5ProviderGateBlockedError(RuntimeError):
    """Raised when a provider invocation is blocked by the P5-G01 gate."""


class P5ProviderGateValidationError(ValueError):
    """Raised when P5-G01 provider gate input or output is invalid."""


class P5ProviderGateExecutionError(RuntimeError):
    """Raised when a gated provider fails without exposing provider details."""


class P5ProviderGateTimeoutError(P5ProviderGateExecutionError):
    """Raised when the sealed mock exceeds its configured elapsed-time budget."""


RawOutputVisibility = Literal["internal", "evidence"]
ProviderRuntimeKind = Literal["deterministic_mock"]
ProviderLicenseStatus = Literal["test_only_approved"]
OpaqueRefKind = Literal["artifact", "profile", "request", "task"]


@dataclass(frozen=True, slots=True)
class P5ProviderGateConfig:
    """Safe provider policy for the P5-G01 deterministic mock boundary."""

    provider_id: str = P5_REGISTERED_MOCK_PROVIDER_ID
    provider_profile: str = P5_REGISTERED_MOCK_PROVIDER_PROFILE
    license_id: str = P5_REGISTERED_MOCK_LICENSE_ID
    license_status: ProviderLicenseStatus = "test_only_approved"
    safety_profile: str = P5_REGISTERED_MOCK_SAFETY_PROFILE
    enabled: bool = False
    allow_live_calls: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 1000
    max_input_chars: int = 4096
    max_output_chars: int = 1024
    max_artifact_refs: int = 64
    max_reference_chars: int = 8192
    max_result_payload_chars: int = 16_384
    raw_output_visibility: RawOutputVisibility = "internal"


@dataclass(frozen=True, slots=True)
class P5ProviderGateRequest:
    """Bounded request accepted by a P5 candidate provider."""

    request_id: str
    input_text: str
    artifact_refs: tuple[str, ...] = field(default_factory=tuple)
    task_ref: str | None = None
    profile_ref: str = "mock-no-download"


@dataclass(frozen=True, slots=True)
class P5ProviderDescriptor:
    """Stable provider metadata checked before an adapter can execute."""

    provider_id: str
    provider_profile: str
    runtime_kind: ProviderRuntimeKind
    license_id: str
    license_status: ProviderLicenseStatus
    safety_profile: str


@dataclass(frozen=True, slots=True)
class P5ProviderRawResult:
    """Provider-local output retained only in internal/evidence payloads."""

    output_kind: str
    raw_output: Mapping[str, object]


@runtime_checkable
class P5CandidateProvider(Protocol):
    """Narrow adapter interface enforced by the P5 provider gate."""

    @property
    def descriptor(self) -> P5ProviderDescriptor:
        """Return stable adapter metadata used by gate policy checks."""

        ...

    def invoke(self, request: P5ProviderGateRequest) -> P5ProviderRawResult:
        """Produce candidate material without promoting it to truth."""

        ...


@dataclass(frozen=True, slots=True)
class P5ProviderGateResult:
    """Provider result split into candidate, evidence, public, and receipt planes."""

    candidate_payload: Mapping[str, object]
    evidence_payload: Mapping[str, object]
    public_projection: Mapping[str, object]
    receipt_payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class P5DeterministicMockProvider:
    """Deterministic no-network provider used to prove the gated interface."""

    _descriptor: P5ProviderDescriptor

    @property
    def descriptor(self) -> P5ProviderDescriptor:
        return self._descriptor

    def invoke(self, request: P5ProviderGateRequest) -> P5ProviderRawResult:
        request_hash = _sha256_text(request.input_text)
        prompt_markers = _matched_markers(request.input_text, _PROMPT_INJECTION_MARKERS)
        secret_markers = _matched_markers(request.input_text, _SECRET_MARKERS)
        return P5ProviderRawResult(
            output_kind="deterministic_mock_candidate_signal",
            raw_output={
                "mock_provider": self.descriptor.provider_id,
                "mock_output_kind": "deterministic_candidate_signal",
                "request_hash": request_hash,
                "artifact_ref_count": len(request.artifact_refs),
                "input_char_count": len(request.input_text),
                "prompt_injection_marker_count": len(prompt_markers),
                "secret_marker_count": len(secret_markers),
            },
        )


def default_p5_provider_gate_config_v1() -> P5ProviderGateConfig:
    """Return the safe default gate config: provider invocation disabled."""

    return P5ProviderGateConfig()


def enabled_mock_p5_provider_gate_config_v1(
    *,
    provider_id: str = P5_REGISTERED_MOCK_PROVIDER_ID,
    provider_profile: str = P5_REGISTERED_MOCK_PROVIDER_PROFILE,
    license_id: str = P5_REGISTERED_MOCK_LICENSE_ID,
    safety_profile: str = P5_REGISTERED_MOCK_SAFETY_PROFILE,
    timeout_ms: int = 1000,
    max_input_chars: int = 4096,
    max_output_chars: int = 1024,
    max_artifact_refs: int = 64,
    max_reference_chars: int = 8192,
    max_result_payload_chars: int = 16_384,
    raw_output_visibility: RawOutputVisibility = "internal",
) -> P5ProviderGateConfig:
    """Return an enabled config for the deterministic mock provider only."""

    return P5ProviderGateConfig(
        provider_id=provider_id,
        provider_profile=provider_profile,
        license_id=license_id,
        safety_profile=safety_profile,
        enabled=True,
        timeout_ms=timeout_ms,
        max_input_chars=max_input_chars,
        max_output_chars=max_output_chars,
        max_artifact_refs=max_artifact_refs,
        max_reference_chars=max_reference_chars,
        max_result_payload_chars=max_result_payload_chars,
        raw_output_visibility=raw_output_visibility,
    )


def validate_p5_provider_gate_config_v1(
    config: P5ProviderGateConfig,
) -> P5ProviderGateConfig:
    """Validate P5-G01 policy and its license/safety metadata."""

    _require_safe_id("provider_id", config.provider_id)
    _require_safe_id("provider_profile", config.provider_profile)
    _require_safe_id("license_id", config.license_id)
    _require_safe_id("safety_profile", config.safety_profile)
    registered_identity = (
        P5_REGISTERED_MOCK_PROVIDER_ID,
        P5_REGISTERED_MOCK_PROVIDER_PROFILE,
        P5_REGISTERED_MOCK_LICENSE_ID,
        P5_REGISTERED_MOCK_SAFETY_PROFILE,
    )
    configured_identity = (
        config.provider_id,
        config.provider_profile,
        config.license_id,
        config.safety_profile,
    )
    if configured_identity != registered_identity:
        raise P5ProviderGateValidationError(
            "provider identity metadata is not registered for the deterministic mock"
        )
    if config.license_status != "test_only_approved":
        raise P5ProviderGateValidationError("license status must be test_only_approved")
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
    if config.max_artifact_refs <= 0 or config.max_artifact_refs > 1024:
        raise P5ProviderGateValidationError("max_artifact_refs must be within 1..1024")
    if config.max_reference_chars <= 0 or config.max_reference_chars > 131_072:
        raise P5ProviderGateValidationError("max_reference_chars must be within 1..131072")
    if config.max_result_payload_chars <= 0 or config.max_result_payload_chars > 1_000_000:
        raise P5ProviderGateValidationError("max_result_payload_chars must be within 1..1000000")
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
        "provider_profile": config.provider_profile,
        "runtime_kind": "deterministic_mock",
        "license": {
            "license_id": config.license_id,
            "status": config.license_status,
            "scope": "internal_test_fixture_only",
        },
        "safety": {
            "profile": config.safety_profile,
            "candidate_only": True,
            "raw_output_public": False,
        },
        "enabled": config.enabled,
        "live_calls_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "network_allowed_by_default": False,
        "timeout_ms": config.timeout_ms,
        "timeout_policy": "sealed_mock_elapsed_budget_only",
        "hard_timeout_cancellation_available": False,
        "max_input_chars": config.max_input_chars,
        "max_output_chars": config.max_output_chars,
        "output_cap_scope": "raw_provider_output",
        "max_artifact_refs": config.max_artifact_refs,
        "max_reference_chars": config.max_reference_chars,
        "max_result_payload_chars": config.max_result_payload_chars,
        "result_payload_cap_scope": "aggregate_candidate_evidence_public_receipt",
        "raw_output_visibility": config.raw_output_visibility,
        "public_projection_policy": "closed_schema_redacted_candidate_summary_only",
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


def build_p5_mock_provider_v1(config: P5ProviderGateConfig) -> P5DeterministicMockProvider:
    """Build the only provider runtime kind authorized by P5-G01."""

    config = validate_p5_provider_gate_config_v1(config)
    return P5DeterministicMockProvider(
        P5ProviderDescriptor(
            provider_id=config.provider_id,
            provider_profile=config.provider_profile,
            runtime_kind="deterministic_mock",
            license_id=config.license_id,
            license_status=config.license_status,
            safety_profile=config.safety_profile,
        )
    )


def run_p5_provider_v1(
    *,
    config: P5ProviderGateConfig,
    request: P5ProviderGateRequest,
    provider: P5CandidateProvider,
) -> P5ProviderGateResult:
    """Execute an adapter through the common provider gate."""

    config = validate_p5_provider_gate_config_v1(config)
    _validate_request(
        request,
        max_artifact_refs=config.max_artifact_refs,
        max_reference_chars=config.max_reference_chars,
    )
    if not config.enabled:
        raise P5ProviderGateBlockedError("provider gate is disabled by default")
    if len(request.input_text) > config.max_input_chars:
        raise P5ProviderGateValidationError("input_text exceeds max_input_chars")
    if type(provider) is not P5DeterministicMockProvider:
        raise P5ProviderGateBlockedError(
            "P5-G01 allows only the sealed P5DeterministicMockProvider adapter"
        )

    descriptor = _validate_provider_descriptor(provider.descriptor, config=config)
    raw_result = _invoke_sealed_mock_with_elapsed_budget(
        provider=provider,
        request=request,
        timeout_ms=config.timeout_ms,
    )
    _require_safe_id("output_kind", raw_result.output_kind)
    raw_output = _normalize_raw_output(raw_result.raw_output)
    encoded_raw_output = _canonical_json(raw_output)
    if len(encoded_raw_output) > config.max_output_chars:
        raise P5ProviderGateValidationError("provider output exceeds max_output_chars")

    artifact_refs = tuple(
        _opaque_request_ref("artifact", artifact_ref)
        for artifact_ref in sorted(request.artifact_refs)
    )
    request_ref = _opaque_request_ref("request", request.request_id)
    profile_ref = _opaque_request_ref("profile", request.profile_ref)
    task_ref = (
        _opaque_request_ref("task", request.task_ref) if request.task_ref is not None else None
    )
    request_hash = _sha256_text(request.input_text)
    identity_facts = {
        "request_ref": request_ref,
        "request_sha256": request_hash,
        "task_ref": task_ref,
        "profile_ref": profile_ref,
        "artifact_refs": list(artifact_refs),
        "provider_id": descriptor.provider_id,
        "provider_profile": descriptor.provider_profile,
        "runtime_kind": descriptor.runtime_kind,
        "license_id": descriptor.license_id,
        "safety_profile": descriptor.safety_profile,
    }
    candidate_id = f"p5g01-candidate-{_sha256_json(identity_facts)[:32]}"
    raw_output_hash = _sha256_text(encoded_raw_output)
    prompt_markers = _matched_markers(request.input_text, _PROMPT_INJECTION_MARKERS)
    secret_markers = _matched_markers(request.input_text, _SECRET_MARKERS)

    candidate_payload: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "candidate_id": candidate_id,
        "candidate_kind": "mock_provider_candidate",
        "provider_id": descriptor.provider_id,
        "provider_profile": descriptor.provider_profile,
        "request_ref": request_ref,
        "profile_ref": profile_ref,
        "truth_status": "candidate_not_truth",
        "visibility": "evidence",
        "reference_encoding": P5_REFERENCE_ENCODING,
        "request_sha256": request_hash,
        "raw_output_sha256": raw_output_hash,
        "artifact_refs": list(artifact_refs),
        "task_ref": task_ref,
        "license_status": descriptor.license_status,
        "safety_profile": descriptor.safety_profile,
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
        "evidence_id": f"p5g01-evidence-{_sha256_json([candidate_id, raw_output_hash])[:24]}",
        "candidate_id": candidate_id,
        "request_ref": request_ref,
        "visibility": config.raw_output_visibility,
        "reference_encoding": P5_REFERENCE_ENCODING,
        "raw_provider_output_kind": raw_result.output_kind,
        "raw_provider_output": raw_output,
        "input_text_included": False,
        "input_text_sha256": request_hash,
        "provider_profile": descriptor.provider_profile,
        "license_id": descriptor.license_id,
        "safety_profile": descriptor.safety_profile,
    }
    public_projection: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "projection_kind": "provider_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": P5_PUBLIC_PROVIDER_CLASS,
        "truth_status": "candidate_not_truth",
        "request_sha256": request_hash,
        "artifact_ref_count": len(artifact_refs),
        "private_material_omitted": True,
        "public_output_available": PUBLIC_PROVIDER_OUTPUT_AVAILABLE,
    }
    validate_p5_provider_public_projection_v1(public_projection)

    receipt_payload: dict[str, object] = {
        "schema_version": P5_PROVIDER_GATE_SCHEMA_VERSION,
        "phase": P5_PROVIDER_GATE_PHASE,
        "receipt_kind": "provider_gate_mock_receipt",
        "provider_id": descriptor.provider_id,
        "request_ref": request_ref,
        "ok": True,
        "reference_encoding": P5_REFERENCE_ENCODING,
        "live_call_performed": False,
        "model_download_performed": False,
        "gpu_runtime_used": False,
        "network_used": False,
        "timeout_policy_checked": True,
        "timeout_ms": config.timeout_ms,
        "hard_timeout_cancellation_claimed": False,
        "output_cap_enforced": True,
        "output_cap_scope": "raw_provider_output",
        "max_output_chars": config.max_output_chars,
        "request_reference_caps_enforced": True,
        "max_artifact_refs": config.max_artifact_refs,
        "max_reference_chars": config.max_reference_chars,
        "result_payload_cap_enforced": True,
        "result_payload_cap_scope": "aggregate_candidate_evidence_public_receipt",
        "max_result_payload_chars": config.max_result_payload_chars,
        "candidate_id": candidate_id,
    }
    _validate_result_payload_cap(
        (
            candidate_payload,
            evidence_payload,
            public_projection,
            receipt_payload,
        ),
        max_result_payload_chars=config.max_result_payload_chars,
    )
    return P5ProviderGateResult(
        candidate_payload=_freeze_mapping(candidate_payload),
        evidence_payload=_freeze_mapping(evidence_payload),
        public_projection=_freeze_mapping(public_projection),
        receipt_payload=_freeze_mapping(receipt_payload),
    )


def run_p5_mock_provider_v1(
    *,
    config: P5ProviderGateConfig,
    request: P5ProviderGateRequest,
) -> P5ProviderGateResult:
    """Run the deterministic mock through the common provider gate."""

    return run_p5_provider_v1(
        config=config,
        request=request,
        provider=build_p5_mock_provider_v1(config),
    )


def validate_p5_provider_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate the closed, public-safe provider projection schema."""

    fields = frozenset(payload)
    if fields != _PUBLIC_PROJECTION_FIELDS:
        unexpected = sorted(fields - _PUBLIC_PROJECTION_FIELDS)
        missing = sorted(_PUBLIC_PROJECTION_FIELDS - fields)
        raise P5ProviderGateValidationError(
            f"public projection contains forbidden material or missing fields: "
            f"unexpected={unexpected}, missing={missing}"
        )
    _require_exact_value(payload, "schema_version", P5_PROVIDER_GATE_SCHEMA_VERSION)
    _require_exact_value(payload, "phase", P5_PROVIDER_GATE_PHASE)
    _require_exact_value(
        payload,
        "projection_kind",
        "provider_candidate_public_safe_summary",
    )
    _require_safe_id_value(payload, "candidate_id")
    _require_exact_value(payload, "provider_class", P5_PUBLIC_PROVIDER_CLASS)
    _require_exact_value(payload, "truth_status", "candidate_not_truth")
    request_sha256 = payload["request_sha256"]
    if not isinstance(request_sha256, str) or not _SHA256_RE.fullmatch(request_sha256):
        raise P5ProviderGateValidationError("public projection request_sha256 is invalid")
    artifact_ref_count = payload["artifact_ref_count"]
    if isinstance(artifact_ref_count, bool) or not isinstance(artifact_ref_count, int):
        raise P5ProviderGateValidationError("public projection artifact_ref_count is invalid")
    if artifact_ref_count < 0:
        raise P5ProviderGateValidationError("public projection artifact_ref_count is invalid")
    _require_exact_value(payload, "private_material_omitted", True)
    _require_exact_value(payload, "public_output_available", False)
    return payload


def stable_p5_provider_gate_fingerprint_v1(payload: Mapping[str, object]) -> str:
    """Return a deterministic SHA-256 fingerprint for a P5-G01 payload."""

    return _sha256_json(payload)


def to_json_safe_p5_provider_payload_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    """Return a detached JSON-safe copy of an immutable provider payload."""

    normalized = _to_json_value(payload)
    if not isinstance(normalized, dict):
        raise P5ProviderGateValidationError("provider payload must normalize to a mapping")
    mapping = cast("dict[object, object]", normalized)
    return {str(key): value for key, value in mapping.items()}


def _validate_request(
    request: P5ProviderGateRequest,
    *,
    max_artifact_refs: int,
    max_reference_chars: int,
) -> None:
    _require_namespaced_request_ref("request_id", request.request_id, _REQUEST_ID_RE)
    _require_namespaced_request_ref("profile_ref", request.profile_ref, _PROFILE_REF_RE)
    if request.task_ref is not None:
        _require_namespaced_request_ref("task_ref", request.task_ref, _TASK_REF_RE)
    if len(request.artifact_refs) > max_artifact_refs:
        raise P5ProviderGateValidationError("artifact_refs exceeds max_artifact_refs")
    if len(set(request.artifact_refs)) != len(request.artifact_refs):
        raise P5ProviderGateValidationError("artifact_refs must not contain duplicates")
    for artifact_ref in request.artifact_refs:
        _require_namespaced_request_ref("artifact_ref", artifact_ref, _ARTIFACT_REF_RE)
    reference_chars = (
        len(request.request_id)
        + len(request.profile_ref)
        + (len(request.task_ref) if request.task_ref is not None else 0)
        + sum(len(artifact_ref) for artifact_ref in request.artifact_refs)
    )
    if reference_chars > max_reference_chars:
        raise P5ProviderGateValidationError("request references exceed max_reference_chars")


def _validate_result_payload_cap(
    payloads: Sequence[Mapping[str, object]],
    *,
    max_result_payload_chars: int,
) -> None:
    serialized_chars = sum(len(_canonical_json(payload)) for payload in payloads)
    if serialized_chars > max_result_payload_chars:
        raise P5ProviderGateValidationError(
            "provider result payloads exceed max_result_payload_chars"
        )


def _validate_provider_descriptor(
    descriptor: P5ProviderDescriptor,
    *,
    config: P5ProviderGateConfig,
) -> P5ProviderDescriptor:
    _require_safe_id("provider descriptor id", descriptor.provider_id)
    _require_safe_id("provider descriptor profile", descriptor.provider_profile)
    _require_safe_id("provider descriptor license", descriptor.license_id)
    _require_safe_id("provider descriptor safety profile", descriptor.safety_profile)
    if descriptor.runtime_kind != "deterministic_mock":
        raise P5ProviderGateBlockedError("only deterministic_mock providers are allowed in P5-G01")
    expected = (
        config.provider_id,
        config.provider_profile,
        config.license_id,
        config.license_status,
        config.safety_profile,
    )
    actual = (
        descriptor.provider_id,
        descriptor.provider_profile,
        descriptor.license_id,
        descriptor.license_status,
        descriptor.safety_profile,
    )
    if actual != expected:
        raise P5ProviderGateBlockedError("provider descriptor does not match gate configuration")
    return descriptor


def _invoke_sealed_mock_with_elapsed_budget(
    *,
    provider: P5DeterministicMockProvider,
    request: P5ProviderGateRequest,
    timeout_ms: int,
) -> P5ProviderRawResult:
    started_ns = monotonic_ns()
    result: P5ProviderRawResult | None = None
    failed = False
    try:
        result = provider.invoke(request)
    except Exception:
        failed = True
    if failed:
        raise P5ProviderGateExecutionError("provider invocation failed") from None
    if result is None:
        raise P5ProviderGateExecutionError("provider invocation returned no result")
    elapsed_ns = monotonic_ns() - started_ns
    if elapsed_ns > timeout_ms * 1_000_000:
        raise P5ProviderGateTimeoutError("sealed mock exceeded timeout_ms elapsed budget")
    return result


def _normalize_raw_output(payload: Mapping[str, object]) -> dict[str, object]:
    encoded = _canonical_json(payload)
    decoded: object = json.loads(encoded)
    if not isinstance(decoded, dict):
        raise P5ProviderGateValidationError("provider raw output must be a mapping")
    mapping = cast("dict[object, object]", decoded)
    return {str(key): value for key, value in mapping.items()}


def _canonical_json(value: object) -> str:
    try:
        return json.dumps(
            _to_json_value(value),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
    except (TypeError, ValueError) as exc:
        raise P5ProviderGateValidationError("provider payload must be JSON-safe") from exc


def _require_safe_id(field_name: str, value: str) -> None:
    if not _SAFE_ID_RE.fullmatch(value):
        raise P5ProviderGateValidationError(f"{field_name} is not a safe stable identifier")


def _require_namespaced_request_ref(
    field_name: str,
    value: str,
    pattern: re.Pattern[str],
) -> None:
    _require_safe_id(field_name, value)
    if _SECRET_LIKE_METADATA_RE.search(value):
        raise P5ProviderGateValidationError(f"{field_name} contains secret-like material")
    if not pattern.fullmatch(value):
        raise P5ProviderGateValidationError(f"{field_name} is not a registered reference shape")


def _opaque_request_ref(kind: OpaqueRefKind, value: str) -> str:
    return f"p5g01-{kind}-{_sha256_text(value)[:32]}"


def _require_safe_id_value(payload: Mapping[str, object], field_name: str) -> None:
    value = payload[field_name]
    if not isinstance(value, str):
        raise P5ProviderGateValidationError(f"public projection {field_name} is invalid")
    _require_safe_id(f"public projection {field_name}", value)


def _require_exact_value(payload: Mapping[str, object], field_name: str, expected: object) -> None:
    if payload[field_name] != expected or type(payload[field_name]) is not type(expected):
        raise P5ProviderGateValidationError(f"public projection {field_name} is invalid")


def _matched_markers(value: str, markers: tuple[str, ...]) -> tuple[str, ...]:
    normalized = value.lower()
    return tuple(marker for marker in markers if marker in normalized)


def _freeze_mapping(payload: Mapping[str, object]) -> Mapping[str, object]:
    return MappingProxyType({key: _freeze_json_value(value) for key, value in payload.items()})


def _freeze_json_value(value: object) -> object:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return MappingProxyType(
            {str(key): _freeze_json_value(item) for key, item in mapping.items()}
        )
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        sequence = cast("Sequence[object]", value)
        return tuple(_freeze_json_value(item) for item in sequence)
    return value


def _to_json_value(value: object) -> object:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return {str(key): _to_json_value(item) for key, item in mapping.items()}
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        sequence = cast("Sequence[object]", value)
        return [_to_json_value(item) for item in sequence]
    return value


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_json(value: object) -> str:
    return _sha256_text(_canonical_json(value))

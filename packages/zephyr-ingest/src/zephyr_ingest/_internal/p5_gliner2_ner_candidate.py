"""GLiNER2 NER candidate evidence gate for Kernel-P Phase5 P5-G06."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, TypeGuard, cast

from uns_stream.gliner2_ner_candidate import (
    GLINER2_NER_MODEL_ID,
    GLINER2_NER_MODEL_ROOT_ENV,
    GLINER2_NER_PROFILE,
    GLINER2_NER_PROVIDER_ID,
    GLINER2_NER_RUNTIME_PYTHON_ENV,
    GLINER2_NER_TEMP_ROOT_ENV,
    Gliner2EntityType,
    Gliner2NerCandidateExecutionError,
    Gliner2NerCandidateTimeoutError,
    Gliner2NerCandidateValidationError,
    Gliner2NerInvocationRequest,
    Gliner2NerInvocationResult,
    Gliner2NerLimits,
    Gliner2NerRuntimeProfile,
    LocalGliner2NerProvider,
    build_gliner2_ner_candidate_v1,
    default_gliner2_ner_limits_v1,
    gliner2_entity_schema_v1,
    resolve_gliner2_ner_external_path_v1,
    validate_gliner2_ner_candidate_v1,
    validate_gliner2_ner_invocation_request_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.public_element_contracts import (
    PublicElementV1,
    validate_public_element_v1,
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

P5_GLINER2_NER_SCHEMA_VERSION: Final[int] = 1
P5_GLINER2_NER_PHASE: Final[str] = "Kernel-P-Phase5-P5-G06"
P5_GLINER2_NER_CANDIDATE_FILENAME: Final[str] = "p5_gliner2_ner_candidate.json"
P5_GLINER2_NER_RAW_FILENAME: Final[str] = "p5_gliner2_ner_raw.json"
P5_GLINER2_NER_EVIDENCE_FILENAME: Final[str] = "p5_gliner2_ner_evidence.json"
P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME: Final[str] = "p5_gliner2_ner_public_projection.json"
P5_GLINER2_NER_RECEIPT_FILENAME: Final[str] = "p5_gliner2_ner_receipt.json"
P5_GLINER2_NER_LICENSE_ID: Final[str] = "Apache-2.0"
P5_GLINER2_NER_SAFETY_PROFILE: Final[str] = "entity-candidate-private-by-default-v1"
P5_GLINER2_NER_NETWORK_GUARD_SCOPE: Final[str] = "python_pre_site_socket_audit_offline_v1"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MANIFEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SAFE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_SECRET_REF_RE = re.compile(
    r"(?:api[_-]?key|authorization|bearer|cookie|password|private[_-]?key|secret|token)",
    re.IGNORECASE,
)
_WINDOWS_ABSOLUTE_PATH_RE = re.compile(r"^[A-Za-z]:/")
_CONCRETE_PATH_TYPE: Final[type[Path]] = type(Path())
_PUBLIC_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "truth_status",
        "private_material_omitted",
        "public_output_available",
    }
)
_RAW_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "plane",
        "candidate_id",
        "provider_id",
        "raw_output_sha256",
        "source_text_sha256",
        "schema_sha256",
        "entities",
        "visibility",
    }
)
_EVIDENCE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "plane",
        "candidate_id",
        "candidate_sha256",
        "raw_output_sha256",
        "source_ref",
        "source_element_ref",
        "source_text_sha256",
        "schema_sha256",
        "entity_count",
        "provider_id",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "runtime_profile",
        "runtime_profile_sha256",
        "license_id",
        "safety_profile",
        "network_guard_scope",
        "authority",
        "quality_status",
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
        "source_element_ref",
        "entity_count",
        "entity_material_visibility",
        "public_projection_content_free",
        "DocTree_written",
        "field_extraction_performed",
        "semantic_quality_proven",
        "model_download_authority_granted",
        "network_authority_granted",
        "GPU_authority_granted",
        "visibility",
    }
)
_RUNTIME_PROFILE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "provider_version",
        "gliner2_version",
        "transformers_version",
        "torch_version",
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "cuda_runtime_operational",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    }
)


@dataclass(frozen=True, slots=True)
class P5Gliner2NerGateConfig:
    """Fail-closed policy for one pinned external GLiNER2 model tree."""

    enabled: bool = False
    model_revision: str = "operator-pinned"
    expected_model_tree_sha256: str = ""
    expected_provider_version: str = "1"
    expected_gliner2_version: str = ""
    expected_transformers_version: str = ""
    expected_torch_version: str = ""
    runtime_python: Path | None = None
    model_root: Path | None = None
    temp_root: Path | None = None
    license_id: str = P5_GLINER2_NER_LICENSE_ID
    safety_profile: str = P5_GLINER2_NER_SAFETY_PROFILE
    allow_network: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 300_000
    threshold: float = 0.5
    limits: Gliner2NerLimits = field(default_factory=default_gliner2_ner_limits_v1)
    max_result_payload_chars: int = 2_000_000


@dataclass(frozen=True, slots=True)
class P5Gliner2NerRequest:
    """One validated public element selected for private candidate extraction."""

    source_ref: str
    public_element: Mapping[str, object]
    entity_types: tuple[Gliner2EntityType, ...]


@dataclass(frozen=True, slots=True)
class P5Gliner2NerResult:
    """G06 result separated into private candidate/raw and safe evidence planes."""

    candidate_payload: Mapping[str, object]
    raw_payload: Mapping[str, object]
    evidence_payload: Mapping[str, object]
    public_projection: Mapping[str, object]
    receipt_payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class P5Gliner2NerArtifactWriteResult:
    out_dir: Path
    candidate_path: Path
    raw_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_gliner2_ner_gate_config_v1() -> P5Gliner2NerGateConfig:
    """Return a disabled policy with no model, network, download, or GPU authority."""

    return P5Gliner2NerGateConfig()


def enabled_p5_gliner2_ner_gate_config_v1(
    *,
    model_revision: str,
    expected_model_tree_sha256: str,
    expected_gliner2_version: str,
    expected_transformers_version: str,
    expected_torch_version: str,
    runtime_python: Path | None = None,
    model_root: Path | None = None,
    temp_root: Path | None = None,
    timeout_ms: int = 300_000,
    threshold: float = 0.5,
    limits: Gliner2NerLimits | None = None,
    max_result_payload_chars: int = 2_000_000,
) -> P5Gliner2NerGateConfig:
    """Enable one pinned local CPU profile in the external runtime plane."""

    return P5Gliner2NerGateConfig(
        enabled=True,
        model_revision=model_revision,
        expected_model_tree_sha256=expected_model_tree_sha256,
        expected_gliner2_version=expected_gliner2_version,
        expected_transformers_version=expected_transformers_version,
        expected_torch_version=expected_torch_version,
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        timeout_ms=timeout_ms,
        threshold=threshold,
        limits=limits or default_gliner2_ner_limits_v1(),
        max_result_payload_chars=max_result_payload_chars,
    )


def validate_p5_gliner2_ner_gate_config_v1(
    config: P5Gliner2NerGateConfig,
) -> P5Gliner2NerGateConfig:
    if type(config.enabled) is not bool:
        raise P5ProviderGateValidationError("GLiNER2 gate enablement is invalid")
    if config.allow_network or config.allow_model_download or config.allow_gpu:
        raise P5ProviderGateBlockedError(
            "P5-G06 forbids network, model download, and GPU authority"
        )
    if config.license_id != P5_GLINER2_NER_LICENSE_ID:
        raise P5ProviderGateValidationError("GLiNER2 license identity is not approved")
    if config.safety_profile != P5_GLINER2_NER_SAFETY_PROFILE:
        raise P5ProviderGateValidationError("GLiNER2 safety profile is not approved")
    if config.expected_provider_version != "1":
        raise P5ProviderGateValidationError("GLiNER2 provider version is not approved")
    if type(config.timeout_ms) is not int or not 100 <= config.timeout_ms <= 900_000:
        raise P5ProviderGateValidationError("GLiNER2 timeout is outside the accepted bound")
    if type(config.threshold) is not float or not 0 < config.threshold <= 1:
        raise P5ProviderGateValidationError("GLiNER2 threshold is invalid")
    if (
        type(config.max_result_payload_chars) is not int
        or not 4096 <= config.max_result_payload_chars <= 16_000_000
    ):
        raise P5ProviderGateValidationError("GLiNER2 result payload cap is invalid")
    for path_name, path_value in (
        ("runtime_python", config.runtime_python),
        ("model_root", config.model_root),
        ("temp_root", config.temp_root),
    ):
        if path_value is not None and type(path_value) is not _CONCRETE_PATH_TYPE:
            raise P5ProviderGateValidationError(f"GLiNER2 {path_name} path type is invalid")
    _validate_limits(config.limits)
    if config.enabled:
        if not _SHA256_RE.fullmatch(config.expected_model_tree_sha256):
            raise P5ProviderGateValidationError("GLiNER2 model tree hash is invalid")
        if (
            not config.model_revision
            or len(config.model_revision) > 256
            or any(character.isspace() for character in config.model_revision)
        ):
            raise P5ProviderGateValidationError("GLiNER2 model revision is invalid")
        for name, value in (
            ("gliner2", config.expected_gliner2_version),
            ("transformers", config.expected_transformers_version),
            ("torch", config.expected_torch_version),
        ):
            if not value or len(value) > 128 or any(character.isspace() for character in value):
                raise P5ProviderGateValidationError(f"GLiNER2 expected {name} version is invalid")
    return config


def run_p5_gliner2_ner_candidate_v1(
    *,
    config: P5Gliner2NerGateConfig,
    request: P5Gliner2NerRequest,
) -> P5Gliner2NerResult:
    """Run one element through the sole production local-provider path."""

    config = validate_p5_gliner2_ner_gate_config_v1(config)
    try:
        invocation_request = _invocation_request(config=config, request=request)
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError("GLiNER2 invocation request is invalid") from exc
    if not config.enabled:
        raise P5ProviderGateBlockedError("GLiNER2 candidate gate is disabled by default")
    try:
        provider = _local_provider_from_config(config)
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError(
            "GLiNER2 local runtime configuration is invalid"
        ) from exc
    try:
        invocation = provider.invoke(invocation_request)
    except Gliner2NerCandidateTimeoutError as exc:
        raise P5ProviderGateTimeoutError("GLiNER2 candidate timed out") from exc
    except Gliner2NerCandidateExecutionError as exc:
        raise P5ProviderGateExecutionError("GLiNER2 candidate execution failed") from exc
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError("GLiNER2 candidate result is invalid") from exc
    _validate_runtime_against_config(invocation.runtime_profile, config=config)
    try:
        result = _build_result(request=invocation_request, invocation=invocation)
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError("GLiNER2 candidate binding is invalid") from exc
    validate_p5_gliner2_ner_result_binding_v1(request=request, result=result)
    if (
        sum(
            len(_canonical_json(payload))
            for payload in (
                result.candidate_payload,
                result.raw_payload,
                result.evidence_payload,
                result.public_projection,
                result.receipt_payload,
            )
        )
        > config.max_result_payload_chars
    ):
        raise P5ProviderGateValidationError("GLiNER2 result exceeds payload cap")
    return result


def validate_p5_gliner2_ner_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    if frozenset(payload) != _PUBLIC_FIELDS:
        raise P5ProviderGateValidationError(
            "GLiNER2 public projection contains forbidden or missing fields"
        )
    expected: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "projection_kind": "entity_candidate_content_free_summary",
        "provider_class": "candidate_ner_provider",
        "truth_status": "candidate_not_truth",
        "private_material_omitted": True,
        "public_output_available": False,
    }
    for name, value in expected.items():
        if payload.get(name) != value or type(payload.get(name)) is not type(value):
            raise P5ProviderGateValidationError(f"GLiNER2 public projection {name} is invalid")
    candidate_id = payload.get("candidate_id")
    if not isinstance(candidate_id, str) or not re.fullmatch(
        r"p5g06-candidate-[0-9a-f]{32}", candidate_id
    ):
        raise P5ProviderGateValidationError("GLiNER2 public candidate id is invalid")
    return payload


def validate_p5_gliner2_ner_result_binding_v1(
    *,
    request: P5Gliner2NerRequest,
    result: P5Gliner2NerResult,
) -> None:
    public_element = _validate_request(request)
    text = public_element["text"]
    try:
        candidate = validate_gliner2_ner_candidate_v1(
            result.candidate_payload,
            source_text=text,
        )
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError("GLiNER2 candidate payload is invalid") from exc
    raw = result.raw_payload
    evidence = result.evidence_payload
    receipt = result.receipt_payload
    public = validate_p5_gliner2_ner_public_projection_v1(result.public_projection)
    if frozenset(raw) != _RAW_FIELDS:
        raise P5ProviderGateValidationError("GLiNER2 raw plane fields are invalid")
    if frozenset(evidence) != _EVIDENCE_FIELDS:
        raise P5ProviderGateValidationError("GLiNER2 evidence plane fields are invalid")
    if frozenset(receipt) != _RECEIPT_FIELDS:
        raise P5ProviderGateValidationError("GLiNER2 receipt fields are invalid")
    candidate_id = candidate["candidate_id"]
    candidate_sha256 = _sha256_json(candidate)
    common_checks = (
        raw.get("candidate_id") == candidate_id,
        evidence.get("candidate_id") == candidate_id,
        receipt.get("candidate_id") == candidate_id,
        public.get("candidate_id") == candidate_id,
        evidence.get("candidate_sha256") == candidate_sha256,
        raw.get("raw_output_sha256") == candidate["raw_output_sha256"],
        evidence.get("raw_output_sha256") == candidate["raw_output_sha256"],
        raw.get("source_text_sha256") == candidate["source_text_sha256"],
        evidence.get("source_text_sha256") == candidate["source_text_sha256"],
        raw.get("schema_sha256") == candidate["schema_sha256"],
        evidence.get("schema_sha256") == candidate["schema_sha256"],
        evidence.get("source_ref") == request.source_ref,
        evidence.get("source_element_ref") == public_element["element_id"],
        receipt.get("source_element_ref") == public_element["element_id"],
    )
    if not all(common_checks):
        raise P5ProviderGateValidationError("GLiNER2 result planes are not bound")
    raw_entities = raw.get("entities")
    candidate_entities = candidate.get("entities")
    if not _is_exact_array(raw_entities) or not _is_exact_array(candidate_entities):
        raise P5ProviderGateValidationError("GLiNER2 result entity planes are invalid")
    expected_raw_entities = [
        {
            "entity_type": item["entity_type"],
            "text": item["text"],
            "start": item["start"],
            "end": item["end"],
            "confidence": item["confidence"],
        }
        for raw_item in candidate_entities
        if _is_exact_object(raw_item)
        for item in (raw_item,)
    ]
    if not _strict_json_equal(raw_entities, expected_raw_entities):
        raise P5ProviderGateValidationError("GLiNER2 raw and candidate spans differ")
    if raw.get("raw_output_sha256") != _sha256_json({"entities": raw_entities}):
        raise P5ProviderGateValidationError("GLiNER2 raw output hash is invalid")
    entity_count = len(candidate_entities)
    if evidence.get("entity_count") != entity_count or receipt.get("entity_count") != entity_count:
        raise P5ProviderGateValidationError("GLiNER2 entity count binding is invalid")
    _validate_raw_plane(raw)
    _validate_evidence_plane(evidence, candidate=candidate)
    _validate_receipt(receipt)


def write_p5_gliner2_ner_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    request: P5Gliner2NerRequest,
    result: P5Gliner2NerResult,
) -> P5Gliner2NerArtifactWriteResult:
    """Persist five isolated planes and require complete artifact accounting."""

    _validate_manifest_identity("run_id", run_id)
    _validate_manifest_identity("task_id", task_id)
    if out_dir.exists() and any(out_dir.iterdir()):
        raise P5ProviderGateValidationError("GLiNER2 output directory must be empty")
    encoded = {
        "candidate": _encode_json(result.candidate_payload, plane_name="candidate"),
        "raw": _encode_json(result.raw_payload, plane_name="raw"),
        "evidence": _encode_json(result.evidence_payload, plane_name="evidence"),
        "public": _encode_json(result.public_projection, plane_name="public projection"),
        "receipt": _encode_json(result.receipt_payload, plane_name="receipt"),
    }
    snapshot = P5Gliner2NerResult(
        candidate_payload=_decode_json_object(encoded["candidate"], plane_name="candidate"),
        raw_payload=_decode_json_object(encoded["raw"], plane_name="raw"),
        evidence_payload=_decode_json_object(encoded["evidence"], plane_name="evidence"),
        public_projection=_decode_json_object(encoded["public"], plane_name="public projection"),
        receipt_payload=_decode_json_object(encoded["receipt"], plane_name="receipt"),
    )
    validate_p5_gliner2_ner_result_binding_v1(request=request, result=snapshot)
    out_dir.mkdir(parents=True, exist_ok=True)
    candidate_path = _write_json(out_dir / P5_GLINER2_NER_CANDIDATE_FILENAME, encoded["candidate"])
    raw_path = _write_json(out_dir / P5_GLINER2_NER_RAW_FILENAME, encoded["raw"])
    evidence_path = _write_json(out_dir / P5_GLINER2_NER_EVIDENCE_FILENAME, encoded["evidence"])
    public_path = _write_json(
        out_dir / P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME, encoded["public"]
    )
    receipt_path = _write_json(out_dir / P5_GLINER2_NER_RECEIPT_FILENAME, encoded["receipt"])
    source_text_sha256 = cast("str", snapshot.candidate_payload["source_text_sha256"])
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        flow_kind="uns",
        profile="operator",
        source_ref={
            "schema_version": 1,
            "source_uri": None,
            "source_sha256": source_text_sha256,
            "source_id": request.source_ref,
            "source_kind": "public_element_text_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_gliner2_ner_candidate",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=raw_path,
                artifact_kind="p5_gliner2_ner_raw",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_gliner2_ner_evidence",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_path,
                artifact_kind="p5_gliner2_ner_public_safe_projection",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_gliner2_ner_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_GLINER2_NER_PHASE,
            "candidate_only": True,
            "entity_material_public": False,
            "model_download_authority_granted": False,
        },
    )
    decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(decoded, Mapping):
        raise P5ProviderGateExecutionError("GLiNER2 artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("GLiNER2 output contains unregistered artifacts")
    return P5Gliner2NerArtifactWriteResult(
        out_dir=out_dir,
        candidate_path=candidate_path,
        raw_path=raw_path,
        evidence_path=evidence_path,
        public_projection_path=public_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _invocation_request(
    *,
    config: P5Gliner2NerGateConfig,
    request: P5Gliner2NerRequest,
) -> Gliner2NerInvocationRequest:
    public_element = _validate_request(request)
    text = public_element["text"]
    invocation = Gliner2NerInvocationRequest(
        source_ref=request.source_ref,
        source_element_ref=public_element["element_id"],
        text=text,
        text_sha256=_sha256_text(text),
        schema=gliner2_entity_schema_v1(request.entity_types),
        threshold=float(config.threshold),
    )
    validate_gliner2_ner_invocation_request_v1(invocation, limits=config.limits)
    return invocation


def _validate_request(request: P5Gliner2NerRequest) -> PublicElementV1:
    if (
        type(request.source_ref) is not str
        or not _SAFE_REF_RE.fullmatch(request.source_ref)
        or not request.source_ref.startswith("source:")
        or _SECRET_REF_RE.search(request.source_ref)
        or _WINDOWS_ABSOLUTE_PATH_RE.match(request.source_ref)
        or ".." in request.source_ref.split("/")
    ):
        raise P5ProviderGateValidationError("GLiNER2 source_ref is invalid")
    try:
        element = validate_public_element_v1(request.public_element)
    except (TypeError, ValueError) as exc:
        raise P5ProviderGateValidationError("GLiNER2 PublicElementV1 input is invalid") from exc
    try:
        gliner2_entity_schema_v1(request.entity_types)
    except Gliner2NerCandidateValidationError as exc:
        raise P5ProviderGateValidationError("GLiNER2 entity schema is invalid") from exc
    return element


def _local_provider_from_config(config: P5Gliner2NerGateConfig) -> LocalGliner2NerProvider:
    runtime_python = resolve_gliner2_ner_external_path_v1(
        config.runtime_python,
        env_name=GLINER2_NER_RUNTIME_PYTHON_ENV,
    )
    model_root = resolve_gliner2_ner_external_path_v1(
        config.model_root,
        env_name=GLINER2_NER_MODEL_ROOT_ENV,
    )
    temp_root = resolve_gliner2_ner_external_path_v1(
        config.temp_root,
        env_name=GLINER2_NER_TEMP_ROOT_ENV,
    )
    return LocalGliner2NerProvider(
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        model_revision=config.model_revision,
        expected_model_tree_sha256=config.expected_model_tree_sha256,
        expected_gliner2_version=config.expected_gliner2_version,
        expected_transformers_version=config.expected_transformers_version,
        expected_torch_version=config.expected_torch_version,
        timeout_ms=config.timeout_ms,
        limits=config.limits,
    )


def _build_result(
    *,
    request: Gliner2NerInvocationRequest,
    invocation: Gliner2NerInvocationResult,
) -> P5Gliner2NerResult:
    candidate = build_gliner2_ner_candidate_v1(request=request, invocation=invocation)
    candidate_id = cast("str", candidate["candidate_id"])
    candidate_sha256 = _sha256_json(candidate)
    raw_entities = [
        {
            "entity_type": span.entity_type,
            "text": span.text,
            "start": span.start,
            "end": span.end,
            "confidence": span.confidence,
        }
        for span in invocation.entities
    ]
    raw: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "provider_raw_normalized",
        "candidate_id": candidate_id,
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "raw_output_sha256": invocation.raw_output_sha256,
        "source_text_sha256": request.text_sha256,
        "schema_sha256": invocation.schema_sha256,
        "entities": raw_entities,
        "visibility": "internal",
    }
    runtime = invocation.runtime_profile
    runtime_payload = _runtime_profile_payload(runtime)
    runtime_sha256 = _sha256_json(runtime_payload)
    evidence: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "candidate_evidence",
        "candidate_id": candidate_id,
        "candidate_sha256": candidate_sha256,
        "raw_output_sha256": invocation.raw_output_sha256,
        "source_ref": request.source_ref,
        "source_element_ref": request.source_element_ref,
        "source_text_sha256": request.text_sha256,
        "schema_sha256": invocation.schema_sha256,
        "entity_count": len(invocation.entities),
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "provider_profile": GLINER2_NER_PROFILE,
        "model_id": runtime.model_id,
        "model_revision": runtime.model_revision,
        "model_tree_sha256": runtime.model_tree_sha256,
        "runtime_profile": runtime_payload,
        "runtime_profile_sha256": runtime_sha256,
        "license_id": P5_GLINER2_NER_LICENSE_ID,
        "safety_profile": P5_GLINER2_NER_SAFETY_PROFILE,
        "network_guard_scope": P5_GLINER2_NER_NETWORK_GUARD_SCOPE,
        "authority": {
            "network": False,
            "model_download": False,
            "GPU": False,
            "public_entity_material": False,
        },
        "quality_status": "semantic_quality_not_proven",
        "visibility": "evidence",
    }
    public: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "projection_kind": "entity_candidate_content_free_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_ner_provider",
        "truth_status": "candidate_not_truth",
        "private_material_omitted": True,
        "public_output_available": False,
    }
    receipt: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "provider_receipt",
        "gate_status": "candidate_emitted",
        "provider_executed": True,
        "candidate_id": candidate_id,
        "source_element_ref": request.source_element_ref,
        "entity_count": len(invocation.entities),
        "entity_material_visibility": "internal",
        "public_projection_content_free": True,
        "DocTree_written": False,
        "field_extraction_performed": False,
        "semantic_quality_proven": False,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "GPU_authority_granted": False,
        "visibility": "evidence",
    }
    return P5Gliner2NerResult(
        candidate_payload=candidate,
        raw_payload=raw,
        evidence_payload=evidence,
        public_projection=public,
        receipt_payload=receipt,
    )


def _validate_raw_plane(payload: Mapping[str, object]) -> None:
    expected: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "provider_raw_normalized",
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "visibility": "internal",
    }
    for name, value in expected.items():
        if payload.get(name) != value or type(payload.get(name)) is not type(value):
            raise P5ProviderGateValidationError(f"GLiNER2 raw plane {name} is invalid")


def _validate_evidence_plane(
    payload: Mapping[str, object],
    *,
    candidate: Mapping[str, object],
) -> None:
    expected: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "candidate_evidence",
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "provider_profile": GLINER2_NER_PROFILE,
        "model_id": GLINER2_NER_MODEL_ID,
        "license_id": P5_GLINER2_NER_LICENSE_ID,
        "safety_profile": P5_GLINER2_NER_SAFETY_PROFILE,
        "network_guard_scope": P5_GLINER2_NER_NETWORK_GUARD_SCOPE,
        "quality_status": "semantic_quality_not_proven",
        "visibility": "evidence",
    }
    for name, value in expected.items():
        if payload.get(name) != value or type(payload.get(name)) is not type(value):
            raise P5ProviderGateValidationError(f"GLiNER2 evidence {name} is invalid")
    if payload.get("model_revision") != candidate.get("model_revision") or payload.get(
        "model_tree_sha256"
    ) != candidate.get("model_tree_sha256"):
        raise P5ProviderGateValidationError("GLiNER2 model evidence is not bound")
    runtime = payload.get("runtime_profile")
    if not _is_exact_object(runtime) or frozenset(runtime) != _RUNTIME_PROFILE_FIELDS:
        raise P5ProviderGateValidationError("GLiNER2 runtime evidence fields are invalid")
    for name in (
        "provider_version",
        "gliner2_version",
        "transformers_version",
        "torch_version",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    ):
        if not isinstance(runtime[name], str) or not runtime[name]:
            raise P5ProviderGateValidationError("GLiNER2 runtime evidence is invalid")
    for name in (
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "cuda_runtime_operational",
    ):
        if type(runtime[name]) is not bool:
            raise P5ProviderGateValidationError("GLiNER2 runtime evidence is invalid")
    if (
        runtime["provider_version"] != "1"
        or runtime["model_id"] != GLINER2_NER_MODEL_ID
        or runtime["network_guard_installed_before_site"] is not True
        or runtime["python_network_guard_operational"] is not True
        or runtime["cuda_runtime_operational"] is not False
        or runtime["model_revision"] != payload.get("model_revision")
        or runtime["model_tree_sha256"] != payload.get("model_tree_sha256")
    ):
        raise P5ProviderGateValidationError("GLiNER2 runtime evidence policy is invalid")
    if payload.get("runtime_profile_sha256") != _sha256_json(runtime):
        raise P5ProviderGateValidationError("GLiNER2 runtime evidence is invalid")
    if candidate.get("runtime_profile_sha256") != payload.get("runtime_profile_sha256"):
        raise P5ProviderGateValidationError("GLiNER2 runtime profile is not bound")
    authority = payload.get("authority")
    if not _strict_json_equal(
        authority,
        {"network": False, "model_download": False, "GPU": False, "public_entity_material": False},
    ):
        raise P5ProviderGateValidationError("GLiNER2 authority evidence is invalid")


def _validate_receipt(payload: Mapping[str, object]) -> None:
    expected: dict[str, object] = {
        "schema_version": 1,
        "phase": P5_GLINER2_NER_PHASE,
        "plane": "provider_receipt",
        "gate_status": "candidate_emitted",
        "provider_executed": True,
        "entity_material_visibility": "internal",
        "public_projection_content_free": True,
        "DocTree_written": False,
        "field_extraction_performed": False,
        "semantic_quality_proven": False,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "GPU_authority_granted": False,
        "visibility": "evidence",
    }
    for name, value in expected.items():
        if payload.get(name) != value or type(payload.get(name)) is not type(value):
            raise P5ProviderGateValidationError(f"GLiNER2 receipt {name} is invalid")


def _runtime_profile_payload(profile: Gliner2NerRuntimeProfile) -> dict[str, object]:
    return {
        "provider_version": profile.provider_version,
        "gliner2_version": profile.gliner2_version,
        "transformers_version": profile.transformers_version,
        "torch_version": profile.torch_version,
        "network_guard_installed_before_site": profile.network_guard_installed_before_site,
        "python_network_guard_operational": profile.python_network_guard_operational,
        "cuda_runtime_operational": profile.cuda_runtime_operational,
        "model_id": profile.model_id,
        "model_revision": profile.model_revision,
        "model_tree_sha256": profile.model_tree_sha256,
    }


def _validate_runtime_against_config(
    profile: Gliner2NerRuntimeProfile,
    *,
    config: P5Gliner2NerGateConfig,
) -> None:
    expected = (
        config.expected_provider_version,
        config.expected_gliner2_version,
        config.expected_transformers_version,
        config.expected_torch_version,
        GLINER2_NER_MODEL_ID,
        config.model_revision,
        config.expected_model_tree_sha256,
        True,
        True,
        False,
    )
    observed = (
        profile.provider_version,
        profile.gliner2_version,
        profile.transformers_version,
        profile.torch_version,
        profile.model_id,
        profile.model_revision,
        profile.model_tree_sha256,
        profile.network_guard_installed_before_site,
        profile.python_network_guard_operational,
        profile.cuda_runtime_operational,
    )
    if observed != expected:
        raise P5ProviderGateExecutionError("GLiNER2 runtime profile is not approved")


def _validate_limits(limits: Gliner2NerLimits) -> None:
    defaults = default_gliner2_ner_limits_v1()
    bounds = (
        (limits.max_input_chars, 1, defaults.max_input_chars),
        (limits.max_input_bytes, 1, defaults.max_input_bytes),
        (limits.max_schema_labels, 1, 14),
        (limits.max_entities, 1, defaults.max_entities),
        (limits.max_worker_output_bytes, 1024, 32_000_000),
        (limits.max_model_tree_entries, 1, 1_000_000),
        (limits.max_model_tree_bytes, 1, 1024 * 1024 * 1024 * 1024),
    )
    if any(type(value) is not int or not lower <= value <= upper for value, lower, upper in bounds):
        raise P5ProviderGateValidationError("GLiNER2 limits are invalid")


def _validate_manifest_identity(name: str, value: object) -> None:
    if not isinstance(value, str) or not _MANIFEST_ID_RE.fullmatch(value):
        raise P5ProviderGateValidationError(f"GLiNER2 {name} is invalid")


def _encode_json(payload: Mapping[str, object], *, plane_name: str) -> str:
    try:
        return (
            json.dumps(
                payload,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
                allow_nan=False,
            )
            + "\n"
        )
    except (TypeError, ValueError) as exc:
        raise P5ProviderGateValidationError(
            f"GLiNER2 {plane_name} is not JSON serializable"
        ) from exc


def _decode_json_object(encoded: str, *, plane_name: str) -> dict[str, object]:
    try:
        decoded: object = json.loads(encoded)
    except json.JSONDecodeError as exc:
        raise P5ProviderGateValidationError(f"GLiNER2 {plane_name} snapshot is invalid") from exc
    if not _is_exact_object(decoded):
        raise P5ProviderGateValidationError(f"GLiNER2 {plane_name} must be an object")
    return decoded


def _write_json(path: Path, encoded: str) -> Path:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    temporary.replace(path)
    return path


def _strict_json_equal(actual: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        if not _is_exact_object(actual):
            return False
        actual_mapping = cast("Mapping[object, object]", actual)
        expected_mapping = cast("Mapping[object, object]", expected)
        return set(actual_mapping) == set(expected_mapping) and all(
            _strict_json_equal(actual_mapping[key], value)
            for key, value in expected_mapping.items()
        )
    if isinstance(expected, list):
        expected_list = cast("list[object]", expected)
        if not _is_exact_array(actual) or len(actual) != len(expected_list):
            return False
        return all(
            _strict_json_equal(left, right)
            for left, right in zip(actual, expected_list, strict=True)
        )
    return type(actual) is type(expected) and actual == expected


def _is_exact_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_array(value: object) -> TypeGuard[list[object]]:
    return type(value) is list


def _canonical_json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


__all__ = [
    "P5_GLINER2_NER_CANDIDATE_FILENAME",
    "P5_GLINER2_NER_EVIDENCE_FILENAME",
    "P5_GLINER2_NER_PHASE",
    "P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME",
    "P5_GLINER2_NER_RAW_FILENAME",
    "P5_GLINER2_NER_RECEIPT_FILENAME",
    "P5Gliner2NerArtifactWriteResult",
    "P5Gliner2NerGateConfig",
    "P5Gliner2NerRequest",
    "P5Gliner2NerResult",
    "default_p5_gliner2_ner_gate_config_v1",
    "enabled_p5_gliner2_ner_gate_config_v1",
    "run_p5_gliner2_ner_candidate_v1",
    "validate_p5_gliner2_ner_gate_config_v1",
    "validate_p5_gliner2_ner_public_projection_v1",
    "validate_p5_gliner2_ner_result_binding_v1",
    "write_p5_gliner2_ner_artifacts_v1",
]

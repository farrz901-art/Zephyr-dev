"""Qwen-VL candidate evidence gate for Kernel-P Phase5 P5-G05."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, TypeGuard, cast

from uns_stream.qwen_vl_candidate import (
    QWEN_VL_PROFILES,
    QWEN_VL_PROVIDER_ID,
    LocalQwenVlProvider,
    QwenVlCandidateExecutionError,
    QwenVlCandidateKind,
    QwenVlCandidateLimits,
    QwenVlCandidateTimeoutError,
    QwenVlCandidateValidationError,
    QwenVlInvocationRequest,
    QwenVlRuntimeProfile,
    QwenVlTargetKind,
    build_qwen_vl_candidate_v1,
    default_qwen_vl_candidate_limits_v1,
    qwen_vl_prompt_template_sha256_v1,
    resolve_qwen_vl_external_path_v1,
    validate_qwen_vl_candidate_v1,
    validate_qwen_vl_invocation_request_v1,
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
from zephyr_ingest._internal.p5_mineru_candidate import (
    P5MineruRequest,
    validate_p5_mineru_result_binding_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
    P5ProviderGateTimeoutError,
    P5ProviderGateValidationError,
)
from zephyr_ingest._internal.p5_table_layout_candidate import (
    table_layout_request_from_p5_mineru_result_v1,
    validate_p5_table_layout_result_binding_v1,
)

P5_QWEN_VL_SCHEMA_VERSION: Final[int] = 1
P5_QWEN_VL_PHASE: Final[str] = "Kernel-P-Phase5-P5-G05"
P5_QWEN_VL_CANDIDATE_FILENAME: Final[str] = "p5_qwen_vl_candidate.json"
P5_QWEN_VL_EVIDENCE_FILENAME: Final[str] = "p5_qwen_vl_evidence.json"
P5_QWEN_VL_PUBLIC_PROJECTION_FILENAME: Final[str] = "p5_qwen_vl_public_projection.json"
P5_QWEN_VL_RECEIPT_FILENAME: Final[str] = "p5_qwen_vl_receipt.json"
P5_QWEN_VL_LICENSE_ID: Final[str] = "Apache-2.0"
P5_QWEN_VL_SAFETY_PROFILE: Final[str] = "candidate-evidence-only-v1"
P5_QWEN_VL_NETWORK_GUARD_SCOPE: Final[str] = "python_pre_site_socket_audit_offline_v2"

_PROFILE_MODEL_IDS: Final[Mapping[str, str]] = {
    "qwen2.5-vl-local": "Qwen/Qwen2.5-VL-7B-Instruct",
    "qwen3-vl-local": "Qwen/Qwen3-VL-8B-Instruct",
}
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MANIFEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_PUBLIC_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "truth_status",
        "candidate_kind",
        "target_kind",
        "prompt_injection_markers_present",
        "fact_like_markers_present",
        "private_material_omitted",
        "public_output_available",
    }
)


@dataclass(frozen=True, slots=True)
class P5QwenVlGateConfig:
    """Fail-closed policy for one approved external Qwen-VL asset tree."""

    enabled: bool = False
    provider_profile: str = "qwen2.5-vl-local"
    model_id: str = "Qwen/Qwen2.5-VL-7B-Instruct"
    model_revision: str = "operator-pinned"
    expected_model_tree_sha256: str = ""
    expected_provider_version: str = "2"
    expected_transformers_version: str = ""
    expected_torch_version: str = ""
    runtime_python: Path | None = None
    model_root: Path | None = None
    temp_root: Path | None = None
    license_id: str = P5_QWEN_VL_LICENSE_ID
    safety_profile: str = P5_QWEN_VL_SAFETY_PROFILE
    allow_network: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    timeout_ms: int = 300_000
    limits: QwenVlCandidateLimits = field(default_factory=default_qwen_vl_candidate_limits_v1)
    max_result_payload_chars: int = 128_000


@dataclass(frozen=True, slots=True)
class P5QwenVlTargetRequest:
    """Selected G04 target to enrich without promoting model output to truth."""

    candidate_kind: QwenVlCandidateKind
    target_kind: QwenVlTargetKind
    target_ref: str


@dataclass(frozen=True, slots=True)
class P5QwenVlArtifactWriteResult:
    """Persisted G05 planes and validated artifact accounting."""

    out_dir: Path
    candidate_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_qwen_vl_gate_config_v1() -> P5QwenVlGateConfig:
    """Return a disabled config with no runtime, network, download, or GPU authority."""

    return P5QwenVlGateConfig()


def enabled_p5_qwen_vl_gate_config_v1(
    *,
    provider_profile: str,
    model_revision: str,
    expected_model_tree_sha256: str,
    expected_transformers_version: str,
    expected_torch_version: str,
    runtime_python: Path | None = None,
    model_root: Path | None = None,
    temp_root: Path | None = None,
    allow_gpu: bool = False,
    timeout_ms: int = 300_000,
    limits: QwenVlCandidateLimits | None = None,
    max_result_payload_chars: int = 128_000,
) -> P5QwenVlGateConfig:
    """Enable one pinned local profile; paths remain in the external runtime plane."""

    model_id = _PROFILE_MODEL_IDS.get(provider_profile)
    if model_id is None:
        raise P5ProviderGateValidationError("Qwen-VL provider profile is not registered")
    return P5QwenVlGateConfig(
        enabled=True,
        provider_profile=provider_profile,
        model_id=model_id,
        model_revision=model_revision,
        expected_model_tree_sha256=expected_model_tree_sha256,
        expected_transformers_version=expected_transformers_version,
        expected_torch_version=expected_torch_version,
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        allow_gpu=allow_gpu,
        timeout_ms=timeout_ms,
        limits=limits or default_qwen_vl_candidate_limits_v1(),
        max_result_payload_chars=max_result_payload_chars,
    )


def validate_p5_qwen_vl_gate_config_v1(config: P5QwenVlGateConfig) -> P5QwenVlGateConfig:
    """Validate exact authority and reject profile/model drift before execution."""

    if type(config.enabled) is not bool or type(config.allow_gpu) is not bool:
        raise P5ProviderGateValidationError("Qwen-VL gate booleans are invalid")
    if config.allow_network or config.allow_model_download:
        raise P5ProviderGateBlockedError("Qwen-VL network and download authority is forbidden")
    if config.provider_profile not in QWEN_VL_PROFILES:
        raise P5ProviderGateValidationError("Qwen-VL provider profile is not registered")
    if config.model_id != _PROFILE_MODEL_IDS.get(config.provider_profile):
        raise P5ProviderGateValidationError("Qwen-VL profile/model binding is invalid")
    if config.license_id != P5_QWEN_VL_LICENSE_ID:
        raise P5ProviderGateValidationError("Qwen-VL license identity is not registered")
    if config.safety_profile != P5_QWEN_VL_SAFETY_PROFILE:
        raise P5ProviderGateValidationError("Qwen-VL safety profile is not registered")
    if not config.model_revision or len(config.model_revision) > 128:
        raise P5ProviderGateValidationError("Qwen-VL model revision is invalid")
    if config.enabled and not _SHA256_RE.fullmatch(config.expected_model_tree_sha256):
        raise P5ProviderGateValidationError("Qwen-VL model tree hash is required")
    if config.expected_provider_version != "2":
        raise P5ProviderGateValidationError("Qwen-VL provider version is not registered")
    if config.enabled and any(
        not 1 <= len(value) <= 128
        for value in (config.expected_transformers_version, config.expected_torch_version)
    ):
        raise P5ProviderGateValidationError("Qwen-VL runtime versions must be pinned")
    if not config.enabled and config.allow_gpu:
        raise P5ProviderGateBlockedError("disabled Qwen-VL config cannot grant GPU authority")
    if type(config.timeout_ms) is not int or not 1_000 <= config.timeout_ms <= 900_000:
        raise P5ProviderGateValidationError("Qwen-VL timeout_ms is outside the accepted bound")
    if (
        type(config.max_result_payload_chars) is not int
        or not 4_096 <= config.max_result_payload_chars <= 1_000_000
    ):
        raise P5ProviderGateValidationError(
            "Qwen-VL max_result_payload_chars is outside the accepted bound"
        )
    _validate_limits(config.limits)
    return config


def run_p5_qwen_vl_candidate_v1(
    *,
    config: P5QwenVlGateConfig,
    mineru_request: P5MineruRequest,
    mineru_result: P5ProviderGateResult,
    table_layout_result: P5ProviderGateResult,
    target: P5QwenVlTargetRequest,
) -> P5ProviderGateResult:
    """Run one image candidate only after validating complete G03/G04 lineage."""

    config = validate_p5_qwen_vl_gate_config_v1(config)
    if not config.enabled:
        raise P5ProviderGateBlockedError("Qwen-VL candidate gate is disabled by default")
    table_request = table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    validate_p5_table_layout_result_binding_v1(
        request=table_request,
        result=table_layout_result,
    )
    validate_p5_mineru_result_binding_v1(request=mineru_request, result=mineru_result)
    if mineru_request.media_type != "image/png":
        raise P5ProviderGateValidationError("Qwen-VL selected path requires image/png")
    input_sha256 = hashlib.sha256(mineru_request.document_bytes).hexdigest()
    if input_sha256 != table_request.input_sha256:
        raise P5ProviderGateValidationError("Qwen-VL upstream input hash is inconsistent")
    page_ref = _validate_target(target, table_layout_result.candidate_payload)
    prompt_sha256 = qwen_vl_prompt_template_sha256_v1(target.candidate_kind)
    invocation_request = QwenVlInvocationRequest(
        image_bytes=mineru_request.document_bytes,
        image_sha256=input_sha256,
        media_type="image/png",
        source_ref=table_request.source_ref,
        artifact_ref=table_request.artifact_ref,
        page_ref=page_ref,
        target_ref=target.target_ref,
        target_kind=target.target_kind,
        candidate_kind=target.candidate_kind,
        prompt_template_sha256=prompt_sha256,
    )
    try:
        validate_qwen_vl_invocation_request_v1(invocation_request, limits=config.limits)
    except QwenVlCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen-VL invocation request is invalid") from exc
    selected_provider = _local_provider_from_config(config)
    try:
        invocation = selected_provider.invoke(invocation_request)
    except QwenVlCandidateTimeoutError as exc:
        raise P5ProviderGateTimeoutError("Qwen-VL candidate exceeded its hard timeout") from exc
    except QwenVlCandidateExecutionError as exc:
        raise P5ProviderGateExecutionError("Qwen-VL candidate execution failed") from exc
    except QwenVlCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen-VL candidate input or output is invalid") from exc
    _validate_runtime_profile(config=config, profile=invocation.runtime_profile)
    table_candidate_sha256 = _sha256_json(table_layout_result.candidate_payload)
    try:
        candidate = build_qwen_vl_candidate_v1(
            invocation=invocation,
            provider_profile=config.provider_profile,
            candidate_kind=target.candidate_kind,
            source_ref=table_request.source_ref,
            artifact_ref=table_request.artifact_ref,
            media_type="image/png",
            page_ref=page_ref,
            target_ref=target.target_ref,
            target_kind=target.target_kind,
            upstream_mineru_candidate_ref=table_request.provider_candidate_ref,
            upstream_table_layout_candidate_ref=cast(
                "str", table_layout_result.candidate_payload["candidate_id"]
            ),
            upstream_table_layout_sha256=table_candidate_sha256,
        )
    except QwenVlCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen-VL candidate binding is invalid") from exc
    result = _build_result(
        config=config,
        mineru_request=mineru_request,
        table_layout_result=table_layout_result,
        target=target,
        runtime_profile=invocation.runtime_profile,
        candidate=candidate,
    )
    validate_p5_qwen_vl_result_binding_v1(
        config=config,
        mineru_request=mineru_request,
        mineru_result=mineru_result,
        table_layout_result=table_layout_result,
        target=target,
        result=result,
    )
    total_chars = sum(
        len(_canonical_json(payload))
        for payload in (
            result.candidate_payload,
            result.evidence_payload,
            result.public_projection,
            result.receipt_payload,
        )
    )
    if total_chars > config.max_result_payload_chars:
        raise P5ProviderGateValidationError("Qwen-VL result exceeds max_result_payload_chars")
    return result


def _build_result(
    *,
    config: P5QwenVlGateConfig,
    mineru_request: P5MineruRequest,
    table_layout_result: P5ProviderGateResult,
    target: P5QwenVlTargetRequest,
    runtime_profile: QwenVlRuntimeProfile,
    candidate: Mapping[str, object],
) -> P5ProviderGateResult:
    candidate_id = cast("str", candidate["candidate_id"])
    candidate_sha256 = _sha256_json(candidate)
    runtime_profile_payload = _runtime_profile_payload(runtime_profile)
    risk_flags = cast("Mapping[str, object]", candidate["risk_flags"])
    table_candidate = table_layout_result.candidate_payload
    evidence = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "evidence_id": f"p5g05-evidence-{_sha256_json([candidate_id, candidate_sha256])[:24]}",
        "candidate_id": candidate_id,
        "visibility": "internal",
        "source_ref": candidate["source_ref"],
        "artifact_ref": candidate["artifact_ref"],
        "task_ref": mineru_request.task_ref,
        "input_sha256": candidate["image_sha256"],
        "candidate_sha256": candidate_sha256,
        "raw_output_sha256": candidate["raw_output_sha256"],
        "runtime_profile": runtime_profile_payload,
        "runtime_profile_sha256": candidate["runtime_profile_sha256"],
        "network_guard_scope": P5_QWEN_VL_NETWORK_GUARD_SCOPE,
        "network_guard_installed_before_site": (
            runtime_profile.network_guard_installed_before_site
        ),
        "python_network_guard_operational": runtime_profile.python_network_guard_operational,
        "os_network_isolation_proven": False,
        "total_operation_deadline_enforced": True,
        "model_tree_entry_cap": config.limits.max_model_tree_entries,
        "model_tree_byte_cap": config.limits.max_model_tree_bytes,
        "provider_profile": config.provider_profile,
        "model_id": config.model_id,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "license_id": config.license_id,
        "license_status": "operator_approved_external_asset",
        "safety_profile": config.safety_profile,
        "upstream_mineru_candidate_ref": candidate["upstream_mineru_candidate_ref"],
        "upstream_mineru_input_sha256": candidate["image_sha256"],
        "upstream_table_layout_candidate_ref": table_candidate["candidate_id"],
        "upstream_table_layout_sha256": candidate["upstream_table_layout_sha256"],
        "target_ref": target.target_ref,
        "target_kind": target.target_kind,
        "prompt_template_sha256": candidate["prompt_template_sha256"],
        "risk_summary": dict(risk_flags),
        "raw_provider_output_included": False,
        "runtime_profile_status": "worker_reported_hash_bound",
    }
    public = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "projection_kind": "qwen_vl_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_visual_enrichment_provider",
        "truth_status": "candidate_not_truth",
        "candidate_kind": target.candidate_kind,
        "target_kind": target.target_kind,
        "prompt_injection_markers_present": risk_flags["prompt_injection_markers_present"],
        "fact_like_markers_present": risk_flags["fact_like_markers_present"],
        "private_material_omitted": True,
        "public_output_available": False,
    }
    receipt = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "receipt_kind": "qwen_vl_candidate_execution_receipt",
        "candidate_id": candidate_id,
        "provider_id": QWEN_VL_PROVIDER_ID,
        "ok": True,
        "candidate_only": True,
        "upstream_mineru_consumed": True,
        "upstream_table_layout_consumed": True,
        "provider_execution_performed": True,
        "external_model_assets_used": True,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "network_guard_scope": P5_QWEN_VL_NETWORK_GUARD_SCOPE,
        "network_guard_installed_before_site": (
            runtime_profile.network_guard_installed_before_site
        ),
        "python_network_guard_operational": runtime_profile.python_network_guard_operational,
        "os_network_isolation_proven": False,
        "total_operation_deadline_enforced": True,
        "model_tree_entry_cap": config.limits.max_model_tree_entries,
        "model_tree_byte_cap": config.limits.max_model_tree_bytes,
        "gpu_authority_granted": config.allow_gpu,
        "caps_enforced": True,
        "public_output_written": False,
        "DocTree_reconciliation_performed": False,
        "description_factuality_validated": False,
    }
    return P5ProviderGateResult(
        candidate_payload=candidate,
        evidence_payload=evidence,
        public_projection=public,
        receipt_payload=receipt,
    )


def validate_p5_qwen_vl_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate the closed public-safe summary without exposing model text or paths."""

    if not _is_exact_json_object(payload) or frozenset(payload) != _PUBLIC_FIELDS:
        raise P5ProviderGateValidationError("Qwen-VL public projection fields are invalid")
    expected = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "projection_kind": "qwen_vl_candidate_public_safe_summary",
        "provider_class": "candidate_visual_enrichment_provider",
        "truth_status": "candidate_not_truth",
        "private_material_omitted": True,
        "public_output_available": False,
    }
    for name, value in expected.items():
        if not _strict_json_equal(payload.get(name), value):
            raise P5ProviderGateValidationError(f"Qwen-VL public projection {name} is invalid")
    candidate_id = payload.get("candidate_id")
    if not isinstance(candidate_id, str) or not candidate_id.startswith("p5g05-candidate-"):
        raise P5ProviderGateValidationError("Qwen-VL public candidate_id is invalid")
    if payload.get("candidate_kind") not in (
        "image_description",
        "table_description",
        "visual_repair",
    ) or payload.get("target_kind") not in ("page", "region", "table"):
        raise P5ProviderGateValidationError("Qwen-VL public candidate target is invalid")
    if any(
        type(payload.get(name)) is not bool
        for name in ("prompt_injection_markers_present", "fact_like_markers_present")
    ):
        raise P5ProviderGateValidationError("Qwen-VL public risk markers are invalid")
    return payload


def validate_p5_qwen_vl_result_binding_v1(
    *,
    config: P5QwenVlGateConfig,
    mineru_request: P5MineruRequest,
    mineru_result: P5ProviderGateResult,
    table_layout_result: P5ProviderGateResult,
    target: P5QwenVlTargetRequest,
    result: P5ProviderGateResult,
) -> None:
    """Reconstruct every G05 plane from accepted G03/G04 lineage."""

    config = validate_p5_qwen_vl_gate_config_v1(config)
    table_request = table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    validate_p5_table_layout_result_binding_v1(
        request=table_request,
        result=table_layout_result,
    )
    page_ref = _validate_target(target, table_layout_result.candidate_payload)
    try:
        candidate = validate_qwen_vl_candidate_v1(result.candidate_payload)
    except QwenVlCandidateValidationError as exc:
        raise P5ProviderGateValidationError("Qwen-VL candidate payload is invalid") from exc
    table_candidate = table_layout_result.candidate_payload
    expected_candidate_values = {
        "provider_profile": config.provider_profile,
        "model_id": config.model_id,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "source_ref": table_request.source_ref,
        "artifact_ref": table_request.artifact_ref,
        "image_sha256": table_request.input_sha256,
        "page_ref": page_ref,
        "target_ref": target.target_ref,
        "target_kind": target.target_kind,
        "candidate_kind": target.candidate_kind,
        "upstream_mineru_candidate_ref": table_request.provider_candidate_ref,
        "upstream_table_layout_candidate_ref": table_candidate["candidate_id"],
        "upstream_table_layout_sha256": _sha256_json(table_candidate),
        "prompt_template_sha256": qwen_vl_prompt_template_sha256_v1(target.candidate_kind),
    }
    if any(
        not _strict_json_equal(candidate.get(name), value)
        for name, value in expected_candidate_values.items()
    ):
        raise P5ProviderGateValidationError("Qwen-VL candidate upstream binding is invalid")
    evidence = result.evidence_payload
    runtime_profile = evidence.get("runtime_profile")
    if not _is_exact_json_object(runtime_profile):
        raise P5ProviderGateValidationError("Qwen-VL runtime profile is invalid")
    if _sha256_json(runtime_profile) != candidate["runtime_profile_sha256"]:
        raise P5ProviderGateValidationError("Qwen-VL runtime profile hash is invalid")
    _validate_runtime_profile_mapping(config=config, profile=runtime_profile)
    candidate_id = candidate["candidate_id"]
    candidate_sha256 = _sha256_json(candidate)
    expected_evidence = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "evidence_id": f"p5g05-evidence-{_sha256_json([candidate_id, candidate_sha256])[:24]}",
        "candidate_id": candidate_id,
        "visibility": "internal",
        "source_ref": candidate["source_ref"],
        "artifact_ref": candidate["artifact_ref"],
        "task_ref": mineru_request.task_ref,
        "input_sha256": candidate["image_sha256"],
        "candidate_sha256": candidate_sha256,
        "raw_output_sha256": candidate["raw_output_sha256"],
        "runtime_profile": dict(runtime_profile),
        "runtime_profile_sha256": candidate["runtime_profile_sha256"],
        "network_guard_scope": P5_QWEN_VL_NETWORK_GUARD_SCOPE,
        "network_guard_installed_before_site": True,
        "python_network_guard_operational": True,
        "os_network_isolation_proven": False,
        "total_operation_deadline_enforced": True,
        "model_tree_entry_cap": config.limits.max_model_tree_entries,
        "model_tree_byte_cap": config.limits.max_model_tree_bytes,
        "provider_profile": config.provider_profile,
        "model_id": config.model_id,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "license_id": config.license_id,
        "license_status": "operator_approved_external_asset",
        "safety_profile": config.safety_profile,
        "upstream_mineru_candidate_ref": candidate["upstream_mineru_candidate_ref"],
        "upstream_mineru_input_sha256": candidate["image_sha256"],
        "upstream_table_layout_candidate_ref": table_candidate["candidate_id"],
        "upstream_table_layout_sha256": candidate["upstream_table_layout_sha256"],
        "target_ref": target.target_ref,
        "target_kind": target.target_kind,
        "prompt_template_sha256": candidate["prompt_template_sha256"],
        "risk_summary": dict(cast("Mapping[str, object]", candidate["risk_flags"])),
        "raw_provider_output_included": False,
        "runtime_profile_status": "worker_reported_hash_bound",
    }
    if not _strict_json_equal(evidence, expected_evidence):
        raise P5ProviderGateValidationError("Qwen-VL evidence binding is invalid")
    public = validate_p5_qwen_vl_public_projection_v1(result.public_projection)
    expected_public = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "projection_kind": "qwen_vl_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_visual_enrichment_provider",
        "truth_status": "candidate_not_truth",
        "candidate_kind": target.candidate_kind,
        "target_kind": target.target_kind,
        "prompt_injection_markers_present": cast("Mapping[str, object]", candidate["risk_flags"])[
            "prompt_injection_markers_present"
        ],
        "fact_like_markers_present": cast("Mapping[str, object]", candidate["risk_flags"])[
            "fact_like_markers_present"
        ],
        "private_material_omitted": True,
        "public_output_available": False,
    }
    if not _strict_json_equal(public, expected_public):
        raise P5ProviderGateValidationError("Qwen-VL public projection binding is invalid")
    expected_receipt = {
        "schema_version": P5_QWEN_VL_SCHEMA_VERSION,
        "phase": P5_QWEN_VL_PHASE,
        "receipt_kind": "qwen_vl_candidate_execution_receipt",
        "candidate_id": candidate_id,
        "provider_id": QWEN_VL_PROVIDER_ID,
        "ok": True,
        "candidate_only": True,
        "upstream_mineru_consumed": True,
        "upstream_table_layout_consumed": True,
        "provider_execution_performed": True,
        "external_model_assets_used": True,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "network_guard_scope": P5_QWEN_VL_NETWORK_GUARD_SCOPE,
        "network_guard_installed_before_site": True,
        "python_network_guard_operational": True,
        "os_network_isolation_proven": False,
        "total_operation_deadline_enforced": True,
        "model_tree_entry_cap": config.limits.max_model_tree_entries,
        "model_tree_byte_cap": config.limits.max_model_tree_bytes,
        "gpu_authority_granted": config.allow_gpu,
        "caps_enforced": True,
        "public_output_written": False,
        "DocTree_reconciliation_performed": False,
        "description_factuality_validated": False,
    }
    if not _strict_json_equal(result.receipt_payload, expected_receipt):
        raise P5ProviderGateValidationError("Qwen-VL receipt binding is invalid")


def write_p5_qwen_vl_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    config: P5QwenVlGateConfig,
    mineru_request: P5MineruRequest,
    mineru_result: P5ProviderGateResult,
    table_layout_result: P5ProviderGateResult,
    target: P5QwenVlTargetRequest,
    result: P5ProviderGateResult,
) -> P5QwenVlArtifactWriteResult:
    """Persist all G05 planes and fail on contamination or incomplete accounting."""

    _validate_manifest_identity("run_id", run_id)
    _validate_manifest_identity("task_id", task_id)
    validate_p5_qwen_vl_result_binding_v1(
        config=config,
        mineru_request=mineru_request,
        mineru_result=mineru_result,
        table_layout_result=table_layout_result,
        target=target,
        result=result,
    )
    encoded_candidate = _encode_json(result.candidate_payload, plane_name="candidate")
    encoded_evidence = _encode_json(result.evidence_payload, plane_name="evidence")
    encoded_public = _encode_json(result.public_projection, plane_name="public projection")
    encoded_receipt = _encode_json(result.receipt_payload, plane_name="receipt")
    snapshot = P5ProviderGateResult(
        candidate_payload=_decode_json_object(encoded_candidate, plane_name="candidate"),
        evidence_payload=_decode_json_object(encoded_evidence, plane_name="evidence"),
        public_projection=_decode_json_object(encoded_public, plane_name="public projection"),
        receipt_payload=_decode_json_object(encoded_receipt, plane_name="receipt"),
    )
    validate_p5_qwen_vl_result_binding_v1(
        config=config,
        mineru_request=mineru_request,
        mineru_result=mineru_result,
        table_layout_result=table_layout_result,
        target=target,
        result=snapshot,
    )
    if out_dir.exists() and any(out_dir.iterdir()):
        raise P5ProviderGateExecutionError("Qwen-VL output directory is not empty")
    out_dir.mkdir(parents=True, exist_ok=True)
    candidate_path = _write_json(out_dir / P5_QWEN_VL_CANDIDATE_FILENAME, encoded_candidate)
    evidence_path = _write_json(out_dir / P5_QWEN_VL_EVIDENCE_FILENAME, encoded_evidence)
    public_path = _write_json(
        out_dir / P5_QWEN_VL_PUBLIC_PROJECTION_FILENAME,
        encoded_public,
    )
    receipt_path = _write_json(out_dir / P5_QWEN_VL_RECEIPT_FILENAME, encoded_receipt)
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        flow_kind="uns",
        profile="operator",
        source_ref={
            "schema_version": 1,
            "source_uri": None,
            "source_sha256": hashlib.sha256(mineru_request.document_bytes).hexdigest(),
            "source_id": cast("str", snapshot.candidate_payload["source_ref"]),
            "source_kind": "local_visual_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_qwen_vl_candidate",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_qwen_vl_evidence",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_path,
                artifact_kind="p5_qwen_vl_public_safe_projection",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_qwen_vl_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_QWEN_VL_PHASE,
            "candidate_only": True,
            "direct_public_output": False,
            "DocTree_reconciliation": False,
            "network_authority": False,
            "network_guard_scope": P5_QWEN_VL_NETWORK_GUARD_SCOPE,
            "network_guard_installed_before_site": True,
            "os_network_isolation_proven": False,
            "model_download_authority": False,
            "total_operation_deadline_enforced": True,
            "model_tree_entry_cap": config.limits.max_model_tree_entries,
            "model_tree_byte_cap": config.limits.max_model_tree_bytes,
        },
    )
    try:
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise P5ProviderGateExecutionError("Qwen-VL artifact manifest is invalid") from exc
    if not isinstance(decoded, dict):
        raise P5ProviderGateExecutionError("Qwen-VL artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("Qwen-VL output contains unregistered artifacts")
    return P5QwenVlArtifactWriteResult(
        out_dir=out_dir,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
        public_projection_path=public_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _local_provider_from_config(config: P5QwenVlGateConfig) -> LocalQwenVlProvider:
    runtime_python = resolve_qwen_vl_external_path_v1(
        config.runtime_python,
        env_name="ZEPHYR_QWEN_VL_RUNTIME_PYTHON",
    )
    model_root = resolve_qwen_vl_external_path_v1(
        config.model_root,
        env_name="ZEPHYR_QWEN_VL_MODEL_ROOT",
    )
    temp_root = resolve_qwen_vl_external_path_v1(
        config.temp_root,
        env_name="ZEPHYR_QWEN_VL_TEMP_ROOT",
    )
    return LocalQwenVlProvider(
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        provider_profile=config.provider_profile,
        model_id=config.model_id,
        model_revision=config.model_revision,
        expected_model_tree_sha256=config.expected_model_tree_sha256,
        timeout_ms=config.timeout_ms,
        allow_network=False,
        allow_model_download=False,
        allow_gpu=config.allow_gpu,
        limits=config.limits,
    )


def _validate_target(
    target: P5QwenVlTargetRequest,
    table_candidate: Mapping[str, object],
) -> str:
    if target.target_kind == "page":
        page_indices = cast("list[object]", table_candidate["page_indices"])
        for page_index in page_indices:
            page_ref = f"page:{page_index}"
            if page_ref == target.target_ref:
                return page_ref
    elif target.target_kind == "region":
        for value in cast("list[object]", table_candidate["layout_regions"]):
            region = cast("Mapping[str, object]", value)
            if region["region_id"] == target.target_ref:
                return cast("str", region["page_ref"])
    elif target.target_kind == "table":
        for value in cast("list[object]", table_candidate["table_candidates"]):
            table = cast("Mapping[str, object]", value)
            if table["table_id"] == target.target_ref:
                return cast("str", table["page_ref"])
    raise P5ProviderGateValidationError("Qwen-VL target is not present in G04 evidence")


def _validate_runtime_profile(
    *,
    config: P5QwenVlGateConfig,
    profile: QwenVlRuntimeProfile,
) -> None:
    if (
        profile.model_id != config.model_id
        or profile.model_revision != config.model_revision
        or profile.model_tree_sha256 != config.expected_model_tree_sha256
        or profile.provider_version != config.expected_provider_version
        or profile.transformers_version != config.expected_transformers_version
        or profile.torch_version != config.expected_torch_version
        or profile.network_guard_installed_before_site is not True
        or profile.python_network_guard_operational is not True
        or profile.cuda_runtime_operational is not config.allow_gpu
    ):
        raise P5ProviderGateValidationError("Qwen-VL runtime profile is not approved")


def _validate_runtime_profile_mapping(
    *,
    config: P5QwenVlGateConfig,
    profile: Mapping[str, object],
) -> None:
    expected_fields = frozenset(
        {
            "provider_version",
            "transformers_version",
            "torch_version",
            "network_guard_installed_before_site",
            "python_network_guard_operational",
            "cuda_runtime_operational",
            "cuda_device_name",
            "model_id",
            "model_revision",
            "model_tree_sha256",
        }
    )
    if frozenset(profile) != expected_fields:
        raise P5ProviderGateValidationError("Qwen-VL runtime profile fields are invalid")
    for name in ("provider_version", "transformers_version", "torch_version"):
        value = profile[name]
        if not isinstance(value, str) or not 1 <= len(value) <= 128:
            raise P5ProviderGateValidationError("Qwen-VL runtime profile version is invalid")
    device = profile["cuda_device_name"]
    if device is not None and (not isinstance(device, str) or not 1 <= len(device) <= 128):
        raise P5ProviderGateValidationError("Qwen-VL runtime device is invalid")
    expected = {
        "provider_version": config.expected_provider_version,
        "transformers_version": config.expected_transformers_version,
        "torch_version": config.expected_torch_version,
        "model_id": config.model_id,
        "model_revision": config.model_revision,
        "model_tree_sha256": config.expected_model_tree_sha256,
        "network_guard_installed_before_site": True,
        "python_network_guard_operational": True,
        "cuda_runtime_operational": config.allow_gpu,
    }
    if any(not _strict_json_equal(profile.get(name), value) for name, value in expected.items()):
        raise P5ProviderGateValidationError("Qwen-VL runtime profile is not approved")
    if config.allow_gpu is False and device is not None:
        raise P5ProviderGateValidationError("Qwen-VL runtime device is inconsistent")


def _runtime_profile_payload(profile: QwenVlRuntimeProfile) -> dict[str, object]:
    return {
        "provider_version": profile.provider_version,
        "transformers_version": profile.transformers_version,
        "torch_version": profile.torch_version,
        "network_guard_installed_before_site": profile.network_guard_installed_before_site,
        "python_network_guard_operational": profile.python_network_guard_operational,
        "cuda_runtime_operational": profile.cuda_runtime_operational,
        "cuda_device_name": profile.cuda_device_name,
        "model_id": profile.model_id,
        "model_revision": profile.model_revision,
        "model_tree_sha256": profile.model_tree_sha256,
    }


def _validate_limits(limits: QwenVlCandidateLimits) -> None:
    for name, value, lower, upper in (
        ("max_input_bytes", limits.max_input_bytes, 1, 128 * 1024 * 1024),
        ("max_pixels", limits.max_pixels, 1, 100_000_000),
        ("max_output_chars", limits.max_output_chars, 1, 8192),
        ("max_new_tokens", limits.max_new_tokens, 1, 8192),
        ("max_worker_output_bytes", limits.max_worker_output_bytes, 1, 10_000_000),
        ("max_model_tree_entries", limits.max_model_tree_entries, 1, 1_000_000),
        (
            "max_model_tree_bytes",
            limits.max_model_tree_bytes,
            1,
            1024 * 1024 * 1024 * 1024,
        ),
    ):
        if type(value) is not int or not lower <= value <= upper:
            raise P5ProviderGateValidationError(f"Qwen-VL {name} is outside the accepted bound")


def _validate_manifest_identity(name: str, value: object) -> None:
    if not isinstance(value, str) or not _MANIFEST_ID_RE.fullmatch(value):
        raise P5ProviderGateValidationError(f"Qwen-VL {name} is invalid")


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
            f"Qwen-VL {plane_name} is not JSON serializable"
        ) from exc


def _decode_json_object(encoded: str, *, plane_name: str) -> dict[str, object]:
    try:
        decoded: object = json.loads(encoded)
    except (TypeError, json.JSONDecodeError) as exc:
        raise P5ProviderGateValidationError(f"Qwen-VL {plane_name} snapshot is invalid") from exc
    if not _is_exact_json_object(decoded):
        raise P5ProviderGateValidationError(f"Qwen-VL {plane_name} must be an object")
    return decoded


def _write_json(path: Path, encoded: str) -> Path:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    temporary.replace(path)
    return path


def _strict_json_equal(actual: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        if not _is_exact_json_object(actual):
            return False
        actual_mapping = cast("Mapping[object, object]", actual)
        expected_mapping = cast("Mapping[object, object]", expected)
        return frozenset(actual_mapping) == frozenset(expected_mapping) and all(
            _strict_json_equal(actual_mapping[key], value)
            for key, value in expected_mapping.items()
        )
    if isinstance(expected, list):
        if not _is_exact_json_array(actual):
            return False
        expected_list = cast("list[object]", expected)
        return len(actual) == len(expected_list) and all(
            _strict_json_equal(left, right)
            for left, right in zip(actual, expected_list, strict=True)
        )
    return type(actual) is type(expected) and actual == expected


def _is_exact_json_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_json_array(value: object) -> TypeGuard[list[object]]:
    return type(value) is list


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


__all__ = [
    "P5_QWEN_VL_CANDIDATE_FILENAME",
    "P5_QWEN_VL_EVIDENCE_FILENAME",
    "P5_QWEN_VL_PHASE",
    "P5_QWEN_VL_PUBLIC_PROJECTION_FILENAME",
    "P5_QWEN_VL_RECEIPT_FILENAME",
    "P5QwenVlArtifactWriteResult",
    "P5QwenVlGateConfig",
    "P5QwenVlTargetRequest",
    "default_p5_qwen_vl_gate_config_v1",
    "enabled_p5_qwen_vl_gate_config_v1",
    "run_p5_qwen_vl_candidate_v1",
    "validate_p5_qwen_vl_gate_config_v1",
    "validate_p5_qwen_vl_public_projection_v1",
    "validate_p5_qwen_vl_result_binding_v1",
    "write_p5_qwen_vl_artifacts_v1",
]

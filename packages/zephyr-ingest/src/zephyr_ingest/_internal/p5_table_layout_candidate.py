"""Table/layout candidate evidence gate for Kernel-P Phase5 P5-G04."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, TypeGuard, cast

from uns_stream.table_layout_candidate import (
    MINERU_TABLE_LAYOUT_PROVIDER_ID,
    TABLE_LAYOUT_CANDIDATE_PHASE,
    TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION,
    ProviderLayoutBlockV1,
    TableLayoutCandidateLimits,
    TableLayoutCandidateValidationError,
    build_table_layout_candidate_v1,
    default_table_layout_candidate_limits_v1,
    table_layout_candidate_provider_matrix_v1,
    validate_table_layout_candidate_limits_v1,
    validate_table_layout_candidate_v1,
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
    P5ProviderGateValidationError,
)

P5_TABLE_LAYOUT_SCHEMA_VERSION: Final[int] = TABLE_LAYOUT_CANDIDATE_SCHEMA_VERSION
P5_TABLE_LAYOUT_PHASE: Final[str] = TABLE_LAYOUT_CANDIDATE_PHASE
P5_TABLE_LAYOUT_CANDIDATE_FILENAME: Final[str] = "p5_table_layout_candidate.json"
P5_TABLE_LAYOUT_EVIDENCE_FILENAME: Final[str] = "p5_table_layout_evidence.json"
P5_TABLE_LAYOUT_PUBLIC_PROJECTION_FILENAME: Final[str] = "p5_table_layout_public_projection.json"
P5_TABLE_LAYOUT_RECEIPT_FILENAME: Final[str] = "p5_table_layout_receipt.json"

_SOURCE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^source:[a-z0-9][a-z0-9-]{0,63}$")
_ARTIFACT_REF_RE: Final[re.Pattern[str]] = re.compile(r"^artifact:[a-z0-9][a-z0-9-]{0,63}$")
_TASK_REF_RE: Final[re.Pattern[str]] = re.compile(r"^task:[a-z0-9][a-z0-9-]{0,63}$")
_PROVIDER_CANDIDATE_REF_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9:._-]{0,127}$")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_CANDIDATE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^p5g04-candidate-[0-9a-f]{32}$")
_PUBLIC_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "phase",
        "projection_kind",
        "candidate_id",
        "provider_class",
        "truth_status",
        "page_count",
        "region_count",
        "table_count",
        "structured_table_count",
        "risk_markers_present",
        "private_material_omitted",
        "public_output_available",
    }
)


@dataclass(frozen=True, slots=True)
class P5TableLayoutGateConfig:
    """Fail-closed policy for conversion of accepted provider evidence."""

    enabled: bool = False
    limits: TableLayoutCandidateLimits = field(
        default_factory=default_table_layout_candidate_limits_v1
    )
    max_result_payload_chars: int = 8_000_000


@dataclass(frozen=True, slots=True)
class P5TableLayoutRequest:
    """Opaque source lineage for one table/layout candidate conversion."""

    source_ref: str
    artifact_ref: str
    input_sha256: str
    provider_candidate_ref: str
    task_ref: str | None = None


@dataclass(frozen=True, slots=True)
class P5TableLayoutArtifactWriteResult:
    """Persisted G04 planes and validated artifact accounting."""

    out_dir: Path
    candidate_path: Path
    evidence_path: Path
    public_projection_path: Path
    receipt_path: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_table_layout_gate_config_v1() -> P5TableLayoutGateConfig:
    """Return a disabled candidate-conversion gate."""

    return P5TableLayoutGateConfig()


def enabled_p5_table_layout_gate_config_v1(
    *,
    limits: TableLayoutCandidateLimits | None = None,
    max_result_payload_chars: int = 8_000_000,
) -> P5TableLayoutGateConfig:
    return P5TableLayoutGateConfig(
        enabled=True,
        limits=limits or default_table_layout_candidate_limits_v1(),
        max_result_payload_chars=max_result_payload_chars,
    )


def table_layout_request_from_p5_mineru_result_v1(
    *,
    mineru_request: P5MineruRequest,
    mineru_result: P5ProviderGateResult,
) -> P5TableLayoutRequest:
    """Derive G04 lineage only after validating the complete accepted G03 result."""

    validate_p5_mineru_result_binding_v1(request=mineru_request, result=mineru_result)
    candidate = mineru_result.candidate_payload
    return P5TableLayoutRequest(
        source_ref=cast("str", candidate["source_ref"]),
        artifact_ref=cast("str", candidate["artifact_ref"]),
        input_sha256=cast("str", candidate["input_sha256"]),
        provider_candidate_ref=cast("str", candidate["candidate_id"]),
        task_ref=mineru_request.task_ref,
    )


def run_p5_table_layout_from_mineru_result_v1(
    *,
    config: P5TableLayoutGateConfig,
    mineru_request: P5MineruRequest,
    mineru_result: P5ProviderGateResult,
) -> P5ProviderGateResult:
    """Consume the real G03 four-plane result instead of bypassing its evidence boundary."""

    config = _validate_config(config)
    if not config.enabled:
        raise P5ProviderGateBlockedError("table/layout candidate gate is disabled by default")
    request = table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    candidate_payload = mineru_result.candidate_payload
    raw_blocks = cast("list[object]", candidate_payload["blocks"])
    blocks: list[ProviderLayoutBlockV1] = []
    for value in raw_blocks:
        block = cast("Mapping[str, object]", value)
        bbox_value = block["bbox"]
        bbox: tuple[float, float, float, float] | None = None
        if bbox_value is not None:
            coordinates = cast("list[object]", bbox_value)
            bbox = (
                float(cast("int | float", coordinates[0])),
                float(cast("int | float", coordinates[1])),
                float(cast("int | float", coordinates[2])),
                float(cast("int | float", coordinates[3])),
            )
        blocks.append(
            ProviderLayoutBlockV1(
                block_index=cast("int", block["block_index"]),
                page_index=cast("int", block["page_index"]),
                block_kind=cast("str", block["block_kind"]),
                text=cast("str", block["text"]),
                bbox=bbox,
                exact_content_status=cast("str", block["exact_content_status"]),
            )
        )
    evidence = mineru_result.evidence_payload
    provider_evidence_sha256 = cast("str", evidence["raw_output_sha256"])
    try:
        candidate = build_table_layout_candidate_v1(
            provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
            provider_candidate_ref=request.provider_candidate_ref,
            provider_evidence_sha256=provider_evidence_sha256,
            source_ref=request.source_ref,
            artifact_ref=request.artifact_ref,
            blocks=blocks,
            limits=config.limits,
        )
    except TableLayoutCandidateValidationError as exc:
        raise P5ProviderGateValidationError("table/layout provider evidence is invalid") from exc
    return _build_gate_result(
        config=config,
        request=request,
        candidate=candidate,
        provider_evidence_sha256=provider_evidence_sha256,
    )


def _build_gate_result(
    *,
    config: P5TableLayoutGateConfig,
    request: P5TableLayoutRequest,
    candidate: Mapping[str, object],
    provider_evidence_sha256: str,
) -> P5ProviderGateResult:
    candidate_id = cast("str", candidate["candidate_id"])
    counts = cast("Mapping[str, object]", candidate["counts"])
    risk_summary = _candidate_risk_summary(candidate)
    candidate_sha256 = _sha256_json(candidate)
    provider_matrix = [dict(item) for item in table_layout_candidate_provider_matrix_v1()]
    evidence: dict[str, object] = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "evidence_id": (f"p5g04-evidence-{_sha256_json([candidate_id, candidate_sha256])[:24]}"),
        "candidate_id": candidate_id,
        "visibility": "internal",
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "input_sha256": request.input_sha256,
        "provider_id": MINERU_TABLE_LAYOUT_PROVIDER_ID,
        "provider_candidate_ref": request.provider_candidate_ref,
        "provider_evidence_sha256": provider_evidence_sha256,
        "candidate_sha256": candidate_sha256,
        "counts": dict(counts),
        "risk_summary": risk_summary,
        "provider_matrix": provider_matrix,
        "element_ref_status": candidate["element_ref_status"],
        "quality_status": "candidate_quality_not_benchmarked",
        "raw_provider_output_included": False,
    }
    public: dict[str, object] = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "projection_kind": "table_layout_candidate_public_safe_summary",
        "candidate_id": candidate_id,
        "provider_class": "candidate_table_layout_provider",
        "truth_status": "candidate_not_truth",
        "page_count": counts["page_count"],
        "region_count": counts["region_count"],
        "table_count": counts["table_count"],
        "structured_table_count": counts["structured_table_count"],
        "risk_markers_present": risk_summary["risk_markers_present"],
        "private_material_omitted": True,
        "public_output_available": False,
    }
    receipt: dict[str, object] = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "receipt_kind": "table_layout_candidate_conversion_receipt",
        "candidate_id": candidate_id,
        "provider_id": MINERU_TABLE_LAYOUT_PROVIDER_ID,
        "ok": True,
        "candidate_only": True,
        "upstream_provider_evidence_consumed": True,
        "provider_execution_performed": False,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "gpu_authority_granted": False,
        "caps_enforced": True,
        "structured_cell_input_allowed": False,
        "structured_cells_present": False,
        "public_output_written": False,
        "DocTree_reconciliation_performed": False,
    }
    result = P5ProviderGateResult(
        candidate_payload=candidate,
        evidence_payload=evidence,
        public_projection=public,
        receipt_payload=receipt,
    )
    _validate_result_binding(request=request, result=result)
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
        raise P5ProviderGateValidationError("table/layout result exceeds max_result_payload_chars")
    return result


def validate_p5_table_layout_public_projection_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    """Validate the closed summary; candidate text and geometry are not public output."""

    if not _is_exact_json_object(payload) or frozenset(payload) != _PUBLIC_FIELDS:
        raise P5ProviderGateValidationError("table/layout public projection fields are invalid")
    expected = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "projection_kind": "table_layout_candidate_public_safe_summary",
        "provider_class": "candidate_table_layout_provider",
        "truth_status": "candidate_not_truth",
        "private_material_omitted": True,
        "public_output_available": False,
    }
    for field_name, expected_value in expected.items():
        if not _strict_json_equal(payload.get(field_name), expected_value):
            raise P5ProviderGateValidationError(
                f"table/layout public projection {field_name} is invalid"
            )
    _validate_ref("candidate_id", payload.get("candidate_id"), _CANDIDATE_ID_RE)
    for field_name in ("page_count", "region_count", "table_count", "structured_table_count"):
        value = payload.get(field_name)
        if type(value) is not int or value < 0:
            raise P5ProviderGateValidationError(
                f"table/layout public projection {field_name} is invalid"
            )
    if type(payload.get("risk_markers_present")) is not bool:
        raise P5ProviderGateValidationError(
            "table/layout public projection risk_markers_present is invalid"
        )
    return payload


def validate_p5_table_layout_result_binding_v1(
    *,
    request: P5TableLayoutRequest,
    result: P5ProviderGateResult,
) -> P5ProviderGateResult:
    """Return a JSON-snapshotted G04 result after validating all plane bindings."""

    _validate_result_binding(request=request, result=result)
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
    _validate_result_binding(request=request, result=snapshot)
    return snapshot


def write_p5_table_layout_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    request: P5TableLayoutRequest,
    result: P5ProviderGateResult,
) -> P5TableLayoutArtifactWriteResult:
    """Persist all G04 planes and reject contamination or incomplete accounting."""

    _validate_manifest_identity("run_id", run_id)
    _validate_manifest_identity("task_id", task_id)
    encoded_snapshot = validate_p5_table_layout_result_binding_v1(
        request=request,
        result=result,
    )
    encoded_candidate = _encode_json(encoded_snapshot.candidate_payload, plane_name="candidate")
    encoded_evidence = _encode_json(encoded_snapshot.evidence_payload, plane_name="evidence")
    encoded_public = _encode_json(
        encoded_snapshot.public_projection, plane_name="public projection"
    )
    encoded_receipt = _encode_json(encoded_snapshot.receipt_payload, plane_name="receipt")
    if out_dir.exists() and any(out_dir.iterdir()):
        raise P5ProviderGateExecutionError("table/layout output directory is not empty")
    out_dir.mkdir(parents=True, exist_ok=True)
    candidate_path = _write_json(
        out_dir / P5_TABLE_LAYOUT_CANDIDATE_FILENAME,
        encoded_candidate,
    )
    evidence_path = _write_json(
        out_dir / P5_TABLE_LAYOUT_EVIDENCE_FILENAME,
        encoded_evidence,
    )
    public_path = _write_json(
        out_dir / P5_TABLE_LAYOUT_PUBLIC_PROJECTION_FILENAME,
        encoded_public,
    )
    receipt_path = _write_json(
        out_dir / P5_TABLE_LAYOUT_RECEIPT_FILENAME,
        encoded_receipt,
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
            "source_sha256": request.input_sha256,
            "source_id": request.source_ref,
            "source_kind": "local_document_candidate",
            "metadata": {"path_material_included": False},
        },
        artifacts=(
            MinimalArtifactManifestBuildSpecV1(
                path=candidate_path,
                artifact_kind="p5_table_layout_candidate",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_table_layout_evidence",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=public_path,
                artifact_kind="p5_table_layout_public_safe_projection",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt_path,
                artifact_kind="p5_table_layout_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
        ),
        metadata={
            "phase": P5_TABLE_LAYOUT_PHASE,
            "candidate_only": True,
            "direct_public_output": False,
            "DocTree_reconciliation": False,
            "model_execution_in_this_gate": False,
        },
    )
    decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(decoded, dict):
        raise P5ProviderGateExecutionError("table/layout artifact manifest is invalid")
    manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        raise P5ProviderGateExecutionError("table/layout output contains unregistered artifacts")
    return P5TableLayoutArtifactWriteResult(
        out_dir=out_dir,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
        public_projection_path=public_path,
        receipt_path=receipt_path,
        manifest_path=manifest_path,
        manifest=manifest,
        unregistered_output_paths=unregistered,
    )


def _validate_config(config: P5TableLayoutGateConfig) -> P5TableLayoutGateConfig:
    if type(config.enabled) is not bool:
        raise P5ProviderGateValidationError("table/layout enabled flag is invalid")
    if (
        type(config.max_result_payload_chars) is not int
        or not 4096 <= config.max_result_payload_chars <= 32_000_000
    ):
        raise P5ProviderGateValidationError(
            "table/layout max_result_payload_chars is outside the accepted bound"
        )
    try:
        validate_table_layout_candidate_limits_v1(config.limits)
    except TableLayoutCandidateValidationError as exc:
        raise P5ProviderGateValidationError("table/layout limits are invalid") from exc
    return config


def _validate_request(request: P5TableLayoutRequest) -> None:
    _validate_ref("source_ref", request.source_ref, _SOURCE_REF_RE)
    _validate_ref("artifact_ref", request.artifact_ref, _ARTIFACT_REF_RE)
    _validate_ref("input_sha256", request.input_sha256, _SHA256_RE)
    _validate_ref(
        "provider_candidate_ref",
        request.provider_candidate_ref,
        _PROVIDER_CANDIDATE_REF_RE,
    )
    if request.task_ref is not None:
        _validate_ref("task_ref", request.task_ref, _TASK_REF_RE)


def _validate_selected_mineru_candidate(candidate: Mapping[str, object]) -> None:
    if candidate["provider_id"] != MINERU_TABLE_LAYOUT_PROVIDER_ID:
        raise P5ProviderGateValidationError(
            "selected MinerU table/layout candidate provider is invalid"
        )

    counts = cast("Mapping[str, object]", candidate["counts"])
    if counts["structured_table_count"] != 0 or counts["cell_count"] != 0:
        raise P5ProviderGateValidationError(
            "selected MinerU table/layout candidate must remain text-only"
        )

    tables = cast("list[object]", candidate["table_candidates"])
    for value in tables:
        table = cast("Mapping[str, object]", value)
        if table["structure_status"] != "text_only_unverified" or table["cells"] != []:
            raise P5ProviderGateValidationError(
                "selected MinerU table/layout candidate must remain text-only"
            )


def _validate_result_binding(
    *,
    request: P5TableLayoutRequest,
    result: P5ProviderGateResult,
) -> None:
    _validate_request(request)
    try:
        candidate = validate_table_layout_candidate_v1(result.candidate_payload)
    except TableLayoutCandidateValidationError as exc:
        raise P5ProviderGateValidationError("table/layout candidate payload is invalid") from exc
    _validate_selected_mineru_candidate(candidate)
    candidate_id = cast("str", candidate["candidate_id"])
    counts = cast("Mapping[str, object]", candidate["counts"])
    if (
        candidate["source_ref"] != request.source_ref
        or candidate["artifact_ref"] != request.artifact_ref
        or candidate["provider_candidate_ref"] != request.provider_candidate_ref
    ):
        raise P5ProviderGateValidationError("table/layout request binding is invalid")

    evidence = result.evidence_payload
    expected_evidence_fields = frozenset(
        {
            "schema_version",
            "phase",
            "evidence_id",
            "candidate_id",
            "visibility",
            "source_ref",
            "artifact_ref",
            "task_ref",
            "input_sha256",
            "provider_id",
            "provider_candidate_ref",
            "provider_evidence_sha256",
            "candidate_sha256",
            "counts",
            "risk_summary",
            "provider_matrix",
            "element_ref_status",
            "quality_status",
            "raw_provider_output_included",
        }
    )
    if frozenset(evidence) != expected_evidence_fields:
        raise P5ProviderGateValidationError("table/layout evidence fields are invalid")
    expected_candidate_sha = _sha256_json(candidate)
    expected_evidence_id = (
        f"p5g04-evidence-{_sha256_json([candidate_id, expected_candidate_sha])[:24]}"
    )
    expected_evidence_values = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "evidence_id": expected_evidence_id,
        "candidate_id": candidate_id,
        "visibility": "internal",
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "input_sha256": request.input_sha256,
        "provider_id": candidate["provider_id"],
        "provider_candidate_ref": request.provider_candidate_ref,
        "provider_evidence_sha256": candidate["provider_evidence_sha256"],
        "candidate_sha256": expected_candidate_sha,
        "counts": dict(counts),
        "risk_summary": _candidate_risk_summary(candidate),
        "provider_matrix": [dict(item) for item in table_layout_candidate_provider_matrix_v1()],
        "element_ref_status": candidate["element_ref_status"],
        "quality_status": "candidate_quality_not_benchmarked",
        "raw_provider_output_included": False,
    }
    if not _strict_json_equal(evidence, expected_evidence_values):
        raise P5ProviderGateValidationError("table/layout evidence binding is invalid")

    public = validate_p5_table_layout_public_projection_v1(result.public_projection)
    expected_public_counts = {
        "page_count": counts["page_count"],
        "region_count": counts["region_count"],
        "table_count": counts["table_count"],
        "structured_table_count": counts["structured_table_count"],
    }
    if public["candidate_id"] != candidate_id or any(
        not _strict_json_equal(public[field_name], value)
        for field_name, value in expected_public_counts.items()
    ):
        raise P5ProviderGateValidationError("table/layout public projection binding is invalid")
    risk_summary = cast("Mapping[str, object]", evidence["risk_summary"])
    if not _strict_json_equal(public["risk_markers_present"], risk_summary["risk_markers_present"]):
        raise P5ProviderGateValidationError("table/layout public risk binding is invalid")

    receipt = result.receipt_payload
    expected_receipt = {
        "schema_version": P5_TABLE_LAYOUT_SCHEMA_VERSION,
        "phase": P5_TABLE_LAYOUT_PHASE,
        "receipt_kind": "table_layout_candidate_conversion_receipt",
        "candidate_id": candidate_id,
        "provider_id": MINERU_TABLE_LAYOUT_PROVIDER_ID,
        "ok": True,
        "candidate_only": True,
        "upstream_provider_evidence_consumed": True,
        "provider_execution_performed": False,
        "model_download_authority_granted": False,
        "network_authority_granted": False,
        "gpu_authority_granted": False,
        "caps_enforced": True,
        "structured_cell_input_allowed": False,
        "structured_cells_present": False,
        "public_output_written": False,
        "DocTree_reconciliation_performed": False,
    }
    if not _strict_json_equal(receipt, expected_receipt):
        raise P5ProviderGateValidationError("table/layout receipt binding is invalid")


def _candidate_risk_summary(candidate: Mapping[str, object]) -> dict[str, object]:
    tables = cast("list[object]", candidate["table_candidates"])
    formula_like_count = 0
    script_like_count = 0
    html_like_count = 0
    for value in tables:
        table = cast("Mapping[str, object]", value)
        cells = cast("list[object]", table["cells"])
        if not cells:
            flags = cast("Mapping[str, object]", table["risk_flags"])
            formula_like_count += int(flags["formula_like"] is True)
            script_like_count += int(flags["script_like"] is True)
            html_like_count += int(flags["html_like"] is True)
        for cell_value in cells:
            cell = cast("Mapping[str, object]", cell_value)
            cell_flags = cast("Mapping[str, object]", cell["risk_flags"])
            formula_like_count += int(cell_flags["formula_like"] is True)
            script_like_count += int(cell_flags["script_like"] is True)
            html_like_count += int(cell_flags["html_like"] is True)
    return {
        "formula_like_count": formula_like_count,
        "script_like_count": script_like_count,
        "html_like_count": html_like_count,
        "risk_markers_present": any(
            value > 0 for value in (formula_like_count, script_like_count, html_like_count)
        ),
        "candidate_content_excluded_from_public_projection": True,
    }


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
            f"table/layout {plane_name} is not JSON serializable"
        ) from exc


def _decode_json_object(encoded: str, *, plane_name: str) -> dict[str, object]:
    try:
        decoded: object = json.loads(encoded)
    except (TypeError, json.JSONDecodeError) as exc:
        raise P5ProviderGateValidationError(
            f"table/layout {plane_name} encoded snapshot is invalid"
        ) from exc
    if not _is_exact_json_object(decoded):
        raise P5ProviderGateValidationError(
            f"table/layout {plane_name} encoded snapshot must be an object"
        )
    return decoded


def _write_json(path: Path, encoded: str) -> Path:
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(encoded, encoding="utf-8")
    tmp_path.replace(path)
    return path


def _validate_ref(name: str, value: object, pattern: re.Pattern[str]) -> None:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise P5ProviderGateValidationError(f"table/layout {name} is invalid")


def _validate_manifest_identity(name: str, value: object) -> None:
    if not isinstance(value, str) or not value:
        raise P5ProviderGateValidationError(f"table/layout {name} must be a non-empty string")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise P5ProviderGateValidationError(f"table/layout {name} is not valid UTF-8") from exc


def _strict_json_equal(actual: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        if not _is_exact_json_object(actual):
            return False
        actual_mapping = cast("Mapping[object, object]", actual)
        expected_mapping = cast("Mapping[object, object]", expected)
        if frozenset(actual_mapping) != frozenset(expected_mapping):
            return False
        return all(
            _strict_json_equal(actual_mapping[key], value)
            for key, value in expected_mapping.items()
        )
    if isinstance(expected, list):
        if not _is_exact_json_array(actual):
            return False
        actual_list = actual
        expected_list = cast("list[object]", expected)
        if len(actual_list) != len(expected_list):
            return False
        return all(
            _strict_json_equal(actual_value, expected_value)
            for actual_value, expected_value in zip(actual_list, expected_list, strict=True)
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
    "P5_TABLE_LAYOUT_CANDIDATE_FILENAME",
    "P5_TABLE_LAYOUT_EVIDENCE_FILENAME",
    "P5_TABLE_LAYOUT_PHASE",
    "P5_TABLE_LAYOUT_PUBLIC_PROJECTION_FILENAME",
    "P5_TABLE_LAYOUT_RECEIPT_FILENAME",
    "P5TableLayoutArtifactWriteResult",
    "P5TableLayoutGateConfig",
    "P5TableLayoutRequest",
    "default_p5_table_layout_gate_config_v1",
    "enabled_p5_table_layout_gate_config_v1",
    "run_p5_table_layout_from_mineru_result_v1",
    "table_layout_request_from_p5_mineru_result_v1",
    "validate_p5_table_layout_public_projection_v1",
    "validate_p5_table_layout_result_binding_v1",
    "write_p5_table_layout_artifacts_v1",
]

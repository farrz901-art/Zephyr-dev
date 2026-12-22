from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, cast

from it_stream import ItProcessResultV1
from zephyr_core import PartitionResult
from zephyr_core.contracts.v1.run_meta import RunMetaV1
from zephyr_core.contracts.v2.delivery_payload import (
    DELIVERY_PAYLOAD_SCHEMA_VERSION,
    ArtifactsPathsV1,
    DeliveryContentEvidenceV1,
    DeliveryPackageSummaryV1,
    DeliveryPayloadV1,
)
from zephyr_ingest._internal.artifacts import dump_partition_artifacts
from zephyr_ingest._internal.package_manifest import (
    PACKAGE_MANIFEST_FILENAME,
    load_package_manifest_if_available,
)
from zephyr_ingest._internal.run_index import load_package_summary_for_run

DELIVERY_NORMALIZED_TEXT_PREVIEW_MAX_CHARS = 16 * 1024
DELIVERY_RECORDS_PREVIEW_MAX_RECORDS = 10


def _is_it_stream_run_meta(*, run_meta: dict[str, Any]) -> bool:
    engine_obj = run_meta.get("engine")
    if not isinstance(engine_obj, dict):
        return False
    engine = cast("dict[str, object]", engine_obj)
    name = engine.get("name")
    return isinstance(name, str) and name == "it-stream"


def build_artifacts_paths_v1(*, out_root: Path, sha256: str) -> ArtifactsPathsV1:
    out_dir = (out_root / sha256).resolve()
    return cast(
        ArtifactsPathsV1,
        {
            "out_dir": str(out_dir),
            "run_meta_path": str((out_dir / "run_meta.json").resolve()),
            "elements_path": str((out_dir / "elements.json").resolve()),
            "normalized_path": str((out_dir / "normalized.txt").resolve()),
        },
    )


def build_artifacts_paths_for_run_meta_v1(
    *,
    out_root: Path,
    sha256: str,
    run_meta: dict[str, Any],
) -> ArtifactsPathsV1:
    paths = build_artifacts_paths_v1(out_root=out_root, sha256=sha256)
    package_manifest_path = ((out_root / sha256) / PACKAGE_MANIFEST_FILENAME).resolve()
    if package_manifest_path.exists():
        paths["package_manifest_path"] = str(package_manifest_path)
    if _is_it_stream_run_meta(run_meta=run_meta):
        paths["records_path"] = str(((out_root / sha256) / "records.jsonl").resolve())
        paths["state_path"] = str(((out_root / sha256) / "checkpoint.json").resolve())
        paths["logs_path"] = str(((out_root / sha256) / "logs.jsonl").resolve())
    return paths


def _truncate_text(*, text: str, max_chars: int) -> tuple[str, bool]:
    if len(text) <= max_chars:
        return text, False
    return text[:max_chars], True


def _read_text_if_available(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError:
        return None


def _elements_count(*, elements_path: Path) -> int | None:
    raw_text = _read_text_if_available(elements_path)
    if raw_text is None:
        return None
    try:
        raw_obj = json.loads(raw_text)
    except json.JSONDecodeError:
        return None
    if not isinstance(raw_obj, list):
        return None
    return len(cast(list[object], raw_obj))


def _records_preview(
    *,
    records_path: Path,
) -> tuple[list[dict[str, object]], int, bool, str]:
    raw_text = _read_text_if_available(records_path)
    if raw_text is None:
        return ([], 0, False, "missing")

    lines = [line for line in raw_text.splitlines() if line.strip()]
    preview: list[dict[str, object]] = []
    for line in lines[:DELIVERY_RECORDS_PREVIEW_MAX_RECORDS]:
        try:
            parsed_obj = json.loads(line)
        except json.JSONDecodeError:
            return (
                [],
                len(lines),
                len(lines) > DELIVERY_RECORDS_PREVIEW_MAX_RECORDS,
                "invalid_jsonl",
            )
        if not isinstance(parsed_obj, dict):
            return (
                [],
                len(lines),
                len(lines) > DELIVERY_RECORDS_PREVIEW_MAX_RECORDS,
                "invalid_jsonl",
            )
        preview.append(cast(dict[str, object], parsed_obj))
    return (
        preview,
        len(lines),
        len(lines) > DELIVERY_RECORDS_PREVIEW_MAX_RECORDS,
        "available",
    )


def _normalized_text_evidence(*, normalized_text: str) -> DeliveryContentEvidenceV1:
    evidence: DeliveryContentEvidenceV1 = {}
    preview, truncated = _truncate_text(
        text=normalized_text,
        max_chars=DELIVERY_NORMALIZED_TEXT_PREVIEW_MAX_CHARS,
    )
    evidence["normalized_text_status"] = "available"
    evidence["normalized_text_preview"] = preview
    evidence["normalized_text_len"] = len(normalized_text)
    evidence["normalized_text_sha256"] = hashlib.sha256(normalized_text.encode("utf-8")).hexdigest()
    evidence["normalized_text_truncated"] = truncated
    return evidence


def _partition_result_records_preview(
    *,
    result: PartitionResult,
) -> tuple[list[dict[str, object]], int, bool, str]:
    record_payloads: list[dict[str, object]] = []
    for element in result.elements:
        if element.type != "StructuredRecord":
            continue
        data_obj = element.metadata.get("data")
        if isinstance(data_obj, dict):
            record_payloads.append(cast(dict[str, object], data_obj))
            continue
        try:
            parsed_obj = json.loads(element.text)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed_obj, dict):
            record_payloads.append(cast(dict[str, object], parsed_obj))
    if not record_payloads:
        return ([], 0, False, "missing")
    count = len(record_payloads)
    return (
        record_payloads[:DELIVERY_RECORDS_PREVIEW_MAX_RECORDS],
        count,
        count > DELIVERY_RECORDS_PREVIEW_MAX_RECORDS,
        "available",
    )


def _it_result_records_preview(
    *,
    result: ItProcessResultV1,
) -> tuple[list[dict[str, object]], int, bool, str]:
    if not result.records:
        return ([], 0, False, "missing")
    record_payloads = [dict(record.data) for record in result.records]
    count = len(record_payloads)
    return (
        record_payloads[:DELIVERY_RECORDS_PREVIEW_MAX_RECORDS],
        count,
        count > DELIVERY_RECORDS_PREVIEW_MAX_RECORDS,
        "available",
    )


def build_delivery_content_evidence_v1_from_result(
    *,
    result: PartitionResult | ItProcessResultV1,
) -> DeliveryContentEvidenceV1:
    if isinstance(result, ItProcessResultV1):
        evidence: DeliveryContentEvidenceV1 = {}
        records_preview, records_count, records_truncated, records_status = (
            _it_result_records_preview(result=result)
        )
        evidence["records_status"] = records_status
        if records_status == "available":
            evidence["records_preview"] = records_preview
            evidence["records_count"] = records_count
            evidence["records_truncated"] = records_truncated
        evidence["structured_state_visibility"] = "available" if result.states else "not_available"
        evidence["structured_log_visibility"] = "available" if result.logs else "not_available"
        evidence["evidence_kind"] = (
            "records_preview_v1" if records_status == "available" else "artifact_reference_only_v1"
        )
        return evidence

    evidence = _normalized_text_evidence(normalized_text=result.normalized_text)
    evidence["elements_count"] = len(result.elements)

    records_preview, records_count, records_truncated, records_status = (
        _partition_result_records_preview(result=result)
    )
    if records_status == "available":
        evidence["records_status"] = records_status
        evidence["records_preview"] = records_preview
        evidence["records_count"] = records_count
        evidence["records_truncated"] = records_truncated

    if result.engine.name == "it-stream":
        evidence["structured_state_visibility"] = (
            "available"
            if any(element.type == "StructuredState" for element in result.elements)
            else "not_available"
        )
        evidence["structured_log_visibility"] = (
            "available"
            if any(element.type == "StructuredLog" for element in result.elements)
            else "not_available"
        )

    if "normalized_text_preview" in evidence and "records_preview" in evidence:
        evidence["evidence_kind"] = "normalized_text_and_records_preview_v1"
    elif "normalized_text_preview" in evidence:
        evidence["evidence_kind"] = "normalized_text_preview_v1"
    elif "records_preview" in evidence:
        evidence["evidence_kind"] = "records_preview_v1"
    elif "elements_count" in evidence:
        evidence["evidence_kind"] = "elements_count_only_v1"
    else:
        evidence["evidence_kind"] = "artifact_reference_only_v1"
    return evidence


def build_delivery_content_evidence_v1(
    *,
    artifacts: ArtifactsPathsV1,
    result: PartitionResult | ItProcessResultV1 | None = None,
) -> DeliveryContentEvidenceV1:
    if result is not None:
        return build_delivery_content_evidence_v1_from_result(result=result)

    evidence: DeliveryContentEvidenceV1 = {}

    normalized_path = Path(artifacts["normalized_path"])
    normalized_text = _read_text_if_available(normalized_path)
    if normalized_text is None:
        evidence["normalized_text_status"] = "missing"
    else:
        evidence.update(_normalized_text_evidence(normalized_text=normalized_text))

    count = _elements_count(elements_path=Path(artifacts["elements_path"]))
    if count is not None:
        evidence["elements_count"] = count

    records_path_raw = artifacts.get("records_path")
    if isinstance(records_path_raw, str):
        records_preview, records_count, records_truncated, records_status = _records_preview(
            records_path=Path(records_path_raw)
        )
        evidence["records_status"] = records_status
        if records_status == "available":
            evidence["records_preview"] = records_preview
            evidence["records_count"] = records_count
            evidence["records_truncated"] = records_truncated
        elif records_count > 0:
            evidence["records_count"] = records_count
            evidence["records_truncated"] = records_truncated

    if "normalized_text_preview" in evidence and "records_preview" in evidence:
        evidence["evidence_kind"] = "normalized_text_and_records_preview_v1"
    elif "normalized_text_preview" in evidence:
        evidence["evidence_kind"] = "normalized_text_preview_v1"
    elif "records_preview" in evidence:
        evidence["evidence_kind"] = "records_preview_v1"
    elif "elements_count" in evidence:
        evidence["evidence_kind"] = "elements_count_only_v1"
    else:
        evidence["evidence_kind"] = "artifact_reference_only_v1"

    manifest_path_raw = artifacts.get("package_manifest_path")
    if isinstance(manifest_path_raw, str):
        manifest_payload = load_package_manifest_if_available(Path(manifest_path_raw))
        if manifest_payload is not None:
            evidence["package_manifest_available"] = True
            package_id_obj = manifest_payload.get("package_id")
            if isinstance(package_id_obj, str):
                evidence["package_id"] = package_id_obj
            artifacts_obj = manifest_payload.get("artifacts")
            if isinstance(artifacts_obj, list):
                manifest_artifacts = cast("list[object]", artifacts_obj)
                evidence["artifact_count"] = len(manifest_artifacts)
                primary_artifact_kinds: list[str] = []
                for item_obj in manifest_artifacts:
                    if not isinstance(item_obj, dict):
                        continue
                    item = cast("dict[str, object]", item_obj)
                    role = item.get("role")
                    artifact_kind = item.get("artifact_kind")
                    if (
                        isinstance(role, str)
                        and role in {"metadata", "primary_structured_output", "primary_text_output"}
                        and isinstance(artifact_kind, str)
                        and artifact_kind not in primary_artifact_kinds
                    ):
                        primary_artifact_kinds.append(artifact_kind)
                evidence["primary_artifact_kinds"] = primary_artifact_kinds
        else:
            evidence["package_manifest_available"] = False

    return evidence


def _manifest_primary_artifact_kinds(manifest_payload: dict[str, Any]) -> list[str]:
    artifacts_obj = manifest_payload.get("artifacts")
    if not isinstance(artifacts_obj, list):
        return []
    preferred_roles = (
        "metadata",
        "primary_structured_output",
        "primary_text_output",
        "structured_records",
    )
    kinds: list[str] = []
    for role_name in preferred_roles:
        for item_obj in cast("list[object]", artifacts_obj):
            if not isinstance(item_obj, dict):
                continue
            item = cast("dict[str, object]", item_obj)
            role = item.get("role")
            artifact_kind = item.get("artifact_kind")
            if role == role_name and isinstance(artifact_kind, str) and artifact_kind not in kinds:
                kinds.append(artifact_kind)
    return kinds


def _manifest_primary_outputs(manifest_payload: dict[str, Any]) -> list[str]:
    artifacts_obj = manifest_payload.get("artifacts")
    if not isinstance(artifacts_obj, list):
        return []
    preferred_roles = (
        "primary_structured_output",
        "primary_text_output",
        "structured_records",
    )
    outputs: list[str] = []
    for role_name in preferred_roles:
        for item_obj in cast("list[object]", artifacts_obj):
            if not isinstance(item_obj, dict):
                continue
            item = cast("dict[str, object]", item_obj)
            role = item.get("role")
            relative_path = item.get("relative_path")
            if role == role_name and isinstance(relative_path, str):
                outputs.append(relative_path)
    return outputs


def build_delivery_package_summary_v1(
    *,
    out_root: Path,
    artifacts: ArtifactsPathsV1,
    run_meta: dict[str, Any],
) -> DeliveryPackageSummaryV1 | None:
    manifest_path_raw = artifacts.get("package_manifest_path")
    if not isinstance(manifest_path_raw, str):
        return None
    manifest_payload = load_package_manifest_if_available(Path(manifest_path_raw))
    if manifest_payload is None:
        return None
    package_id = manifest_payload.get("package_id")
    source_sha256 = manifest_payload.get("source_sha256")
    manifest_sha256 = manifest_payload.get("manifest_sha256")
    if not isinstance(package_id, str) or not isinstance(source_sha256, str):
        return None
    package_summary: DeliveryPackageSummaryV1 = {
        "package_id": package_id,
        "source_sha256": source_sha256,
        "artifact_count": len(cast("list[object]", manifest_payload.get("artifacts", [])))
        if isinstance(manifest_payload.get("artifacts"), list)
        else 0,
        "primary_artifact_kinds": _manifest_primary_artifact_kinds(manifest_payload),
        "primary_outputs": _manifest_primary_outputs(manifest_payload),
        "package_manifest_path": manifest_path_raw,
    }
    if isinstance(manifest_sha256, str):
        package_summary["manifest_sha256"] = manifest_sha256
    metadata_obj = manifest_payload.get("metadata")
    source_filename: str | None = None
    if isinstance(metadata_obj, dict):
        typed_metadata = cast("dict[str, object]", metadata_obj)
        filename_obj = typed_metadata.get("document_filename")
        if isinstance(filename_obj, str) and filename_obj.strip() != "":
            source_filename = filename_obj
            package_summary["source_filename"] = filename_obj
    package_entry = load_package_summary_for_run(
        out_root=out_root,
        run_id=run_meta.get("run_id") if isinstance(run_meta.get("run_id"), str) else None,
        package_id=package_id,
    )
    if package_entry is not None:
        package_summary["display_name"] = package_entry["display_name"]
        package_summary["safe_package_name"] = package_entry["safe_package_name"]
        if source_filename is None and package_entry["source_filename"] is not None:
            package_summary["source_filename"] = package_entry["source_filename"]
        if package_entry["human_view_path"] is not None:
            package_summary["human_view_path"] = package_entry["human_view_path"]
    return package_summary


def build_delivery_payload_v1(
    *,
    out_root: Path,
    sha256: str,
    meta: RunMetaV1,
    result: PartitionResult | ItProcessResultV1 | None = None,
) -> DeliveryPayloadV1:
    run_meta = meta.to_dict()
    if result is not None:
        dump_partition_artifacts(
            out_root=out_root,
            sha256=sha256,
            meta=meta,
            result=result,
        )
    artifacts = build_artifacts_paths_for_run_meta_v1(
        out_root=out_root,
        sha256=sha256,
        run_meta=run_meta,
    )

    payload: DeliveryPayloadV1 = {
        "schema_version": DELIVERY_PAYLOAD_SCHEMA_VERSION,
        "sha256": sha256,
        "run_meta": run_meta,
        "artifacts": artifacts,
        "content_evidence": build_delivery_content_evidence_v1(
            artifacts=artifacts,
            result=result,
        ),
    }
    package_summary = build_delivery_package_summary_v1(
        out_root=out_root,
        artifacts=artifacts,
        run_meta=run_meta,
    )
    if package_summary is not None:
        payload["package"] = package_summary
    return payload


def build_delivery_payload_v1_from_run_meta_dict(
    *,
    out_root: Path,
    sha256: str,
    run_meta: dict[str, Any],
) -> DeliveryPayloadV1:
    artifacts = build_artifacts_paths_for_run_meta_v1(
        out_root=out_root,
        sha256=sha256,
        run_meta=run_meta,
    )
    payload: DeliveryPayloadV1 = {
        "schema_version": DELIVERY_PAYLOAD_SCHEMA_VERSION,
        "sha256": sha256,
        "run_meta": run_meta,
        "artifacts": artifacts,
        "content_evidence": build_delivery_content_evidence_v1(artifacts=artifacts),
    }
    package_summary = build_delivery_package_summary_v1(
        out_root=out_root,
        artifacts=artifacts,
        run_meta=run_meta,
    )
    if package_summary is not None:
        payload["package"] = package_summary
    return payload

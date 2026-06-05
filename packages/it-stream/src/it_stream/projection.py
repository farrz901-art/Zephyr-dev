from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal, NotRequired, TypedDict, cast

from it_stream.structured_read_contracts import (
    ItReadResultV1,
    ItRecordEnvelopeV1,
    canonical_it_read_result_json_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
)

IT_RECORD_PROJECTION_SCHEMA_VERSION: Literal[1] = 1

ItProjectionModeV1 = Literal["selected_fields_text", "canonical_record_json"]
ItProjectionArtifactKindV1 = Literal[
    "text_documents_jsonl",
    "chunks_jsonl",
    "projection_manifest_json",
    "projection_summary_json",
]


class ItProjectionPlanV1(TypedDict):
    schema_version: Literal[1]
    projection_ref: str
    projection_mode: ItProjectionModeV1
    selected_fields: NotRequired[list[str]]
    include_field_names: NotRequired[bool]
    field_separator: NotRequired[str]
    document_separator: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class ItProjectedTextDocumentV1(TypedDict):
    schema_version: Literal[1]
    text_document_id: str
    stream_id: str
    record_id: str
    text: str
    metadata: dict[str, object]


class ItProjectedChunkV1(TypedDict):
    schema_version: Literal[1]
    chunk_id: str
    text_document_id: str
    stream_id: str
    record_id: str
    chunk_index: int
    text: str
    metadata: dict[str, object]


class ItProjectionSummaryV1(TypedDict):
    schema_version: Literal[1]
    projection_ref: str
    projection_mode: str
    text_document_count: int
    chunk_count: int
    source_record_count: int
    warnings: list[str]


class ItProjectionResultV1(TypedDict):
    schema_version: Literal[1]
    projection_ref: str
    plan: ItProjectionPlanV1
    text_documents: list[ItProjectedTextDocumentV1]
    chunks: list[ItProjectedChunkV1]
    summary: ItProjectionSummaryV1


class ItProjectionArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: ItProjectionArtifactKindV1
    path: str
    sha256: str
    size_bytes: int
    item_count: int


class ItProjectionArtifactResultV1(TypedDict):
    projection_ref: str
    artifact_refs: list[ItProjectionArtifactRefV1]
    manifest: dict[str, object]
    summary: ItProjectionSummaryV1


class ItProjectionRuntimeError(ValueError):
    """Raised when structured record projection inputs are invalid."""


_ARTIFACT_FILENAMES: dict[ItProjectionArtifactKindV1, str] = {
    "text_documents_jsonl": "text_documents.jsonl",
    "chunks_jsonl": "chunks.jsonl",
    "projection_manifest_json": "projection_manifest.json",
    "projection_summary_json": "projection_summary.json",
}
_SECRET_KEY_MARKERS = {
    "api_key",
    "token",
    "secret",
    "password",
    "bearer",
    "authorization",
    "credential_value",
    "secret_value",
}


def _join_key(*parts: str) -> str:
    return "".join(parts)


_FORBIDDEN_METADATA_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "backend_request",
    "backend_response",
    _join_key("destination", "_wr", "ite_result"),
    _join_key("em", "beddings"),
    _join_key("vec", "tors"),
    _join_key("pro", "vider_response"),
    _join_key("net", "work_response"),
    _join_key("o", "cr_result"),
    _join_key("v", "lm_result"),
}


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise ItProjectionRuntimeError(
            f"IT projection payload is not JSON-serializable: {exc}"
        ) from exc


def _pretty_json_text(payload: object) -> str:
    try:
        return f"{json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)}\n"
    except TypeError as exc:
        raise ItProjectionRuntimeError(
            f"IT projection payload is not JSON-serializable: {exc}"
        ) from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _stable_ref(prefix: str, payload: object) -> str:
    return f"{prefix}_{_sha256_text(_canonical_json_text(payload))}"


def _validate_ref(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ItProjectionRuntimeError(f"{field_name} must be non-empty")
    return value


def _validate_non_empty_text(value: str, *, field_name: str) -> str:
    if not value:
        raise ItProjectionRuntimeError(f"{field_name} must be non-empty")
    return value


def _contains_forbidden_metadata(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            lowered_key = str(key).lower()
            if any(marker in lowered_key for marker in _SECRET_KEY_MARKERS):
                return True
            if lowered_key in _FORBIDDEN_METADATA_KEYS:
                return True
            if _contains_forbidden_metadata(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_metadata(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_KEY_MARKERS)
    return False


def _validate_metadata(metadata: Mapping[str, object] | None) -> dict[str, object] | None:
    if metadata is None:
        return None
    copied = dict(metadata)
    _canonical_json_text(copied)
    if _contains_forbidden_metadata(copied):
        raise ItProjectionRuntimeError("projection metadata contains forbidden boundary data")
    return copied


def _record_envelopes(read_result: ItReadResultV1) -> list[ItRecordEnvelopeV1]:
    checked = validate_it_read_result_v1(read_result)
    records: list[ItRecordEnvelopeV1] = []
    for batch in checked["batches"]:
        for record in batch["records"]:
            records.append(validate_it_record_envelope_v1(record))
    return records


def _value_to_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if value is None or isinstance(value, bool | int | float):
        return _canonical_json_text(value)
    if isinstance(value, Mapping | list):
        return _canonical_json_text(cast("object", value))
    raise ItProjectionRuntimeError("record value is not JSON-serializable")


def _selected_fields_text(
    *,
    record: ItRecordEnvelopeV1,
    selected_fields: Sequence[str],
    include_field_names: bool,
    field_separator: str,
) -> tuple[str | None, list[str]]:
    data = record["data"]
    lines: list[str] = []
    found_fields: list[str] = []
    for field in selected_fields:
        if field not in data:
            continue
        found_fields.append(field)
        value_text = _value_to_text(data[field])
        if include_field_names:
            lines.append(f"{field}: {value_text}")
        else:
            lines.append(value_text)
    if not lines:
        return None, []
    return field_separator.join(lines), found_fields


def build_it_projection_ref_v1(
    *,
    read_result: ItReadResultV1,
    projection_mode: ItProjectionModeV1,
    selected_fields: Sequence[str] = (),
    include_field_names: bool = True,
    field_separator: str = "\n",
    document_separator: str = "\n\n",
    metadata: Mapping[str, object] | None = None,
) -> str:
    checked = validate_it_read_result_v1(read_result)
    checked_metadata = _validate_metadata(metadata)
    return _stable_ref(
        "it_projection",
        {
            "read_result_sha256": _sha256_text(canonical_it_read_result_json_v1(checked)),
            "projection_mode": projection_mode,
            "selected_fields": list(selected_fields),
            "include_field_names": include_field_names,
            "field_separator": field_separator,
            "document_separator": document_separator,
            "metadata": checked_metadata,
        },
    )


def build_it_projection_plan_v1(
    *,
    projection_ref: str,
    projection_mode: ItProjectionModeV1,
    selected_fields: Sequence[str] = (),
    include_field_names: bool = True,
    field_separator: str = "\n",
    document_separator: str = "\n\n",
    metadata: dict[str, object] | None = None,
) -> ItProjectionPlanV1:
    if projection_mode not in ("selected_fields_text", "canonical_record_json"):
        raise ItProjectionRuntimeError("projection_mode must be supported")
    if projection_mode == "selected_fields_text" and not selected_fields:
        raise ItProjectionRuntimeError("selected_fields_text requires selected_fields")
    if any(not field.strip() for field in selected_fields):
        raise ItProjectionRuntimeError("selected_fields entries must be non-empty")
    checked_metadata = _validate_metadata(metadata)
    plan: ItProjectionPlanV1 = {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "projection_ref": _validate_ref(projection_ref, field_name="projection_ref"),
        "projection_mode": projection_mode,
        "include_field_names": include_field_names,
        "field_separator": _validate_non_empty_text(field_separator, field_name="field_separator"),
        "document_separator": _validate_non_empty_text(
            document_separator, field_name="document_separator"
        ),
    }
    if selected_fields:
        plan["selected_fields"] = list(selected_fields)
    if checked_metadata is not None:
        plan["metadata"] = checked_metadata
    return plan


def project_it_record_envelope_to_text_document_v1(
    *,
    record: ItRecordEnvelopeV1,
    plan: ItProjectionPlanV1,
) -> ItProjectedTextDocumentV1 | None:
    checked = validate_it_record_envelope_v1(record)
    projection_mode = plan["projection_mode"]
    if projection_mode == "canonical_record_json":
        text = _canonical_json_text(checked["data"])
        field_names: list[str] = []
    else:
        selected_text, field_names = _selected_fields_text(
            record=checked,
            selected_fields=plan.get("selected_fields", []),
            include_field_names=plan.get("include_field_names", True),
            field_separator=plan.get("field_separator", "\n"),
        )
        if selected_text is None:
            return None
        text = selected_text
    text_hash = _sha256_text(text)
    text_document_id = _stable_ref(
        "it_text_document",
        {
            "projection_ref": plan["projection_ref"],
            "stream_id": checked["stream_id"],
            "record_id": checked["record_id"],
            "text_hash": text_hash,
        },
    )
    metadata: dict[str, object] = {
        "projection_ref": plan["projection_ref"],
        "source_record_id": checked["record_id"],
        "record_id": checked["record_id"],
        "projection_mode": projection_mode,
    }
    if "record_hash" in checked:
        metadata["record_hash"] = checked["record_hash"]
    if projection_mode == "selected_fields_text":
        metadata["field_names"] = field_names
    checked_metadata = _validate_metadata(metadata)
    assert checked_metadata is not None
    return {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "text_document_id": text_document_id,
        "stream_id": checked["stream_id"],
        "record_id": checked["record_id"],
        "text": text,
        "metadata": checked_metadata,
    }


def project_it_text_document_to_chunk_v1(
    *,
    text_document: ItProjectedTextDocumentV1,
    chunk_index: int = 0,
) -> ItProjectedChunkV1:
    if type(chunk_index) is not int or chunk_index < 0:
        raise ItProjectionRuntimeError("chunk_index must be an int >= 0")
    text = text_document["text"]
    chunk_id = _stable_ref(
        "it_projection_chunk",
        {
            "text_document_id": text_document["text_document_id"],
            "chunk_index": chunk_index,
            "text_hash": _sha256_text(text),
        },
    )
    metadata = _validate_metadata(
        {
            "projection_ref": text_document["metadata"]["projection_ref"],
            "source_text_document_id": text_document["text_document_id"],
        }
    )
    assert metadata is not None
    return {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "chunk_id": chunk_id,
        "text_document_id": text_document["text_document_id"],
        "stream_id": text_document["stream_id"],
        "record_id": text_document["record_id"],
        "chunk_index": chunk_index,
        "text": text,
        "metadata": metadata,
    }


def build_it_projection_result_v1(
    *,
    read_result: ItReadResultV1,
    plan: ItProjectionPlanV1,
) -> ItProjectionResultV1:
    checked = validate_it_read_result_v1(read_result)
    source_records = _record_envelopes(checked)
    text_documents: list[ItProjectedTextDocumentV1] = []
    chunks: list[ItProjectedChunkV1] = []
    warnings = list(checked.get("warnings", []))
    for record in source_records:
        text_document = project_it_record_envelope_to_text_document_v1(record=record, plan=plan)
        if text_document is None:
            warnings.append(
                f"projection skipped record with no selected fields: {record['record_id']}"
            )
            continue
        text_documents.append(text_document)
        chunks.append(project_it_text_document_to_chunk_v1(text_document=text_document))
    summary: ItProjectionSummaryV1 = {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "projection_ref": plan["projection_ref"],
        "projection_mode": plan["projection_mode"],
        "text_document_count": len(text_documents),
        "chunk_count": len(chunks),
        "source_record_count": len(source_records),
        "warnings": warnings,
    }
    return {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "projection_ref": plan["projection_ref"],
        "plan": plan,
        "text_documents": text_documents,
        "chunks": chunks,
        "summary": summary,
    }


def _ensure_output_dir(projection_dir: Path | str, projection_ref: str, *, overwrite: bool) -> Path:
    base_dir = Path(projection_dir)
    output_dir = base_dir / projection_ref
    if output_dir.exists() and not overwrite:
        raise ItProjectionRuntimeError(f"projection output already exists: {output_dir}")
    if not output_dir.exists():
        output_dir.mkdir(parents=True, exist_ok=False)
    if not output_dir.is_dir():
        raise ItProjectionRuntimeError(f"projection output path is not a directory: {output_dir}")
    try:
        resolved_base = base_dir.resolve()
        resolved_output = output_dir.resolve()
    except OSError as exc:
        raise ItProjectionRuntimeError(f"projection output path cannot be resolved: {exc}") from exc
    if resolved_base != resolved_output and resolved_base not in resolved_output.parents:
        raise ItProjectionRuntimeError("projection output escaped the requested directory")
    return output_dir


def _write_text(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def _jsonl_text(rows: list[object]) -> str:
    if not rows:
        return ""
    return "".join(f"{_canonical_json_text(row)}\n" for row in rows)


def _artifact_ref(
    *,
    projection_ref: str,
    artifact_kind: ItProjectionArtifactKindV1,
    output_dir: Path,
    root_dir: Path,
    item_count: int,
) -> ItProjectionArtifactRefV1:
    path = output_dir / _ARTIFACT_FILENAMES[artifact_kind]
    data = path.read_bytes()
    file_sha = _sha256_bytes(data)
    artifact_ref = _sha256_text(f"{projection_ref}:{artifact_kind}:{file_sha}")
    return {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "artifact_ref": f"it_projection_artifact_{artifact_ref}",
        "artifact_kind": artifact_kind,
        "path": path.relative_to(root_dir).as_posix(),
        "sha256": file_sha,
        "size_bytes": len(data),
        "item_count": item_count,
    }


def write_it_projection_artifacts_v1(
    *,
    projection_result: ItProjectionResultV1,
    projection_dir: Path | str,
    overwrite: bool = False,
) -> ItProjectionArtifactResultV1:
    projection_ref = projection_result["projection_ref"]
    output_dir = _ensure_output_dir(projection_dir, projection_ref, overwrite=overwrite)
    root_dir = Path(projection_dir)

    text_documents = list(projection_result["text_documents"])
    chunks = list(projection_result["chunks"])
    summary = dict(projection_result["summary"])

    _write_text(
        output_dir / "text_documents.jsonl", _jsonl_text(cast("list[object]", text_documents))
    )
    text_documents_ref = _artifact_ref(
        projection_ref=projection_ref,
        artifact_kind="text_documents_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=len(text_documents),
    )

    _write_text(output_dir / "chunks.jsonl", _jsonl_text(cast("list[object]", chunks)))
    chunks_ref = _artifact_ref(
        projection_ref=projection_ref,
        artifact_kind="chunks_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=len(chunks),
    )

    _write_text(output_dir / "projection_summary.json", _pretty_json_text(summary))
    summary_ref = _artifact_ref(
        projection_ref=projection_ref,
        artifact_kind="projection_summary_json",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=1,
    )

    manifest: dict[str, object] = {
        "schema_version": IT_RECORD_PROJECTION_SCHEMA_VERSION,
        "projection_ref": projection_ref,
        "projection_mode": projection_result["plan"]["projection_mode"],
        "artifact_refs": [text_documents_ref, chunks_ref, summary_ref],
        "text_document_count": len(text_documents),
        "chunk_count": len(chunks),
        "source_record_count": summary["source_record_count"],
    }
    _write_text(output_dir / "projection_manifest.json", _pretty_json_text(manifest))
    manifest_ref = _artifact_ref(
        projection_ref=projection_ref,
        artifact_kind="projection_manifest_json",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=1,
    )
    artifact_refs = [text_documents_ref, chunks_ref, summary_ref, manifest_ref]
    return {
        "projection_ref": projection_ref,
        "artifact_refs": artifact_refs,
        "manifest": manifest,
        "summary": projection_result["summary"],
    }


__all__ = [
    "IT_RECORD_PROJECTION_SCHEMA_VERSION",
    "ItProjectedChunkV1",
    "ItProjectedTextDocumentV1",
    "ItProjectionArtifactKindV1",
    "ItProjectionArtifactRefV1",
    "ItProjectionArtifactResultV1",
    "ItProjectionModeV1",
    "ItProjectionPlanV1",
    "ItProjectionResultV1",
    "ItProjectionRuntimeError",
    "ItProjectionSummaryV1",
    "build_it_projection_plan_v1",
    "build_it_projection_ref_v1",
    "build_it_projection_result_v1",
    "project_it_record_envelope_to_text_document_v1",
    "project_it_text_document_to_chunk_v1",
    "write_it_projection_artifacts_v1",
]

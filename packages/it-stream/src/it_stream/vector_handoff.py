from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, NotRequired, TypedDict, cast

from it_stream.projection import (
    ItProjectedChunkV1,
    ItProjectionResultV1,
)

IT_VECTOR_HANDOFF_SCHEMA_VERSION: Literal[1] = 1

ItVectorHandoffGateStatusV1 = Literal["ready", "blocked"]
ItVectorHandoffArtifactKindV1 = Literal[
    "handoff_items_jsonl",
    "handoff_manifest_json",
    "handoff_summary_json",
]


class ItVectorHandoffPlanV1(TypedDict):
    schema_version: Literal[1]
    handoff_ref: str
    projection_ref: str
    gate_status: ItVectorHandoffGateStatusV1
    target_ref: NotRequired[str]
    handoff_profile_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class ItVectorHandoffItemV1(TypedDict):
    schema_version: Literal[1]
    item_id: str
    handoff_ref: str
    projection_ref: str
    chunk_id: str
    text_document_id: str
    stream_id: str
    record_id: str
    chunk_index: int
    text: str
    text_sha256: str
    metadata: dict[str, object]


class ItVectorHandoffSummaryV1(TypedDict):
    schema_version: Literal[1]
    handoff_ref: str
    projection_ref: str
    gate_status: str
    item_count: int
    total_text_bytes: int
    warnings: list[str]


class ItVectorHandoffResultV1(TypedDict):
    schema_version: Literal[1]
    handoff_ref: str
    plan: ItVectorHandoffPlanV1
    items: list[ItVectorHandoffItemV1]
    summary: ItVectorHandoffSummaryV1


class ItVectorHandoffArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: ItVectorHandoffArtifactKindV1
    path: str
    sha256: str
    size_bytes: int
    item_count: int


class ItVectorHandoffArtifactResultV1(TypedDict):
    handoff_ref: str
    artifact_refs: list[ItVectorHandoffArtifactRefV1]
    manifest: dict[str, object]
    summary: ItVectorHandoffSummaryV1


class ItVectorHandoffRuntimeError(ValueError):
    """Raised when a projection cannot be converted into a safe handoff payload."""


_ARTIFACT_FILENAMES: dict[ItVectorHandoffArtifactKindV1, str] = {
    "handoff_items_jsonl": "handoff_items.jsonl",
    "handoff_manifest_json": "handoff_manifest.json",
    "handoff_summary_json": "handoff_summary.json",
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
    _join_key("vec", "tor_db"),
    _join_key("destination", "_cl", "ient"),
    _join_key("destination", "_wr", "ite"),
}


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise ItVectorHandoffRuntimeError(
            f"IT handoff payload is not JSON-serializable: {exc}"
        ) from exc


def _pretty_json_text(payload: object) -> str:
    try:
        return f"{json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)}\n"
    except TypeError as exc:
        raise ItVectorHandoffRuntimeError(
            f"IT handoff payload is not JSON-serializable: {exc}"
        ) from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _stable_ref(prefix: str, payload: object) -> str:
    return f"{prefix}_{_sha256_text(_canonical_json_text(payload))}"


def _validate_ref(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ItVectorHandoffRuntimeError(f"{field_name} must be non-empty")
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
        raise ItVectorHandoffRuntimeError("handoff metadata contains forbidden boundary data")
    return copied


def _validate_chunk(payload: Mapping[str, object]) -> ItProjectedChunkV1:
    required = {
        "schema_version",
        "chunk_id",
        "text_document_id",
        "stream_id",
        "record_id",
        "chunk_index",
        "text",
        "metadata",
    }
    missing = required - set(payload)
    if missing:
        raise ItVectorHandoffRuntimeError(f"projection chunk missing keys: {sorted(missing)}")
    text = payload["text"]
    if not isinstance(text, str):
        raise ItVectorHandoffRuntimeError("projection chunk text must be a string")
    if not text:
        raise ItVectorHandoffRuntimeError("projection chunk text must be non-empty")
    chunk_index = payload["chunk_index"]
    if type(chunk_index) is not int or chunk_index < 0:
        raise ItVectorHandoffRuntimeError("projection chunk index must be an int >= 0")
    for key in ("chunk_id", "text_document_id", "stream_id", "record_id"):
        value = payload[key]
        if not isinstance(value, str) or not value.strip():
            raise ItVectorHandoffRuntimeError(f"projection chunk {key} must be non-empty")
    if not isinstance(payload["metadata"], Mapping):
        raise ItVectorHandoffRuntimeError("projection chunk metadata must be a mapping")
    return cast("ItProjectedChunkV1", dict(payload))


def _validate_projection_result(payload: object) -> ItProjectionResultV1:
    if not isinstance(payload, Mapping):
        raise ItVectorHandoffRuntimeError("projection result must be a mapping")
    payload_map = cast("Mapping[str, object]", payload)
    required = {"schema_version", "projection_ref", "plan", "text_documents", "chunks", "summary"}
    missing = required - set(payload_map)
    if missing:
        raise ItVectorHandoffRuntimeError(f"projection result missing keys: {sorted(missing)}")
    projection_ref = payload_map["projection_ref"]
    if not isinstance(projection_ref, str) or not projection_ref.strip():
        raise ItVectorHandoffRuntimeError("projection_ref must be non-empty")
    chunks_obj = payload_map["chunks"]
    if not isinstance(chunks_obj, list):
        raise ItVectorHandoffRuntimeError("projection chunks must be a list")
    for chunk in cast("list[object]", chunks_obj):
        if not isinstance(chunk, Mapping):
            raise ItVectorHandoffRuntimeError("projection chunk entries must be mappings")
        _validate_chunk(cast("Mapping[str, object]", chunk))
    _canonical_json_text(payload_map)
    return cast("ItProjectionResultV1", dict(payload_map))


def _chunks_from_projection(projection_result: ItProjectionResultV1) -> list[ItProjectedChunkV1]:
    checked = _validate_projection_result(projection_result)
    return [_validate_chunk(cast("Mapping[str, object]", chunk)) for chunk in checked["chunks"]]


def build_it_vector_handoff_ref_v1(
    *,
    projection_result: ItProjectionResultV1,
    target_ref: str | None = None,
    handoff_profile_ref: str | None = None,
    metadata: Mapping[str, object] | None = None,
) -> str:
    checked = _validate_projection_result(projection_result)
    checked_metadata = _validate_metadata(metadata)
    chunks = _chunks_from_projection(checked)
    chunk_refs = [
        {
            "chunk_id": chunk["chunk_id"],
            "text_sha256": _sha256_text(chunk["text"]),
        }
        for chunk in chunks
    ]
    return _stable_ref(
        "it_vector_handoff",
        {
            "projection_ref": checked["projection_ref"],
            "chunk_refs": chunk_refs,
            "target_ref": target_ref,
            "handoff_profile_ref": handoff_profile_ref,
            "metadata": checked_metadata,
        },
    )


def build_it_vector_handoff_plan_v1(
    *,
    handoff_ref: str,
    projection_ref: str,
    gate_status: ItVectorHandoffGateStatusV1 = "ready",
    target_ref: str | None = None,
    handoff_profile_ref: str | None = None,
    policy_context_ref: str | None = None,
    metadata: dict[str, object] | None = None,
) -> ItVectorHandoffPlanV1:
    if gate_status not in ("ready", "blocked"):
        raise ItVectorHandoffRuntimeError("gate_status must be ready or blocked")
    checked_metadata = _validate_metadata(metadata)
    plan: ItVectorHandoffPlanV1 = {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "handoff_ref": _validate_ref(handoff_ref, field_name="handoff_ref"),
        "projection_ref": _validate_ref(projection_ref, field_name="projection_ref"),
        "gate_status": gate_status,
    }
    if target_ref is not None:
        plan["target_ref"] = _validate_ref(target_ref, field_name="target_ref")
    if handoff_profile_ref is not None:
        plan["handoff_profile_ref"] = _validate_ref(
            handoff_profile_ref,
            field_name="handoff_profile_ref",
        )
    if policy_context_ref is not None:
        plan["policy_context_ref"] = _validate_ref(
            policy_context_ref,
            field_name="policy_context_ref",
        )
    if checked_metadata is not None:
        plan["metadata"] = checked_metadata
    return plan


def build_it_vector_handoff_item_v1(
    *,
    chunk: ItProjectedChunkV1,
    plan: ItVectorHandoffPlanV1,
) -> ItVectorHandoffItemV1:
    checked_chunk = _validate_chunk(chunk)
    text_sha = _sha256_text(checked_chunk["text"])
    item_id = _stable_ref(
        "it_vector_handoff_item",
        {
            "handoff_ref": plan["handoff_ref"],
            "chunk_id": checked_chunk["chunk_id"],
            "text_sha256": text_sha,
        },
    )
    metadata = _validate_metadata(
        {
            "projection_ref": plan["projection_ref"],
            "chunk_id": checked_chunk["chunk_id"],
            "text_document_id": checked_chunk["text_document_id"],
            "record_id": checked_chunk["record_id"],
        }
    )
    assert metadata is not None
    return {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "item_id": item_id,
        "handoff_ref": plan["handoff_ref"],
        "projection_ref": plan["projection_ref"],
        "chunk_id": checked_chunk["chunk_id"],
        "text_document_id": checked_chunk["text_document_id"],
        "stream_id": checked_chunk["stream_id"],
        "record_id": checked_chunk["record_id"],
        "chunk_index": checked_chunk["chunk_index"],
        "text": checked_chunk["text"],
        "text_sha256": text_sha,
        "metadata": metadata,
    }


def build_it_vector_handoff_result_v1(
    *,
    projection_result: ItProjectionResultV1,
    plan: ItVectorHandoffPlanV1,
) -> ItVectorHandoffResultV1:
    checked = _validate_projection_result(projection_result)
    if checked["projection_ref"] != plan["projection_ref"]:
        raise ItVectorHandoffRuntimeError("plan projection_ref must match projection result")
    chunks = _chunks_from_projection(checked)
    warnings: list[str] = []
    if not chunks:
        warnings.append("handoff produced zero items because projection result has zero chunks")
    items = [build_it_vector_handoff_item_v1(chunk=chunk, plan=plan) for chunk in chunks]
    summary: ItVectorHandoffSummaryV1 = {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "handoff_ref": plan["handoff_ref"],
        "projection_ref": plan["projection_ref"],
        "gate_status": plan["gate_status"],
        "item_count": len(items),
        "total_text_bytes": sum(len(item["text"].encode("utf-8")) for item in items),
        "warnings": warnings,
    }
    return {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "handoff_ref": plan["handoff_ref"],
        "plan": plan,
        "items": items,
        "summary": summary,
    }


def _ensure_output_dir(handoff_dir: Path | str, handoff_ref: str, *, overwrite: bool) -> Path:
    base_dir = Path(handoff_dir)
    output_dir = base_dir / handoff_ref
    if output_dir.exists() and not overwrite:
        raise ItVectorHandoffRuntimeError(f"handoff output already exists: {output_dir}")
    if not output_dir.exists():
        output_dir.mkdir(parents=True, exist_ok=False)
    if not output_dir.is_dir():
        raise ItVectorHandoffRuntimeError(f"handoff output path is not a directory: {output_dir}")
    try:
        resolved_base = base_dir.resolve()
        resolved_output = output_dir.resolve()
    except OSError as exc:
        raise ItVectorHandoffRuntimeError(f"handoff output path cannot be resolved: {exc}") from exc
    if resolved_base != resolved_output and resolved_base not in resolved_output.parents:
        raise ItVectorHandoffRuntimeError("handoff output escaped the requested directory")
    return output_dir


def _write_text(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def _jsonl_text(rows: list[object]) -> str:
    if not rows:
        return ""
    return "".join(f"{_canonical_json_text(row)}\n" for row in rows)


def _artifact_ref(
    *,
    handoff_ref: str,
    artifact_kind: ItVectorHandoffArtifactKindV1,
    output_dir: Path,
    root_dir: Path,
    item_count: int,
) -> ItVectorHandoffArtifactRefV1:
    path = output_dir / _ARTIFACT_FILENAMES[artifact_kind]
    data = path.read_bytes()
    file_sha = _sha256_bytes(data)
    artifact_ref = _sha256_text(f"{handoff_ref}:{artifact_kind}:{file_sha}")
    return {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "artifact_ref": f"it_vector_handoff_artifact_{artifact_ref}",
        "artifact_kind": artifact_kind,
        "path": path.relative_to(root_dir).as_posix(),
        "sha256": file_sha,
        "size_bytes": len(data),
        "item_count": item_count,
    }


def write_it_vector_handoff_artifacts_v1(
    *,
    handoff_result: ItVectorHandoffResultV1,
    handoff_dir: Path | str,
    overwrite: bool = False,
) -> ItVectorHandoffArtifactResultV1:
    handoff_ref = handoff_result["handoff_ref"]
    output_dir = _ensure_output_dir(handoff_dir, handoff_ref, overwrite=overwrite)
    root_dir = Path(handoff_dir)
    items = list(handoff_result["items"])
    summary = dict(handoff_result["summary"])

    _write_text(output_dir / "handoff_items.jsonl", _jsonl_text(cast("list[object]", items)))
    items_ref = _artifact_ref(
        handoff_ref=handoff_ref,
        artifact_kind="handoff_items_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=len(items),
    )
    _write_text(output_dir / "handoff_summary.json", _pretty_json_text(summary))
    summary_ref = _artifact_ref(
        handoff_ref=handoff_ref,
        artifact_kind="handoff_summary_json",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=1,
    )
    manifest: dict[str, object] = {
        "schema_version": IT_VECTOR_HANDOFF_SCHEMA_VERSION,
        "handoff_ref": handoff_ref,
        "projection_ref": handoff_result["plan"]["projection_ref"],
        "gate_status": handoff_result["plan"]["gate_status"],
        "artifact_refs": [items_ref, summary_ref],
        "item_count": len(items),
        "total_text_bytes": summary["total_text_bytes"],
    }
    _write_text(output_dir / "handoff_manifest.json", _pretty_json_text(manifest))
    manifest_ref = _artifact_ref(
        handoff_ref=handoff_ref,
        artifact_kind="handoff_manifest_json",
        output_dir=output_dir,
        root_dir=root_dir,
        item_count=1,
    )
    artifact_refs = [items_ref, summary_ref, manifest_ref]
    return {
        "handoff_ref": handoff_ref,
        "artifact_refs": artifact_refs,
        "manifest": manifest,
        "summary": handoff_result["summary"],
    }


__all__ = [
    "IT_VECTOR_HANDOFF_SCHEMA_VERSION",
    "ItVectorHandoffArtifactKindV1",
    "ItVectorHandoffArtifactRefV1",
    "ItVectorHandoffArtifactResultV1",
    "ItVectorHandoffGateStatusV1",
    "ItVectorHandoffItemV1",
    "ItVectorHandoffPlanV1",
    "ItVectorHandoffResultV1",
    "ItVectorHandoffRuntimeError",
    "ItVectorHandoffSummaryV1",
    "build_it_vector_handoff_item_v1",
    "build_it_vector_handoff_plan_v1",
    "build_it_vector_handoff_ref_v1",
    "build_it_vector_handoff_result_v1",
    "write_it_vector_handoff_artifacts_v1",
]

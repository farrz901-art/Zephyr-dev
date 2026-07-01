from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.artifact_manifest import (
    MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
    MinimalArtifactSourceRefV1,
    validate_minimal_artifact_source_ref_v1,
)
from zephyr_core.contracts.v2.source_identity_contracts import (
    SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
    SourceArtifactRefV1,
    SourceIdentitySetV1,
    SourceRecordRefV1,
    SourceSystemRefV1,
    sha256_source_identity_set_v1,
    validate_source_artifact_ref_v1,
    validate_source_identity_set_v1,
    validate_source_record_ref_v1,
    validate_source_system_ref_v1,
)
from zephyr_ingest.source_contracts import (
    LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
    LOCAL_JSON_FILE_SOURCE_SPEC_ID,
    LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
    LOCAL_TEXT_FILE_SOURCE_SPEC_ID,
    normalize_source_contract_id,
)
from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1
from zephyr_ingest.task_v1 import TaskDocumentInputV1

_LOCAL_JSON_EXTENSION: Final = ".json"
_LOCAL_JSON_MEDIA_TYPE: Final = "application/json"
_LOCAL_TEXT_URI_SCHEME: Final = "local_text_file"
_LOCAL_JSON_URI_SCHEME: Final = "local_json_file"
_LOCAL_TEXT_ID_KIND: Final[Literal["local_text"]] = "local_text"
_LOCAL_JSON_ID_KIND: Final[Literal["local_json"]] = "local_json"
_LOCAL_SOURCE_URI_VISIBILITY: Final[Literal["public"]] = "public"
_LOCAL_SOURCE_IDENTITY_VISIBILITY: Final[Literal["internal"]] = "internal"
_LOCAL_SOURCE_PATH_POLICY: Final = "logical_uri_only"


@dataclass(frozen=True, slots=True)
class _LocalSourceFileFacts:
    filename: str
    extension: str
    media_type: str
    size_bytes: int
    content_sha256: str


def _require_non_empty_text(value: str, *, field_name: str) -> str:
    if value.strip() == "":
        raise ValueError(f"{field_name} must be non-empty")
    return value


def _canonical_json(payload: Mapping[str, object]) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha16(payload: Mapping[str, object]) -> str:
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()[:16]


def _identity_material(
    *,
    source_system_kind: str,
    flow_kind: str,
    source_contract_id: str,
    source_spec_id: str,
    source_id: str,
    facts: _LocalSourceFileFacts,
) -> dict[str, object]:
    return {
        "source_system_kind": source_system_kind,
        "flow_kind": flow_kind,
        "source_contract_id": source_contract_id,
        "source_spec_id": source_spec_id,
        "source_id": source_id,
        "filename": facts.filename,
        "extension": facts.extension,
        "size_bytes": facts.size_bytes,
        "content_sha256": facts.content_sha256,
    }


def _build_ids(*, kind: str, material: Mapping[str, object]) -> tuple[str, str, str, str]:
    digest = _sha16(material)
    return (
        f"source_ref_{kind}_{digest}",
        f"source_record_{kind}_{digest}",
        f"source_version_content_{digest}",
        f"source_artifact_{kind}_{digest}",
    )


def _source_uri(*, scheme: str, filename: str) -> str:
    return f"{scheme}://{filename}"


def _path_uses_url_scheme(path: str) -> bool:
    parsed = urlparse(path)
    windows_drive_path = len(path) >= 3 and path[1] == ":" and path[2] in {"\\", "/"}
    return bool(parsed.scheme and not windows_drive_path)


def _validate_local_path(path: str | Path) -> Path:
    path_value = str(path)
    if _path_uses_url_scheme(path_value):
        raise ValueError("P1-G03 local source identity path must not use a URL scheme")
    if any(part == ".." for part in path_value.replace("\\", "/").split("/")):
        raise ValueError("P1-G03 local source identity path traversal is not allowed")
    candidate = Path(path_value)
    if any(part == ".." for part in candidate.parts):
        raise ValueError("P1-G03 local source identity path traversal is not allowed")
    if candidate.is_symlink():
        raise ValueError("P1-G03 local source identity symlink inputs are not supported")
    if candidate.is_dir():
        raise ValueError("P1-G03 local source identity directory paths are not supported")
    if not candidate.exists():
        raise ValueError("P1-G03 local source identity path does not exist")
    return candidate.resolve()


def _local_json_file_facts(path: str | Path) -> _LocalSourceFileFacts:
    resolved_path = _validate_local_path(path)
    extension = resolved_path.suffix.lower()
    if extension != _LOCAL_JSON_EXTENSION:
        raise ValueError("P1-G03 local JSON source identity supports only .json")
    size_bytes = resolved_path.stat().st_size
    if size_bytes <= 0:
        raise ValueError("P1-G03 local JSON source identity input must not be empty")
    raw_bytes = resolved_path.read_bytes()
    if b"\x00" in raw_bytes:
        raise ValueError(
            "P1-G03 local JSON source identity binary-looking content is not supported"
        )
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("P1-G03 local JSON source identity input must be UTF-8") from exc
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError("P1-G03 local JSON source identity input must parse as JSON") from exc
    if not isinstance(parsed, (dict, list)):
        raise ValueError("P1-G03 local JSON source identity top-level JSON must be object or list")
    return _LocalSourceFileFacts(
        filename=resolved_path.name,
        extension=extension,
        media_type=_LOCAL_JSON_MEDIA_TYPE,
        size_bytes=size_bytes,
        content_sha256=hashlib.sha256(raw_bytes).hexdigest(),
    )


def _local_text_file_facts(
    *,
    path: str | Path,
    source_id: str,
    metadata: Mapping[str, Any] | None,
) -> _LocalSourceFileFacts:
    artifact = build_local_file_artifact_v1(path=path, source_id=source_id, metadata=metadata)
    return _LocalSourceFileFacts(
        filename=artifact["filename"],
        extension=artifact["extension"],
        media_type=artifact["media_type"],
        size_bytes=artifact["size_bytes"],
        content_sha256=artifact["content_sha256"],
    )


def _build_local_source_identity_set_v1(
    *,
    kind: Literal["local_text", "local_json"],
    flow_kind: Literal["uns", "it"],
    source_contract_id: str,
    source_spec_id: str,
    uri_scheme: str,
    artifact_kind: Literal["raw_document_ref", "raw_record_ref"],
    record_kind: Literal["document", "structured_record"],
    source_id: str,
    discovered_at_utc: str,
    facts: _LocalSourceFileFacts,
    metadata: Mapping[str, Any] | None,
) -> SourceIdentitySetV1:
    safe_source_id = _require_non_empty_text(source_id, field_name="source_id")
    observed_at = _require_non_empty_text(discovered_at_utc, field_name="discovered_at_utc")
    material = _identity_material(
        source_system_kind="filesystem",
        flow_kind=flow_kind,
        source_contract_id=source_contract_id,
        source_spec_id=source_spec_id,
        source_id=safe_source_id,
        facts=facts,
    )
    source_ref, record_id, version_ref, artifact_ref = _build_ids(kind=kind, material=material)
    logical_uri = _source_uri(scheme=uri_scheme, filename=facts.filename)
    source_payload: dict[str, object] = {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source_ref": source_ref,
        "source_system_kind": "filesystem",
        "flow_kind": flow_kind,
        "source_contract_id": source_contract_id,
        "source_spec_id": source_spec_id,
        "display_name": facts.filename,
    }
    if metadata is not None:
        source_payload["metadata"] = dict(metadata)
    source: SourceSystemRefV1 = validate_source_system_ref_v1(source_payload)
    record: SourceRecordRefV1 = validate_source_record_ref_v1(
        {
            "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
            "source_ref": source_ref,
            "record_id": record_id,
            "record_kind": record_kind,
            "record_version": {
                "version_kind": "content_hash",
                "version_ref": version_ref,
                "content_sha256": facts.content_sha256,
                "observed_at_utc": observed_at,
            },
            "source_uri": logical_uri,
            "source_path": logical_uri,
            "display_name": facts.filename,
            "discovered_at_utc": observed_at,
        }
    )
    artifact: SourceArtifactRefV1 = validate_source_artifact_ref_v1(
        {
            "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
            "artifact_ref": artifact_ref,
            "artifact_kind": artifact_kind,
            "source_ref": source_ref,
            "record_ref": record_id,
            "version_ref": version_ref,
            "content_type": facts.media_type,
            "size_bytes": facts.size_bytes,
            "created_at_utc": observed_at,
        }
    )
    return validate_source_identity_set_v1(
        {
            "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
            "source": source,
            "records": [record],
            "artifacts": [artifact],
        }
    )


def build_local_text_file_source_identity_set_v1(
    *,
    path: str | Path,
    source_id: str,
    discovered_at_utc: str,
    metadata: Mapping[str, Any] | None = None,
) -> SourceIdentitySetV1:
    facts = _local_text_file_facts(path=path, source_id=source_id, metadata=metadata)
    return _build_local_source_identity_set_v1(
        kind=_LOCAL_TEXT_ID_KIND,
        flow_kind="uns",
        source_contract_id=LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
        source_spec_id=LOCAL_TEXT_FILE_SOURCE_SPEC_ID,
        uri_scheme=_LOCAL_TEXT_URI_SCHEME,
        artifact_kind="raw_document_ref",
        record_kind="document",
        source_id=source_id,
        discovered_at_utc=discovered_at_utc,
        facts=facts,
        metadata=metadata,
    )


def build_local_json_file_source_identity_set_v1(
    *,
    path: str | Path,
    source_id: str,
    discovered_at_utc: str,
    metadata: Mapping[str, Any] | None = None,
) -> SourceIdentitySetV1:
    facts = _local_json_file_facts(path)
    return _build_local_source_identity_set_v1(
        kind=_LOCAL_JSON_ID_KIND,
        flow_kind="it",
        source_contract_id=LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
        source_spec_id=LOCAL_JSON_FILE_SOURCE_SPEC_ID,
        uri_scheme=_LOCAL_JSON_URI_SCHEME,
        artifact_kind="raw_record_ref",
        record_kind="structured_record",
        source_id=source_id,
        discovered_at_utc=discovered_at_utc,
        facts=facts,
        metadata=metadata,
    )


def _resolve_local_contract_id(
    *, task_kind: Literal["uns", "it"], document: TaskDocumentInputV1
) -> str:
    raw_contract_id = document.source_contract_id
    if raw_contract_id is None:
        resolved = normalize_source_contract_id(
            task_kind=task_kind,
            task_document_source=document.source,
        )
        if resolved is None:
            raise ValueError("P1-G03 task document source does not resolve to a local contract")
        return resolved
    resolved = normalize_source_contract_id(
        task_kind=task_kind,
        task_document_source=raw_contract_id,
    )
    return resolved if resolved is not None else raw_contract_id.strip().lower()


def build_source_identity_set_from_task_document_v1(
    *,
    task_kind: Literal["uns", "it"],
    document: TaskDocumentInputV1,
    discovered_at_utc: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> SourceIdentitySetV1:
    source_contract_id = _resolve_local_contract_id(task_kind=task_kind, document=document)
    observed_at = discovered_at_utc if discovered_at_utc is not None else document.discovered_at_utc
    if task_kind == "uns" and source_contract_id == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID:
        return build_local_text_file_source_identity_set_v1(
            path=document.uri,
            source_id=document.source,
            discovered_at_utc=observed_at,
            metadata=metadata,
        )
    if task_kind == "it" and source_contract_id == LOCAL_JSON_FILE_SOURCE_CONTRACT_ID:
        return build_local_json_file_source_identity_set_v1(
            path=document.uri,
            source_id=document.source,
            discovered_at_utc=observed_at,
            metadata=metadata,
        )
    raise ValueError("P1-G03 source identity helper supports only local text/markdown and JSON")


def build_minimal_artifact_source_ref_from_source_identity_set_v1(
    identity_set: SourceIdentitySetV1,
) -> MinimalArtifactSourceRefV1:
    validated_identity_set = validate_source_identity_set_v1(
        cast("Mapping[str, object]", identity_set)
    )
    identity_sha256 = sha256_source_identity_set_v1(
        cast("Mapping[str, object]", validated_identity_set)
    )
    first_record = (
        validated_identity_set["records"][0] if validated_identity_set["records"] else None
    )
    first_artifact = (
        validated_identity_set.get("artifacts", [])[0]
        if validated_identity_set.get("artifacts")
        else None
    )
    source_uri = first_record.get("source_uri") if first_record is not None else None
    if source_uri is None:
        source_uri = f"source_identity://{validated_identity_set['source']['source_ref']}"
    record_version = first_record.get("record_version") if first_record is not None else None
    content_sha256 = (
        record_version.get("content_sha256") if isinstance(record_version, Mapping) else None
    )
    size_bytes = first_artifact.get("size_bytes") if first_artifact is not None else None
    return validate_minimal_artifact_source_ref_v1(
        {
            "schema_version": MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
            "source_uri": source_uri,
            "source_sha256": identity_sha256,
            "source_id": validated_identity_set["source"]["source_ref"],
            "source_kind": validated_identity_set["source"]["source_system_kind"],
            "metadata": {
                "source_identity_set_sha256": identity_sha256,
                "source_contract_id": validated_identity_set["source"].get("source_contract_id"),
                "source_spec_id": validated_identity_set["source"].get("source_spec_id"),
                "content_sha256": content_sha256,
                "size_bytes": size_bytes,
                "source_uri_visibility": _LOCAL_SOURCE_URI_VISIBILITY,
                "source_identity_visibility": _LOCAL_SOURCE_IDENTITY_VISIBILITY,
                "source_path_policy": _LOCAL_SOURCE_PATH_POLICY,
            },
        }
    )


def build_minimal_artifact_source_ref_for_local_text_file_v1(
    *,
    path: str | Path,
    source_id: str,
    discovered_at_utc: str,
    metadata: Mapping[str, Any] | None = None,
) -> MinimalArtifactSourceRefV1:
    return build_minimal_artifact_source_ref_from_source_identity_set_v1(
        build_local_text_file_source_identity_set_v1(
            path=path,
            source_id=source_id,
            discovered_at_utc=discovered_at_utc,
            metadata=metadata,
        )
    )


def build_minimal_artifact_source_ref_for_local_json_file_v1(
    *,
    path: str | Path,
    source_id: str,
    discovered_at_utc: str,
    metadata: Mapping[str, Any] | None = None,
) -> MinimalArtifactSourceRefV1:
    return build_minimal_artifact_source_ref_from_source_identity_set_v1(
        build_local_json_file_source_identity_set_v1(
            path=path,
            source_id=source_id,
            discovered_at_utc=discovered_at_utc,
            metadata=metadata,
        )
    )


__all__ = [
    "LOCAL_JSON_FILE_SOURCE_CONTRACT_ID",
    "LOCAL_JSON_FILE_SOURCE_SPEC_ID",
    "LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID",
    "LOCAL_TEXT_FILE_SOURCE_SPEC_ID",
    "build_local_json_file_source_identity_set_v1",
    "build_local_text_file_source_identity_set_v1",
    "build_minimal_artifact_source_ref_for_local_json_file_v1",
    "build_minimal_artifact_source_ref_for_local_text_file_v1",
    "build_minimal_artifact_source_ref_from_source_identity_set_v1",
    "build_source_identity_set_from_task_document_v1",
]

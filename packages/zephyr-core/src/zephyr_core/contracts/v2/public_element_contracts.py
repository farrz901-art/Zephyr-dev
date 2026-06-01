from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PublicElementTypeV1 = Literal[
    "NarrativeText",
    "Title",
    "ListItem",
    "Table",
    "Image",
    "PageBreak",
    "UncategorizedText",
]
PublicChunkTypeV1 = Literal["CompositeElement", "Table", "TableChunk"]
PublicMetadataKnownKeyV1 = Literal[
    "source",
    "page_number",
    "filename",
    "filetype",
    "languages",
    "coordinates",
    "parent_id",
    "data_source",
    "text_as_html",
    "image_base64",
    "entities",
    "extracted_data",
    "record_id",
    "record_version",
    "permissions_snapshot",
]
InternalElementArtifactKindV1 = Literal[
    "backend_element_payload",
    "normalized_element_payload",
    "public_element_payload",
    "public_chunk_payload",
    "ocr_intermediate",
    "layout_intermediate",
    "vlm_intermediate",
    "diagnostic_payload",
]
MachineEvidenceRefKindV1 = Literal[
    "workflow_run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_PUBLIC_ELEMENT_TYPES = {
    "NarrativeText",
    "Title",
    "ListItem",
    "Table",
    "Image",
    "PageBreak",
    "UncategorizedText",
}
_PUBLIC_CHUNK_TYPES = {"CompositeElement", "Table", "TableChunk"}
_INTERNAL_ARTIFACT_KINDS = {
    "backend_element_payload",
    "normalized_element_payload",
    "public_element_payload",
    "public_chunk_payload",
    "ocr_intermediate",
    "layout_intermediate",
    "vlm_intermediate",
    "diagnostic_payload",
}
_MACHINE_EVIDENCE_REF_KINDS = {
    "workflow_run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
}
_PUBLIC_TOP_LEVEL_KEYS = {"schema_version", "type", "element_id", "text", "metadata", "embeddings"}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
}
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "passwd",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")


class PublicElementMetadataV1(TypedDict):
    source: NotRequired[dict[str, Any]]
    page_number: NotRequired[int]
    filename: NotRequired[str]
    filetype: NotRequired[str]
    languages: NotRequired[list[str]]
    coordinates: NotRequired[dict[str, Any]]
    parent_id: NotRequired[str]
    data_source: NotRequired[dict[str, Any]]
    text_as_html: NotRequired[str]
    image_base64: NotRequired[str]
    entities: NotRequired[dict[str, Any]]
    extracted_data: NotRequired[dict[str, Any]]
    record_id: NotRequired[str]
    record_version: NotRequired[str]
    permissions_snapshot: NotRequired[dict[str, Any]]


class PublicElementV1(TypedDict):
    schema_version: Literal[1]
    type: PublicElementTypeV1
    element_id: str
    text: str
    metadata: PublicElementMetadataV1
    embeddings: NotRequired[list[float]]


class PublicChunkMetadataV1(PublicElementMetadataV1):
    orig_elements: NotRequired[list[str]]
    is_continuation: NotRequired[bool]
    chunk_index: NotRequired[int]
    chunk_strategy: NotRequired[str]
    table_continuation: NotRequired[bool]
    source_element_ids: NotRequired[list[str]]


class PublicChunkV1(TypedDict):
    schema_version: Literal[1]
    type: PublicChunkTypeV1
    element_id: str
    text: str
    metadata: PublicChunkMetadataV1
    embeddings: NotRequired[list[float]]


class MachineEvidenceRefV1(TypedDict):
    ref_kind: MachineEvidenceRefKindV1
    ref_id: str
    path: NotRequired[str]
    sha256: NotRequired[str]


class InternalElementArtifactV1(TypedDict):
    schema_version: Literal[1]
    artifact_id: str
    artifact_kind: InternalElementArtifactKindV1
    public_ref: str | None
    machine_evidence_refs: list[MachineEvidenceRefV1]
    backend_name: NotRequired[str]
    source_artifact_ref: NotRequired[str]
    content_hash: NotRequired[str]
    metadata_hash: NotRequired[str]
    diagnostics: NotRequired[dict[str, Any]]
    metadata: NotRequired[dict[str, Any]]


def _canonical_json_text(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _contains_machine_evidence_key(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key) in _MACHINE_EVIDENCE_KEYS:
                return True
            if _contains_machine_evidence_key(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_machine_evidence_key(item) for item in cast("list[object]", value))
    return False


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Public element field '{key}' must be a string")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Public element field '{key}' must be a mapping")
    return cast("Mapping[str, object]", value)


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not value or not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a non-empty path-safe identifier")
    return value


def _validate_optional_safe_id(
    payload: Mapping[str, Any],
    key: str,
    *,
    field_name: str,
) -> None:
    value = payload.get(key)
    if value is not None:
        if not isinstance(value, str):
            raise TypeError(f"{field_name} must be a string when present")
        _validate_safe_id(value, field_name=field_name)


def _validate_sha256(value: str, *, field_name: str) -> str:
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a lowercase sha256")
    return value


def _validate_optional_sha256(
    payload: Mapping[str, object],
    key: str,
    *,
    field_name: str,
) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    return _validate_sha256(value, field_name=field_name)


def _validate_str_list(value: object, *, field_name: str) -> list[str]:
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        result.append(item)
    return result


def _validate_optional_mapping_value(
    metadata: dict[str, Any],
    key: str,
    *,
    field_name: str,
) -> None:
    value = metadata.get(key)
    if value is not None and not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")


def _validate_public_metadata_common(metadata: dict[str, Any]) -> None:
    if _contains_secret_like_data(metadata):
        raise ValueError("Public metadata must not contain secret-like data")
    if _contains_machine_evidence_key(metadata):
        raise ValueError("Public metadata must not contain machine evidence payloads")
    _validate_optional_mapping_value(metadata, "source", field_name="metadata.source")
    _validate_optional_mapping_value(metadata, "coordinates", field_name="metadata.coordinates")
    _validate_optional_mapping_value(metadata, "data_source", field_name="metadata.data_source")
    _validate_optional_mapping_value(metadata, "entities", field_name="metadata.entities")
    _validate_optional_mapping_value(
        metadata, "extracted_data", field_name="metadata.extracted_data"
    )
    _validate_optional_mapping_value(
        metadata,
        "permissions_snapshot",
        field_name="metadata.permissions_snapshot",
    )
    page_number = metadata.get("page_number")
    if page_number is not None and (
        not isinstance(page_number, int) or isinstance(page_number, bool)
    ):
        raise TypeError("metadata.page_number must be an integer when present")
    if isinstance(page_number, int) and page_number < 1:
        raise ValueError("metadata.page_number must be >= 1 when present")
    languages = metadata.get("languages")
    if languages is not None:
        metadata["languages"] = _validate_str_list(languages, field_name="metadata.languages")
    for key in ("parent_id", "record_id", "record_version"):
        _validate_optional_safe_id(metadata, key, field_name=f"metadata.{key}")
    for key in ("filename", "filetype", "text_as_html", "image_base64"):
        value = metadata.get(key)
        if value is not None and not isinstance(value, str):
            raise TypeError(f"metadata.{key} must be a string when present")


def validate_public_element_metadata_v1(
    payload: Mapping[str, object],
) -> PublicElementMetadataV1:
    metadata = dict(cast("Mapping[str, Any]", payload))
    _validate_public_metadata_common(metadata)
    return cast("PublicElementMetadataV1", metadata)


def validate_public_chunk_metadata_v1(
    payload: Mapping[str, object],
) -> PublicChunkMetadataV1:
    metadata = dict(cast("Mapping[str, Any]", payload))
    _validate_public_metadata_common(metadata)
    for key in ("orig_elements", "source_element_ids"):
        value = metadata.get(key)
        if value is not None:
            metadata[key] = _validate_str_list(value, field_name=f"metadata.{key}")
    for key in ("is_continuation", "table_continuation"):
        value = metadata.get(key)
        if value is not None and not isinstance(value, bool):
            raise TypeError(f"metadata.{key} must be a boolean when present")
    chunk_index = metadata.get("chunk_index")
    if chunk_index is not None and (
        not isinstance(chunk_index, int) or isinstance(chunk_index, bool)
    ):
        raise TypeError("metadata.chunk_index must be an integer when present")
    if isinstance(chunk_index, int) and chunk_index < 0:
        raise ValueError("metadata.chunk_index must be >= 0 when present")
    chunk_strategy = metadata.get("chunk_strategy")
    if chunk_strategy is not None and (
        not isinstance(chunk_strategy, str) or not chunk_strategy.strip()
    ):
        raise ValueError("metadata.chunk_strategy must be a non-empty string when present")
    return cast("PublicChunkMetadataV1", metadata)


def _validate_public_payload_keys(payload: Mapping[str, object]) -> None:
    unknown_keys = set(payload) - _PUBLIC_TOP_LEVEL_KEYS
    if unknown_keys:
        raise ValueError("Public output top-level keys must be limited to public fields")


def _validate_embeddings(payload: Mapping[str, object]) -> list[float] | None:
    if "embeddings" not in payload:
        return None
    raw_embeddings = payload.get("embeddings")
    if not isinstance(raw_embeddings, list):
        raise TypeError("embeddings must be a list when present")
    embeddings: list[float] = []
    for item in cast("list[object]", raw_embeddings):
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise TypeError("embeddings entries must be finite numbers and not booleans")
        value = float(item)
        if not math.isfinite(value):
            raise ValueError("embeddings entries must be finite")
        embeddings.append(value)
    return embeddings


def _validate_public_text(*, element_type: str, text: str) -> None:
    if element_type not in {"PageBreak", "Image"} and not text.strip():
        raise ValueError("Public output text must be non-empty except for PageBreak or Image")


def validate_public_element_v1(payload: Mapping[str, object]) -> PublicElementV1:
    _validate_public_payload_keys(payload)
    if payload.get("schema_version") != PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Public element schema_version must be 1")
    element_type = payload.get("type")
    if element_type not in _PUBLIC_ELEMENT_TYPES:
        raise ValueError("Public element type must be supported")
    text = _require_str(payload, "text")
    _validate_public_text(element_type=str(element_type), text=text)
    element: PublicElementV1 = {
        "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
        "type": cast("PublicElementTypeV1", element_type),
        "element_id": _validate_safe_id(
            _require_str(payload, "element_id"), field_name="element_id"
        ),
        "text": text,
        "metadata": validate_public_element_metadata_v1(_require_mapping(payload, "metadata")),
    }
    embeddings = _validate_embeddings(payload)
    if embeddings is not None:
        element["embeddings"] = embeddings
    return element


def validate_public_chunk_v1(payload: Mapping[str, object]) -> PublicChunkV1:
    _validate_public_payload_keys(payload)
    if payload.get("schema_version") != PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Public chunk schema_version must be 1")
    chunk_type = payload.get("type")
    if chunk_type not in _PUBLIC_CHUNK_TYPES:
        raise ValueError("Public chunk type must be supported")
    text = _require_str(payload, "text")
    if not text.strip():
        raise ValueError("Public chunk text must be non-empty")
    chunk: PublicChunkV1 = {
        "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
        "type": cast("PublicChunkTypeV1", chunk_type),
        "element_id": _validate_safe_id(
            _require_str(payload, "element_id"), field_name="element_id"
        ),
        "text": text,
        "metadata": validate_public_chunk_metadata_v1(_require_mapping(payload, "metadata")),
    }
    embeddings = _validate_embeddings(payload)
    if embeddings is not None:
        chunk["embeddings"] = embeddings
    return chunk


def validate_machine_evidence_ref_v1(
    payload: Mapping[str, object],
) -> MachineEvidenceRefV1:
    ref_kind = payload.get("ref_kind")
    if ref_kind not in _MACHINE_EVIDENCE_REF_KINDS:
        raise ValueError("Machine evidence ref_kind must be supported")
    ref: MachineEvidenceRefV1 = {
        "ref_kind": cast("MachineEvidenceRefKindV1", ref_kind),
        "ref_id": _validate_safe_id(_require_str(payload, "ref_id"), field_name="ref_id"),
    }
    path = payload.get("path")
    if path is not None:
        if not isinstance(path, str) or not path.strip():
            raise ValueError("Machine evidence path must be a non-empty string when present")
        ref["path"] = path
    sha256 = _validate_optional_sha256(payload, "sha256", field_name="sha256")
    if sha256 is not None:
        ref["sha256"] = sha256
    return ref


def _require_machine_evidence_ref_list(
    payload: Mapping[str, object],
) -> list[MachineEvidenceRefV1]:
    value = payload.get("machine_evidence_refs")
    if not isinstance(value, list):
        raise TypeError("machine_evidence_refs must be a list")
    refs: list[MachineEvidenceRefV1] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError("machine_evidence_refs entries must be mappings")
        refs.append(validate_machine_evidence_ref_v1(cast("Mapping[str, object]", item)))
    return refs


def validate_internal_element_artifact_v1(
    payload: Mapping[str, object],
) -> InternalElementArtifactV1:
    if payload.get("schema_version") != PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Internal element artifact schema_version must be 1")
    artifact_kind = payload.get("artifact_kind")
    if artifact_kind not in _INTERNAL_ARTIFACT_KINDS:
        raise ValueError("Internal element artifact_kind must be supported")
    public_ref = payload.get("public_ref")
    if public_ref is not None:
        if not isinstance(public_ref, str):
            raise TypeError("public_ref must be a string or null")
        _validate_safe_id(public_ref, field_name="public_ref")
    artifact: InternalElementArtifactV1 = {
        "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
        "artifact_id": _validate_safe_id(
            _require_str(payload, "artifact_id"), field_name="artifact_id"
        ),
        "artifact_kind": cast("InternalElementArtifactKindV1", artifact_kind),
        "public_ref": public_ref,
        "machine_evidence_refs": _require_machine_evidence_ref_list(payload),
    }
    backend_name = payload.get("backend_name")
    if backend_name is not None:
        if not isinstance(backend_name, str) or not backend_name.strip():
            raise ValueError("backend_name must be a non-empty string when present")
        artifact["backend_name"] = backend_name
    source_artifact_ref = payload.get("source_artifact_ref")
    if source_artifact_ref is not None:
        if not isinstance(source_artifact_ref, str):
            raise TypeError("source_artifact_ref must be a string when present")
        artifact["source_artifact_ref"] = _validate_safe_id(
            source_artifact_ref, field_name="source_artifact_ref"
        )
    content_hash = _validate_optional_sha256(payload, "content_hash", field_name="content_hash")
    if content_hash is not None:
        artifact["content_hash"] = content_hash
    metadata_hash = _validate_optional_sha256(payload, "metadata_hash", field_name="metadata_hash")
    if metadata_hash is not None:
        artifact["metadata_hash"] = metadata_hash
    diagnostics = payload.get("diagnostics")
    if diagnostics is not None:
        if not isinstance(diagnostics, Mapping):
            raise TypeError("diagnostics must be a mapping when present")
        diagnostics_data = dict(cast("Mapping[str, Any]", diagnostics))
        if _contains_secret_like_data(diagnostics_data):
            raise ValueError("diagnostics must not contain secret-like data")
        artifact["diagnostics"] = diagnostics_data
    metadata = payload.get("metadata")
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("metadata must be a mapping when present")
        metadata_data = dict(cast("Mapping[str, Any]", metadata))
        if _contains_secret_like_data(metadata_data):
            raise ValueError("metadata must not contain secret-like data")
        artifact["metadata"] = metadata_data
    return artifact


def canonical_public_element_json_v1(
    payload: Mapping[str, object],
    *,
    pretty: bool = False,
) -> str:
    return _canonical_json_text(validate_public_element_v1(payload), pretty=pretty)


def canonical_public_chunk_json_v1(
    payload: Mapping[str, object],
    *,
    pretty: bool = False,
) -> str:
    return _canonical_json_text(validate_public_chunk_v1(payload), pretty=pretty)


def canonical_internal_element_artifact_json_v1(
    payload: Mapping[str, object],
    *,
    pretty: bool = False,
) -> str:
    return _canonical_json_text(validate_internal_element_artifact_v1(payload), pretty=pretty)


def sha256_public_element_text_v1(value: str) -> str:
    return _sha256_text(value)


def sha256_public_chunk_text_v1(value: str) -> str:
    return _sha256_text(value)


def sha256_internal_element_artifact_text_v1(value: str) -> str:
    return _sha256_text(value)

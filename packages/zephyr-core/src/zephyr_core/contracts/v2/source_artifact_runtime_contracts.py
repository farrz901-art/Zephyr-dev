from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PipelineInputArtifactV1,
    validate_pipeline_input_artifact_v1,
)

SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
SourceArtifactRuntimeKindV1 = Literal[
    "inline_text_documents",
    "inline_partition_elements",
    "inline_chunks",
    "local_text_file",
    "existing_chunk_records",
    "existing_vector_records",
]

_SOURCE_KIND_VALUES = {
    "inline_text_documents",
    "inline_partition_elements",
    "inline_chunks",
    "local_text_file",
    "existing_chunk_records",
    "existing_vector_records",
}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")
_SAFE_SOURCE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_OUTPUT_KIND_BY_SOURCE_KIND: dict[SourceArtifactRuntimeKindV1, set[str]] = {
    "inline_text_documents": {"text_documents"},
    "inline_partition_elements": {"partition_elements"},
    "inline_chunks": {"chunks"},
    "local_text_file": {"text_documents"},
    "existing_chunk_records": {"chunks", "existing_chunk"},
    "existing_vector_records": {"existing_vector", "vector_payload"},
}
_MAX_SRC1_BYTES = 5 * 1024 * 1024


class SourceArtifactConfigV1(TypedDict):
    schema_version: Literal[1]
    source_kind: SourceArtifactRuntimeKindV1
    source_id: str
    path: str | None
    encoding: str
    max_bytes: int
    allow_binary: bool
    allow_network: bool
    allow_credentials: bool
    metadata: NotRequired[dict[str, Any]]


class SourceArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    source_kind: str
    source_id: str
    source_uri: str | None
    source_sha256: str | None
    content_sha256: str | None
    size_bytes: int | None
    metadata: NotRequired[dict[str, Any]]


class SourceArtifactManifestV1(TypedDict):
    schema_version: Literal[1]
    source_kind: str
    source_id: str
    output_artifact_kind: str
    output_artifact_id: str
    artifact_count: int
    source_ref: SourceArtifactRefV1
    payload_sha256: str
    config_sha256: str
    artifact_path: str | None
    manifest_path: str | None
    run_id: str | None
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class SourceArtifactReadResultV1(TypedDict):
    schema_version: Literal[1]
    source_kind: str
    source_id: str
    output_artifact_kind: str
    output_artifact_id: str
    payload: dict[str, Any] | list[dict[str, Any]]
    manifest: SourceArtifactManifestV1
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class SourceToPipelineInputResultV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    source_kind: str
    output_artifact_kind: str
    pipeline_input_artifact: PipelineInputArtifactV1 | None
    reason_code: str | None
    message: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def canonical_source_artifact_json_v1(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_source_artifact_text_v1(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_KEY_MARKERS + _SECRET_VALUE_MARKERS)
    return False


def _validate_metadata(
    payload: Mapping[str, object],
    *,
    key: str = "metadata",
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Source artifact runtime field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Source artifact runtime field '{key}' must not contain secret-like data")
    return metadata


def _validate_message(value: str, *, field_name: str) -> str:
    if _contains_secret_like_data(value):
        raise ValueError(
            f"Source artifact runtime field '{field_name}' must not contain secret-like data"
        )
    return value


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            f"Source artifact runtime field '{field_name}' must be a lowercase sha256 hex"
        )


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Source artifact runtime field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Source artifact runtime field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Source artifact runtime field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Source artifact runtime field '{key}' must be an integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Source artifact runtime field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Source artifact runtime field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Source artifact runtime field '{key}' entries must be JSON objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Source artifact runtime field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Source artifact runtime field '{key}' entries must be strings")
        values.append(item)
    return values


def _validate_source_id(source_id: str) -> str:
    if not _SAFE_SOURCE_ID_PATTERN.fullmatch(source_id):
        raise ValueError(
            "Source artifact runtime source_id must be non-empty and limited to path-safe "
            "letters, numbers, dots, dashes, and underscores"
        )
    return source_id


def _validate_path_value(path: str | None, *, source_kind: str) -> str | None:
    if source_kind == "local_text_file":
        if path is None or not path.strip():
            raise ValueError("Source artifact runtime path is required for local_text_file")
    elif path is not None:
        raise ValueError(
            "Source artifact runtime path must be null for non-local_text_file source kinds"
        )
    if path is None:
        return None
    parsed = urlparse(path)
    windows_drive_path = len(path) >= 3 and path[1] == ":" and path[2] in {"\\", "/"}
    if parsed.scheme and not windows_drive_path:
        raise ValueError("Source artifact runtime path must not use a URL scheme")
    return path


def validate_source_artifact_config_v1(payload: Mapping[str, object]) -> SourceArtifactConfigV1:
    if payload.get("schema_version") != SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source artifact config schema_version must be 1")
    source_kind = payload.get("source_kind")
    if source_kind not in _SOURCE_KIND_VALUES:
        raise ValueError("Source artifact config source_kind must be a known SRC1 source kind")
    source_id = _validate_source_id(_require_str(payload, "source_id"))
    config: SourceArtifactConfigV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": cast("SourceArtifactRuntimeKindV1", source_kind),
        "source_id": source_id,
        "path": _validate_path_value(
            _require_optional_str(payload, "path"),
            source_kind=cast("str", source_kind),
        ),
        "encoding": _require_str(payload, "encoding"),
        "max_bytes": _require_int(payload, "max_bytes"),
        "allow_binary": _require_bool(payload, "allow_binary"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
    }
    if not config["encoding"].strip():
        raise ValueError("Source artifact config encoding must be non-empty")
    if config["max_bytes"] <= 0 or config["max_bytes"] > _MAX_SRC1_BYTES:
        raise ValueError("Source artifact config max_bytes must be > 0 and <= 5242880")
    if config["allow_network"]:
        raise ValueError("Source artifact config allow_network must be false for SRC1")
    if config["allow_credentials"]:
        raise ValueError("Source artifact config allow_credentials must be false for SRC1")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_source_artifact_ref_v1(payload: Mapping[str, object]) -> SourceArtifactRefV1:
    if payload.get("schema_version") != SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source artifact ref schema_version must be 1")
    source_kind = _require_str(payload, "source_kind")
    if source_kind not in _SOURCE_KIND_VALUES:
        raise ValueError("Source artifact ref source_kind must be a known SRC1 source kind")
    source_ref: SourceArtifactRefV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "source_id": _validate_source_id(_require_str(payload, "source_id")),
        "source_uri": _require_optional_str(payload, "source_uri"),
        "source_sha256": _require_optional_str(payload, "source_sha256"),
        "content_sha256": _require_optional_str(payload, "content_sha256"),
        "size_bytes": (
            None if payload.get("size_bytes") is None else _require_int(payload, "size_bytes")
        ),
    }
    if source_ref["source_sha256"] is not None:
        _validate_sha256(source_ref["source_sha256"], field_name="source_sha256")
    if source_ref["content_sha256"] is not None:
        _validate_sha256(source_ref["content_sha256"], field_name="content_sha256")
    if source_ref["size_bytes"] is not None and source_ref["size_bytes"] < 0:
        raise ValueError("Source artifact ref size_bytes must be >= 0 when present")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        source_ref["metadata"] = metadata
    return source_ref


def validate_source_artifact_manifest_v1(payload: Mapping[str, object]) -> SourceArtifactManifestV1:
    if payload.get("schema_version") != SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source artifact manifest schema_version must be 1")
    source_kind = _require_str(payload, "source_kind")
    if source_kind not in _SOURCE_KIND_VALUES:
        raise ValueError("Source artifact manifest source_kind must be a known SRC1 source kind")
    output_artifact_kind = _require_str(payload, "output_artifact_kind")
    allowed_output_kinds = _OUTPUT_KIND_BY_SOURCE_KIND[
        cast("SourceArtifactRuntimeKindV1", source_kind)
    ]
    if output_artifact_kind not in allowed_output_kinds:
        raise ValueError("Source artifact manifest output_artifact_kind does not match source_kind")
    manifest: SourceArtifactManifestV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "source_id": _validate_source_id(_require_str(payload, "source_id")),
        "output_artifact_kind": output_artifact_kind,
        "output_artifact_id": _require_str(payload, "output_artifact_id"),
        "artifact_count": _require_int(payload, "artifact_count"),
        "source_ref": validate_source_artifact_ref_v1(_require_mapping(payload, "source_ref")),
        "payload_sha256": _require_str(payload, "payload_sha256"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "artifact_path": _require_optional_str(payload, "artifact_path"),
        "manifest_path": _require_optional_str(payload, "manifest_path"),
        "run_id": _require_optional_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if not manifest["output_artifact_id"].strip():
        raise ValueError("Source artifact manifest output_artifact_id must be non-empty")
    if manifest["artifact_count"] < 0:
        raise ValueError("Source artifact manifest artifact_count must be >= 0")
    _validate_sha256(manifest["payload_sha256"], field_name="payload_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_source_artifact_read_result_v1(
    payload: Mapping[str, object],
) -> SourceArtifactReadResultV1:
    if payload.get("schema_version") != SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source artifact read result schema_version must be 1")
    source_kind = _require_str(payload, "source_kind")
    output_artifact_kind = _require_str(payload, "output_artifact_kind")
    raw_payload = payload.get("payload")
    if not isinstance(raw_payload, (dict, list)):
        raise TypeError("Source artifact read result payload must be an object or list")
    payload_material = cast("object", raw_payload)
    if _contains_secret_like_data(payload_material):
        raise ValueError("Source artifact read result payload must not contain secret-like data")
    manifest = validate_source_artifact_manifest_v1(_require_mapping(payload, "manifest"))
    descriptors = [
        validate_module_artifact_ref_v1(item)
        for item in _require_mapping_list(payload, "artifact_descriptors")
    ]
    result: SourceArtifactReadResultV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "source_id": _validate_source_id(_require_str(payload, "source_id")),
        "output_artifact_kind": output_artifact_kind,
        "output_artifact_id": _require_str(payload, "output_artifact_id"),
        "payload": cast("dict[str, Any] | list[dict[str, Any]]", raw_payload),
        "manifest": manifest,
        "artifact_descriptors": descriptors,
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if result["source_kind"] != manifest["source_kind"]:
        raise ValueError("Source artifact read result source_kind must match manifest")
    if result["source_id"] != manifest["source_id"]:
        raise ValueError("Source artifact read result source_id must match manifest")
    if result["output_artifact_kind"] != manifest["output_artifact_kind"]:
        raise ValueError("Source artifact read result output_artifact_kind must match manifest")
    if result["output_artifact_id"] != manifest["output_artifact_id"]:
        raise ValueError("Source artifact read result output_artifact_id must match manifest")
    if result["error_message"] is not None:
        result["error_message"] = _validate_message(
            result["error_message"],
            field_name="error_message",
        )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_source_to_pipeline_input_result_v1(
    payload: Mapping[str, object],
) -> SourceToPipelineInputResultV1:
    if payload.get("schema_version") != SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source-to-pipeline result schema_version must be 1")
    warnings = _require_str_list(payload, "warnings")
    errors = _require_str_list(payload, "errors")
    for field_name, values in (("warnings", warnings), ("errors", errors)):
        for value in values:
            _validate_message(value, field_name=field_name)
    raw_pipeline_input = payload.get("pipeline_input_artifact")
    pipeline_input: PipelineInputArtifactV1 | None
    if raw_pipeline_input is None:
        pipeline_input = None
    elif isinstance(raw_pipeline_input, Mapping):
        pipeline_input = validate_pipeline_input_artifact_v1(
            cast("Mapping[str, object]", raw_pipeline_input)
        )
    else:
        raise TypeError(
            "Source-to-pipeline result pipeline_input_artifact must be an object or null"
        )
    result: SourceToPipelineInputResultV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "source_kind": _require_str(payload, "source_kind"),
        "output_artifact_kind": _require_str(payload, "output_artifact_kind"),
        "pipeline_input_artifact": pipeline_input,
        "reason_code": _require_optional_str(payload, "reason_code"),
        "message": _validate_message(_require_str(payload, "message"), field_name="message"),
        "warnings": warnings,
        "errors": errors,
    }
    if result["source_kind"] not in _SOURCE_KIND_VALUES:
        raise ValueError("Source-to-pipeline result source_kind must be a known SRC1 source kind")
    if result["ok"] and pipeline_input is None:
        raise ValueError("Source-to-pipeline result ok=true requires pipeline_input_artifact")
    if not result["ok"] and result["reason_code"] is None:
        raise ValueError("Source-to-pipeline result ok=false requires reason_code")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


__all__ = [
    "SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION",
    "SourceArtifactRuntimeKindV1",
    "SourceArtifactConfigV1",
    "SourceArtifactRefV1",
    "SourceArtifactManifestV1",
    "SourceArtifactReadResultV1",
    "SourceToPipelineInputResultV1",
    "canonical_source_artifact_json_v1",
    "sha256_source_artifact_text_v1",
    "validate_source_artifact_config_v1",
    "validate_source_artifact_ref_v1",
    "validate_source_artifact_manifest_v1",
    "validate_source_artifact_read_result_v1",
    "validate_source_to_pipeline_input_result_v1",
]

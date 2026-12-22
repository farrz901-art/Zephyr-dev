from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PipelineInputArtifactV1,
    validate_pipeline_input_artifact_v1,
)

FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
FilePartitionStrategyV1 = Literal["basic_text", "markdown_blocks"]
_ALLOWED_EXTENSIONS = {".txt": "text/plain", ".md": "text/markdown", ".markdown": "text/markdown"}
_ALLOWED_MEDIA_TYPES = {"text/plain", "text/markdown"}
_ALLOWED_STRATEGIES = {"basic_text", "markdown_blocks"}
_SAFE_SOURCE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")
_MAX_SRC2_BYTES = 5 * 1024 * 1024


class LocalFileArtifactV1(TypedDict):
    schema_version: Literal[1]
    artifact_kind: Literal["local_file_artifact"]
    file_artifact_id: str
    source_id: str
    filename: str
    stem: str
    extension: str
    media_type: str
    size_bytes: int
    content_sha256: str
    path: str
    path_identity_sha256: str | None
    metadata: NotRequired[dict[str, Any]]


class FilePartitionConfigV1(TypedDict):
    schema_version: Literal[1]
    partitioner_id: Literal["safe_text_markdown_partitioner"]
    strategy: FilePartitionStrategyV1
    max_bytes: int
    encoding: str
    include_metadata: bool
    allow_binary: bool
    allow_ocr: bool
    allow_pdf: bool
    allow_images: bool
    allow_office_docs: bool
    allow_network: bool
    allow_credentials: bool
    metadata: NotRequired[dict[str, Any]]


class FilePartitionManifestV1(TypedDict):
    schema_version: Literal[1]
    file_artifact_id: str
    source_id: str
    partitioner_id: str
    strategy: str
    input_extension: str
    input_media_type: str
    output_artifact_kind: Literal["partition_elements"]
    output_artifact_id: str
    element_count: int
    input_content_sha256: str
    partition_payload_sha256: str
    config_sha256: str
    artifact_path: str | None
    manifest_path: str | None
    run_id: str | None
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class FilePartitionResultV1(TypedDict):
    schema_version: Literal[1]
    input_artifact: LocalFileArtifactV1
    output_artifact_kind: Literal["partition_elements"]
    output_artifact_id: str
    payload: dict[str, Any]
    manifest: FilePartitionManifestV1
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class FilePartitionToPipelineInputResultV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    output_artifact_kind: str
    pipeline_input_artifact: PipelineInputArtifactV1 | None
    reason_code: str | None
    message: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def canonical_file_partition_json_v1(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_file_partition_text_v1(value: str) -> str:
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
        raise TypeError(f"File partition contract field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"File partition contract field '{key}' must not contain secret-like data")
    return metadata


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"File partition contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"File partition contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"File partition contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"File partition contract field '{key}' must be an integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"File partition contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"File partition contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"File partition contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"File partition contract field '{field_name}' must be lowercase sha256")


def _validate_message(value: str, *, field_name: str) -> str:
    if _contains_secret_like_data(value):
        raise ValueError(f"File partition contract field '{field_name}' must not contain secrets")
    return value


def _validate_source_id(source_id: str) -> str:
    if not _SAFE_SOURCE_ID_PATTERN.fullmatch(source_id):
        raise ValueError(
            "File partition contract source_id must be non-empty and limited to path-safe "
            "letters, numbers, dots, dashes, and underscores"
        )
    return source_id


def _validate_elements_payload(payload: Mapping[str, object]) -> list[Mapping[str, object]]:
    raw_elements = payload.get("elements")
    if not isinstance(raw_elements, list):
        raise TypeError("File partition result payload must contain elements list")
    elements: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_elements):
        if not isinstance(item, Mapping):
            raise TypeError("File partition result payload elements must be objects")
        item_mapping = cast("Mapping[str, object]", item)
        element_id = item_mapping.get("element_id")
        text = item_mapping.get("text")
        element_type = item_mapping.get("type")
        if not isinstance(element_id, str) or not element_id.strip():
            raise ValueError("File partition result payload element_id must be non-empty")
        if not isinstance(text, str):
            raise TypeError("File partition result payload text must be a string")
        if not isinstance(element_type, str) or not element_type.strip():
            raise ValueError("File partition result payload type must be non-empty")
        metadata = item_mapping.get("metadata")
        if metadata is not None and not isinstance(metadata, Mapping):
            raise TypeError("File partition result payload metadata must be an object or null")
        if isinstance(metadata, Mapping) and _contains_secret_like_data(
            cast("Mapping[object, object]", metadata)
        ):
            raise ValueError("File partition result payload metadata must not contain secrets")
        elements.append(item_mapping)
    return elements


def validate_local_file_artifact_v1(payload: Mapping[str, object]) -> LocalFileArtifactV1:
    if payload.get("schema_version") != FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Local file artifact schema_version must be 1")
    extension = _require_str(payload, "extension").lower()
    media_type = _require_str(payload, "media_type")
    artifact: LocalFileArtifactV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": "local_file_artifact",
        "file_artifact_id": _require_str(payload, "file_artifact_id"),
        "source_id": _validate_source_id(_require_str(payload, "source_id")),
        "filename": _require_str(payload, "filename"),
        "stem": _require_str(payload, "stem"),
        "extension": extension,
        "media_type": media_type,
        "size_bytes": _require_int(payload, "size_bytes"),
        "content_sha256": _require_str(payload, "content_sha256"),
        "path": _require_str(payload, "path"),
        "path_identity_sha256": _require_optional_str(payload, "path_identity_sha256"),
    }
    if payload.get("artifact_kind") != "local_file_artifact":
        raise ValueError("Local file artifact artifact_kind must be local_file_artifact")
    if not artifact["file_artifact_id"].strip():
        raise ValueError("Local file artifact file_artifact_id must be non-empty")
    if not artifact["filename"].strip() or not artifact["stem"].strip():
        raise ValueError("Local file artifact filename/stem must be non-empty")
    if extension not in _ALLOWED_EXTENSIONS:
        raise ValueError("Local file artifact extension must be .txt, .md, or .markdown")
    if media_type != _ALLOWED_EXTENSIONS[extension]:
        raise ValueError("Local file artifact media_type does not match extension")
    if media_type not in _ALLOWED_MEDIA_TYPES:
        raise ValueError("Local file artifact media_type must be text/plain or text/markdown")
    if artifact["size_bytes"] <= 0 or artifact["size_bytes"] > _MAX_SRC2_BYTES:
        raise ValueError("Local file artifact size_bytes must be > 0 and <= 5 MiB for SRC2")
    _validate_sha256(artifact["content_sha256"], field_name="content_sha256")
    if artifact["path_identity_sha256"] is not None:
        _validate_sha256(artifact["path_identity_sha256"], field_name="path_identity_sha256")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        artifact["metadata"] = metadata
    return artifact


def validate_file_partition_config_v1(payload: Mapping[str, object]) -> FilePartitionConfigV1:
    if payload.get("schema_version") != FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("File partition config schema_version must be 1")
    strategy = payload.get("strategy")
    if strategy not in _ALLOWED_STRATEGIES:
        raise ValueError("File partition config strategy must be basic_text or markdown_blocks")
    config: FilePartitionConfigV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "partitioner_id": "safe_text_markdown_partitioner",
        "strategy": cast("FilePartitionStrategyV1", strategy),
        "max_bytes": _require_int(payload, "max_bytes"),
        "encoding": _require_str(payload, "encoding"),
        "include_metadata": _require_bool(payload, "include_metadata"),
        "allow_binary": _require_bool(payload, "allow_binary"),
        "allow_ocr": _require_bool(payload, "allow_ocr"),
        "allow_pdf": _require_bool(payload, "allow_pdf"),
        "allow_images": _require_bool(payload, "allow_images"),
        "allow_office_docs": _require_bool(payload, "allow_office_docs"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
    }
    if payload.get("partitioner_id") != "safe_text_markdown_partitioner":
        raise ValueError(
            "File partition config partitioner_id must be safe_text_markdown_partitioner"
        )
    if config["max_bytes"] <= 0 or config["max_bytes"] > _MAX_SRC2_BYTES:
        raise ValueError("File partition config max_bytes must be > 0 and <= 5 MiB for SRC2")
    if not config["encoding"].strip():
        raise ValueError("File partition config encoding must be non-empty")
    for field_name in (
        "allow_binary",
        "allow_ocr",
        "allow_pdf",
        "allow_images",
        "allow_office_docs",
        "allow_network",
        "allow_credentials",
    ):
        if config[field_name]:
            raise ValueError(f"File partition config {field_name} must be false for SRC2")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_file_partition_manifest_v1(payload: Mapping[str, object]) -> FilePartitionManifestV1:
    if payload.get("schema_version") != FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("File partition manifest schema_version must be 1")
    input_extension = _require_str(payload, "input_extension").lower()
    input_media_type = _require_str(payload, "input_media_type")
    manifest: FilePartitionManifestV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "file_artifact_id": _require_str(payload, "file_artifact_id"),
        "source_id": _validate_source_id(_require_str(payload, "source_id")),
        "partitioner_id": _require_str(payload, "partitioner_id"),
        "strategy": _require_str(payload, "strategy"),
        "input_extension": input_extension,
        "input_media_type": input_media_type,
        "output_artifact_kind": "partition_elements",
        "output_artifact_id": _require_str(payload, "output_artifact_id"),
        "element_count": _require_int(payload, "element_count"),
        "input_content_sha256": _require_str(payload, "input_content_sha256"),
        "partition_payload_sha256": _require_str(payload, "partition_payload_sha256"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "artifact_path": _require_optional_str(payload, "artifact_path"),
        "manifest_path": _require_optional_str(payload, "manifest_path"),
        "run_id": _require_optional_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if manifest["partitioner_id"] != "safe_text_markdown_partitioner":
        raise ValueError("File partition manifest partitioner_id must be known")
    if manifest["strategy"] not in _ALLOWED_STRATEGIES:
        raise ValueError("File partition manifest strategy must be basic_text or markdown_blocks")
    if input_extension not in _ALLOWED_EXTENSIONS:
        raise ValueError("File partition manifest input_extension must be .txt, .md, or .markdown")
    if input_media_type != _ALLOWED_EXTENSIONS[input_extension]:
        raise ValueError("File partition manifest input_media_type does not match extension")
    if manifest["output_artifact_kind"] != payload.get(
        "output_artifact_kind", "partition_elements"
    ):
        raise ValueError("File partition manifest output_artifact_kind must be partition_elements")
    if manifest["element_count"] < 0:
        raise ValueError("File partition manifest element_count must be >= 0")
    for field_name in ("input_content_sha256", "partition_payload_sha256", "config_sha256"):
        _validate_sha256(manifest[field_name], field_name=field_name)
    metadata = _validate_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_file_partition_result_v1(payload: Mapping[str, object]) -> FilePartitionResultV1:
    if payload.get("schema_version") != FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("File partition result schema_version must be 1")
    payload_mapping = _require_mapping(payload, "payload")
    elements = _validate_elements_payload(payload_mapping)
    manifest = validate_file_partition_manifest_v1(_require_mapping(payload, "manifest"))
    result: FilePartitionResultV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "input_artifact": validate_local_file_artifact_v1(
            _require_mapping(payload, "input_artifact")
        ),
        "output_artifact_kind": "partition_elements",
        "output_artifact_id": _require_str(payload, "output_artifact_id"),
        "payload": {"elements": [dict(cast("Mapping[str, Any]", item)) for item in elements]},
        "manifest": manifest,
        "artifact_descriptors": [
            validate_module_artifact_ref_v1(item)
            for item in _require_mapping_list(payload, "artifact_descriptors")
        ],
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if payload.get("output_artifact_kind") != "partition_elements":
        raise ValueError("File partition result output_artifact_kind must be partition_elements")
    if result["output_artifact_id"] != manifest["output_artifact_id"]:
        raise ValueError("File partition result output_artifact_id must match manifest")
    if len(elements) != manifest["element_count"]:
        raise ValueError("File partition result element_count must match manifest")
    payload_sha256 = sha256_file_partition_text_v1(
        canonical_file_partition_json_v1(result["payload"])
    )
    if payload_sha256 != manifest["partition_payload_sha256"]:
        raise ValueError("File partition result partition_payload_sha256 must match payload")
    if result["error_message"] is not None:
        _validate_message(result["error_message"], field_name="error_message")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_file_partition_to_pipeline_input_result_v1(
    payload: Mapping[str, object],
) -> FilePartitionToPipelineInputResultV1:
    if payload.get("schema_version") != FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("File partition to pipeline result schema_version must be 1")
    ok = payload.get("ok")
    if not isinstance(ok, bool):
        raise TypeError("File partition to pipeline result ok must be a boolean")
    pipeline_input_value = payload.get("pipeline_input_artifact")
    pipeline_input: PipelineInputArtifactV1 | None = None
    if pipeline_input_value is not None:
        if not isinstance(pipeline_input_value, Mapping):
            raise TypeError(
                "File partition to pipeline result pipeline_input_artifact must be an "
                "object or null"
            )
        pipeline_input = validate_pipeline_input_artifact_v1(
            cast("Mapping[str, object]", pipeline_input_value)
        )
    result: FilePartitionToPipelineInputResultV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "output_artifact_kind": _require_str(payload, "output_artifact_kind"),
        "pipeline_input_artifact": pipeline_input,
        "reason_code": _require_optional_str(payload, "reason_code"),
        "message": _validate_message(_require_str(payload, "message"), field_name="message"),
        "warnings": [],
        "errors": [],
    }
    for list_key in ("warnings", "errors"):
        raw_list = payload.get(list_key)
        if not isinstance(raw_list, list):
            raise TypeError(f"File partition to pipeline result {list_key} must be a list")
        values: list[str] = []
        for item in cast("list[object]", raw_list):
            if not isinstance(item, str):
                raise TypeError(
                    f"File partition to pipeline result {list_key} entries must be strings"
                )
            values.append(_validate_message(item, field_name=list_key))
        result[list_key] = values
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


__all__ = [
    "FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION",
    "LocalFileArtifactV1",
    "FilePartitionConfigV1",
    "FilePartitionManifestV1",
    "FilePartitionResultV1",
    "FilePartitionToPipelineInputResultV1",
    "canonical_file_partition_json_v1",
    "sha256_file_partition_text_v1",
    "validate_local_file_artifact_v1",
    "validate_file_partition_config_v1",
    "validate_file_partition_manifest_v1",
    "validate_file_partition_result_v1",
    "validate_file_partition_to_pipeline_input_result_v1",
]

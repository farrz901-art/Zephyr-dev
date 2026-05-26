from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
    FilePartitionConfigV1,
    FilePartitionManifestV1,
    FilePartitionResultV1,
    LocalFileArtifactV1,
    canonical_file_partition_json_v1,
    sha256_file_partition_text_v1,
    validate_file_partition_config_v1,
    validate_file_partition_manifest_v1,
    validate_file_partition_result_v1,
    validate_local_file_artifact_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)

_ALLOWED_EXTENSIONS = {".txt": "text/plain", ".md": "text/markdown", ".markdown": "text/markdown"}
_TITLE_RE = re.compile(r"^(#{1,6})\s+(.*\S)\s*$")
_LIST_RE = re.compile(r"^\s*(?:[-*+]|\d+\.)\s+(.*\S)\s*$")
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")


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


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    metadata: Mapping[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "size_bytes": path.stat().st_size,
        "media_type": "application/json",
    }
    if metadata is not None:
        artifact_ref["metadata"] = dict(metadata)
    return validate_module_artifact_ref_v1(artifact_ref)


def _safe_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if metadata is None:
        return None
    normalized = dict(metadata)
    if _contains_secret_like_data(normalized):
        raise ValueError("SRC2 file partition metadata must not contain secret-like data")
    return normalized


def _read_text_for_partition(
    *,
    input_artifact: LocalFileArtifactV1,
    config: FilePartitionConfigV1,
) -> str:
    path = Path(input_artifact["path"])
    raw_bytes = path.read_bytes()
    if len(raw_bytes) != input_artifact["size_bytes"]:
        raise ValueError("SRC2 file partition input file size does not match LocalFileArtifactV1")
    content_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if content_sha256 != input_artifact["content_sha256"]:
        raise ValueError(
            "SRC2 file partition input content sha256 does not match LocalFileArtifactV1"
        )
    if b"\x00" in raw_bytes:
        raise ValueError("SRC2 file partition binary-looking content is not supported")
    return raw_bytes.decode(config["encoding"])


def _element_id(
    *,
    file_artifact_id: str,
    index: int,
    element_type: str,
    text: str,
) -> str:
    material = {
        "file_artifact_id": file_artifact_id,
        "index": index,
        "type": element_type,
        "text_sha256": sha256_file_partition_text_v1(text),
    }
    return f"element_v1_{sha256_file_partition_text_v1(canonical_file_partition_json_v1(material))}"


def _base_metadata(
    *,
    artifact: LocalFileArtifactV1,
    element_index: int,
    strategy: str,
    include_metadata: bool,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "filename": artifact["filename"],
        "extension": artifact["extension"],
        "source_id": artifact["source_id"],
        "element_index": element_index,
        "content_sha256": artifact["content_sha256"],
        "file_artifact_id": artifact["file_artifact_id"],
        "partition_strategy": strategy,
    }
    if include_metadata and "metadata" in artifact:
        metadata["file_artifact_metadata"] = dict(artifact["metadata"])
    return metadata


def _txt_elements(
    *,
    artifact: LocalFileArtifactV1,
    text: str,
    config: FilePartitionConfigV1,
) -> list[dict[str, Any]]:
    elements: list[dict[str, Any]] = []
    paragraphs = [part.strip() for part in re.split(r"\n\s*\n+", text) if part.strip()]
    for index, paragraph in enumerate(paragraphs):
        element_type = "NarrativeText"
        metadata = _base_metadata(
            artifact=artifact,
            element_index=index,
            strategy=config["strategy"],
            include_metadata=config["include_metadata"],
        )
        element_id = _element_id(
            file_artifact_id=artifact["file_artifact_id"],
            index=index,
            element_type=element_type,
            text=paragraph,
        )
        elements.append(
            {
                "element_id": element_id,
                "type": element_type,
                "text": paragraph,
                "metadata": metadata,
            }
        )
    return elements


def _flush_paragraph(
    *,
    elements: list[dict[str, Any]],
    artifact: LocalFileArtifactV1,
    config: FilePartitionConfigV1,
    paragraph_lines: list[str],
    next_index: int,
) -> int:
    if not paragraph_lines:
        return next_index
    text = " ".join(line.strip() for line in paragraph_lines if line.strip()).strip()
    if not text:
        return next_index
    metadata = _base_metadata(
        artifact=artifact,
        element_index=next_index,
        strategy=config["strategy"],
        include_metadata=config["include_metadata"],
    )
    element_type = "NarrativeText"
    element_id = _element_id(
        file_artifact_id=artifact["file_artifact_id"],
        index=next_index,
        element_type=element_type,
        text=text,
    )
    elements.append(
        {
            "element_id": element_id,
            "type": element_type,
            "text": text,
            "metadata": metadata,
        }
    )
    return next_index + 1


def _markdown_elements(
    *,
    artifact: LocalFileArtifactV1,
    text: str,
    config: FilePartitionConfigV1,
) -> list[dict[str, Any]]:
    elements: list[dict[str, Any]] = []
    paragraph_lines: list[str] = []
    element_index = 0
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped:
            element_index = _flush_paragraph(
                elements=elements,
                artifact=artifact,
                config=config,
                paragraph_lines=paragraph_lines,
                next_index=element_index,
            )
            paragraph_lines = []
            continue
        title_match = _TITLE_RE.match(raw_line)
        if title_match is not None:
            element_index = _flush_paragraph(
                elements=elements,
                artifact=artifact,
                config=config,
                paragraph_lines=paragraph_lines,
                next_index=element_index,
            )
            paragraph_lines = []
            text_value = title_match.group(2).strip()
            metadata = _base_metadata(
                artifact=artifact,
                element_index=element_index,
                strategy=config["strategy"],
                include_metadata=config["include_metadata"],
            )
            metadata["heading_level"] = len(title_match.group(1))
            element_type = "Title"
            element_id = _element_id(
                file_artifact_id=artifact["file_artifact_id"],
                index=element_index,
                element_type=element_type,
                text=text_value,
            )
            elements.append(
                {
                    "element_id": element_id,
                    "type": element_type,
                    "text": text_value,
                    "metadata": metadata,
                }
            )
            element_index += 1
            continue
        list_match = _LIST_RE.match(raw_line)
        if list_match is not None:
            element_index = _flush_paragraph(
                elements=elements,
                artifact=artifact,
                config=config,
                paragraph_lines=paragraph_lines,
                next_index=element_index,
            )
            paragraph_lines = []
            text_value = list_match.group(1).strip()
            metadata = _base_metadata(
                artifact=artifact,
                element_index=element_index,
                strategy=config["strategy"],
                include_metadata=config["include_metadata"],
            )
            element_type = "ListItem"
            element_id = _element_id(
                file_artifact_id=artifact["file_artifact_id"],
                index=element_index,
                element_type=element_type,
                text=text_value,
            )
            elements.append(
                {
                    "element_id": element_id,
                    "type": element_type,
                    "text": text_value,
                    "metadata": metadata,
                }
            )
            element_index += 1
            continue
        paragraph_lines.append(raw_line)
    _flush_paragraph(
        elements=elements,
        artifact=artifact,
        config=config,
        paragraph_lines=paragraph_lines,
        next_index=element_index,
    )
    return elements


def _output_artifact_id(payload_sha256: str) -> str:
    return f"partition_elements_v1_{payload_sha256[:24]}"


def _config_sha256(config: FilePartitionConfigV1) -> str:
    return sha256_file_partition_text_v1(canonical_file_partition_json_v1(config))


def default_file_partition_config_v1(
    *,
    strategy: Literal["basic_text", "markdown_blocks"] = "basic_text",
    max_bytes: int = 5 * 1024 * 1024,
    encoding: str = "utf-8",
    include_metadata: bool = True,
) -> FilePartitionConfigV1:
    return validate_file_partition_config_v1(
        {
            "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
            "partitioner_id": "safe_text_markdown_partitioner",
            "strategy": strategy,
            "max_bytes": max_bytes,
            "encoding": encoding,
            "include_metadata": include_metadata,
            "allow_binary": False,
            "allow_ocr": False,
            "allow_pdf": False,
            "allow_images": False,
            "allow_office_docs": False,
            "allow_network": False,
            "allow_credentials": False,
        }
    )


def write_file_partition_payload_v1(*, path: str | Path, payload: Mapping[str, Any]) -> str:
    payload_path = Path(path)
    payload_text = canonical_file_partition_json_v1(payload, pretty=True)
    _atomic_write_text(payload_path, payload_text)
    return sha256_file_partition_text_v1(canonical_file_partition_json_v1(payload))


def read_file_partition_payload_v1(
    *,
    payload_path: str | Path,
    manifest: FilePartitionManifestV1 | None = None,
) -> dict[str, Any]:
    payload = cast("dict[str, Any]", json.loads(Path(payload_path).read_text(encoding="utf-8")))
    if manifest is not None:
        payload_sha256 = sha256_file_partition_text_v1(canonical_file_partition_json_v1(payload))
        if payload_sha256 != manifest["partition_payload_sha256"]:
            raise ValueError("SRC2 file partition payload sha256 does not match manifest")
    return payload


def write_file_partition_manifest_v1(
    *, path: str | Path, manifest: FilePartitionManifestV1
) -> None:
    manifest_path = Path(path)
    _atomic_write_text(manifest_path, canonical_file_partition_json_v1(manifest, pretty=True))


def read_file_partition_manifest_v1(*, manifest_path: str | Path) -> FilePartitionManifestV1:
    payload = cast(
        "Mapping[str, object]", json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    )
    return validate_file_partition_manifest_v1(payload)


def run_safe_local_file_partition_v1(
    *,
    input_artifact: LocalFileArtifactV1,
    config: FilePartitionConfigV1,
    output_dir: str | Path,
    run_id: str | None = None,
    workflow_plan_id: str | None = None,
    compile_id: str | None = None,
) -> FilePartitionResultV1:
    validated_artifact = validate_local_file_artifact_v1(input_artifact)
    validated_config = validate_file_partition_config_v1(config)
    if validated_artifact["extension"] not in _ALLOWED_EXTENSIONS:
        raise ValueError("SRC2 safe file partition accepts only .txt, .md, and .markdown")
    if validated_artifact["size_bytes"] > validated_config["max_bytes"]:
        raise ValueError("SRC2 safe file partition input exceeds max_bytes")
    text = _read_text_for_partition(input_artifact=validated_artifact, config=validated_config)
    if validated_artifact["extension"] == ".txt":
        elements = _txt_elements(artifact=validated_artifact, text=text, config=validated_config)
    else:
        elements = _markdown_elements(
            artifact=validated_artifact, text=text, config=validated_config
        )
    payload = {"elements": elements}
    payload_sha256 = sha256_file_partition_text_v1(canonical_file_partition_json_v1(payload))
    output_artifact_id = _output_artifact_id(payload_sha256)
    output_root = Path(output_dir)
    payload_path = output_root / "file_partition_payload.json"
    manifest_path = output_root / "file_partition_manifest.json"
    write_file_partition_payload_v1(path=payload_path, payload=payload)
    manifest: FilePartitionManifestV1 = validate_file_partition_manifest_v1(
        {
            "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
            "file_artifact_id": validated_artifact["file_artifact_id"],
            "source_id": validated_artifact["source_id"],
            "partitioner_id": validated_config["partitioner_id"],
            "strategy": validated_config["strategy"],
            "input_extension": validated_artifact["extension"],
            "input_media_type": validated_artifact["media_type"],
            "output_artifact_kind": "partition_elements",
            "output_artifact_id": output_artifact_id,
            "element_count": len(elements),
            "input_content_sha256": validated_artifact["content_sha256"],
            "partition_payload_sha256": payload_sha256,
            "config_sha256": _config_sha256(validated_config),
            "artifact_path": payload_path.name,
            "manifest_path": manifest_path.name,
            "run_id": run_id,
            "workflow_plan_id": workflow_plan_id,
            "compile_id": compile_id,
            "metadata": _safe_metadata(validated_artifact.get("metadata")),
        }
    )
    write_file_partition_manifest_v1(path=manifest_path, manifest=manifest)
    artifact_descriptors = [
        _artifact_ref_for_path(
            artifact_kind="partition_elements",
            artifact_id=output_artifact_id,
            path=payload_path,
            metadata={"role": "payload"},
        ),
        _artifact_ref_for_path(
            artifact_kind="partition_manifest",
            artifact_id=f"{output_artifact_id}_manifest",
            path=manifest_path,
            metadata={"role": "manifest"},
        ),
    ]
    result: FilePartitionResultV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "input_artifact": validated_artifact,
        "output_artifact_kind": "partition_elements",
        "output_artifact_id": output_artifact_id,
        "payload": payload,
        "manifest": manifest,
        "artifact_descriptors": artifact_descriptors,
        "error_code": None,
        "error_message": None,
    }
    return validate_file_partition_result_v1(result)


__all__ = [
    "default_file_partition_config_v1",
    "write_file_partition_payload_v1",
    "read_file_partition_payload_v1",
    "write_file_partition_manifest_v1",
    "read_file_partition_manifest_v1",
    "run_safe_local_file_partition_v1",
]

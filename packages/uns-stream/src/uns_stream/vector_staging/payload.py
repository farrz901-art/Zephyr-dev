from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.embedding_contracts import EmbeddedChunkV1, validate_embedded_chunk_v1
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    ModuleRunContextV1,
    ModuleRunInputV1,
    ModuleRunOutputV1,
    ModuleRunReceiptV1,
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
    validate_module_run_input_v1,
    validate_module_run_output_v1,
    validate_module_run_receipt_v1,
)
from zephyr_core.contracts.v2.vector_payload_contracts import (
    VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
    VectorPayloadConfigV1,
    VectorPayloadManifestV1,
    VectorPayloadRecordV1,
    VectorPayloadResultV1,
    VectorPayloadSourceRefV1,
    VectorPayloadVectorV1,
    validate_vector_payload_config_v1,
    validate_vector_payload_manifest_v1,
    validate_vector_payload_record_v1,
    validate_vector_payload_result_v1,
)

_SUPPORTED_INPUT_ARTIFACT_KIND = "embedded_chunks"
_PAYLOAD_FORMAT = "generic_vector_payload_v1"


def _canonical_json_text(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_path(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(text, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _config_sha256(config: VectorPayloadConfigV1) -> str:
    return _sha256_text(_canonical_json_text(config))


def _build_input_sha256(input_payload: Mapping[str, Any] | list[Mapping[str, Any]]) -> str:
    return _sha256_text(_canonical_json_text(input_payload))


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    media_type: str,
    metadata: dict[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": media_type,
    }
    if metadata is not None:
        artifact_ref["metadata"] = metadata
    return validate_module_artifact_ref_v1(artifact_ref)


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if any(
                marker in key_text
                for marker in ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
            ):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return lowered.startswith("sk-") or any(
            marker in lowered for marker in ("api_key", "password", "secret token")
        )
    return False


def _reject_secret_like_input(*, field_name: str, value: object) -> None:
    if _contains_secret_like_data(value):
        raise ValueError(f"Secret-like data is not allowed in vector payload {field_name}")


def _normalize_embedded_chunks(
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    *,
    input_artifact_kind: str,
) -> list[EmbeddedChunkV1]:
    if input_artifact_kind != _SUPPORTED_INPUT_ARTIFACT_KIND:
        raise ValueError(f"Unsupported input_artifact_kind: {input_artifact_kind}")
    if isinstance(input_payload, list):
        raw_chunks: object = input_payload
    else:
        container = cast("Mapping[str, object]", input_payload)
        if "embedded_chunks" in container:
            raw_chunks = container["embedded_chunks"]
        elif "embedding_result" in container:
            embedding_result = container["embedding_result"]
            if not isinstance(embedding_result, Mapping):
                raise TypeError("embedding_result must be an object when provided")
            raw_chunks = cast("Mapping[str, object]", embedding_result).get("embedded_chunks")
        else:
            raise ValueError(
                "embedded_chunks input payload must contain 'embedded_chunks' or 'embedding_result'"
            )
    if not isinstance(raw_chunks, list):
        raise TypeError("embedded_chunks input payload must resolve to a list")
    chunks: list[EmbeddedChunkV1] = []
    for item in cast("list[object]", raw_chunks):
        if not isinstance(item, Mapping):
            raise TypeError("embedded_chunks entries must be objects")
        validated = validate_embedded_chunk_v1(cast("Mapping[str, object]", item))
        _reject_secret_like_input(field_name="input metadata", value=validated.get("metadata"))
        _reject_secret_like_input(
            field_name="input source metadata",
            value=validated["source"].get("metadata"),
        )
        chunks.append(validated)
    for expected_index, chunk in enumerate(chunks):
        if chunk["chunk_index"] != expected_index:
            raise ValueError(
                "embedded_chunks input chunk_index values must start at 0 and be contiguous"
            )
    return chunks


def _vector_from_embedded_chunk(embedded_chunk: EmbeddedChunkV1) -> VectorPayloadVectorV1:
    embedding = embedded_chunk["embedding"]
    return {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "dimensions": embedding["dimensions"],
        "values": list(embedding["values"]),
        "vector_sha256": embedding["vector_sha256"],
    }


def _source_ref(
    *,
    embedded_chunk: EmbeddedChunkV1,
    include_source: bool,
) -> VectorPayloadSourceRefV1:
    source = embedded_chunk["source"]
    source_ref: VectorPayloadSourceRefV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "embedded_chunk_id": embedded_chunk["embedded_chunk_id"],
        "chunk_id": embedded_chunk["chunk_id"],
        "chunk_index": embedded_chunk["chunk_index"],
        "text_sha256": embedded_chunk["text_sha256"],
        "source_artifact_kind": source["source_artifact_kind"] if include_source else None,
        "source_artifact_id": source["source_artifact_id"] if include_source else None,
        "source_element_ids": list(source["source_element_ids"]) if include_source else [],
        "page_number": source["page_number"] if include_source else None,
    }
    if include_source and "metadata" in source:
        source_ref["metadata"] = dict(source["metadata"])
    return source_ref


def _metadata_for_record(
    *,
    embedded_chunk: EmbeddedChunkV1,
    metadata_mode: Literal["preserve", "minimal", "none"],
) -> dict[str, Any]:
    if metadata_mode == "none":
        return {}
    minimal: dict[str, Any] = {
        "chunk_id": embedded_chunk["chunk_id"],
        "embedded_chunk_id": embedded_chunk["embedded_chunk_id"],
        "embedding_provider": embedded_chunk["embedding_provider"],
        "embedding_model": embedded_chunk["embedding_model"],
        "dimensions": embedded_chunk["embedding"]["dimensions"],
    }
    page_number = embedded_chunk["source"]["page_number"]
    if page_number is not None:
        minimal["page_number"] = page_number
    if metadata_mode == "minimal":
        return minimal
    metadata = dict(minimal)
    if "metadata" in embedded_chunk:
        metadata["embedded_chunk_metadata"] = dict(embedded_chunk["metadata"])
    if "metadata" in embedded_chunk["source"]:
        metadata["source_metadata"] = dict(embedded_chunk["source"]["metadata"])
    metadata["source_artifact_kind"] = embedded_chunk["source"]["source_artifact_kind"]
    metadata["source_artifact_id"] = embedded_chunk["source"]["source_artifact_id"]
    metadata["source_element_ids"] = list(embedded_chunk["source"]["source_element_ids"])
    return metadata


def default_vector_payload_config_v1(
    *,
    id_namespace: str = "default",
    include_text: bool = True,
    include_source: bool = True,
    metadata_mode: Literal["preserve", "minimal", "none"] = "preserve",
) -> VectorPayloadConfigV1:
    return validate_vector_payload_config_v1(
        {
            "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
            "payload_format": _PAYLOAD_FORMAT,
            "id_namespace": id_namespace,
            "include_text": include_text,
            "include_source": include_source,
            "metadata_mode": metadata_mode,
        }
    )


def build_vector_point_id_v1(
    *,
    embedded_chunk_id: str,
    id_namespace: str,
) -> str:
    material = {"embedded_chunk_id": embedded_chunk_id, "id_namespace": id_namespace}
    return f"point_v1_{_sha256_text(_canonical_json_text(material))[:32]}"


def build_vector_payload_id_v1(
    *,
    embedded_chunk_id: str,
    vector_sha256: str,
    config_sha256: str,
    id_namespace: str,
) -> str:
    material = {
        "embedded_chunk_id": embedded_chunk_id,
        "vector_sha256": vector_sha256,
        "config_sha256": config_sha256,
        "id_namespace": id_namespace,
    }
    return f"vecpayload_v1_{_sha256_text(_canonical_json_text(material))}"


def write_vector_payload_jsonl_v1(
    path: str | Path,
    records: Sequence[VectorPayloadRecordV1],
) -> str:
    target_path = Path(path)
    lines = "".join(
        _canonical_json_text(validate_vector_payload_record_v1(record)) + "\n" for record in records
    )
    _atomic_write_text(target_path, lines)
    return _sha256_path(target_path)


def read_vector_payload_jsonl_v1(
    path: str | Path,
    *,
    manifest: VectorPayloadManifestV1 | None = None,
) -> list[VectorPayloadRecordV1]:
    target_path = Path(path)
    try:
        raw_bytes = target_path.read_bytes()
    except OSError as exc:
        raise ValueError(f"Unable to read vector_payload.jsonl: {target_path}") from exc
    raw_text = raw_bytes.decode("utf-8")
    records: list[VectorPayloadRecordV1] = []
    for line_index, line in enumerate(raw_text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in vector_payload.jsonl line {line_index}") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"vector_payload.jsonl line {line_index} must be an object")
        records.append(validate_vector_payload_record_v1(cast("Mapping[str, object]", payload)))
    if manifest is not None:
        if len(records) != manifest["vector_count"]:
            raise ValueError("vector_payload.jsonl vector_count does not match manifest")
        if records and records[0]["vector"]["dimensions"] != manifest["dimensions"]:
            raise ValueError("vector_payload.jsonl dimensions do not match manifest")
        actual_sha256 = _sha256_bytes(raw_bytes)
        if actual_sha256 != manifest["vector_payload_sha256"]:
            raise ValueError("vector_payload.jsonl sha256 does not match manifest")
    return records


def write_vector_payload_manifest_v1(path: str | Path, manifest: VectorPayloadManifestV1) -> None:
    target_path = Path(path)
    validated = validate_vector_payload_manifest_v1(manifest)
    _atomic_write_text(target_path, _canonical_json_text(validated, pretty=True))


def read_vector_payload_manifest_v1(path: str | Path) -> VectorPayloadManifestV1:
    target_path = Path(path)
    try:
        payload = json.loads(target_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in vector payload manifest: {target_path}") from exc
    except OSError as exc:
        raise ValueError(f"Unable to read vector payload manifest: {target_path}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("Vector payload manifest JSON must be an object")
    manifest = validate_vector_payload_manifest_v1(cast("Mapping[str, object]", payload))
    vector_payload_path = Path(manifest["vector_payload_path"])
    if not vector_payload_path.exists():
        raise ValueError(
            "Vector payload manifest referenced vector_payload file does not exist: "
            f"{vector_payload_path}"
        )
    actual_sha256 = _sha256_path(vector_payload_path)
    if actual_sha256 != manifest["vector_payload_sha256"]:
        raise ValueError(
            "Vector payload manifest vector_payload_sha256 does not match vector_payload.jsonl"
        )
    return manifest


def run_vector_stager_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: VectorPayloadConfigV1,
    output_dir: str | Path,
) -> VectorPayloadResultV1:
    validated_context = validate_module_run_context_v1(context)
    if validated_context["module_id"] != "vector_stager":
        raise ValueError("ModuleRunContextV1.module_id must be vector_stager for vector stager")
    validated_config = validate_vector_payload_config_v1(config)
    _reject_secret_like_input(field_name="config metadata", value=validated_config.get("metadata"))
    input_payload_sha256 = _build_input_sha256(input_payload)
    embedded_chunks = _normalize_embedded_chunks(
        input_payload,
        input_artifact_kind=input_artifact_kind,
    )
    config_sha256 = _config_sha256(validated_config)

    records: list[VectorPayloadRecordV1] = []
    for embedded_chunk in embedded_chunks:
        vector = _vector_from_embedded_chunk(embedded_chunk)
        record_text = embedded_chunk["text"] if validated_config["include_text"] else ""
        record: VectorPayloadRecordV1 = {
            "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
            "vector_payload_id": build_vector_payload_id_v1(
                embedded_chunk_id=embedded_chunk["embedded_chunk_id"],
                vector_sha256=vector["vector_sha256"],
                config_sha256=config_sha256,
                id_namespace=validated_config["id_namespace"],
            ),
            "point_id": build_vector_point_id_v1(
                embedded_chunk_id=embedded_chunk["embedded_chunk_id"],
                id_namespace=validated_config["id_namespace"],
            ),
            "text": record_text,
            "text_sha256": embedded_chunk["text_sha256"],
            "vector": vector,
            "metadata": _metadata_for_record(
                embedded_chunk=embedded_chunk,
                metadata_mode=validated_config["metadata_mode"],
            ),
            "source": _source_ref(
                embedded_chunk=embedded_chunk,
                include_source=validated_config["include_source"],
            ),
        }
        records.append(validate_vector_payload_record_v1(record))

    output_root = Path(output_dir).resolve()
    vector_payload_path = output_root / "vector_payload.jsonl"
    manifest_path = output_root / "vector_payload_manifest.json"
    vector_payload_sha256 = write_vector_payload_jsonl_v1(vector_payload_path, records)
    manifest: VectorPayloadManifestV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "module_id": "vector_stager",
        "payload_format": validated_config["payload_format"],
        "vector_count": len(records),
        "dimensions": records[0]["vector"]["dimensions"] if records else 0,
        "vector_payload_sha256": vector_payload_sha256,
        "vector_payload_path": str(vector_payload_path),
        "config_sha256": config_sha256,
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
        "metadata": {
            "intended_use": "destination_neutral_vector_payload_only",
            "vector_db_upload": "not_implemented",
        },
    }
    validated_manifest = validate_vector_payload_manifest_v1(manifest)
    write_vector_payload_manifest_v1(manifest_path, validated_manifest)

    vector_payload_artifact_id = f"vector_payload_v1_{vector_payload_sha256[:24]}"
    vector_payload_ref = _artifact_ref_for_path(
        artifact_kind="vector_payload",
        artifact_id=vector_payload_artifact_id,
        path=vector_payload_path,
        media_type="application/jsonl",
        metadata={
            "vector_count": len(records),
            "dimensions": validated_manifest["dimensions"],
            "payload_format": validated_config["payload_format"],
        },
    )
    manifest_ref = _artifact_ref_for_path(
        artifact_kind="vector_payload_manifest",
        artifact_id=f"vector_payload_manifest_v1_{vector_payload_sha256[:24]}",
        path=manifest_path,
        media_type="application/json",
        metadata={"vector_payload_sha256": vector_payload_sha256},
    )
    input_ref: ModuleArtifactRefV1 = validate_module_artifact_ref_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "artifact_kind": input_artifact_kind,
            "artifact_id": input_artifact_id,
            "path": None,
            "sha256": input_payload_sha256,
            "size_bytes": len(_canonical_json_text(input_payload).encode("utf-8")),
            "media_type": "application/json",
        }
    )
    module_input: ModuleRunInputV1 = validate_module_run_input_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "vector_stager",
            "input_artifact_kind": input_artifact_kind,
            "input_ref": input_ref,
            "context": validated_context,
            "parameters": dict(validated_config),
        }
    )
    module_output: ModuleRunOutputV1 = validate_module_run_output_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "vector_stager",
            "output_artifact_kind": "vector_payload",
            "output_ref": vector_payload_ref,
            "metadata": {"manifest_path": str(manifest_path.resolve())},
        }
    )
    receipt: ModuleRunReceiptV1 = validate_module_run_receipt_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "vector_stager",
            "status": "success",
            "runtime_ready": True,
            "side_effect_free": True,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": module_input,
            "output": module_output,
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [vector_payload_ref, manifest_ref],
        }
    )
    result: VectorPayloadResultV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "records": records,
        "manifest": validated_manifest,
        "receipt": receipt,
    }
    return validate_vector_payload_result_v1(result)


__all__ = [
    "build_vector_payload_id_v1",
    "build_vector_point_id_v1",
    "default_vector_payload_config_v1",
    "read_vector_payload_jsonl_v1",
    "read_vector_payload_manifest_v1",
    "run_vector_stager_v1",
    "write_vector_payload_jsonl_v1",
    "write_vector_payload_manifest_v1",
]

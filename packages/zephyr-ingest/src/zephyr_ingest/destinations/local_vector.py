from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    ModuleRunContextV1,
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
)
from zephyr_core.contracts.v2.vector_destination_contracts import (
    VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
    LocalVectorDestinationConfigV1,
    LocalVectorDestinationManifestV1,
    LocalVectorDestinationWriteResultV1,
    LocalVectorIndexRecordV1,
    validate_local_vector_destination_config_v1,
    validate_local_vector_destination_manifest_v1,
    validate_local_vector_destination_write_result_v1,
    validate_local_vector_index_record_v1,
)
from zephyr_core.contracts.v2.vector_payload_contracts import (
    VectorPayloadRecordV1,
    validate_vector_payload_record_v1,
)

_SUPPORTED_INPUT_ARTIFACT_KIND = "vector_payload"
_INDEX_FORMAT = "local_vector_index_jsonl_v1"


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


def _config_sha256(config: LocalVectorDestinationConfigV1) -> str:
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
        raise ValueError(
            f"Secret-like data is not allowed in local vector destination {field_name}"
        )


def _normalize_records(
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    *,
    input_artifact_kind: str,
) -> list[VectorPayloadRecordV1]:
    if input_artifact_kind != _SUPPORTED_INPUT_ARTIFACT_KIND:
        raise ValueError(f"Unsupported input_artifact_kind: {input_artifact_kind}")
    if isinstance(input_payload, list):
        raw_records: object = input_payload
    else:
        container = cast("Mapping[str, object]", input_payload)
        if "records" in container:
            raw_records = container["records"]
        elif "vector_payload_result" in container:
            payload_result = container["vector_payload_result"]
            if not isinstance(payload_result, Mapping):
                raise TypeError("vector_payload_result must be an object when provided")
            raw_records = cast("Mapping[str, object]", payload_result).get("records")
        elif "vector_payload" in container:
            raw_records = container["vector_payload"]
        else:
            raise ValueError(
                "vector_payload input payload must contain 'records', 'vector_payload_result', "
                "or 'vector_payload'"
            )
    if not isinstance(raw_records, list):
        raise TypeError("vector_payload input payload must resolve to a list")
    records: list[VectorPayloadRecordV1] = []
    for item in cast("list[object]", raw_records):
        if not isinstance(item, Mapping):
            raise TypeError("vector_payload entries must be objects")
        validated = validate_vector_payload_record_v1(cast("Mapping[str, object]", item))
        _reject_secret_like_input(field_name="input metadata", value=validated["metadata"])
        _reject_secret_like_input(
            field_name="input source metadata",
            value=validated["source"].get("metadata"),
        )
        records.append(validated)
    if not records:
        raise ValueError("vector_payload input must contain at least one record")
    return records


def _metadata_for_record(
    *,
    record: VectorPayloadRecordV1,
    metadata_mode: Literal["preserve", "minimal", "none"],
) -> dict[str, Any]:
    if metadata_mode == "none":
        return {}
    minimal: dict[str, Any] = {
        "point_id": record["point_id"],
        "vector_payload_id": record["vector_payload_id"],
        "embedded_chunk_id": record["source"]["embedded_chunk_id"],
        "chunk_id": record["source"]["chunk_id"],
        "dimensions": record["vector"]["dimensions"],
    }
    page_number = record["source"]["page_number"]
    if page_number is not None:
        minimal["page_number"] = page_number
    if metadata_mode == "minimal":
        return minimal
    metadata = dict(record["metadata"])
    metadata.update(minimal)
    return metadata


def _index_record(
    *,
    record: VectorPayloadRecordV1,
    collection_name: str,
    metadata_mode: Literal["preserve", "minimal", "none"],
) -> LocalVectorIndexRecordV1:
    return validate_local_vector_index_record_v1(
        {
            "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_kind": "local_vector",
            "collection_name": collection_name,
            "point_id": record["point_id"],
            "vector_payload_id": record["vector_payload_id"],
            "text": record["text"],
            "text_sha256": record["text_sha256"],
            "vector": record["vector"],
            "metadata": _metadata_for_record(record=record, metadata_mode=metadata_mode),
            "source": record["source"],
        }
    )


def default_local_vector_destination_config_v1(
    *,
    collection_name: str = "default",
    metadata_mode: Literal["preserve", "minimal", "none"] = "preserve",
    allow_overwrite: bool = True,
) -> LocalVectorDestinationConfigV1:
    return validate_local_vector_destination_config_v1(
        {
            "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_kind": "local_vector",
            "collection_name": collection_name,
            "idempotency_mode": "upsert",
            "index_format": _INDEX_FORMAT,
            "metadata_mode": metadata_mode,
            "allow_overwrite": allow_overwrite,
        }
    )


def write_local_vector_index_jsonl_v1(
    path: str | Path,
    records: Sequence[LocalVectorIndexRecordV1],
) -> str:
    target_path = Path(path)
    lines = "".join(
        _canonical_json_text(validate_local_vector_index_record_v1(record)) + "\n"
        for record in records
    )
    _atomic_write_text(target_path, lines)
    return _sha256_path(target_path)


def read_local_vector_index_jsonl_v1(
    path: str | Path,
    *,
    manifest: LocalVectorDestinationManifestV1 | None = None,
) -> list[LocalVectorIndexRecordV1]:
    target_path = Path(path)
    try:
        raw_bytes = target_path.read_bytes()
    except OSError as exc:
        raise ValueError(f"Unable to read local_vector_index.jsonl: {target_path}") from exc
    raw_text = raw_bytes.decode("utf-8")
    records: list[LocalVectorIndexRecordV1] = []
    for line_index, line in enumerate(raw_text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in local_vector_index.jsonl line {line_index}") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"local_vector_index.jsonl line {line_index} must be an object")
        records.append(validate_local_vector_index_record_v1(cast("Mapping[str, object]", payload)))
    if manifest is not None:
        if len(records) != manifest["write_count"]:
            raise ValueError("local_vector_index.jsonl write_count does not match manifest")
        if records and records[0]["vector"]["dimensions"] != manifest["vector_dimensions"]:
            raise ValueError("local_vector_index.jsonl dimensions do not match manifest")
        actual_sha256 = _sha256_bytes(raw_bytes)
        if actual_sha256 != manifest["local_index_sha256"]:
            raise ValueError("local_vector_index.jsonl sha256 does not match manifest")
    return records


def write_local_vector_destination_manifest_v1(
    path: str | Path,
    manifest: LocalVectorDestinationManifestV1,
) -> None:
    target_path = Path(path)
    validated = validate_local_vector_destination_manifest_v1(manifest)
    _atomic_write_text(target_path, _canonical_json_text(validated, pretty=True))


def read_local_vector_destination_manifest_v1(path: str | Path) -> LocalVectorDestinationManifestV1:
    target_path = Path(path)
    try:
        payload = json.loads(target_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Invalid JSON in local vector destination manifest: {target_path}"
        ) from exc
    except OSError as exc:
        raise ValueError(
            f"Unable to read local vector destination manifest: {target_path}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise ValueError("Local vector destination manifest JSON must be an object")
    manifest = validate_local_vector_destination_manifest_v1(cast("Mapping[str, object]", payload))
    local_index_path = Path(manifest["local_index_path"])
    if not local_index_path.exists():
        raise ValueError(
            "Local vector destination manifest referenced local index file does not exist: "
            f"{local_index_path}"
        )
    actual_sha256 = _sha256_path(local_index_path)
    if actual_sha256 != manifest["local_index_sha256"]:
        raise ValueError(
            "Local vector destination manifest local_index_sha256 does not match "
            "local_vector_index.jsonl"
        )
    return manifest


def run_local_vector_destination_write_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: LocalVectorDestinationConfigV1,
    output_dir: str | Path,
) -> LocalVectorDestinationWriteResultV1:
    validated_context = validate_module_run_context_v1(context)
    validated_config = validate_local_vector_destination_config_v1(config)
    _reject_secret_like_input(field_name="config metadata", value=validated_config.get("metadata"))
    input_payload_sha256 = _build_input_sha256(input_payload)
    input_records = _normalize_records(input_payload, input_artifact_kind=input_artifact_kind)
    config_sha256 = _config_sha256(validated_config)

    output_root = Path(output_dir).resolve()
    index_path = output_root / "local_vector_index.jsonl"
    manifest_path = output_root / "local_vector_destination_manifest.json"

    existing_records: dict[str, LocalVectorIndexRecordV1] = {}
    if index_path.exists():
        for existing_record in read_local_vector_index_jsonl_v1(index_path):
            existing_records[existing_record["point_id"]] = existing_record

    upsert_count = 0
    skipped_count = 0
    merged_records = dict(existing_records)
    for input_record in input_records:
        next_record = _index_record(
            record=input_record,
            collection_name=validated_config["collection_name"],
            metadata_mode=validated_config["metadata_mode"],
        )
        current_record = merged_records.get(next_record["point_id"])
        if current_record is not None and not validated_config["allow_overwrite"]:
            skipped_count += 1
            continue
        merged_records[next_record["point_id"]] = next_record
        upsert_count += 1

    sorted_records = [merged_records[point_id] for point_id in sorted(merged_records)]
    local_index_sha256 = write_local_vector_index_jsonl_v1(index_path, sorted_records)
    manifest: LocalVectorDestinationManifestV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": validated_config["collection_name"],
        "index_format": validated_config["index_format"],
        "write_count": len(sorted_records),
        "upsert_count": upsert_count,
        "skipped_count": skipped_count,
        "vector_dimensions": sorted_records[0]["vector"]["dimensions"],
        "local_index_sha256": local_index_sha256,
        "local_index_path": str(index_path),
        "config_sha256": config_sha256,
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
        "metadata": {
            "idempotency_mode": "upsert",
            "input_payload_sha256": input_payload_sha256,
            "local_vector_destination": "deterministic_only",
        },
    }
    validated_manifest = validate_local_vector_destination_manifest_v1(manifest)
    write_local_vector_destination_manifest_v1(manifest_path, validated_manifest)

    index_artifact_ref = _artifact_ref_for_path(
        artifact_kind="local_vector_index",
        artifact_id=f"local_vector_index_v1_{local_index_sha256[:24]}",
        path=index_path,
        media_type="application/jsonl",
        metadata={
            "collection_name": validated_config["collection_name"],
            "write_count": len(sorted_records),
            "vector_dimensions": validated_manifest["vector_dimensions"],
        },
    )
    manifest_artifact_ref = _artifact_ref_for_path(
        artifact_kind="local_vector_destination_manifest",
        artifact_id=f"local_vector_manifest_v1_{local_index_sha256[:24]}",
        path=manifest_path,
        media_type="application/json",
        metadata={"local_index_sha256": local_index_sha256},
    )

    result: LocalVectorDestinationWriteResultV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "status": "success",
        "write_count": len(sorted_records),
        "upsert_count": upsert_count,
        "skipped_count": skipped_count,
        "manifest": validated_manifest,
        "artifact_descriptors": [index_artifact_ref, manifest_artifact_ref],
        "error_code": None,
        "error_message": None,
        "metadata": {
            "input_artifact_kind": input_artifact_kind,
            "input_artifact_id": input_artifact_id,
        },
    }
    return validate_local_vector_destination_write_result_v1(result)


__all__ = [
    "default_local_vector_destination_config_v1",
    "read_local_vector_destination_manifest_v1",
    "read_local_vector_index_jsonl_v1",
    "run_local_vector_destination_write_v1",
    "write_local_vector_destination_manifest_v1",
    "write_local_vector_index_jsonl_v1",
]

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
from zephyr_core.contracts.v2.remote_vector_destination_contracts import (
    REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
    RemoteVectorDestinationBatchRequestV1,
    RemoteVectorDestinationConfigV1,
    RemoteVectorDestinationManifestV1,
    RemoteVectorDestinationRequestRecordV1,
    RemoteVectorDestinationResponseRecordV1,
    RemoteVectorDestinationWriteResultV1,
    validate_remote_vector_destination_batch_request_v1,
    validate_remote_vector_destination_config_v1,
    validate_remote_vector_destination_manifest_v1,
    validate_remote_vector_destination_request_record_v1,
    validate_remote_vector_destination_response_record_v1,
    validate_remote_vector_destination_write_result_v1,
)
from zephyr_core.contracts.v2.remote_vector_destination_registry import (
    resolve_remote_vector_destination_readiness_v1,
)
from zephyr_core.contracts.v2.vector_payload_contracts import (
    VectorPayloadRecordV1,
    validate_vector_payload_record_v1,
)
from zephyr_ingest.destinations.weaviate_compatible import (
    WeaviateCompatibleHttpClient,
    execute_weaviate_compatible_request_v1,
    parse_weaviate_compatible_response_v1,
)

_SUPPORTED_INPUT_ARTIFACT_KIND = "vector_payload"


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


def _config_sha256(config: RemoteVectorDestinationConfigV1) -> str:
    return _sha256_text(_canonical_json_text(config))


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
            marker in lowered for marker in ("api_key", "password", "secret token", "authorization")
        )
    return False


def _reject_secret_like_input(*, field_name: str, value: object) -> None:
    if _contains_secret_like_data(value):
        raise ValueError(
            f"Secret-like data is not allowed in remote vector destination {field_name}"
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


def _metadata_payload(
    *,
    record: VectorPayloadRecordV1,
    metadata_mode: Literal["preserve", "minimal", "none"],
) -> dict[str, Any]:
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
    if metadata_mode == "none":
        return minimal
    if metadata_mode == "minimal":
        return minimal
    merged = dict(record["metadata"])
    merged.update(minimal)
    return merged


def _source_payload(
    *,
    record: VectorPayloadRecordV1,
    metadata_mode: Literal["preserve", "minimal", "none"],
) -> dict[str, Any]:
    source: dict[str, Any] = {
        "schema_version": record["source"]["schema_version"],
        "embedded_chunk_id": record["source"]["embedded_chunk_id"],
        "chunk_id": record["source"]["chunk_id"],
        "chunk_index": record["source"]["chunk_index"],
        "text_sha256": record["source"]["text_sha256"],
        "source_artifact_kind": record["source"]["source_artifact_kind"],
        "source_artifact_id": record["source"]["source_artifact_id"],
        "source_element_ids": list(record["source"]["source_element_ids"]),
        "page_number": record["source"]["page_number"],
    }
    if metadata_mode == "preserve" and "metadata" in record["source"]:
        source["metadata"] = dict(record["source"]["metadata"])
    return source


def _request_record(
    *,
    record: VectorPayloadRecordV1,
    config: RemoteVectorDestinationConfigV1,
) -> RemoteVectorDestinationRequestRecordV1:
    properties = {
        config["text_field_name"]: record["text"],
        config["metadata_field_name"]: _metadata_payload(
            record=record,
            metadata_mode=config["metadata_mode"],
        ),
        config["source_field_name"]: _source_payload(
            record=record,
            metadata_mode=config["metadata_mode"],
        ),
    }
    return validate_remote_vector_destination_request_record_v1(
        {
            "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "point_id": record["point_id"],
            "vector_payload_id": record["vector_payload_id"],
            "collection_name": config["collection_name"],
            "properties": properties,
            "vector": list(record["vector"]["values"]),
            "vector_sha256": record["vector"]["vector_sha256"],
            "metadata": {
                "vector_dimensions": record["vector"]["dimensions"],
                "metadata_mode": config["metadata_mode"],
            },
        }
    )


def _chunked_records(
    records: Sequence[RemoteVectorDestinationRequestRecordV1],
    *,
    batch_size: int,
) -> list[list[RemoteVectorDestinationRequestRecordV1]]:
    return [
        list(records[index : index + batch_size]) for index in range(0, len(records), batch_size)
    ]


def default_remote_vector_destination_config_v1(
    *,
    destination_id: Literal["fake_remote_vector", "weaviate_compatible"] = "fake_remote_vector",
    collection_name: str = "default",
    endpoint_url: str | None = None,
    api_key_env_var: str | None = None,
    live_enabled: bool = False,
    batch_size: int = 64,
    timeout_seconds: float | None = None,
    metadata_mode: Literal["preserve", "minimal", "none"] = "preserve",
    create_collection_if_missing: bool = False,
    dry_run: bool = True,
) -> RemoteVectorDestinationConfigV1:
    return validate_remote_vector_destination_config_v1(
        {
            "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_id": destination_id,
            "collection_name": collection_name,
            "endpoint_url": endpoint_url,
            "api_key_env_var": api_key_env_var,
            "api_key_ref": None,
            "live_enabled": live_enabled,
            "batch_size": batch_size,
            "timeout_seconds": timeout_seconds,
            "idempotency_mode": "upsert",
            "vector_field_name": "vector",
            "text_field_name": "text",
            "metadata_field_name": "metadata",
            "source_field_name": "source",
            "metadata_mode": metadata_mode,
            "create_collection_if_missing": create_collection_if_missing,
            "dry_run": dry_run,
        }
    )


def build_remote_vector_batch_request_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    config: RemoteVectorDestinationConfigV1,
) -> RemoteVectorDestinationBatchRequestV1:
    validated_config = validate_remote_vector_destination_config_v1(config)
    records = _normalize_records(input_payload, input_artifact_kind=input_artifact_kind)
    return validate_remote_vector_destination_batch_request_v1(
        {
            "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_id": validated_config["destination_id"],
            "collection_name": validated_config["collection_name"],
            "records": [
                _request_record(record=record, config=validated_config) for record in records
            ],
            "metadata": {
                "batch_size": validated_config["batch_size"],
                "dry_run": validated_config["dry_run"],
            },
        }
    )


def write_remote_vector_destination_manifest_v1(
    path: str | Path,
    manifest: RemoteVectorDestinationManifestV1,
) -> None:
    target_path = Path(path)
    validated = validate_remote_vector_destination_manifest_v1(manifest)
    _atomic_write_text(target_path, _canonical_json_text(validated, pretty=True))


def read_remote_vector_destination_manifest_v1(
    path: str | Path,
) -> RemoteVectorDestinationManifestV1:
    target_path = Path(path)
    try:
        payload = json.loads(target_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Invalid JSON in remote vector destination manifest: {target_path}"
        ) from exc
    except OSError as exc:
        raise ValueError(
            f"Unable to read remote vector destination manifest: {target_path}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise ValueError("Remote vector destination manifest JSON must be an object")
    manifest = validate_remote_vector_destination_manifest_v1(cast("Mapping[str, object]", payload))
    request_path = target_path.parent / "remote_vector_request.json"
    response_path = target_path.parent / "remote_vector_response.json"
    if request_path.exists() and _sha256_path(request_path) != manifest["request_sha256"]:
        raise ValueError(
            "Remote vector destination manifest request_sha256 does not match "
            "remote_vector_request.json"
        )
    if response_path.exists() and _sha256_path(response_path) != manifest["response_sha256"]:
        raise ValueError(
            "Remote vector destination manifest response_sha256 does not match "
            "remote_vector_response.json"
        )
    return manifest


def _write_json_artifact(path: Path, payload: object) -> str:
    _atomic_write_text(path, _canonical_json_text(payload, pretty=True))
    return _sha256_path(path)


def _fake_remote_response_records(
    *,
    batch_request: RemoteVectorDestinationBatchRequestV1,
    config: RemoteVectorDestinationConfigV1,
) -> list[RemoteVectorDestinationResponseRecordV1]:
    simulate_error = None
    metadata = config.get("metadata")
    if metadata is not None:
        simulate_error = metadata.get("simulate_error")
    response_records: list[RemoteVectorDestinationResponseRecordV1] = []
    for index, record in enumerate(batch_request["records"]):
        if simulate_error == "partial_failure" and index % 2 == 1:
            response_records.append(
                validate_remote_vector_destination_response_record_v1(
                    {
                        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                        "point_id": record["point_id"],
                        "vector_payload_id": record["vector_payload_id"],
                        "status": "failed",
                        "remote_id": None,
                        "error_code": "partial_failure",
                        "error_message": "simulated remote partial failure",
                    }
                )
            )
            continue
        response_records.append(
            validate_remote_vector_destination_response_record_v1(
                {
                    "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                    "point_id": record["point_id"],
                    "vector_payload_id": record["vector_payload_id"],
                    "status": "accepted",
                    "remote_id": f"fake_remote::{record['point_id']}",
                    "error_code": None,
                    "error_message": None,
                    "metadata": {"dry_run": config["dry_run"]},
                }
            )
        )
    return response_records


def _weaviate_response_records(
    *,
    batch_request: RemoteVectorDestinationBatchRequestV1,
    config: RemoteVectorDestinationConfigV1,
    env: Mapping[str, str] | None,
    http_client: WeaviateCompatibleHttpClient | None,
) -> list[RemoteVectorDestinationResponseRecordV1]:
    if config["dry_run"]:
        return [
            validate_remote_vector_destination_response_record_v1(
                {
                    "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                    "point_id": record["point_id"],
                    "vector_payload_id": record["vector_payload_id"],
                    "status": "accepted",
                    "remote_id": record["point_id"],
                    "error_code": None,
                    "error_message": None,
                    "metadata": {"dry_run": True},
                }
            )
            for record in batch_request["records"]
        ]
    assert config["api_key_env_var"] is not None
    api_key = dict(env or {}).get(config["api_key_env_var"], "")
    if not api_key:
        raise ValueError("weaviate_compatible credential env var value is missing")
    response_payload = execute_weaviate_compatible_request_v1(
        batch_request=batch_request,
        config=config,
        api_key=api_key,
        http_client=http_client,
    )
    return parse_weaviate_compatible_response_v1(
        response_payload=response_payload,
        batch_request=batch_request,
    )


def run_remote_vector_destination_write_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: RemoteVectorDestinationConfigV1,
    output_dir: str | Path,
    env: Mapping[str, str] | None = None,
    http_client: Any | None = None,
) -> RemoteVectorDestinationWriteResultV1:
    validated_context = validate_module_run_context_v1(context)
    validated_config = validate_remote_vector_destination_config_v1(config)
    _reject_secret_like_input(field_name="config metadata", value=validated_config.get("metadata"))
    readiness = resolve_remote_vector_destination_readiness_v1(
        config=validated_config,
        env=env,
    )
    if (
        validated_config["destination_id"] == "weaviate_compatible"
        and not readiness["runtime_ready"]
    ):
        raise ValueError(
            "Remote vector destination 'weaviate_compatible' is not runtime-ready: "
            f"{readiness['missing_reason']}"
        )

    full_batch_request = build_remote_vector_batch_request_v1(
        input_payload=input_payload,
        input_artifact_kind=input_artifact_kind,
        config=validated_config,
    )
    batched_records = _chunked_records(
        full_batch_request["records"],
        batch_size=validated_config["batch_size"],
    )
    batch_requests: list[RemoteVectorDestinationBatchRequestV1] = [
        validate_remote_vector_destination_batch_request_v1(
            {
                "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                "destination_id": full_batch_request["destination_id"],
                "collection_name": full_batch_request["collection_name"],
                "records": records,
                "metadata": {
                    "batch_index": index,
                    "batch_size": len(records),
                },
            }
        )
        for index, records in enumerate(batched_records)
    ]

    response_records: list[RemoteVectorDestinationResponseRecordV1] = []
    for batch_request in batch_requests:
        if validated_config["destination_id"] == "fake_remote_vector":
            response_records.extend(
                _fake_remote_response_records(batch_request=batch_request, config=validated_config)
            )
        else:
            response_records.extend(
                _weaviate_response_records(
                    batch_request=batch_request,
                    config=validated_config,
                    env=env,
                    http_client=cast("WeaviateCompatibleHttpClient | None", http_client),
                )
            )

    attempted_count = len(response_records)
    accepted_count = sum(1 for record in response_records if record["status"] == "accepted")
    skipped_count = sum(1 for record in response_records if record["status"] == "skipped")
    failed_count = sum(1 for record in response_records if record["status"] == "failed")
    status: Literal["success", "partial", "failed"]
    if failed_count == 0:
        status = "success"
    elif accepted_count > 0:
        status = "partial"
    else:
        status = "failed"

    output_root = Path(output_dir).resolve()
    manifest_path = output_root / "remote_vector_destination_manifest.json"
    request_path = output_root / "remote_vector_request.json"
    response_path = output_root / "remote_vector_response.json"

    request_payload = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": validated_config["destination_id"],
        "collection_name": validated_config["collection_name"],
        "batches": batch_requests,
    }
    response_payload = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": validated_config["destination_id"],
        "collection_name": validated_config["collection_name"],
        "response_records": response_records,
    }
    request_sha256 = _write_json_artifact(request_path, request_payload)
    response_sha256 = _write_json_artifact(response_path, response_payload)

    manifest: RemoteVectorDestinationManifestV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": validated_config["destination_id"],
        "collection_name": validated_config["collection_name"],
        "attempted_count": attempted_count,
        "accepted_count": accepted_count,
        "skipped_count": skipped_count,
        "failed_count": failed_count,
        "request_sha256": request_sha256,
        "response_sha256": response_sha256,
        "config_sha256": _config_sha256(validated_config),
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
        "live_enabled": validated_config["live_enabled"],
        "dry_run": validated_config["dry_run"],
        "metadata": {
            "destination_runtime_ready": readiness["runtime_ready"],
            "requires_network": readiness["requires_network"],
            "requires_credentials": readiness["requires_credentials"],
            "credentials_ready": readiness["credentials_ready"],
            "endpoint_ready": readiness["endpoint_ready"],
            "batch_count": len(batch_requests),
        },
    }
    validated_manifest = validate_remote_vector_destination_manifest_v1(manifest)
    write_remote_vector_destination_manifest_v1(manifest_path, validated_manifest)

    artifact_descriptors = [
        _artifact_ref_for_path(
            artifact_kind="remote_vector_destination_manifest",
            artifact_id=f"remote_vector_manifest_v1_{request_sha256[:24]}",
            path=manifest_path,
            media_type="application/json",
            metadata={
                "destination_id": validated_config["destination_id"],
                "collection_name": validated_config["collection_name"],
            },
        ),
        _artifact_ref_for_path(
            artifact_kind="remote_vector_request",
            artifact_id=f"remote_vector_request_v1_{request_sha256[:24]}",
            path=request_path,
            media_type="application/json",
            metadata={"destination_id": validated_config["destination_id"]},
        ),
        _artifact_ref_for_path(
            artifact_kind="remote_vector_response",
            artifact_id=f"remote_vector_response_v1_{response_sha256[:24]}",
            path=response_path,
            media_type="application/json",
            metadata={"destination_id": validated_config["destination_id"]},
        ),
    ]

    result: RemoteVectorDestinationWriteResultV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": validated_config["destination_id"],
        "status": status,
        "collection_name": validated_config["collection_name"],
        "attempted_count": attempted_count,
        "accepted_count": accepted_count,
        "skipped_count": skipped_count,
        "failed_count": failed_count,
        "response_records": response_records,
        "manifest_path": str(manifest_path),
        "artifact_descriptors": artifact_descriptors,
        "error_code": None if status != "failed" else "remote_destination_failed",
        "error_message": None if status != "failed" else "remote destination write failed",
        "metadata": {
            "destination_runtime_ready": readiness["runtime_ready"],
            "dry_run": validated_config["dry_run"],
        },
    }
    return validate_remote_vector_destination_write_result_v1(result)


__all__ = [
    "build_remote_vector_batch_request_v1",
    "default_remote_vector_destination_config_v1",
    "read_remote_vector_destination_manifest_v1",
    "run_remote_vector_destination_write_v1",
    "write_remote_vector_destination_manifest_v1",
]

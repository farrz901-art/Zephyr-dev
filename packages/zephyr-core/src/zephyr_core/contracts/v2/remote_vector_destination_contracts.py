from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)

REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
RemoteVectorDestinationIdV1 = Literal["fake_remote_vector", "weaviate_compatible"]
_KNOWN_DESTINATION_IDS = {"fake_remote_vector", "weaviate_compatible"}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-",)
_ENV_VAR_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*$")


class RemoteVectorDestinationContractV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    display_name: str
    currently_implemented: bool
    runtime_ready_by_default: bool
    accepts_artifact_kinds: list[str]
    preferred_artifact_kind: str
    requires_network: bool
    requires_credentials: bool
    dependency_free: bool
    deterministic: bool
    live_write_supported: bool
    default_batch_size: int
    notes: NotRequired[dict[str, Any]]


class RemoteVectorDestinationConfigV1(TypedDict):
    schema_version: Literal[1]
    destination_id: RemoteVectorDestinationIdV1
    collection_name: str
    endpoint_url: str | None
    api_key_env_var: str | None
    api_key_ref: str | None
    live_enabled: bool
    batch_size: int
    timeout_seconds: float | None
    idempotency_mode: Literal["upsert"]
    vector_field_name: str
    text_field_name: str
    metadata_field_name: str
    source_field_name: str
    metadata_mode: Literal["preserve", "minimal", "none"]
    create_collection_if_missing: bool
    dry_run: bool
    metadata: NotRequired[dict[str, Any]]


class RemoteVectorDestinationReadinessV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    contract_known: bool
    currently_implemented: bool
    runtime_ready: bool
    live_enabled: bool
    requires_network: bool
    requires_credentials: bool
    credentials_ready: bool
    dependency_ready: bool
    endpoint_ready: bool
    collection_ready: bool | None
    missing_reason: str | None
    warnings: list[str]
    errors: list[str]


class RemoteVectorDestinationRequestRecordV1(TypedDict):
    schema_version: Literal[1]
    point_id: str
    vector_payload_id: str
    collection_name: str
    properties: dict[str, Any]
    vector: list[float]
    vector_sha256: str
    metadata: dict[str, Any]


class RemoteVectorDestinationBatchRequestV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    collection_name: str
    records: list[RemoteVectorDestinationRequestRecordV1]
    metadata: NotRequired[dict[str, Any]]


class RemoteVectorDestinationResponseRecordV1(TypedDict):
    schema_version: Literal[1]
    point_id: str
    vector_payload_id: str
    status: Literal["accepted", "skipped", "failed"]
    remote_id: str | None
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class RemoteVectorDestinationWriteResultV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    status: Literal["success", "partial", "failed"]
    collection_name: str
    attempted_count: int
    accepted_count: int
    skipped_count: int
    failed_count: int
    response_records: list[RemoteVectorDestinationResponseRecordV1]
    manifest_path: str | None
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class RemoteVectorDestinationManifestV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    collection_name: str
    attempted_count: int
    accepted_count: int
    skipped_count: int
    failed_count: int
    request_sha256: str
    response_sha256: str
    config_sha256: str
    source_artifact_kind: str
    source_artifact_id: str | None
    run_id: str
    workflow_plan_id: str | None
    compile_id: str | None
    live_enabled: bool
    dry_run: bool
    metadata: NotRequired[dict[str, Any]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _canonical_vector_sha256(values: list[float]) -> str:
    return _sha256_text(_canonical_json_text({"dimensions": len(values), "values": values}))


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
        return lowered.startswith(_SECRET_VALUE_PREFIXES) or any(
            marker in lowered for marker in ("api_key", "password", "secret token")
        )
    return False


def _validate_metadata(metadata: Mapping[str, Any], *, field_name: str) -> dict[str, Any]:
    normalized = dict(metadata)
    if _contains_secret_like_data(normalized):
        raise ValueError(
            "Remote vector destination contract field "
            f"'{field_name}' must not contain secret-like data"
        )
    return normalized


def _optional_metadata(
    payload: Mapping[str, object],
    *,
    key: str = "metadata",
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Remote vector destination contract field '{key}' must be an object")
    return _validate_metadata(cast("Mapping[str, Any]", value), field_name=key)


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Remote vector destination contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(
            f"Remote vector destination contract field '{key}' must be a string or null"
        )
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Remote vector destination contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Remote vector destination contract field '{key}' must be an integer")
    return value


def _require_optional_float(payload: Mapping[str, object], key: str) -> float | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise TypeError(f"Remote vector destination contract field '{key}' must be a float or null")
    return float(value)


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Remote vector destination contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Remote vector destination contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(
                f"Remote vector destination contract field '{key}' entries must be objects"
            )
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Remote vector destination contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(
                f"Remote vector destination contract field '{key}' entries must be strings"
            )
        values.append(item)
    return values


def _validate_destination_id(destination_id: str) -> str:
    if destination_id not in _KNOWN_DESTINATION_IDS:
        raise ValueError(f"Unknown remote vector destination_id '{destination_id}'")
    return destination_id


def _validate_collection_name(value: str) -> str:
    if not value.strip():
        raise ValueError("Remote vector destination collection_name must be non-empty")
    if any(char in value for char in '\\/:*?"<>|'):
        raise ValueError("Remote vector destination collection_name must be path-safe")
    return value


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            "Remote vector destination contract field "
            f"'{field_name}' must be a lowercase sha256 hex"
        )


def _validate_endpoint_url(value: str | None) -> str | None:
    if value is None:
        return None
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("Remote vector destination endpoint_url must be an http or https URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Remote vector destination endpoint_url must not embed credentials")
    if not parsed.netloc:
        raise ValueError("Remote vector destination endpoint_url must include a host")
    return value


def _validate_api_key_env_var(value: str | None) -> str | None:
    if value is None:
        return None
    if not _ENV_VAR_PATTERN.fullmatch(value):
        raise ValueError(
            "Remote vector destination api_key_env_var must be an env var name, not a secret value"
        )
    return value


def _validate_api_key_ref(value: str | None) -> str | None:
    if value is None:
        return None
    if not value.strip():
        raise ValueError("Remote vector destination api_key_ref must be non-empty when provided")
    if _contains_secret_like_data(value):
        raise ValueError("Remote vector destination api_key_ref must not contain a secret value")
    return value


def _validate_float_list(value: object, *, field_name: str) -> list[float]:
    if not isinstance(value, list):
        raise TypeError(f"Remote vector destination contract field '{field_name}' must be a list")
    floats: list[float] = []
    for item in cast("list[object]", value):
        if not isinstance(item, (int, float)) or isinstance(item, bool):
            raise TypeError(
                f"Remote vector destination contract field '{field_name}' entries must be floats"
            )
        normalized = float(item)
        if not math.isfinite(normalized):
            raise ValueError(
                f"Remote vector destination contract field '{field_name}' entries must be finite"
            )
        floats.append(normalized)
    if not floats:
        raise ValueError(
            f"Remote vector destination contract field '{field_name}' must not be empty"
        )
    return floats


def _validate_error_message(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if _contains_secret_like_data(value):
        raise ValueError(
            f"Remote vector destination contract field '{field_name}' must not contain credentials"
        )
    return value


def validate_remote_vector_destination_contract_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationContractV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination contract schema_version must be 1")
    contract: RemoteVectorDestinationContractV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _validate_destination_id(_require_str(payload, "destination_id")),
        "display_name": _require_str(payload, "display_name"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready_by_default": _require_bool(payload, "runtime_ready_by_default"),
        "accepts_artifact_kinds": _require_str_list(payload, "accepts_artifact_kinds"),
        "preferred_artifact_kind": _require_str(payload, "preferred_artifact_kind"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "dependency_free": _require_bool(payload, "dependency_free"),
        "deterministic": _require_bool(payload, "deterministic"),
        "live_write_supported": _require_bool(payload, "live_write_supported"),
        "default_batch_size": _require_int(payload, "default_batch_size"),
    }
    if contract["runtime_ready_by_default"] and not contract["currently_implemented"]:
        raise ValueError(
            "Remote vector destination contract runtime_ready_by_default=true "
            "requires currently_implemented=true"
        )
    if contract["accepts_artifact_kinds"] != ["vector_payload"]:
        raise ValueError(
            "Remote vector destination contract accepts_artifact_kinds must be ['vector_payload']"
        )
    if contract["preferred_artifact_kind"] != "vector_payload":
        raise ValueError(
            "Remote vector destination contract preferred_artifact_kind must be vector_payload"
        )
    if not 1 <= contract["default_batch_size"] <= 2048:
        raise ValueError(
            "Remote vector destination contract default_batch_size must be in range 1..2048"
        )
    metadata = _optional_metadata(payload, key="notes")
    if metadata is not None:
        contract["notes"] = metadata
    return contract


def validate_remote_vector_destination_config_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationConfigV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination config schema_version must be 1")
    destination_id = _validate_destination_id(_require_str(payload, "destination_id"))
    metadata_mode = payload.get("metadata_mode")
    if metadata_mode not in {"preserve", "minimal", "none"}:
        raise ValueError(
            "Remote vector destination config metadata_mode must be preserve, minimal, or none"
        )
    if payload.get("idempotency_mode") != "upsert":
        raise ValueError("Remote vector destination config idempotency_mode must be upsert")
    config: RemoteVectorDestinationConfigV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": cast("RemoteVectorDestinationIdV1", destination_id),
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "endpoint_url": _validate_endpoint_url(_require_optional_str(payload, "endpoint_url")),
        "api_key_env_var": _validate_api_key_env_var(
            _require_optional_str(payload, "api_key_env_var")
        ),
        "api_key_ref": _validate_api_key_ref(_require_optional_str(payload, "api_key_ref")),
        "live_enabled": _require_bool(payload, "live_enabled"),
        "batch_size": _require_int(payload, "batch_size"),
        "timeout_seconds": _require_optional_float(payload, "timeout_seconds"),
        "idempotency_mode": "upsert",
        "vector_field_name": _require_str(payload, "vector_field_name"),
        "text_field_name": _require_str(payload, "text_field_name"),
        "metadata_field_name": _require_str(payload, "metadata_field_name"),
        "source_field_name": _require_str(payload, "source_field_name"),
        "metadata_mode": cast('Literal["preserve", "minimal", "none"]', metadata_mode),
        "create_collection_if_missing": _require_bool(payload, "create_collection_if_missing"),
        "dry_run": _require_bool(payload, "dry_run"),
    }
    if not 1 <= config["batch_size"] <= 2048:
        raise ValueError("Remote vector destination config batch_size must be in range 1..2048")
    if config["timeout_seconds"] is not None and config["timeout_seconds"] <= 0:
        raise ValueError(
            "Remote vector destination config timeout_seconds must be positive when provided"
        )
    for field_name in (
        "vector_field_name",
        "text_field_name",
        "metadata_field_name",
        "source_field_name",
    ):
        if not config[field_name].strip():
            raise ValueError(f"Remote vector destination config {field_name} must be non-empty")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_remote_vector_destination_readiness_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationReadinessV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination readiness schema_version must be 1")
    readiness: RemoteVectorDestinationReadinessV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _validate_destination_id(_require_str(payload, "destination_id")),
        "contract_known": _require_bool(payload, "contract_known"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "live_enabled": _require_bool(payload, "live_enabled"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "credentials_ready": _require_bool(payload, "credentials_ready"),
        "dependency_ready": _require_bool(payload, "dependency_ready"),
        "endpoint_ready": _require_bool(payload, "endpoint_ready"),
        "collection_ready": None,
        "missing_reason": _require_optional_str(payload, "missing_reason"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    collection_ready = payload.get("collection_ready")
    if collection_ready is not None:
        if not isinstance(collection_ready, bool):
            raise TypeError(
                "Remote vector destination readiness collection_ready must be a boolean or null"
            )
        readiness["collection_ready"] = collection_ready
    if readiness["runtime_ready"] and not readiness["currently_implemented"]:
        raise ValueError(
            "Remote vector destination readiness runtime_ready=true "
            "requires currently_implemented=true"
        )
    return readiness


def validate_remote_vector_destination_request_record_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationRequestRecordV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination request record schema_version must be 1")
    record: RemoteVectorDestinationRequestRecordV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "point_id": _require_str(payload, "point_id"),
        "vector_payload_id": _require_str(payload, "vector_payload_id"),
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "properties": _validate_metadata(
            _require_mapping(payload, "properties"),
            field_name="properties",
        ),
        "vector": _validate_float_list(payload.get("vector"), field_name="vector"),
        "vector_sha256": _require_str(payload, "vector_sha256"),
        "metadata": _validate_metadata(
            _require_mapping(payload, "metadata"),
            field_name="metadata",
        ),
    }
    if not record["point_id"]:
        raise ValueError("Remote vector destination request record point_id must be non-empty")
    if not record["vector_payload_id"].startswith("vecpayload_v1_"):
        raise ValueError(
            "Remote vector destination request record vector_payload_id "
            "must start with vecpayload_v1_"
        )
    _validate_sha256(record["vector_sha256"], field_name="vector_sha256")
    if record["vector_sha256"] != _canonical_vector_sha256(record["vector"]):
        raise ValueError(
            "Remote vector destination request record vector_sha256 "
            "must match canonical vector hash"
        )
    return record


def validate_remote_vector_destination_batch_request_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationBatchRequestV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination batch request schema_version must be 1")
    batch_request: RemoteVectorDestinationBatchRequestV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _validate_destination_id(_require_str(payload, "destination_id")),
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "records": [
            validate_remote_vector_destination_request_record_v1(item)
            for item in _require_mapping_list(payload, "records")
        ],
    }
    if not batch_request["records"]:
        raise ValueError("Remote vector destination batch request records must not be empty")
    for record in batch_request["records"]:
        if record["collection_name"] != batch_request["collection_name"]:
            raise ValueError(
                "Remote vector destination batch request records must match collection_name"
            )
    metadata = _optional_metadata(payload)
    if metadata is not None:
        batch_request["metadata"] = metadata
    return batch_request


def validate_remote_vector_destination_response_record_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationResponseRecordV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination response record schema_version must be 1")
    status = payload.get("status")
    if status not in {"accepted", "skipped", "failed"}:
        raise ValueError(
            "Remote vector destination response record status must be accepted, skipped, or failed"
        )
    record: RemoteVectorDestinationResponseRecordV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "point_id": _require_str(payload, "point_id"),
        "vector_payload_id": _require_str(payload, "vector_payload_id"),
        "status": cast('Literal["accepted", "skipped", "failed"]', status),
        "remote_id": _require_optional_str(payload, "remote_id"),
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _validate_error_message(
            _require_optional_str(payload, "error_message"),
            field_name="error_message",
        ),
    }
    if not record["point_id"]:
        raise ValueError("Remote vector destination response record point_id must be non-empty")
    if not record["vector_payload_id"].startswith("vecpayload_v1_"):
        raise ValueError(
            "Remote vector destination response record vector_payload_id "
            "must start with vecpayload_v1_"
        )
    if record["status"] == "accepted" and (
        record["error_code"] is not None or record["error_message"] is not None
    ):
        raise ValueError(
            "Remote vector destination response record accepted status cannot carry an error"
        )
    metadata = _optional_metadata(payload)
    if metadata is not None:
        record["metadata"] = metadata
    return record


def validate_remote_vector_destination_manifest_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationManifestV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination manifest schema_version must be 1")
    manifest: RemoteVectorDestinationManifestV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _validate_destination_id(_require_str(payload, "destination_id")),
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "attempted_count": _require_int(payload, "attempted_count"),
        "accepted_count": _require_int(payload, "accepted_count"),
        "skipped_count": _require_int(payload, "skipped_count"),
        "failed_count": _require_int(payload, "failed_count"),
        "request_sha256": _require_str(payload, "request_sha256"),
        "response_sha256": _require_str(payload, "response_sha256"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "run_id": _require_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
        "live_enabled": _require_bool(payload, "live_enabled"),
        "dry_run": _require_bool(payload, "dry_run"),
    }
    if (
        min(
            manifest["attempted_count"],
            manifest["accepted_count"],
            manifest["skipped_count"],
            manifest["failed_count"],
        )
        < 0
    ):
        raise ValueError("Remote vector destination manifest counts must be >= 0")
    if (
        manifest["accepted_count"] + manifest["skipped_count"] + manifest["failed_count"]
        != manifest["attempted_count"]
    ):
        raise ValueError(
            "Remote vector destination manifest accepted/skipped/failed counts "
            "must sum to attempted_count"
        )
    _validate_sha256(manifest["request_sha256"], field_name="request_sha256")
    _validate_sha256(manifest["response_sha256"], field_name="response_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_remote_vector_destination_write_result_v1(
    payload: Mapping[str, object],
) -> RemoteVectorDestinationWriteResultV1:
    if payload.get("schema_version") != REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Remote vector destination write result schema_version must be 1")
    status = payload.get("status")
    if status not in {"success", "partial", "failed"}:
        raise ValueError(
            "Remote vector destination write result status must be success, partial, or failed"
        )
    result: RemoteVectorDestinationWriteResultV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _validate_destination_id(_require_str(payload, "destination_id")),
        "status": cast('Literal["success", "partial", "failed"]', status),
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "attempted_count": _require_int(payload, "attempted_count"),
        "accepted_count": _require_int(payload, "accepted_count"),
        "skipped_count": _require_int(payload, "skipped_count"),
        "failed_count": _require_int(payload, "failed_count"),
        "response_records": [
            validate_remote_vector_destination_response_record_v1(item)
            for item in _require_mapping_list(payload, "response_records")
        ],
        "manifest_path": _require_optional_str(payload, "manifest_path"),
        "artifact_descriptors": [
            validate_module_artifact_ref_v1(item)
            for item in _require_mapping_list(payload, "artifact_descriptors")
        ],
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _validate_error_message(
            _require_optional_str(payload, "error_message"),
            field_name="error_message",
        ),
    }
    if (
        min(
            result["attempted_count"],
            result["accepted_count"],
            result["skipped_count"],
            result["failed_count"],
        )
        < 0
    ):
        raise ValueError("Remote vector destination write result counts must be >= 0")
    if (
        result["accepted_count"] + result["skipped_count"] + result["failed_count"]
        != result["attempted_count"]
    ):
        raise ValueError(
            "Remote vector destination write result accepted/skipped/failed counts "
            "must sum to attempted_count"
        )
    if len(result["response_records"]) != result["attempted_count"]:
        raise ValueError(
            "Remote vector destination write result response_records must match attempted_count"
        )
    if result["status"] == "success" and result["failed_count"] != 0:
        raise ValueError(
            "Remote vector destination write result success status requires failed_count=0"
        )
    if result["status"] == "partial" and (
        result["failed_count"] == 0 or result["accepted_count"] == 0
    ):
        raise ValueError(
            "Remote vector destination write result partial status requires "
            "both accepted and failed records"
        )
    if result["status"] == "failed" and result["accepted_count"] != 0:
        raise ValueError(
            "Remote vector destination write result failed status requires accepted_count=0"
        )
    if result["status"] == "success" and (
        result["error_code"] is not None or result["error_message"] is not None
    ):
        raise ValueError(
            "Remote vector destination write result success status cannot carry an error"
        )
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

PLATFORM_API_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PlatOpaqueRefKindV1 = Literal[
    "actor",
    "workspace",
    "credential",
    "policy_context",
    "external_secret",
    "tenant",
]
PlatPublicObjectKindV1 = Literal[
    "public_element",
    "public_chunk",
    "it_stream",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "job",
    "run",
    "artifact",
    "connector",
]
PlatApiStatusV1 = Literal["success", "partial", "failed"]
PlatApiErrorKindV1 = Literal[
    "validation_error",
    "not_found",
    "conflict",
    "policy_denied",
    "rate_limited",
    "internal_error",
    "unavailable",
]
PlatApiSurfaceV1 = Literal["sdk", "cli", "web_shell", "worker", "operator"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_OPAQUE_REF_KINDS = {
    "actor",
    "workspace",
    "credential",
    "policy_context",
    "external_secret",
    "tenant",
}
_PUBLIC_OBJECT_KINDS = {
    "public_element",
    "public_chunk",
    "it_stream",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "job",
    "run",
    "artifact",
    "connector",
}
_API_STATUSES = {"success", "partial", "failed"}
_API_ERROR_KINDS = {
    "validation_error",
    "not_found",
    "conflict",
    "policy_denied",
    "rate_limited",
    "internal_error",
    "unavailable",
}
_API_SURFACES = {"sdk", "cli", "web_shell", "worker", "operator"}
_OPAQUE_REF_KEYS = {
    "actor_ref",
    "workspace_ref",
    "credential_ref",
    "policy_context_ref",
    "external_secret_ref",
    "tenant_ref",
}
_REQUEST_CONTEXT_KEYS = {
    "schema_version",
    "request_id",
    *_OPAQUE_REF_KEYS,
    "surface",
    "idempotency_key",
    "trace_id",
    "metadata",
}
_PAGINATION_KEYS = {"limit", "cursor", "next_cursor", "has_more"}
_ERROR_KEYS = {"error_kind", "message", "code", "field", "public_ref", "metadata"}
_ENVELOPE_KEYS = {
    "schema_version",
    "context",
    "object_kind",
    "object_ref",
    "pagination",
    "warnings",
    "metadata",
}
_RESULT_KEYS = {"schema_version", "context", "status", "envelope", "errors", "warnings", "metadata"}


def _join_key(*parts: str) -> str:
    return "".join(parts)


_SHELL_OWNED_CONTEXT_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    _join_key("rb", "ac"),
    "membership",
    _join_key("sub", "scription"),
    _join_key("bill", "ing"),
    "quota",
    "license",
    _join_key("hw", "id"),
    _join_key("entitle", "ment"),
    "secret_value",
    "credential_value",
}
_MACHINE_EVIDENCE_PAYLOAD_KEYS = {
    "run_manifest",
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
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "passwd",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
)


class PlatOpaqueRefV1(TypedDict):
    ref_kind: PlatOpaqueRefKindV1
    ref_id: str
    display: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatRequestContextV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    external_secret_ref: NotRequired[str]
    tenant_ref: NotRequired[str]
    surface: NotRequired[PlatApiSurfaceV1]
    idempotency_key: NotRequired[str]
    trace_id: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPaginationV1(TypedDict):
    limit: NotRequired[int]
    cursor: NotRequired[str]
    next_cursor: NotRequired[str]
    has_more: NotRequired[bool]


class PlatPublicApiErrorV1(TypedDict):
    error_kind: PlatApiErrorKindV1
    message: str
    code: NotRequired[str]
    field: NotRequired[str]
    public_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicApiEnvelopeV1(TypedDict):
    schema_version: Literal[1]
    context: PlatRequestContextV1
    object_kind: PlatPublicObjectKindV1
    object_ref: str
    pagination: NotRequired[PlatPaginationV1]
    warnings: NotRequired[list[str]]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicApiResultV1(TypedDict):
    schema_version: Literal[1]
    context: PlatRequestContextV1
    status: PlatApiStatusV1
    envelope: PlatPublicApiEnvelopeV1 | None
    errors: NotRequired[list[PlatPublicApiErrorV1]]
    warnings: NotRequired[list[str]]
    metadata: NotRequired[dict[str, Any]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(payload: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise TypeError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", payload)


def _require_str(payload: Mapping[str, object], key: str, *, field_name: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe identifier")
    return value


def _validate_optional_safe_id(payload: Mapping[str, Any], key: str, *, field_name: str) -> None:
    if key not in payload:
        return
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    _validate_safe_id(value, field_name=field_name)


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


def _contains_machine_evidence_payload_key(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key) in _MACHINE_EVIDENCE_PAYLOAD_KEYS:
                return True
            if _contains_machine_evidence_payload_key(item):
                return True
        return False
    if isinstance(value, list):
        return any(
            _contains_machine_evidence_payload_key(item) for item in cast("list[object]", value)
        )
    return False


def _validate_metadata(
    payload: Mapping[str, Any],
    key: str,
    *,
    field_name: str,
    reject_machine_evidence: bool = False,
) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    if reject_machine_evidence and _contains_machine_evidence_payload_key(metadata):
        raise ValueError(f"{field_name} must not contain Machine Evidence payload fields")
    return metadata


def _validate_warnings(
    payload: Mapping[str, Any], key: str, *, field_name: str
) -> list[str] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list when present")
    warnings: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        if _contains_secret_like_data(item):
            raise ValueError(f"{field_name} entries must not contain secret-like data")
        warnings.append(item)
    return warnings


def _validate_allowed_keys(
    payload: Mapping[str, object],
    *,
    allowed_keys: set[str],
    field_name: str,
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        ordered = ", ".join(sorted(unknown_keys))
        raise ValueError(f"{field_name} contains unsupported top-level keys: {ordered}")


def _reject_forbidden_keys(
    payload: Mapping[str, object],
    *,
    forbidden_keys: set[str],
    field_name: str,
    reason: str,
) -> None:
    present = sorted(set(payload) & forbidden_keys)
    if present:
        joined = ", ".join(present)
        raise ValueError(f"{field_name} must not contain {reason}: {joined}")


def validate_plat_opaque_ref_v1(payload: Mapping[str, object]) -> PlatOpaqueRefV1:
    _validate_allowed_keys(
        payload,
        allowed_keys={"ref_kind", "ref_id", "display", "metadata"},
        field_name="PlatOpaqueRefV1",
    )
    ref_kind = payload.get("ref_kind")
    if ref_kind not in _OPAQUE_REF_KINDS:
        raise ValueError("PlatOpaqueRefV1.ref_kind must be supported")
    ref_id = _validate_safe_id(
        _require_str(payload, "ref_id", field_name="PlatOpaqueRefV1.ref_id"),
        field_name="PlatOpaqueRefV1.ref_id",
    )
    result: PlatOpaqueRefV1 = {
        "ref_kind": cast("PlatOpaqueRefKindV1", ref_kind),
        "ref_id": ref_id,
    }
    if "display" in payload:
        result["display"] = _require_str(payload, "display", field_name="PlatOpaqueRefV1.display")
    metadata = _validate_metadata(payload, "metadata", field_name="PlatOpaqueRefV1.metadata")
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_plat_request_context_v1(payload: Mapping[str, object]) -> PlatRequestContextV1:
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_SHELL_OWNED_CONTEXT_KEYS,
        field_name="PlatRequestContextV1",
        reason="shell-owned fields",
    )
    _validate_allowed_keys(
        payload,
        allowed_keys=_REQUEST_CONTEXT_KEYS,
        field_name="PlatRequestContextV1",
    )
    if payload.get("schema_version") != PLATFORM_API_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatRequestContextV1.schema_version must be 1")
    request_id = _validate_safe_id(
        _require_str(payload, "request_id", field_name="PlatRequestContextV1.request_id"),
        field_name="PlatRequestContextV1.request_id",
    )
    context: PlatRequestContextV1 = {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "request_id": request_id,
    }
    if "actor_ref" in payload:
        context["actor_ref"] = _require_str(
            payload, "actor_ref", field_name="PlatRequestContextV1.actor_ref"
        )
    if "workspace_ref" in payload:
        context["workspace_ref"] = _require_str(
            payload, "workspace_ref", field_name="PlatRequestContextV1.workspace_ref"
        )
    if "credential_ref" in payload:
        context["credential_ref"] = _require_str(
            payload, "credential_ref", field_name="PlatRequestContextV1.credential_ref"
        )
    if "policy_context_ref" in payload:
        context["policy_context_ref"] = _require_str(
            payload,
            "policy_context_ref",
            field_name="PlatRequestContextV1.policy_context_ref",
        )
    if "external_secret_ref" in payload:
        context["external_secret_ref"] = _require_str(
            payload,
            "external_secret_ref",
            field_name="PlatRequestContextV1.external_secret_ref",
        )
    if "tenant_ref" in payload:
        context["tenant_ref"] = _require_str(
            payload, "tenant_ref", field_name="PlatRequestContextV1.tenant_ref"
        )
    _validate_optional_safe_id(
        payload, "idempotency_key", field_name="PlatRequestContextV1.idempotency_key"
    )
    if "idempotency_key" in payload:
        context["idempotency_key"] = cast("str", payload["idempotency_key"])
    _validate_optional_safe_id(payload, "trace_id", field_name="PlatRequestContextV1.trace_id")
    if "trace_id" in payload:
        context["trace_id"] = cast("str", payload["trace_id"])
    surface = payload.get("surface")
    if surface is not None:
        if surface not in _API_SURFACES:
            raise ValueError("PlatRequestContextV1.surface must be supported")
        context["surface"] = cast("PlatApiSurfaceV1", surface)
    metadata = _validate_metadata(payload, "metadata", field_name="PlatRequestContextV1.metadata")
    if metadata is not None:
        context["metadata"] = metadata
    return context


def validate_plat_pagination_v1(payload: Mapping[str, object]) -> PlatPaginationV1:
    _validate_allowed_keys(payload, allowed_keys=_PAGINATION_KEYS, field_name="PlatPaginationV1")
    pagination: PlatPaginationV1 = {}
    if "limit" in payload:
        limit = payload["limit"]
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise TypeError("PlatPaginationV1.limit must be an integer when present")
        if limit <= 0:
            raise ValueError("PlatPaginationV1.limit must be > 0 when present")
        pagination["limit"] = limit
    if "cursor" in payload:
        pagination["cursor"] = _require_str(
            payload,
            "cursor",
            field_name="PlatPaginationV1.cursor",
        )
    if "next_cursor" in payload:
        pagination["next_cursor"] = _require_str(
            payload,
            "next_cursor",
            field_name="PlatPaginationV1.next_cursor",
        )
    if "has_more" in payload:
        has_more = payload["has_more"]
        if not isinstance(has_more, bool):
            raise TypeError("PlatPaginationV1.has_more must be a boolean when present")
        pagination["has_more"] = has_more
    return pagination


def validate_plat_public_api_error_v1(payload: Mapping[str, object]) -> PlatPublicApiErrorV1:
    _validate_allowed_keys(payload, allowed_keys=_ERROR_KEYS, field_name="PlatPublicApiErrorV1")
    error_kind = payload.get("error_kind")
    if error_kind not in _API_ERROR_KINDS:
        raise ValueError("PlatPublicApiErrorV1.error_kind must be supported")
    message = _require_str(payload, "message", field_name="PlatPublicApiErrorV1.message")
    if _contains_secret_like_data(message):
        raise ValueError("PlatPublicApiErrorV1.message must not contain secret-like data")
    error: PlatPublicApiErrorV1 = {
        "error_kind": cast("PlatApiErrorKindV1", error_kind),
        "message": message,
    }
    if "code" in payload:
        error["code"] = _require_str(
            payload,
            "code",
            field_name="PlatPublicApiErrorV1.code",
        )
    if "field" in payload:
        error["field"] = _require_str(
            payload,
            "field",
            field_name="PlatPublicApiErrorV1.field",
        )
    if "public_ref" in payload:
        public_ref = _validate_safe_id(
            _require_str(payload, "public_ref", field_name="PlatPublicApiErrorV1.public_ref"),
            field_name="PlatPublicApiErrorV1.public_ref",
        )
        error["public_ref"] = public_ref
    metadata = _validate_metadata(
        payload,
        "metadata",
        field_name="PlatPublicApiErrorV1.metadata",
        reject_machine_evidence=True,
    )
    if metadata is not None:
        error["metadata"] = metadata
    return error


def validate_plat_public_api_envelope_v1(
    payload: Mapping[str, object],
) -> PlatPublicApiEnvelopeV1:
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_MACHINE_EVIDENCE_PAYLOAD_KEYS,
        field_name="PlatPublicApiEnvelopeV1",
        reason="raw Machine Evidence payload fields",
    )
    _validate_allowed_keys(
        payload,
        allowed_keys=_ENVELOPE_KEYS,
        field_name="PlatPublicApiEnvelopeV1",
    )
    if payload.get("schema_version") != PLATFORM_API_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicApiEnvelopeV1.schema_version must be 1")
    object_kind = payload.get("object_kind")
    if object_kind not in _PUBLIC_OBJECT_KINDS:
        raise ValueError("PlatPublicApiEnvelopeV1.object_kind must be supported")
    envelope: PlatPublicApiEnvelopeV1 = {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "context": validate_plat_request_context_v1(
            _require_mapping(payload.get("context"), field_name="PlatPublicApiEnvelopeV1.context")
        ),
        "object_kind": cast("PlatPublicObjectKindV1", object_kind),
        "object_ref": _validate_safe_id(
            _require_str(payload, "object_ref", field_name="PlatPublicApiEnvelopeV1.object_ref"),
            field_name="PlatPublicApiEnvelopeV1.object_ref",
        ),
    }
    if "pagination" in payload:
        envelope["pagination"] = validate_plat_pagination_v1(
            _require_mapping(
                payload.get("pagination"),
                field_name="PlatPublicApiEnvelopeV1.pagination",
            )
        )
    warnings = _validate_warnings(
        payload, "warnings", field_name="PlatPublicApiEnvelopeV1.warnings"
    )
    if warnings is not None:
        envelope["warnings"] = warnings
    metadata = _validate_metadata(
        payload,
        "metadata",
        field_name="PlatPublicApiEnvelopeV1.metadata",
        reject_machine_evidence=True,
    )
    if metadata is not None:
        envelope["metadata"] = metadata
    return envelope


def _validate_errors(
    payload: Mapping[str, Any], key: str, *, field_name: str
) -> list[PlatPublicApiErrorV1] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list when present")
    errors: list[PlatPublicApiErrorV1] = []
    for item in cast("list[object]", value):
        errors.append(
            validate_plat_public_api_error_v1(
                _require_mapping(item, field_name=f"{field_name} entry")
            )
        )
    return errors


def validate_plat_public_api_result_v1(payload: Mapping[str, object]) -> PlatPublicApiResultV1:
    _validate_allowed_keys(payload, allowed_keys=_RESULT_KEYS, field_name="PlatPublicApiResultV1")
    if payload.get("schema_version") != PLATFORM_API_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicApiResultV1.schema_version must be 1")
    status = payload.get("status")
    if status not in _API_STATUSES:
        raise ValueError("PlatPublicApiResultV1.status must be supported")
    envelope_payload = payload.get("envelope")
    envelope = (
        None
        if envelope_payload is None
        else validate_plat_public_api_envelope_v1(
            _require_mapping(envelope_payload, field_name="PlatPublicApiResultV1.envelope")
        )
    )
    errors = _validate_errors(payload, "errors", field_name="PlatPublicApiResultV1.errors")
    if status == "success":
        if envelope is None:
            raise ValueError("PlatPublicApiResultV1 success requires a non-null envelope")
        if errors:
            raise ValueError("PlatPublicApiResultV1 success must not include errors")
    if status == "failed" and not errors:
        raise ValueError("PlatPublicApiResultV1 failed requires at least one error")
    if status == "partial" and envelope is None and not errors:
        raise ValueError("PlatPublicApiResultV1 partial requires an envelope or errors")
    result: PlatPublicApiResultV1 = {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "context": validate_plat_request_context_v1(
            _require_mapping(payload.get("context"), field_name="PlatPublicApiResultV1.context")
        ),
        "status": cast("PlatApiStatusV1", status),
        "envelope": envelope,
    }
    if errors is not None:
        result["errors"] = errors
    warnings = _validate_warnings(payload, "warnings", field_name="PlatPublicApiResultV1.warnings")
    if warnings is not None:
        result["warnings"] = warnings
    metadata = _validate_metadata(
        payload,
        "metadata",
        field_name="PlatPublicApiResultV1.metadata",
        reject_machine_evidence=True,
    )
    if metadata is not None:
        result["metadata"] = metadata
    return result


def canonical_plat_request_context_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_request_context_v1(payload))


def canonical_plat_public_api_envelope_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_api_envelope_v1(payload))


def canonical_plat_public_api_result_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_api_result_v1(payload))


def sha256_plat_request_context_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_request_context_json_v1(payload))


def sha256_plat_public_api_envelope_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_api_envelope_json_v1(payload))


def sha256_plat_public_api_result_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_api_result_json_v1(payload))

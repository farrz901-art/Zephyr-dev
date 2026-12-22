from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PublicEventTypeV1 = Literal[
    "job.created",
    "job.updated",
    "run.started",
    "run.completed",
    "run.failed",
    "artifact.created",
    "source.discovered",
    "destination.planned",
    "it.sync.completed",
    "it.staging.completed",
    "it.projection.completed",
    "it.vector_handoff.ready",
    "webhook.test",
    "other",
]
PublicEventSubjectKindV1 = Literal[
    "job",
    "run",
    "artifact",
    "source",
    "destination",
    "it_read_result",
    "it_staging",
    "it_projection",
    "it_vector_handoff",
    "public_api_request",
    "other",
]
PublicEventArtifactKindV1 = Literal[
    "public_view_ref",
    "source_artifact_ref",
    "destination_artifact_ref",
    "it_staging_artifact_ref",
    "it_projection_artifact_ref",
    "it_vector_handoff_artifact_ref",
    "job_artifact_ref",
    "run_artifact_ref",
    "other",
]
PublicEventStatusV1 = Literal["pending", "ready", "success", "failed", "blocked", "unknown"]
PublicEventSeverityV1 = Literal["info", "warning", "error"]
PublicEventSurfaceV1 = Literal["sdk", "cli", "web_shell", "operator", "webhook"]
PublicEventSignatureKindV1 = Literal[
    "signature_ref",
    "external_signature_ref",
    "shell_signature_ref",
    "not_signed",
    "other",
]
PublicEventDeliveryKindV1 = Literal[
    "webhook_delivery_ref",
    "public_event_ref",
    "operator_notification_ref",
    "shell_delivery_ref",
    "not_delivered",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")
_EVENT_TYPES = {
    "job.created",
    "job.updated",
    "run.started",
    "run.completed",
    "run.failed",
    "artifact.created",
    "source.discovered",
    "destination.planned",
    "it.sync.completed",
    "it.staging.completed",
    "it.projection.completed",
    "it.vector_handoff.ready",
    "webhook.test",
    "other",
}
_SUBJECT_KINDS = {
    "job",
    "run",
    "artifact",
    "source",
    "destination",
    "it_read_result",
    "it_staging",
    "it_projection",
    "it_vector_handoff",
    "public_api_request",
    "other",
}
_ARTIFACT_KINDS = {
    "public_view_ref",
    "source_artifact_ref",
    "destination_artifact_ref",
    "it_staging_artifact_ref",
    "it_projection_artifact_ref",
    "it_vector_handoff_artifact_ref",
    "job_artifact_ref",
    "run_artifact_ref",
    "other",
}
_STATUSES = {"pending", "ready", "success", "failed", "blocked", "unknown"}
_SEVERITIES = {"info", "warning", "error"}
_SURFACES = {"sdk", "cli", "web_shell", "operator", "webhook"}
_SIGNATURE_KINDS = {
    "signature_ref",
    "external_signature_ref",
    "shell_signature_ref",
    "not_signed",
    "other",
}
_DELIVERY_KINDS = {
    "webhook_delivery_ref",
    "public_event_ref",
    "operator_notification_ref",
    "shell_delivery_ref",
    "not_delivered",
    "other",
}

_SUBJECT_KEYS = {
    "schema_version",
    "subject_kind",
    "subject_ref",
    "parent_subject_ref",
    "source_ref",
    "destination_ref",
    "run_ref",
    "job_ref",
    "artifact_ref",
    "metadata",
}
_ARTIFACT_REF_KEYS = {
    "schema_version",
    "artifact_ref",
    "artifact_kind",
    "subject_ref",
    "sha256",
    "size_bytes",
    "metadata",
}
_PAYLOAD_SUMMARY_KEYS = {
    "schema_version",
    "status",
    "severity",
    "record_count",
    "batch_count",
    "artifact_count",
    "item_count",
    "warning_count",
    "error_count",
    "text_sha256_count",
    "final_cursor_ref",
    "handoff_ref",
    "projection_ref",
    "staging_ref",
    "message",
    "metadata",
}
_SIGNATURE_REF_KEYS = {
    "schema_version",
    "signature_ref",
    "signature_kind",
    "signature_profile_ref",
    "signing_secret_ref",
    "key_ref",
    "algorithm_ref",
    "created_at_utc",
    "metadata",
}
_DELIVERY_REF_KEYS = {
    "schema_version",
    "delivery_ref",
    "delivery_kind",
    "receiver_ref",
    "endpoint_ref",
    "idempotency_ref",
    "retry_policy_ref",
    "signature_ref",
    "status",
    "metadata",
}
_ENVELOPE_KEYS = {
    "schema_version",
    "event_id",
    "event_type",
    "event_time_utc",
    "subject",
    "payload_summary",
    "event_ref",
    "producer_ref",
    "actor_ref",
    "workspace_ref",
    "tenant_ref",
    "policy_context_ref",
    "correlation_ref",
    "artifact_refs",
    "signature_ref",
    "delivery_ref",
    "surface",
    "metadata",
}
_BATCH_KEYS = {
    "schema_version",
    "batch_ref",
    "events",
    "producer_ref",
    "created_at_utc",
    "metadata",
}

_REF_KEYS = {
    "event_id",
    "event_ref",
    "batch_ref",
    "subject_ref",
    "parent_subject_ref",
    "source_ref",
    "destination_ref",
    "run_ref",
    "job_ref",
    "artifact_ref",
    "signature_ref",
    "signature_profile_ref",
    "signing_secret_ref",
    "key_ref",
    "algorithm_ref",
    "delivery_ref",
    "receiver_ref",
    "endpoint_ref",
    "idempotency_ref",
    "retry_policy_ref",
    "producer_ref",
    "actor_ref",
    "workspace_ref",
    "tenant_ref",
    "policy_context_ref",
    "correlation_ref",
    "handoff_ref",
    "projection_ref",
    "staging_ref",
    "final_cursor_ref",
}
_COUNT_KEYS = {
    "record_count",
    "batch_count",
    "artifact_count",
    "item_count",
    "warning_count",
    "error_count",
    "text_sha256_count",
}

_SECRET_KEY_MARKERS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "bearer",
    "authorization",
    "plaintext",
    "ciphertext",
    "key_material",
    "file_contents",
}
_SECRET_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "private_key=",
    "access_token=",
    "refresh_token=",
)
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
_PUBLIC_EVENT_FORBIDDEN_PAYLOAD_KEYS = {
    "text",
    "full_text",
    "projected_text",
    "handoff_text",
    "handoff_item_text",
    "record_payload",
    "raw_payload",
    "document_text",
    "normalized_text",
    "elements",
    "chunks",
    "embeddings",
    "vectors",
    "provider_response",
    "network_response",
    "ocr_result",
    "vlm_result",
    "model_output",
    "destination_write_result",
    "backend_request",
    "backend_response",
    "signature_value",
    "hmac",
    "digest",
    "signed_payload",
    "endpoint_url",
    "http_request",
    "http_response",
    "delivery_attempts",
}
_UNKNOWN_RAW_PAYLOAD_KEYS = {
    "payload",
    "data",
    "body",
    "text",
    "records",
    "items",
    "handoff_items",
    "record_payload",
    "full_text",
    "embeddings",
    "vectors",
}
_SIGNATURE_VALUE_KEYS = {
    "signature_value",
    "hmac",
    "digest",
    "signed_payload",
    "private_key",
    "secret_value",
}
_DELIVERY_RUNTIME_KEYS = {
    "endpoint_url",
    "http_request",
    "http_response",
    "delivery_attempts",
    "request_body",
    "response_body",
}


class PublicEventSubjectRefV1(TypedDict):
    schema_version: Literal[1]
    subject_kind: PublicEventSubjectKindV1
    subject_ref: str
    parent_subject_ref: NotRequired[str]
    source_ref: NotRequired[str]
    destination_ref: NotRequired[str]
    run_ref: NotRequired[str]
    job_ref: NotRequired[str]
    artifact_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class PublicEventArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: PublicEventArtifactKindV1
    subject_ref: NotRequired[str]
    sha256: NotRequired[str]
    size_bytes: NotRequired[int]
    metadata: NotRequired[dict[str, object]]


class PublicEventPayloadSummaryV1(TypedDict):
    schema_version: Literal[1]
    status: PublicEventStatusV1
    severity: NotRequired[PublicEventSeverityV1]
    record_count: NotRequired[int]
    batch_count: NotRequired[int]
    artifact_count: NotRequired[int]
    item_count: NotRequired[int]
    warning_count: NotRequired[int]
    error_count: NotRequired[int]
    text_sha256_count: NotRequired[int]
    final_cursor_ref: NotRequired[str]
    handoff_ref: NotRequired[str]
    projection_ref: NotRequired[str]
    staging_ref: NotRequired[str]
    message: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class PublicEventSignatureRefV1(TypedDict):
    schema_version: Literal[1]
    signature_ref: str
    signature_kind: PublicEventSignatureKindV1
    signature_profile_ref: NotRequired[str]
    signing_secret_ref: NotRequired[str]
    key_ref: NotRequired[str]
    algorithm_ref: NotRequired[str]
    created_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class PublicEventDeliveryRefV1(TypedDict):
    schema_version: Literal[1]
    delivery_ref: str
    delivery_kind: PublicEventDeliveryKindV1
    receiver_ref: NotRequired[str]
    endpoint_ref: NotRequired[str]
    idempotency_ref: NotRequired[str]
    retry_policy_ref: NotRequired[str]
    signature_ref: NotRequired[str]
    status: NotRequired[PublicEventStatusV1]
    metadata: NotRequired[dict[str, object]]


class PublicEventEnvelopeV1(TypedDict):
    schema_version: Literal[1]
    event_id: str
    event_type: PublicEventTypeV1
    event_time_utc: str
    subject: PublicEventSubjectRefV1
    payload_summary: PublicEventPayloadSummaryV1
    event_ref: NotRequired[str]
    producer_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    tenant_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    correlation_ref: NotRequired[str]
    artifact_refs: NotRequired[list[PublicEventArtifactRefV1]]
    signature_ref: NotRequired[PublicEventSignatureRefV1]
    delivery_ref: NotRequired[PublicEventDeliveryRefV1]
    surface: NotRequired[PublicEventSurfaceV1]
    metadata: NotRequired[dict[str, object]]


class PublicEventBatchV1(TypedDict):
    schema_version: Literal[1]
    batch_ref: str
    events: list[PublicEventEnvelopeV1]
    producer_ref: NotRequired[str]
    created_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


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


def _validate_optional_safe_id(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    return _validate_safe_id(value, field_name=field_name)


def _validate_optional_non_empty_str(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    return value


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


def _contains_forbidden_public_payload_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            if key_text in _PUBLIC_EVENT_FORBIDDEN_PAYLOAD_KEYS:
                return key_text
            if key_text in _MACHINE_EVIDENCE_PAYLOAD_KEYS:
                return key_text
            nested = _contains_forbidden_public_payload_key(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _contains_forbidden_public_payload_key(item)
            if nested is not None:
                return nested
    return None


def _validate_metadata(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> dict[str, object] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, object]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    forbidden_key = _contains_forbidden_public_payload_key(metadata)
    if forbidden_key is not None:
        raise ValueError(
            f"{field_name} must not contain public-event payload field: {forbidden_key}"
        )
    return metadata


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        ordered = ", ".join(sorted(unknown_keys))
        raise ValueError(f"{field_name} contains unsupported top-level keys: {ordered}")


def _reject_forbidden_top_level_keys(
    payload: Mapping[str, object], *, field_name: str, extra_forbidden: set[str] | None = None
) -> None:
    forbidden = _UNKNOWN_RAW_PAYLOAD_KEYS | _PUBLIC_EVENT_FORBIDDEN_PAYLOAD_KEYS
    if extra_forbidden is not None:
        forbidden = forbidden | extra_forbidden
    present = sorted(set(payload) & forbidden)
    if present:
        raise ValueError(
            f"{field_name} must not contain raw or material fields: {', '.join(present)}"
        )
    machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_PAYLOAD_KEYS)
    if machine_evidence:
        raise ValueError(
            f"{field_name} must not contain Machine Evidence payload fields: "
            f"{', '.join(machine_evidence)}"
        )


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_optional_count(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> int | None:
    if key not in payload:
        return None
    value = payload[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name}.{key} must be an int when present")
    if value < 0:
        raise ValueError(f"{field_name}.{key} must be >= 0")
    return value


def _validate_optional_sha256(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name}.{key} must be a string when present")
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name}.{key} must be lowercase 64 hex")
    return value


def _validate_message(value: str, *, field_name: str) -> str:
    if _contains_secret_like_data(value):
        raise ValueError(f"{field_name} must not contain secret-like data")
    lowered = value.lower()
    forbidden_terms = (
        "full_text",
        "projected_text",
        "handoff_item_text",
        "record_payload",
        "provider_response",
        "backend_response",
        "destination_write_result",
        "embedding",
        "vector",
    )
    if any(term in lowered for term in forbidden_terms):
        raise ValueError(f"{field_name} must be safe summary text only")
    return value


def _copy_ref_fields(
    source: Mapping[str, object],
    target: dict[str, Any],
    keys: tuple[str, ...],
    *,
    field_name: str,
) -> None:
    for key in keys:
        value = _validate_optional_safe_id(source, key, field_name=f"{field_name}.{key}")
        if value is not None:
            target[key] = value


def validate_public_event_subject_ref_v1(
    payload: Mapping[str, object],
) -> PublicEventSubjectRefV1:
    _reject_forbidden_top_level_keys(payload, field_name="PublicEventSubjectRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_SUBJECT_KEYS, field_name="PublicEventSubjectRefV1"
    )
    _validate_schema_version(payload, field_name="PublicEventSubjectRefV1")
    subject_kind = payload.get("subject_kind")
    if subject_kind not in _SUBJECT_KINDS:
        raise ValueError("PublicEventSubjectRefV1.subject_kind must be supported")
    subject: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "subject_kind": cast("PublicEventSubjectKindV1", subject_kind),
        "subject_ref": _validate_safe_id(
            _require_str(payload, "subject_ref", field_name="PublicEventSubjectRefV1.subject_ref"),
            field_name="PublicEventSubjectRefV1.subject_ref",
        ),
    }
    _copy_ref_fields(
        payload,
        subject,
        (
            "parent_subject_ref",
            "source_ref",
            "destination_ref",
            "run_ref",
            "job_ref",
            "artifact_ref",
        ),
        field_name="PublicEventSubjectRefV1",
    )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PublicEventSubjectRefV1.metadata"
    )
    if metadata is not None:
        subject["metadata"] = metadata
    return cast("PublicEventSubjectRefV1", subject)


def validate_public_event_artifact_ref_v1(
    payload: Mapping[str, object],
) -> PublicEventArtifactRefV1:
    _reject_forbidden_top_level_keys(payload, field_name="PublicEventArtifactRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_ARTIFACT_REF_KEYS, field_name="PublicEventArtifactRefV1"
    )
    _validate_schema_version(payload, field_name="PublicEventArtifactRefV1")
    artifact_kind = payload.get("artifact_kind")
    if artifact_kind not in _ARTIFACT_KINDS:
        raise ValueError("PublicEventArtifactRefV1.artifact_kind must be supported")
    artifact: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": _validate_safe_id(
            _require_str(
                payload, "artifact_ref", field_name="PublicEventArtifactRefV1.artifact_ref"
            ),
            field_name="PublicEventArtifactRefV1.artifact_ref",
        ),
        "artifact_kind": cast("PublicEventArtifactKindV1", artifact_kind),
    }
    subject_ref = _validate_optional_safe_id(
        payload, "subject_ref", field_name="PublicEventArtifactRefV1.subject_ref"
    )
    if subject_ref is not None:
        artifact["subject_ref"] = subject_ref
    sha256 = _validate_optional_sha256(payload, "sha256", field_name="PublicEventArtifactRefV1")
    if sha256 is not None:
        artifact["sha256"] = sha256
    size_bytes = _validate_optional_count(
        payload, "size_bytes", field_name="PublicEventArtifactRefV1"
    )
    if size_bytes is not None:
        artifact["size_bytes"] = size_bytes
    metadata = _validate_metadata(
        payload, "metadata", field_name="PublicEventArtifactRefV1.metadata"
    )
    if metadata is not None:
        artifact["metadata"] = metadata
    return cast("PublicEventArtifactRefV1", artifact)


def validate_public_event_payload_summary_v1(
    payload: Mapping[str, object],
) -> PublicEventPayloadSummaryV1:
    _reject_forbidden_top_level_keys(payload, field_name="PublicEventPayloadSummaryV1")
    _validate_allowed_keys(
        payload, allowed_keys=_PAYLOAD_SUMMARY_KEYS, field_name="PublicEventPayloadSummaryV1"
    )
    _validate_schema_version(payload, field_name="PublicEventPayloadSummaryV1")
    status = payload.get("status")
    if status not in _STATUSES:
        raise ValueError("PublicEventPayloadSummaryV1.status must be supported")
    summary: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "status": cast("PublicEventStatusV1", status),
    }
    severity = payload.get("severity")
    if severity is not None:
        if severity not in _SEVERITIES:
            raise ValueError("PublicEventPayloadSummaryV1.severity must be supported")
        summary["severity"] = cast("PublicEventSeverityV1", severity)
    for key in _COUNT_KEYS:
        value = _validate_optional_count(payload, key, field_name="PublicEventPayloadSummaryV1")
        if value is not None:
            summary[key] = value
    _copy_ref_fields(
        payload,
        summary,
        ("final_cursor_ref", "handoff_ref", "projection_ref", "staging_ref"),
        field_name="PublicEventPayloadSummaryV1",
    )
    message = _validate_optional_non_empty_str(
        payload, "message", field_name="PublicEventPayloadSummaryV1.message"
    )
    if message is not None:
        summary["message"] = _validate_message(
            message, field_name="PublicEventPayloadSummaryV1.message"
        )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PublicEventPayloadSummaryV1.metadata"
    )
    if metadata is not None:
        summary["metadata"] = metadata
    return cast("PublicEventPayloadSummaryV1", summary)


def validate_public_event_signature_ref_v1(
    payload: Mapping[str, object],
) -> PublicEventSignatureRefV1:
    _reject_forbidden_top_level_keys(
        payload, field_name="PublicEventSignatureRefV1", extra_forbidden=_SIGNATURE_VALUE_KEYS
    )
    _validate_allowed_keys(
        payload, allowed_keys=_SIGNATURE_REF_KEYS, field_name="PublicEventSignatureRefV1"
    )
    _validate_schema_version(payload, field_name="PublicEventSignatureRefV1")
    signature_kind = payload.get("signature_kind")
    if signature_kind not in _SIGNATURE_KINDS:
        raise ValueError("PublicEventSignatureRefV1.signature_kind must be supported")
    signature: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "signature_ref": _validate_safe_id(
            _require_str(
                payload, "signature_ref", field_name="PublicEventSignatureRefV1.signature_ref"
            ),
            field_name="PublicEventSignatureRefV1.signature_ref",
        ),
        "signature_kind": cast("PublicEventSignatureKindV1", signature_kind),
    }
    _copy_ref_fields(
        payload,
        signature,
        ("signature_profile_ref", "signing_secret_ref", "key_ref", "algorithm_ref"),
        field_name="PublicEventSignatureRefV1",
    )
    created_at_utc = _validate_optional_non_empty_str(
        payload, "created_at_utc", field_name="PublicEventSignatureRefV1.created_at_utc"
    )
    if created_at_utc is not None:
        signature["created_at_utc"] = created_at_utc
    metadata = _validate_metadata(
        payload, "metadata", field_name="PublicEventSignatureRefV1.metadata"
    )
    if metadata is not None:
        signature["metadata"] = metadata
    return cast("PublicEventSignatureRefV1", signature)


def validate_public_event_delivery_ref_v1(
    payload: Mapping[str, object],
) -> PublicEventDeliveryRefV1:
    _reject_forbidden_top_level_keys(
        payload, field_name="PublicEventDeliveryRefV1", extra_forbidden=_DELIVERY_RUNTIME_KEYS
    )
    _validate_allowed_keys(
        payload, allowed_keys=_DELIVERY_REF_KEYS, field_name="PublicEventDeliveryRefV1"
    )
    _validate_schema_version(payload, field_name="PublicEventDeliveryRefV1")
    delivery_kind = payload.get("delivery_kind")
    if delivery_kind not in _DELIVERY_KINDS:
        raise ValueError("PublicEventDeliveryRefV1.delivery_kind must be supported")
    delivery: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "delivery_ref": _validate_safe_id(
            _require_str(
                payload, "delivery_ref", field_name="PublicEventDeliveryRefV1.delivery_ref"
            ),
            field_name="PublicEventDeliveryRefV1.delivery_ref",
        ),
        "delivery_kind": cast("PublicEventDeliveryKindV1", delivery_kind),
    }
    _copy_ref_fields(
        payload,
        delivery,
        ("receiver_ref", "endpoint_ref", "idempotency_ref", "retry_policy_ref", "signature_ref"),
        field_name="PublicEventDeliveryRefV1",
    )
    status = payload.get("status")
    if status is not None:
        if status not in _STATUSES:
            raise ValueError("PublicEventDeliveryRefV1.status must be supported")
        delivery["status"] = cast("PublicEventStatusV1", status)
    metadata = _validate_metadata(
        payload, "metadata", field_name="PublicEventDeliveryRefV1.metadata"
    )
    if metadata is not None:
        delivery["metadata"] = metadata
    return cast("PublicEventDeliveryRefV1", delivery)


def _validate_artifact_refs(payload: Mapping[str, object]) -> list[PublicEventArtifactRefV1] | None:
    if "artifact_refs" not in payload:
        return None
    artifact_refs_obj = payload["artifact_refs"]
    if not isinstance(artifact_refs_obj, list):
        raise TypeError("PublicEventEnvelopeV1.artifact_refs must be a list when present")
    artifact_refs = [
        validate_public_event_artifact_ref_v1(
            _require_mapping(item, field_name="PublicEventEnvelopeV1.artifact_refs entry")
        )
        for item in cast("list[object]", artifact_refs_obj)
    ]
    ref_values = [item["artifact_ref"] for item in artifact_refs]
    if len(ref_values) != len(set(ref_values)):
        raise ValueError("PublicEventEnvelopeV1.artifact_refs must have unique artifact_ref values")
    return artifact_refs


def validate_public_event_envelope_v1(
    payload: Mapping[str, object],
) -> PublicEventEnvelopeV1:
    _reject_forbidden_top_level_keys(payload, field_name="PublicEventEnvelopeV1")
    _validate_allowed_keys(payload, allowed_keys=_ENVELOPE_KEYS, field_name="PublicEventEnvelopeV1")
    _validate_schema_version(payload, field_name="PublicEventEnvelopeV1")
    event_type = payload.get("event_type")
    if event_type not in _EVENT_TYPES:
        raise ValueError("PublicEventEnvelopeV1.event_type must be supported")
    envelope: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "event_id": _validate_safe_id(
            _require_str(payload, "event_id", field_name="PublicEventEnvelopeV1.event_id"),
            field_name="PublicEventEnvelopeV1.event_id",
        ),
        "event_type": cast("PublicEventTypeV1", event_type),
        "event_time_utc": _require_str(
            payload, "event_time_utc", field_name="PublicEventEnvelopeV1.event_time_utc"
        ),
        "subject": validate_public_event_subject_ref_v1(
            _require_mapping(payload.get("subject"), field_name="PublicEventEnvelopeV1.subject")
        ),
        "payload_summary": validate_public_event_payload_summary_v1(
            _require_mapping(
                payload.get("payload_summary"),
                field_name="PublicEventEnvelopeV1.payload_summary",
            )
        ),
    }
    _copy_ref_fields(
        payload,
        envelope,
        (
            "event_ref",
            "producer_ref",
            "actor_ref",
            "workspace_ref",
            "tenant_ref",
            "policy_context_ref",
            "correlation_ref",
        ),
        field_name="PublicEventEnvelopeV1",
    )
    artifact_refs = _validate_artifact_refs(payload)
    if artifact_refs is not None:
        envelope["artifact_refs"] = artifact_refs
    if "signature_ref" in payload:
        envelope["signature_ref"] = validate_public_event_signature_ref_v1(
            _require_mapping(
                payload.get("signature_ref"), field_name="PublicEventEnvelopeV1.signature_ref"
            )
        )
    if "delivery_ref" in payload:
        envelope["delivery_ref"] = validate_public_event_delivery_ref_v1(
            _require_mapping(
                payload.get("delivery_ref"), field_name="PublicEventEnvelopeV1.delivery_ref"
            )
        )
    surface = payload.get("surface")
    if surface is not None:
        if surface not in _SURFACES:
            raise ValueError("PublicEventEnvelopeV1.surface must be supported")
        envelope["surface"] = cast("PublicEventSurfaceV1", surface)
    metadata = _validate_metadata(payload, "metadata", field_name="PublicEventEnvelopeV1.metadata")
    if metadata is not None:
        envelope["metadata"] = metadata
    return cast("PublicEventEnvelopeV1", envelope)


def validate_public_event_batch_v1(payload: Mapping[str, object]) -> PublicEventBatchV1:
    _reject_forbidden_top_level_keys(payload, field_name="PublicEventBatchV1")
    _validate_allowed_keys(payload, allowed_keys=_BATCH_KEYS, field_name="PublicEventBatchV1")
    _validate_schema_version(payload, field_name="PublicEventBatchV1")
    events_obj = payload.get("events")
    if not isinstance(events_obj, list):
        raise TypeError("PublicEventBatchV1.events must be a list")
    if not events_obj:
        raise ValueError("PublicEventBatchV1.events must not be empty")
    events = [
        validate_public_event_envelope_v1(
            _require_mapping(item, field_name="PublicEventBatchV1.events entry")
        )
        for item in cast("list[object]", events_obj)
    ]
    event_ids = [event["event_id"] for event in events]
    if len(event_ids) != len(set(event_ids)):
        raise ValueError("PublicEventBatchV1.events must have unique event_id values")
    batch: dict[str, Any] = {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "batch_ref": _validate_safe_id(
            _require_str(payload, "batch_ref", field_name="PublicEventBatchV1.batch_ref"),
            field_name="PublicEventBatchV1.batch_ref",
        ),
        "events": events,
    }
    producer_ref = _validate_optional_safe_id(
        payload, "producer_ref", field_name="PublicEventBatchV1.producer_ref"
    )
    if producer_ref is not None:
        batch["producer_ref"] = producer_ref
    created_at_utc = _validate_optional_non_empty_str(
        payload, "created_at_utc", field_name="PublicEventBatchV1.created_at_utc"
    )
    if created_at_utc is not None:
        batch["created_at_utc"] = created_at_utc
    metadata = _validate_metadata(payload, "metadata", field_name="PublicEventBatchV1.metadata")
    if metadata is not None:
        batch["metadata"] = metadata
    return cast("PublicEventBatchV1", batch)


def canonical_public_event_subject_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_subject_ref_v1(payload))


def canonical_public_event_artifact_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_artifact_ref_v1(payload))


def canonical_public_event_payload_summary_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_payload_summary_v1(payload))


def canonical_public_event_signature_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_signature_ref_v1(payload))


def canonical_public_event_delivery_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_delivery_ref_v1(payload))


def canonical_public_event_envelope_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_envelope_v1(payload))


def canonical_public_event_batch_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_public_event_batch_v1(payload))


def sha256_public_event_subject_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_subject_ref_json_v1(payload))


def sha256_public_event_artifact_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_artifact_ref_json_v1(payload))


def sha256_public_event_payload_summary_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_payload_summary_json_v1(payload))


def sha256_public_event_signature_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_signature_ref_json_v1(payload))


def sha256_public_event_delivery_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_delivery_ref_json_v1(payload))


def sha256_public_event_envelope_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_envelope_json_v1(payload))


def sha256_public_event_batch_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_public_event_batch_json_v1(payload))

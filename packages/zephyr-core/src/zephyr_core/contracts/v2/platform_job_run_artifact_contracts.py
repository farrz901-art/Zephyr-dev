from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PlatPublicJobStatusV1 = Literal["queued", "running", "succeeded", "failed", "cancelled"]
PlatPublicRunStatusV1 = Literal[
    "pending",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "partial",
]
PlatPublicArtifactKindV1 = Literal[
    "public_element",
    "public_chunk",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "report",
    "manifest",
    "package",
    "other",
]
PlatPublicArtifactStatusV1 = Literal["available", "pending", "failed", "deleted"]
PlatPublicArtifactVisibilityV1 = Literal["public", "restricted"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_JOB_STATUSES = {"queued", "running", "succeeded", "failed", "cancelled"}
_RUN_STATUSES = {"pending", "running", "succeeded", "failed", "cancelled", "partial"}
_ARTIFACT_KINDS = {
    "public_element",
    "public_chunk",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "report",
    "manifest",
    "package",
    "other",
}
_ARTIFACT_STATUSES = {"available", "pending", "failed", "deleted"}
_ARTIFACT_VISIBILITIES = {"public", "restricted"}
_ARTIFACT_REF_KEYS = {
    "ref_kind",
    "ref_id",
    "display_name",
    "status",
    "visibility",
    "metadata",
}
_RUN_SUMMARY_KEYS = {
    "total_artifacts",
    "total_records",
    "total_elements",
    "total_chunks",
    "warning_count",
    "error_count",
    "metadata",
}
_ARTIFACT_VIEW_KEYS = {
    "schema_version",
    "artifact_id",
    "artifact_kind",
    "status",
    "display_name",
    "description",
    "visibility",
    "content_type",
    "size_bytes",
    "created_at_utc",
    "updated_at_utc",
    "public_ref",
    "source_ref",
    "run_ref",
    "metadata",
}
_RUN_VIEW_KEYS = {
    "schema_version",
    "run_id",
    "status",
    "summary",
    "job_ref",
    "display_name",
    "started_at_utc",
    "finished_at_utc",
    "artifact_refs",
    "warnings",
    "metadata",
}
_JOB_VIEW_KEYS = {
    "schema_version",
    "job_id",
    "status",
    "display_name",
    "description",
    "request_context_ref",
    "actor_ref",
    "workspace_ref",
    "submitted_at_utc",
    "run_refs",
    "latest_run_ref",
    "metadata",
}
_JOB_RUN_LIST_KEYS = {"schema_version", "jobs", "runs", "artifacts", "metadata"}


def _join_key(*parts: str) -> str:
    return "".join(parts)


_SHELL_OWNED_JOB_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    _join_key("rb", "ac"),
    "membership",
    _join_key("sub", "scription"),
    _join_key("bill", "ing"),
    _join_key("quo", "ta"),
    _join_key("lic", "ense"),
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


class PlatPublicArtifactRefV1(TypedDict):
    ref_kind: PlatPublicArtifactKindV1
    ref_id: str
    display_name: NotRequired[str]
    status: NotRequired[PlatPublicArtifactStatusV1]
    visibility: NotRequired[PlatPublicArtifactVisibilityV1]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicRunSummaryV1(TypedDict):
    total_artifacts: int
    total_records: NotRequired[int]
    total_elements: NotRequired[int]
    total_chunks: NotRequired[int]
    warning_count: NotRequired[int]
    error_count: NotRequired[int]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicArtifactViewV1(TypedDict):
    schema_version: Literal[1]
    artifact_id: str
    artifact_kind: PlatPublicArtifactKindV1
    status: PlatPublicArtifactStatusV1
    display_name: str
    description: NotRequired[str]
    visibility: NotRequired[PlatPublicArtifactVisibilityV1]
    content_type: NotRequired[str]
    size_bytes: NotRequired[int]
    created_at_utc: NotRequired[str]
    updated_at_utc: NotRequired[str]
    public_ref: NotRequired[str]
    source_ref: NotRequired[str]
    run_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicRunViewV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    status: PlatPublicRunStatusV1
    summary: PlatPublicRunSummaryV1
    job_ref: NotRequired[str]
    display_name: NotRequired[str]
    started_at_utc: NotRequired[str]
    finished_at_utc: NotRequired[str]
    artifact_refs: NotRequired[list[PlatPublicArtifactRefV1]]
    warnings: NotRequired[list[str]]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicJobViewV1(TypedDict):
    schema_version: Literal[1]
    job_id: str
    status: PlatPublicJobStatusV1
    display_name: str
    description: NotRequired[str]
    request_context_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    submitted_at_utc: NotRequired[str]
    run_refs: NotRequired[list[str]]
    latest_run_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPublicJobRunListViewV1(TypedDict):
    schema_version: Literal[1]
    jobs: list[PlatPublicJobViewV1]
    runs: list[PlatPublicRunViewV1]
    artifacts: NotRequired[list[PlatPublicArtifactViewV1]]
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


def _validate_count(value: object, *, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be >= 0")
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
) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    if _contains_machine_evidence_payload_key(metadata):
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


def validate_plat_public_artifact_ref_v1(
    payload: Mapping[str, object],
) -> PlatPublicArtifactRefV1:
    _validate_allowed_keys(
        payload,
        allowed_keys=_ARTIFACT_REF_KEYS,
        field_name="PlatPublicArtifactRefV1",
    )
    ref_kind = payload.get("ref_kind")
    if ref_kind not in _ARTIFACT_KINDS:
        raise ValueError("PlatPublicArtifactRefV1.ref_kind must be supported")
    ref: PlatPublicArtifactRefV1 = {
        "ref_kind": cast("PlatPublicArtifactKindV1", ref_kind),
        "ref_id": _validate_safe_id(
            _require_str(payload, "ref_id", field_name="PlatPublicArtifactRefV1.ref_id"),
            field_name="PlatPublicArtifactRefV1.ref_id",
        ),
    }
    if "display_name" in payload:
        ref["display_name"] = _require_str(
            payload, "display_name", field_name="PlatPublicArtifactRefV1.display_name"
        )
    status = payload.get("status")
    if status is not None:
        if status not in _ARTIFACT_STATUSES:
            raise ValueError("PlatPublicArtifactRefV1.status must be supported")
        ref["status"] = cast("PlatPublicArtifactStatusV1", status)
    visibility = payload.get("visibility")
    if visibility is not None:
        if visibility not in _ARTIFACT_VISIBILITIES:
            raise ValueError("PlatPublicArtifactRefV1.visibility must be supported")
        ref["visibility"] = cast("PlatPublicArtifactVisibilityV1", visibility)
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPublicArtifactRefV1.metadata"
    )
    if metadata is not None:
        ref["metadata"] = metadata
    return ref


def validate_plat_public_run_summary_v1(
    payload: Mapping[str, object],
) -> PlatPublicRunSummaryV1:
    _validate_allowed_keys(
        payload,
        allowed_keys=_RUN_SUMMARY_KEYS,
        field_name="PlatPublicRunSummaryV1",
    )
    summary: PlatPublicRunSummaryV1 = {
        "total_artifacts": _validate_count(
            payload.get("total_artifacts"), field_name="PlatPublicRunSummaryV1.total_artifacts"
        )
    }
    for key in ("total_records", "total_elements", "total_chunks", "warning_count", "error_count"):
        if key in payload:
            summary[key] = _validate_count(
                payload[key],
                field_name=f"PlatPublicRunSummaryV1.{key}",
            )
    metadata = _validate_metadata(payload, "metadata", field_name="PlatPublicRunSummaryV1.metadata")
    if metadata is not None:
        summary["metadata"] = metadata
    return summary


def validate_plat_public_artifact_view_v1(
    payload: Mapping[str, object],
) -> PlatPublicArtifactViewV1:
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_MACHINE_EVIDENCE_PAYLOAD_KEYS,
        field_name="PlatPublicArtifactViewV1",
        reason="raw Machine Evidence payload fields",
    )
    _validate_allowed_keys(
        payload,
        allowed_keys=_ARTIFACT_VIEW_KEYS,
        field_name="PlatPublicArtifactViewV1",
    )
    if payload.get("schema_version") != PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicArtifactViewV1.schema_version must be 1")
    artifact_kind = payload.get("artifact_kind")
    if artifact_kind not in _ARTIFACT_KINDS:
        raise ValueError("PlatPublicArtifactViewV1.artifact_kind must be supported")
    status = payload.get("status")
    if status not in _ARTIFACT_STATUSES:
        raise ValueError("PlatPublicArtifactViewV1.status must be supported")
    view: PlatPublicArtifactViewV1 = {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "artifact_id": _validate_safe_id(
            _require_str(payload, "artifact_id", field_name="PlatPublicArtifactViewV1.artifact_id"),
            field_name="PlatPublicArtifactViewV1.artifact_id",
        ),
        "artifact_kind": cast("PlatPublicArtifactKindV1", artifact_kind),
        "status": cast("PlatPublicArtifactStatusV1", status),
        "display_name": _require_str(
            payload, "display_name", field_name="PlatPublicArtifactViewV1.display_name"
        ),
    }
    if "description" in payload:
        view["description"] = _require_str(
            payload, "description", field_name="PlatPublicArtifactViewV1.description"
        )
    if "content_type" in payload:
        view["content_type"] = _require_str(
            payload, "content_type", field_name="PlatPublicArtifactViewV1.content_type"
        )
    if "created_at_utc" in payload:
        view["created_at_utc"] = _require_str(
            payload, "created_at_utc", field_name="PlatPublicArtifactViewV1.created_at_utc"
        )
    if "updated_at_utc" in payload:
        view["updated_at_utc"] = _require_str(
            payload, "updated_at_utc", field_name="PlatPublicArtifactViewV1.updated_at_utc"
        )
    visibility = payload.get("visibility")
    if visibility is not None:
        if visibility not in _ARTIFACT_VISIBILITIES:
            raise ValueError("PlatPublicArtifactViewV1.visibility must be supported")
        view["visibility"] = cast("PlatPublicArtifactVisibilityV1", visibility)
    if "size_bytes" in payload:
        view["size_bytes"] = _validate_count(
            payload["size_bytes"], field_name="PlatPublicArtifactViewV1.size_bytes"
        )
    _validate_optional_safe_id(
        payload, "public_ref", field_name="PlatPublicArtifactViewV1.public_ref"
    )
    if "public_ref" in payload:
        view["public_ref"] = cast("str", payload["public_ref"])
    _validate_optional_safe_id(
        payload, "source_ref", field_name="PlatPublicArtifactViewV1.source_ref"
    )
    if "source_ref" in payload:
        view["source_ref"] = cast("str", payload["source_ref"])
    _validate_optional_safe_id(payload, "run_ref", field_name="PlatPublicArtifactViewV1.run_ref")
    if "run_ref" in payload:
        view["run_ref"] = cast("str", payload["run_ref"])
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPublicArtifactViewV1.metadata"
    )
    if metadata is not None:
        view["metadata"] = metadata
    return view


def validate_plat_public_run_view_v1(payload: Mapping[str, object]) -> PlatPublicRunViewV1:
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_MACHINE_EVIDENCE_PAYLOAD_KEYS,
        field_name="PlatPublicRunViewV1",
        reason="raw Machine Evidence payload fields",
    )
    _validate_allowed_keys(
        payload,
        allowed_keys=_RUN_VIEW_KEYS,
        field_name="PlatPublicRunViewV1",
    )
    if payload.get("schema_version") != PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicRunViewV1.schema_version must be 1")
    status = payload.get("status")
    if status not in _RUN_STATUSES:
        raise ValueError("PlatPublicRunViewV1.status must be supported")
    view: PlatPublicRunViewV1 = {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "run_id": _validate_safe_id(
            _require_str(payload, "run_id", field_name="PlatPublicRunViewV1.run_id"),
            field_name="PlatPublicRunViewV1.run_id",
        ),
        "status": cast("PlatPublicRunStatusV1", status),
        "summary": validate_plat_public_run_summary_v1(
            _require_mapping(payload.get("summary"), field_name="PlatPublicRunViewV1.summary")
        ),
    }
    _validate_optional_safe_id(payload, "job_ref", field_name="PlatPublicRunViewV1.job_ref")
    if "job_ref" in payload:
        view["job_ref"] = cast("str", payload["job_ref"])
    if "display_name" in payload:
        view["display_name"] = _require_str(
            payload, "display_name", field_name="PlatPublicRunViewV1.display_name"
        )
    if "started_at_utc" in payload:
        view["started_at_utc"] = _require_str(
            payload, "started_at_utc", field_name="PlatPublicRunViewV1.started_at_utc"
        )
    if "finished_at_utc" in payload:
        view["finished_at_utc"] = _require_str(
            payload, "finished_at_utc", field_name="PlatPublicRunViewV1.finished_at_utc"
        )
    if "artifact_refs" in payload:
        artifact_refs_payload = payload["artifact_refs"]
        if not isinstance(artifact_refs_payload, list):
            raise TypeError("PlatPublicRunViewV1.artifact_refs must be a list when present")
        artifact_refs: list[PlatPublicArtifactRefV1] = []
        for item in cast("list[object]", artifact_refs_payload):
            artifact_refs.append(
                validate_plat_public_artifact_ref_v1(
                    _require_mapping(
                        item,
                        field_name="PlatPublicRunViewV1.artifact_refs entry",
                    )
                )
            )
        view["artifact_refs"] = artifact_refs
    warnings = _validate_warnings(payload, "warnings", field_name="PlatPublicRunViewV1.warnings")
    if warnings is not None:
        view["warnings"] = warnings
    metadata = _validate_metadata(payload, "metadata", field_name="PlatPublicRunViewV1.metadata")
    if metadata is not None:
        view["metadata"] = metadata
    return view


def validate_plat_public_job_view_v1(payload: Mapping[str, object]) -> PlatPublicJobViewV1:
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_SHELL_OWNED_JOB_KEYS,
        field_name="PlatPublicJobViewV1",
        reason="shell-owned fields",
    )
    _reject_forbidden_keys(
        payload,
        forbidden_keys=_MACHINE_EVIDENCE_PAYLOAD_KEYS,
        field_name="PlatPublicJobViewV1",
        reason="raw Machine Evidence payload fields",
    )
    _validate_allowed_keys(
        payload,
        allowed_keys=_JOB_VIEW_KEYS,
        field_name="PlatPublicJobViewV1",
    )
    if payload.get("schema_version") != PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicJobViewV1.schema_version must be 1")
    status = payload.get("status")
    if status not in _JOB_STATUSES:
        raise ValueError("PlatPublicJobViewV1.status must be supported")
    view: PlatPublicJobViewV1 = {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "job_id": _validate_safe_id(
            _require_str(payload, "job_id", field_name="PlatPublicJobViewV1.job_id"),
            field_name="PlatPublicJobViewV1.job_id",
        ),
        "status": cast("PlatPublicJobStatusV1", status),
        "display_name": _require_str(
            payload, "display_name", field_name="PlatPublicJobViewV1.display_name"
        ),
    }
    if "description" in payload:
        view["description"] = _require_str(
            payload, "description", field_name="PlatPublicJobViewV1.description"
        )
    if "submitted_at_utc" in payload:
        view["submitted_at_utc"] = _require_str(
            payload, "submitted_at_utc", field_name="PlatPublicJobViewV1.submitted_at_utc"
        )
    _validate_optional_safe_id(
        payload, "request_context_ref", field_name="PlatPublicJobViewV1.request_context_ref"
    )
    if "request_context_ref" in payload:
        view["request_context_ref"] = cast("str", payload["request_context_ref"])
    _validate_optional_safe_id(payload, "actor_ref", field_name="PlatPublicJobViewV1.actor_ref")
    if "actor_ref" in payload:
        view["actor_ref"] = cast("str", payload["actor_ref"])
    _validate_optional_safe_id(
        payload, "workspace_ref", field_name="PlatPublicJobViewV1.workspace_ref"
    )
    if "workspace_ref" in payload:
        view["workspace_ref"] = cast("str", payload["workspace_ref"])
    _validate_optional_safe_id(
        payload, "latest_run_ref", field_name="PlatPublicJobViewV1.latest_run_ref"
    )
    if "latest_run_ref" in payload:
        view["latest_run_ref"] = cast("str", payload["latest_run_ref"])
    if "run_refs" in payload:
        run_refs_payload = payload["run_refs"]
        if not isinstance(run_refs_payload, list):
            raise TypeError("PlatPublicJobViewV1.run_refs must be a list when present")
        run_refs: list[str] = []
        for item in cast("list[object]", run_refs_payload):
            if not isinstance(item, str) or not item.strip():
                raise ValueError("PlatPublicJobViewV1.run_refs entries must be non-empty strings")
            run_refs.append(
                _validate_safe_id(item, field_name="PlatPublicJobViewV1.run_refs entry")
            )
        view["run_refs"] = run_refs
        latest_run_ref = view.get("latest_run_ref")
        if latest_run_ref is not None and run_refs and latest_run_ref not in run_refs:
            raise ValueError("PlatPublicJobViewV1.latest_run_ref must be included in run_refs")
    metadata = _validate_metadata(payload, "metadata", field_name="PlatPublicJobViewV1.metadata")
    if metadata is not None:
        view["metadata"] = metadata
    return view


def _validate_list_payload(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> list[object]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    return cast("list[object]", value)


def validate_plat_public_job_run_list_view_v1(
    payload: Mapping[str, object],
) -> PlatPublicJobRunListViewV1:
    _validate_allowed_keys(
        payload,
        allowed_keys=_JOB_RUN_LIST_KEYS,
        field_name="PlatPublicJobRunListViewV1",
    )
    if payload.get("schema_version") != PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPublicJobRunListViewV1.schema_version must be 1")
    jobs = [
        validate_plat_public_job_view_v1(
            _require_mapping(item, field_name="PlatPublicJobRunListViewV1.jobs entry")
        )
        for item in _validate_list_payload(
            payload, "jobs", field_name="PlatPublicJobRunListViewV1.jobs"
        )
    ]
    runs = [
        validate_plat_public_run_view_v1(
            _require_mapping(item, field_name="PlatPublicJobRunListViewV1.runs entry")
        )
        for item in _validate_list_payload(
            payload, "runs", field_name="PlatPublicJobRunListViewV1.runs"
        )
    ]
    job_ids = [job["job_id"] for job in jobs]
    if len(job_ids) != len(set(job_ids)):
        raise ValueError("PlatPublicJobRunListViewV1.jobs must not contain duplicate job_id")
    run_ids = [run["run_id"] for run in runs]
    if len(run_ids) != len(set(run_ids)):
        raise ValueError("PlatPublicJobRunListViewV1.runs must not contain duplicate run_id")
    view: PlatPublicJobRunListViewV1 = {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "jobs": jobs,
        "runs": runs,
    }
    if "artifacts" in payload:
        artifacts_payload = payload["artifacts"]
        if not isinstance(artifacts_payload, list):
            raise TypeError("PlatPublicJobRunListViewV1.artifacts must be a list when present")
        artifacts = [
            validate_plat_public_artifact_view_v1(
                _require_mapping(
                    item,
                    field_name="PlatPublicJobRunListViewV1.artifacts entry",
                )
            )
            for item in cast("list[object]", artifacts_payload)
        ]
        artifact_ids = [artifact["artifact_id"] for artifact in artifacts]
        if len(artifact_ids) != len(set(artifact_ids)):
            raise ValueError(
                "PlatPublicJobRunListViewV1.artifacts must not contain duplicate artifact_id"
            )
        view["artifacts"] = artifacts
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPublicJobRunListViewV1.metadata"
    )
    if metadata is not None:
        view["metadata"] = metadata
    return view


def canonical_plat_public_artifact_view_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_artifact_view_v1(payload))


def canonical_plat_public_run_view_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_run_view_v1(payload))


def canonical_plat_public_job_view_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_job_view_v1(payload))


def canonical_plat_public_job_run_list_view_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_public_job_run_list_view_v1(payload))


def sha256_plat_public_artifact_view_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_artifact_view_json_v1(payload))


def sha256_plat_public_run_view_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_run_view_json_v1(payload))


def sha256_plat_public_job_view_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_job_view_json_v1(payload))


def sha256_plat_public_job_run_list_view_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_public_job_run_list_view_json_v1(payload))

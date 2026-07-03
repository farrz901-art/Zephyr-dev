from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_ingest._internal.artifact_manifest import MinimalArtifactManifestBuildSpecV1
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MinimalWorkflowStepResultBuildSpecV1,
)

INGEST_LOCAL_DELIVERY_ARTIFACT_KINDS: tuple[str, ...] = (
    "run_meta",
    "delivery_receipt",
    "usage_record",
)

_RUN_META_FILENAME = "run_meta.json"
_DELIVERY_RECEIPT_FILENAME = "delivery_receipt.json"
_USAGE_RECORD_FILENAME = "usage_record.json"
_SECRET_OR_PUBLIC_DETAIL_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "authorization",
    "bearer",
    "client_secret",
    "password",
    "private_key",
    "public_job_status",
    "public_schema",
    "refresh_token",
    "secret",
    "token",
)
_SECRET_VALUE_MARKERS = (
    "api_key=",
    "authorization:",
    "bearer ",
    "password=",
    "secret=",
    "sk-",
    "token=",
)


@dataclass(frozen=True, slots=True)
class IngestLocalDeliveryEvidenceSpecV1:
    out_dir: Path
    upstream_step_id: str
    require_run_meta: bool = False
    require_delivery_receipt: bool = False
    require_usage_record: bool = False
    created_at_utc: str = "unknown"


@dataclass(frozen=True, slots=True)
class IngestLocalDeliveryEvidenceResultV1:
    artifact_specs: tuple[MinimalArtifactManifestBuildSpecV1, ...]
    run_meta_path: Path | None
    delivery_receipt_path: Path | None
    usage_record_path: Path | None
    delivery_receipt_ok: bool | None
    delivery_step_status: str | None
    artifact_kinds_present: tuple[str, ...]


def _require_non_empty_text(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _read_json_object(path: Path) -> Mapping[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Expected valid JSON object at {path}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _contains_secret_or_public_detail_marker(value: object) -> bool:
    if isinstance(value, Mapping):
        mapping_value = cast("Mapping[object, object]", value)
        for key, item in mapping_value.items():
            lowered_key = str(key).lower()
            if any(marker in lowered_key for marker in _SECRET_OR_PUBLIC_DETAIL_KEY_MARKERS):
                return True
            if _contains_secret_or_public_detail_marker(item):
                return True
        return False
    if isinstance(value, list):
        list_value = cast("list[object]", value)
        return any(_contains_secret_or_public_detail_marker(item) for item in list_value)
    if isinstance(value, tuple):
        tuple_value = cast("tuple[object, ...]", value)
        return any(_contains_secret_or_public_detail_marker(item) for item in tuple_value)
    if isinstance(value, str):
        lowered_value = value.lower()
        return any(marker in lowered_value for marker in _SECRET_VALUE_MARKERS)
    return False


def _validate_run_meta_json(path: Path) -> None:
    payload = _read_json_object(path)
    run_id = payload.get("run_id")
    if run_id is not None and not isinstance(run_id, str):
        raise ValueError("run_meta.run_id must be a string when present")


def _validate_delivery_receipt_json(path: Path) -> bool:
    payload = _read_json_object(path)
    _require_non_empty_text(payload.get("destination"), field_name="delivery_receipt.destination")
    ok = payload.get("ok")
    if not isinstance(ok, bool):
        raise ValueError("delivery_receipt.ok must be a boolean")
    details = payload.get("details")
    if details is not None and not isinstance(details, Mapping):
        raise ValueError("delivery_receipt.details must be an object or null")
    if details is not None and _contains_secret_or_public_detail_marker(
        cast("Mapping[object, object]", details)
    ):
        raise ValueError("delivery_receipt.details must remain evidence-only and secret-free")
    summary = payload.get("summary")
    if summary is not None and not isinstance(summary, Mapping):
        raise ValueError("delivery_receipt.summary must be an object when present")
    return ok


def _validate_usage_record_json(path: Path) -> None:
    payload = _read_json_object(path)
    if payload.get("schema_version") != 1:
        raise ValueError("usage_record.schema_version must be 1")
    if payload.get("record_kind") != "raw_technical_usage_fact_v1":
        raise ValueError("usage_record.record_kind must be raw_technical_usage_fact_v1")
    if payload.get("non_billing") is not True:
        raise ValueError("usage_record.non_billing must be true")
    for field_name in ("linkage", "result", "recovery"):
        if not isinstance(payload.get(field_name), Mapping):
            raise ValueError(f"usage_record.{field_name} must be an object")
    if not isinstance(payload.get("not_claimed"), list):
        raise ValueError("usage_record.not_claimed must be a list")


def build_ingest_local_delivery_artifact_specs_v1(
    spec: IngestLocalDeliveryEvidenceSpecV1,
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    result = inspect_ingest_local_delivery_evidence_v1(spec)
    return result.artifact_specs


def inspect_ingest_local_delivery_evidence_v1(
    spec: IngestLocalDeliveryEvidenceSpecV1,
) -> IngestLocalDeliveryEvidenceResultV1:
    if spec.upstream_step_id.strip() == "":
        raise ValueError("Ingest local delivery upstream_step_id must be non-empty")

    delivery_receipt_path = spec.out_dir / _DELIVERY_RECEIPT_FILENAME
    usage_record_path = spec.out_dir / _USAGE_RECORD_FILENAME
    run_meta_path = spec.out_dir / _RUN_META_FILENAME

    artifact_specs: list[MinimalArtifactManifestBuildSpecV1] = []
    artifact_kinds: list[str] = []
    delivery_receipt_ok: bool | None = None

    if run_meta_path.exists():
        _validate_run_meta_json(run_meta_path)
        artifact_specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=run_meta_path,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
                required=spec.require_run_meta,
                media_type="application/json",
                metadata={"helper": "delivery_local_spine"},
            )
        )
        artifact_kinds.append("run_meta")
    elif spec.require_run_meta:
        raise ValueError("Required per-run run_meta.json is missing")

    if delivery_receipt_path.exists():
        delivery_receipt_ok = _validate_delivery_receipt_json(delivery_receipt_path)
        artifact_specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=delivery_receipt_path,
                artifact_kind="delivery_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
                metadata={"helper": "delivery_local_spine"},
            )
        )
        artifact_kinds.append("delivery_receipt")
    elif spec.require_delivery_receipt:
        raise ValueError("Required per-run delivery_receipt.json is missing")

    if usage_record_path.exists():
        _validate_usage_record_json(usage_record_path)
        artifact_specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=usage_record_path,
                artifact_kind="usage_record",
                visibility="evidence",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
                metadata={"helper": "delivery_local_spine"},
            )
        )
        artifact_kinds.append("usage_record")
    elif spec.require_usage_record:
        raise ValueError("Required per-run usage_record.json is missing")

    delivery_step_status = None
    if delivery_receipt_ok is True:
        delivery_step_status = "succeeded"
    elif delivery_receipt_ok is False:
        delivery_step_status = "failed"

    return IngestLocalDeliveryEvidenceResultV1(
        artifact_specs=tuple(artifact_specs),
        run_meta_path=run_meta_path if run_meta_path.exists() else None,
        delivery_receipt_path=delivery_receipt_path if delivery_receipt_path.exists() else None,
        usage_record_path=usage_record_path if usage_record_path.exists() else None,
        delivery_receipt_ok=delivery_receipt_ok,
        delivery_step_status=delivery_step_status,
        artifact_kinds_present=tuple(artifact_kinds),
    )


def build_ingest_local_deliver_step_result_v1(
    *,
    spec: IngestLocalDeliveryEvidenceSpecV1,
    evidence: IngestLocalDeliveryEvidenceResultV1,
    artifact_id_by_kind: Mapping[str, str],
    step_id: str = "deliver",
) -> MinimalWorkflowStepResultBuildSpecV1 | None:
    if evidence.delivery_step_status is None:
        return None
    delivery_receipt_ref = artifact_id_by_kind.get("delivery_receipt")
    if delivery_receipt_ref is None or delivery_receipt_ref.strip() == "":
        raise ValueError("Delivery receipt artifact id is required for deliver step evidence")

    evidence_refs = [delivery_receipt_ref]
    usage_record_ref = artifact_id_by_kind.get("usage_record")
    if "usage_record" in evidence.artifact_kinds_present and usage_record_ref is not None:
        if usage_record_ref.strip() == "":
            raise ValueError("Usage record artifact id must be non-empty when present")
        evidence_refs.append(usage_record_ref)

    errors: tuple[str, ...] = ()
    if evidence.delivery_step_status == "failed":
        errors = ("delivery_receipt_ok_false",)

    return MinimalWorkflowStepResultBuildSpecV1(
        step_id=step_id,
        step_kind="deliver",
        status=cast("Any", evidence.delivery_step_status),
        depends_on=(spec.upstream_step_id,),
        evidence_refs=tuple(evidence_refs),
        output_policy="minimal",
        errors=errors,
        metadata={
            "helper": "delivery_local_spine",
            "delivery_receipt_ref": delivery_receipt_ref,
            "usage_record_ref": usage_record_ref,
        },
    )


__all__ = [
    "INGEST_LOCAL_DELIVERY_ARTIFACT_KINDS",
    "IngestLocalDeliveryEvidenceResultV1",
    "IngestLocalDeliveryEvidenceSpecV1",
    "build_ingest_local_deliver_step_result_v1",
    "build_ingest_local_delivery_artifact_specs_v1",
    "inspect_ingest_local_delivery_evidence_v1",
]

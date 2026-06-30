from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from zephyr_ingest._internal.runtime_status import (
    PAYLOAD_CONTEXT_RUNTIME_INTEGRATED_CANDIDATE,
    derive_runtime_status_payload_from_supplied_facts_v1,
    to_json_safe_runtime_status_payload_v1,
)

RUNTIME_STATUS_ARTIFACT_FILENAME = "runtime_status.json"


@dataclass(frozen=True, slots=True)
class RuntimeStatusWriteResult:
    path: Path
    payload: Mapping[str, object]


def build_runtime_status_supplied_facts_v1(
    *,
    run_id: str,
    task_id: str,
    task_kind: str,
    flow_kind: str,
    sha256: str,
    pipeline_version: str,
    created_at_utc: str,
    runtime_branch: str,
    runtime_outcome: str,
    delivery_receipt_ok: bool,
    usage_record_emitted: bool,
    source_contract_id: str | None = None,
    execution_mode: str | None = None,
    error_kind: str | None = None,
    error_code: str | None = None,
    source_identity_supported: bool | None = True,
    source_contract_present: bool | None = None,
    artifact_manifest_emitted: bool = False,
    artifact_manifest_validated: bool = False,
    workflow_emitted: bool = False,
    workflow_validated: bool = False,
    dlq_written: bool = False,
    batch_usage_present: bool = False,
    run_index_refreshed: bool = False,
) -> dict[str, object]:
    runtime: dict[str, object] = {
        "run_id": run_id,
        "task_id": task_id,
        "task_kind": task_kind,
        "flow_kind": flow_kind,
        "sha256": sha256,
        "pipeline_version": pipeline_version,
        "created_at_utc": created_at_utc,
        "runtime_branch": runtime_branch,
        "runtime_outcome": runtime_outcome,
    }
    if source_contract_id is not None:
        runtime["source_contract_id"] = source_contract_id
    if execution_mode is not None:
        runtime["execution_mode"] = execution_mode
    if error_kind is not None:
        runtime["error_kind"] = error_kind
    if error_code is not None:
        runtime["error_code"] = error_code

    source_identity: dict[str, object] = {}
    if source_identity_supported is not None:
        source_identity["source_identity_supported"] = source_identity_supported
    source_identity["source_contract_present"] = (
        source_contract_id is not None
        if source_contract_present is None
        else source_contract_present
    )

    return {
        "runtime": runtime,
        "source_identity": source_identity,
        "route_truth": {
            "observed_flow_kind": flow_kind,
            "route_runtime_available": True,
            "route_engine_decision_available": False,
        },
        "artifact_inventory": {
            "artifact_manifest_emitted": artifact_manifest_emitted,
            "artifact_manifest_validated": artifact_manifest_validated,
        },
        "workflow": {
            "workflow_emitted": workflow_emitted,
            "workflow_validated": workflow_validated,
        },
        "delivery": {
            "delivery_receipt_emitted": True,
            "delivery_receipt_ok": delivery_receipt_ok,
            "usage_record_emitted": usage_record_emitted,
        },
        "topology": {
            "dlq_written": dlq_written,
            "dlq_path_kind": "out_root_non_integrated" if dlq_written else "not_applicable",
            "batch_usage_present": batch_usage_present,
            "run_index_refreshed": run_index_refreshed,
        },
    }


def write_runtime_status_artifact_v1(
    *,
    out_dir: Path,
    supplied_facts: Mapping[str, object],
) -> RuntimeStatusWriteResult:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        supplied_facts,
        payload_context=PAYLOAD_CONTEXT_RUNTIME_INTEGRATED_CANDIDATE,
    )
    json_safe_payload = to_json_safe_runtime_status_payload_v1(
        payload,
        supplied_facts=supplied_facts,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / RUNTIME_STATUS_ARTIFACT_FILENAME
    path.write_text(
        json.dumps(json_safe_payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return RuntimeStatusWriteResult(path=path, payload=json_safe_payload)

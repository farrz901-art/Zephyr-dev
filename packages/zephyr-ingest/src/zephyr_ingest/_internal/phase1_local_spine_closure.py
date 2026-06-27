from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from zephyr_ingest._internal.artifact_manifest import MinimalArtifactManifestBuildSpecV1

PHASE1_LOCAL_SPINE_CLOSURE_FILENAME = "phase1_local_spine_closure.json"
PHASE1_LOCAL_SPINE_CLOSURE_ARTIFACT_KINDS: tuple[str, ...] = ("phase1_local_spine_closure",)

_BASELINE_SHA = "eacd7a53b1896863863d74c0c82ff4676599476e"
_SCHEMA_VERSION = 1
_CLOSURE_KIND = "phase1_local_spine_closure_v1"
_RELEASE_GATE_SCOPE = "helper_level"
_RELEASE_GATE_STATUS = "helper_level_closed"
_RUNTIME_GATE_STATUS = "not_claimed"

_REQUIRED_NON_CLAIMS: tuple[str, ...] = (
    "runner_automatic_emission",
    "DLQ_integration",
    "runtime_route_engine",
    "runtime_failure_handling",
    "broad_failure_taxonomy",
    "production_readiness",
    "public_api_release",
)

_REQUIRED_DEBT_IDS: tuple[int, ...] = (6, 7, 8, 9)

_GATE_MATRIX_TEMPLATE: dict[str, dict[str, object]] = {
    "artifact_manifest_contract": {
        "goal_id": "P1-G01",
        "status": "pass",
        "capability": "minimal artifact manifest contract and unregistered output detector",
        "evidence_refs": (
            "zephyr_ingest._internal.artifact_manifest",
            "test_minimal_artifact_manifest_helper",
        ),
        "boundary": "helper_level_contract",
    },
    "workflow_vocabulary_adapter": {
        "goal_id": "P1-G02",
        "status": "pass",
        "capability": "minimal workflow run/step vocabulary and artifact/evidence ref validation",
        "evidence_refs": (
            "zephyr_ingest._internal.minimal_workflow_runtime",
            "test_minimal_workflow_runtime_adapter",
        ),
        "boundary": "helper_level_workflow_vocabulary",
    },
    "source_identity_alignment": {
        "goal_id": "P1-G03",
        "status": "pass_with_runtime_integration_deferred",
        "capability": "local source identity to minimal artifact source_ref bridge",
        "evidence_refs": (
            "zephyr_ingest._internal.source_identity",
            "test_local_source_identity_alignment",
        ),
        "boundary": "helper_level_source_identity_bridge",
    },
    "route_decision_minimal_artifact": {
        "goal_id": "P1-G04",
        "status": "pass_with_runtime_integration_deferred",
        "capability": "route_decision.min.json and helper-level route step",
        "evidence_refs": (
            "zephyr_ingest._internal.route_decision",
            "test_minimal_route_decision_helper",
        ),
        "boundary": "helper_level_route_decision_artifact",
    },
    "UNS_local_slice_manifest_integration": {
        "goal_id": "P1-G05",
        "status": "pass_with_accepted_local_debt",
        "capability": "UNS local slice manifest/workflow helper",
        "evidence_refs": (
            "zephyr_ingest._internal.uns_local_spine",
            "test_uns_local_spine_manifest_integration",
        ),
        "boundary": "helper_level_UNS_local_slice",
    },
    "IT_local_cursor_manifest_integration": {
        "goal_id": "P1-G06",
        "status": "pass_with_accepted_local_debt",
        "capability": "IT local cursor manifest/workflow helper",
        "evidence_refs": (
            "zephyr_ingest._internal.it_local_spine",
            "test_it_local_spine_manifest_integration",
        ),
        "boundary": "helper_level_IT_local_cursor",
    },
    "ingest_delivery_manifest_integration": {
        "goal_id": "P1-G07",
        "status": "pass_with_accepted_local_debt",
        "capability": "per-run delivery receipt and usage evidence helper",
        "evidence_refs": (
            "zephyr_ingest._internal.delivery_local_spine",
            "test_delivery_local_spine_manifest_integration",
        ),
        "boundary": "helper_level_per_run_delivery_evidence",
    },
    "failure_fixture": {
        "goal_id": "P1-G08",
        "status": "pass_with_accepted_local_debt",
        "capability": "local spine failure fixture and explicit failed step evidence",
        "evidence_refs": (
            "zephyr_ingest._internal.failure_local_spine",
            "test_failure_local_spine_fixture",
        ),
        "boundary": "helper_level_failure_fixture",
    },
    "unregistered_output_detector": {
        "goal_id": "P1-G01/P1-G08",
        "status": "pass",
        "capability": "exact unregistered-output detector fixture proof",
        "evidence_refs": (
            "find_unregistered_output_paths_v1",
            "test_failure_local_spine_fixture",
        ),
        "boundary": "helper_level_detector_fixture",
    },
}

_ACCEPTED_LOCAL_DEBTS: tuple[dict[str, object], ...] = (
    {
        "issue_id": 6,
        "title": "P1-G05 helper-level manifest rewrite and workflow evidence nuance",
        "severity": "low",
        "blocks": ("runtime_or_final_consolidation_claim",),
    },
    {
        "issue_id": 7,
        "title": "P1-G06 helper-level manifest rewrite and route evidence bridge",
        "severity": "low",
        "blocks": ("runtime_or_final_consolidation_claim",),
    },
    {
        "issue_id": 8,
        "title": "P1-G07 delivery mapping helper not yet wired into G05/G06",
        "severity": "low",
        "blocks": ("shared_delivery_helper_consolidation_claim",),
    },
    {
        "issue_id": 9,
        "title": "P1-G08 failure fixture step kind constrained to existing workflow vocabulary",
        "severity": "low",
        "blocks": ("broad_failure_taxonomy_claim",),
    },
)

_ALLOWED_GATE_STATUSES: set[str] = {
    "pass",
    "pass_with_runtime_integration_deferred",
    "pass_with_accepted_local_debt",
}


@dataclass(frozen=True, slots=True)
class Phase1LocalSpineClosureSpecV1:
    out_dir: Path
    baseline_sha: str = _BASELINE_SHA
    created_at_utc: str = "unknown"
    release_gate_scope: str = _RELEASE_GATE_SCOPE
    release_gate_status: str = _RELEASE_GATE_STATUS
    runtime_gate_status: str = _RUNTIME_GATE_STATUS


@dataclass(frozen=True, slots=True)
class Phase1LocalSpineClosureResultV1:
    closure_path: Path
    artifact_specs: tuple[MinimalArtifactManifestBuildSpecV1, ...]
    gate_matrix: Mapping[str, object]
    accepted_local_debt_ids: tuple[int, ...]
    explicit_non_claims: tuple[str, ...]
    release_gate_scope: str
    release_gate_status: str
    runtime_gate_status: str


def _require_equal(payload: Mapping[str, object], key: str, expected: object) -> None:
    if payload.get(key) != expected:
        raise ValueError(f"Phase 1 local spine closure {key} must equal {expected!r}")


def _require_mapping(value: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError(f"Phase 1 local spine closure {field_name} must be an object")
    return cast("Mapping[str, object]", value)


def _require_string_sequence(value: object, *, field_name: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError(f"Phase 1 local spine closure {field_name} must be a list")
    items: list[str] = []
    raw_items = cast("list[object]", value)
    for item in raw_items:
        if not isinstance(item, str) or item.strip() == "":
            raise ValueError(
                f"Phase 1 local spine closure {field_name} must contain non-empty strings"
            )
        items.append(item)
    return tuple(items)


def build_phase1_local_spine_gate_matrix_v1() -> dict[str, object]:
    gate_matrix: dict[str, object] = {}
    for gate_id, entry in _GATE_MATRIX_TEMPLATE.items():
        gate_matrix[gate_id] = {
            "goal_id": entry["goal_id"],
            "status": entry["status"],
            "capability": entry["capability"],
            "evidence_refs": list(cast("tuple[str, ...]", entry["evidence_refs"])),
            "boundary": entry["boundary"],
        }
    return gate_matrix


def _accepted_local_debts_v1() -> list[dict[str, object]]:
    return [
        {
            "issue_id": debt["issue_id"],
            "title": debt["title"],
            "severity": debt["severity"],
            "blocks": list(cast("tuple[str, ...]", debt["blocks"])),
        }
        for debt in _ACCEPTED_LOCAL_DEBTS
    ]


def _validate_spec(spec: Phase1LocalSpineClosureSpecV1) -> None:
    if spec.baseline_sha != _BASELINE_SHA:
        raise ValueError("Phase 1 local spine closure baseline_sha is not the accepted baseline")
    if spec.created_at_utc.strip() == "":
        raise ValueError("Phase 1 local spine closure created_at_utc must be non-empty")
    if spec.release_gate_scope != _RELEASE_GATE_SCOPE:
        raise ValueError("Phase 1 local spine closure release_gate_scope must be helper_level")
    if spec.release_gate_status != _RELEASE_GATE_STATUS:
        raise ValueError(
            "Phase 1 local spine closure release_gate_status must be helper_level_closed"
        )
    if spec.runtime_gate_status != _RUNTIME_GATE_STATUS:
        raise ValueError("Phase 1 local spine closure runtime_gate_status must be not_claimed")


def validate_phase1_local_spine_helper_level_closure_v1(
    payload: Mapping[str, object],
) -> Mapping[str, object]:
    _require_equal(payload, "schema_version", _SCHEMA_VERSION)
    _require_equal(payload, "closure_kind", _CLOSURE_KIND)
    _require_equal(payload, "baseline_sha", _BASELINE_SHA)
    _require_equal(payload, "release_gate_scope", _RELEASE_GATE_SCOPE)
    _require_equal(payload, "release_gate_status", _RELEASE_GATE_STATUS)
    _require_equal(payload, "runtime_gate_status", _RUNTIME_GATE_STATUS)

    gate_matrix = _require_mapping(payload.get("gate_matrix"), field_name="gate_matrix")
    expected_gate_ids = set(_GATE_MATRIX_TEMPLATE)
    actual_gate_ids = set(gate_matrix)
    if actual_gate_ids != expected_gate_ids:
        raise ValueError(
            "Phase 1 local spine closure gate_matrix entries must match required gates"
        )
    for gate_id, raw_entry in gate_matrix.items():
        entry = _require_mapping(raw_entry, field_name=f"gate_matrix.{gate_id}")
        for key in ("goal_id", "status", "capability", "evidence_refs", "boundary"):
            if key not in entry:
                raise ValueError(f"Phase 1 local spine closure gate {gate_id} is missing {key}")
        status = entry["status"]
        if not isinstance(status, str) or status not in _ALLOWED_GATE_STATUSES:
            raise ValueError(f"Phase 1 local spine closure gate {gate_id} has invalid status")
        _require_string_sequence(
            entry["evidence_refs"], field_name=f"gate_matrix.{gate_id}.evidence_refs"
        )

    debts = payload.get("accepted_local_debts")
    if not isinstance(debts, list):
        raise ValueError("Phase 1 local spine closure accepted_local_debts must be a list")
    debt_entries = cast("list[object]", debts)
    debt_ids: list[int] = []
    for debt in debt_entries:
        debt_entry = _require_mapping(debt, field_name="accepted_local_debts[]")
        issue_id = debt_entry.get("issue_id")
        if not isinstance(issue_id, int):
            raise ValueError("Phase 1 local spine closure accepted local debt issue_id must be int")
        debt_ids.append(issue_id)
        blocks = debt_entry.get("blocks")
        if not isinstance(blocks, list) or not blocks:
            raise ValueError(
                "Phase 1 local spine closure accepted local debt blocks must be non-empty"
            )
    if tuple(sorted(debt_ids)) != _REQUIRED_DEBT_IDS:
        raise ValueError(
            "Phase 1 local spine closure accepted local debt ids must be exactly 6, 7, 8, 9"
        )

    non_claims = set(
        _require_string_sequence(
            payload.get("explicit_non_claims"), field_name="explicit_non_claims"
        )
    )
    if not set(_REQUIRED_NON_CLAIMS).issubset(non_claims):
        raise ValueError(
            "Phase 1 local spine closure explicit_non_claims is missing required entries"
        )
    if "production_readiness" not in non_claims or "public_api_release" not in non_claims:
        raise ValueError(
            "Phase 1 local spine closure must explicitly not claim production or public API release"
        )

    readiness = _require_mapping(payload.get("readiness"), field_name="readiness")
    if readiness.get("helper_level_phase1_local_spine") != "closed":
        raise ValueError("Phase 1 local spine closure helper_level readiness must be closed")
    if readiness.get("runtime_integrated_phase1_local_spine") != "not_claimed":
        raise ValueError("Phase 1 local spine closure runtime readiness must be not_claimed")
    if readiness.get("phase2_UNS_runtime") != "not_started":
        raise ValueError("Phase 1 local spine closure phase2_UNS_runtime must be not_started")

    return payload


def build_phase1_local_spine_closure_artifact_specs_v1(
    spec: Phase1LocalSpineClosureSpecV1,
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    return (
        MinimalArtifactManifestBuildSpecV1(
            path=spec.out_dir / PHASE1_LOCAL_SPINE_CLOSURE_FILENAME,
            artifact_kind="phase1_local_spine_closure",
            visibility="evidence",
            producer="zephyr-ingest",
            required=True,
            media_type="application/json",
            metadata={
                "helper": "phase1_local_spine_closure",
                "release_gate_scope": _RELEASE_GATE_SCOPE,
            },
        ),
    )


def _closure_payload_v1(spec: Phase1LocalSpineClosureSpecV1) -> dict[str, object]:
    return {
        "schema_version": _SCHEMA_VERSION,
        "closure_kind": _CLOSURE_KIND,
        "baseline_sha": spec.baseline_sha,
        "created_at_utc": spec.created_at_utc,
        "release_gate_scope": spec.release_gate_scope,
        "release_gate_status": spec.release_gate_status,
        "runtime_gate_status": spec.runtime_gate_status,
        "gate_matrix": build_phase1_local_spine_gate_matrix_v1(),
        "accepted_local_debts": _accepted_local_debts_v1(),
        "explicit_non_claims": list(_REQUIRED_NON_CLAIMS),
        "readiness": {
            "helper_level_phase1_local_spine": "closed",
            "runtime_integrated_phase1_local_spine": "not_claimed",
            "phase2_UNS_runtime": "not_started",
        },
    }


def write_phase1_local_spine_closure_v1(
    spec: Phase1LocalSpineClosureSpecV1,
) -> Phase1LocalSpineClosureResultV1:
    _validate_spec(spec)
    payload = dict(validate_phase1_local_spine_helper_level_closure_v1(_closure_payload_v1(spec)))

    spec.out_dir.mkdir(parents=True, exist_ok=True)
    closure_path = spec.out_dir / PHASE1_LOCAL_SPINE_CLOSURE_FILENAME
    closure_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    return Phase1LocalSpineClosureResultV1(
        closure_path=closure_path,
        artifact_specs=build_phase1_local_spine_closure_artifact_specs_v1(spec),
        gate_matrix=cast("Mapping[str, object]", payload["gate_matrix"]),
        accepted_local_debt_ids=_REQUIRED_DEBT_IDS,
        explicit_non_claims=_REQUIRED_NON_CLAIMS,
        release_gate_scope=spec.release_gate_scope,
        release_gate_status=spec.release_gate_status,
        runtime_gate_status=spec.runtime_gate_status,
    )


__all__ = [
    "PHASE1_LOCAL_SPINE_CLOSURE_ARTIFACT_KINDS",
    "PHASE1_LOCAL_SPINE_CLOSURE_FILENAME",
    "Phase1LocalSpineClosureResultV1",
    "Phase1LocalSpineClosureSpecV1",
    "build_phase1_local_spine_closure_artifact_specs_v1",
    "build_phase1_local_spine_gate_matrix_v1",
    "validate_phase1_local_spine_helper_level_closure_v1",
    "write_phase1_local_spine_closure_v1",
]

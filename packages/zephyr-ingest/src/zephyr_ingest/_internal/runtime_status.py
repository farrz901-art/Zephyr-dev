from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TypeAlias, cast

JsonObject: TypeAlias = dict[str, object]

RUNTIME_STATUS_SCHEMA_VERSION = 1
RUNTIME_STATUS_KIND = "runtime_lifecycle_status"
PAYLOAD_CONTEXT_RETURN_ONLY = "return_only"
PAYLOAD_CONTEXT_PERSISTENCE_CANDIDATE = "persistence_candidate"
PAYLOAD_CONTEXT_RUNTIME_INTEGRATED_CANDIDATE = "runtime_integrated_candidate"
_PAYLOAD_CONTEXTS_V1 = frozenset(
    (
        PAYLOAD_CONTEXT_RETURN_ONLY,
        PAYLOAD_CONTEXT_PERSISTENCE_CANDIDATE,
        PAYLOAD_CONTEXT_RUNTIME_INTEGRATED_CANDIDATE,
    )
)


class RuntimeStatusPayloadValidationError(ValueError):
    """Raised when runtime status payload contract inputs are invalid."""


TASK_KINDS: tuple[str, ...] = ("uns", "it")
FLOW_KINDS: tuple[str, ...] = ("uns", "it")
RUNTIME_OUTCOMES: tuple[str, ...] = (
    "success",
    "failed",
    "skipped_unsupported",
    "skipped_existing",
)
RUNTIME_BRANCHES: tuple[str, ...] = ("success", "ZephyrError")
RUNTIME_ERROR_KINDS: tuple[str, ...] = ("ZephyrError", "none")
LIFECYCLE_OUTCOMES: tuple[str, ...] = (
    "emitted_full",
    "emitted_partial",
    "blocked_before_emission",
    "contract_validation_failed",
)
RUNTIME_STATUS_SCENARIOS: tuple[str, ...] = (
    "UNS_success_supported_source",
    "IT_success_supported_source",
    "success_unsupported_source_identity",
    "flow_failure_ZephyrError",
    "delivery_failure_receipt_false",
    "DLQ_written",
    "batch_usage_present",
    "contract_validation_failed",
)
MATURITY_STATES: tuple[str, ...] = (
    "helper_level",
    "runtime_reachable",
    "runtime_reachable_partial",
    "runtime_integrated_lifecycle",
    "runtime_blocked_with_source_reason",
)
SOURCE_IDENTITY_STATES: tuple[str, ...] = (
    "supported_real_identity",
    "unsupported_source_identity",
    "missing_source_contract",
    "not_evaluated",
)
ROUTE_TRUTH_MODES: tuple[str, ...] = (
    "observed_runtime_flow",
    "route_engine_decision",
    "route_engine_not_claimed",
    "route_truth_blocked",
)
ARTIFACT_AUTHORITY_STATES: tuple[str, ...] = (
    "artifact_manifest_not_emitted",
    "artifact_manifest_emitted_validated",
    "artifact_manifest_blocked",
)
WORKFLOW_STATES: tuple[str, ...] = (
    "workflow_not_emitted",
    "workflow_emitted_validated",
    "workflow_blocked",
    "workflow_ref_validation_blocked",
)
TOPOLOGY_STATES: tuple[str, ...] = (
    "per_run",
    "out_root_non_integrated",
    "external_non_integrated",
    "not_applicable",
)
BLOCKER_KINDS: tuple[str, ...] = (
    "unsupported_source_identity",
    "missing_source_contract",
    "route_truth_overclaim_risk",
    "route_truth_unrepresentable",
    "workflow_ref_validation_blocked",
    "dlq_topology_not_integrated",
    "batch_usage_scope_not_integrated",
    "artifact_authority_conflict",
    "contract_validation_failed",
    "delivery_receipt_failure",
    "runtime_flow_failure",
)
NONCLAIM_KINDS: tuple[str, ...] = (
    "route_engine_not_claimed",
    "runtime_reachable_not_claimed",
    "runtime_integrated_lifecycle_not_claimed",
    "status_artifact_persistence_not_claimed",
    "DLQ_integration_not_claimed",
    "batch_usage_integration_not_claimed",
    "Phase2_unblocked_not_claimed",
    "production_readiness_not_claimed",
)
SEVERITIES: tuple[str, ...] = ("info", "warning", "blocking")
AFFECTED_PLANES: tuple[str, ...] = (
    "source_identity",
    "route_truth",
    "artifact_authority",
    "workflow",
    "runtime",
    "topology",
    "delivery",
    "validation",
    "maturity",
    "security",
    "runtime_reachability",
    "persistence",
    "phase2",
    "production",
)
BLOCKED_CLAIMS: tuple[str, ...] = (
    "route_engine_decision",
    "runtime_reachable",
    "runtime_integrated_lifecycle",
    "status_artifact_persisted",
    "DLQ_integration",
    "batch_usage_integration",
    "artifact_manifest_emitted_validated",
    "workflow_emitted_validated",
    "delivery_receipt_ok",
    "Phase2_unblocked",
    "production_ready",
)
RUNTIME_STATUS_ARTIFACT_KINDS: tuple[str, ...] = (
    "runtime_lifecycle_status",
    "blocker_evidence",
    "nonclaim_evidence",
    "artifact_manifest",
    "workflow_run",
    "route_decision",
    "source_identity",
    "delivery_receipt",
    "usage_record",
    "dlq_record",
    "run_index",
    "package_manifest",
    "run_meta",
    "not_applicable",
)
PATH_KINDS: tuple[str, ...] = (
    "in_memory_ref",
    "private_internal_path",
    "external_non_integrated_ref",
    "not_applicable",
)
REJECTED_PATH_KINDS: tuple[str, ...] = (
    "public_absolute_path",
    "path_traversal",
    "file_uri_authority",
    "repository_working_tree_runtime_evidence",
)
STATUS_REF_VISIBILITIES: tuple[str, ...] = ("internal", "private")
VALIDATION_STATUSES: tuple[str, ...] = ("valid", "invalid")

_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_SECRET_KEY_PARTS = (
    "secret",
    "token",
    "password",
    "credential",
    "api_key",
    "private_key",
)
_FUTURE_RUNTIME_REACHABILITY_PROOF_KEY = "future_runtime_seam_proof_block"
_FUTURE_SCENARIO_MATRIX_PROOF_KEY = "future_scenario_matrix_proof_block"


@dataclass(frozen=True, slots=True)
class RuntimeStatusBlockerV1:
    blocker_id: str
    blocker_kind: str
    severity: str
    affected_planes: tuple[str, ...]
    blocked_claims: tuple[str, ...]
    source_evidence: Mapping[str, object]

    def to_payload(self) -> JsonObject:
        return {
            "blocker_id": self.blocker_id,
            "blocker_kind": self.blocker_kind,
            "severity": self.severity,
            "affected_planes": list(self.affected_planes),
            "blocked_claims": list(self.blocked_claims),
            "source_evidence": dict(self.source_evidence),
        }


@dataclass(frozen=True, slots=True)
class RuntimeStatusNonClaimV1:
    nonclaim_kind: str
    reason: str
    blocked_claim: str

    def to_payload(self) -> JsonObject:
        return {
            "nonclaim_kind": self.nonclaim_kind,
            "reason": self.reason,
            "blocked_claim": self.blocked_claim,
        }


@dataclass(frozen=True, slots=True)
class RuntimeStatusRefV1:
    ref_id: str
    artifact_kind: str
    path_kind: str
    status_ref_visibility: str
    required: bool

    def to_payload(self) -> JsonObject:
        return {
            "ref_id": self.ref_id,
            "artifact_kind": self.artifact_kind,
            "path_kind": self.path_kind,
            "status_ref_visibility": self.status_ref_visibility,
            "required": self.required,
        }


@dataclass(frozen=True, slots=True)
class RuntimeStatusValidationSummaryV1:
    validation_status: str
    errors: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()

    def to_payload(self) -> JsonObject:
        return {
            "validation_status": self.validation_status,
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


def validate_runtime_status_payload_v1(
    payload: Mapping[str, object],
    *,
    supplied_facts: Mapping[str, object] | None = None,
) -> JsonObject:
    _validate_top_level(payload)
    _reject_unsafe_metadata(payload)
    if supplied_facts is not None:
        _reject_unsafe_metadata(supplied_facts)
        _validate_runtime_supplied_facts(_optional_mapping(supplied_facts, "runtime"))

    runtime_identity = _require_mapping(payload, "runtime_identity")
    lifecycle = _require_mapping(payload, "lifecycle")
    truth_states = _require_mapping(payload, "truth_states")
    topology_states = _require_mapping(payload, "topology_states")
    validation = _require_mapping(payload, "validation")
    blockers = _validate_blockers(_require_list(payload, "blockers"))
    nonclaims = _validate_nonclaims(_require_list(payload, "nonclaims"))
    refs = _validate_refs(_require_list(payload, "refs"))

    _validate_runtime_identity(runtime_identity)
    _validate_lifecycle(lifecycle, payload)
    _validate_truth_states(truth_states, supplied_facts=supplied_facts, nonclaims=nonclaims)
    _validate_topology_states(topology_states)
    _validate_validation_block(validation, lifecycle=lifecycle, blockers=blockers)
    _validate_cross_fields(
        lifecycle=lifecycle,
        truth_states=truth_states,
        topology_states=topology_states,
        validation=validation,
        blockers=blockers,
        nonclaims=nonclaims,
        supplied_facts=supplied_facts,
    )

    normalized: JsonObject = dict(payload)
    normalized["runtime_identity"] = dict(runtime_identity)
    normalized["lifecycle"] = dict(lifecycle)
    normalized["truth_states"] = dict(truth_states)
    normalized["topology_states"] = dict(topology_states)
    normalized["blockers"] = [dict(blocker) for blocker in blockers]
    normalized["nonclaims"] = [dict(nonclaim) for nonclaim in nonclaims]
    normalized["refs"] = [dict(ref) for ref in refs]
    normalized["validation"] = dict(validation)
    return normalized


def to_json_safe_runtime_status_payload_v1(
    payload: Mapping[str, object],
    *,
    supplied_facts: Mapping[str, object] | None = None,
) -> JsonObject:
    validated = validate_runtime_status_payload_v1(payload, supplied_facts=supplied_facts)
    return cast("JsonObject", json.loads(json.dumps(validated, sort_keys=True)))


def derive_runtime_status_payload_from_supplied_facts_v1(
    supplied_facts: Mapping[str, object],
    *,
    payload_context: str = PAYLOAD_CONTEXT_RETURN_ONLY,
) -> JsonObject:
    _reject_unsafe_metadata(supplied_facts)
    runtime_facts = _require_mapping(supplied_facts, "runtime")
    source_facts = _optional_mapping(supplied_facts, "source_identity")
    route_facts = _optional_mapping(supplied_facts, "route_truth")
    artifact_facts = _optional_mapping(supplied_facts, "artifact_inventory")
    workflow_facts = _optional_mapping(supplied_facts, "workflow")
    delivery_facts = _optional_mapping(supplied_facts, "delivery")
    topology_facts = _optional_mapping(supplied_facts, "topology")

    runtime_identity = _runtime_identity_from_facts(runtime_facts)
    blockers: list[JsonObject] = []
    nonclaims = _runtime_status_nonclaims_for_payload_context_v1(payload_context)

    source_state = "supported_real_identity"
    if source_facts.get("source_identity_supported") is False:
        source_state = "unsupported_source_identity"
        blockers.append(
            _blocker(
                "blocker_unsupported_source_identity",
                "unsupported_source_identity",
                "blocking",
                ("source_identity",),
                ("artifact_manifest_emitted_validated",),
                {"source": "supplied_facts.source_identity"},
            )
        )
    elif source_facts.get("source_contract_present") is False:
        source_state = "missing_source_contract"
        blockers.append(
            _blocker(
                "blocker_missing_source_contract",
                "missing_source_contract",
                "blocking",
                ("source_identity",),
                ("artifact_manifest_emitted_validated",),
                {"source": "supplied_facts.source_identity"},
            )
        )

    route_mode = _derive_route_mode(route_facts, nonclaims)
    artifact_state = _derive_artifact_state(artifact_facts)
    workflow_state = _derive_workflow_state(workflow_facts)
    if source_state in ("unsupported_source_identity", "missing_source_contract"):
        artifact_state = "artifact_manifest_not_emitted"
        workflow_state = "workflow_not_emitted"
    if (
        delivery_facts.get("delivery_receipt_ok") is False
        and workflow_state == "workflow_emitted_validated"
    ):
        workflow_state = "workflow_blocked"
    topology_states = _derive_topology_states(topology_facts)

    if runtime_facts.get("runtime_branch") == "ZephyrError" and source_state != (
        "unsupported_source_identity"
    ):
        blockers.append(
            _blocker(
                "blocker_runtime_flow_failure",
                "runtime_flow_failure",
                "blocking",
                ("runtime",),
                ("runtime_integrated_lifecycle",),
                {"source": "supplied_facts.runtime"},
            )
        )

    if delivery_facts.get("delivery_receipt_ok") is False:
        blockers.append(
            _blocker(
                "blocker_delivery_receipt_failure",
                "delivery_receipt_failure",
                "blocking",
                ("delivery",),
                ("delivery_receipt_ok", "runtime_integrated_lifecycle"),
                {"source": "supplied_facts.delivery"},
            )
        )

    if topology_facts.get("dlq_written") is True:
        blockers.append(
            _blocker(
                "blocker_dlq_not_integrated",
                "dlq_topology_not_integrated",
                "blocking",
                ("topology",),
                ("DLQ_integration",),
                {"source": "supplied_facts.topology"},
            )
        )
        nonclaims.append(
            _nonclaim(
                "DLQ_integration_not_claimed",
                "DLQ is outside the per-run runtime status topology",
                "DLQ_integration",
            )
        )

    if topology_facts.get("batch_usage_present") is True:
        nonclaims.append(
            _nonclaim(
                "batch_usage_integration_not_claimed",
                "Batch usage is outside the per-run runtime status scope",
                "batch_usage_integration",
            )
        )

    scenario = _derive_scenario(
        runtime_identity,
        source_state,
        runtime_facts,
        delivery_facts,
        topology_facts,
    )
    lifecycle_outcome = _derive_lifecycle_outcome(
        scenario=scenario,
        artifact_state=artifact_state,
        workflow_state=workflow_state,
        delivery_facts=delivery_facts,
        blockers=blockers,
    )
    maturity_state = "runtime_blocked_with_source_reason" if blockers else "helper_level"
    validation = RuntimeStatusValidationSummaryV1(validation_status="valid").to_payload()

    payload: JsonObject = {
        "schema_version": RUNTIME_STATUS_SCHEMA_VERSION,
        "status_kind": RUNTIME_STATUS_KIND,
        "status_id": _status_id(runtime_identity),
        "created_at_utc": _text_or_default(runtime_facts.get("created_at_utc"), default="unknown"),
        "runtime_identity": runtime_identity,
        "lifecycle": {
            "lifecycle_outcome": lifecycle_outcome,
            "scenario": scenario,
            "maturity_state": maturity_state,
        },
        "truth_states": {
            "source_identity_state": source_state,
            "route_truth_mode": route_mode,
            "artifact_authority_state": artifact_state,
            "workflow_state": workflow_state,
        },
        "topology_states": topology_states,
        "blockers": blockers,
        "nonclaims": nonclaims,
        "refs": [],
        "validation": validation,
    }
    return validate_runtime_status_payload_v1(payload, supplied_facts=supplied_facts)


def _runtime_status_nonclaims_for_payload_context_v1(payload_context: str) -> list[JsonObject]:
    if payload_context not in _PAYLOAD_CONTEXTS_V1:
        raise RuntimeStatusPayloadValidationError(
            f"Unknown runtime status payload_context: {payload_context!r}"
        )

    nonclaims: list[JsonObject] = []
    if payload_context != PAYLOAD_CONTEXT_RUNTIME_INTEGRATED_CANDIDATE:
        nonclaims.extend(
            (
                _nonclaim(
                    "runtime_reachable_not_claimed",
                    "D30-R has no runtime callsite proof",
                    "runtime_reachable",
                ),
                _nonclaim(
                    "runtime_integrated_lifecycle_not_claimed",
                    "D30-R has no scenario matrix integration proof",
                    "runtime_integrated_lifecycle",
                ),
            )
        )
    if payload_context == PAYLOAD_CONTEXT_RETURN_ONLY:
        nonclaims.append(
            _nonclaim(
                "status_artifact_persistence_not_claimed",
                "D33-C return-only payload is in-memory only",
                "status_artifact_persisted",
            ),
        )
    nonclaims.extend(
        (
            _nonclaim(
                "Phase2_unblocked_not_claimed",
                "D38 runtime integrated candidate does not unblock Phase2",
                "Phase2_unblocked",
            ),
            _nonclaim(
                "production_readiness_not_claimed",
                "D38 runtime integrated candidate is not production readiness",
                "production_ready",
            ),
        )
    )
    return nonclaims


def _validate_top_level(payload: Mapping[str, object]) -> None:
    required = (
        "schema_version",
        "status_kind",
        "status_id",
        "created_at_utc",
        "runtime_identity",
        "lifecycle",
        "truth_states",
        "topology_states",
        "blockers",
        "nonclaims",
        "refs",
        "validation",
    )
    for field_name in required:
        if field_name not in payload:
            raise ValueError(f"Runtime status payload is missing {field_name}")
    if payload["schema_version"] != RUNTIME_STATUS_SCHEMA_VERSION:
        raise ValueError("Runtime status schema_version must be integer 1")
    if payload["status_kind"] != RUNTIME_STATUS_KIND:
        raise ValueError("Runtime status status_kind must be runtime_lifecycle_status")
    _require_non_empty_text(payload["status_id"], field_name="status_id")
    _require_non_empty_text(payload["created_at_utc"], field_name="created_at_utc")


def _validate_runtime_identity(runtime_identity: Mapping[str, object]) -> None:
    for field_name in ("run_id", "task_id", "task_kind", "flow_kind", "sha256", "pipeline_version"):
        if field_name not in runtime_identity:
            raise ValueError(f"runtime_identity.{field_name} is required")
    _require_non_empty_text(runtime_identity["run_id"], field_name="runtime_identity.run_id")
    _require_non_empty_text(runtime_identity["task_id"], field_name="runtime_identity.task_id")
    _require_closed_value(
        runtime_identity["task_kind"],
        allowed=TASK_KINDS,
        field_name="runtime_identity.task_kind",
    )
    _require_closed_value(
        runtime_identity["flow_kind"],
        allowed=FLOW_KINDS,
        field_name="runtime_identity.flow_kind",
    )
    sha256 = _require_non_empty_text(
        runtime_identity["sha256"], field_name="runtime_identity.sha256"
    )
    if _HEX64_RE.fullmatch(sha256) is None:
        raise ValueError("runtime_identity.sha256 must be 64 hexadecimal characters")
    _require_non_empty_text(
        runtime_identity["pipeline_version"],
        field_name="runtime_identity.pipeline_version",
    )


def _validate_lifecycle(lifecycle: Mapping[str, object], payload: Mapping[str, object]) -> None:
    for field_name in ("lifecycle_outcome", "scenario", "maturity_state"):
        if field_name not in lifecycle:
            raise ValueError(f"lifecycle.{field_name} is required")
    _require_closed_value(
        lifecycle["lifecycle_outcome"],
        allowed=LIFECYCLE_OUTCOMES,
        field_name="lifecycle.lifecycle_outcome",
    )
    _require_closed_value(
        lifecycle["scenario"],
        allowed=RUNTIME_STATUS_SCENARIOS,
        field_name="lifecycle.scenario",
    )
    maturity_state = _require_closed_value(
        lifecycle["maturity_state"],
        allowed=MATURITY_STATES,
        field_name="lifecycle.maturity_state",
    )
    if (
        maturity_state in ("runtime_reachable", "runtime_reachable_partial")
        and _FUTURE_RUNTIME_REACHABILITY_PROOF_KEY not in payload
    ):
        raise ValueError("runtime_reachable maturity requires future runtime reachability proof")
    if (
        maturity_state == "runtime_integrated_lifecycle"
        and _FUTURE_SCENARIO_MATRIX_PROOF_KEY not in payload
    ):
        raise ValueError("runtime_integrated_lifecycle requires future scenario matrix proof")


def _validate_truth_states(
    truth_states: Mapping[str, object],
    *,
    supplied_facts: Mapping[str, object] | None,
    nonclaims: Sequence[Mapping[str, object]],
) -> None:
    for field_name in (
        "source_identity_state",
        "route_truth_mode",
        "artifact_authority_state",
        "workflow_state",
    ):
        if field_name not in truth_states:
            raise ValueError(f"truth_states.{field_name} is required")
    _require_closed_value(
        truth_states["source_identity_state"],
        allowed=SOURCE_IDENTITY_STATES,
        field_name="truth_states.source_identity_state",
    )
    route_mode = _require_closed_value(
        truth_states["route_truth_mode"],
        allowed=ROUTE_TRUTH_MODES,
        field_name="truth_states.route_truth_mode",
    )
    _require_closed_value(
        truth_states["artifact_authority_state"],
        allowed=ARTIFACT_AUTHORITY_STATES,
        field_name="truth_states.artifact_authority_state",
    )
    _require_closed_value(
        truth_states["workflow_state"],
        allowed=WORKFLOW_STATES,
        field_name="truth_states.workflow_state",
    )
    route_facts = _optional_mapping(supplied_facts or {}, "route_truth")
    has_engine_evidence = (
        route_facts.get("route_engine_decision_available") is True
        and route_facts.get("route_engine_decision_evidence") is not None
    )
    if route_mode == "route_engine_decision" and not has_engine_evidence:
        raise ValueError("route_engine_decision requires explicit route engine decision evidence")
    route_runtime_available = route_facts.get("route_runtime_available") is True
    if (
        route_runtime_available
        and not has_engine_evidence
        and not _has_nonclaim(
            nonclaims,
            "route_engine_not_claimed",
        )
    ):
        raise ValueError("route_runtime_available without engine evidence requires route nonclaim")


def _validate_topology_states(topology_states: Mapping[str, object]) -> None:
    for field_name in ("dlq", "batch_usage", "run_index"):
        item = _require_mapping(topology_states, field_name)
        _require_closed_value(
            item.get("state"),
            allowed=TOPOLOGY_STATES,
            field_name=f"topology_states.{field_name}.state",
        )


def _validate_blockers(blockers: Sequence[object]) -> list[JsonObject]:
    normalized: list[JsonObject] = []
    for blocker in blockers:
        item = _require_mapping_object(blocker, field_name="blockers[]")
        for field_name in (
            "blocker_id",
            "blocker_kind",
            "severity",
            "affected_planes",
            "blocked_claims",
            "source_evidence",
        ):
            if field_name not in item:
                raise ValueError(f"blocker.{field_name} is required")
        _require_non_empty_text(item["blocker_id"], field_name="blocker.blocker_id")
        _require_closed_value(
            item["blocker_kind"], allowed=BLOCKER_KINDS, field_name="blocker.blocker_kind"
        )
        _require_closed_value(item["severity"], allowed=SEVERITIES, field_name="blocker.severity")
        _validate_closed_list(
            item["affected_planes"], allowed=AFFECTED_PLANES, field_name="blocker.affected_planes"
        )
        _validate_closed_list(
            item["blocked_claims"], allowed=BLOCKED_CLAIMS, field_name="blocker.blocked_claims"
        )
        source_evidence = _require_mapping(item, "source_evidence")
        _reject_unsafe_metadata(source_evidence)
        normalized.append(dict(item))
    return normalized


def _validate_nonclaims(nonclaims: Sequence[object]) -> list[JsonObject]:
    normalized: list[JsonObject] = []
    for nonclaim in nonclaims:
        item = _require_mapping_object(nonclaim, field_name="nonclaims[]")
        for field_name in ("nonclaim_kind", "reason", "blocked_claim"):
            if field_name not in item:
                raise ValueError(f"nonclaim.{field_name} is required")
        _require_closed_value(
            item["nonclaim_kind"],
            allowed=NONCLAIM_KINDS,
            field_name="nonclaim.nonclaim_kind",
        )
        _require_non_empty_text(item["reason"], field_name="nonclaim.reason")
        _require_closed_value(
            item["blocked_claim"],
            allowed=BLOCKED_CLAIMS,
            field_name="nonclaim.blocked_claim",
        )
        if "reason_metadata" in item:
            _reject_unsafe_metadata(_require_mapping(item, "reason_metadata"))
        normalized.append(dict(item))
    return normalized


def _validate_refs(refs: Sequence[object]) -> list[JsonObject]:
    normalized: list[JsonObject] = []
    for ref in refs:
        item = _require_mapping_object(ref, field_name="refs[]")
        for field_name in (
            "ref_id",
            "artifact_kind",
            "path_kind",
            "status_ref_visibility",
            "required",
        ):
            if field_name not in item:
                raise ValueError(f"ref.{field_name} is required")
        _require_non_empty_text(item["ref_id"], field_name="ref.ref_id")
        _require_closed_value(
            item["artifact_kind"],
            allowed=RUNTIME_STATUS_ARTIFACT_KINDS,
            field_name="ref.artifact_kind",
        )
        path_kind = _require_non_empty_text(item["path_kind"], field_name="ref.path_kind")
        if path_kind in REJECTED_PATH_KINDS:
            raise ValueError("ref.path_kind is rejected by runtime status path policy")
        _require_closed_value(path_kind, allowed=PATH_KINDS, field_name="ref.path_kind")
        _require_closed_value(
            item["status_ref_visibility"],
            allowed=STATUS_REF_VISIBILITIES,
            field_name="ref.status_ref_visibility",
        )
        if not isinstance(item["required"], bool):
            raise ValueError("ref.required must be a boolean")
        if "metadata" in item:
            _reject_unsafe_metadata(_require_mapping(item, "metadata"))
        normalized.append(dict(item))
    return normalized


def _validate_validation_block(
    validation: Mapping[str, object],
    *,
    lifecycle: Mapping[str, object],
    blockers: Sequence[Mapping[str, object]],
) -> None:
    for field_name in ("validation_status", "errors", "warnings"):
        if field_name not in validation:
            raise ValueError(f"validation.{field_name} is required")
    validation_status = _require_closed_value(
        validation["validation_status"],
        allowed=VALIDATION_STATUSES,
        field_name="validation.validation_status",
    )
    errors = _require_string_list(validation["errors"], field_name="validation.errors")
    _require_string_list(validation["warnings"], field_name="validation.warnings")
    lifecycle_outcome = str(lifecycle["lifecycle_outcome"])
    if lifecycle_outcome == "contract_validation_failed":
        if validation_status != "invalid":
            raise ValueError("contract_validation_failed requires invalid validation status")
        if not errors:
            raise ValueError("contract_validation_failed requires validation errors")
        if not _has_blocker(blockers, "contract_validation_failed"):
            raise ValueError("contract_validation_failed requires contract validation blocker")
    elif validation_status == "invalid":
        raise ValueError("invalid validation status requires contract_validation_failed lifecycle")


def _validate_cross_fields(
    *,
    lifecycle: Mapping[str, object],
    truth_states: Mapping[str, object],
    topology_states: Mapping[str, object],
    validation: Mapping[str, object],
    blockers: Sequence[Mapping[str, object]],
    nonclaims: Sequence[Mapping[str, object]],
    supplied_facts: Mapping[str, object] | None,
) -> None:
    del validation
    lifecycle_outcome = str(lifecycle["lifecycle_outcome"])
    scenario = str(lifecycle["scenario"])
    maturity_state = str(lifecycle["maturity_state"])
    route_mode = str(truth_states["route_truth_mode"])
    artifact_state = str(truth_states["artifact_authority_state"])
    workflow_state = str(truth_states["workflow_state"])
    runtime_facts = _optional_mapping(supplied_facts or {}, "runtime")
    delivery_facts = _optional_mapping(supplied_facts or {}, "delivery")
    topology_facts = _optional_mapping(supplied_facts or {}, "topology")

    if maturity_state == "runtime_blocked_with_source_reason" and not (
        _has_blocking_blocker(blockers) or nonclaims
    ):
        raise ValueError("runtime_blocked_with_source_reason requires blocker or nonclaim")

    if str(truth_states["source_identity_state"]) == (
        "unsupported_source_identity"
    ) and not _has_blocker(blockers, "unsupported_source_identity"):
        raise ValueError("unsupported_source_identity requires blocker")

    if scenario == "flow_failure_ZephyrError":
        if lifecycle_outcome != "emitted_partial":
            raise ValueError("flow_failure_ZephyrError requires emitted_partial lifecycle")
        if maturity_state == "runtime_integrated_lifecycle":
            raise ValueError("flow_failure_ZephyrError cannot claim runtime integration")
        if (
            runtime_facts.get("runtime_branch") == "ZephyrError"
            and str(truth_states["source_identity_state"]) != "unsupported_source_identity"
            and not _has_blocker(blockers, "runtime_flow_failure")
        ):
            raise ValueError("ZephyrError runtime facts require runtime flow failure blocker")

    if lifecycle_outcome == "emitted_full":
        if _has_blocking_blocker(blockers):
            raise ValueError("emitted_full cannot include blocking blockers")
        if artifact_state != "artifact_manifest_emitted_validated":
            raise ValueError("emitted_full requires validated artifact manifest")
        if workflow_state != "workflow_emitted_validated":
            raise ValueError("emitted_full requires validated workflow")
        if _delivery_in_scope(str(lifecycle["scenario"]), delivery_facts):
            if delivery_facts.get("delivery_receipt_emitted") is not True:
                raise ValueError("emitted_full delivery scope requires emitted receipt")
            if delivery_facts.get("delivery_receipt_ok") is not True:
                raise ValueError("emitted_full delivery scope requires ok receipt")

    if lifecycle_outcome == "emitted_partial":
        if not (blockers or nonclaims):
            raise ValueError("emitted_partial requires blocker or nonclaim")
        topology_all_per_run = all(
            _require_mapping(topology_states, field_name).get("state") == "per_run"
            for field_name in ("dlq", "batch_usage", "run_index")
        )
        if (
            artifact_state == "artifact_manifest_emitted_validated"
            and workflow_state == "workflow_emitted_validated"
            and route_mode == "route_engine_decision"
            and topology_all_per_run
        ):
            raise ValueError("emitted_partial cannot claim all planes succeeded")
        if maturity_state == "runtime_integrated_lifecycle":
            raise ValueError("emitted_partial cannot claim runtime integration")

    if lifecycle_outcome == "blocked_before_emission":
        if not blockers:
            raise ValueError("blocked_before_emission requires blocker evidence")
        if artifact_state == "artifact_manifest_emitted_validated":
            raise ValueError("blocked_before_emission cannot claim manifest success")
        if workflow_state == "workflow_emitted_validated":
            raise ValueError("blocked_before_emission cannot claim workflow success")

    if route_mode == "route_engine_decision" and _has_nonclaim(
        nonclaims, "route_engine_not_claimed"
    ):
        raise ValueError("route_engine_decision cannot include route engine nonclaim")

    if delivery_facts.get("delivery_receipt_ok") is False:
        if not _has_blocker(blockers, "delivery_receipt_failure"):
            raise ValueError("failed delivery receipt requires delivery failure blocker")
        if lifecycle_outcome == "emitted_full" or workflow_state == "workflow_emitted_validated":
            raise ValueError("failed delivery receipt cannot claim succeeded final workflow")
        if maturity_state == "runtime_integrated_lifecycle":
            raise ValueError("failed delivery receipt cannot claim runtime integration")

    if topology_facts.get("dlq_written") is True:
        if topology_facts.get("dlq_path_kind") != "out_root_non_integrated":
            raise ValueError("DLQ written requires out_root_non_integrated topology")
        if not (
            _has_blocker(blockers, "dlq_topology_not_integrated")
            or _has_nonclaim(nonclaims, "DLQ_integration_not_claimed")
        ):
            raise ValueError("DLQ written requires non-integration blocker or nonclaim")

    if topology_facts.get("batch_usage_present") is True and not _has_nonclaim(
        nonclaims,
        "batch_usage_integration_not_claimed",
    ):
        raise ValueError("batch usage present requires batch usage nonclaim")


def _runtime_identity_from_facts(runtime_facts: Mapping[str, object]) -> JsonObject:
    _validate_runtime_supplied_facts(runtime_facts)
    return {
        "run_id": _require_non_empty_text(runtime_facts.get("run_id"), field_name="runtime.run_id"),
        "task_id": _require_non_empty_text(
            runtime_facts.get("task_id"), field_name="runtime.task_id"
        ),
        "task_kind": _require_closed_value(
            runtime_facts.get("task_kind"),
            allowed=TASK_KINDS,
            field_name="runtime.task_kind",
        ),
        "flow_kind": _require_closed_value(
            runtime_facts.get("flow_kind"),
            allowed=FLOW_KINDS,
            field_name="runtime.flow_kind",
        ),
        "sha256": _require_non_empty_text(runtime_facts.get("sha256"), field_name="runtime.sha256"),
        "pipeline_version": _require_non_empty_text(
            runtime_facts.get("pipeline_version"),
            field_name="runtime.pipeline_version",
        ),
        **(
            {"execution_mode": runtime_facts["execution_mode"]}
            if "execution_mode" in runtime_facts
            else {}
        ),
        **(
            {"source_contract_id": runtime_facts["source_contract_id"]}
            if "source_contract_id" in runtime_facts
            else {}
        ),
    }


def _validate_runtime_supplied_facts(runtime_facts: Mapping[str, object]) -> None:
    runtime_outcome = _optional_closed_value(
        runtime_facts,
        "runtime_outcome",
        allowed=RUNTIME_OUTCOMES,
        field_name="runtime.runtime_outcome",
    )
    runtime_branch = _optional_closed_value(
        runtime_facts,
        "runtime_branch",
        allowed=RUNTIME_BRANCHES,
        field_name="runtime.runtime_branch",
    )
    error_kind = _optional_closed_value(
        runtime_facts,
        "error_kind",
        allowed=RUNTIME_ERROR_KINDS,
        field_name="runtime.error_kind",
    )
    error_code = runtime_facts.get("error_code")
    if error_code is not None and not isinstance(error_code, str):
        raise RuntimeStatusPayloadValidationError("runtime.error_code must be a string")
    has_error_code = isinstance(error_code, str) and error_code.strip() != ""

    if runtime_branch == "success":
        if runtime_outcome not in (None, "success"):
            raise RuntimeStatusPayloadValidationError(
                "runtime_branch success requires runtime_outcome success"
            )
        if has_error_code:
            raise RuntimeStatusPayloadValidationError("runtime success cannot include error_code")
        if error_kind not in (None, "none"):
            raise RuntimeStatusPayloadValidationError("runtime success cannot include error_kind")

    if runtime_branch == "ZephyrError":
        if runtime_outcome not in ("failed", "skipped_unsupported"):
            raise RuntimeStatusPayloadValidationError(
                "ZephyrError branch requires failed or skipped_unsupported outcome"
            )
        if not has_error_code:
            raise RuntimeStatusPayloadValidationError("ZephyrError branch requires error_code")
        if error_kind != "ZephyrError":
            raise RuntimeStatusPayloadValidationError("ZephyrError branch requires error_kind")

    if runtime_outcome in ("failed", "skipped_unsupported"):
        if runtime_branch != "ZephyrError":
            raise RuntimeStatusPayloadValidationError(
                "failed runtime outcomes require ZephyrError branch"
            )
        if not has_error_code:
            raise RuntimeStatusPayloadValidationError("failed runtime outcomes require error_code")

    if runtime_outcome == "success":
        if runtime_branch not in (None, "success"):
            raise RuntimeStatusPayloadValidationError("runtime success cannot use failure branch")
        if has_error_code:
            raise RuntimeStatusPayloadValidationError("runtime success cannot include error_code")
        if error_kind == "ZephyrError":
            raise RuntimeStatusPayloadValidationError("runtime success cannot use ZephyrError")

    if runtime_outcome == "skipped_existing":
        if runtime_branch == "ZephyrError":
            raise RuntimeStatusPayloadValidationError("skipped_existing cannot use ZephyrError")
        if has_error_code:
            raise RuntimeStatusPayloadValidationError("skipped_existing cannot include error_code")
        if error_kind == "ZephyrError":
            raise RuntimeStatusPayloadValidationError("skipped_existing cannot use ZephyrError")


def _derive_route_mode(route_facts: Mapping[str, object], nonclaims: list[JsonObject]) -> str:
    engine_evidence = route_facts.get("route_engine_decision_evidence")
    if route_facts.get("route_engine_decision_available") is True and engine_evidence is not None:
        return "route_engine_decision"
    if (
        route_facts.get("observed_flow_kind") is not None
        or route_facts.get("route_runtime_available") is True
    ):
        nonclaims.append(
            _nonclaim(
                "route_engine_not_claimed",
                "Observed runtime flow is not route engine decision evidence",
                "route_engine_decision",
            )
        )
        return "observed_runtime_flow"
    nonclaims.append(
        _nonclaim(
            "route_engine_not_claimed",
            "No route engine evidence supplied",
            "route_engine_decision",
        )
    )
    return "route_engine_not_claimed"


def _derive_artifact_state(artifact_facts: Mapping[str, object]) -> str:
    if artifact_facts.get("artifact_manifest_emitted") is True:
        if artifact_facts.get("artifact_manifest_validated") is True:
            return "artifact_manifest_emitted_validated"
        return "artifact_manifest_blocked"
    return "artifact_manifest_not_emitted"


def _derive_workflow_state(workflow_facts: Mapping[str, object]) -> str:
    if workflow_facts.get("workflow_ref_validation_error") is not None:
        return "workflow_ref_validation_blocked"
    if workflow_facts.get("workflow_emitted") is True:
        if workflow_facts.get("workflow_validated") is True:
            return "workflow_emitted_validated"
        return "workflow_blocked"
    return "workflow_not_emitted"


def _derive_topology_states(topology_facts: Mapping[str, object]) -> JsonObject:
    return {
        "dlq": {
            "state": "out_root_non_integrated"
            if topology_facts.get("dlq_written") is True
            else "not_applicable",
            "evidence": None,
        },
        "batch_usage": {
            "state": "out_root_non_integrated"
            if topology_facts.get("batch_usage_present") is True
            else "not_applicable",
            "evidence": None,
        },
        "run_index": {
            "state": "out_root_non_integrated"
            if topology_facts.get("run_index_refreshed") is True
            else "not_applicable",
            "evidence": None,
        },
    }


def _derive_scenario(
    runtime_identity: Mapping[str, object],
    source_state: str,
    runtime_facts: Mapping[str, object],
    delivery_facts: Mapping[str, object],
    topology_facts: Mapping[str, object],
) -> str:
    if source_state == "unsupported_source_identity":
        return "success_unsupported_source_identity"
    if runtime_facts.get("runtime_branch") == "ZephyrError":
        return "flow_failure_ZephyrError"
    if delivery_facts.get("delivery_receipt_ok") is False:
        return "delivery_failure_receipt_false"
    if topology_facts.get("dlq_written") is True:
        return "DLQ_written"
    if topology_facts.get("batch_usage_present") is True:
        return "batch_usage_present"
    return (
        "IT_success_supported_source"
        if runtime_identity["flow_kind"] == "it"
        else "UNS_success_supported_source"
    )


def _derive_lifecycle_outcome(
    *,
    scenario: str,
    artifact_state: str,
    workflow_state: str,
    delivery_facts: Mapping[str, object],
    blockers: Sequence[Mapping[str, object]],
) -> str:
    if scenario == "success_unsupported_source_identity":
        return "blocked_before_emission"
    if blockers:
        return "emitted_partial"
    if (
        artifact_state == "artifact_manifest_emitted_validated"
        and workflow_state == "workflow_emitted_validated"
        and delivery_facts.get("delivery_receipt_ok") is True
    ):
        return "emitted_full"
    return "emitted_partial"


def _status_id(runtime_identity: Mapping[str, object]) -> str:
    material = json.dumps(runtime_identity, sort_keys=True, separators=(",", ":"))
    return f"runtime_status_v1_{hashlib.sha256(material.encode('utf-8')).hexdigest()[:16]}"


def _blocker(
    blocker_id: str,
    blocker_kind: str,
    severity: str,
    affected_planes: tuple[str, ...],
    blocked_claims: tuple[str, ...],
    source_evidence: Mapping[str, object],
) -> JsonObject:
    return RuntimeStatusBlockerV1(
        blocker_id=blocker_id,
        blocker_kind=blocker_kind,
        severity=severity,
        affected_planes=affected_planes,
        blocked_claims=blocked_claims,
        source_evidence=source_evidence,
    ).to_payload()


def _nonclaim(nonclaim_kind: str, reason: str, blocked_claim: str) -> JsonObject:
    return RuntimeStatusNonClaimV1(
        nonclaim_kind=nonclaim_kind,
        reason=reason,
        blocked_claim=blocked_claim,
    ).to_payload()


def _delivery_in_scope(scenario: str, delivery_facts: Mapping[str, object]) -> bool:
    if delivery_facts:
        return True
    return scenario in (
        "UNS_success_supported_source",
        "IT_success_supported_source",
        "delivery_failure_receipt_false",
    )


def _has_blocking_blocker(blockers: Sequence[Mapping[str, object]]) -> bool:
    return any(blocker.get("severity") == "blocking" for blocker in blockers)


def _has_blocker(blockers: Sequence[Mapping[str, object]], blocker_kind: str) -> bool:
    return any(blocker.get("blocker_kind") == blocker_kind for blocker in blockers)


def _has_nonclaim(nonclaims: Sequence[Mapping[str, object]], nonclaim_kind: str) -> bool:
    return any(nonclaim.get("nonclaim_kind") == nonclaim_kind for nonclaim in nonclaims)


def _require_mapping(payload: Mapping[str, object], field_name: str) -> Mapping[str, object]:
    value = payload.get(field_name)
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", value)


def _optional_mapping(payload: Mapping[str, object], field_name: str) -> Mapping[str, object]:
    value = payload.get(field_name)
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", value)


def _require_mapping_object(value: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", value)


def _require_list(payload: Mapping[str, object], field_name: str) -> Sequence[object]:
    value = payload.get(field_name)
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    return cast("list[object]", value)


def _require_string_list(value: object, *, field_name: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        result.append(_require_non_empty_text(item, field_name=f"{field_name}[]"))
    return tuple(result)


def _require_non_empty_text(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _text_or_default(value: object, *, default: str) -> str:
    if isinstance(value, str) and value.strip() != "":
        return value
    return default


def _require_closed_value(value: object, *, allowed: tuple[str, ...], field_name: str) -> str:
    text = _require_non_empty_text(value, field_name=field_name)
    if text not in allowed:
        raise ValueError(f"{field_name} must be a known runtime status value")
    return text


def _optional_closed_value(
    payload: Mapping[str, object],
    key: str,
    *,
    allowed: tuple[str, ...],
    field_name: str,
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if value is None:
        return None
    try:
        return _require_closed_value(value, allowed=allowed, field_name=field_name)
    except ValueError as exc:
        raise RuntimeStatusPayloadValidationError(str(exc)) from exc


def _validate_closed_list(
    value: object, *, allowed: tuple[str, ...], field_name: str
) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        result.append(_require_closed_value(item, allowed=allowed, field_name=f"{field_name}[]"))
    return tuple(result)


def _reject_unsafe_metadata(value: object) -> None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            lowered = key_text.lower()
            if any(part in lowered for part in _SECRET_KEY_PARTS):
                raise ValueError("Runtime status metadata contains secret-like key")
            _reject_unsafe_metadata(item)
    elif isinstance(value, list | tuple):
        for item in cast("list[object] | tuple[object, ...]", value):
            _reject_unsafe_metadata(item)
    elif isinstance(value, str):
        _reject_unsafe_path_text(value)


def _reject_unsafe_path_text(value: str) -> None:
    normalized = value.replace("\\", "/")
    lowered = normalized.lower()
    if "../" in normalized or normalized.startswith("../") or "/.." in normalized:
        raise ValueError("Runtime status metadata contains path traversal")
    if lowered.startswith("file://"):
        raise ValueError("Runtime status metadata contains file URI authority")
    if re.fullmatch(r"[A-Za-z]:/.*", normalized) is not None or normalized.startswith("/"):
        raise ValueError("Runtime status metadata contains public absolute path")

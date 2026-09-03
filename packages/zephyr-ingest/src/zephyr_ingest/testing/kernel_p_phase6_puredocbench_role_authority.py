from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Mapping, cast

from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    P6_Q01_PUREDOCBENCH_CORPUS_ROOT,
    P6_Q01_PUREDOCBENCH_PARTS_ROOT,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_PUREDOCBENCH_ADAPTER_ID,
    run_puredocbench_adapter_classifier_v1,
    validate_puredocbench_adapter_classifier_manifest_v1,
)

P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ROLE-AUTHORITY01"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_role_authority_policy_v1"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_role_authority_manifest_v1"
)
P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID: Final[str] = (
    "p6-q01-puredocbench-balanced-role-group-v1"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_role_authority_policy.json"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256: Final[str] = (
    "3a1b3b946f332364c4f2bb563166bb6b43cd9fbfa1c0d1d246b60862311a9bd4"
)

_DATASET_ID: Final[str] = "puredocbench-v1.0"
_HF_REVISION: Final[str] = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate", "holdout")
_DEVELOPMENT_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate")
_EXPECTED_ROLE_GROUP_COUNTS: Final[dict[str, int]] = {
    "calibration": 10,
    "candidate": 46,
    "holdout": 10,
}
_EXPECTED_CASE_COUNT: Final[int] = 2750
_EXPECTED_SOURCE_GROUP_COUNT: Final[int] = 1475
_EXPECTED_ROLE_GROUP_COUNT: Final[int] = 66
_EXPECTED_ADAPTER_CASE_SET_SHA256: Final[str] = (
    "5442cad29b20afe220dd8dbc17d20928d07682d8a6298e08db0cf1d986f40840"
)
_EXPECTED_ADAPTER_MANIFEST_SHA256: Final[str] = (
    "ee61043058df8a578ab4eeadbbdf33af51c5ef0e884e2fb1bddca138f976e7c2"
)
_MAX_POLICY_BYTES: Final[int] = 64 * 1024
_MAX_MANIFEST_BYTES: Final[int] = 8 * 1024 * 1024
_NONCLAIMS: Final[tuple[str, ...]] = (
    "clean_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "holdout_provider_evaluation_not_claimed",
    "independent_holdout_custody_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_FORBIDDEN_KEYS: Final[frozenset[str]] = frozenset(
    {
        "absolute_path",
        "api_key",
        "authorization",
        "cookie",
        "ground_truth_text",
        "model_output",
        "password",
        "private_key",
        "provider_output",
        "provider_response",
        "raw_backend_evidence",
        "secret",
        "token",
    }
)


class PureDocBenchRoleAuthorityValidationError(ValueError):
    pass


class PureDocBenchRoleAuthorityCommittedCleanupError(PureDocBenchRoleAuthorityValidationError):
    def __init__(self, *, output_path: Path, manifest_sha256: str) -> None:
        self.output_path = output_path
        self.manifest_sha256 = manifest_sha256
        super().__init__(
            "role authority output was committed and validated, but temporary cleanup failed"
        )


@dataclass(frozen=True, slots=True)
class PureDocBenchRoleAuthorityPolicyV1:
    policy_sha256: str
    adapter_manifest_sha256: str
    adapter_case_set_sha256: str
    expected_case_count: int
    expected_source_group_count: int
    expected_role_group_count: int
    assignment_set_sha256: str
    all_projected_case_set_sha256: str
    development_case_set_sha256: str
    holdout_case_set_sha256: str
    holdout_group_set_sha256: str
    holdout_selection_commitment_sha256: str
    holdout_label_commitment_sha256: str
    role_group_counts: tuple[tuple[str, int], ...]
    role_case_counts: tuple[tuple[str, tuple[tuple[str, int], ...]], ...]
    nonclaims: tuple[str, ...]

    def group_count(self, role: str) -> int:
        return _named_count(self.role_group_counts, role, label="role_group_counts")

    def case_counts(self, role: str) -> dict[str, int]:
        for observed_role, counts in self.role_case_counts:
            if observed_role == role:
                return dict(counts)
        raise PureDocBenchRoleAuthorityValidationError(f"missing case counts for role {role}")


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _semantic_sha256(value: object) -> str:
    return _sha256_bytes(_canonical_json_bytes(value))


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PureDocBenchRoleAuthorityValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _decode_json(data: bytes, *, label: str) -> dict[str, object]:
    try:
        value = json.loads(data, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} is not valid JSON") from exc
    if not isinstance(value, dict):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _mapping(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be an object")
    payload = cast("dict[object, object]", value)
    if any(not isinstance(key, str) for key in payload):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must use string keys")
    return cast("dict[str, object]", payload)


def _sequence(value: object, *, label: str) -> list[object]:
    if not isinstance(value, list):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if len(text) != 64 or any(character not in "0123456789abcdef" for character in text):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be lowercase SHA-256")
    return text


def _exact_int(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} fields drifted")


def _named_count(values: tuple[tuple[str, int], ...], name: str, *, label: str) -> int:
    for observed_name, count in values:
        if observed_name == name:
            return count
    raise PureDocBenchRoleAuthorityValidationError(f"{label} is missing {name}")


def _parse_counts(value: object, *, label: str) -> tuple[tuple[str, int], ...]:
    payload = _mapping(value, label=label)
    if tuple(payload) != _ROLES:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} roles drifted")
    return tuple(
        (role, _exact_int(payload[role], label=f"{label}.{role}", minimum=1)) for role in _ROLES
    )


def _parse_role_case_counts(
    value: object,
) -> tuple[tuple[str, tuple[tuple[str, int], ...]], ...]:
    payload = _mapping(value, label="role_case_counts")
    if tuple(payload) != _ROLES:
        raise PureDocBenchRoleAuthorityValidationError("role_case_counts roles drifted")
    result: list[tuple[str, tuple[tuple[str, int], ...]]] = []
    for role in _ROLES:
        counts = _mapping(payload[role], label=f"role_case_counts.{role}")
        if tuple(counts) != ("clean", "degraded", "total"):
            raise PureDocBenchRoleAuthorityValidationError(
                f"role_case_counts.{role} fields drifted"
            )
        clean = _exact_int(counts["clean"], label=f"{role}.clean", minimum=1)
        degraded = _exact_int(counts["degraded"], label=f"{role}.degraded", minimum=1)
        total = _exact_int(counts["total"], label=f"{role}.total", minimum=1)
        if clean + degraded != total:
            raise PureDocBenchRoleAuthorityValidationError(f"{role} case counts do not sum")
        result.append((role, (("clean", clean), ("degraded", degraded), ("total", total))))
    return tuple(result)


def load_puredocbench_role_authority_policy_v1(
    path: Path = P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH,
) -> PureDocBenchRoleAuthorityPolicyV1:
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority policy is unavailable"
        ) from exc
    if len(data) > _MAX_POLICY_BYTES:
        raise PureDocBenchRoleAuthorityValidationError("role authority policy is oversized")
    policy_sha256 = _sha256_bytes(data)
    if path == P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH and (
        policy_sha256 != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256
    ):
        raise PureDocBenchRoleAuthorityValidationError("checked-in role authority policy drifted")
    payload = _decode_json(data, label="role authority policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_binding",
                "assignment_policy",
                "dataset_id",
                "expected_evidence",
                "gate_id",
                "hf_revision",
                "holdout_policy",
                "nonclaims",
                "public_artifact_allowed",
                "schema_version",
            }
        ),
        label="role authority policy",
    )
    adapter = _mapping(payload["adapter_binding"], label="adapter_binding")
    assignment = _mapping(payload["assignment_policy"], label="assignment_policy")
    evidence = _mapping(payload["expected_evidence"], label="expected_evidence")
    holdout = _mapping(payload["holdout_policy"], label="holdout_policy")
    _exact_keys(
        adapter,
        frozenset(
            {
                "adapter_case_set_sha256",
                "adapter_id",
                "adapter_manifest_sha256",
                "adapter_policy_sha256",
                "case_count",
                "role_group_count",
                "source_group_count",
            }
        ),
        label="adapter_binding",
    )
    _exact_keys(
        assignment,
        frozenset(
            {
                "assignment_unit",
                "balancing_inputs",
                "ground_truth_content_used",
                "optimizer",
                "page_level_random_split_allowed",
                "policy_id",
                "provider_facts_used",
                "role_group_counts",
                "role_order",
            }
        ),
        label="assignment_policy",
    )
    _exact_keys(
        evidence,
        frozenset(
            {
                "all_projected_case_set_sha256",
                "assignment_set_sha256",
                "development_case_set_sha256",
                "holdout_case_set_sha256",
                "holdout_group_set_sha256",
                "holdout_label_commitment_sha256",
                "holdout_selection_commitment_sha256",
                "role_case_counts",
            }
        ),
        label="expected_evidence",
    )
    role_group_counts = _parse_counts(assignment["role_group_counts"], label="role_group_counts")
    role_case_counts = _parse_role_case_counts(evidence["role_case_counts"])
    expected_holdout = {
        "count_visibility": "count_and_hash_only_before_release_authorization",
        "ground_truth_access_allowed": False,
        "independent_custody_claimed": False,
        "membership_persistence": "commitment_only_no_case_list",
        "provider_evaluation_allowed": False,
        "release_authorization_required": True,
    }
    nonclaims = tuple(
        _string(item, label="nonclaim")
        for item in _sequence(payload["nonclaims"], label="nonclaims")
    )
    if (
        payload["schema_version"] != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SCHEMA
        or payload["gate_id"] != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_GATE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["hf_revision"] != _HF_REVISION
        or payload["public_artifact_allowed"] is not False
        or adapter["adapter_id"] != P6_Q01_PUREDOCBENCH_ADAPTER_ID
        or adapter["adapter_policy_sha256"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
        or adapter["adapter_manifest_sha256"] != _EXPECTED_ADAPTER_MANIFEST_SHA256
        or adapter["adapter_case_set_sha256"] != _EXPECTED_ADAPTER_CASE_SET_SHA256
        or adapter["case_count"] != _EXPECTED_CASE_COUNT
        or adapter["source_group_count"] != _EXPECTED_SOURCE_GROUP_COUNT
        or adapter["role_group_count"] != _EXPECTED_ROLE_GROUP_COUNT
        or assignment["assignment_unit"] != "role_group_ref"
        or assignment["balancing_inputs"] != ["clean_case_count", "degraded_case_count"]
        or assignment["ground_truth_content_used"] is not False
        or assignment["optimizer"] != "deterministic_one_swap_minimum_v1"
        or assignment["page_level_random_split_allowed"] is not False
        or assignment["policy_id"] != P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID
        or assignment["provider_facts_used"] is not False
        or assignment["role_order"] != list(_ROLES)
        or dict(role_group_counts) != _EXPECTED_ROLE_GROUP_COUNTS
        or sum(dict(role_group_counts).values()) != _EXPECTED_ROLE_GROUP_COUNT
        or holdout != expected_holdout
        or nonclaims != _NONCLAIMS
    ):
        raise PureDocBenchRoleAuthorityValidationError("role authority policy binding drifted")
    return PureDocBenchRoleAuthorityPolicyV1(
        policy_sha256=policy_sha256,
        adapter_manifest_sha256=_sha256(
            adapter["adapter_manifest_sha256"], label="adapter manifest"
        ),
        adapter_case_set_sha256=_sha256(
            adapter["adapter_case_set_sha256"], label="adapter case set"
        ),
        expected_case_count=_exact_int(
            adapter["case_count"], label="adapter case count", minimum=1
        ),
        expected_source_group_count=_exact_int(
            adapter["source_group_count"], label="adapter source group count", minimum=1
        ),
        expected_role_group_count=_exact_int(
            adapter["role_group_count"], label="adapter role group count", minimum=1
        ),
        assignment_set_sha256=_sha256(evidence["assignment_set_sha256"], label="assignment set"),
        all_projected_case_set_sha256=_sha256(
            evidence["all_projected_case_set_sha256"], label="projected case set"
        ),
        development_case_set_sha256=_sha256(
            evidence["development_case_set_sha256"], label="development case set"
        ),
        holdout_case_set_sha256=_sha256(
            evidence["holdout_case_set_sha256"], label="holdout case set"
        ),
        holdout_group_set_sha256=_sha256(
            evidence["holdout_group_set_sha256"], label="holdout group set"
        ),
        holdout_selection_commitment_sha256=_sha256(
            evidence["holdout_selection_commitment_sha256"], label="holdout selection commitment"
        ),
        holdout_label_commitment_sha256=_sha256(
            evidence["holdout_label_commitment_sha256"], label="holdout label commitment"
        ),
        role_group_counts=role_group_counts,
        role_case_counts=role_case_counts,
        nonclaims=nonclaims,
    )


def _assignment_rank(role: str, group_ref: str) -> str:
    return _semantic_sha256(
        {
            "dataset_id": _DATASET_ID,
            "policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
            "role": role,
            "role_group_ref": group_ref,
        }
    )


def _subset_objective(
    selected: frozenset[str],
    *,
    counts: Mapping[str, tuple[int, int]],
    role: str,
    target_clean: int,
    target_degraded: int,
) -> tuple[int, int, tuple[str, ...]]:
    clean = sum(counts[group][0] for group in selected)
    degraded = sum(counts[group][1] for group in selected)
    return (
        abs(clean - target_clean) + abs(degraded - target_degraded),
        abs((clean + degraded) - (target_clean + target_degraded)),
        tuple(sorted(_assignment_rank(role, group) for group in selected)),
    )


def _balanced_subset(
    available: frozenset[str],
    *,
    counts: Mapping[str, tuple[int, int]],
    role: str,
    size: int,
    target_clean: int,
    target_degraded: int,
) -> frozenset[str]:
    selected = frozenset(
        sorted(available, key=lambda group: (_assignment_rank(role, group), group))[:size]
    )
    while True:
        current = _subset_objective(
            selected,
            counts=counts,
            role=role,
            target_clean=target_clean,
            target_degraded=target_degraded,
        )
        best = selected
        best_objective = current
        for outgoing in sorted(selected):
            for incoming in sorted(available - selected):
                candidate = frozenset((selected - {outgoing}) | {incoming})
                objective = _subset_objective(
                    candidate,
                    counts=counts,
                    role=role,
                    target_clean=target_clean,
                    target_degraded=target_degraded,
                )
                if objective < best_objective:
                    best = candidate
                    best_objective = objective
        if best == selected:
            return selected
        selected = best


def _adapter_cases(
    adapter: Mapping[str, object],
    *,
    policy: PureDocBenchRoleAuthorityPolicyV1,
) -> tuple[list[dict[str, object]], dict[str, tuple[int, int]]]:
    if (
        adapter.get("adapter_id") != P6_Q01_PUREDOCBENCH_ADAPTER_ID
        or adapter.get("dataset_id") != _DATASET_ID
        or adapter.get("hf_revision") != _HF_REVISION
        or adapter.get("policy_sha256") != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
        or adapter.get("manifest_sha256") != policy.adapter_manifest_sha256
        or adapter.get("case_set_sha256") != policy.adapter_case_set_sha256
        or adapter.get("case_count") != policy.expected_case_count
        or adapter.get("source_group_count") != policy.expected_source_group_count
        or adapter.get("provider_executed") is not False
        or adapter.get("authority_granted") is not False
    ):
        raise PureDocBenchRoleAuthorityValidationError("adapter binding drifted")
    role_assignment = _mapping(adapter.get("role_assignment"), label="adapter role assignment")
    if role_assignment != {
        "assigned_case_count": 0,
        "assignment_status": "not_assigned_pending_role_authority_gate",
        "required_roles": list(_ROLES),
        "role_group_count": policy.expected_role_group_count,
        "track_siblings_must_share_role": True,
    }:
        raise PureDocBenchRoleAuthorityValidationError("adapter role boundary drifted")
    cases = [
        _mapping(item, label=f"adapter cases[{index}]")
        for index, item in enumerate(_sequence(adapter.get("cases"), label="adapter cases"))
    ]
    if len(cases) != policy.expected_case_count:
        raise PureDocBenchRoleAuthorityValidationError("adapter case count drifted")
    group_counts: dict[str, Counter[str]] = defaultdict(Counter)
    source_roles: dict[str, set[str]] = defaultdict(set)
    for case in cases:
        group = _sha256(case.get("role_group_ref"), label="case role_group_ref")
        source = _sha256(case.get("source_group_ref"), label="case source_group_ref")
        slices = _sequence(case.get("slice_candidates"), label="case slice candidates")
        if slices not in (["clean"], ["degraded"]):
            raise PureDocBenchRoleAuthorityValidationError("adapter slice candidate drifted")
        slice_id = cast("str", slices[0])
        group_counts[group][slice_id] += 1
        source_roles[source].add(group)
    if (
        len(group_counts) != policy.expected_role_group_count
        or len(source_roles) != policy.expected_source_group_count
        or any(len(groups) != 1 for groups in source_roles.values())
    ):
        raise PureDocBenchRoleAuthorityValidationError("adapter role grouping drifted")
    normalized_counts = {
        group: (counts["clean"], counts["degraded"]) for group, counts in group_counts.items()
    }
    if any(clean < 1 or degraded < 1 for clean, degraded in normalized_counts.values()):
        raise PureDocBenchRoleAuthorityValidationError(
            "every role group must contain clean and degraded candidates"
        )
    return cases, normalized_counts


def _derive_role_authority_manifest(
    adapter: Mapping[str, object],
    *,
    policy: PureDocBenchRoleAuthorityPolicyV1,
) -> dict[str, object]:
    cases, counts = _adapter_cases(adapter, policy=policy)
    groups = frozenset(counts)
    total_clean = sum(value[0] for value in counts.values())
    total_degraded = sum(value[1] for value in counts.values())
    target_clean = round(total_clean * policy.group_count("holdout") / len(groups))
    target_degraded = round(total_degraded * policy.group_count("holdout") / len(groups))
    holdout = _balanced_subset(
        groups,
        counts=counts,
        role="holdout",
        size=policy.group_count("holdout"),
        target_clean=target_clean,
        target_degraded=target_degraded,
    )
    remaining = groups - holdout
    calibration = _balanced_subset(
        remaining,
        counts=counts,
        role="calibration",
        size=policy.group_count("calibration"),
        target_clean=round(total_clean * policy.group_count("calibration") / len(groups)),
        target_degraded=round(total_degraded * policy.group_count("calibration") / len(groups)),
    )
    candidate = remaining - calibration
    role_groups = {
        "calibration": calibration,
        "candidate": candidate,
        "holdout": holdout,
    }
    role_by_group = {
        group: role for role, selected_groups in role_groups.items() for group in selected_groups
    }
    assignments = [
        {
            "clean_case_count": counts[group][0],
            "degraded_case_count": counts[group][1],
            "evaluation_role": role_by_group[group],
            "role_group_ref": group,
        }
        for group in sorted(groups)
    ]
    projected: list[dict[str, object]] = []
    for case in cases:
        group = _sha256(case.get("role_group_ref"), label="case role_group_ref")
        input_descriptor = _mapping(case.get("input"), label="case input")
        truth_descriptor = _mapping(case.get("ground_truth"), label="case ground truth")
        projected.append(
            {
                "case_id": _sha256(case.get("case_id"), label="case_id"),
                "classifier_evidence_kind": _string(
                    case.get("classifier_evidence_kind"), label="classifier evidence kind"
                ),
                "classifier_evidence_sha256": _sha256(
                    case.get("classifier_evidence_sha256"), label="classifier evidence sha256"
                ),
                "evaluation_role": role_by_group[group],
                "ground_truth_sha256": _sha256(
                    truth_descriptor.get("sha256"), label="ground truth sha256"
                ),
                "input_sha256": _sha256(input_descriptor.get("sha256"), label="input sha256"),
                "input_track": _string(input_descriptor.get("track"), label="input track"),
                "role_group_ref": group,
                "slice_candidates": list(
                    _sequence(case.get("slice_candidates"), label="slice candidates")
                ),
                "source_case_ref": _sha256(case.get("source_case_ref"), label="source_case_ref"),
                "source_group_ref": _sha256(case.get("source_group_ref"), label="source_group_ref"),
            }
        )
    role_index = {role: index for index, role in enumerate(_ROLES)}
    projected.sort(
        key=lambda case: (
            role_index[cast("str", case["evaluation_role"])],
            cast("str", case["case_id"]),
        )
    )
    development = [case for case in projected if case["evaluation_role"] in _DEVELOPMENT_ROLES]
    holdout_cases = [case for case in projected if case["evaluation_role"] == "holdout"]
    holdout_groups = [item for item in assignments if item["evaluation_role"] == "holdout"]
    selection_rows = [
        {
            "case_id": case["case_id"],
            "evaluation_role": "holdout",
            "input_sha256": case["input_sha256"],
            "role_group_ref": case["role_group_ref"],
            "source_case_ref": case["source_case_ref"],
            "source_group_ref": case["source_group_ref"],
        }
        for case in holdout_cases
    ]
    label_rows = [
        {
            "case_id": case["case_id"],
            "classifier_evidence_kind": case["classifier_evidence_kind"],
            "classifier_evidence_sha256": case["classifier_evidence_sha256"],
            "evaluation_role": "holdout",
            "ground_truth_sha256": case["ground_truth_sha256"],
            "slice_candidates": case["slice_candidates"],
        }
        for case in holdout_cases
    ]
    observed_role_group_counts = Counter(role_by_group.values())
    observed_role_case_counts = {
        role: {
            "clean": sum(counts[group][0] for group in selected),
            "degraded": sum(counts[group][1] for group in selected),
            "total": sum(sum(counts[group]) for group in selected),
        }
        for role, selected in role_groups.items()
    }
    holdout_selection_commitment_sha256 = _semantic_sha256(
        {
            "adapter_case_set_sha256": policy.adapter_case_set_sha256,
            "assignment_policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
            "commitment_domain": "puredocbench_holdout_selection_v1",
            "rows": selection_rows,
        }
    )
    holdout_label_commitment_sha256 = _semantic_sha256(
        {
            "assignment_policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
            "classifier_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
            "commitment_domain": "puredocbench_holdout_labels_v1",
            "selection_commitment_sha256": holdout_selection_commitment_sha256,
            "rows": label_rows,
        }
    )
    observed = {
        "all_projected_case_set_sha256": _semantic_sha256(projected),
        "assignment_set_sha256": _semantic_sha256(assignments),
        "development_case_set_sha256": _semantic_sha256(development),
        "holdout_case_set_sha256": _semantic_sha256(holdout_cases),
        "holdout_group_set_sha256": _semantic_sha256(holdout_groups),
        "holdout_selection_commitment_sha256": holdout_selection_commitment_sha256,
        "holdout_label_commitment_sha256": holdout_label_commitment_sha256,
    }
    expected = {
        "all_projected_case_set_sha256": policy.all_projected_case_set_sha256,
        "assignment_set_sha256": policy.assignment_set_sha256,
        "development_case_set_sha256": policy.development_case_set_sha256,
        "holdout_case_set_sha256": policy.holdout_case_set_sha256,
        "holdout_group_set_sha256": policy.holdout_group_set_sha256,
        "holdout_selection_commitment_sha256": policy.holdout_selection_commitment_sha256,
        "holdout_label_commitment_sha256": policy.holdout_label_commitment_sha256,
    }
    if observed != expected:
        raise PureDocBenchRoleAuthorityValidationError(
            "role assignment evidence drifted from fixed policy"
        )
    if dict(observed_role_group_counts) != dict(policy.role_group_counts) or any(
        observed_role_case_counts[role] != policy.case_counts(role) for role in _ROLES
    ):
        raise PureDocBenchRoleAuthorityValidationError("role assignment counts drifted")
    holdout_counts = observed_role_case_counts["holdout"]
    manifest: dict[str, object] = {
        "adapter_binding": {
            "adapter_case_set_sha256": policy.adapter_case_set_sha256,
            "adapter_id": P6_Q01_PUREDOCBENCH_ADAPTER_ID,
            "adapter_manifest_sha256": policy.adapter_manifest_sha256,
            "adapter_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
            "case_count": policy.expected_case_count,
            "role_group_count": policy.expected_role_group_count,
            "source_group_count": policy.expected_source_group_count,
        },
        "assignment": {
            "assigned_case_count": policy.expected_case_count,
            "assigned_group_count": policy.expected_role_group_count,
            "assignment_policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
            "assignment_set_sha256": policy.assignment_set_sha256,
            "assignment_unit": "role_group_ref",
            "page_level_random_split_allowed": False,
            "role_case_counts": observed_role_case_counts,
            "role_group_counts": dict(policy.role_group_counts),
            "track_siblings_share_role": True,
            "unassigned_case_count": 0,
            "unassigned_group_count": 0,
        },
        "dataset_id": _DATASET_ID,
        "development_membership": {
            "case_count": len(development),
            "case_set_sha256": policy.development_case_set_sha256,
            "cases": development,
            "group_count": sum(policy.group_count(role) for role in _DEVELOPMENT_ROLES),
            "roles": list(_DEVELOPMENT_ROLES),
        },
        "gate_id": P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_GATE_ID,
        "ground_truth_content_persisted": False,
        "hf_revision": _HF_REVISION,
        "holdout_commitment": {
            "case_count": holdout_counts["total"],
            "case_counts": {
                "clean": holdout_counts["clean"],
                "degraded": holdout_counts["degraded"],
            },
            "case_set_sha256": policy.holdout_case_set_sha256,
            "count_visibility": "count_and_hash_only_before_release_authorization",
            "evaluation_role": "holdout",
            "ground_truth_access_allowed": False,
            "group_count": policy.group_count("holdout"),
            "group_set_sha256": policy.holdout_group_set_sha256,
            "independent_custody_claimed": False,
            "label_commitment_sha256": policy.holdout_label_commitment_sha256,
            "membership_persisted": False,
            "provider_evaluation_allowed": False,
            "release_authorization_required": True,
            "selection_commitment_sha256": policy.holdout_selection_commitment_sha256,
        },
        "nonclaims": list(policy.nonclaims),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_authority_status": "role_groups_assigned_holdout_committed",
        "schema_version": P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_SCHEMA,
        "slice_authority_status": "pending_clean_degraded_reconciliation",
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _semantic_sha256(manifest)
    return _validate_manifest(manifest, policy=policy)


def _reject_forbidden_keys(value: object) -> None:
    if isinstance(value, dict):
        payload = cast("dict[object, object]", value)
        for key, nested in payload.items():
            if not isinstance(key, str):
                raise PureDocBenchRoleAuthorityValidationError(
                    "role authority object key must be a string"
                )
            if key.lower() in _FORBIDDEN_KEYS:
                raise PureDocBenchRoleAuthorityValidationError(
                    f"forbidden role authority field: {key}"
                )
            _reject_forbidden_keys(nested)
    elif isinstance(value, list):
        for nested in cast("list[object]", value):
            _reject_forbidden_keys(nested)


def _validate_manifest(
    value: Mapping[str, object],
    *,
    policy: PureDocBenchRoleAuthorityPolicyV1,
) -> dict[str, object]:
    payload = dict(value)
    _reject_forbidden_keys(payload)
    expected_keys = frozenset(
        {
            "adapter_binding",
            "assignment",
            "dataset_id",
            "development_membership",
            "gate_id",
            "ground_truth_content_persisted",
            "hf_revision",
            "holdout_commitment",
            "manifest_sha256",
            "nonclaims",
            "policy_sha256",
            "provider_executed",
            "public_artifact_allowed",
            "role_authority_status",
            "schema_version",
            "slice_authority_status",
            "source_verified",
        }
    )
    _exact_keys(payload, expected_keys, label="role authority manifest")
    if (
        payload["schema_version"] != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_SCHEMA
        or payload["gate_id"] != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_GATE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["hf_revision"] != _HF_REVISION
        or payload["policy_sha256"] != policy.policy_sha256
        or payload["provider_executed"] is not False
        or payload["public_artifact_allowed"] is not False
        or payload["ground_truth_content_persisted"] is not False
        or payload["source_verified"] is not True
        or payload["role_authority_status"] != "role_groups_assigned_holdout_committed"
        or payload["slice_authority_status"] != "pending_clean_degraded_reconciliation"
        or tuple(_sequence(payload["nonclaims"], label="nonclaims")) != policy.nonclaims
    ):
        raise PureDocBenchRoleAuthorityValidationError("role authority manifest boundary drifted")
    adapter = _mapping(payload["adapter_binding"], label="adapter binding")
    expected_adapter = {
        "adapter_case_set_sha256": policy.adapter_case_set_sha256,
        "adapter_id": P6_Q01_PUREDOCBENCH_ADAPTER_ID,
        "adapter_manifest_sha256": policy.adapter_manifest_sha256,
        "adapter_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "case_count": policy.expected_case_count,
        "role_group_count": policy.expected_role_group_count,
        "source_group_count": policy.expected_source_group_count,
    }
    if adapter != expected_adapter:
        raise PureDocBenchRoleAuthorityValidationError("adapter binding summary drifted")
    assignment = _mapping(payload["assignment"], label="assignment")
    expected_assignment = {
        "assigned_case_count": policy.expected_case_count,
        "assigned_group_count": policy.expected_role_group_count,
        "assignment_policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
        "assignment_set_sha256": policy.assignment_set_sha256,
        "assignment_unit": "role_group_ref",
        "page_level_random_split_allowed": False,
        "role_case_counts": {role: policy.case_counts(role) for role in _ROLES},
        "role_group_counts": dict(policy.role_group_counts),
        "track_siblings_share_role": True,
        "unassigned_case_count": 0,
        "unassigned_group_count": 0,
    }
    if assignment != expected_assignment:
        raise PureDocBenchRoleAuthorityValidationError("role assignment summary drifted")
    development = _mapping(payload["development_membership"], label="development membership")
    _exact_keys(
        development,
        frozenset({"case_count", "case_set_sha256", "cases", "group_count", "roles"}),
        label="development membership",
    )
    development_cases = [
        _mapping(item, label="development case")
        for item in _sequence(development.get("cases"), label="development cases")
    ]
    if (
        development.get("case_count") != len(development_cases)
        or development.get("case_set_sha256") != policy.development_case_set_sha256
        or _semantic_sha256(development_cases) != policy.development_case_set_sha256
        or development.get("roles") != list(_DEVELOPMENT_ROLES)
        or development.get("group_count")
        != sum(policy.group_count(role) for role in _DEVELOPMENT_ROLES)
    ):
        raise PureDocBenchRoleAuthorityValidationError("development membership drifted")
    seen_case_ids: set[str] = set()
    source_roles: dict[str, tuple[str, str]] = {}
    groups_by_role: dict[str, set[str]] = defaultdict(set)
    case_counts_by_role: dict[str, Counter[str]] = defaultdict(Counter)
    observed_order: list[tuple[int, str]] = []
    role_index = {role: index for index, role in enumerate(_ROLES)}
    expected_case_keys = frozenset(
        {
            "case_id",
            "classifier_evidence_kind",
            "classifier_evidence_sha256",
            "evaluation_role",
            "ground_truth_sha256",
            "input_sha256",
            "input_track",
            "role_group_ref",
            "slice_candidates",
            "source_case_ref",
            "source_group_ref",
        }
    )
    for case in development_cases:
        _exact_keys(case, expected_case_keys, label="development case")
        role = _string(case.get("evaluation_role"), label="development role")
        if role not in _DEVELOPMENT_ROLES:
            raise PureDocBenchRoleAuthorityValidationError("holdout membership was persisted")
        source = _sha256(case.get("source_group_ref"), label="source group ref")
        group = _sha256(case.get("role_group_ref"), label="role group ref")
        case_id = _sha256(case.get("case_id"), label="case id")
        if case_id in seen_case_ids:
            raise PureDocBenchRoleAuthorityValidationError("development case ID is duplicated")
        seen_case_ids.add(case_id)
        previous = source_roles.setdefault(source, (group, role))
        if previous != (group, role):
            raise PureDocBenchRoleAuthorityValidationError("source siblings cross roles or groups")
        _sha256(case.get("input_sha256"), label="input sha256")
        _sha256(case.get("ground_truth_sha256"), label="ground truth sha256")
        _sha256(case.get("source_case_ref"), label="source case ref")
        _sha256(case.get("classifier_evidence_sha256"), label="classifier evidence sha256")
        _string(case.get("classifier_evidence_kind"), label="classifier evidence kind")
        track = _string(case.get("input_track"), label="input track")
        slices = _sequence(case.get("slice_candidates"), label="slice candidates")
        if track == "clean":
            expected_slice = "clean"
        elif track == "real_degraded":
            expected_slice = "degraded"
        else:
            raise PureDocBenchRoleAuthorityValidationError("development input track drifted")
        if slices != [expected_slice]:
            raise PureDocBenchRoleAuthorityValidationError("development slice label drifted")
        groups_by_role[role].add(group)
        case_counts_by_role[role][expected_slice] += 1
        observed_order.append((role_index[role], case_id))
    if observed_order != sorted(observed_order):
        raise PureDocBenchRoleAuthorityValidationError("development case order drifted")
    if groups_by_role["calibration"] & groups_by_role["candidate"]:
        raise PureDocBenchRoleAuthorityValidationError("development role groups overlap")
    for role in _DEVELOPMENT_ROLES:
        expected_counts = policy.case_counts(role)
        if (
            len(groups_by_role[role]) != policy.group_count(role)
            or case_counts_by_role[role]["clean"] != expected_counts["clean"]
            or case_counts_by_role[role]["degraded"] != expected_counts["degraded"]
            or sum(case_counts_by_role[role].values()) != expected_counts["total"]
        ):
            raise PureDocBenchRoleAuthorityValidationError(f"{role} counts drifted")
    holdout = _mapping(payload["holdout_commitment"], label="holdout commitment")
    _exact_keys(
        holdout,
        frozenset(
            {
                "case_count",
                "case_counts",
                "case_set_sha256",
                "count_visibility",
                "evaluation_role",
                "ground_truth_access_allowed",
                "group_count",
                "group_set_sha256",
                "independent_custody_claimed",
                "label_commitment_sha256",
                "membership_persisted",
                "provider_evaluation_allowed",
                "release_authorization_required",
                "selection_commitment_sha256",
            }
        ),
        label="holdout commitment",
    )
    expected_holdout_counts = policy.case_counts("holdout")
    if (
        holdout.get("membership_persisted") is not False
        or holdout.get("ground_truth_access_allowed") is not False
        or holdout.get("provider_evaluation_allowed") is not False
        or holdout.get("independent_custody_claimed") is not False
        or holdout.get("case_count") != expected_holdout_counts["total"]
        or holdout.get("group_count") != policy.group_count("holdout")
        or holdout.get("evaluation_role") != "holdout"
        or holdout.get("count_visibility") != "count_and_hash_only_before_release_authorization"
        or holdout.get("release_authorization_required") is not True
        or holdout.get("case_counts")
        != {
            "clean": expected_holdout_counts["clean"],
            "degraded": expected_holdout_counts["degraded"],
        }
        or holdout.get("case_set_sha256") != policy.holdout_case_set_sha256
        or holdout.get("group_set_sha256") != policy.holdout_group_set_sha256
        or holdout.get("selection_commitment_sha256") != policy.holdout_selection_commitment_sha256
        or holdout.get("label_commitment_sha256") != policy.holdout_label_commitment_sha256
        or holdout.get("selection_commitment_sha256") == holdout.get("label_commitment_sha256")
    ):
        raise PureDocBenchRoleAuthorityValidationError("holdout commitment drifted")
    unsigned = dict(payload)
    manifest_sha256 = _sha256(unsigned.pop("manifest_sha256"), label="manifest sha256")
    if manifest_sha256 != _semantic_sha256(unsigned):
        raise PureDocBenchRoleAuthorityValidationError("role authority manifest seal drifted")
    return payload


def run_puredocbench_role_authority_test_seam_v1(
    *,
    adapter_manifest: Mapping[str, object],
    policy: PureDocBenchRoleAuthorityPolicyV1,
) -> dict[str, object]:
    return _derive_role_authority_manifest(adapter_manifest, policy=policy)


def select_balanced_puredocbench_role_groups_test_seam_v1(
    group_counts: Mapping[str, tuple[int, int]],
    *,
    role: str,
    size: int,
    target_clean: int,
    target_degraded: int,
) -> frozenset[str]:
    return _balanced_subset(
        frozenset(group_counts),
        counts=group_counts,
        role=role,
        size=size,
        target_clean=target_clean,
        target_degraded=target_degraded,
    )


def run_puredocbench_role_authority_v1() -> dict[str, object]:
    try:
        adapter = validate_puredocbench_adapter_classifier_manifest_v1(
            run_puredocbench_adapter_classifier_v1()
        )
    except ValueError as exc:
        raise PureDocBenchRoleAuthorityValidationError(
            "PureDocBench adapter failed source verification"
        ) from exc
    return _derive_role_authority_manifest(
        adapter,
        policy=load_puredocbench_role_authority_policy_v1(),
    )


def validate_puredocbench_role_authority_manifest_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    return _validate_manifest(value, policy=load_puredocbench_role_authority_policy_v1())


def validate_puredocbench_role_authority_manifest_test_seam_v1(
    value: Mapping[str, object],
    *,
    policy: PureDocBenchRoleAuthorityPolicyV1,
) -> dict[str, object]:
    return _validate_manifest(value, policy=policy)


def verify_puredocbench_role_authority_manifest_v1(*, manifest_path: Path) -> dict[str, object]:
    try:
        data = manifest_path.read_bytes()
    except OSError as exc:
        raise PureDocBenchRoleAuthorityValidationError(
            "persisted role authority manifest is unavailable"
        ) from exc
    if len(data) > _MAX_MANIFEST_BYTES:
        raise PureDocBenchRoleAuthorityValidationError("role authority manifest is oversized")
    persisted = _decode_json(data, label="persisted role authority manifest")
    validated = validate_puredocbench_role_authority_manifest_v1(persisted)
    rebuilt = run_puredocbench_role_authority_v1()
    if validated != rebuilt or data != _canonical_json_bytes(rebuilt):
        raise PureDocBenchRoleAuthorityValidationError(
            "persisted role authority manifest differs from source reconstruction"
        )
    return validated


def _is_link_like(path: Path) -> bool:
    try:
        return path.is_symlink() or (hasattr(path, "is_junction") and path.is_junction())
    except OSError:
        return True


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.exists() and _is_link_like(current):
            return True
        if current.parent == current:
            return False
        current = current.parent


def _directory_identity(path: Path) -> tuple[int, int]:
    try:
        stat = path.stat(follow_symlinks=False)
    except OSError as exc:
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority output parent is unavailable"
        ) from exc
    if not path.is_dir() or _is_link_like(path):
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority output parent must be a non-linked directory"
        )
    return stat.st_dev, stat.st_ino


def _file_identity(path: Path, *, label: str) -> tuple[int, int]:
    try:
        stat = path.stat(follow_symlinks=False)
    except OSError as exc:
        raise PureDocBenchRoleAuthorityValidationError(f"{label} is unavailable") from exc
    if not path.is_file() or _is_link_like(path):
        raise PureDocBenchRoleAuthorityValidationError(f"{label} must be a non-linked file")
    return stat.st_dev, stat.st_ino


def _is_within(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def _validate_output_boundary(output: Path) -> None:
    if _path_has_link_component(output) or output.exists() or _is_link_like(output):
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority output must be a new non-linked file"
        )
    resolved = output.resolve(strict=False)
    protected = (
        Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT).resolve(strict=False),
        Path(P6_Q01_PUREDOCBENCH_PARTS_ROOT).resolve(strict=False),
        P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH.parent.resolve(strict=True),
    )
    if any(_is_within(resolved, root) for root in protected):
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority output must not contaminate source or control-plane assets"
        )


def _unlink_with_retry(path: Path, *, missing_ok: bool) -> None:
    last_error: OSError | None = None
    for attempt in range(7):
        try:
            path.unlink(missing_ok=missing_ok)
            return
        except OSError as exc:
            last_error = exc
            if attempt < 6:
                time.sleep(0.01 * (2**attempt))
    raise PureDocBenchRoleAuthorityValidationError(
        "role authority temporary cleanup failed"
    ) from last_error


def write_puredocbench_role_authority_manifest_v1(*, output_path: Path) -> dict[str, object]:
    output = output_path.absolute()
    _validate_output_boundary(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    _validate_output_boundary(output)
    parent_identity = _directory_identity(output.parent)
    manifest = run_puredocbench_role_authority_v1()
    _validate_output_boundary(output)
    if _directory_identity(output.parent) != parent_identity:
        raise PureDocBenchRoleAuthorityValidationError(
            "role authority output boundary changed during source verification"
        )
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".tmp", dir=output.parent
    )
    temporary = Path(temporary_name)
    temporary_identity: tuple[int, int] | None = None
    published = False
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(_canonical_json_bytes(manifest))
            stream.flush()
            os.fsync(stream.fileno())
        temporary_identity = _file_identity(temporary, label="temporary role authority manifest")
        persisted = _decode_json(temporary.read_bytes(), label="temporary role authority manifest")
        if (
            _validate_manifest(persisted, policy=load_puredocbench_role_authority_policy_v1())
            != manifest
        ):
            raise PureDocBenchRoleAuthorityValidationError(
                "temporary role authority manifest changed before publication"
            )
        _validate_output_boundary(output)
        if (
            _directory_identity(output.parent) != parent_identity
            or _file_identity(temporary, label="temporary role authority manifest")
            != temporary_identity
        ):
            raise PureDocBenchRoleAuthorityValidationError(
                "role authority output boundary changed before publication"
            )
        os.link(temporary, output)
        published = True
        if (
            _file_identity(output, label="published role authority manifest") != temporary_identity
            or _directory_identity(output.parent) != parent_identity
        ):
            raise PureDocBenchRoleAuthorityValidationError(
                "published role authority output identity drifted"
            )
    except Exception:
        _unlink_with_retry(temporary, missing_ok=True)
        if published:
            _unlink_with_retry(output, missing_ok=True)
        raise
    try:
        _unlink_with_retry(temporary, missing_ok=True)
    except PureDocBenchRoleAuthorityValidationError as exc:
        raise PureDocBenchRoleAuthorityCommittedCleanupError(
            output_path=output,
            manifest_sha256=cast("str", manifest["manifest_sha256"]),
        ) from exc
    try:
        data = output.read_bytes()
    except OSError as exc:
        raise PureDocBenchRoleAuthorityValidationError(
            "published role authority manifest is unavailable"
        ) from exc
    if data != _canonical_json_bytes(manifest):
        raise PureDocBenchRoleAuthorityValidationError(
            "published role authority manifest changed after publication"
        )
    return manifest


__all__ = [
    "P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_GATE_ID",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_SCHEMA",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SCHEMA",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256",
    "PureDocBenchRoleAuthorityPolicyV1",
    "PureDocBenchRoleAuthorityCommittedCleanupError",
    "PureDocBenchRoleAuthorityValidationError",
    "load_puredocbench_role_authority_policy_v1",
    "run_puredocbench_role_authority_test_seam_v1",
    "select_balanced_puredocbench_role_groups_test_seam_v1",
    "run_puredocbench_role_authority_v1",
    "validate_puredocbench_role_authority_manifest_v1",
    "validate_puredocbench_role_authority_manifest_test_seam_v1",
    "verify_puredocbench_role_authority_manifest_v1",
    "write_puredocbench_role_authority_manifest_v1",
]

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tempfile
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Mapping, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_adapter_classifier import (
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
    ScanAuthorityReplacementAdapterClassifierValidationError,
    run_scan_authority_replacement_adapter_classifier_v1,
    validate_scan_authority_replacement_adapter_classifier_manifest_v1,
)

P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ROLE-AUTHORITY01"
)
P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_role_authority_policy_v1"
)
P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_role_authority_manifest_v1"
)
P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_scan_authority_replacement_role_authority_policy.json"
)
P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256: Final[str] = (
    "5d99846da492de25d32b4cda699d3a24d7ceaa9bc861e23d119006d5be4d47aa"
)
P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID: Final[str] = (
    "p6-q01-scan-work-group-sha256-rank-v1"
)

_DATASET_ID: Final[str] = "ocr-d-gt-vd-sbb"
_RELEASE_VERSION: Final[str] = "1"
_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate", "holdout")
_DEVELOPMENT_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate")
_MAX_POLICY_BYTES: Final[int] = 128 * 1024
_MAX_MANIFEST_BYTES: Final[int] = 2 * 1024 * 1024
_UNLINK_RETRY_DELAYS_SECONDS: Final[tuple[float, ...]] = (0.01, 0.02, 0.04, 0.08, 0.16, 0.2)
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_CASE_ID_RE: Final[re.Pattern[str]] = re.compile(r"ocrd-sbb-[0-9a-f]{24}")
_WORK_GROUP_REF_RE: Final[re.Pattern[str]] = re.compile(r"work:[0-9a-f]{32}")
_EXPECTED_ADAPTER_CASE_SET_SHA256: Final[str] = (
    "4d9b42783bf0ccd2efdcb106c045e7a95514e64c7e68eca74a24ead4087cff99"
)
_EXPECTED_ADAPTER_MANIFEST_SHA256: Final[str] = (
    "dab98ecb98c39b7e65a48a79977f50bfb099b2e91d6993591fda849b0db6ed2d"
)
_EXPECTED_CASE_COUNT: Final[int] = 348
_EXPECTED_WORK_GROUP_COUNT: Final[int] = 67
_EXPECTED_ROLE_GROUP_COUNTS: Final[dict[str, int]] = {
    "calibration": 10,
    "candidate": 47,
    "holdout": 10,
}
_EXPECTED_ROLE_CASE_COUNTS: Final[dict[str, int]] = {
    "calibration": 75,
    "candidate": 188,
    "holdout": 85,
}
_NONCLAIMS: Final[tuple[str, ...]] = (
    "scan_slice_authority_reconciliation_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "sealed_holdout_evaluation_not_claimed",
    "independent_holdout_custody_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_FORBIDDEN_PERSISTED_KEYS: Final[frozenset[str]] = frozenset(
    {
        "absolute_path",
        "api_key",
        "authorization",
        "cookie",
        "ground_truth_text",
        "password",
        "private_key",
        "provider_error",
        "provider_output",
        "provider_response",
        "raw_backend_evidence",
        "secret",
        "token",
    }
)


class ScanAuthorityReplacementRoleAuthorityValidationError(ValueError):
    """Raised when the scan work-group role authority fails closed."""


@dataclass(frozen=True, slots=True)
class ScanAuthorityReplacementRoleAuthorityPolicyV1:
    policy_sha256: str
    adapter_case_set_sha256: str
    adapter_manifest_sha256: str
    expected_case_count: int
    expected_work_group_count: int
    role_group_counts: tuple[tuple[str, int], ...]
    role_case_counts: tuple[tuple[str, int], ...]
    assignment_set_sha256: str
    development_case_set_sha256: str
    holdout_case_set_sha256: str
    holdout_group_set_sha256: str
    all_projected_case_set_sha256: str
    nonclaims: tuple[str, ...]

    def role_group_count(self, role: str) -> int:
        return _count_for_role(self.role_group_counts, role, label="role_group_counts")

    def role_case_count(self, role: str) -> int:
        return _count_for_role(self.role_case_counts, role, label="role_case_counts")


@dataclass(frozen=True, slots=True)
class _FileSnapshot:
    data: bytes
    size: int
    sha256: str


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if _is_link_like(current):
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _unlink_with_transient_access_retry(
    path: Path,
    *,
    label: str,
    missing_ok: bool,
) -> None:
    attempt = 0
    while True:
        try:
            path.unlink(missing_ok=missing_ok)
        except PermissionError as exc:
            if attempt >= len(_UNLINK_RETRY_DELAYS_SECONDS):
                raise ScanAuthorityReplacementRoleAuthorityValidationError(
                    f"{label} remained access denied"
                ) from exc
            time.sleep(_UNLINK_RETRY_DELAYS_SECONDS[attempt])
            attempt += 1
        except OSError as exc:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} failed") from exc
        else:
            return


def _rollback_promoted_output(*, temporary: Path, output: Path) -> None:
    try:
        if not (output.exists() or _is_link_like(output)):
            return
        if (
            _is_link_like(temporary)
            or _is_link_like(output)
            or not os.path.samefile(temporary, output)
        ):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority rollback output identity changed"
            )
    except ScanAuthorityReplacementRoleAuthorityValidationError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority rollback output identity is unavailable"
        ) from exc
    _unlink_with_transient_access_retry(
        output,
        label="role authority output rollback",
        missing_ok=True,
    )


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                f"JSON contains duplicate key: {key}"
            )
        result[key] = value
    return result


def _read_file_snapshot(path: Path, *, maximum: int, label: str) -> _FileSnapshot:
    try:
        if _is_link_like(path):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                f"{label} must not be linked"
            )
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
                or opened.st_size <= 0
                or opened.st_size > maximum
            ):
                raise ScanAuthorityReplacementRoleAuthorityValidationError(
                    f"{label} violates its bounded regular-file contract"
                )
            data = stream.read(maximum + 1)
            closed = os.fstat(stream.fileno())
            path_stat = path.stat()
    except ScanAuthorityReplacementRoleAuthorityValidationError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            f"{label} is unavailable"
        ) from exc
    if (
        len(data) > maximum
        or len(data) != opened.st_size
        or not os.path.samestat(opened, closed)
        or not os.path.samestat(closed, path_stat)
        or opened.st_size != closed.st_size
        or opened.st_mtime_ns != closed.st_mtime_ns
        or _is_link_like(path)
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} changed while reading")
    return _FileSnapshot(data=data, size=len(data), sha256=_sha256_bytes(data))


def _decode_json(snapshot: _FileSnapshot, *, label: str) -> dict[str, object]:
    try:
        value: object = json.loads(snapshot.data, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            f"{label} is not valid JSON"
        ) from exc
    return _mapping(value, label=label)


def _mapping(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} must be an object")
    mapping = cast("dict[object, object]", value)
    if any(not isinstance(key, str) for key in mapping):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} must have string keys")
    return cast("dict[str, object]", mapping)


def _array(value: object, *, label: str) -> list[object]:
    if not isinstance(value, list):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            f"{label} must be a bounded non-empty string"
        )
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            f"{label} must be lowercase SHA256"
        )
    return text


def _exact_int(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            f"{label} must be an integer >= {minimum}"
        )
    return value


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} keys drifted")


def _string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    items = tuple(_string(item, label=f"{label} item") for item in _array(value, label=label))
    if len(items) != len(set(items)):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} contains duplicates")
    return items


def _role_counts(value: object, *, label: str) -> tuple[tuple[str, int], ...]:
    mapping = _mapping(value, label=label)
    if tuple(mapping) != _ROLES:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(f"{label} role order drifted")
    return tuple(
        (role, _exact_int(mapping[role], label=f"{label}.{role}", minimum=1)) for role in _ROLES
    )


def _count_for_role(counts: tuple[tuple[str, int], ...], role: str, *, label: str) -> int:
    for observed_role, count in counts:
        if observed_role == role:
            return count
    raise ScanAuthorityReplacementRoleAuthorityValidationError(
        f"{label} lacks required role: {role}"
    )


def load_scan_authority_replacement_role_authority_policy_v1(
    path: Path = P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH,
) -> ScanAuthorityReplacementRoleAuthorityPolicyV1:
    snapshot = _read_file_snapshot(path, maximum=_MAX_POLICY_BYTES, label="role authority policy")
    if path == P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH and (
        snapshot.sha256 != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "checked-in role authority policy drifted"
        )
    payload = _decode_json(snapshot, label="role authority policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_binding",
                "assignment_policy",
                "dataset_id",
                "expected_evidence",
                "gate_id",
                "holdout_policy",
                "nonclaims",
                "public_artifact_allowed",
                "release_version",
                "schema_version",
            }
        ),
        label="role authority policy",
    )
    adapter = _mapping(payload["adapter_binding"], label="adapter_binding")
    _exact_keys(
        adapter,
        frozenset(
            {
                "adapter_case_set_sha256",
                "adapter_id",
                "adapter_manifest_sha256",
                "adapter_policy_sha256",
                "case_count",
                "work_group_count",
            }
        ),
        label="adapter_binding",
    )
    assignment = _mapping(payload["assignment_policy"], label="assignment_policy")
    _exact_keys(
        assignment,
        frozenset(
            {
                "assignment_unit",
                "ground_truth_content_used_for_rank",
                "page_level_random_split_allowed",
                "policy_id",
                "provider_facts_used_for_rank",
                "rank_input_fields",
                "role_group_counts",
                "role_order",
            }
        ),
        label="assignment_policy",
    )
    expected = _mapping(payload["expected_evidence"], label="expected_evidence")
    _exact_keys(
        expected,
        frozenset(
            {
                "all_projected_case_set_sha256",
                "assignment_set_sha256",
                "development_case_set_sha256",
                "holdout_case_set_sha256",
                "holdout_group_set_sha256",
                "role_case_counts",
            }
        ),
        label="expected_evidence",
    )
    holdout = _mapping(payload["holdout_policy"], label="holdout_policy")
    if holdout != {
        "count_visibility": "count_and_hash_only_before_release_authorization",
        "ground_truth_access_allowed": False,
        "independent_custody_claimed": False,
        "membership_persistence": "commitment_only_no_case_list",
        "provider_evaluation_allowed": False,
        "release_authorization_required": True,
    }:
        raise ScanAuthorityReplacementRoleAuthorityValidationError("holdout policy drifted")
    role_group_counts = _role_counts(assignment["role_group_counts"], label="role_group_counts")
    role_case_counts = _role_counts(expected["role_case_counts"], label="role_case_counts")
    if (
        payload["schema_version"] != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SCHEMA
        or payload["gate_id"] != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["release_version"] != _RELEASE_VERSION
        or payload["public_artifact_allowed"] is not False
        or _string_tuple(payload["nonclaims"], label="nonclaims") != _NONCLAIMS
        or adapter["adapter_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID
        or adapter["adapter_policy_sha256"]
        != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256
        or adapter["adapter_case_set_sha256"] != _EXPECTED_ADAPTER_CASE_SET_SHA256
        or adapter["adapter_manifest_sha256"] != _EXPECTED_ADAPTER_MANIFEST_SHA256
        or adapter["case_count"] != _EXPECTED_CASE_COUNT
        or adapter["work_group_count"] != _EXPECTED_WORK_GROUP_COUNT
        or assignment["assignment_unit"] != "work_group_ref"
        or assignment["policy_id"] != P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID
        or assignment["rank_input_fields"] != ["dataset_id", "policy_id", "work_group_ref"]
        or assignment["role_order"] != list(_ROLES)
        or assignment["page_level_random_split_allowed"] is not False
        or assignment["provider_facts_used_for_rank"] is not False
        or assignment["ground_truth_content_used_for_rank"] is not False
        or dict(role_group_counts) != _EXPECTED_ROLE_GROUP_COUNTS
        or dict(role_case_counts) != _EXPECTED_ROLE_CASE_COUNTS
        or sum(dict(role_group_counts).values()) != _EXPECTED_WORK_GROUP_COUNT
        or sum(dict(role_case_counts).values()) != _EXPECTED_CASE_COUNT
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority policy binding drifted"
        )
    return ScanAuthorityReplacementRoleAuthorityPolicyV1(
        policy_sha256=snapshot.sha256,
        adapter_case_set_sha256=_sha256(
            adapter["adapter_case_set_sha256"], label="adapter_case_set_sha256"
        ),
        adapter_manifest_sha256=_sha256(
            adapter["adapter_manifest_sha256"], label="adapter_manifest_sha256"
        ),
        expected_case_count=_exact_int(adapter["case_count"], label="case_count", minimum=1),
        expected_work_group_count=_exact_int(
            adapter["work_group_count"], label="work_group_count", minimum=1
        ),
        role_group_counts=role_group_counts,
        role_case_counts=role_case_counts,
        assignment_set_sha256=_sha256(
            expected["assignment_set_sha256"], label="assignment_set_sha256"
        ),
        development_case_set_sha256=_sha256(
            expected["development_case_set_sha256"], label="development_case_set_sha256"
        ),
        holdout_case_set_sha256=_sha256(
            expected["holdout_case_set_sha256"], label="holdout_case_set_sha256"
        ),
        holdout_group_set_sha256=_sha256(
            expected["holdout_group_set_sha256"], label="holdout_group_set_sha256"
        ),
        all_projected_case_set_sha256=_sha256(
            expected["all_projected_case_set_sha256"], label="all_projected_case_set_sha256"
        ),
        nonclaims=_NONCLAIMS,
    )


def _assignment_rank(work_group_ref: str) -> str:
    return _sha256_bytes(
        _canonical_json_bytes(
            {
                "dataset_id": _DATASET_ID,
                "policy_id": P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
                "work_group_ref": work_group_ref,
            }
        )
    )


def _adapter_binding(
    adapter: Mapping[str, object],
    *,
    policy: ScanAuthorityReplacementRoleAuthorityPolicyV1,
) -> tuple[list[dict[str, object]], dict[str, int]]:
    validated = validate_scan_authority_replacement_adapter_classifier_manifest_v1(adapter)
    role_assignment = _mapping(validated["role_assignment"], label="adapter role_assignment")
    if role_assignment != {
        "assigned_case_count": 0,
        "assignment_status": "deferred_to_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": list(_ROLES),
        "trusted_document_group_field": "work_group_ref",
        "unassigned_case_count": policy.expected_case_count,
    }:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "adapter role-assignment boundary drifted"
        )
    if (
        validated["adapter_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID
        or validated["dataset_id"] != _DATASET_ID
        or validated["release_version"] != _RELEASE_VERSION
        or validated["policy_sha256"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256
        or validated["case_set_sha256"] != policy.adapter_case_set_sha256
        or validated["manifest_sha256"] != policy.adapter_manifest_sha256
        or validated["case_count"] != policy.expected_case_count
        or validated["work_group_count"] != policy.expected_work_group_count
        or validated["source_verified"] is not True
        or validated["provider_executed"] is not False
        or validated["ground_truth_content_persisted"] is not False
        or validated["public_artifact_allowed"] is not False
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "accepted adapter binding drifted"
        )
    raw_group_counts = _mapping(validated["work_group_case_counts"], label="work_group_case_counts")
    group_counts: dict[str, int] = {}
    for group_ref, raw_count in raw_group_counts.items():
        if _WORK_GROUP_REF_RE.fullmatch(group_ref) is None:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "adapter work-group ref is invalid"
            )
        group_counts[group_ref] = _exact_int(
            raw_count, label=f"work_group_case_counts.{group_ref}", minimum=1
        )
    cases = [
        _mapping(item, label=f"adapter cases[{index}]")
        for index, item in enumerate(_array(validated["cases"], label="adapter cases"))
    ]
    observed = Counter(
        _string(case["work_group_ref"], label="case work_group_ref") for case in cases
    )
    if dict(observed) != group_counts:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "adapter cases do not close over work-group counts"
        )
    return cases, group_counts


def _derive_role_authority_manifest(
    adapter: Mapping[str, object],
    *,
    policy: ScanAuthorityReplacementRoleAuthorityPolicyV1,
) -> dict[str, object]:
    cases, group_counts = _adapter_binding(adapter, policy=policy)
    ordered_groups = sorted(group_counts, key=lambda value: (_assignment_rank(value), value))
    role_by_group: dict[str, str] = {}
    offset = 0
    for role in _ROLES:
        next_offset = offset + policy.role_group_count(role)
        for group_ref in ordered_groups[offset:next_offset]:
            role_by_group[group_ref] = role
        offset = next_offset
    if offset != len(ordered_groups) or len(role_by_group) != policy.expected_work_group_count:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role group allocation does not close over adapter groups"
        )
    assignments = [
        {
            "assignment_rank_sha256": _assignment_rank(group_ref),
            "case_count": group_counts[group_ref],
            "evaluation_role": role_by_group[group_ref],
            "work_group_ref": group_ref,
        }
        for group_ref in ordered_groups
    ]
    role_group_counts = Counter(role_by_group.values())
    role_case_counts = Counter(
        {
            role: sum(
                group_counts[group_ref]
                for group_ref in ordered_groups
                if role_by_group[group_ref] == role
            )
            for role in _ROLES
        }
    )
    if dict(role_group_counts) != dict(policy.role_group_counts) or dict(role_case_counts) != dict(
        policy.role_case_counts
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role assignment counts drifted from policy"
        )

    projected: list[dict[str, object]] = []
    for case in cases:
        group_ref = _string(case["work_group_ref"], label="case work_group_ref")
        role = role_by_group[group_ref]
        case_id = _string(case["case_id"], label="case_id")
        source_case_ref = _string(case["source_case_ref"], label="source_case_ref")
        if (
            _CASE_ID_RE.fullmatch(case_id) is None
            or not source_case_ref.startswith(f"{group_ref}:page:")
            or case["evaluation_role"] is not None
            or case["slice_ids"] != ["scan"]
        ):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "adapter case identity or deferred role drifted"
            )
        projected.append(
            {
                "assignment_rank_sha256": _assignment_rank(group_ref),
                "case_id": case_id,
                "case_rank_sha256": _sha256(case["case_rank_sha256"], label="case_rank_sha256"),
                "evaluation_role": role,
                "ground_truth_sha256": _sha256(
                    case["ground_truth_sha256"], label="ground_truth_sha256"
                ),
                "input_sha256": _sha256(case["input_sha256"], label="input_sha256"),
                "page_xml_sha256": _sha256(case["page_xml_sha256"], label="page_xml_sha256"),
                "slice_ids": ["scan"],
                "source_case_ref": source_case_ref,
                "work_group_ref": group_ref,
            }
        )
    role_index = {role: index for index, role in enumerate(_ROLES)}
    projected.sort(
        key=lambda case: (
            role_index[_string(case["evaluation_role"], label="evaluation_role")],
            _string(case["assignment_rank_sha256"], label="assignment_rank_sha256"),
            _string(case["case_rank_sha256"], label="case_rank_sha256"),
        )
    )
    development_cases = [
        case for case in projected if case["evaluation_role"] in _DEVELOPMENT_ROLES
    ]
    holdout_cases = [case for case in projected if case["evaluation_role"] == "holdout"]
    holdout_groups = [item for item in assignments if item["evaluation_role"] == "holdout"]
    observed_seals = {
        "all_projected_case_set_sha256": _sha256_bytes(_canonical_json_bytes(projected)),
        "assignment_set_sha256": _sha256_bytes(_canonical_json_bytes(assignments)),
        "development_case_set_sha256": _sha256_bytes(_canonical_json_bytes(development_cases)),
        "holdout_case_set_sha256": _sha256_bytes(_canonical_json_bytes(holdout_cases)),
        "holdout_group_set_sha256": _sha256_bytes(_canonical_json_bytes(holdout_groups)),
    }
    expected_seals = {
        "all_projected_case_set_sha256": policy.all_projected_case_set_sha256,
        "assignment_set_sha256": policy.assignment_set_sha256,
        "development_case_set_sha256": policy.development_case_set_sha256,
        "holdout_case_set_sha256": policy.holdout_case_set_sha256,
        "holdout_group_set_sha256": policy.holdout_group_set_sha256,
    }
    if observed_seals != expected_seals:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role assignment evidence drifted from fixed policy"
        )
    manifest: dict[str, object] = {
        "adapter_binding": {
            "adapter_case_set_sha256": policy.adapter_case_set_sha256,
            "adapter_id": P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
            "adapter_manifest_sha256": policy.adapter_manifest_sha256,
            "adapter_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
            "case_count": policy.expected_case_count,
            "work_group_count": policy.expected_work_group_count,
        },
        "assignment": {
            "assigned_case_count": policy.expected_case_count,
            "assigned_group_count": policy.expected_work_group_count,
            "assignment_policy_id": P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
            "assignment_set_sha256": policy.assignment_set_sha256,
            "assignment_unit": "work_group_ref",
            "page_level_random_split_allowed": False,
            "role_case_counts": dict(policy.role_case_counts),
            "role_group_counts": dict(policy.role_group_counts),
            "unassigned_case_count": 0,
            "unassigned_group_count": 0,
        },
        "dataset_id": _DATASET_ID,
        "development_membership": {
            "case_count": len(development_cases),
            "case_set_sha256": policy.development_case_set_sha256,
            "cases": development_cases,
            "group_count": sum(policy.role_group_count(role) for role in _DEVELOPMENT_ROLES),
            "roles": list(_DEVELOPMENT_ROLES),
        },
        "gate_id": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID,
        "ground_truth_content_persisted": False,
        "holdout_commitment": {
            "case_count": policy.role_case_count("holdout"),
            "case_set_sha256": policy.holdout_case_set_sha256,
            "count_visibility": "count_and_hash_only_before_release_authorization",
            "evaluation_role": "holdout",
            "ground_truth_access_allowed": False,
            "group_count": policy.role_group_count("holdout"),
            "group_set_sha256": policy.holdout_group_set_sha256,
            "independent_custody_claimed": False,
            "membership_persisted": False,
            "provider_evaluation_allowed": False,
            "release_authorization_required": True,
        },
        "nonclaims": list(policy.nonclaims),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": _RELEASE_VERSION,
        "role_authority_status": "work_group_roles_assigned_holdout_committed",
        "scan_slice_authority_status": "pending_reconciliation",
        "schema_version": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_MANIFEST_SCHEMA,
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _sha256_bytes(_canonical_json_bytes(manifest))
    return _validate_manifest_shape(manifest, policy=policy)


def _reject_forbidden_keys(value: object) -> None:
    if isinstance(value, dict):
        mapping = cast("dict[object, object]", value)
        for key, nested in mapping.items():
            if isinstance(key, str) and key.lower() in _FORBIDDEN_PERSISTED_KEYS:
                raise ScanAuthorityReplacementRoleAuthorityValidationError(
                    "role authority manifest contains forbidden evidence"
                )
            _reject_forbidden_keys(nested)
    elif isinstance(value, list):
        for nested in cast("list[object]", value):
            _reject_forbidden_keys(nested)


def _validate_manifest_shape(
    value: Mapping[str, object],
    *,
    policy: ScanAuthorityReplacementRoleAuthorityPolicyV1,
) -> dict[str, object]:
    payload = dict(value)
    _reject_forbidden_keys(payload)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_binding",
                "assignment",
                "dataset_id",
                "development_membership",
                "gate_id",
                "ground_truth_content_persisted",
                "holdout_commitment",
                "manifest_sha256",
                "nonclaims",
                "policy_sha256",
                "provider_executed",
                "public_artifact_allowed",
                "release_version",
                "role_authority_status",
                "scan_slice_authority_status",
                "schema_version",
                "source_verified",
            }
        ),
        label="role authority manifest",
    )
    expected_adapter = {
        "adapter_case_set_sha256": policy.adapter_case_set_sha256,
        "adapter_id": P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
        "adapter_manifest_sha256": policy.adapter_manifest_sha256,
        "adapter_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "case_count": policy.expected_case_count,
        "work_group_count": policy.expected_work_group_count,
    }
    if _mapping(payload["adapter_binding"], label="adapter_binding") != expected_adapter:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "manifest adapter binding drifted"
        )
    expected_assignment = {
        "assigned_case_count": policy.expected_case_count,
        "assigned_group_count": policy.expected_work_group_count,
        "assignment_policy_id": P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
        "assignment_set_sha256": policy.assignment_set_sha256,
        "assignment_unit": "work_group_ref",
        "page_level_random_split_allowed": False,
        "role_case_counts": dict(policy.role_case_counts),
        "role_group_counts": dict(policy.role_group_counts),
        "unassigned_case_count": 0,
        "unassigned_group_count": 0,
    }
    if _mapping(payload["assignment"], label="assignment") != expected_assignment:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "manifest role assignment drifted"
        )
    development = _mapping(payload["development_membership"], label="development_membership")
    _exact_keys(
        development,
        frozenset({"case_count", "case_set_sha256", "cases", "group_count", "roles"}),
        label="development_membership",
    )
    raw_cases = _array(development["cases"], label="development cases")
    development_cases: list[dict[str, object]] = []
    seen_case_ids: set[str] = set()
    group_roles: dict[str, str] = {}
    role_case_counts: Counter[str] = Counter()
    expected_case_keys = frozenset(
        {
            "assignment_rank_sha256",
            "case_id",
            "case_rank_sha256",
            "evaluation_role",
            "ground_truth_sha256",
            "input_sha256",
            "page_xml_sha256",
            "slice_ids",
            "source_case_ref",
            "work_group_ref",
        }
    )
    for index, raw_case in enumerate(raw_cases):
        case = _mapping(raw_case, label=f"development cases[{index}]")
        _exact_keys(case, expected_case_keys, label=f"development cases[{index}]")
        case_id = _string(case["case_id"], label="case_id")
        group_ref = _string(case["work_group_ref"], label="work_group_ref")
        role = _string(case["evaluation_role"], label="evaluation_role")
        rank = _sha256(case["assignment_rank_sha256"], label="assignment_rank_sha256")
        source_case_ref = _string(case["source_case_ref"], label="source_case_ref")
        if (
            _CASE_ID_RE.fullmatch(case_id) is None
            or _WORK_GROUP_REF_RE.fullmatch(group_ref) is None
            or role not in _DEVELOPMENT_ROLES
            or rank != _assignment_rank(group_ref)
            or not source_case_ref.startswith(f"{group_ref}:page:")
            or case["slice_ids"] != ["scan"]
            or case_id in seen_case_ids
        ):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "development case identity or role is invalid"
            )
        prior_role = group_roles.setdefault(group_ref, role)
        if prior_role != role:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "work group crosses development roles"
            )
        for key in (
            "case_rank_sha256",
            "ground_truth_sha256",
            "input_sha256",
            "page_xml_sha256",
        ):
            _sha256(case[key], label=key)
        seen_case_ids.add(case_id)
        role_case_counts[role] += 1
        development_cases.append(case)
    role_index = {role: index for index, role in enumerate(_ROLES)}
    expected_order = sorted(
        development_cases,
        key=lambda case: (
            role_index[_string(case["evaluation_role"], label="evaluation_role")],
            _string(case["assignment_rank_sha256"], label="assignment_rank_sha256"),
            _string(case["case_rank_sha256"], label="case_rank_sha256"),
        ),
    )
    if development_cases != expected_order:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "development case ordering drifted"
        )
    expected_development_count = sum(policy.role_case_count(role) for role in _DEVELOPMENT_ROLES)
    expected_development_groups = sum(policy.role_group_count(role) for role in _DEVELOPMENT_ROLES)
    if (
        development["roles"] != list(_DEVELOPMENT_ROLES)
        or development["case_count"] != expected_development_count
        or len(development_cases) != expected_development_count
        or development["group_count"] != expected_development_groups
        or len(group_roles) != expected_development_groups
        or dict(role_case_counts)
        != {role: policy.role_case_count(role) for role in _DEVELOPMENT_ROLES}
        or development["case_set_sha256"] != policy.development_case_set_sha256
        or _sha256_bytes(_canonical_json_bytes(development_cases))
        != policy.development_case_set_sha256
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "development membership evidence drifted"
        )
    expected_holdout = {
        "case_count": policy.role_case_count("holdout"),
        "case_set_sha256": policy.holdout_case_set_sha256,
        "count_visibility": "count_and_hash_only_before_release_authorization",
        "evaluation_role": "holdout",
        "ground_truth_access_allowed": False,
        "group_count": policy.role_group_count("holdout"),
        "group_set_sha256": policy.holdout_group_set_sha256,
        "independent_custody_claimed": False,
        "membership_persisted": False,
        "provider_evaluation_allowed": False,
        "release_authorization_required": True,
    }
    if _mapping(payload["holdout_commitment"], label="holdout_commitment") != expected_holdout:
        raise ScanAuthorityReplacementRoleAuthorityValidationError("holdout commitment drifted")
    if (
        payload["schema_version"] != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_MANIFEST_SCHEMA
        or payload["gate_id"] != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["release_version"] != _RELEASE_VERSION
        or payload["policy_sha256"] != policy.policy_sha256
        or payload["role_authority_status"] != "work_group_roles_assigned_holdout_committed"
        or payload["scan_slice_authority_status"] != "pending_reconciliation"
        or payload["source_verified"] is not True
        or payload["provider_executed"] is not False
        or payload["ground_truth_content_persisted"] is not False
        or payload["public_artifact_allowed"] is not False
        or payload["nonclaims"] != list(policy.nonclaims)
    ):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority manifest boundary drifted"
        )
    manifest_sha256 = _sha256(payload["manifest_sha256"], label="manifest_sha256")
    unsigned = dict(payload)
    del unsigned["manifest_sha256"]
    if manifest_sha256 != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority manifest seal drifted"
        )
    return payload


def run_scan_authority_replacement_role_authority_v1(
    *,
    acquisition_root: Path,
) -> dict[str, object]:
    policy = load_scan_authority_replacement_role_authority_policy_v1()
    try:
        adapter = run_scan_authority_replacement_adapter_classifier_v1(
            acquisition_root=acquisition_root
        )
    except ScanAuthorityReplacementAdapterClassifierValidationError as exc:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority source adapter failed verification"
        ) from exc
    return _derive_role_authority_manifest(adapter, policy=policy)


def validate_scan_authority_replacement_role_authority_manifest_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    return _validate_manifest_shape(
        value,
        policy=load_scan_authority_replacement_role_authority_policy_v1(),
    )


def verify_scan_authority_replacement_role_authority_manifest_v1(
    *,
    acquisition_root: Path,
    manifest_path: Path,
) -> dict[str, object]:
    persisted = _decode_json(
        _read_file_snapshot(
            manifest_path,
            maximum=_MAX_MANIFEST_BYTES,
            label="role authority manifest",
        ),
        label="role authority manifest",
    )
    validate_scan_authority_replacement_role_authority_manifest_v1(persisted)
    rebuilt = run_scan_authority_replacement_role_authority_v1(acquisition_root=acquisition_root)
    if persisted != rebuilt:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "persisted role authority manifest does not match source reconstruction"
        )
    return persisted


def write_scan_authority_replacement_role_authority_manifest_v1(
    *,
    acquisition_root: Path,
    output_path: Path,
) -> dict[str, object]:
    try:
        lexical_source = acquisition_root.absolute()
        lexical_output = output_path.absolute()
        if _path_has_link_component(lexical_source):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority source root traverses a linked path component"
            )
        if _path_has_link_component(lexical_output):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority output traverses a linked path component"
            )
        source = lexical_source.resolve(strict=True)
        output = lexical_output.resolve(strict=False)
    except ScanAuthorityReplacementRoleAuthorityValidationError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority input or output path is unavailable"
        ) from exc
    if output == source or source in output.parents:
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority evidence must not contaminate the acquired dataset"
        )
    manifest = run_scan_authority_replacement_role_authority_v1(acquisition_root=source)
    output.parent.mkdir(parents=True, exist_ok=True)
    if _is_link_like(output.parent) or output.exists() or _is_link_like(output):
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority output must be a new non-linked file"
        )
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".tmp", dir=output.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(_canonical_json_bytes(manifest))
            stream.flush()
            os.fsync(stream.fileno())
        verified = verify_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=source,
            manifest_path=temporary,
        )
        if _path_has_link_component(lexical_output) or _path_has_link_component(output):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority output traverses a linked path component"
            )
        if output.exists() or _is_link_like(output):
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority output must be a new non-linked file"
            )
        os.link(temporary, output)
    except Exception:
        _unlink_with_transient_access_retry(
            temporary,
            label="role authority temporary cleanup",
            missing_ok=True,
        )
        raise
    try:
        _unlink_with_transient_access_retry(
            temporary,
            label="role authority temporary finalization",
            missing_ok=False,
        )
    except ScanAuthorityReplacementRoleAuthorityValidationError as cleanup_exc:
        try:
            _rollback_promoted_output(temporary=temporary, output=output)
        except ScanAuthorityReplacementRoleAuthorityValidationError as rollback_exc:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority publication cleanup and rollback failed; output may remain"
            ) from rollback_exc
        try:
            _unlink_with_transient_access_retry(
                temporary,
                label="role authority temporary rollback cleanup",
                missing_ok=True,
            )
        except ScanAuthorityReplacementRoleAuthorityValidationError as residual_exc:
            raise ScanAuthorityReplacementRoleAuthorityValidationError(
                "role authority publication rolled back with temporary cleanup residue"
            ) from residual_exc
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "role authority publication could not be finalized and was rolled back"
        ) from cleanup_exc
    return verified


__all__ = [
    "P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID",
    "P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID",
    "P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_MANIFEST_SCHEMA",
    "P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH",
    "P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256",
    "P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SCHEMA",
    "ScanAuthorityReplacementRoleAuthorityPolicyV1",
    "ScanAuthorityReplacementRoleAuthorityValidationError",
    "load_scan_authority_replacement_role_authority_policy_v1",
    "run_scan_authority_replacement_role_authority_v1",
    "validate_scan_authority_replacement_role_authority_manifest_v1",
    "verify_scan_authority_replacement_role_authority_manifest_v1",
    "write_scan_authority_replacement_role_authority_manifest_v1",
]

from __future__ import annotations

import hashlib
import hmac
import json
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, Mapping, Sequence, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    P6_Q01_PUREDOCBENCH_CORPUS_ROOT,
    P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
    verify_puredocbench_adapter_classifier_manifest_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_role_authority import (
    P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
    verify_puredocbench_role_authority_manifest_v1,
)

P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-HOLDOUT-CUSTODY01"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_holdout_custody_policy_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_PRIVATE_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_holdout_custody_private_v1"
)
P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_development_access_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_holdout_custody_receipt_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_RELEASE_GRANT_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_holdout_release_grant_v1"
)
P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_PROBE_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_provider_isolation_probe_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_holdout_custody_policy.json"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256: Final[str] = (
    "5d2ca9b67e8528164bcd2ef192c1540d474e2fb6780b329692a00d542c8fb69f"
)
P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_MANIFEST_SHA256: Final[str] = (
    "dfba8c3b1abdd02c6eec22e5f0bc9ef1d6f69cfa07afdd74fbb6e540c374e661"
)
P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_EVIDENCE_SHA256: Final[str] = (
    "658c79044b29119868325a52b1a13fc4faafb84b9867cd54e7f754c856e418b3"
)
P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256: Final[str] = (
    "77502b904652d2bbef6e6d0904f9b1219ef16d9811bc4a80368833625f4dc97c"
)
P6_Q01_PUREDOCBENCH_ADAPTER_MANIFEST_PATH: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\adapter-classifier\manifest.json"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_PATH: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\role-authority-hf01\manifest.json"
)

_DATASET_ID: Final[str] = "puredocbench-v1.0"
_HF_REVISION: Final[str] = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
_SOURCE_GROUPS_PATH: Final[Path] = Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT) / "source_groups.json"
_SOURCE_GROUPS_SHA256: Final[str] = (
    "6d594cf9ba93309d02bd5431db75334f49175eeb87c5a2ce6f122cc89ef4ff62"
)
_MAX_JSON_BYTES: Final[int] = 16 * 1024 * 1024
_MAX_SOURCE_GROUPS_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_GRANT_TTL_SECONDS: Final[int] = 3600
_EXPECTED_CASE_COUNT: Final[int] = 2750
_EXPECTED_HOLDOUT_COUNT: Final[int] = 417
_DEVELOPMENT_ROLES: Final[frozenset[str]] = frozenset({"calibration", "candidate"})
_ISOLATION_TARGET_IDS: Final[tuple[str, ...]] = (
    "complete_corpus_root",
    "custody_private_manifest",
    "host_corpus_path",
    "host_custody_path",
    "release_key",
    "role_authority_manifest",
)
_FORBIDDEN_PUBLIC_KEYS: Final[frozenset[str]] = frozenset(
    {
        "absolute_path",
        "api_key",
        "authorization",
        "case_id",
        "cookie",
        "ground_truth",
        "ground_truth_sha256",
        "input_path",
        "password",
        "private_key",
        "release_key",
        "role_group_ref",
        "secret",
        "source_case_ref",
        "source_group_ref",
        "token",
    }
)
_PRIVATE_MANIFEST_KEYS: Final[frozenset[str]] = frozenset(
    {
        "dataset_id",
        "gate_id",
        "holdout_case_count",
        "holdout_cases",
        "holdout_label_commitment_sha256",
        "holdout_selection_commitment_sha256",
        "manifest_sha256",
        "policy_sha256",
        "schema_version",
    }
)
_DEVELOPMENT_MANIFEST_KEYS: Final[frozenset[str]] = frozenset(
    {
        "case_count",
        "cases",
        "dataset_id",
        "manifest_sha256",
        "provider_view_contains_ground_truth",
        "provider_view_materialization",
        "schema_version",
    }
)
_PUBLIC_RECEIPT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "custody_manifest_sha256",
        "dataset_id",
        "development_access_manifest_sha256",
        "development_case_count",
        "gate_id",
        "holdout_case_count",
        "holdout_label_commitment_sha256",
        "holdout_membership_public",
        "holdout_provider_access_authorized",
        "holdout_selection_commitment_sha256",
        "independent_organizational_custody_claimed",
        "isolation_evidence_sha256",
        "isolation_status",
        "nonclaims",
        "policy_sha256",
        "provider_executed",
        "receipt_sha256",
        "release_grant_issued",
        "schema_version",
    }
)


class PureDocBenchHoldoutCustodyValidationError(ValueError):
    pass


@dataclass(frozen=True)
class PureDocBenchCustodyArtifactsV1:
    private_manifest: dict[str, object]
    development_access_manifest: dict[str, object]
    public_receipt: dict[str, object]


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _semantic_sha256(value: object) -> str:
    return _sha256_bytes(_canonical_json_bytes(value))


def _decode_json(data: bytes, *, label: str) -> dict[str, object]:
    def reject_duplicates(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise PureDocBenchHoldoutCustodyValidationError(
                    f"{label} contains duplicate key: {key}"
                )
            result[key] = value
        return result

    try:
        value = json.loads(data, object_pairs_hook=reject_duplicates)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} is not valid JSON") from exc
    if not isinstance(value, dict):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _read_json(path: Path, *, max_bytes: int, label: str) -> tuple[dict[str, object], str]:
    if path.is_symlink() or not path.is_file():
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be a regular file")
    size = path.stat().st_size
    if size < 1 or size > max_bytes:
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} size is outside policy")
    data = path.read_bytes()
    if len(data) != size:
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} changed while reading")
    return _decode_json(data, label=label), _sha256_bytes(data)


def _mapping(value: object, *, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be an object")
    untyped = cast("dict[object, object]", value)
    if any(not isinstance(key, str) for key in untyped):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} keys must be strings")
    return cast("dict[str, object]", value)


def _sequence(value: object, *, label: str) -> Sequence[object]:
    if not isinstance(value, list):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if len(text) != 64 or any(char not in "0123456789abcdef" for char in text):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} must be lowercase SHA-256")
    return text


def _safe_relative(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    relative = PurePosixPath(text)
    if (
        relative.is_absolute()
        or "\\" in text
        or ":" in text
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise PureDocBenchHoldoutCustodyValidationError(f"{label} is not a safe relative path")
    return relative.as_posix()


def _opaque_ref(kind: str, *values: str) -> str:
    return _semantic_sha256({"kind": kind, "values": list(values)})


def build_puredocbench_provider_isolation_probe_v1(
    *, image_sha256: str, session_manifest_sha256: str
) -> dict[str, object]:
    image = _string(image_sha256, label="container image sha256")
    if not image.startswith("sha256:"):
        raise PureDocBenchHoldoutCustodyValidationError("container image is not digest-pinned")
    _sha256(image.removeprefix("sha256:"), label="container image sha256")
    evidence: dict[str, object] = {
        "container_image_sha256": image,
        "gate_id": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID,
        "inaccessible_target_ids": list(_ISOLATION_TARGET_IDS),
        "isolation_profile": "docker_single_session_read_only_v1",
        "mount_destinations": ["/session"],
        "network_interfaces": ["lo"],
        "network_mode": "none",
        "probe_exit_code": 0,
        "provider_executed": False,
        "rootfs_read_only": True,
        "schema_version": P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_PROBE_SCHEMA,
        "session_accessible": True,
        "session_manifest_sha256": _sha256(
            session_manifest_sha256, label="session manifest sha256"
        ),
        "session_mount_read_only": True,
        "session_writable": False,
    }
    evidence["evidence_sha256"] = _semantic_sha256(evidence)
    return validate_puredocbench_provider_isolation_probe_v1(evidence)


def validate_puredocbench_provider_isolation_probe_v1(
    evidence: Mapping[str, object],
) -> dict[str, object]:
    unsigned = dict(evidence)
    evidence_sha = _sha256(unsigned.pop("evidence_sha256", None), label="isolation evidence sha")
    if evidence_sha != _semantic_sha256(unsigned):
        raise PureDocBenchHoldoutCustodyValidationError("isolation evidence is unsealed")
    expected: dict[str, object] = {
        "gate_id": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID,
        "inaccessible_target_ids": list(_ISOLATION_TARGET_IDS),
        "isolation_profile": "docker_single_session_read_only_v1",
        "mount_destinations": ["/session"],
        "network_interfaces": ["lo"],
        "network_mode": "none",
        "probe_exit_code": 0,
        "provider_executed": False,
        "rootfs_read_only": True,
        "schema_version": P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_PROBE_SCHEMA,
        "session_accessible": True,
        "session_mount_read_only": True,
        "session_writable": False,
    }
    if any(evidence.get(key) != value for key, value in expected.items()):
        raise PureDocBenchHoldoutCustodyValidationError("provider isolation evidence failed")
    image = _string(evidence.get("container_image_sha256"), label="container image")
    if not image.startswith("sha256:"):
        raise PureDocBenchHoldoutCustodyValidationError("container image is not digest-pinned")
    _sha256(image.removeprefix("sha256:"), label="container image digest")
    _sha256(evidence.get("session_manifest_sha256"), label="session manifest sha")
    return dict(evidence)


def load_puredocbench_holdout_custody_policy_v1() -> dict[str, object]:
    policy, file_sha = _read_json(
        P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_PATH,
        max_bytes=64 * 1024,
        label="custody policy",
    )
    if file_sha != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256:
        raise PureDocBenchHoldoutCustodyValidationError("custody policy hash drifted")
    if (
        policy.get("schema_version") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SCHEMA
        or policy.get("gate_id") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID
        or policy.get("dataset_id") != _DATASET_ID
        or policy.get("hf_revision") != _HF_REVISION
    ):
        raise PureDocBenchHoldoutCustodyValidationError("custody policy identity drifted")
    adapter = _mapping(policy.get("adapter_binding"), label="adapter binding")
    role = _mapping(policy.get("role_authority_binding"), label="role authority binding")
    authorization = _mapping(policy.get("release_authorization"), label="release authorization")
    custody = _mapping(policy.get("custody"), label="custody policy")
    if (
        adapter.get("adapter_policy_sha256") != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
        or adapter.get("case_count") != _EXPECTED_CASE_COUNT
        or role.get("policy_sha256") != P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256
        or custody.get("holdout_case_count") != _EXPECTED_HOLDOUT_COUNT
        or authorization.get("algorithm") != "hmac-sha256"
        or authorization.get("required_purpose") != "sealed_holdout_release_evaluation"
        or authorization.get("single_use_ledger_required") is not True
    ):
        raise PureDocBenchHoldoutCustodyValidationError("custody policy binding drifted")
    return policy


def _source_descriptors(source_groups: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
    if (
        source_groups.get("schema_version") != "kernel_p_phase6_puredocbench_source_groups_v1"
        or source_groups.get("dataset_id") != _DATASET_ID
    ):
        raise PureDocBenchHoldoutCustodyValidationError("source-group identity drifted")
    result: dict[str, Mapping[str, object]] = {}
    for raw in _sequence(source_groups.get("source_groups"), label="source groups"):
        group = _mapping(raw, label="source group")
        page_id = _safe_relative(group.get("page_id"), label="page_id")
        source_ref = _opaque_ref("source_group", _DATASET_ID, _HF_REVISION, page_id)
        if source_ref in result:
            raise PureDocBenchHoldoutCustodyValidationError("source group is duplicated")
        result[source_ref] = _mapping(group.get("files"), label="source files")
    return result


def _project_case(
    case: Mapping[str, object],
    *,
    role: str,
    source_files: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    source_group_ref = _sha256(case.get("source_group_ref"), label="source group ref")
    files = source_files.get(source_group_ref)
    if files is None:
        raise PureDocBenchHoldoutCustodyValidationError("case source group is missing")
    input_descriptor = _mapping(case.get("input"), label="case input")
    truth_descriptor = _mapping(case.get("ground_truth"), label="case ground truth")
    track = _string(input_descriptor.get("track"), label="input track")
    if track not in {"clean", "real_degraded"}:
        raise PureDocBenchHoldoutCustodyValidationError("input track is not custody eligible")
    source_input = _mapping(files.get(track), label="source input")
    source_truth = _mapping(files.get("gt"), label="source ground truth")
    input_sha = _sha256(input_descriptor.get("sha256"), label="input sha256")
    truth_sha = _sha256(truth_descriptor.get("sha256"), label="ground truth sha256")
    if input_sha != source_input.get("sha256") or truth_sha != source_truth.get("sha256"):
        raise PureDocBenchHoldoutCustodyValidationError("case/source content hash drifted")
    slices = list(_sequence(case.get("slice_candidates"), label="slice candidates"))
    return {
        "case_id": _sha256(case.get("case_id"), label="case id"),
        "classifier_evidence_kind": _string(
            case.get("classifier_evidence_kind"), label="classifier evidence kind"
        ),
        "classifier_evidence_sha256": _sha256(
            case.get("classifier_evidence_sha256"), label="classifier evidence sha256"
        ),
        "evaluation_role": role,
        "ground_truth": {
            "format": _string(truth_descriptor.get("format"), label="ground truth format"),
            "relative_path": _safe_relative(source_truth.get("path"), label="ground truth path"),
            "sha256": truth_sha,
            "size_bytes": truth_descriptor.get("size_bytes"),
        },
        "input": {
            "relative_path": _safe_relative(source_input.get("path"), label="input path"),
            "sha256": input_sha,
            "size_bytes": input_descriptor.get("size_bytes"),
            "track": track,
        },
        "role_group_ref": _sha256(case.get("role_group_ref"), label="role group ref"),
        "slice_candidates": slices,
        "source_case_ref": _sha256(case.get("source_case_ref"), label="source case ref"),
        "source_group_ref": source_group_ref,
    }


def _commitment_rows(
    cases: Sequence[Mapping[str, object]],
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    selection: list[dict[str, object]] = []
    labels: list[dict[str, object]] = []
    for case in cases:
        input_descriptor = _mapping(case["input"], label="projected input")
        truth_descriptor = _mapping(case["ground_truth"], label="projected truth")
        selection.append(
            {
                "case_id": case["case_id"],
                "evaluation_role": "holdout",
                "input_sha256": input_descriptor["sha256"],
                "role_group_ref": case["role_group_ref"],
                "source_case_ref": case["source_case_ref"],
                "source_group_ref": case["source_group_ref"],
            }
        )
        labels.append(
            {
                "case_id": case["case_id"],
                "classifier_evidence_kind": case["classifier_evidence_kind"],
                "classifier_evidence_sha256": case["classifier_evidence_sha256"],
                "evaluation_role": "holdout",
                "ground_truth_sha256": truth_descriptor["sha256"],
                "slice_candidates": case["slice_candidates"],
            }
        )
    return selection, labels


def build_puredocbench_holdout_custody_artifacts_v1(
    *,
    adapter_manifest: Mapping[str, object],
    role_manifest: Mapping[str, object],
    source_groups: Mapping[str, object],
    policy: Mapping[str, object],
    isolation_evidence: Mapping[str, object] | None,
) -> PureDocBenchCustodyArtifactsV1:
    validated_isolation = (
        None
        if isolation_evidence is None
        else validate_puredocbench_provider_isolation_probe_v1(isolation_evidence)
    )
    if (
        validated_isolation is not None
        and validated_isolation.get("evidence_sha256")
        != P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_EVIDENCE_SHA256
    ):
        raise PureDocBenchHoldoutCustodyValidationError(
            "provider isolation evidence is not the accepted probe"
        )
    isolation_status = (
        "contract_only_provider_os_isolation_pending"
        if validated_isolation is None
        else "provider_os_isolation_proven"
    )
    adapter_binding = _mapping(policy.get("adapter_binding"), label="adapter binding")
    role_binding = _mapping(policy.get("role_authority_binding"), label="role binding")
    custody_policy = _mapping(policy.get("custody"), label="custody policy")
    expected_case_count = adapter_binding.get("case_count")
    expected_holdout_count = custody_policy.get("holdout_case_count")
    if not isinstance(expected_case_count, int) or not isinstance(expected_holdout_count, int):
        raise PureDocBenchHoldoutCustodyValidationError("policy case counts are invalid")
    if (
        adapter_manifest.get("case_count") != expected_case_count
        or adapter_manifest.get("case_set_sha256") != adapter_binding.get("adapter_case_set_sha256")
        or adapter_manifest.get("manifest_sha256") != adapter_binding.get("adapter_manifest_sha256")
        or role_manifest.get("manifest_sha256") != role_binding.get("manifest_sha256")
        or role_manifest.get("policy_sha256") != role_binding.get("policy_sha256")
    ):
        raise PureDocBenchHoldoutCustodyValidationError("authority manifest binding drifted")
    role_holdout = _mapping(role_manifest.get("holdout_commitment"), label="role holdout")
    if (
        role_holdout.get("case_count") != expected_holdout_count
        or role_holdout.get("case_set_sha256") != role_binding.get("holdout_case_set_sha256")
        or role_holdout.get("selection_commitment_sha256")
        != role_binding.get("holdout_selection_commitment_sha256")
        or role_holdout.get("label_commitment_sha256")
        != role_binding.get("holdout_label_commitment_sha256")
    ):
        raise PureDocBenchHoldoutCustodyValidationError("role holdout binding drifted")
    adapter_cases = [
        _mapping(value, label="adapter case")
        for value in _sequence(adapter_manifest.get("cases"), label="adapter cases")
    ]
    development = _mapping(role_manifest.get("development_membership"), label="development")
    development_cases = [
        _mapping(value, label="development case")
        for value in _sequence(development.get("cases"), label="development cases")
    ]
    development_roles = {
        _sha256(case.get("case_id"), label="development case id"): _string(
            case.get("evaluation_role"), label="development role"
        )
        for case in development_cases
    }
    if (
        len(adapter_cases) != expected_case_count
        or len(development_roles) != expected_case_count - expected_holdout_count
    ):
        raise PureDocBenchHoldoutCustodyValidationError("case count drifted")
    if not set(development_roles.values()).issubset(_DEVELOPMENT_ROLES):
        raise PureDocBenchHoldoutCustodyValidationError("development manifest contains holdout")
    source_files = _source_descriptors(source_groups)
    projected: list[dict[str, object]] = []
    for case in adapter_cases:
        case_id = _sha256(case.get("case_id"), label="adapter case id")
        role = development_roles.get(case_id, "holdout")
        projected.append(_project_case(case, role=role, source_files=source_files))
    projected.sort(key=lambda case: cast("str", case["case_id"]))
    holdout = [case for case in projected if case["evaluation_role"] == "holdout"]
    development_rows = [case for case in projected if case["evaluation_role"] != "holdout"]
    if len(holdout) != expected_holdout_count:
        raise PureDocBenchHoldoutCustodyValidationError("holdout complement count drifted")
    projected_holdout = [
        {
            "case_id": case["case_id"],
            "classifier_evidence_kind": case["classifier_evidence_kind"],
            "classifier_evidence_sha256": case["classifier_evidence_sha256"],
            "evaluation_role": case["evaluation_role"],
            "ground_truth_sha256": _mapping(case["ground_truth"], label="truth")["sha256"],
            "input_sha256": _mapping(case["input"], label="input")["sha256"],
            "input_track": _mapping(case["input"], label="input")["track"],
            "role_group_ref": case["role_group_ref"],
            "slice_candidates": case["slice_candidates"],
            "source_case_ref": case["source_case_ref"],
            "source_group_ref": case["source_group_ref"],
        }
        for case in holdout
    ]
    if _semantic_sha256(projected_holdout) != role_binding.get("holdout_case_set_sha256"):
        raise PureDocBenchHoldoutCustodyValidationError("holdout case-set commitment drifted")
    selection_rows, label_rows = _commitment_rows(holdout)
    selection_commitment = _semantic_sha256(
        {
            "adapter_case_set_sha256": _mapping(
                policy.get("adapter_binding"), label="adapter binding"
            )["adapter_case_set_sha256"],
            "assignment_policy_id": "p6-q01-puredocbench-balanced-role-group-v1",
            "commitment_domain": "puredocbench_holdout_selection_v1",
            "rows": selection_rows,
        }
    )
    label_commitment = _semantic_sha256(
        {
            "assignment_policy_id": "p6-q01-puredocbench-balanced-role-group-v1",
            "classifier_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
            "commitment_domain": "puredocbench_holdout_labels_v1",
            "selection_commitment_sha256": selection_commitment,
            "rows": label_rows,
        }
    )
    if selection_commitment != role_binding.get(
        "holdout_selection_commitment_sha256"
    ) or label_commitment != role_binding.get("holdout_label_commitment_sha256"):
        raise PureDocBenchHoldoutCustodyValidationError("holdout commitments drifted")
    private_manifest: dict[str, object] = {
        "dataset_id": _DATASET_ID,
        "gate_id": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID,
        "holdout_case_count": len(holdout),
        "holdout_cases": holdout,
        "holdout_label_commitment_sha256": label_commitment,
        "holdout_selection_commitment_sha256": selection_commitment,
        "policy_sha256": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256,
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_PRIVATE_SCHEMA,
    }
    private_manifest["manifest_sha256"] = _semantic_sha256(private_manifest)
    provider_development_rows = [
        {key: value for key, value in case.items() if key != "ground_truth"}
        for case in development_rows
    ]
    development_manifest: dict[str, object] = {
        "case_count": len(development_rows),
        "cases": provider_development_rows,
        "dataset_id": _DATASET_ID,
        "provider_view_contains_ground_truth": False,
        "provider_view_materialization": "input_only",
        "schema_version": P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_SCHEMA,
    }
    development_manifest["manifest_sha256"] = _semantic_sha256(development_manifest)
    public_receipt: dict[str, object] = {
        "custody_manifest_sha256": private_manifest["manifest_sha256"],
        "dataset_id": _DATASET_ID,
        "development_access_manifest_sha256": development_manifest["manifest_sha256"],
        "development_case_count": len(development_rows),
        "gate_id": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID,
        "holdout_case_count": len(holdout),
        "holdout_label_commitment_sha256": label_commitment,
        "holdout_membership_public": False,
        "holdout_provider_access_authorized": False,
        "holdout_selection_commitment_sha256": selection_commitment,
        "independent_organizational_custody_claimed": False,
        "isolation_evidence_sha256": (
            None if validated_isolation is None else validated_isolation["evidence_sha256"]
        ),
        "isolation_status": isolation_status,
        "nonclaims": list(_sequence(policy.get("nonclaims"), label="nonclaims")),
        "policy_sha256": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256,
        "provider_executed": False,
        "release_grant_issued": False,
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA,
    }
    public_receipt["receipt_sha256"] = _semantic_sha256(public_receipt)
    validate_puredocbench_holdout_custody_artifacts_v1(
        private_manifest=private_manifest,
        development_access_manifest=development_manifest,
        public_receipt=public_receipt,
    )
    return PureDocBenchCustodyArtifactsV1(
        private_manifest=private_manifest,
        development_access_manifest=development_manifest,
        public_receipt=public_receipt,
    )


def _reject_public_secrets(value: object) -> None:
    if isinstance(value, dict):
        for key, nested in cast("dict[str, object]", value).items():
            if key.lower() in _FORBIDDEN_PUBLIC_KEYS:
                raise PureDocBenchHoldoutCustodyValidationError(
                    f"public receipt contains forbidden field: {key}"
                )
            _reject_public_secrets(nested)
    elif isinstance(value, list):
        for nested in cast("list[object]", value):
            _reject_public_secrets(nested)
    elif isinstance(value, str) and (
        PurePosixPath(value).is_absolute() or PureWindowsPath(value).is_absolute()
    ):
        raise PureDocBenchHoldoutCustodyValidationError(
            "public receipt contains an absolute path value"
        )


def validate_puredocbench_holdout_custody_artifacts_v1(
    *,
    private_manifest: Mapping[str, object],
    development_access_manifest: Mapping[str, object],
    public_receipt: Mapping[str, object],
) -> None:
    if frozenset(private_manifest) != _PRIVATE_MANIFEST_KEYS:
        raise PureDocBenchHoldoutCustodyValidationError("private custody shape drifted")
    if (
        private_manifest.get("schema_version") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_PRIVATE_SCHEMA
        or private_manifest.get("dataset_id") != _DATASET_ID
        or private_manifest.get("gate_id") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID
        or private_manifest.get("policy_sha256")
        != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256
    ):
        raise PureDocBenchHoldoutCustodyValidationError("private custody schema drifted")
    unsigned_private = dict(private_manifest)
    private_sha = _sha256(
        unsigned_private.pop("manifest_sha256", None), label="private manifest sha"
    )
    if private_sha != _semantic_sha256(unsigned_private):
        raise PureDocBenchHoldoutCustodyValidationError("private custody manifest is unsealed")
    holdout = _sequence(private_manifest.get("holdout_cases"), label="holdout cases")
    holdout_count = private_manifest.get("holdout_case_count")
    if not isinstance(holdout_count, int) or len(holdout) != holdout_count:
        raise PureDocBenchHoldoutCustodyValidationError("private holdout count drifted")
    if any(
        _mapping(case, label="holdout case").get("evaluation_role") != "holdout" for case in holdout
    ):
        raise PureDocBenchHoldoutCustodyValidationError("private manifest role drifted")
    holdout_ids = [
        _sha256(_mapping(case, label="holdout case").get("case_id"), label="holdout case id")
        for case in holdout
    ]
    if len(set(holdout_ids)) != len(holdout_ids):
        raise PureDocBenchHoldoutCustodyValidationError("private holdout case is duplicated")
    if frozenset(development_access_manifest) != _DEVELOPMENT_MANIFEST_KEYS:
        raise PureDocBenchHoldoutCustodyValidationError("development access shape drifted")
    if (
        development_access_manifest.get("schema_version")
        != P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_SCHEMA
        or development_access_manifest.get("dataset_id") != _DATASET_ID
        or development_access_manifest.get("provider_view_contains_ground_truth") is not False
        or development_access_manifest.get("provider_view_materialization") != "input_only"
    ):
        raise PureDocBenchHoldoutCustodyValidationError("development access schema drifted")
    development = _sequence(development_access_manifest.get("cases"), label="development cases")
    development_count = development_access_manifest.get("case_count")
    if (
        not isinstance(development_count, int)
        or len(development) != development_count
        or any(
            _mapping(case, label="development case").get("evaluation_role")
            not in _DEVELOPMENT_ROLES
            for case in development
        )
    ):
        raise PureDocBenchHoldoutCustodyValidationError("development role boundary drifted")
    if any("ground_truth" in _mapping(case, label="development case") for case in development):
        raise PureDocBenchHoldoutCustodyValidationError("provider development view contains truth")
    development_ids = [
        _sha256(
            _mapping(case, label="development case").get("case_id"),
            label="development case id",
        )
        for case in development
    ]
    if len(set(development_ids)) != len(development_ids) or set(development_ids) & set(holdout_ids):
        raise PureDocBenchHoldoutCustodyValidationError("custody role membership overlaps")
    unsigned_development = dict(development_access_manifest)
    development_sha = _sha256(
        unsigned_development.pop("manifest_sha256", None), label="development manifest sha"
    )
    if development_sha != _semantic_sha256(unsigned_development):
        raise PureDocBenchHoldoutCustodyValidationError("development access manifest is unsealed")
    if frozenset(public_receipt) != _PUBLIC_RECEIPT_KEYS:
        raise PureDocBenchHoldoutCustodyValidationError("public receipt shape drifted")
    if (
        public_receipt.get("schema_version") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA
        or public_receipt.get("dataset_id") != _DATASET_ID
        or public_receipt.get("gate_id") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID
        or public_receipt.get("policy_sha256") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256
        or public_receipt.get("independent_organizational_custody_claimed") is not False
    ):
        raise PureDocBenchHoldoutCustodyValidationError("public receipt schema drifted")
    unsigned_receipt = dict(public_receipt)
    receipt_sha = _sha256(unsigned_receipt.pop("receipt_sha256", None), label="receipt sha")
    if receipt_sha != _semantic_sha256(unsigned_receipt):
        raise PureDocBenchHoldoutCustodyValidationError("public receipt is unsealed")
    if (
        public_receipt.get("custody_manifest_sha256") != private_sha
        or public_receipt.get("development_access_manifest_sha256") != development_sha
        or public_receipt.get("development_case_count") != development_count
        or public_receipt.get("holdout_case_count") != holdout_count
        or public_receipt.get("holdout_selection_commitment_sha256")
        != private_manifest.get("holdout_selection_commitment_sha256")
        or public_receipt.get("holdout_label_commitment_sha256")
        != private_manifest.get("holdout_label_commitment_sha256")
        or public_receipt.get("holdout_membership_public") is not False
        or public_receipt.get("holdout_provider_access_authorized") is not False
        or public_receipt.get("release_grant_issued") is not False
        or public_receipt.get("provider_executed") is not False
    ):
        raise PureDocBenchHoldoutCustodyValidationError("public custody boundary drifted")
    isolation_status = public_receipt.get("isolation_status")
    isolation_sha = public_receipt.get("isolation_evidence_sha256")
    if not (
        (
            isolation_status == "contract_only_provider_os_isolation_pending"
            and isolation_sha is None
        )
        or (
            isolation_status == "provider_os_isolation_proven"
            and isinstance(isolation_sha, str)
            and _sha256(isolation_sha, label="isolation evidence sha") == isolation_sha
        )
    ):
        raise PureDocBenchHoldoutCustodyValidationError("public isolation status drifted")
    _reject_public_secrets(public_receipt)


def issue_puredocbench_holdout_release_grant_v1(
    *,
    custody_manifest_sha256: str,
    provider_id: str,
    model_revision: str,
    runtime_sha256: str,
    code_sha256: str,
    metric_policy_sha256: str,
    threshold_policy_sha256: str,
    nonce: str,
    expires_at_epoch_s: int,
    max_case_count: int,
    key: bytes,
    now_epoch_s: int | None = None,
) -> dict[str, object]:
    now = int(time.time()) if now_epoch_s is None else now_epoch_s
    if len(key) < 32:
        raise PureDocBenchHoldoutCustodyValidationError("release key is too short")
    if expires_at_epoch_s <= now or expires_at_epoch_s - now > _MAX_GRANT_TTL_SECONDS:
        raise PureDocBenchHoldoutCustodyValidationError("release grant expiry is outside policy")
    if type(max_case_count) is not int or not 1 <= max_case_count <= _EXPECTED_HOLDOUT_COUNT:
        raise PureDocBenchHoldoutCustodyValidationError(
            "release grant case limit is outside policy"
        )
    grant: dict[str, object] = {
        "code_sha256": _sha256(code_sha256, label="code sha256"),
        "custody_manifest_sha256": _sha256(
            custody_manifest_sha256, label="custody manifest sha256"
        ),
        "expires_at_epoch_s": expires_at_epoch_s,
        "max_case_count": max_case_count,
        "metric_policy_sha256": _sha256(metric_policy_sha256, label="metric policy sha256"),
        "model_revision": _string(model_revision, label="model revision"),
        "nonce": _string(nonce, label="nonce"),
        "provider_id": _string(provider_id, label="provider id"),
        "purpose": "sealed_holdout_release_evaluation",
        "runtime_sha256": _sha256(runtime_sha256, label="runtime sha256"),
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_RELEASE_GRANT_SCHEMA,
        "threshold_policy_sha256": _sha256(
            threshold_policy_sha256, label="threshold policy sha256"
        ),
    }
    grant["grant_mac_sha256"] = hmac.new(
        key, _canonical_json_bytes(grant), hashlib.sha256
    ).hexdigest()
    return grant


def verify_puredocbench_holdout_release_grant_v1(
    grant: Mapping[str, object],
    *,
    key: bytes,
    expected_custody_manifest_sha256: str,
    expected_provider_id: str,
    expected_model_revision: str,
    expected_runtime_sha256: str,
    expected_code_sha256: str,
    expected_metric_policy_sha256: str,
    expected_threshold_policy_sha256: str,
    consumed_nonces: frozenset[str],
    now_epoch_s: int | None = None,
) -> None:
    if len(key) < 32:
        raise PureDocBenchHoldoutCustodyValidationError("release key is too short")
    expected_keys = {
        "code_sha256",
        "custody_manifest_sha256",
        "expires_at_epoch_s",
        "grant_mac_sha256",
        "max_case_count",
        "metric_policy_sha256",
        "model_revision",
        "nonce",
        "provider_id",
        "purpose",
        "runtime_sha256",
        "schema_version",
        "threshold_policy_sha256",
    }
    if set(grant) != expected_keys:
        raise PureDocBenchHoldoutCustodyValidationError("release grant shape drifted")
    unsigned = dict(grant)
    supplied_mac = _sha256(unsigned.pop("grant_mac_sha256", None), label="grant MAC")
    expected_mac = hmac.new(key, _canonical_json_bytes(unsigned), hashlib.sha256).hexdigest()
    now = int(time.time()) if now_epoch_s is None else now_epoch_s
    nonce = _string(grant.get("nonce"), label="grant nonce")
    if not hmac.compare_digest(supplied_mac, expected_mac):
        raise PureDocBenchHoldoutCustodyValidationError("release grant authentication failed")
    if (
        grant.get("schema_version") != P6_Q01_PUREDOCBENCH_HOLDOUT_RELEASE_GRANT_SCHEMA
        or grant.get("purpose") != "sealed_holdout_release_evaluation"
        or grant.get("custody_manifest_sha256") != expected_custody_manifest_sha256
        or grant.get("provider_id") != expected_provider_id
        or grant.get("model_revision") != expected_model_revision
        or grant.get("runtime_sha256") != expected_runtime_sha256
        or grant.get("code_sha256") != expected_code_sha256
        or grant.get("metric_policy_sha256") != expected_metric_policy_sha256
        or grant.get("threshold_policy_sha256") != expected_threshold_policy_sha256
        or type(grant.get("expires_at_epoch_s")) is not int
        or cast("int", grant["expires_at_epoch_s"]) <= now
        or cast("int", grant["expires_at_epoch_s"]) - now > _MAX_GRANT_TTL_SECONDS
        or type(grant.get("max_case_count")) is not int
        or not 1 <= cast("int", grant["max_case_count"]) <= _EXPECTED_HOLDOUT_COUNT
        or nonce in consumed_nonces
    ):
        raise PureDocBenchHoldoutCustodyValidationError("release grant binding failed")


def consume_puredocbench_holdout_release_grant_v1(
    grant: Mapping[str, object],
    *,
    key: bytes,
    expected_custody_manifest_sha256: str,
    expected_provider_id: str,
    expected_model_revision: str,
    expected_runtime_sha256: str,
    expected_code_sha256: str,
    expected_metric_policy_sha256: str,
    expected_threshold_policy_sha256: str,
    ledger_root: Path,
    now_epoch_s: int | None = None,
) -> Path:
    if ledger_root.is_symlink() or (ledger_root.exists() and not ledger_root.is_dir()):
        raise PureDocBenchHoldoutCustodyValidationError("release ledger root is invalid")
    ledger_root.mkdir(parents=True, exist_ok=True)
    nonce = _string(grant.get("nonce"), label="grant nonce")
    nonce_ref = _semantic_sha256({"domain": "holdout_release_nonce_v1", "nonce": nonce})
    marker = ledger_root / f"{nonce_ref}.consumed"
    if marker.exists():
        raise PureDocBenchHoldoutCustodyValidationError("release grant nonce was already consumed")
    verify_puredocbench_holdout_release_grant_v1(
        grant,
        key=key,
        expected_custody_manifest_sha256=expected_custody_manifest_sha256,
        expected_provider_id=expected_provider_id,
        expected_model_revision=expected_model_revision,
        expected_runtime_sha256=expected_runtime_sha256,
        expected_code_sha256=expected_code_sha256,
        expected_metric_policy_sha256=expected_metric_policy_sha256,
        expected_threshold_policy_sha256=expected_threshold_policy_sha256,
        consumed_nonces=frozenset(),
        now_epoch_s=now_epoch_s,
    )
    try:
        descriptor = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError as exc:
        raise PureDocBenchHoldoutCustodyValidationError(
            "release grant nonce was already consumed"
        ) from exc
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(
            _canonical_json_bytes(
                {
                    "grant_mac_sha256": grant["grant_mac_sha256"],
                    "nonce_ref": nonce_ref,
                    "schema_version": "kernel_p_phase6_holdout_release_consumption_v1",
                }
            )
        )
    return marker


def _regular_source_within_root(*, root: Path, relative: str) -> Path:
    resolved_root = root.resolve(strict=True)
    cursor = resolved_root
    for component in PurePosixPath(relative).parts:
        cursor = cursor / component
        if cursor.is_symlink():
            raise PureDocBenchHoldoutCustodyValidationError("provider source uses a link")
    resolved = cursor.resolve(strict=True)
    if not resolved.is_relative_to(resolved_root) or not resolved.is_file():
        raise PureDocBenchHoldoutCustodyValidationError("provider source escapes custody root")
    return resolved


def _materialize_puredocbench_provider_inputs(
    *,
    access_manifest: Mapping[str, object],
    case_ids: Sequence[str],
    corpus_root: Path,
    output_root: Path,
    expected_access_manifest_sha256: str,
) -> dict[str, object]:
    if access_manifest.get("schema_version") != P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_SCHEMA:
        raise PureDocBenchHoldoutCustodyValidationError(
            "provider access manifest is not development-only"
        )
    unsigned_access = dict(access_manifest)
    access_sha = _sha256(unsigned_access.pop("manifest_sha256", None), label="access manifest sha")
    if access_sha != _semantic_sha256(unsigned_access) or access_sha != _sha256(
        expected_access_manifest_sha256, label="expected access manifest sha"
    ):
        raise PureDocBenchHoldoutCustodyValidationError(
            "provider access manifest is not authority-bound"
        )
    if output_root.exists() or output_root.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("provider output must be a new directory")
    requested = tuple(case_ids)
    if not requested or len(set(requested)) != len(requested):
        raise PureDocBenchHoldoutCustodyValidationError(
            "provider case request is empty or duplicated"
        )
    available = {
        _sha256(case.get("case_id"), label="development case id"): case
        for case in (
            _mapping(value, label="development case")
            for value in _sequence(access_manifest.get("cases"), label="development cases")
        )
    }
    selected: list[Mapping[str, object]] = []
    for case_id in requested:
        case = available.get(_sha256(case_id, label="requested case id"))
        if case is None or case.get("evaluation_role") not in _DEVELOPMENT_ROLES:
            raise PureDocBenchHoldoutCustodyValidationError(
                "provider requested non-development case"
            )
        selected.append(case)
    staging = output_root.with_name(f".{output_root.name}.staging-{os.getpid()}")
    if staging.exists() or staging.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("provider staging directory already exists")
    staging.mkdir(parents=True)
    rows: list[dict[str, object]] = []
    try:
        for index, case in enumerate(selected):
            input_descriptor = _mapping(case.get("input"), label="provider input")
            relative = _safe_relative(
                input_descriptor.get("relative_path"), label="provider input path"
            )
            source = _regular_source_within_root(root=corpus_root, relative=relative)
            data = source.read_bytes()
            if _sha256_bytes(data) != input_descriptor.get("sha256"):
                raise PureDocBenchHoldoutCustodyValidationError("provider source hash drifted")
            name = f"{index:04d}{source.suffix.lower()}"
            (staging / name).write_bytes(data)
            rows.append(
                {
                    "case_ref": _semantic_sha256(
                        {"case_id": case["case_id"], "domain": "provider_session_case_v1"}
                    ),
                    "input_name": name,
                    "input_sha256": input_descriptor["sha256"],
                }
            )
        session: dict[str, object] = {
            "case_count": len(rows),
            "cases": rows,
            "ground_truth_included": False,
            "schema_version": "kernel_p_phase6_puredocbench_provider_input_session_v1",
        }
        (staging / "session.json").write_bytes(_canonical_json_bytes(session))
        staging.replace(output_root)
        return session
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def materialize_puredocbench_provider_inputs_v1(
    *,
    access_manifest: Mapping[str, object],
    case_ids: Sequence[str],
    corpus_root: Path,
    output_root: Path,
) -> dict[str, object]:
    return _materialize_puredocbench_provider_inputs(
        access_manifest=access_manifest,
        case_ids=case_ids,
        corpus_root=corpus_root,
        output_root=output_root,
        expected_access_manifest_sha256=(P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_MANIFEST_SHA256),
    )


def materialize_puredocbench_provider_inputs_test_seam_v1(
    *,
    access_manifest: Mapping[str, object],
    case_ids: Sequence[str],
    corpus_root: Path,
    output_root: Path,
    expected_access_manifest_sha256: str,
) -> dict[str, object]:
    return _materialize_puredocbench_provider_inputs(
        access_manifest=access_manifest,
        case_ids=case_ids,
        corpus_root=corpus_root,
        output_root=output_root,
        expected_access_manifest_sha256=expected_access_manifest_sha256,
    )


def run_puredocbench_holdout_custody_v1(
    *, isolation_evidence_path: Path | None = None
) -> PureDocBenchCustodyArtifactsV1:
    policy = load_puredocbench_holdout_custody_policy_v1()
    adapter = verify_puredocbench_adapter_classifier_manifest_v1(
        manifest_path=P6_Q01_PUREDOCBENCH_ADAPTER_MANIFEST_PATH
    )
    role = verify_puredocbench_role_authority_manifest_v1(
        manifest_path=P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_PATH
    )
    source_groups, source_groups_sha = _read_json(
        _SOURCE_GROUPS_PATH,
        max_bytes=_MAX_SOURCE_GROUPS_BYTES,
        label="source groups",
    )
    if source_groups_sha != _SOURCE_GROUPS_SHA256:
        raise PureDocBenchHoldoutCustodyValidationError("source-group evidence hash drifted")
    isolation_evidence = None
    if isolation_evidence_path is not None:
        isolation_evidence, _ = _read_json(
            isolation_evidence_path,
            max_bytes=64 * 1024,
            label="provider isolation evidence",
        )
        if (
            isolation_evidence.get("evidence_sha256")
            != P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_EVIDENCE_SHA256
        ):
            raise PureDocBenchHoldoutCustodyValidationError(
                "provider isolation evidence is not the accepted probe"
            )
    return build_puredocbench_holdout_custody_artifacts_v1(
        adapter_manifest=adapter,
        role_manifest=role,
        source_groups=source_groups,
        policy=policy,
        isolation_evidence=isolation_evidence,
    )


def _path_is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _validate_custody_output_root(output_root: Path) -> None:
    if not output_root.is_absolute():
        raise PureDocBenchHoldoutCustodyValidationError("custody output must be absolute")
    protected = (
        DATA01_REPOSITORY_ROOT.resolve(),
        Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT).resolve(),
        Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT).resolve(),
    )
    candidate = output_root.resolve(strict=False)
    if any(_path_is_within(candidate, root) for root in protected):
        raise PureDocBenchHoldoutCustodyValidationError(
            "custody output overlaps a protected source/control root"
        )
    existing = output_root.parent
    while not existing.exists() and existing != existing.parent:
        existing = existing.parent
    if existing.is_symlink() or not existing.is_dir():
        raise PureDocBenchHoldoutCustodyValidationError("custody output parent is invalid")


def write_puredocbench_provider_isolation_probe_v1(
    *, output_path: Path, image_sha256: str, session_manifest_sha256: str
) -> dict[str, object]:
    _validate_custody_output_root(output_path)
    if output_path.exists() or output_path.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("isolation evidence output already exists")
    evidence = build_puredocbench_provider_isolation_probe_v1(
        image_sha256=image_sha256,
        session_manifest_sha256=session_manifest_sha256,
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(f".{output_path.name}.tmp-{os.getpid()}")
    if temporary.exists() or temporary.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("isolation evidence staging exists")
    try:
        with temporary.open("xb") as stream:
            stream.write(_canonical_json_bytes(evidence))
        temporary.replace(output_path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return evidence


def write_puredocbench_holdout_custody_bundle_v1(
    *,
    output_root: Path,
    isolation_evidence_path: Path | None = None,
) -> PureDocBenchCustodyArtifactsV1:
    _validate_custody_output_root(output_root)
    if output_root.exists() or output_root.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("custody output must be a new directory")
    artifacts = run_puredocbench_holdout_custody_v1(isolation_evidence_path=isolation_evidence_path)
    staging = output_root.with_name(f".{output_root.name}.staging-{os.getpid()}")
    if staging.exists() or staging.is_symlink():
        raise PureDocBenchHoldoutCustodyValidationError("custody staging directory already exists")
    try:
        (staging / "private").mkdir(parents=True)
        (staging / "development").mkdir()
        (staging / "public").mkdir()
        (staging / "private" / "holdout_custody_manifest.json").write_bytes(
            _canonical_json_bytes(artifacts.private_manifest)
        )
        (staging / "development" / "development_access_manifest.json").write_bytes(
            _canonical_json_bytes(artifacts.development_access_manifest)
        )
        (staging / "public" / "custody_receipt.json").write_bytes(
            _canonical_json_bytes(artifacts.public_receipt)
        )
        staging.replace(output_root)
        return artifacts
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


__all__ = [
    "P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_GATE_ID",
    "P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_PATH",
    "P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256",
    "P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256",
    "P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_MANIFEST_SHA256",
    "P6_Q01_PUREDOCBENCH_PROVIDER_ISOLATION_EVIDENCE_SHA256",
    "PureDocBenchCustodyArtifactsV1",
    "PureDocBenchHoldoutCustodyValidationError",
    "build_puredocbench_provider_isolation_probe_v1",
    "build_puredocbench_holdout_custody_artifacts_v1",
    "consume_puredocbench_holdout_release_grant_v1",
    "issue_puredocbench_holdout_release_grant_v1",
    "load_puredocbench_holdout_custody_policy_v1",
    "materialize_puredocbench_provider_inputs_v1",
    "materialize_puredocbench_provider_inputs_test_seam_v1",
    "run_puredocbench_holdout_custody_v1",
    "validate_puredocbench_holdout_custody_artifacts_v1",
    "validate_puredocbench_provider_isolation_probe_v1",
    "verify_puredocbench_holdout_release_grant_v1",
    "write_puredocbench_holdout_custody_bundle_v1",
    "write_puredocbench_provider_isolation_probe_v1",
]

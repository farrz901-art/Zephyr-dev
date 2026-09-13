from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_adapter_classifier import (
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID,
    load_scan_authority_replacement_adapter_classifier_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_role_authority import (
    P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
    load_scan_authority_replacement_role_authority_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_selector import (
    P6_Q01_SCAN_REPLACEMENT_DATASET_ID,
    P6_Q01_SCAN_REPLACEMENT_FILE_SHA256,
    P6_Q01_SCAN_REPLACEMENT_RECORD_ID,
    load_scan_authority_replacement_selector_v1,
)

P6_Q01_SLICE_AUTHORITY_RECONCILIATION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02"
)
P6_Q01_SLICE_AUTHORITY_RECONCILIATION_SCHEMA: Final[str] = (
    "kernel_p_phase6_ocr_slice_authority_reconciliation_v2"
)
_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocr_slice_authority_reconciliation.json"
)
_CORD_NUMERIC_EVIDENCE_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_cord_numeric_dense_development_evidence.json"
)
_CHINESE_SYNTHETIC_RECEIPT_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_synthetic_corpus_receipt.json"
)
_HISTORICAL_ROLE_DECISION_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_historical_newspapers_gt_role_authority_decision.json"
)
_PUREDOCBENCH_AUTHORITY_RECEIPT_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_slice_authority_receipt.json"
)
_CCOCRV2_QUARANTINE_RECEIPT_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ccocrv2_quarantine_acquisition_receipt.json"
)
_CORD_NUMERIC_EVIDENCE_FILE_SHA256: Final[str] = (
    "2ef74f721bb2c14e6f9051c9dbc636096c5e652078780cbf152e71802982e0b7"
)
_CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256: Final[str] = (
    "7c6773cd75a601322cc8ff44b2e0175ea2b3c28f0af3b514e905c42337628141"
)
_HISTORICAL_ROLE_DECISION_FILE_SHA256: Final[str] = (
    "5aac3cceae60b64bdb6ecbc118ac34c2227e132eb3a74f27c249e10ad4ae9a8c"
)
_PUREDOCBENCH_AUTHORITY_RECEIPT_FILE_SHA256: Final[str] = (
    "07564f3dbd1a36849fcedc5cbd58986ec59efc4c9626e7332b96b3180abab385"
)
_CCOCRV2_QUARANTINE_RECEIPT_FILE_SHA256: Final[str] = (
    "d0483099e5c05069c762e7b05d9b7ca84b92967a649ddba063d2a625d131b0fb"
)
P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256: Final[str] = (
    "6bafb0ffd227ef6478d37085dc2d19bbfccb77d236a0f3474ecf1932954f8bc1"
)

_MAX_BYTES: Final[int] = 128_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_AUTHORIZED_SLICES: Final[tuple[str, ...]] = ("clean", "degraded", "scan", "receipt")
_BLOCKED_SLICES: Final[tuple[str, ...]] = (
    "chinese",
    "english",
    "numeric_dense",
    "mixed_language",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "mandatory_slice_coverage_complete_not_claimed",
    "numeric_dense_slice_authority_not_claimed",
    "real_world_chinese_release_authority_not_claimed",
    "language_slice_authority_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "holdout_evaluated_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "thresholds_frozen_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_TOP_LEVEL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "authority_status",
        "blocked_evidence",
        "decision",
        "gate_id",
        "nonclaims",
        "reconciliation_sha256",
        "revision",
        "puredocbench_authority",
        "scan_authority",
        "schema_version",
    }
)


class OcrSliceAuthorityReconciliationValidationError(ValueError):
    """Raised when reconciled OCR slice authority drifts or overclaims."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OcrSliceAuthorityReconciliationValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _canonical_json_bytes(value: object, *, newline: bool = False) -> bytes:
    suffix = b"\n" if newline else b""
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + suffix
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _read_json(path: Path) -> tuple[dict[str, object], bytes]:
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry cannot be resolved"
        ) from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(path_stat.st_mode)
        or path_stat.st_nlink != 1
    ):
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry must be a single-link regular file"
        )
    try:
        with resolved.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            raw = stream.read(_MAX_BYTES + 1)
        current_stat = path.lstat()
    except OSError as exc:
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry cannot be read"
        ) from exc
    if (
        not stat.S_ISREG(opened_stat.st_mode)
        or opened_stat.st_nlink != 1
        or path.is_symlink()
        or path.is_junction()
        or not os.path.samestat(opened_stat, current_stat)
        or not raw
        or len(raw) > _MAX_BYTES
    ):
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry identity or size drifted"
        )
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry must be valid UTF-8 JSON"
        ) from exc
    if type(value) is not dict:
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry must be a plain JSON object"
        )
    return cast("dict[str, object]", value), raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} keys drifted")


def _string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    if type(value) is not list:
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} must be a string array")
    items = cast("list[object]", value)
    if any(type(item) is not str for item in items):
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} must be a string array")
    result = tuple(cast("list[str]", items))
    if len(result) != len(set(result)):
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} must be unique")
    return result


def _sha256(value: object, *, label: str) -> str:
    if type(value) is not str or _SHA256_RE.fullmatch(value) is None:
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} must be lowercase SHA256")
    return value


def _validate_embedded_sha256(
    payload: Mapping[str, object],
    *,
    field: str,
    label: str,
) -> None:
    seal = _sha256(payload.get(field), label=f"{label}.{field}")
    unsigned = dict(payload)
    del unsigned[field]
    if seal != _sha256_bytes(_canonical_json_bytes(unsigned, newline=True)):
        raise OcrSliceAuthorityReconciliationValidationError(f"{label} seal drifted")


def _validate_upstream_authorities(payload: Mapping[str, object]) -> None:
    scan = _object(payload["scan_authority"], label="scan_authority")
    _exact_keys(
        scan,
        frozenset(
            {
                "adapter_case_set_sha256",
                "adapter_classifier_policy_id",
                "adapter_manifest_sha256",
                "adapter_policy_sha256",
                "all_projected_case_set_sha256",
                "assignment_policy_id",
                "assignment_set_sha256",
                "case_count",
                "dataset_id",
                "development_case_set_sha256",
                "holdout_case_set_sha256",
                "holdout_ground_truth_access_allowed",
                "holdout_group_set_sha256",
                "holdout_membership_status",
                "license_id",
                "official_record_id",
                "provider_executed",
                "release_version",
                "role_case_counts",
                "role_group_counts",
                "role_policy_sha256",
                "selector_registry_sha256",
                "work_group_count",
            }
        ),
        label="scan_authority",
    )
    selector = load_scan_authority_replacement_selector_v1()
    adapter = load_scan_authority_replacement_adapter_classifier_policy_v1()
    role = load_scan_authority_replacement_role_authority_policy_v1()
    expected = {
        "adapter_case_set_sha256": role.adapter_case_set_sha256,
        "adapter_classifier_policy_id": P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID,
        "adapter_manifest_sha256": role.adapter_manifest_sha256,
        "adapter_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "all_projected_case_set_sha256": role.all_projected_case_set_sha256,
        "assignment_policy_id": P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
        "assignment_set_sha256": role.assignment_set_sha256,
        "case_count": role.expected_case_count,
        "dataset_id": P6_Q01_SCAN_REPLACEMENT_DATASET_ID,
        "development_case_set_sha256": role.development_case_set_sha256,
        "holdout_case_set_sha256": role.holdout_case_set_sha256,
        "holdout_ground_truth_access_allowed": False,
        "holdout_group_set_sha256": role.holdout_group_set_sha256,
        "holdout_membership_status": "commitment_only_no_case_list",
        "license_id": "CC-BY-4.0",
        "official_record_id": P6_Q01_SCAN_REPLACEMENT_RECORD_ID,
        "provider_executed": False,
        "release_version": "1",
        "role_case_counts": dict(role.role_case_counts),
        "role_group_counts": dict(role.role_group_counts),
        "role_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
        "selector_registry_sha256": P6_Q01_SCAN_REPLACEMENT_FILE_SHA256,
        "work_group_count": role.expected_work_group_count,
    }
    if scan != expected:
        raise OcrSliceAuthorityReconciliationValidationError("scan authority binding drifted")
    if adapter.expected_case_set_sha256 != role.adapter_case_set_sha256:
        raise OcrSliceAuthorityReconciliationValidationError("scan adapter/role case seal drifted")
    dataset = _object(selector["dataset"], label="selector.dataset")
    release = _object(selector["official_release"], label="selector.official_release")
    if (
        dataset.get("dataset_id") != scan["dataset_id"]
        or dataset.get("license_id") != scan["license_id"]
        or release.get("record_id") != scan["official_record_id"]
    ):
        raise OcrSliceAuthorityReconciliationValidationError("scan source binding drifted")

    puredoc = _object(payload["puredocbench_authority"], label="puredocbench_authority")
    expected_puredoc = {
        "authority_receipt_file_sha256": _PUREDOCBENCH_AUTHORITY_RECEIPT_FILE_SHA256,
        "authority_receipt_sha256": (
            "6ba64bbc4be2f47457907d2d36c04646f5870769f2c21e15a8b867bbc9cb6532"
        ),
        "custody_receipt_sha256": (
            "77502b904652d2bbef6e6d0904f9b1219ef16d9811bc4a80368833625f4dc97c"
        ),
        "dataset_id": "puredocbench-v1.0",
        "holdout_ground_truth_access_allowed": False,
        "holdout_membership_status": "commitment_only_no_case_list",
        "provider_executed": False,
        "role_authority_manifest_sha256": (
            "3b0ad6f0c0d2720743019c4b51c87d231992def9df57ba42e5ba4ef3a2d2ef8f"
        ),
        "slice_counts_by_role": {
            "calibration": {"clean": 225, "degraded": 193},
            "candidate": {"clean": 1026, "degraded": 889},
            "holdout": {"clean": 224, "degraded": 193},
        },
        "supported_dataset_slices": ["clean", "degraded"],
    }
    if puredoc != expected_puredoc:
        raise OcrSliceAuthorityReconciliationValidationError(
            "PureDocBench authority binding drifted"
        )
    receipt, receipt_raw = _read_json(_PUREDOCBENCH_AUTHORITY_RECEIPT_PATH)
    _validate_embedded_sha256(
        receipt,
        field="receipt_sha256",
        label="PureDocBench authority receipt",
    )
    if (
        _sha256_bytes(receipt_raw) != _PUREDOCBENCH_AUTHORITY_RECEIPT_FILE_SHA256
        or receipt.get("receipt_sha256") != puredoc["authority_receipt_sha256"]
        or receipt.get("dataset_id") != puredoc["dataset_id"]
        or receipt.get("custody_receipt_sha256") != puredoc["custody_receipt_sha256"]
        or receipt.get("role_authority_manifest_sha256")
        != puredoc["role_authority_manifest_sha256"]
        or receipt.get("slice_counts_by_role") != puredoc["slice_counts_by_role"]
        or receipt.get("supported_dataset_slices") != puredoc["supported_dataset_slices"]
        or receipt.get("holdout_membership_persisted") is not False
        or receipt.get("ground_truth_content_persisted") is not False
        or receipt.get("provider_executed") is not False
    ):
        raise OcrSliceAuthorityReconciliationValidationError(
            "PureDocBench authority receipt drifted"
        )


def _validate_blockers(payload: Mapping[str, object]) -> None:
    blockers = _object(payload["blocked_evidence"], label="blocked_evidence")
    _exact_keys(
        blockers,
        frozenset({"ccocrv2", "chinese_synthetic", "cord_numeric", "historical_newspapers"}),
        label="blocked_evidence",
    )
    expected = {
        "ccocrv2": {
            "authority_status": "quarantine_internal_evaluation_only",
            "file_sha256": _CCOCRV2_QUARANTINE_RECEIPT_FILE_SHA256,
            "slice_ids": ["chinese", "english", "numeric_dense", "mixed_language"],
        },
        "chinese_synthetic": {
            "authority_status": "controlled_regression_only",
            "file_sha256": _CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256,
            "slice_ids": ["chinese", "mixed_language", "numeric_dense"],
        },
        "cord_numeric": {
            "authority_status": "development_inventory_only",
            "file_sha256": _CORD_NUMERIC_EVIDENCE_FILE_SHA256,
            "slice_ids": ["numeric_dense"],
        },
        "historical_newspapers": {
            "authority_status": "blocked_missing_authoritative_document_work_identity",
            "file_sha256": _HISTORICAL_ROLE_DECISION_FILE_SHA256,
            "slice_ids": ["scan"],
        },
    }
    if blockers != expected:
        raise OcrSliceAuthorityReconciliationValidationError("blocked evidence binding drifted")
    cord, cord_raw = _read_json(_CORD_NUMERIC_EVIDENCE_PATH)
    chinese, chinese_raw = _read_json(_CHINESE_SYNTHETIC_RECEIPT_PATH)
    historical, historical_raw = _read_json(_HISTORICAL_ROLE_DECISION_PATH)
    ccocr, ccocr_raw = _read_json(_CCOCRV2_QUARANTINE_RECEIPT_PATH)
    if (
        _sha256_bytes(cord_raw) != _CORD_NUMERIC_EVIDENCE_FILE_SHA256
        or _sha256_bytes(chinese_raw) != _CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256
        or _sha256_bytes(historical_raw) != _HISTORICAL_ROLE_DECISION_FILE_SHA256
        or _sha256_bytes(ccocr_raw) != _CCOCRV2_QUARANTINE_RECEIPT_FILE_SHA256
    ):
        raise OcrSliceAuthorityReconciliationValidationError("blocked evidence bytes drifted")
    historical_role = _object(historical["role_authority"], label="historical.role_authority")
    if (
        cord.get("holdout_accessed") is not False
        or cord.get("operation") != "development_inventory"
        or chinese.get("status") != "constructed_controlled_regression_only"
        or chinese.get("release_holdout_present") is not False
        or historical_role.get("release_slice_authority") != "blocked"
        or historical_role.get("assigned_case_count") != 0
        or ccocr.get("benchmark_authority_authorized") is not False
        or ccocr.get("release_authority_authorized") is not False
        or ccocr.get("source_grouping_status") != "unresolved"
    ):
        raise OcrSliceAuthorityReconciliationValidationError("blocked evidence status drifted")


def validate_ocr_slice_authority_reconciliation_payload_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(payload, _TOP_LEVEL_KEYS, label="reconciliation")
    decision = _object(payload["decision"], label="decision")
    expected_decision = {
        "authorized_slices": list(_AUTHORIZED_SLICES),
        "blocked_slices": list(_BLOCKED_SLICES),
        "holdout_evaluated": False,
        "mandatory_slice_coverage_complete": False,
        "provider_executed": False,
        "thresholds_frozen": False,
    }
    if (
        payload["schema_version"] != P6_Q01_SLICE_AUTHORITY_RECONCILIATION_SCHEMA
        or payload["gate_id"] != P6_Q01_SLICE_AUTHORITY_RECONCILIATION_GATE_ID
        or payload["revision"] != "2"
        or payload["authority_status"] != "bounded_slice_authority_reconciled_coverage_incomplete"
        or decision != expected_decision
        or _string_tuple(payload["nonclaims"], label="nonclaims") != _NONCLAIMS
    ):
        raise OcrSliceAuthorityReconciliationValidationError("reconciliation boundary drifted")
    seal = _sha256(payload["reconciliation_sha256"], label="reconciliation_sha256")
    unsigned = dict(payload)
    del unsigned["reconciliation_sha256"]
    if seal != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise OcrSliceAuthorityReconciliationValidationError("reconciliation seal drifted")
    _validate_upstream_authorities(payload)
    _validate_blockers(payload)
    return payload


def load_ocr_slice_authority_reconciliation_v1(
    path: Path = P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH,
) -> dict[str, object]:
    payload, raw = _read_json(path)
    if path == P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH and (
        _sha256_bytes(raw) != P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256
    ):
        raise OcrSliceAuthorityReconciliationValidationError(
            "checked-in slice reconciliation bytes drifted"
        )
    validated = validate_ocr_slice_authority_reconciliation_payload_v1(payload)
    if raw != _canonical_json_bytes(validated, newline=True):
        raise OcrSliceAuthorityReconciliationValidationError(
            "slice reconciliation registry is not canonical JSON"
        )
    return validated


__all__ = [
    "P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256",
    "P6_Q01_SLICE_AUTHORITY_RECONCILIATION_GATE_ID",
    "P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH",
    "P6_Q01_SLICE_AUTHORITY_RECONCILIATION_SCHEMA",
    "OcrSliceAuthorityReconciliationValidationError",
    "load_ocr_slice_authority_reconciliation_v1",
    "validate_ocr_slice_authority_reconciliation_payload_v1",
]

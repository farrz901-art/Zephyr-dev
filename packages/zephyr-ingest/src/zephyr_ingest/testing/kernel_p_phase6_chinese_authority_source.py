from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Final, Mapping, cast

P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA: Final[str] = (
    "kernel_p_phase6_chinese_authority_source_policy_v1"
)
P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CHINESE-AUTHORITY-SOURCE01"
)
P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_authority_source_policy.json"
)
P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256: Final[str] = (
    "f5bca7de5c650a0e8f1d52b25c2031fec1826d6448d9a375f1296cae7eab3514"
)
P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256: Final[str] = (
    "0bf4d668a3ec18fc4163adbf59da1f5fd2e703672f061cf0a02db55934a5d8b8"
)

_MAX_POLICY_BYTES: Final[int] = 128_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._:-]{0,127}")
_UTC_TIMESTAMP_RE: Final[re.Pattern[str]] = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"
)
_RECEIPT_SCHEMA: Final[str] = "kernel_p_phase6_chinese_source_receipt_v1"
_EVIDENCE_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_chinese_source_evidence_manifest_v1"
_EVIDENCE_VERIFICATION_STATUS: Final[str] = "pending_corpus_gate_external_evidence_verification"
_POLICY_ID: Final[str] = "zephyr-private-chinese-ocr-authority-source-v1"
_MAX_REVIEW_VALIDITY_DAYS: Final[int] = 90
_RIGHTS_LICENSE_MAP: Final[dict[str, str]] = {
    "cc0_1_0": "CC0-1.0",
    "cc_by_4_0": "CC-BY-4.0",
    "explicit_commercial_reuse_license": "LicenseRef-Explicit-Commercial-Reuse",
    "public_domain": "LicenseRef-Public-Domain",
    "zephyr_owned_original": "LicenseRef-Zephyr-Owned",
}
_FORBIDDEN_RECEIPT_FIELDS: Final[tuple[str, ...]] = (
    "absolute_path",
    "api_key",
    "authorization",
    "cookie",
    "document_content",
    "ground_truth_text",
    "password",
    "private_key",
    "provider_output",
    "raw_locator",
    "source_url",
    "token",
)
_RECEIPT_FIELDS: Final[tuple[str, ...]] = (
    "attribution_notice_sha256",
    "attribution_required",
    "authority_policy_id",
    "authority_policy_sha256",
    "authority_source_gate_id",
    "commercial_benchmark_use_allowed",
    "compliance_review_sha256",
    "confidentiality_status",
    "derivative_annotations_allowed",
    "document_group_evidence_sha256",
    "document_group_id",
    "evidence_manifest_schema_version",
    "evidence_manifest_sha256",
    "evidence_verification_status",
    "license_evidence_sha256",
    "license_id",
    "license_scope_review_status",
    "personal_data_status",
    "privacy_review_sha256",
    "receipt_digest_authenticity_claimed",
    "receipt_sha256",
    "retention_allowed",
    "review_valid_until_utc",
    "revocation_status",
    "revocation_checked_at_utc",
    "rights_basis",
    "rights_reviewed_at_utc",
    "schema_version",
    "source_bytes_sha256",
    "source_document_id",
    "source_locator_sha256",
)


class ChineseAuthoritySourceValidationError(ValueError):
    """Raised when the Chinese authority-source policy or receipt is invalid."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ChineseAuthoritySourceValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _stable_open_file_identity(before: os.stat_result, after: os.stat_result) -> bool:
    return (
        os.path.samestat(before, after)
        and before.st_mode == after.st_mode
        and before.st_nlink == after.st_nlink
        and before.st_size == after.st_size
        and before.st_mtime_ns == after.st_mtime_ns
        and before.st_ctime_ns == after.st_ctime_ns
    )


def _same_path_file_identity(opened: os.stat_result, observed: os.stat_result) -> bool:
    return (
        os.path.samestat(opened, observed)
        and opened.st_mode == observed.st_mode
        and opened.st_nlink == observed.st_nlink
        and opened.st_size == observed.st_size
    )


def _bounded_policy_file_opener(path: str, flags: int) -> int:
    for flag_name in (
        "O_BINARY",
        "O_CLOEXEC",
        "O_NOINHERIT",
        "O_NOCTTY",
        "O_NOFOLLOW",
        "O_NONBLOCK",
    ):
        flag = getattr(os, flag_name, None)
        if type(flag) is int:
            flags |= flag
    return os.open(path, flags)


def _read_json(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    if ".." in path.parts:
        raise ChineseAuthoritySourceValidationError(f"{label} path boundary is invalid")
    try:
        unresolved = path.absolute()
    except OSError as exc:
        raise ChineseAuthoritySourceValidationError(f"{label} cannot be resolved") from exc
    if _path_has_link_component(unresolved):
        raise ChineseAuthoritySourceValidationError(f"{label} path traverses a link")
    try:
        path_stat_before = unresolved.lstat()
        if (
            not stat.S_ISREG(path_stat_before.st_mode)
            or path_stat_before.st_nlink != 1
            or path_stat_before.st_size <= 0
            or path_stat_before.st_size > _MAX_POLICY_BYTES
        ):
            raise ChineseAuthoritySourceValidationError(
                f"{label} must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_policy_file_opener) as stream:
            opened_stat_before = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(opened_stat_before.st_mode)
                or opened_stat_before.st_nlink != 1
                or opened_stat_before.st_size <= 0
                or opened_stat_before.st_size > _MAX_POLICY_BYTES
            ):
                raise ChineseAuthoritySourceValidationError(
                    f"{label} must be a bounded single-link regular file"
                )
            raw = stream.read(_MAX_POLICY_BYTES + 1)
            opened_stat_after = os.fstat(stream.fileno())
        path_stat_after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except OSError as exc:
        raise ChineseAuthoritySourceValidationError(f"{label} cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != path_stat_before.st_size
        or len(raw) > _MAX_POLICY_BYTES
        or not stat.S_ISREG(path_stat_after.st_mode)
        or path_stat_after.st_nlink != 1
        or not _stable_open_file_identity(opened_stat_before, opened_stat_after)
        or not _same_path_file_identity(opened_stat_before, path_stat_before)
        or not _same_path_file_identity(opened_stat_after, path_stat_after)
        or resolved_before != resolved_after
    ):
        raise ChineseAuthoritySourceValidationError(f"{label} path identity drifted while read")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ChineseAuthoritySourceValidationError(f"{label} must be UTF-8 JSON") from exc
    payload = _object(value, label=label)
    return payload, raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise ChineseAuthoritySourceValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise ChineseAuthoritySourceValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or value != value.strip():
        raise ChineseAuthoritySourceValidationError(f"{label} must be a non-empty string")
    return value


def _identifier(value: object, *, label: str) -> str:
    result = _string(value, label=label)
    if _IDENTIFIER_RE.fullmatch(result) is None:
        raise ChineseAuthoritySourceValidationError(f"{label} must be a stable identifier")
    return result


def _sha256(value: object, *, label: str) -> str:
    result = _string(value, label=label)
    if _SHA256_RE.fullmatch(result) is None:
        raise ChineseAuthoritySourceValidationError(f"{label} must be lowercase SHA256")
    return result


def _boolean(value: object, *, label: str) -> bool:
    if type(value) is not bool:
        raise ChineseAuthoritySourceValidationError(f"{label} must be a boolean")
    return value


def _utc_timestamp(value: object, *, label: str) -> datetime:
    raw = _string(value, label=label)
    if _UTC_TIMESTAMP_RE.fullmatch(raw) is None:
        raise ChineseAuthoritySourceValidationError(
            f"{label} must be a second-precision UTC timestamp"
        )
    try:
        parsed = datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as exc:
        raise ChineseAuthoritySourceValidationError(f"{label} is invalid") from exc
    return parsed.replace(tzinfo=timezone.utc)


def _expected_policy_payload() -> dict[str, object]:
    return {
        "annotation_policy": {
            "adjudication_required": True,
            "ground_truth_source": "independent_human_transcription",
            "minimum_independent_transcribers": 2,
            "normalization_profile_id": "p6-q01-chinese-transcription-v1",
            "provider_output_allowed_in_ground_truth": False,
            "qa_sample_rate_basis_points": 10_000,
            "script_coverage_targets": ["simplified_chinese", "traditional_chinese"],
            "transcription_guideline_sha256_status": "required_at_corpus_gate",
        },
        "authority_status": "source_policy_defined_corpus_not_constructed",
        "corpus_construction": {
            "corpus_gate": "Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01",
            "entry_allowed_after_policy_acceptance": True,
            "private_content_in_repository_allowed": False,
            "release_authority_from_this_gate": False,
        },
        "gate_id": P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
        "holdout_policy": {
            "development_access_allowed": False,
            "ground_truth_visibility": "sealed_release_only",
            "membership_disclosed_before_release": False,
            "provider_or_threshold_tuning_access_allowed": False,
            "separate_storage_boundary_required": True,
        },
        "nonclaims": [
            "chinese_corpus_constructed_not_claimed",
            "chinese_source_receipts_present_not_claimed",
            "chinese_role_membership_not_claimed",
            "chinese_slice_authority_not_claimed",
            "sealed_holdout_population_not_claimed",
            "ocr_provider_execution_not_claimed",
            "ocr_provider_quality_not_claimed",
            "mandatory_slice_coverage_complete_not_claimed",
            "production_readiness_not_claimed",
            "phase6_complete_not_claimed",
        ],
        "policy_id": _POLICY_ID,
        "receipt_contract": {
            "allowed_license_ids": sorted(set(_RIGHTS_LICENSE_MAP.values())),
            "allowed_rights_bases": sorted(_RIGHTS_LICENSE_MAP),
            "authority_verification_gate": ("Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01"),
            "evidence_manifest_schema_version": _EVIDENCE_MANIFEST_SCHEMA,
            "evidence_verification_status": _EVIDENCE_VERIFICATION_STATUS,
            "forbidden_fields": list(_FORBIDDEN_RECEIPT_FIELDS),
            "receipt_digest_authenticity_claimed": False,
            "required_fields": list(_RECEIPT_FIELDS),
            "review_validity_max_days": _MAX_REVIEW_VALIDITY_DAYS,
            "schema_version": _RECEIPT_SCHEMA,
            "validation_scope": "structure_policy_binding_and_integrity_only",
        },
        "role_policy": {
            "document_group_evidence_required": True,
            "document_group_overlap_allowed": False,
            "page_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "role_assignment_gate": "Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01",
            "role_assignment_status": "deferred_no_source_documents",
            "source_content_overlap_check_required": True,
        },
        "schema_version": P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA,
        "source_policy": {
            "attribution_obligations_required": True,
            "commercial_benchmark_use_required": True,
            "derivative_annotation_rights_required": True,
            "forbidden_rights_bases": [
                "confidential_without_authorization",
                "noncommercial_only",
                "personal_collection_without_receipts",
                "research_only",
                "unknown_or_unverified",
            ],
            "independent_rights_review_required": True,
            "per_document_receipt_required": True,
            "raw_locator_external_only": True,
            "release_authority_as_of_check_required": True,
            "retention_rights_required": True,
            "review_freshness_max_days": _MAX_REVIEW_VALIDITY_DAYS,
            "rights_revocation_check_required": True,
            "source_bytes_sha256_required": True,
            "source_scope": "rights_cleared_private_chinese_document_corpus",
        },
        "storage_policy": {
            "allowed_repository_artifacts": [
                "aggregate_role_counts",
                "hash_only_receipt_manifest",
                "policy_registry",
            ],
            "encryption_at_rest_required": True,
            "external_root_environment_variable": "ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT",
            "private_image_or_ground_truth_in_repository_allowed": False,
            "raw_locator_in_registry_allowed": False,
        },
    }


def validate_chinese_authority_source_policy_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    expected = _expected_policy_payload()
    _exact_keys(payload, frozenset(expected) | {"policy_sha256"}, label="policy")
    observed_sha256 = _sha256(payload["policy_sha256"], label="policy.policy_sha256")
    unsigned = dict(payload)
    del unsigned["policy_sha256"]
    if unsigned != expected:
        raise ChineseAuthoritySourceValidationError("Chinese source policy content drifted")
    computed_sha256 = _sha256_bytes(_canonical_json_bytes(unsigned))
    if (
        observed_sha256 != computed_sha256
        or observed_sha256 != P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
    ):
        raise ChineseAuthoritySourceValidationError("Chinese source policy seal drifted")
    return payload


def load_chinese_authority_source_policy_v1(
    path: Path = P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH,
) -> dict[str, object]:
    payload, raw = _read_json(path, label="Chinese authority-source policy")
    if _sha256_bytes(raw) != P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256:
        raise ChineseAuthoritySourceValidationError("Chinese source policy file hash drifted")
    return validate_chinese_authority_source_policy_v1(payload)


def validate_chinese_source_receipt_v1(value: Mapping[str, object]) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(payload, frozenset(_RECEIPT_FIELDS), label="source receipt")
    if payload["schema_version"] != _RECEIPT_SCHEMA:
        raise ChineseAuthoritySourceValidationError("source receipt schema drifted")
    if (
        payload["authority_policy_id"] != _POLICY_ID
        or payload["authority_policy_sha256"] != P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
        or payload["authority_source_gate_id"] != P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID
    ):
        raise ChineseAuthoritySourceValidationError(
            "source receipt authority-policy binding drifted"
        )
    if (
        payload["evidence_manifest_schema_version"] != _EVIDENCE_MANIFEST_SCHEMA
        or payload["evidence_verification_status"] != _EVIDENCE_VERIFICATION_STATUS
        or _boolean(
            payload["receipt_digest_authenticity_claimed"],
            label="receipt_digest_authenticity_claimed",
        )
    ):
        raise ChineseAuthoritySourceValidationError(
            "source receipt external-evidence boundary drifted"
        )
    _sha256(payload["evidence_manifest_sha256"], label="evidence_manifest_sha256")
    _identifier(payload["source_document_id"], label="source_document_id")
    _identifier(payload["document_group_id"], label="document_group_id")
    _sha256(payload["source_bytes_sha256"], label="source_bytes_sha256")
    _sha256(payload["source_locator_sha256"], label="source_locator_sha256")
    _sha256(
        payload["document_group_evidence_sha256"],
        label="document_group_evidence_sha256",
    )
    rights_basis = _identifier(payload["rights_basis"], label="rights_basis")
    license_id = _string(payload["license_id"], label="license_id")
    if _RIGHTS_LICENSE_MAP.get(rights_basis) != license_id:
        raise ChineseAuthoritySourceValidationError("source receipt rights/license mismatch")
    _sha256(payload["license_evidence_sha256"], label="license_evidence_sha256")
    _sha256(payload["attribution_notice_sha256"], label="attribution_notice_sha256")
    _sha256(payload["compliance_review_sha256"], label="compliance_review_sha256")
    _sha256(payload["privacy_review_sha256"], label="privacy_review_sha256")
    attribution_required = _boolean(payload["attribution_required"], label="attribution_required")
    if rights_basis == "cc_by_4_0" and not attribution_required:
        raise ChineseAuthoritySourceValidationError(
            "CC-BY-4.0 source receipt must require attribution"
        )
    if payload["license_scope_review_status"] != "commercial_benchmark_and_derivatives_cleared":
        raise ChineseAuthoritySourceValidationError(
            "source receipt license scope is not independently cleared"
        )
    for field in (
        "commercial_benchmark_use_allowed",
        "derivative_annotations_allowed",
        "retention_allowed",
    ):
        if not _boolean(payload[field], label=field):
            raise ChineseAuthoritySourceValidationError(f"{field} must be true")
    if payload["confidentiality_status"] != "cleared_for_internal_benchmark":
        raise ChineseAuthoritySourceValidationError("source receipt confidentiality is not cleared")
    if payload["personal_data_status"] not in {
        "consent_or_legal_basis_verified",
        "no_personal_data",
    }:
        raise ChineseAuthoritySourceValidationError("source receipt personal-data status is unsafe")
    if payload["revocation_status"] != "active_no_revocation":
        raise ChineseAuthoritySourceValidationError("source receipt is revoked or unresolved")
    rights_reviewed_at = _utc_timestamp(
        payload["rights_reviewed_at_utc"], label="rights_reviewed_at_utc"
    )
    revocation_checked_at = _utc_timestamp(
        payload["revocation_checked_at_utc"], label="revocation_checked_at_utc"
    )
    review_valid_until = _utc_timestamp(
        payload["review_valid_until_utc"], label="review_valid_until_utc"
    )
    if not rights_reviewed_at <= revocation_checked_at < review_valid_until:
        raise ChineseAuthoritySourceValidationError("source receipt review chronology is invalid")
    if review_valid_until - rights_reviewed_at > timedelta(days=_MAX_REVIEW_VALIDITY_DAYS):
        raise ChineseAuthoritySourceValidationError("source receipt review validity exceeds policy")
    observed_sha256 = _sha256(payload["receipt_sha256"], label="receipt_sha256")
    unsigned = dict(payload)
    del unsigned["receipt_sha256"]
    if observed_sha256 != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise ChineseAuthoritySourceValidationError("source receipt seal drifted")
    return payload


def build_chinese_source_receipt_v1(
    *,
    source_document_id: str,
    document_group_id: str,
    source_bytes_sha256: str,
    source_locator_sha256: str,
    document_group_evidence_sha256: str,
    rights_basis: str,
    license_evidence_sha256: str,
    attribution_required: bool,
    attribution_notice_sha256: str,
    compliance_review_sha256: str,
    privacy_review_sha256: str,
    personal_data_status: str,
    commercial_benchmark_use_allowed: bool,
    confidentiality_status: str,
    derivative_annotations_allowed: bool,
    license_scope_review_status: str,
    retention_allowed: bool,
    revocation_status: str,
    rights_reviewed_at_utc: str,
    revocation_checked_at_utc: str,
    review_valid_until_utc: str,
    evidence_manifest_sha256: str,
) -> dict[str, object]:
    license_id = _RIGHTS_LICENSE_MAP.get(rights_basis)
    if license_id is None:
        raise ChineseAuthoritySourceValidationError("rights_basis is not authorized")
    payload: dict[str, object] = {
        "attribution_notice_sha256": attribution_notice_sha256,
        "attribution_required": attribution_required,
        "authority_policy_id": _POLICY_ID,
        "authority_policy_sha256": P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
        "authority_source_gate_id": P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
        "commercial_benchmark_use_allowed": commercial_benchmark_use_allowed,
        "compliance_review_sha256": compliance_review_sha256,
        "confidentiality_status": confidentiality_status,
        "derivative_annotations_allowed": derivative_annotations_allowed,
        "document_group_evidence_sha256": document_group_evidence_sha256,
        "document_group_id": document_group_id,
        "evidence_manifest_schema_version": _EVIDENCE_MANIFEST_SCHEMA,
        "evidence_manifest_sha256": evidence_manifest_sha256,
        "evidence_verification_status": _EVIDENCE_VERIFICATION_STATUS,
        "license_evidence_sha256": license_evidence_sha256,
        "license_id": license_id,
        "license_scope_review_status": license_scope_review_status,
        "personal_data_status": personal_data_status,
        "privacy_review_sha256": privacy_review_sha256,
        "receipt_digest_authenticity_claimed": False,
        "retention_allowed": retention_allowed,
        "review_valid_until_utc": review_valid_until_utc,
        "revocation_status": revocation_status,
        "revocation_checked_at_utc": revocation_checked_at_utc,
        "rights_basis": rights_basis,
        "rights_reviewed_at_utc": rights_reviewed_at_utc,
        "schema_version": _RECEIPT_SCHEMA,
        "source_bytes_sha256": source_bytes_sha256,
        "source_document_id": source_document_id,
        "source_locator_sha256": source_locator_sha256,
    }
    payload["receipt_sha256"] = _sha256_bytes(_canonical_json_bytes(payload))
    return validate_chinese_source_receipt_v1(payload)


__all__ = [
    "P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256",
    "P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID",
    "P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH",
    "P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256",
    "P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA",
    "ChineseAuthoritySourceValidationError",
    "build_chinese_source_receipt_v1",
    "load_chinese_authority_source_policy_v1",
    "validate_chinese_authority_source_policy_v1",
    "validate_chinese_source_receipt_v1",
]

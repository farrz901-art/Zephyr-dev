from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA,
    ChineseAuthoritySourceValidationError,
    build_chinese_source_receipt_v1,
    load_chinese_authority_source_policy_v1,
    validate_chinese_authority_source_policy_v1,
    validate_chinese_source_receipt_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_HASH_A = "a" * 64
_HASH_B = "b" * 64
_HASH_C = "c" * 64
_HASH_D = "d" * 64
_HASH_E = "e" * 64
_HASH_F = "f" * 64
_HASH_0 = "0" * 64
_HASH_1 = "1" * 64
_REVIEWED_AT = "2026-08-01T00:00:00Z"
_REVOCATION_CHECKED_AT = "2026-08-02T00:00:00Z"
_VALID_UNTIL = "2026-10-30T00:00:00Z"


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _policy_payload() -> dict[str, object]:
    payload = json.loads(P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH.read_bytes())
    assert type(payload) is dict
    return cast("dict[str, object]", payload)


def _reseal_policy(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("policy_sha256", None)
    payload["policy_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def _receipt(
    *,
    rights_basis: str = "zephyr_owned_original",
    attribution_required: bool | None = None,
    commercial_benchmark_use_allowed: bool = True,
    confidentiality_status: str = "cleared_for_internal_benchmark",
    derivative_annotations_allowed: bool = True,
    license_scope_review_status: str = "commercial_benchmark_and_derivatives_cleared",
    retention_allowed: bool = True,
    revocation_status: str = "active_no_revocation",
    rights_reviewed_at_utc: str = _REVIEWED_AT,
    revocation_checked_at_utc: str = _REVOCATION_CHECKED_AT,
    review_valid_until_utc: str = _VALID_UNTIL,
) -> dict[str, object]:
    if attribution_required is None:
        attribution_required = rights_basis == "cc_by_4_0"
    return build_chinese_source_receipt_v1(
        source_document_id="zh-doc-001",
        document_group_id="zh-group-001",
        source_bytes_sha256=_HASH_A,
        source_locator_sha256=_HASH_B,
        document_group_evidence_sha256=_HASH_C,
        rights_basis=rights_basis,
        license_evidence_sha256=_HASH_D,
        attribution_required=attribution_required,
        attribution_notice_sha256=_HASH_E,
        compliance_review_sha256=_HASH_F,
        privacy_review_sha256=_HASH_0,
        personal_data_status="no_personal_data",
        commercial_benchmark_use_allowed=commercial_benchmark_use_allowed,
        confidentiality_status=confidentiality_status,
        derivative_annotations_allowed=derivative_annotations_allowed,
        license_scope_review_status=license_scope_review_status,
        retention_allowed=retention_allowed,
        revocation_status=revocation_status,
        rights_reviewed_at_utc=rights_reviewed_at_utc,
        revocation_checked_at_utc=revocation_checked_at_utc,
        review_valid_until_utc=review_valid_until_utc,
        evidence_manifest_sha256=_HASH_1,
    )


def _reseal_receipt(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("receipt_sha256", None)
    payload["receipt_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def test_checked_in_policy_is_hash_bound_and_fail_closed() -> None:
    policy = load_chinese_authority_source_policy_v1()

    assert policy["schema_version"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA
    assert policy["gate_id"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID
    assert policy["policy_sha256"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
    assert hashlib.sha256(P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH.read_bytes()).hexdigest() == (
        P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256
    )
    assert policy["authority_status"] == "source_policy_defined_corpus_not_constructed"


def test_policy_allows_only_commercially_usable_rights_bases() -> None:
    policy = load_chinese_authority_source_policy_v1()
    receipt_contract = cast("dict[str, object]", policy["receipt_contract"])
    source_policy = cast("dict[str, object]", policy["source_policy"])

    assert receipt_contract["allowed_rights_bases"] == [
        "cc0_1_0",
        "cc_by_4_0",
        "explicit_commercial_reuse_license",
        "public_domain",
        "zephyr_owned_original",
    ]
    assert source_policy["forbidden_rights_bases"] == [
        "confidential_without_authorization",
        "noncommercial_only",
        "personal_collection_without_receipts",
        "research_only",
        "unknown_or_unverified",
    ]
    assert source_policy["commercial_benchmark_use_required"] is True
    assert source_policy["attribution_obligations_required"] is True
    assert source_policy["independent_rights_review_required"] is True
    assert source_policy["per_document_receipt_required"] is True
    assert source_policy["release_authority_as_of_check_required"] is True
    assert source_policy["review_freshness_max_days"] == 90


def test_receipt_contract_is_policy_bound_but_not_authority_verified() -> None:
    policy = load_chinese_authority_source_policy_v1()
    receipt_contract = cast("dict[str, object]", policy["receipt_contract"])
    receipt = _receipt()

    assert receipt["authority_policy_id"] == policy["policy_id"]
    assert receipt["authority_policy_sha256"] == policy["policy_sha256"]
    assert receipt["authority_source_gate_id"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID
    assert receipt["evidence_manifest_sha256"] == _HASH_1
    assert receipt["evidence_verification_status"] == (
        "pending_corpus_gate_external_evidence_verification"
    )
    assert receipt["receipt_digest_authenticity_claimed"] is False
    assert receipt_contract["validation_scope"] == ("structure_policy_binding_and_integrity_only")
    assert receipt_contract["authority_verification_gate"] == (
        "Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01"
    )


@pytest.mark.parametrize(
    "rights_basis",
    [
        "cc0_1_0",
        "cc_by_4_0",
        "explicit_commercial_reuse_license",
        "public_domain",
        "zephyr_owned_original",
    ],
)
def test_hash_only_receipt_accepts_each_authorized_rights_basis(rights_basis: str) -> None:
    receipt = _receipt(rights_basis=rights_basis)

    assert validate_chinese_source_receipt_v1(receipt) == receipt
    assert receipt["commercial_benchmark_use_allowed"] is True
    assert receipt["derivative_annotations_allowed"] is True
    assert receipt["retention_allowed"] is True
    assert receipt["attribution_required"] is (rights_basis == "cc_by_4_0")
    assert receipt["license_scope_review_status"] == (
        "commercial_benchmark_and_derivatives_cleared"
    )


def test_cc_by_receipt_cannot_suppress_attribution() -> None:
    with pytest.raises(
        ChineseAuthoritySourceValidationError,
        match="must require attribution",
    ):
        _receipt(rights_basis="cc_by_4_0", attribution_required=False)


@pytest.mark.parametrize(
    "rights_basis",
    ["noncommercial_only", "research_only", "unknown_or_unverified"],
)
def test_receipt_builder_rejects_non_authorized_rights(rights_basis: str) -> None:
    with pytest.raises(ChineseAuthoritySourceValidationError, match="not authorized"):
        _receipt(rights_basis=rights_basis)


def test_receipt_rejects_rights_license_mismatch_even_when_resealed() -> None:
    receipt = _receipt()
    receipt["license_id"] = "CC-BY-4.0"
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="rights/license mismatch"):
        validate_chinese_source_receipt_v1(receipt)


@pytest.mark.parametrize(
    "field",
    [
        "commercial_benchmark_use_allowed",
        "derivative_annotations_allowed",
        "retention_allowed",
    ],
)
def test_receipt_rejects_missing_operational_rights(field: str) -> None:
    with pytest.raises(ChineseAuthoritySourceValidationError, match=f"{field} must be true"):
        if field == "commercial_benchmark_use_allowed":
            _receipt(commercial_benchmark_use_allowed=False)
        elif field == "derivative_annotations_allowed":
            _receipt(derivative_annotations_allowed=False)
        else:
            _receipt(retention_allowed=False)


def test_receipt_rejects_unsafe_personal_data_status() -> None:
    receipt = _receipt()
    receipt["personal_data_status"] = "unknown"
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="personal-data status"):
        validate_chinese_source_receipt_v1(receipt)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("confidentiality_status", "unknown", "confidentiality is not cleared"),
        ("revocation_status", "revoked", "revoked or unresolved"),
        ("license_scope_review_status", "pending", "not independently cleared"),
    ],
)
def test_receipt_rejects_unresolved_governance_review(
    field: str,
    value: str,
    message: str,
) -> None:
    with pytest.raises(ChineseAuthoritySourceValidationError, match=message):
        if field == "confidentiality_status":
            _receipt(confidentiality_status=value)
        elif field == "revocation_status":
            _receipt(revocation_status=value)
        else:
            _receipt(license_scope_review_status=value)


@pytest.mark.parametrize(
    "field",
    ["authority_policy_id", "authority_policy_sha256", "authority_source_gate_id"],
)
def test_receipt_rejects_resealed_authority_policy_mismatch(field: str) -> None:
    receipt = _receipt()
    receipt[field] = "0" * 64
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="policy binding drifted"):
        validate_chinese_source_receipt_v1(receipt)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("evidence_verification_status", "authority_verified"),
        ("receipt_digest_authenticity_claimed", True),
    ],
)
def test_receipt_cannot_self_promote_to_authority(
    field: str,
    value: object,
) -> None:
    receipt = _receipt()
    receipt[field] = value
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="evidence boundary drifted"):
        validate_chinese_source_receipt_v1(receipt)


@pytest.mark.parametrize(
    ("reviewed", "checked", "valid_until", "message"),
    [
        (
            "2026-08-03T00:00:00Z",
            "2026-08-02T00:00:00Z",
            "2026-08-04T00:00:00Z",
            "chronology is invalid",
        ),
        (
            "2026-08-01T00:00:00Z",
            "2026-08-02T00:00:00Z",
            "2027-01-01T00:00:00Z",
            "validity exceeds policy",
        ),
    ],
)
def test_receipt_rejects_invalid_or_overlong_review_window(
    reviewed: str,
    checked: str,
    valid_until: str,
    message: str,
) -> None:
    with pytest.raises(ChineseAuthoritySourceValidationError, match=message):
        _receipt(
            rights_reviewed_at_utc=reviewed,
            revocation_checked_at_utc=checked,
            review_valid_until_utc=valid_until,
        )


def test_receipt_accepts_exact_ninety_day_review_window() -> None:
    receipt = _receipt(
        rights_reviewed_at_utc="2026-08-01T00:00:00Z",
        revocation_checked_at_utc="2026-08-02T00:00:00Z",
        review_valid_until_utc="2026-10-30T00:00:00Z",
    )

    assert receipt["review_valid_until_utc"] == "2026-10-30T00:00:00Z"


@pytest.mark.parametrize(
    ("reviewed", "checked", "valid_until"),
    [
        (
            "2026-08-01T00:00:00Z",
            "2026-08-02T00:00:00Z",
            "2026-10-30T00:00:01Z",
        ),
        (
            "1900-01-01T00:00:00Z",
            "2026-08-01T00:00:00Z",
            "2026-08-02T00:00:00Z",
        ),
    ],
)
def test_receipt_rejects_stale_rights_review_even_with_recent_revocation_check(
    reviewed: str,
    checked: str,
    valid_until: str,
) -> None:
    with pytest.raises(
        ChineseAuthoritySourceValidationError,
        match="validity exceeds policy",
    ):
        _receipt(
            rights_reviewed_at_utc=reviewed,
            revocation_checked_at_utc=checked,
            review_valid_until_utc=valid_until,
        )


@pytest.mark.parametrize(
    "field",
    [
        "attribution_notice_sha256",
        "compliance_review_sha256",
        "document_group_evidence_sha256",
        "license_evidence_sha256",
        "privacy_review_sha256",
    ],
)
def test_receipt_rejects_unbound_evidence_hash(field: str) -> None:
    receipt = _receipt()
    receipt[field] = "missing"
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="lowercase SHA256"):
        validate_chinese_source_receipt_v1(receipt)


@pytest.mark.parametrize(
    "field",
    ["absolute_path", "source_url", "token", "provider_output", "ground_truth_text"],
)
def test_receipt_rejects_raw_locator_secret_or_content_fields(field: str) -> None:
    receipt = _receipt()
    receipt[field] = "forbidden"
    _reseal_receipt(receipt)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="keys drifted"):
        validate_chinese_source_receipt_v1(receipt)


def test_receipt_rejects_unresealed_integrity_drift() -> None:
    receipt = _receipt()
    receipt["source_bytes_sha256"] = "d" * 64

    with pytest.raises(ChineseAuthoritySourceValidationError, match="seal drifted"):
        validate_chinese_source_receipt_v1(receipt)


def test_receipt_digest_is_not_an_authenticity_claim() -> None:
    receipt = _receipt()
    receipt["source_bytes_sha256"] = "9" * 64
    _reseal_receipt(receipt)

    validated = validate_chinese_source_receipt_v1(receipt)

    assert validated["receipt_digest_authenticity_claimed"] is False
    assert validated["evidence_verification_status"] == (
        "pending_corpus_gate_external_evidence_verification"
    )


def test_policy_freezes_grouped_roles_and_sealed_holdout() -> None:
    policy = load_chinese_authority_source_policy_v1()
    role = cast("dict[str, object]", policy["role_policy"])
    holdout = cast("dict[str, object]", policy["holdout_policy"])

    assert role["page_level_random_split_allowed"] is False
    assert role["document_group_overlap_allowed"] is False
    assert role["document_group_evidence_required"] is True
    assert role["role_assignment_status"] == "deferred_no_source_documents"
    assert holdout == {
        "development_access_allowed": False,
        "ground_truth_visibility": "sealed_release_only",
        "membership_disclosed_before_release": False,
        "provider_or_threshold_tuning_access_allowed": False,
        "separate_storage_boundary_required": True,
    }


def test_policy_requires_provider_independent_transcription_and_qa() -> None:
    policy = load_chinese_authority_source_policy_v1()
    annotation = cast("dict[str, object]", policy["annotation_policy"])

    assert annotation["ground_truth_source"] == "independent_human_transcription"
    assert annotation["provider_output_allowed_in_ground_truth"] is False
    assert annotation["minimum_independent_transcribers"] == 2
    assert annotation["adjudication_required"] is True
    assert annotation["qa_sample_rate_basis_points"] == 10_000


def test_policy_keeps_private_content_external_and_hash_only() -> None:
    policy = load_chinese_authority_source_policy_v1()
    storage = cast("dict[str, object]", policy["storage_policy"])
    receipt_contract = cast("dict[str, object]", policy["receipt_contract"])
    forbidden_fields = cast("list[str]", receipt_contract["forbidden_fields"])
    serialized = json.dumps(policy, ensure_ascii=True, sort_keys=True)

    assert storage["external_root_environment_variable"] == ("ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT")
    assert storage["private_image_or_ground_truth_in_repository_allowed"] is False
    assert storage["raw_locator_in_registry_allowed"] is False
    assert "source_url" in forbidden_fields
    assert "document_content" in forbidden_fields
    assert "ground_truth_text" in forbidden_fields
    assert "E:\\" not in serialized
    assert "https://" not in serialized
    assert "file://" not in serialized


def test_policy_rejects_resealed_release_authority_overclaim() -> None:
    payload = deepcopy(_policy_payload())
    construction = cast("dict[str, object]", payload["corpus_construction"])
    construction["release_authority_from_this_gate"] = True
    _reseal_policy(payload)

    with pytest.raises(ChineseAuthoritySourceValidationError, match="content drifted"):
        validate_chinese_authority_source_policy_v1(payload)


def test_policy_loader_rejects_duplicate_keys(tmp_path: Path) -> None:
    path = tmp_path / "duplicate-policy.json"
    path.write_text('{"schema_version":"a","schema_version":"b"}\n', encoding="utf-8")

    with pytest.raises(ChineseAuthoritySourceValidationError, match="duplicate JSON key"):
        load_chinese_authority_source_policy_v1(path)


def test_policy_loader_rejects_symlink(tmp_path: Path) -> None:
    link = tmp_path / "policy-link.json"
    try:
        link.symlink_to(P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(ChineseAuthoritySourceValidationError, match="link"):
        load_chinese_authority_source_policy_v1(link)


def test_policy_loader_rejects_hardlink(tmp_path: Path) -> None:
    source = tmp_path / "policy-copy.json"
    source.write_bytes(P6_Q01_CHINESE_AUTHORITY_SOURCE_PATH.read_bytes())
    link = tmp_path / "policy-hardlink.json"
    try:
        os.link(source, link)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")

    with pytest.raises(ChineseAuthoritySourceValidationError, match="single-link regular file"):
        load_chinese_authority_source_policy_v1(link)


def test_chinese_slice_remains_blocked_pending_corpus_gate() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    chinese = registry.slice("chinese")

    assert chinese.coverage_status == "blocked_pending_authority_data"
    assert chinese.authorized_dataset_ids == ()
    assert "chinese" in registry.coverage_contract.blocked_slices

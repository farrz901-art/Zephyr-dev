from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
    load_chinese_authority_source_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_source_selection import (
    P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
    P6_Q01_HF_CHINESE_PRIMARY_REVISION,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_GATE_ID,
    load_hf_chinese_source_selection_v1,
)

P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_hf_chinese_terms_source_policy_reconciliation_v1"
)
P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01"
)
P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_q01_hf_chinese_terms_source_policy_reconciliation.json"
)
P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256: Final[str] = (
    "30a2eb359f04ad284fa9df657c826e43e23b248ba2edfb6f99a2159622087445"
)
P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256: Final[str] = (
    "61aae59d7e03cba2a2f1e3019997ae91ba3923086f3e0b67139a1651dcf7b3e7"
)

_MAX_BYTES: Final[int] = 64_000


class HfChineseTermsSourcePolicyValidationError(ValueError):
    """Raised when the reconciled public/private Chinese source boundary drifts."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _fail(label: str) -> NoReturn:
    raise HfChineseTermsSourcePolicyValidationError(f"{label} drifted")


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        _fail(label)
    result = cast("dict[object, object]", value)
    if not all(type(key) is str for key in result):
        _fail(f"{label} keys")
    return cast("dict[str, object]", result)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        _fail(f"{label} keys")


def _expect_exact(value: object, expected: object, *, label: str) -> None:
    if type(value) is not type(expected):
        _fail(f"{label} type")
    if type(expected) is dict:
        observed = _object(value, label=label)
        expected_object = cast("dict[str, object]", expected)
        _exact_keys(observed, frozenset(expected_object), label=label)
        for key, expected_item in expected_object.items():
            _expect_exact(observed[key], expected_item, label=f"{label}.{key}")
        return
    if type(expected) is list:
        observed_items = cast("list[object]", value)
        expected_items = cast("list[object]", expected)
        if len(observed_items) != len(expected_items):
            _fail(f"{label} length")
        for index, expected_item in enumerate(expected_items):
            _expect_exact(observed_items[index], expected_item, label=f"{label}[{index}]")
        return
    if value != expected:
        _fail(label)


def _expected_unsigned() -> dict[str, object]:
    return {
        "acquisition_entry": {
            "asset_download_completed": False,
            "gate_entry_authorized": True,
            "next_gate": "Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01",
            "required_controls": [
                "recheck_live_hugging_face_terms_before_network_access",
                "use_exact_repository_and_immutable_revision",
                "verify_dataset_card_and_remote_file_receipts",
                "materialize_only_in_authorized_external_runtime_plane",
                "verify_archive_and_selected_member_hashes_from_local_bytes",
                "preserve_private_document_source_statement",
                "emit_no_original_document_bytes_to_repository_or_public_evidence",
                "grant_no_redistribution_or_release_authority",
            ],
        },
        "authority_effect": {
            "acquisition_completed": False,
            "chinese_slice_authorized": False,
            "legal_clearance_claimed": False,
            "main_authority_registry_changed": False,
            "provider_executed": False,
            "redistribution_authorized": False,
            "roles_assigned": False,
            "sealed_holdout_created": False,
        },
        "decision": "public_hf_evaluation_lane_reconciled_private_source_lane_unchanged",
        "gate_id": P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_GATE_ID,
        "input_bindings": {
            "private_source_policy": {
                "accepted_sha": "b115ef841d16df8e3494675bf48365e40ea2a1d5",
                "file_sha256": P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
                "gate_id": P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
                "policy_id": "zephyr-private-chinese-ocr-authority-source-v1",
                "policy_sha256": P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
            },
            "public_hf_source_selection": {
                "accepted_sha": "835e7c64b7e159c7fcccecbec42215394e9d748e",
                "evidence_sha256": P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
                "file_sha256": P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256,
                "gate_id": P6_Q01_HF_CHINESE_SOURCE_SELECTION_GATE_ID,
                "repository_id": P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
                "revision_sha": P6_Q01_HF_CHINESE_PRIMARY_REVISION,
            },
        },
        "lane_reconciliation": {
            "private_source_lane": {
                "allowed_license_ids_changed": False,
                "policy_amended": False,
                "source_scope_changed": False,
                "status": "unchanged_parallel_lane",
            },
            "public_hf_evaluation_lane": {
                "commercial_product_use_authorized": False,
                "internal_evaluation_policy_status": (
                    "eligible_for_separate_controlled_acquisition_gate"
                ),
                "original_document_redistribution_authorized": False,
                "per_asset_rights_status": "not_independently_enumerated",
                "purpose": "internal_ocr_benchmark_evaluation_only",
                "release_authority": False,
                "repository_access": "public_ungated",
                "source_statement_preserved": "sampled_from_private_document_datasets",
            },
            "relationship": "independent_lanes_with_no_implicit_policy_supersession",
        },
        "nonclaims": [
            "legal_opinion_not_claimed",
            "ocrflux_asset_download_not_claimed",
            "ocrflux_per_asset_rights_clearance_not_claimed",
            "ocrflux_original_document_redistribution_not_claimed",
            "commercial_product_use_not_claimed",
            "chinese_slice_authority_not_claimed",
            "evaluation_role_membership_not_claimed",
            "sealed_holdout_not_claimed",
            "ocr_provider_execution_not_claimed",
            "ocr_quality_not_claimed",
            "production_readiness_not_claimed",
            "phase6_complete_not_claimed",
        ],
        "observed_at_utc": "2026-09-16T08:39:17Z",
        "remaining_blockers": [
            "primary_pdf_archive_not_acquired_or_locally_verified",
            "primary_pdf_name_to_archive_member_mapping_not_verified",
            "primary_per_asset_source_provenance_not_independently_enumerated",
            "primary_source_document_grouping_is_candidate_only",
            "chinese_vs_mixed_language_classifier_not_frozen",
            "dataset_specific_roles_not_assigned",
            "sealed_holdout_not_created",
            "slice_authority_reconciliation_not_completed",
        ],
        "resolved_parent_blocker": ("public_hf_terms_source_policy_reconciliation_not_completed"),
        "schema_version": P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_SCHEMA,
        "terms_observation": {
            "dataset_card": {
                "dataset_card_sha256": (
                    "8eda68e06c8a109693e31bd163e7b6b26db4fda230b6f8bb3f5eaec925905ea0"
                ),
                "license_declaration": "apache-2.0",
                "license_declaration_scope": (
                    "publisher_dataset_card_declaration_not_per_asset_provenance"
                ),
                "source_statement": "sampled_from_private_document_datasets",
            },
            "hugging_face_license_documentation": {
                "apache_identifier": "apache-2.0",
                "license_metadata_is_repository_card_metadata": True,
                "url": "https://huggingface.co/docs/hub/repositories-licenses",
            },
            "hugging_face_terms": {
                "accompanying_license_terms_preserved": True,
                "content_use_at_user_risk": True,
                "effective_date": "2022-09-15",
                "live_document_recheck_required": True,
                "public_repository_grant_scope": "through_services_and_functionalities",
                "terms_snapshot_status": "live_unversioned_semantics_observed_not_byte_pinned",
                "uploader_represents_right_to_make_content_available": True,
                "url": "https://huggingface.co/terms-of-service",
            },
        },
    }


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise HfChineseTermsSourcePolicyValidationError(f"duplicate JSON key: {key}")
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


def _bounded_file_opener(path: str, flags: int) -> int:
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


def _read_json(path: Path) -> tuple[dict[str, object], bytes]:
    if ".." in path.parts:
        raise HfChineseTermsSourcePolicyValidationError("policy path boundary is invalid")
    unresolved = path.absolute()
    if _path_has_link_component(unresolved):
        raise HfChineseTermsSourcePolicyValidationError("policy path traverses a link")
    try:
        before = unresolved.lstat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or not 0 < before.st_size <= _MAX_BYTES
        ):
            raise HfChineseTermsSourcePolicyValidationError(
                "policy must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_file_opener) as stream:
            opened_before = os.fstat(stream.fileno())
            raw = stream.read(_MAX_BYTES + 1)
            opened_after = os.fstat(stream.fileno())
        after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except HfChineseTermsSourcePolicyValidationError:
        raise
    except OSError as exc:
        raise HfChineseTermsSourcePolicyValidationError("policy cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != before.st_size
        or len(raw) > _MAX_BYTES
        or not stat.S_ISREG(opened_before.st_mode)
        or opened_before.st_nlink != 1
        or not os.path.samestat(before, opened_before)
        or not os.path.samestat(opened_before, opened_after)
        or not os.path.samestat(opened_after, after)
        or opened_before.st_size != opened_after.st_size
        or opened_before.st_mtime_ns != opened_after.st_mtime_ns
        or opened_before.st_ctime_ns != opened_after.st_ctime_ns
        or resolved_before != resolved_after
    ):
        raise HfChineseTermsSourcePolicyValidationError("policy path identity drifted while read")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HfChineseTermsSourcePolicyValidationError("policy must be strict UTF-8 JSON") from exc
    return _object(value, label="policy"), raw


def _validate_bound_inputs() -> None:
    selection = load_hf_chinese_source_selection_v1()
    private_policy = load_chinese_authority_source_policy_v1()
    if (
        selection["gate_id"] != P6_Q01_HF_CHINESE_SOURCE_SELECTION_GATE_ID
        or private_policy["gate_id"] != P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID
        or private_policy["policy_sha256"] != P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
    ):
        _fail("bound inputs")


def validate_hf_chinese_terms_source_policy_v1(value: object) -> dict[str, object]:
    policy = _object(value, label="policy")
    expected = _expected_unsigned()
    _exact_keys(policy, frozenset(expected) | {"evidence_sha256"}, label="policy")
    unsigned = dict(policy)
    evidence = unsigned.pop("evidence_sha256")
    _expect_exact(unsigned, expected, label="policy")
    expected_evidence = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    _expect_exact(evidence, expected_evidence, label="evidence seal")
    _expect_exact(
        evidence,
        P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256,
        label="accepted evidence seal",
    )
    _validate_bound_inputs()
    return policy


def load_hf_chinese_terms_source_policy_v1(
    path: Path = P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH,
) -> dict[str, object]:
    policy, raw = _read_json(path)
    _expect_exact(
        hashlib.sha256(raw).hexdigest(),
        P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256,
        label="file seal",
    )
    return validate_hf_chinese_terms_source_policy_v1(policy)


__all__ = [
    "HfChineseTermsSourcePolicyValidationError",
    "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256",
    "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256",
    "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_GATE_ID",
    "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH",
    "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_SCHEMA",
    "load_hf_chinese_terms_source_policy_v1",
    "validate_hf_chinese_terms_source_policy_v1",
]

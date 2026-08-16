from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

P6_Q01_CCOCRV2_TERMS_SELECTOR_SCHEMA: Final[str] = "kernel_p_phase6_ccocrv2_terms_selector_v1"
P6_Q01_CCOCRV2_TERMS_SELECTOR_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01"
)
P6_Q01_CCOCRV2_HF_REVISION: Final[str] = "f80226d958d748daa0bf805ed6f69c2d41823e80"
P6_Q01_CCOCRV2_GITHUB_COMMIT: Final[str] = "8611458f4880866d5ab9436c1f1f44d4d55c179c"
P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ccocrv2_terms_selector.json"
)
P6_Q01_CCOCRV2_TERMS_SELECTOR_EVIDENCE_SHA256: Final[str] = (
    "c143ed14cd3b908cad6806b8248c11ad0ffd84c2ca4f76709d44fd6ff195707d"
)
P6_Q01_CCOCRV2_TERMS_SELECTOR_FILE_SHA256: Final[str] = (
    "fb2cfd49923e916d9d9fd0d2ccdb0d5bff14ac443ac1ea7c2dc6d0bf86bb4ca3"
)

_MAX_SELECTOR_BYTES: Final[int] = 256_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_TOP_LEVEL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "acquisition",
        "authority_effect",
        "blockers",
        "dataset",
        "decision",
        "evidence_sha256",
        "gate_id",
        "inventory",
        "nonclaims",
        "observed_at",
        "official_sources",
        "provider_executed",
        "role_readiness",
        "schema_version",
        "selector_policy",
        "task_scope",
        "terms",
    }
)
_EXPECTED_BLOCKERS: Final[list[str]] = [
    "dataset_asset_license_scope_unresolved",
    "per_asset_provenance_manifest_absent",
    "upstream_source_document_grouping_unresolved",
    "recognition_corpus_not_locally_acquired_or_verified",
    "ground_truth_selectors_not_executed",
    "evaluation_roles_not_assigned",
    "sealed_holdout_not_created",
    "slice_authority_reconciliation_not_completed",
]
_EXPECTED_NONCLAIMS: Final[list[str]] = [
    "ccocrv2_acquisition_not_authorized",
    "ccocrv2_dataset_asset_rights_not_claimed",
    "ccocrv2_per_asset_provenance_not_claimed",
    "ccocrv2_source_document_grouping_not_claimed",
    "qa_parsing_extraction_grounding_as_ocr_truth_not_claimed",
    "chinese_slice_authority_not_claimed",
    "english_slice_authority_not_claimed",
    "numeric_dense_slice_authority_not_claimed",
    "mixed_language_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
]


class Ccocrv2TermsSelectorValidationError(ValueError):
    """Raised when the pinned CCOCRV2 selector drifts or overclaims."""


class Ccocrv2AcquisitionNotAuthorizedError(RuntimeError):
    """Raised when acquisition is attempted through this blocked selector."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Ccocrv2TermsSelectorValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise Ccocrv2TermsSelectorValidationError(f"{label} must be an exact object")
    mapping = cast("dict[object, object]", value)
    if not all(type(key) is str for key in mapping):
        raise Ccocrv2TermsSelectorValidationError(f"{label} must use string keys")
    return cast("dict[str, object]", mapping)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise Ccocrv2TermsSelectorValidationError(f"{label} keys drifted")


def _fail(label: str) -> NoReturn:
    raise Ccocrv2TermsSelectorValidationError(f"{label} drifted")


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
        raise Ccocrv2TermsSelectorValidationError("selector path boundary is invalid")
    unresolved = path.absolute()
    if _path_has_link_component(unresolved):
        raise Ccocrv2TermsSelectorValidationError("selector path traverses a link")
    try:
        before = unresolved.lstat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_size <= 0
            or before.st_size > _MAX_SELECTOR_BYTES
        ):
            raise Ccocrv2TermsSelectorValidationError(
                "selector must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_file_opener) as stream:
            opened_before = os.fstat(stream.fileno())
            raw = stream.read(_MAX_SELECTOR_BYTES + 1)
            opened_after = os.fstat(stream.fileno())
        after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except Ccocrv2TermsSelectorValidationError:
        raise
    except OSError as exc:
        raise Ccocrv2TermsSelectorValidationError("selector cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != before.st_size
        or len(raw) > _MAX_SELECTOR_BYTES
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
        raise Ccocrv2TermsSelectorValidationError("selector path identity drifted while read")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2TermsSelectorValidationError("selector must be strict UTF-8 JSON") from exc
    return _object(value, label="selector"), raw


def _expected_inventory() -> dict[str, object]:
    return {
        "all_file_count": 21_307,
        "all_inventory_sha256": "5b744a2c0d77ee70befdba1389db3252fe4aacddee44e9b853175224b6ee2426",
        "all_size_bytes": 5_189_952_242,
        "lfs_file_count": 7_118,
        "recognition": {
            "answer_count": 1_790,
            "answer_zero_size_count": 0,
            "file_count": 5_370,
            "fully_paired_stem_count": 1_790,
            "image_count": 1_790,
            "image_hash_overlap_outside_recognition_count": 0,
            "image_unique_lfs_sha256_count": 1_790,
            "inventory_sha256": "c7433668f654bcc80a111007a045f389640a0cade77a500e9c85d2a7d13b7c7d",
            "multi_lingual_sample_count": 640,
            "natural_scene_sample_count": 1_150,
            "question_count": 1_790,
            "question_unique_blob_id_count": 3,
            "size_bytes": 2_442_941_217,
        },
        "root_file_counts": {
            ".DS_Store": 1,
            ".gitattributes": 1,
            "README.md": 1,
            "extraction": 3_052,
            "grounding": 4_404,
            "parsing": 2_478,
            "qa": 6_000,
            "recognition": 5_370,
        },
        "sample_counts": {
            "extraction": 1_009,
            "grounding": 1_468,
            "parsing": 826,
            "qa": 2_000,
            "recognition": 1_790,
            "total": 7_093,
        },
    }


def _expected_selector_policy() -> dict[str, object]:
    return {
        "eligible_answer_root": "recognition",
        "english": {
            "authority_positive_count": 0,
            "directory_label_hint_count": 20,
            "latin_letter_count_min": 12,
            "latin_share_min": 0.9,
            "status": "candidate_pending_acquisition_and_ground_truth_scan",
        },
        "ground_truth_field": "answer",
        "language_denominator": "han_plus_latin_letters",
        "mixed_language": {
            "authority_positive_count": 0,
            "han_count_min": 4,
            "han_share_min": 0.15,
            "latin_letter_count_min": 4,
            "latin_share_min": 0.15,
            "status": "candidate_pending_acquisition_and_ground_truth_scan",
        },
        "normalization": "NFKC_for_selection_only_original_ground_truth_retained_for_scoring",
        "numeric_dense": {
            "alphanumeric_denominator": "unicode_letters_plus_decimal_digits",
            "authority_positive_count": 0,
            "decimal_digit_count_min": 8,
            "decimal_digit_share_min": 0.25,
            "status": "candidate_pending_acquisition_and_ground_truth_scan",
        },
        "provider_output_allowed": False,
        "script_counting": "unicode_codepoint_properties_without_model_inference",
        "chinese": {
            "authority_positive_count": 0,
            "directory_label_hint_count": 190,
            "han_count_min": 4,
            "han_share_min": 0.6,
            "status": "candidate_pending_acquisition_and_ground_truth_scan",
        },
    }


def validate_ccocrv2_terms_selector_v1(value: object) -> dict[str, object]:
    selector = _object(value, label="selector")
    _exact_keys(selector, _TOP_LEVEL_KEYS, label="selector")
    evidence = selector["evidence_sha256"]
    if type(evidence) is not str or _SHA256_RE.fullmatch(evidence) is None:
        _fail("evidence_sha256")
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]
    if (
        evidence != P6_Q01_CCOCRV2_TERMS_SELECTOR_EVIDENCE_SHA256
        or hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() != evidence
    ):
        _fail("selector evidence seal")

    _expect_exact(selector["schema_version"], P6_Q01_CCOCRV2_TERMS_SELECTOR_SCHEMA, label="schema")
    _expect_exact(selector["gate_id"], P6_Q01_CCOCRV2_TERMS_SELECTOR_GATE_ID, label="gate")
    _expect_exact(selector["observed_at"], "2026-08-16", label="observation date")
    _expect_exact(selector["provider_executed"], False, label="provider execution")
    _expect_exact(
        selector["decision"],
        "blocked_pending_asset_rights_and_source_grouping",
        label="decision",
    )
    _expect_exact(
        selector["dataset"],
        {
            "dataset_id": "ccocrv2-hf-f80226d9",
            "publisher": "Eioss",
            "release_version": f"hf-revision-{P6_Q01_CCOCRV2_HF_REVISION}",
            "title": "CC-OCR V2",
        },
        label="dataset",
    )
    _expect_exact(
        selector["official_sources"],
        {
            "github": {
                "commit_sha": P6_Q01_CCOCRV2_GITHUB_COMMIT,
                "commit_timestamp": "2026-05-20T08:37:45Z",
                "data_readme_sha256": (
                    "f29a47a66af84dcc07295e89e45c85cbad1e0c6ccb7e2c6705c0edd88c1934a1"
                ),
                "license_blob_sha": "54145da5194c5f4baf7f8fc228a34af1d6aa6152",
                "license_sha256": (
                    "16ccb6b716ac650f41fa593ad9d9dfb38c81863da7310a197bd50d2ca142981a"
                ),
                "license_size_bytes": 1_062,
                "repository_url": "https://github.com/Eioss/CC-OCR-V2",
                "root_tree_sha": "4ccec27504f385310ad1033c2723620f894c091f",
            },
            "huggingface": {
                "dataset_url": "https://huggingface.co/datasets/Eioss/CC-OCR-V2",
                "last_modified": "2026-05-18T09:43:43.000Z",
                "readme_blob_id": "d95f69216aa4e4c86aadbbcb768de8d3c7e2359a",
                "readme_sha256": "19025dd18dc1bb0f52808215b965c8d860ce292bc2b4364adba881f2cf553e1e",
                "readme_size_bytes": 2_718,
                "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                "standalone_license_path_present": False,
            },
        },
        label="official sources",
    )
    _expect_exact(selector["inventory"], _expected_inventory(), label="inventory")
    _expect_exact(
        selector["terms"],
        {
            "dataset_asset_license_status": "unresolved",
            "github_license_id": "MIT",
            "github_license_scope": "software_and_associated_documentation_only",
            "huggingface_card_license_declaration": "mit",
            "huggingface_license_status": (
                "aggregate_metadata_label_without_standalone_data_license"
            ),
            "per_asset_provenance_manifest_present": False,
            "redistribution_authorized": False,
            "terms_status": "blocked_not_eligible_for_acquisition",
        },
        label="terms",
    )
    _expect_exact(
        selector["task_scope"],
        {
            "eligible_subtasks": [
                "recognition/multi_lingual_recognition",
                "recognition/natural_scene_recognition",
            ],
            "excluded_task_roots": {
                "extraction": "structured_key_information_answer_not_canonical_transcription",
                "grounding": "coordinate_or_object_grounding_answer_not_canonical_transcription",
                "parsing": "structured_document_parse_not_canonical_transcription",
                "qa": "question_answer_not_canonical_transcription",
            },
            "question_contract": "request_text_only_without_additional_description_or_formatting",
            "recognition_answer_status": "canonical_transcription_candidate_pending_asset_audit",
        },
        label="task scope",
    )
    _expect_exact(selector["selector_policy"], _expected_selector_policy(), label="selector policy")
    _expect_exact(
        selector["role_readiness"],
        {
            "assigned_role_group_count": 0,
            "holdout_membership_disclosed": False,
            "image_hash_group_count": 1_790,
            "image_hashes_are_sufficient_source_groups": False,
            "required_group_key": "image_lfs_sha256_plus_upstream_source_document_id",
            "required_roles": ["calibration", "candidate", "holdout"],
            "role_assignment_status": "not_authorized",
            "source_document_grouping_status": "unresolved",
        },
        label="role readiness",
    )
    _expect_exact(
        selector["authority_effect"],
        {
            "chinese_authority_granted": False,
            "english_authority_granted": False,
            "main_slice_authority_changed": False,
            "mixed_language_authority_granted": False,
            "numeric_dense_authority_granted": False,
        },
        label="authority effect",
    )
    _expect_exact(
        selector["acquisition"],
        {
            "authorized": False,
            "corpus_downloaded": False,
            "future_gate": "Kernel-P-Phase6-P6-Q01-CCOCRV2-ACQUISITION01",
            "metadata_files_inspected": 5,
            "scope": "metadata_only_terms_selector",
            "status": "blocked_pending_asset_rights_and_source_grouping",
        },
        label="acquisition",
    )
    _expect_exact(selector["blockers"], _EXPECTED_BLOCKERS, label="blockers")
    _expect_exact(selector["nonclaims"], _EXPECTED_NONCLAIMS, label="nonclaims")
    return selector


def load_ccocrv2_terms_selector_v1(
    path: Path = P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH,
) -> dict[str, object]:
    selector, raw = _read_json(path)
    if hashlib.sha256(raw).hexdigest() != P6_Q01_CCOCRV2_TERMS_SELECTOR_FILE_SHA256:
        _fail("selector file seal")
    return validate_ccocrv2_terms_selector_v1(selector)


def assert_ccocrv2_acquisition_authorized_v1() -> NoReturn:
    raise Ccocrv2AcquisitionNotAuthorizedError(
        "CCOCRV2 acquisition is blocked until per-asset rights and "
        "source-document grouping are proven"
    )

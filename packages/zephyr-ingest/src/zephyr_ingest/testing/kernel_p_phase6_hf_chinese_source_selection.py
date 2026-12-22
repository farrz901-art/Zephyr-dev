from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

P6_Q01_HF_CHINESE_SOURCE_SELECTION_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_hf_chinese_source_selection_v1"
)
P6_Q01_HF_CHINESE_SOURCE_SELECTION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-HF-CHINESE-SOURCE-SELECTION01"
)
P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID: Final[str] = "ChatDOC/OCRFlux-bench-single"
P6_Q01_HF_CHINESE_PRIMARY_REVISION: Final[str] = "2ef2080038c7ce9696e34d2b59a7e81c3eb0c600"
P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_q01_hf_chinese_source_selection.json"
)
P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256: Final[str] = (
    "c65a6b5b04c9d6cbedf48c1b5115552435b0f2896861b6a9082b9a464a850bd7"
)
P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256: Final[str] = (
    "acdf8bb7b021cf241e1e45b6f584854f0f8e18e1935743cb2d74f1730b5a6e21"
)

_MAX_BYTES: Final[int] = 64_000
_TOP_LEVEL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "authority_effect",
        "blockers",
        "candidates",
        "decision",
        "evidence_sha256",
        "gate_id",
        "next_gate",
        "nonclaims",
        "observed_at_utc",
        "quality_question",
        "schema_version",
        "slice_id",
    }
)
_EXPECTED_BLOCKERS: Final[tuple[str, ...]] = (
    "primary_pdf_archive_not_acquired_or_locally_verified",
    "primary_pdf_name_to_archive_member_mapping_not_verified",
    "primary_per_asset_source_provenance_not_independently_enumerated",
    "public_hf_terms_source_policy_reconciliation_not_completed",
    "primary_source_document_grouping_is_candidate_only",
    "chinese_vs_mixed_language_classifier_not_frozen",
    "dataset_specific_roles_not_assigned",
    "sealed_holdout_not_created",
    "slice_authority_reconciliation_not_completed",
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "ocrflux_asset_bytes_locally_verified_not_claimed",
    "ocrflux_upstream_document_redistribution_not_claimed",
    "ocrflux_source_document_grouping_authorized_not_claimed",
    "chiknowpo_modern_document_representativeness_not_claimed",
    "chineseocrbench_canonical_transcription_not_claimed",
    "chinese_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class HfChineseSourceSelectionValidationError(ValueError):
    """Raised when the frozen Chinese Hugging Face source decision drifts."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _fail(label: str) -> NoReturn:
    raise HfChineseSourceSelectionValidationError(f"{label} drifted")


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


def _expect(value: object, expected: object, *, label: str) -> None:
    if type(value) is not type(expected) or value != expected:
        _fail(label)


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
    _expect(value, expected, label=label)


def _expected_primary() -> dict[str, object]:
    return {
        "access": {
            "dataset_card_source_statement": "sampled_from_private_document_datasets",
            "gated": False,
            "license_declaration": "apache-2.0",
            "private": False,
            "redistribution_authority_claimed": False,
        },
        "dataset_card": {
            "bytes": 1_553,
            "sha256": "8eda68e06c8a109693e31bd163e7b6b26db4fda230b6f8bb3f5eaec925905ea0",
        },
        "dataset_id": "ocrflux-bench-single",
        "decision": "selected_for_controlled_acquisition_and_adapter_audit",
        "file_inventory": {
            "data_jsonl": {
                "bytes": 5_917_732,
                "git_blob_id": "a19d8c5d9e8710492463dff5d079eeaef16a269e",
                "sha256": "9ec96ad8d9954df98b5801d080b8c4fd8e73e5896baabe1335f8eb1ad2667c35",
            },
            "file_count": 4,
            "pdf_archive": {
                "bytes": 655_152_927,
                "lfs_sha256": "4cd5b1815cc59c69a64038c7dde7bef418f60e00c4b6e512c9b0dd445f28c95f",
                "path": "pdfs.tar.gz",
            },
            "total_bytes": 661_074_673,
        },
        "ground_truth": {
            "field": "markdown",
            "manual_multi_round_check_claimed_by_dataset_card": True,
            "nonempty_row_count": 2_000,
            "status": "canonical_page_transcription_candidate_pending_adapter_validation",
        },
        "repository_id": P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
        "revision_sha": P6_Q01_HF_CHINESE_PRIMARY_REVISION,
        "role_feasibility": {
            "assigned_role_group_count": 0,
            "cross_language_candidate_group_count": 12,
            "group_pattern": r"(?P<document_id>.+)_(?P<page_number>[0-9]+)\.pdf",
            "group_pattern_failure_count": 0,
            "grouping_status": "candidate_pending_archive_and_adapter_validation",
            "holdout_membership_disclosed": False,
            "source_group_count": 853,
            "zh_source_group_count": 445,
        },
        "schema_audit": {
            "duplicate_pdf_name_count": 0,
            "english_row_count": 1_000,
            "expected_fields": ["language", "markdown", "pdf_name"],
            "language_classifier_diagnostic_status": ("not_executed_pending_frozen_normalization"),
            "language_labels_are_authority_labels": False,
            "row_count": 2_000,
            "unique_pdf_name_count": 2_000,
            "zh_language_label_row_count": 1_000,
        },
    }


def _expected_secondary() -> dict[str, object]:
    return {
        "access": {
            "gated": False,
            "license_declaration": "apache-2.0",
            "private": False,
        },
        "dataset_card_sha256": ("9da6b3b5540d29d0ff8f37a922a19efe74d15666771b1a90d2dc284d3dcb8410"),
        "dataset_id": "chiknowpo",
        "decision": "selected_for_secondary_historical_chinese_robustness_audit",
        "document_count": 13,
        "ground_truth_field": "transcription",
        "limitation": (
            "historical_line_level_htr_does_not_replace_modern_full_page_document_authority"
        ),
        "page_count": 325,
        "repository_id": "calfa-ai/chiknowpo",
        "revision_sha": "be857420a96e49b009ef0d3b74fbd6d1b28d5c87",
        "row_count": 13_634,
        "source_group_fields": ["doc_id", "source_page"],
    }


def _expected_rejected_primary() -> dict[str, object]:
    return {
        "access": {
            "gated": False,
            "license_declaration": "apache-2.0",
            "private": False,
        },
        "dataset_card_sha256": ("e71d3ed0e9550647ca70702edb10be4a10fbe229a5d421b5018e929fed6e456c"),
        "dataset_id": "chineseocrbench",
        "decision": "rejected_as_primary_chinese_transcription_authority_source",
        "reason": "qa_answer_labels_are_not_complete_page_transcription_ground_truth",
        "repository_id": "SWHL/ChineseOCRBench",
        "revision_sha": "857e91af744e05b234c504caf900f932f236de71",
    }


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise HfChineseSourceSelectionValidationError(f"duplicate JSON key: {key}")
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


def _read_json(path: Path) -> tuple[dict[str, object], bytes]:
    unresolved = path.absolute()
    if ".." in path.parts or _path_has_link_component(unresolved):
        raise HfChineseSourceSelectionValidationError("selection path boundary is invalid")
    try:
        before = unresolved.lstat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or not 0 < before.st_size <= _MAX_BYTES
        ):
            raise HfChineseSourceSelectionValidationError(
                "selection must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(unresolved, flags)
        try:
            opened_before = os.fstat(descriptor)
            raw = os.read(descriptor, _MAX_BYTES + 1)
            opened_after = os.fstat(descriptor)
        finally:
            os.close(descriptor)
        after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except HfChineseSourceSelectionValidationError:
        raise
    except OSError as exc:
        raise HfChineseSourceSelectionValidationError("selection cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != before.st_size
        or len(raw) > _MAX_BYTES
        or opened_before.st_nlink != 1
        or not os.path.samestat(before, opened_before)
        or not os.path.samestat(opened_before, opened_after)
        or not os.path.samestat(opened_after, after)
        or resolved_before != resolved_after
    ):
        raise HfChineseSourceSelectionValidationError("selection path identity drifted while read")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HfChineseSourceSelectionValidationError(
            "selection must be strict UTF-8 JSON"
        ) from exc
    return _object(value, label="selection"), raw


def validate_hf_chinese_source_selection_v1(value: object) -> dict[str, object]:
    selection = _object(value, label="selection")
    _exact_keys(selection, _TOP_LEVEL_KEYS, label="selection")
    _expect(selection["schema_version"], P6_Q01_HF_CHINESE_SOURCE_SELECTION_SCHEMA, label="schema")
    _expect(selection["gate_id"], P6_Q01_HF_CHINESE_SOURCE_SELECTION_GATE_ID, label="gate")
    _expect(selection["slice_id"], "chinese", label="slice")
    _expect(
        selection["decision"],
        "primary_and_secondary_sources_selected_pending_dataset_specific_acquisition_and_authority_chain",
        label="decision",
    )
    _expect(selection["blockers"], list(_EXPECTED_BLOCKERS), label="blockers")
    _expect(selection["nonclaims"], list(_EXPECTED_NONCLAIMS), label="nonclaims")
    _expect(
        selection["next_gate"],
        "Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01",
        label="next gate",
    )

    effect = _object(selection["authority_effect"], label="authority effect")
    _exact_keys(
        effect,
        frozenset(
            {
                "acquisition_authorized",
                "chinese_slice_authorized",
                "main_authority_registry_changed",
                "provider_executed",
                "roles_assigned",
                "sealed_holdout_created",
            }
        ),
        label="authority effect",
    )
    if any(value is not False for value in effect.values()):
        _fail("authority effect")

    candidates = _object(selection["candidates"], label="candidates")
    _exact_keys(
        candidates, frozenset({"primary", "secondary", "rejected_primary"}), label="candidates"
    )
    _expect_exact(candidates["primary"], _expected_primary(), label="primary")
    _expect_exact(candidates["secondary"], _expected_secondary(), label="secondary")
    _expect_exact(
        candidates["rejected_primary"],
        _expected_rejected_primary(),
        label="rejected primary",
    )

    unsigned = dict(selection)
    evidence = unsigned.pop("evidence_sha256")
    _expect(
        evidence,
        hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest(),
        label="evidence seal",
    )
    _expect(
        evidence,
        P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
        label="accepted evidence seal",
    )
    return selection


def load_hf_chinese_source_selection_v1(
    path: Path = P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH,
) -> dict[str, object]:
    selection, raw = _read_json(path)
    _expect(
        hashlib.sha256(raw).hexdigest(),
        P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256,
        label="file seal",
    )
    return validate_hf_chinese_source_selection_v1(selection)

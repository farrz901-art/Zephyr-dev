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
    "d4d347a95bcf6a14a6ed2dc522a02df610446dc61d2c01f8ee1e14c4175a8ee4"
)
P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256: Final[str] = (
    "68e2a47971d00d63fbdef88cac515ee238cad9e51fee6aeb65a581047d3b598f"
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
        "Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01",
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
    primary = _object(candidates["primary"], label="primary")
    _expect(
        primary["repository_id"],
        P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
        label="primary repository",
    )
    _expect(primary["revision_sha"], P6_Q01_HF_CHINESE_PRIMARY_REVISION, label="primary revision")
    _expect(
        primary["decision"],
        "selected_for_controlled_acquisition_and_adapter_audit",
        label="primary decision",
    )
    audit = _object(primary["schema_audit"], label="primary schema audit")
    _expect(audit["row_count"], 2000, label="primary row count")
    _expect(audit["zh_language_label_row_count"], 1000, label="primary Chinese rows")
    _expect(audit["duplicate_pdf_name_count"], 0, label="primary duplicate names")
    roles = _object(primary["role_feasibility"], label="primary role feasibility")
    _expect(roles["assigned_role_group_count"], 0, label="assigned roles")
    _expect(roles["holdout_membership_disclosed"], False, label="holdout disclosure")

    secondary = _object(candidates["secondary"], label="secondary")
    _expect(secondary["repository_id"], "calfa-ai/chiknowpo", label="secondary repository")
    _expect(
        secondary["decision"],
        "selected_for_secondary_historical_chinese_robustness_audit",
        label="secondary decision",
    )
    rejected = _object(candidates["rejected_primary"], label="rejected primary")
    _expect(rejected["repository_id"], "SWHL/ChineseOCRBench", label="rejected repository")
    _expect(
        rejected["reason"],
        "qa_answer_labels_are_not_complete_page_transcription_ground_truth",
        label="rejection reason",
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

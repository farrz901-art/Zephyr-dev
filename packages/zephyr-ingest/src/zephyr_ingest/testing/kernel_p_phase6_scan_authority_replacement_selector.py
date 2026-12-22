from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

P6_Q01_SCAN_REPLACEMENT_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_selector_v1"
)
P6_Q01_SCAN_REPLACEMENT_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-SCAN01"
)
P6_Q01_SCAN_REPLACEMENT_DATASET_ID: Final[str] = "ocr-d-gt-vd-sbb"
P6_Q01_SCAN_REPLACEMENT_RECORD_ID: Final[int] = 17_395_956
P6_Q01_SCAN_REPLACEMENT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_scan_authority_replacement_selector.json"
)
P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256: Final[str] = (
    "cc3c39d93af866f235b59e15cc0d57bc202a91cdc4606e6cb9706d979332ffe8"
)
P6_Q01_SCAN_REPLACEMENT_FILE_SHA256: Final[str] = (
    "18b94b685b5e8bd35f70e57c8965240cc6d48637755605879310cd66d170c28b"
)

_MAX_SELECTOR_BYTES: Final[int] = 128_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_TOP_LEVEL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "authority_effect",
        "blockers",
        "candidate_review",
        "corpus_downloaded",
        "decision",
        "dataset",
        "evidence_sha256",
        "gate_id",
        "metadata_scan",
        "nonclaims",
        "observed_at",
        "official_release",
        "published_files",
        "role_readiness",
        "schema_version",
        "selection_scope",
        "terms",
    }
)
_DATASET_KEYS: Final[frozenset[str]] = frozenset(
    {
        "dataset_id",
        "languages",
        "license_id",
        "publisher",
        "release_date",
        "release_version",
        "source_work_rights_statement",
        "title",
    }
)
_METADATA_SCAN_KEYS: Final[frozenset[str]] = frozenset(
    {
        "corpus_archive_count",
        "file_listing_row_count",
        "full_page_pair_count",
        "ground_truth_character_count",
        "mapping_alias_mismatch",
        "mapping_row_count",
        "max_pages_per_work",
        "metadata_file_count",
        "min_pages_per_work",
        "page_xml_count",
        "publisher_stated_capture_accuracy",
        "published_file_count",
        "tif_count",
        "unbalanced_image_truth_pair_count",
        "work_group_count",
    }
)
_EXPECTED_METADATA_SCAN_INTEGERS: Final[tuple[tuple[str, int], ...]] = (
    ("corpus_archive_count", 1),
    ("file_listing_row_count", 696),
    ("full_page_pair_count", 348),
    ("ground_truth_character_count", 486_098),
    ("mapping_row_count", 67),
    ("max_pages_per_work", 49),
    ("metadata_file_count", 3),
    ("min_pages_per_work", 4),
    ("page_xml_count", 348),
    ("published_file_count", 4),
    ("tif_count", 348),
    ("unbalanced_image_truth_pair_count", 0),
    ("work_group_count", 67),
)
_EXPECTED_BLOCKERS: Final[tuple[str, ...]] = (
    "corpus_archive_not_acquired_or_locally_sha256_verified",
    "directory_mapping_alias_not_reconciled",
    "zephyr_adapter_not_implemented",
    "evaluation_roles_not_assigned",
    "sealed_holdout_not_created",
    "slice_authority_reconciliation_not_completed",
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "scan_slice_authority_not_claimed",
    "scan_corpus_acquisition_not_claimed",
    "scan_adapter_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class ScanAuthorityReplacementSelectorValidationError(ValueError):
    """Raised when the pinned replacement selection drifts or overclaims."""


class ScanAuthorityReplacementAcquisitionNotAuthorizedError(RuntimeError):
    """Raised when acquisition is attempted through the scan-only selector."""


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
            raise ScanAuthorityReplacementSelectorValidationError(f"duplicate JSON key: {key}")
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
        raise ScanAuthorityReplacementSelectorValidationError("selector path boundary is invalid")
    unresolved = path.absolute()
    if _path_has_link_component(unresolved):
        raise ScanAuthorityReplacementSelectorValidationError("selector path traverses a link")
    try:
        path_before = unresolved.lstat()
        if (
            not stat.S_ISREG(path_before.st_mode)
            or path_before.st_nlink != 1
            or path_before.st_size <= 0
            or path_before.st_size > _MAX_SELECTOR_BYTES
        ):
            raise ScanAuthorityReplacementSelectorValidationError(
                "selector must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_file_opener) as stream:
            opened_before = os.fstat(stream.fileno())
            raw = stream.read(_MAX_SELECTOR_BYTES + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except ScanAuthorityReplacementSelectorValidationError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementSelectorValidationError("selector cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != path_before.st_size
        or len(raw) > _MAX_SELECTOR_BYTES
        or not stat.S_ISREG(opened_before.st_mode)
        or opened_before.st_nlink != 1
        or not os.path.samestat(path_before, opened_before)
        or not os.path.samestat(opened_before, opened_after)
        or not os.path.samestat(opened_after, path_after)
        or opened_before.st_size != opened_after.st_size
        or opened_before.st_mtime_ns != opened_after.st_mtime_ns
        or opened_before.st_ctime_ns != opened_after.st_ctime_ns
        or resolved_before != resolved_after
    ):
        raise ScanAuthorityReplacementSelectorValidationError(
            "selector path identity drifted while read"
        )
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ScanAuthorityReplacementSelectorValidationError(
            "selector must be UTF-8 JSON"
        ) from exc
    return _object(value, label="selector"), raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} must be an exact object")
    mapping = cast("dict[object, object]", value)
    if not all(type(key) is str for key in mapping):
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} must use string keys")
    return cast("dict[str, object]", mapping)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or value != value.strip():
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} must be a non-empty string")
    return value


def _integer(value: object, *, label: str) -> int:
    if type(value) is not int:
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} must be an exact integer")
    return value


def _string_list(value: object, *, label: str) -> tuple[str, ...]:
    if type(value) is not list:
        raise ScanAuthorityReplacementSelectorValidationError(f"{label} must be an exact array")
    values = tuple(
        _string(item, label=f"{label}[{index}]")
        for index, item in enumerate(cast("list[object]", value))
    )
    if not values or len(values) != len(set(values)):
        raise ScanAuthorityReplacementSelectorValidationError(
            f"{label} must be non-empty and unique"
        )
    return values


def _fail(label: str) -> NoReturn:
    raise ScanAuthorityReplacementSelectorValidationError(f"{label} drifted")


def validate_scan_authority_replacement_selector_v1(
    value: object,
) -> dict[str, object]:
    selector = _object(value, label="selector")
    _exact_keys(selector, _TOP_LEVEL_KEYS, label="selector")
    if selector["schema_version"] != P6_Q01_SCAN_REPLACEMENT_SCHEMA:
        _fail("selector schema")
    if selector["gate_id"] != P6_Q01_SCAN_REPLACEMENT_GATE_ID:
        _fail("selector gate")
    if selector["decision"] != "selected_pending_acquisition":
        _fail("selector decision")
    if selector["corpus_downloaded"] is not False:
        _fail("corpus download boundary")

    evidence_sha256 = _string(selector["evidence_sha256"], label="evidence_sha256")
    if _SHA256_RE.fullmatch(evidence_sha256) is None:
        _fail("evidence SHA256")
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]
    if (
        evidence_sha256 != P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256
        or _sha256_bytes(_canonical_json_bytes(unsigned)) != evidence_sha256
    ):
        _fail("selector semantic seal")

    dataset = _object(selector["dataset"], label="dataset")
    _exact_keys(dataset, _DATASET_KEYS, label="dataset")
    if (
        dataset.get("dataset_id") != P6_Q01_SCAN_REPLACEMENT_DATASET_ID
        or dataset.get("license_id") != "CC-BY-4.0"
        or dataset.get("release_version") != "1"
        or dataset.get("source_work_rights_statement") != "Public-Domain-Mark-1.0"
    ):
        _fail("selected dataset binding")
    release = _object(selector["official_release"], label="official_release")
    if (
        _integer(release.get("api_revision"), label="official_release.api_revision") != 6
        or _integer(
            release.get("concept_record_id"),
            label="official_release.concept_record_id",
        )
        != 17_395_955
        or _integer(release.get("record_id"), label="official_release.record_id")
        != P6_Q01_SCAN_REPLACEMENT_RECORD_ID
        or release.get("doi") != "10.5281/zenodo.17395956"
        or release.get("status") != "published"
        or release.get("access_right") != "open"
    ):
        _fail("official release binding")

    metadata_scan = _object(selector["metadata_scan"], label="metadata_scan")
    _exact_keys(metadata_scan, _METADATA_SCAN_KEYS, label="metadata_scan")
    metadata_integers: dict[str, int] = {}
    for key, expected in _EXPECTED_METADATA_SCAN_INTEGERS:
        observed = _integer(metadata_scan.get(key), label=f"metadata_scan.{key}")
        metadata_integers[key] = observed
        if observed != expected:
            _fail("metadata scan counts")
    alias = _object(
        metadata_scan.get("mapping_alias_mismatch"),
        label="metadata_scan.mapping_alias_mismatch",
    )
    if _integer(alias.get("count"), label="metadata_scan.mapping_alias_mismatch.count") != 1 or (
        alias.get("status") != "must_be_explicitly_reconciled_by_acquisition_gate"
    ):
        _fail("mapping alias boundary")

    files = selector["published_files"]
    if type(files) is not list:
        _fail("published file inventory")
    file_items = cast("list[object]", files)
    if len(file_items) != metadata_integers["published_file_count"]:
        _fail("published file inventory")
    file_map: dict[str, dict[str, object]] = {}
    for index, item in enumerate(file_items):
        file_object = _object(item, label=f"published_files[{index}]")
        key = _string(file_object.get("key"), label=f"published_files[{index}].key")
        _integer(file_object.get("size_bytes"), label=f"published_files[{index}].size_bytes")
        file_map[key] = file_object
    if frozenset(file_map) != frozenset(
        {
            "MappingDirectoryName-PPN.csv",
            "OCR-D-GT-VD-SBB-filelisting.csv",
            "OCR-D-GT-VD-SBB.md",
            "OCR-D-GT-VD-SBB.zip",
        }
    ):
        _fail("published file names")
    archive = file_map["OCR-D-GT-VD-SBB.zip"]
    if (
        archive.get("size_bytes") != 796_742_989
        or archive.get("md5") != "757b1fb86979b97847ef86795f06d660"
        or archive.get("sha256")
        != "19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975"
        or archive.get("sha256_status")
        != "publisher_datasheet_only_pending_local_acquisition_verification"
    ):
        _fail("corpus archive binding")

    roles = _object(selector["role_readiness"], label="role_readiness")
    if (
        _integer(
            roles.get("assigned_document_group_count"),
            label="role_readiness.assigned_document_group_count",
        )
        != 0
        or _integer(
            roles.get("available_document_group_count"),
            label="role_readiness.available_document_group_count",
        )
        != 67
        or roles.get("page_level_random_split_allowed") is not False
        or roles.get("document_group_split_required") is not True
        or roles.get("holdout_membership_disclosed") is not False
    ):
        _fail("role readiness boundary")
    if roles.get("required_roles") != ["calibration", "candidate", "holdout"]:
        _fail("required evaluation roles")

    authority = _object(selector["authority_effect"], label="authority_effect")
    if authority != {
        "historical_newspapers_blocker_bypassed": False,
        "main_slice_authority_changed": False,
        "scan_authority_granted": False,
    }:
        _fail("authority effect")
    if _string_list(selector["blockers"], label="blockers") != _EXPECTED_BLOCKERS:
        _fail("blockers")
    if _string_list(selector["nonclaims"], label="nonclaims") != _EXPECTED_NONCLAIMS:
        _fail("nonclaims")
    return selector


def load_scan_authority_replacement_selector_v1(
    path: Path = P6_Q01_SCAN_REPLACEMENT_PATH,
) -> dict[str, object]:
    selector, raw = _read_json(path)
    validated = validate_scan_authority_replacement_selector_v1(selector)
    if path == P6_Q01_SCAN_REPLACEMENT_PATH and (
        _sha256_bytes(raw) != P6_Q01_SCAN_REPLACEMENT_FILE_SHA256
    ):
        _fail("checked-in selector file seal")
    return validated


def assert_scan_authority_replacement_acquisition_authorized_v1(
    path: Path = P6_Q01_SCAN_REPLACEMENT_PATH,
) -> NoReturn:
    selector = load_scan_authority_replacement_selector_v1(path)
    blockers = ", ".join(_string_list(selector["blockers"], label="blockers"))
    raise ScanAuthorityReplacementAcquisitionNotAuthorizedError(
        f"scan replacement acquisition requires a separate gate: {blockers}"
    )

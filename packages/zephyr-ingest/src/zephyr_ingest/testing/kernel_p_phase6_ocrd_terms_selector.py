from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

P6_Q01_OCRD_TERMS_SELECTOR_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01-HF02"
P6_Q01_OCRD_TERMS_SELECTOR_SCHEMA: Final[str] = "kernel_p_phase6_ocrd_terms_selector_decision_v2"
P6_Q01_OCRD_DATASET_ID: Final[str] = "ocr-d-gt-structure-text"
P6_Q01_OCRD_RELEASE_TAG: Final[str] = "v1.5.0"
P6_Q01_OCRD_RELEASE_COMMIT: Final[str] = "839415462579c0f2fc049afbcdd3a87dcd699970"
P6_Q01_OCRD_TERMS_SELECTOR_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocrd_terms_selector.json"
)
P6_Q01_OCRD_DOCUMENT_GROUPS_SHA256: Final[str] = (
    "29616807f6c3f809a08af16c7bf946769b543af67b22bc68f60ef015ff550248"
)
P6_Q01_OCRD_TERMS_SELECTOR_EVIDENCE_SHA256: Final[str] = (
    "ad0ea5598448e2d47b18f9e4d215ddf8fb2ef06a43d3d50bffec7e284e68f258"
)
P6_Q01_OCRD_TERMS_SELECTOR_FILE_SHA256: Final[str] = (
    "9613d585a43c82dd0f3d12709ff70d30a7b771352be8a6e3c18e461d9aa4c146"
)

_MAX_DECISION_BYTES: Final[int] = 2 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_GIT_SHA_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
_EXPECTED_LANGUAGE_COUNTS: Final[dict[str, int]] = {
    "deu": 57,
    "ger": 2,
    "lat": 10,
}
_EXPECTED_BLOCKERS: Final[tuple[str, ...]] = (
    "image_rights_per_asset_unresolved",
    "corpus_archive_sha256_not_published",
    "release_tree_archive_mismatch",
    "english_positive_document_groups_absent",
    "mixed_language_positive_document_groups_absent",
    "degraded_positive_document_groups_absent",
    "clean_positive_document_groups_absent",
    "evaluation_role_assignment_not_authorized",
    "acquisition_entrypoint_not_integrated",
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "ocrd_dataset_authority_not_claimed",
    "ocrd_acquisition_not_authorized",
    "ocrd_archive_integrity_not_claimed",
    "ocrd_image_reuse_rights_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "scan_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "clean_slice_authority_not_claimed",
    "english_slice_authority_not_claimed",
    "mixed_language_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "holdout_membership_not_claimed",
    "repository_wide_acquisition_enforcement_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_EXPECTED_SLICE_INVENTORY: Final[tuple[dict[str, object], ...]] = (
    {
        "authority_document_group_count": 0,
        "evidence_status": "positive_archive_and_mets_candidate",
        "positive_document_group_count": 68,
        "slice_id": "scan",
        "status": "candidate_blocked_by_image_rights_and_archive_checksums",
    },
    {
        "authority_document_group_count": 0,
        "evidence_status": "corpus_aggregate_label_only",
        "positive_document_group_count": 0,
        "slice_id": "degraded",
        "status": "blocked_missing_per_document_positive_evidence",
    },
    {
        "authority_document_group_count": 0,
        "evidence_status": "positive_evidence_absent",
        "positive_document_group_count": 0,
        "slice_id": "clean",
        "status": "blocked_absence_must_not_be_inferred_as_clean",
    },
    {
        "authority_document_group_count": 0,
        "evidence_status": "per_document_mets_language_scan",
        "positive_document_group_count": 0,
        "slice_id": "english",
        "status": "blocked_no_eng_document_group",
    },
    {
        "authority_document_group_count": 0,
        "evidence_status": "corpus_aggregate_label_only",
        "positive_document_group_count": 0,
        "slice_id": "mixed_language",
        "status": "blocked_no_per_document_mixed_language_evidence",
    },
)


class OcrdTermsSelectorValidationError(ValueError):
    """Raised when the pinned OCR-D decision drifts or overclaims."""


class OcrdAcquisitionNotAuthorizedError(RuntimeError):
    """Raised when code attempts acquisition through the blocked OCR-D decision."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OcrdTermsSelectorValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json(path: Path) -> tuple[dict[str, object], bytes]:
    try:
        stat_before = path.stat()
        if (
            not path.is_file()
            or path.is_symlink()
            or path.is_junction()
            or stat_before.st_nlink != 1
            or stat_before.st_size <= 0
            or stat_before.st_size > _MAX_DECISION_BYTES
        ):
            raise OcrdTermsSelectorValidationError("OCR-D decision file is invalid")
        raw = path.read_bytes()
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
        )
        stat_after = path.stat()
    except OcrdTermsSelectorValidationError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise OcrdTermsSelectorValidationError("OCR-D decision file cannot be read") from exc
    if (
        len(raw) != stat_before.st_size
        or stat_after.st_size != stat_before.st_size
        or stat_after.st_mtime_ns != stat_before.st_mtime_ns
        or stat_after.st_ctime_ns != stat_before.st_ctime_ns
    ):
        raise OcrdTermsSelectorValidationError("OCR-D decision changed while read")
    return _object(value, label="OCR-D decision"), raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise OcrdTermsSelectorValidationError(f"{label} must be an exact object")
    mapping = cast("dict[object, object]", value)
    if not all(type(key) is str for key in mapping):
        raise OcrdTermsSelectorValidationError(f"{label} must use string keys")
    return cast("dict[str, object]", mapping)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise OcrdTermsSelectorValidationError(f"{label} must be an exact object")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or value != value.strip():
        raise OcrdTermsSelectorValidationError(f"{label} must be a non-empty string")
    return value


def _integer(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise OcrdTermsSelectorValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise OcrdTermsSelectorValidationError(f"{label} must be lowercase SHA256")
    return text


def _git_sha(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _GIT_SHA_RE.fullmatch(text) is None:
        raise OcrdTermsSelectorValidationError(f"{label} must be a lowercase Git SHA")
    return text


def _string_list(value: object, *, label: str, allow_empty: bool = False) -> tuple[str, ...]:
    if type(value) is not list:
        raise OcrdTermsSelectorValidationError(f"{label} must be an exact array")
    values = cast("list[object]", value)
    items = tuple(_string(item, label=f"{label}[{index}]") for index, item in enumerate(values))
    if (not allow_empty and not items) or len(items) != len(set(items)):
        raise OcrdTermsSelectorValidationError(f"{label} must be unique")
    return items


def _validate_official_sources(value: object) -> None:
    sources = _object(value, label="official_sources")
    _exact_keys(
        sources,
        frozenset(
            {
                "data_notice_receipt",
                "license_file_sha256",
                "license_file_url",
                "metadata_file_sha256",
                "metadata_file_url",
                "overview_url",
                "repository_url",
            }
        ),
        label="official_sources",
    )
    data_notice = _object(
        sources["data_notice_receipt"],
        label="official_sources.data_notice_receipt",
    )
    _exact_keys(
        data_notice,
        frozenset(
            {
                "blob_sha",
                "commit_sha",
                "ground_truth_license_statement",
                "image_rights_caveat",
                "path",
                "rendered_url",
                "repository_url",
                "sha256",
                "size_bytes",
                "source_url",
            }
        ),
        label="official_sources.data_notice_receipt",
    )
    if data_notice != {
        "blob_sha": "d93c6f07198a896104b22d6569e8f5ae9739b604",
        "commit_sha": "c1f6439c6f2e02f6388a2f46785bbaa2499191ba",
        "ground_truth_license_statement": "CC-BY-SA",
        "image_rights_caveat": ("different_licenses_may_exist_contact_project_or_owning_library"),
        "path": "site/en/data.md",
        "rendered_url": "https://ocr-d.de/en/data.html",
        "repository_url": "https://github.com/OCR-D/ocrd-website",
        "sha256": "156d68c157d1213a7b974ab99c2a8a93b4961dcfbb6513e62dbf86204f686d9a",
        "size_bytes": 3463,
        "source_url": (
            "https://raw.githubusercontent.com/OCR-D/ocrd-website/"
            "c1f6439c6f2e02f6388a2f46785bbaa2499191ba/site/en/data.md"
        ),
    }:
        raise OcrdTermsSelectorValidationError("OCR-D data notice receipt drifted")
    if sources != {
        "data_notice_receipt": data_notice,
        "license_file_sha256": ("187442db4df3afd21f2f0525739fd4beac28a62daaba3ee8d3533f60e7c33ec7"),
        "license_file_url": (
            "https://raw.githubusercontent.com/OCR-D/gt_structure_text/"
            f"{P6_Q01_OCRD_RELEASE_COMMIT}/LICENSE.md"
        ),
        "metadata_file_sha256": (
            "27251c614129c31c1175d4e0505323438683cd8609feb57ede448ac8e956be13"
        ),
        "metadata_file_url": (
            "https://raw.githubusercontent.com/OCR-D/gt_structure_text/"
            f"{P6_Q01_OCRD_RELEASE_COMMIT}/METADATA.yml"
        ),
        "overview_url": "https://ocr-d.de/gt_structure_text/overview.html",
        "repository_url": "https://github.com/OCR-D/gt_structure_text",
    }:
        raise OcrdTermsSelectorValidationError("OCR-D official source binding drifted")


def _validate_release(value: object) -> None:
    release = _object(value, label="release")
    _exact_keys(
        release,
        frozenset(
            {
                "asset_count",
                "corpus_archive_bytes",
                "corpus_archive_count",
                "created_at",
                "metadata_asset",
                "name",
                "published_at",
                "release_api_url",
                "release_id",
                "release_url",
                "data_tree_sha",
                "tag_commit_sha",
                "tag_name",
                "updated_at",
            }
        ),
        label="release",
    )
    metadata_asset = _object(release["metadata_asset"], label="release.metadata_asset")
    _exact_keys(
        metadata_asset,
        frozenset(
            {
                "asset_id",
                "name",
                "sha256",
                "size_bytes",
                "upstream_digest_published",
                "url",
            }
        ),
        label="release.metadata_asset",
    )
    if metadata_asset != {
        "asset_id": 240646482,
        "name": "metadata-v69.zip",
        "sha256": "39e87d04d9547282105dc9af30f2a4b8aa5bb36d8a4bf4ce561aaac762695451",
        "size_bytes": 6510,
        "upstream_digest_published": False,
        "url": (
            "https://github.com/OCR-D/gt_structure_text/releases/download/v1.5.0/metadata-v69.zip"
        ),
    }:
        raise OcrdTermsSelectorValidationError("OCR-D metadata asset binding drifted")
    expected = {
        "asset_count": 70,
        "corpus_archive_bytes": 1_636_163_418,
        "corpus_archive_count": 68,
        "created_at": "2024-07-31T11:30:18Z",
        "metadata_asset": metadata_asset,
        "name": "Release 68_v1.5.0",
        "published_at": "2024-07-31T11:37:03Z",
        "release_api_url": (
            "https://api.github.com/repos/OCR-D/gt_structure_text/releases/168024534"
        ),
        "release_id": 168024534,
        "release_url": ("https://github.com/OCR-D/gt_structure_text/releases/tag/v1.5.0"),
        "data_tree_sha": "9035633703e75cfaadec64c4ec648f9bda25509d",
        "tag_commit_sha": P6_Q01_OCRD_RELEASE_COMMIT,
        "tag_name": P6_Q01_OCRD_RELEASE_TAG,
        "updated_at": "2025-03-25T14:04:26Z",
    }
    if release != expected:
        raise OcrdTermsSelectorValidationError("OCR-D release binding drifted")


def _validate_terms(value: object) -> None:
    terms = _object(value, label="terms")
    _exact_keys(
        terms,
        frozenset(
            {
                "acquisition_allowed",
                "commercial_use_allowed",
                "decision",
                "image_rights_status",
                "license_id",
                "redistribution_allowed",
                "repository_material_terms_status",
            }
        ),
        label="terms",
    )
    if terms != {
        "acquisition_allowed": False,
        "commercial_use_allowed": False,
        "decision": "blocked_pending_per_asset_image_rights",
        "image_rights_status": "unresolved_official_notice_requires_separate_clearance",
        "license_id": "CC-BY-SA-4.0",
        "redistribution_allowed": False,
        "repository_material_terms_status": "source_defined",
    }:
        raise OcrdTermsSelectorValidationError("OCR-D terms decision drifted")


def _validate_document_groups(value: object) -> None:
    if type(value) is not list:
        raise OcrdTermsSelectorValidationError("document_groups must be an exact array")
    groups = cast("list[object]", value)
    if len(groups) != 69:
        raise OcrdTermsSelectorValidationError("OCR-D document-group count drifted")
    if _sha256_bytes(_canonical_json_bytes(groups)) != P6_Q01_OCRD_DOCUMENT_GROUPS_SHA256:
        raise OcrdTermsSelectorValidationError("OCR-D document-group inventory drifted")

    document_ids: list[str] = []
    archive_names: list[str] = []
    archive_ids: list[int] = []
    archive_bytes = 0
    page_count = 0
    language_counts: dict[str, int] = {}
    missing_archives: list[str] = []
    for index, raw_group in enumerate(groups):
        group = _object(raw_group, label=f"document_groups[{index}]")
        _exact_keys(
            group,
            frozenset(
                {
                    "archive_asset_id",
                    "archive_name",
                    "archive_sha256",
                    "archive_sha256_status",
                    "archive_size_bytes",
                    "document_id",
                    "languages",
                    "mets_blob_sha",
                    "page_count",
                }
            ),
            label=f"document_groups[{index}]",
        )
        document_id = _string(group["document_id"], label=f"document_groups[{index}].document_id")
        document_ids.append(document_id)
        page_count += _integer(
            group["page_count"],
            label=f"document_groups[{index}].page_count",
            minimum=1,
        )
        _git_sha(group["mets_blob_sha"], label=f"document_groups[{index}].mets_blob_sha")
        languages = _string_list(
            group["languages"],
            label=f"document_groups[{index}].languages",
        )
        if len(languages) != 1:
            raise OcrdTermsSelectorValidationError(
                "OCR-D per-document mixed-language evidence is absent"
            )
        language_counts[languages[0]] = language_counts.get(languages[0], 0) + 1
        if group["archive_name"] is None:
            if (
                group["archive_asset_id"] is not None
                or group["archive_size_bytes"] is not None
                or group["archive_sha256"] is not None
                or group["archive_sha256_status"] != "not_applicable_missing_archive"
            ):
                raise OcrdTermsSelectorValidationError("missing OCR-D archive facts drifted")
            missing_archives.append(document_id)
            continue
        archive_name = _string(
            group["archive_name"],
            label=f"document_groups[{index}].archive_name",
        )
        archive_id = _integer(
            group["archive_asset_id"],
            label=f"document_groups[{index}].archive_asset_id",
            minimum=1,
        )
        size = _integer(
            group["archive_size_bytes"],
            label=f"document_groups[{index}].archive_size_bytes",
            minimum=1,
        )
        if (
            archive_name != f"{document_id}.ocrd.zip"
            or group["archive_sha256"] is not None
            or group["archive_sha256_status"] != "upstream_not_published"
        ):
            raise OcrdTermsSelectorValidationError("OCR-D archive binding drifted")
        archive_names.append(archive_name)
        archive_ids.append(archive_id)
        archive_bytes += size

    if document_ids != sorted(document_ids) or len(document_ids) != len(set(document_ids)):
        raise OcrdTermsSelectorValidationError("OCR-D document groups must be sorted and unique")
    if (
        len(archive_names) != 68
        or len(archive_names) != len(set(archive_names))
        or len(archive_ids) != len(set(archive_ids))
        or archive_bytes != 1_636_163_418
        or page_count != 217
        or language_counts != _EXPECTED_LANGUAGE_COUNTS
        or missing_archives != ["kant_aufklaerung_1784"]
    ):
        raise OcrdTermsSelectorValidationError("OCR-D source inventory totals drifted")


def _validate_slice_inventory(value: object) -> None:
    if type(value) is not list:
        raise OcrdTermsSelectorValidationError("slice_inventory must be an exact array")
    slices = cast("list[object]", value)
    normalized = tuple(_object(item, label="slice_inventory item") for item in slices)
    if normalized != _EXPECTED_SLICE_INVENTORY:
        raise OcrdTermsSelectorValidationError("OCR-D slice inventory drifted")


def _validate_acquisition_enforcement(value: object) -> None:
    enforcement = _object(value, label="acquisition_enforcement")
    _exact_keys(
        enforcement,
        frozenset(
            {
                "bypass_test_required_before_integration",
                "future_integration_gate",
                "repository_acquisition_callsite_present",
                "required_before_download",
                "scope",
            }
        ),
        label="acquisition_enforcement",
    )
    if enforcement != {
        "bypass_test_required_before_integration": True,
        "future_integration_gate": "Kernel-P-Phase6-P6-Q01-OCRD-ACQUISITION01",
        "repository_acquisition_callsite_present": False,
        "required_before_download": True,
        "scope": "helper_level",
    }:
        raise OcrdTermsSelectorValidationError("OCR-D acquisition enforcement scope drifted")


def validate_ocrd_terms_selector_decision_v2(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(
        payload,
        frozenset(
            {
                "acquisition_authorized",
                "acquisition_enforcement",
                "blockers",
                "corpus_downloaded",
                "dataset_id",
                "decision",
                "document_groups",
                "evidence_sha256",
                "gate_id",
                "main_slice_authority_changed",
                "metadata_asset_persisted",
                "metadata_only_scan",
                "nonclaims",
                "observed_at",
                "official_sources",
                "provider_executed",
                "release",
                "role_assignment",
                "schema_version",
                "slice_inventory",
                "terms",
            }
        ),
        label="OCR-D decision",
    )
    if (
        payload["schema_version"] != P6_Q01_OCRD_TERMS_SELECTOR_SCHEMA
        or payload["gate_id"] != P6_Q01_OCRD_TERMS_SELECTOR_GATE_ID
        or payload["dataset_id"] != P6_Q01_OCRD_DATASET_ID
        or payload["observed_at"] != "2026-07-31"
        or payload["decision"] != "blocked_partial_scan_candidate_only"
        or payload["acquisition_authorized"] is not False
        or payload["corpus_downloaded"] is not False
        or payload["metadata_asset_persisted"] is not False
        or payload["metadata_only_scan"] is not True
        or payload["provider_executed"] is not False
        or payload["main_slice_authority_changed"] is not False
    ):
        raise OcrdTermsSelectorValidationError("OCR-D decision boundary drifted")
    _validate_acquisition_enforcement(payload["acquisition_enforcement"])
    _validate_official_sources(payload["official_sources"])
    _validate_release(payload["release"])
    _validate_terms(payload["terms"])
    _validate_document_groups(payload["document_groups"])
    _validate_slice_inventory(payload["slice_inventory"])

    role_assignment = _object(payload["role_assignment"], label="role_assignment")
    if role_assignment != {
        "assigned_document_group_count": 0,
        "assignment_status": "not_authorized",
        "holdout_membership_disclosed": False,
        "overlap_check_status": "not_applicable_until_authorized",
    }:
        raise OcrdTermsSelectorValidationError("OCR-D role assignment drifted")
    if _string_list(payload["blockers"], label="blockers") != _EXPECTED_BLOCKERS:
        raise OcrdTermsSelectorValidationError("OCR-D blockers drifted")
    if _string_list(payload["nonclaims"], label="nonclaims") != _EXPECTED_NONCLAIMS:
        raise OcrdTermsSelectorValidationError("OCR-D nonclaims drifted")

    seal = _sha256(payload["evidence_sha256"], label="evidence_sha256")
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    if (
        seal != _sha256_bytes(_canonical_json_bytes(unsigned))
        or seal != P6_Q01_OCRD_TERMS_SELECTOR_EVIDENCE_SHA256
    ):
        raise OcrdTermsSelectorValidationError("OCR-D evidence seal drifted")
    return payload


def load_ocrd_terms_selector_decision_v2(
    path: Path = P6_Q01_OCRD_TERMS_SELECTOR_PATH,
) -> dict[str, object]:
    payload, raw = _read_json(path)
    if (
        path == P6_Q01_OCRD_TERMS_SELECTOR_PATH
        and _sha256_bytes(raw) != P6_Q01_OCRD_TERMS_SELECTOR_FILE_SHA256
    ):
        raise OcrdTermsSelectorValidationError("checked-in OCR-D decision bytes drifted")
    return validate_ocrd_terms_selector_decision_v2(payload)


def assert_ocrd_acquisition_authorized_v2(
    path: Path = P6_Q01_OCRD_TERMS_SELECTOR_PATH,
) -> NoReturn:
    decision = load_ocrd_terms_selector_decision_v2(path)
    blockers = ", ".join(cast("list[str]", decision["blockers"]))
    raise OcrdAcquisitionNotAuthorizedError(
        f"OCR-D acquisition is not authorized by the pinned terms/selector decision: {blockers}"
    )


__all__ = [
    "P6_Q01_OCRD_DATASET_ID",
    "P6_Q01_OCRD_DOCUMENT_GROUPS_SHA256",
    "P6_Q01_OCRD_RELEASE_COMMIT",
    "P6_Q01_OCRD_RELEASE_TAG",
    "P6_Q01_OCRD_TERMS_SELECTOR_EVIDENCE_SHA256",
    "P6_Q01_OCRD_TERMS_SELECTOR_FILE_SHA256",
    "P6_Q01_OCRD_TERMS_SELECTOR_GATE_ID",
    "P6_Q01_OCRD_TERMS_SELECTOR_PATH",
    "P6_Q01_OCRD_TERMS_SELECTOR_SCHEMA",
    "OcrdAcquisitionNotAuthorizedError",
    "OcrdTermsSelectorValidationError",
    "assert_ocrd_acquisition_authorized_v2",
    "load_ocrd_terms_selector_decision_v2",
    "validate_ocrd_terms_selector_decision_v2",
]

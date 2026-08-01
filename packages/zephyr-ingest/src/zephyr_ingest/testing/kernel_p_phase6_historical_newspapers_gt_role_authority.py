from __future__ import annotations

import hashlib
import json
import re
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from pathlib import Path
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition import (
    HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
)
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_adapter_classifier import (
    HISTORICAL_NEWSPAPERS_GT_POLICY_PATH,
    HistoricalNewspapersAdapterClassifierValidationError,
    load_historical_newspapers_gt_adapter_classifier_policy_v2,
    run_historical_newspapers_gt_adapter_classifier_v2,
    validate_historical_newspapers_gt_adapter_classifier_manifest_v2,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    OcrSliceAuthorityValidationError,
    load_ocr_slice_authority_registry_v1,
)

P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ROLE-AUTHORITY-DECISION01"
)
P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_DECISION_ID: Final[str] = (
    "historical-newspapers-gt-role-authority-fail-closed-v1"
)
P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_SCHEMA: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_role_authority_decision_v1"
)
P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_historical_newspapers_gt_role_authority_decision.json"
)

_DATASET_ID: Final[str] = "historical-newspapers-ground-truth-v1"
_REVISION: Final[str] = "v1"
_EXPECTED_SOURCE_BINDING_SHA256: Final[str] = (
    "22a29000457f9f94166f9abec4ecc5c6807696a5145674eb6cb13b1bc15803b5"
)
_EXPECTED_ADAPTER_POLICY_SHA256: Final[str] = (
    "98d3c676f03be33d71d49e05dd9c2bf8dab2a47ab19c35e5d53797ee88cc2ceb"
)
_EXPECTED_CASE_SET_SHA256: Final[str] = (
    "e5eace0986f9e85e62d4b8cf4e7f8071402ada0ebbb5078fb792876990e78150"
)
_EXPECTED_ADAPTER_MANIFEST_SHA256: Final[str] = (
    "e1a730280bbdc7f60e9fcdec84ad89db0f82c6aac48e2844edf7518d9461f62b"
)
_EXPECTED_METADATA_INVENTORY_SHA256: Final[str] = (
    "c89909566ea07020b5805435402bc99457b79f15c5a16617eeac57c54706dca9"
)
_EXPECTED_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate", "holdout")
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "historical_newspapers_role_authority_not_claimed",
    "scan_release_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "sealed_holdout_not_authorized",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "production_readiness_not_claimed",
    "Kernel-P-Phase6_complete_not_claimed",
)
_EXPECTED_FORBIDDEN_INPUTS: Final[tuple[str, ...]] = (
    "page_identifier_hash_bucket",
    "page_xml_serialization_order",
    "image_filename_sequence",
    "image_dimensions",
    "ocr_ground_truth_text",
    "provider_output",
    "provider_error",
)
_MAX_CONTROL_BYTES: Final[int] = 2_000_000
_MAX_PAGE_XML_BYTES: Final[int] = 4_000_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_DECLARED_METADATA_KEY_ATTRIBUTES: Final[frozenset[str]] = frozenset(
    {"key", "label", "name", "type"}
)
_GROUPING_FIELD_KEYS: Final[frozenset[str]] = frozenset(
    {
        "document",
        "documentgroup",
        "documentgroupid",
        "documentid",
        "edition",
        "editionid",
        "issue",
        "issueid",
        "newspaper",
        "newspaperid",
        "publication",
        "publicationid",
        "series",
        "seriesid",
        "volume",
        "volumeid",
        "work",
        "workid",
    }
)
_SAFE_DECLARED_KEY_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,63}")


class HistoricalNewspapersRoleAuthorityValidationError(ValueError):
    """Raised when role-authority evidence violates the fail-closed contract."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "role-authority JSON contains duplicate keys"
            )
        result[key] = value
    return result


def _read_file_snapshot(
    path: Path,
    *,
    label: str,
    maximum: int = _MAX_CONTROL_BYTES,
) -> bytes:
    try:
        if path.is_symlink() or path.is_junction() or not path.is_file():
            raise HistoricalNewspapersRoleAuthorityValidationError(
                f"{label} must be a regular file"
            )
        stat_before = path.stat()
        if stat_before.st_size <= 0 or stat_before.st_size > maximum:
            raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} size is invalid")
        raw = path.read_bytes()
        stat_after = path.stat()
    except OSError as exc:
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} cannot be read") from exc
    if (
        stat_before.st_dev != stat_after.st_dev
        or stat_before.st_ino != stat_after.st_ino
        or stat_before.st_mtime_ns != stat_after.st_mtime_ns
        or stat_before.st_size != stat_after.st_size
        or len(raw) != stat_before.st_size
    ):
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} changed while read")
    return raw


def _read_json(path: Path, *, label: str) -> dict[str, object]:
    raw = _read_file_snapshot(path, label=label)
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} is invalid JSON") from exc
    payload = _mapping(value, label=label)
    if raw != _canonical_json_bytes(payload):
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} is not canonical JSON")
    return payload


def _sha256_file(path: Path, *, label: str) -> str:
    return _sha256_bytes(_read_file_snapshot(path, label=label))


def _mapping(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _sequence(value: object, *, label: str) -> list[object]:
    if not isinstance(value, list):
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _sha256(value: object, *, label: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} must be lowercase SHA256")
    return value


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise HistoricalNewspapersRoleAuthorityValidationError(f"{label} keys drifted")


def _local_xml_name(value: str) -> str:
    return value.rsplit("}", 1)[-1].rsplit(":", 1)[-1]


def _normalized_field_key(value: str) -> str:
    return "".join(character for character in value.casefold() if character.isalnum())


def _record_grouping_candidate(value: str, candidates: set[str]) -> None:
    if _normalized_field_key(value) in _GROUPING_FIELD_KEYS:
        candidates.add(value)


def inspect_historical_newspapers_grouping_evidence_v1(
    *,
    source_root: Path,
) -> dict[str, object]:
    try:
        page_xml_path = source_root / "page_xml"
        if (
            source_root.is_symlink()
            or source_root.is_junction()
            or page_xml_path.is_symlink()
            or page_xml_path.is_junction()
        ):
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "Historical Newspapers grouping source is invalid"
            )
        resolved_root = source_root.resolve(strict=True)
        page_xml_root = page_xml_path.resolve(strict=True)
        if (
            resolved_root.is_symlink()
            or resolved_root.is_junction()
            or not resolved_root.is_dir()
            or page_xml_root.is_symlink()
            or page_xml_root.is_junction()
            or not page_xml_root.is_dir()
            or page_xml_root.parent != resolved_root
        ):
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "Historical Newspapers grouping source is invalid"
            )
        entries = tuple(page_xml_root.iterdir())
    except OSError as exc:
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "Historical Newspapers grouping source is unavailable"
        ) from exc
    if len(entries) != 50 or any(
        entry.is_symlink()
        or entry.is_junction()
        or not entry.is_file()
        or entry.suffix.casefold() != ".xml"
        for entry in entries
    ):
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "Historical Newspapers PAGE XML inventory drifted"
        )

    reviewed_fields: set[str] = set()
    metadata_attribute_fields: set[str] = set()
    declared_metadata_keys: set[str] = set()
    grouping_candidates: set[str] = set()
    page_shapes: list[dict[str, object]] = []
    for xml_path in sorted(entries, key=lambda item: item.name.casefold()):
        raw = _read_file_snapshot(
            xml_path,
            label="Historical Newspapers PAGE XML",
            maximum=_MAX_PAGE_XML_BYTES,
        )
        upper = raw.upper()
        if b"<!DOCTYPE" in upper or b"<!ENTITY" in upper:
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "Historical Newspapers PAGE XML contains a forbidden declaration"
            )
        try:
            root = ET.fromstring(raw)
        except ET.ParseError as exc:
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "Historical Newspapers PAGE XML is malformed"
            ) from exc
        metadata_nodes = tuple(
            element for element in root.iter() if _local_xml_name(element.tag) == "Metadata"
        )
        page_nodes = tuple(
            element for element in root.iter() if _local_xml_name(element.tag) == "Page"
        )
        if len(metadata_nodes) != 1 or len(page_nodes) != 1:
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "Historical Newspapers PAGE XML metadata shape drifted"
            )

        metadata_elements_for_page: set[str] = set()
        metadata_attributes_for_page: set[str] = set()
        declared_keys_for_page: set[str] = set()
        metadata = metadata_nodes[0]
        for element in metadata.iter():
            if element is not metadata:
                field_name = _local_xml_name(element.tag)
                metadata_elements_for_page.add(field_name)
                reviewed_fields.add(field_name)
                _record_grouping_candidate(field_name, grouping_candidates)
            for raw_attribute_name, raw_attribute_value in element.attrib.items():
                attribute_name = _local_xml_name(raw_attribute_name)
                metadata_attributes_for_page.add(attribute_name)
                metadata_attribute_fields.add(attribute_name)
                _record_grouping_candidate(attribute_name, grouping_candidates)
                if attribute_name.casefold() in _DECLARED_METADATA_KEY_ATTRIBUTES:
                    declared_key = raw_attribute_value.strip()
                    if _SAFE_DECLARED_KEY_RE.fullmatch(declared_key) is None:
                        raise HistoricalNewspapersRoleAuthorityValidationError(
                            "Historical Newspapers metadata declaration is unsafe"
                        )
                    declared_keys_for_page.add(declared_key)
                    declared_metadata_keys.add(declared_key)
                    _record_grouping_candidate(declared_key, grouping_candidates)

        page_attributes_for_page = {
            _local_xml_name(attribute_name) for attribute_name in page_nodes[0].attrib
        }
        reviewed_fields.update(page_attributes_for_page)
        for attribute_name in page_attributes_for_page:
            _record_grouping_candidate(attribute_name, grouping_candidates)
        page_shapes.append(
            {
                "declared_metadata_keys": sorted(declared_keys_for_page),
                "metadata_attribute_fields": sorted(metadata_attributes_for_page),
                "metadata_element_fields": sorted(metadata_elements_for_page),
                "page_attribute_fields": sorted(page_attributes_for_page),
                "page_xml_sha256": _sha256_bytes(raw),
            }
        )

    return {
        "accepted_grouping_fields": [],
        "accepted_release_assets": ["gt_page.zip", "img_full.zip"],
        "declared_metadata_keys_reviewed": sorted(declared_metadata_keys),
        "grouping_candidate_fields": sorted(grouping_candidates),
        "grouping_status": "absent_from_accepted_cc0_release",
        "metadata_attribute_fields_reviewed": sorted(metadata_attribute_fields),
        "metadata_inventory_sha256": _sha256_bytes(_canonical_json_bytes(page_shapes)),
        "page_xml_metadata_fields_reviewed": sorted(reviewed_fields),
        "reviewed_page_count": len(page_shapes),
        "trusted_document_group_field": None,
    }


def _validate_slice_authority_boundary() -> None:
    try:
        registry = load_ocr_slice_authority_registry_v1()
    except OcrSliceAuthorityValidationError as exc:
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "OCR slice authority registry failed validation"
        ) from exc
    if any(
        _DATASET_ID in definition.authorized_dataset_ids
        for definition in registry.slice_definitions
    ):
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "Historical Newspapers must remain blocked by OCR slice authority"
        )


def _expected_decision_payload() -> dict[str, object]:
    return {
        "adapter_binding": {
            "adapter_id": "p6-q01-historical-newspapers-pagexml-v2",
            "adapter_manifest_sha256": _EXPECTED_ADAPTER_MANIFEST_SHA256,
            "adapter_policy_sha256": _EXPECTED_ADAPTER_POLICY_SHA256,
            "case_count": 50,
            "case_set_sha256": _EXPECTED_CASE_SET_SHA256,
        },
        "dataset_id": _DATASET_ID,
        "decision": {
            "allowed_current_use": ["provider_independent_scan_candidate_diagnostics"],
            "required_next_evidence": [
                "separately_authorized_document_work_grouping_metadata",
                "or_replacement_scan_corpus_with_source_group_and_role_authority",
            ],
            "status": "replacement_or_separately_authorized_metadata_required",
        },
        "decision_id": P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_DECISION_ID,
        "forbidden_grouping_inputs": list(_EXPECTED_FORBIDDEN_INPUTS),
        "gate_id": P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_GATE_ID,
        "grouping_evidence": {
            "accepted_grouping_fields": [],
            "accepted_release_assets": ["gt_page.zip", "img_full.zip"],
            "declared_metadata_keys_reviewed": [],
            "grouping_candidate_fields": [],
            "grouping_status": "absent_from_accepted_cc0_release",
            "metadata_attribute_fields_reviewed": [],
            "metadata_inventory_sha256": _EXPECTED_METADATA_INVENTORY_SHA256,
            "page_xml_metadata_fields_reviewed": [
                "Comments",
                "Created",
                "Creator",
                "LastChange",
                "imageFilename",
                "imageHeight",
                "imageWidth",
            ],
            "reviewed_page_count": 50,
            "trusted_document_group_field": None,
        },
        "ground_truth_content_persisted": False,
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "provider_executed": False,
        "public_artifact_allowed": False,
        "revision_or_release": _REVISION,
        "role_authority": {
            "assigned_case_count": 0,
            "page_level_random_split_allowed": False,
            "release_slice_authority": "blocked",
            "required_roles": list(_EXPECTED_ROLES),
            "role_counts": dict.fromkeys(_EXPECTED_ROLES, 0),
            "status": "blocked_missing_authoritative_document_work_identity",
            "unassigned_case_count": 50,
        },
        "schema_version": P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_SCHEMA,
        "source_binding": {
            "access_right": "open",
            "license_spdx": "CC0-1.0",
            "official_record_url": "https://zenodo.org/records/2583866",
            "source_binding_sha256": _EXPECTED_SOURCE_BINDING_SHA256,
        },
    }


def validate_historical_newspapers_role_authority_decision_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(
        payload,
        frozenset(_expected_decision_payload()) | {"decision_sha256"},
        label="role-authority decision",
    )
    observed_sha256 = _sha256(payload["decision_sha256"], label="decision_sha256")
    unsigned = dict(payload)
    del unsigned["decision_sha256"]
    if unsigned != _expected_decision_payload():
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "role-authority decision content drifted"
        )
    if observed_sha256 != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "role-authority decision seal drifted"
        )
    return payload


def _validate_adapter_manifest(value: Mapping[str, object]) -> None:
    try:
        manifest = validate_historical_newspapers_gt_adapter_classifier_manifest_v2(value)
    except HistoricalNewspapersAdapterClassifierValidationError as exc:
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "accepted adapter manifest failed strict validation"
        ) from exc
    if (
        manifest.get("dataset_id") != _DATASET_ID
        or manifest.get("adapter_id") != "p6-q01-historical-newspapers-pagexml-v2"
        or manifest.get("case_count") != 50
        or manifest.get("case_set_sha256") != _EXPECTED_CASE_SET_SHA256
        or manifest.get("manifest_sha256") != _EXPECTED_ADAPTER_MANIFEST_SHA256
        or manifest.get("provider_executed") is not False
        or manifest.get("ground_truth_content_persisted") is not False
        or manifest.get("public_artifact_allowed") is not False
    ):
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "accepted adapter manifest binding drifted"
        )
    role = _mapping(manifest.get("role_assignment"), label="adapter role_assignment")
    if role != {
        "assigned_case_count": 0,
        "assignment_status": "blocked_missing_document_group_identity",
        "page_level_random_split_allowed": False,
        "required_roles": list(_EXPECTED_ROLES),
        "unassigned_case_count": 50,
    }:
        raise HistoricalNewspapersRoleAuthorityValidationError("adapter role boundary drifted")
    cases = _sequence(manifest.get("cases"), label="adapter cases")
    if len(cases) != 50:
        raise HistoricalNewspapersRoleAuthorityValidationError("adapter case count drifted")
    for index, raw_case in enumerate(cases):
        case = _mapping(raw_case, label=f"adapter cases[{index}]")
        if case.get("evaluation_role") is not None:
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "adapter contains an unauthorized role assignment"
            )
        if any(key in case for key in ("document_group_id", "issue_id", "work_id")):
            raise HistoricalNewspapersRoleAuthorityValidationError(
                "adapter contains an untrusted document-group field"
            )


def build_historical_newspapers_role_authority_decision_v1(
    adapter_manifest: Mapping[str, object],
    *,
    grouping_evidence: Mapping[str, object],
) -> dict[str, object]:
    if (
        _sha256_file(
            HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
            label="Historical Newspapers source binding",
        )
        != _EXPECTED_SOURCE_BINDING_SHA256
        or _sha256_file(
            HISTORICAL_NEWSPAPERS_GT_POLICY_PATH,
            label="Historical Newspapers adapter policy",
        )
        != _EXPECTED_ADAPTER_POLICY_SHA256
        or load_historical_newspapers_gt_adapter_classifier_policy_v2().policy_sha256
        != _EXPECTED_ADAPTER_POLICY_SHA256
    ):
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "accepted source or adapter policy binding drifted"
        )
    _validate_adapter_manifest(adapter_manifest)
    if dict(grouping_evidence) != _expected_decision_payload()["grouping_evidence"]:
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "Historical Newspapers grouping evidence drifted"
        )
    _validate_slice_authority_boundary()
    decision = _expected_decision_payload()
    decision["decision_sha256"] = _sha256_bytes(_canonical_json_bytes(decision))
    return validate_historical_newspapers_role_authority_decision_v1(decision)


def run_historical_newspapers_role_authority_decision_v1(
    *,
    source_root: Path,
) -> dict[str, object]:
    adapter_manifest = run_historical_newspapers_gt_adapter_classifier_v2(source_root=source_root)
    return build_historical_newspapers_role_authority_decision_v1(
        adapter_manifest,
        grouping_evidence=inspect_historical_newspapers_grouping_evidence_v1(
            source_root=source_root
        ),
    )


def load_historical_newspapers_role_authority_decision_v1(
    path: Path = P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH,
) -> dict[str, object]:
    decision = validate_historical_newspapers_role_authority_decision_v1(
        _read_json(path, label="Historical Newspapers role-authority decision")
    )
    _validate_slice_authority_boundary()
    return decision


def verify_historical_newspapers_role_authority_decision_v1(
    *,
    source_root: Path,
    decision_path: Path = P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH,
) -> dict[str, object]:
    persisted = load_historical_newspapers_role_authority_decision_v1(decision_path)
    rebuilt = run_historical_newspapers_role_authority_decision_v1(source_root=source_root)
    if persisted != rebuilt:
        raise HistoricalNewspapersRoleAuthorityValidationError(
            "persisted role-authority decision differs from real source evidence"
        )
    return persisted


__all__ = [
    "P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_GATE_ID",
    "P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH",
    "HistoricalNewspapersRoleAuthorityValidationError",
    "build_historical_newspapers_role_authority_decision_v1",
    "inspect_historical_newspapers_grouping_evidence_v1",
    "load_historical_newspapers_role_authority_decision_v1",
    "run_historical_newspapers_role_authority_decision_v1",
    "validate_historical_newspapers_role_authority_decision_v1",
    "verify_historical_newspapers_role_authority_decision_v1",
]

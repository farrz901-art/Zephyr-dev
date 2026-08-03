from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Mapping, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_acquisition import (
    ScanAuthorityReplacementAcquisitionError,
    verify_scan_authority_replacement_acquisition_v1,
)

P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ADAPTER-CLASSIFIER01"
)
P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_adapter_classifier_policy_v1"
)
P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_adapter_classifier_manifest_v1"
)
P6_Q01_SCAN_REPLACEMENT_PAGE_TRUTH_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_page_truth_v1"
)
P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID: Final[str] = "p6-q01-scan-authority-replacement-pagexml-v1"
P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID: Final[str] = (
    "scan-authority-replacement-source-provenance-v1"
)
P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_scan_authority_replacement_adapter_classifier_policy.json"
)
P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256: Final[str] = (
    "e002bc31b43e394a70b85adac9fb47dac530282f924022ba3a5c2bea3b14e3e3"
)

_DATASET_ID: Final[str] = "ocr-d-gt-vd-sbb"
_RELEASE_VERSION: Final[str] = "1"
_MAX_CONTROL_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_MANIFEST_BYTES: Final[int] = 4 * 1024 * 1024
_MAX_IMAGE_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_XML_BYTES: Final[int] = 3 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_PAGE_ID_RE: Final[re.Pattern[str]] = re.compile(r"[0-9]{8}")
_FORBIDDEN_XML_MARKERS: Final[tuple[str, ...]] = ("<!DOCTYPE", "<!ENTITY")
_SOURCE_PAGE_TYPES: Final[frozenset[str]] = frozenset(
    {"blank", "content", "other", "table-of-contents", "title", "unspecified"}
)
_ACQUISITION_MANIFEST_KEYS: Final[frozenset[str]] = frozenset(
    {
        "archive_runtime_relative_path",
        "archive_sha256",
        "archive_size_bytes",
        "corpus_file_count",
        "dataset_id",
        "evidence_sha256",
        "gate_id",
        "nonclaims",
        "page_pair_count",
        "record_id",
        "retrieved_at",
        "schema_version",
        "selector_file_sha256",
        "selector_semantic_sha256",
        "work_group_count",
    }
)
_SOURCE_CONTROL_LOCATIONS: Final[dict[str, PurePosixPath]] = {
    "acquisition_manifest_sha256": PurePosixPath("acquisition_manifest.json"),
    "archive_inspection_sha256": PurePosixPath("evidence/archive_inspection.json"),
    "corpus_file_manifest_sha256": PurePosixPath("evidence/corpus_file_manifest.json"),
    "page_pair_manifest_sha256": PurePosixPath("evidence/page_pair_manifest.json"),
    "source_receipt_sha256": PurePosixPath("evidence/source_receipt.json"),
    "work_group_manifest_sha256": PurePosixPath("evidence/work_group_manifest.json"),
}
_EVIDENCE_CONTROL_KEYS: Final[dict[str, str]] = {
    "archive_inspection.json": "archive_inspection_sha256",
    "corpus_file_manifest.json": "corpus_file_manifest_sha256",
    "page_pair_manifest.json": "page_pair_manifest_sha256",
    "source_receipt.json": "source_receipt_sha256",
    "work_group_manifest.json": "work_group_manifest_sha256",
}
_NONCLAIMS: Final[tuple[str, ...]] = (
    "degraded_slice_authority_not_claimed",
    "clean_slice_authority_not_claimed",
    "language_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class ScanAuthorityReplacementAdapterClassifierValidationError(ValueError):
    """Raised when scan adapter inputs or hash-only evidence fail closed."""


@dataclass(frozen=True, slots=True)
class ScanAuthorityReplacementAdapterClassifierPolicyV1:
    policy_sha256: str
    expected_page_count: int
    expected_work_group_count: int
    source_controls: tuple[tuple[str, str], ...]
    nonclaims: tuple[str, ...]
    expected_case_set_sha256: str | None = None

    def source_control(self, name: str) -> str:
        for key, value in self.source_controls:
            if key == name:
                return value
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"adapter/classifier policy lacks source control: {name}"
        )


@dataclass(frozen=True, slots=True)
class _FileSnapshot:
    data: bytes
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class _DirectorySnapshot:
    path: Path
    stat_result: os.stat_result


@dataclass(frozen=True, slots=True)
class _PageTruth:
    ground_truth_sha256: str
    reference_text_sha256: str | None
    empty_text_region_count: int
    image_width: int
    image_height: int
    line_fallback_region_count: int
    page_truth_status: str
    reading_order_root_kind: str
    reading_order_ref_count: int
    source_page_type: str
    text_region_count: int
    unreferenced_region_count: int
    unreferenced_region_types: tuple[tuple[str, int], ...]


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                f"JSON contains duplicate key: {key}"
            )
        result[key] = value
    return result


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _read_file_snapshot(path: Path, *, maximum: int, label: str) -> _FileSnapshot:
    try:
        if _is_link_like(path):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                f"{label} must not be linked"
            )
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
                or opened.st_size <= 0
                or opened.st_size > maximum
            ):
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    f"{label} violates its bounded regular-file contract"
                )
            data = stream.read(maximum + 1)
            closed = os.fstat(stream.fileno())
            path_stat = path.stat()
    except ScanAuthorityReplacementAdapterClassifierValidationError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} is unavailable"
        ) from exc
    if (
        len(data) > maximum
        or len(data) != opened.st_size
        or not os.path.samestat(opened, closed)
        or not os.path.samestat(closed, path_stat)
        or opened.st_size != closed.st_size
        or opened.st_mtime_ns != closed.st_mtime_ns
        or _is_link_like(path)
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} changed while reading"
        )
    return _FileSnapshot(data=data, size=len(data), sha256=_sha256_bytes(data))


def _snapshot_source_directory_chain(
    source: Path,
    path: Path,
    *,
    label: str,
) -> tuple[_DirectorySnapshot, ...]:
    lexical_source = Path(os.path.abspath(source))
    lexical_path = Path(os.path.abspath(path))
    try:
        relative = lexical_path.relative_to(lexical_source)
    except ValueError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} escapes the acquisition root"
        ) from exc
    if not relative.parts:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must identify a source file"
        )

    directories = (lexical_source,) + tuple(
        lexical_source.joinpath(*relative.parts[:index]) for index in range(1, len(relative.parts))
    )
    snapshots: list[_DirectorySnapshot] = []
    for directory in directories:
        try:
            if _is_link_like(directory):
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    f"{label} traverses a linked source directory"
                )
            observed = directory.stat(follow_symlinks=False)
            if not stat.S_ISDIR(observed.st_mode) or _is_link_like(directory):
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    f"{label} traverses an invalid source directory"
                )
        except ScanAuthorityReplacementAdapterClassifierValidationError:
            raise
        except OSError as exc:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                f"{label} source directory is unavailable"
            ) from exc
        snapshots.append(_DirectorySnapshot(path=directory, stat_result=observed))
    return tuple(snapshots)


def _read_source_file_snapshot(
    source: Path,
    path: Path,
    *,
    maximum: int,
    label: str,
) -> _FileSnapshot:
    before = _snapshot_source_directory_chain(source, path, label=label)
    snapshot = _read_file_snapshot(path, maximum=maximum, label=label)
    after = _snapshot_source_directory_chain(source, path, label=label)
    if len(before) != len(after) or any(
        left.path != right.path
        or not os.path.samestat(left.stat_result, right.stat_result)
        or left.stat_result.st_mode != right.stat_result.st_mode
        or left.stat_result.st_mtime_ns != right.stat_result.st_mtime_ns
        for left, right in zip(before, after, strict=True)
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} source directory changed while reading"
        )
    return snapshot


def _decode_json(snapshot: _FileSnapshot, *, label: str) -> dict[str, object]:
    try:
        value: object = json.loads(snapshot.data, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} is not valid JSON"
        ) from exc
    if not isinstance(value, dict):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must be a JSON object"
        )
    return cast("dict[str, object]", value)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(f"{label} keys drifted")


def _object(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(f"{label} must be an object")
    mapping = cast("dict[object, object]", value)
    if any(not isinstance(key, str) for key in mapping):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(f"{label} must be an object")
    return cast("dict[str, object]", mapping)


def _array(value: object, *, label: str) -> list[object]:
    if not isinstance(value, list):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must be a bounded non-empty string"
        )
    return value


def _string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    items = tuple(_string(item, label=f"{label} item") for item in _array(value, label=label))
    if len(items) != len(set(items)):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} contains duplicates"
        )
    return items


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must be lowercase SHA256"
        )
    return text


def _positive_int(value: object, *, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must be a positive integer"
        )
    return value


def _nonnegative_int(value: object, *, label: str) -> int:
    if type(value) is not int or value < 0:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} must be a nonnegative integer"
        )
    return value


def load_scan_authority_replacement_adapter_classifier_policy_v1(
    path: Path = P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH,
) -> ScanAuthorityReplacementAdapterClassifierPolicyV1:
    snapshot = _read_file_snapshot(path, maximum=_MAX_CONTROL_BYTES, label="adapter policy")
    if path == P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH and (
        snapshot.sha256 != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "scan adapter/classifier policy file drifted"
        )
    payload = _decode_json(snapshot, label="adapter policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter",
                "adapter_id",
                "classifier",
                "classifier_policy_id",
                "dataset_id",
                "expected_case_set_sha256",
                "expected_page_count",
                "expected_work_group_count",
                "gate_id",
                "nonclaims",
                "release_version",
                "role_isolation",
                "schema_version",
                "source_controls",
            }
        ),
        label="adapter policy",
    )
    adapter = _object(payload["adapter"], label="adapter")
    if adapter != {
        "ground_truth_content_persisted": False,
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "input_bytes_persisted": False,
        "public_artifact_allowed": False,
        "source_case_ref_policy": "hashed_work_group_page_ref_v1",
        "unreferenced_region_policy": "included_in_structured_truth_not_linearized",
    }:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter truth or persistence policy drifted"
        )
    classifier = _object(payload["classifier"], label="classifier")
    if classifier != {
        "degraded": {
            "classification_status": "blocked_missing_independent_condition_evidence",
            "positive_evidence_required": [
                "independent_quality_annotation",
                "frozen_image_measurement_profile",
            ],
        },
        "forbidden_inputs": [
            "provider_output",
            "provider_error",
            "provider_language_detection",
            "model_prediction",
            "candidate_score",
        ],
        "scan": {
            "classification_status": "positive_for_all_verified_pairs",
            "evidence_kind": "source_acquisition_metadata",
            "required_archive_kind": "full_page_images",
            "required_file_extension": ".tif",
        },
    }:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter classifier policy drifted"
        )
    role = _object(payload["role_isolation"], label="role_isolation")
    if role != {
        "assignment_status": "deferred_to_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "trusted_document_group_field": "work_group_ref",
    }:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter role-isolation policy drifted"
        )
    controls = _object(payload["source_controls"], label="source_controls")
    if frozenset(controls) != frozenset(_SOURCE_CONTROL_LOCATIONS):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter source-control set drifted"
        )
    source_controls = tuple(
        sorted(
            (name, _sha256(value, label=f"source_controls.{name}"))
            for name, value in controls.items()
        )
    )
    nonclaims = _string_tuple(payload["nonclaims"], label="nonclaims")
    expected_case_set_sha256 = _sha256(
        payload["expected_case_set_sha256"], label="expected_case_set_sha256"
    )
    page_count = _positive_int(payload["expected_page_count"], label="expected_page_count")
    group_count = _positive_int(
        payload["expected_work_group_count"], label="expected_work_group_count"
    )
    if (
        payload["schema_version"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SCHEMA
        or payload["gate_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID
        or payload["classifier_policy_id"] != P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["release_version"] != _RELEASE_VERSION
        or page_count != 348
        or group_count != 67
        or nonclaims != _NONCLAIMS
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter policy identity drifted"
        )
    return ScanAuthorityReplacementAdapterClassifierPolicyV1(
        policy_sha256=snapshot.sha256,
        expected_page_count=page_count,
        expected_work_group_count=group_count,
        source_controls=source_controls,
        nonclaims=nonclaims,
        expected_case_set_sha256=expected_case_set_sha256,
    )


def _xml_local_name(node: ET.Element) -> str:
    return node.tag.rsplit("}", 1)[-1]


def _page_identifier(value: str | None, *, label: str) -> str:
    if (
        value is None
        or not value
        or len(value) > 128
        or not value.isascii()
        or not all(character.isalnum() or character in "-_." for character in value)
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"PAGE XML {label} is unsafe"
        )
    return value


def _reading_order_node(
    node: ET.Element,
    *,
    region_ids: frozenset[str],
    seen_group_ids: set[str],
    seen_region_refs: set[str],
    linear_refs: list[str],
) -> dict[str, object]:
    node_kind = _xml_local_name(node)
    if node_kind in {"RegionRef", "RegionRefIndexed"}:
        region_id = _page_identifier(node.attrib.get("regionRef"), label="region reference")
        if region_id not in region_ids:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML reading order references unknown TextRegion"
            )
        if region_id in seen_region_refs:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML reading order contains duplicate TextRegion reference"
            )
        seen_region_refs.add(region_id)
        linear_refs.append(region_id)
        return {"kind": "region_ref", "region_id": region_id}
    if node_kind not in {"OrderedGroup", "OrderedGroupIndexed", "UnorderedGroup"}:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML reading order contains unsupported node"
        )
    group_id = _page_identifier(node.attrib.get("id"), label="reading-order group id")
    if group_id in seen_group_ids:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML reading order contains duplicate group id"
        )
    seen_group_ids.add(group_id)
    children = list(node)
    if not children:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML reading-order group must not be empty"
        )
    if node_kind in {"OrderedGroup", "OrderedGroupIndexed"}:
        indexed_children: list[tuple[int, dict[str, object]]] = []
        seen_indexes: set[int] = set()
        for child in children:
            if _xml_local_name(child) not in {"OrderedGroupIndexed", "RegionRefIndexed"}:
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    "PAGE XML ordered group contains an unindexed child"
                )
            raw_index = child.attrib.get("index")
            try:
                index = int(raw_index) if raw_index is not None else -1
            except ValueError as exc:
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    "PAGE XML ordered-group index is invalid"
                ) from exc
            if index < 0 or str(index) != raw_index or index in seen_indexes:
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    "PAGE XML ordered-group index is invalid or duplicated"
                )
            seen_indexes.add(index)
            child_refs: list[str] = []
            child_payload = _reading_order_node(
                child,
                region_ids=region_ids,
                seen_group_ids=seen_group_ids,
                seen_region_refs=seen_region_refs,
                linear_refs=child_refs,
            )
            indexed_children.append((index, child_payload))
            linear_refs.extend(child_refs)
        indexed_children.sort(key=lambda item: item[0])
        if [index for index, _ in indexed_children] != list(range(len(indexed_children))):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML ordered-group indexes must be contiguous"
            )
        ordered_refs: list[str] = []
        indexed_payloads: list[dict[str, object]] = []
        for index, payload in indexed_children:
            indexed_payloads.append({"index": index, "node": payload})
            # Child traversal is canonical only after index ordering.
            ordered_refs.extend(_reading_order_region_refs(payload))
        linear_refs[:] = ordered_refs
        return {"children": indexed_payloads, "kind": "ordered"}
    child_payloads = [
        _reading_order_node(
            child,
            region_ids=region_ids,
            seen_group_ids=seen_group_ids,
            seen_region_refs=seen_region_refs,
            linear_refs=[],
        )
        for child in children
    ]
    child_payloads.sort(key=_canonical_json_bytes)
    linear_refs[:] = []
    return {"children": child_payloads, "kind": "unordered"}


def _reading_order_region_refs(value: Mapping[str, object]) -> list[str]:
    if value.get("kind") == "region_ref":
        return [_string(value.get("region_id"), label="reading-order region id")]
    result: list[str] = []
    for raw_child in _array(value.get("children"), label="reading-order children"):
        child = _object(raw_child, label="reading-order child")
        node = (
            _object(child.get("node"), label="reading-order indexed node")
            if "node" in child
            else child
        )
        result.extend(_reading_order_region_refs(node))
    return result


def _page_xml_truth(snapshot: _FileSnapshot, *, expected_image_ref: str) -> _PageTruth:
    try:
        xml_text = snapshot.data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML must be strict UTF-8"
        ) from exc
    upper = xml_text.upper()
    if any(marker in upper for marker in _FORBIDDEN_XML_MARKERS):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML contains forbidden DTD/entity"
        )
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML is malformed"
        ) from exc
    pages = [node for node in root.iter() if _xml_local_name(node) == "Page"]
    if len(pages) != 1 or pages[0].attrib.get("imageFilename") != expected_image_ref:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML image binding drifted"
        )
    page = pages[0]
    try:
        width = int(page.attrib.get("imageWidth", ""))
        height = int(page.attrib.get("imageHeight", ""))
    except ValueError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML image dimensions are invalid"
        ) from exc
    if (
        width <= 0
        or height <= 0
        or str(width) != page.attrib.get("imageWidth")
        or str(height) != page.attrib.get("imageHeight")
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML image dimensions are invalid"
        )
    source_page_type = page.attrib.get("type") or "unspecified"
    if source_page_type not in _SOURCE_PAGE_TYPES:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML page type is unsupported"
        )
    regions: list[dict[str, object]] = []
    region_text: dict[str, str | None] = {}
    region_types: dict[str, str | None] = {}
    line_fallback_region_ids: set[str] = set()
    seen_line_ids: set[str] = set()
    parent_map = {child: parent for parent in page.iter() for child in parent}
    for region in (child for child in page.iter() if _xml_local_name(child) == "TextRegion"):
        region_id = _page_identifier(region.attrib.get("id"), label="TextRegion id")
        if region_id in region_types:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML contains duplicate TextRegion id"
            )
        text_equivalents = [child for child in region if _xml_local_name(child) == "TextEquiv"]
        unicode_nodes = [
            child
            for text_equivalent in text_equivalents
            for child in text_equivalent
            if _xml_local_name(child) == "Unicode"
        ]
        line_truth: list[dict[str, str]] = []
        if not text_equivalents:
            text_lines = [child for child in region if _xml_local_name(child) == "TextLine"]
            if not text_lines:
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    "PAGE XML TextRegion lacks bounded region or line truth"
                )
            for line in text_lines:
                line_id = _page_identifier(line.attrib.get("id"), label="TextLine id")
                if line_id in seen_line_ids:
                    raise ScanAuthorityReplacementAdapterClassifierValidationError(
                        "PAGE XML contains duplicate TextLine id"
                    )
                seen_line_ids.add(line_id)
                line_text_equivalents = [
                    child for child in line if _xml_local_name(child) == "TextEquiv"
                ]
                line_unicode_nodes = [
                    child
                    for text_equivalent in line_text_equivalents
                    for child in text_equivalent
                    if _xml_local_name(child) == "Unicode"
                ]
                if len(line_text_equivalents) != 1 or len(line_unicode_nodes) != 1:
                    raise ScanAuthorityReplacementAdapterClassifierValidationError(
                        "PAGE XML TextLine must contain exactly one Unicode truth"
                    )
                line_truth.append({"line_id": line_id, "unicode": line_unicode_nodes[0].text or ""})
            unicode_text: str | None = None
            line_fallback_region_ids.add(region_id)
            text_truth_level = "line_without_explicit_order"
        elif len(text_equivalents) == 1 and len(unicode_nodes) == 1:
            unicode_text = unicode_nodes[0].text or ""
            text_truth_level = "region"
        else:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML TextRegion must contain exactly one Unicode truth"
            )
        region_type = region.attrib.get("type")
        if region_type is not None and (not region_type or len(region_type) > 128):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML TextRegion type is invalid"
            )
        region_types[region_id] = region_type
        region_text[region_id] = unicode_text
        parent = parent_map[region]
        parent_kind = _xml_local_name(parent)
        parent_region_id = (
            _page_identifier(parent.attrib.get("id"), label="parent region id")
            if parent_kind.endswith("Region")
            else None
        )
        regions.append(
            {
                "parent_region_id": parent_region_id,
                "parent_region_kind": parent_kind if parent_region_id is not None else None,
                "region_id": region_id,
                "region_type": region_type,
                "line_truth": line_truth,
                "text_truth_level": text_truth_level,
                "unicode": unicode_text,
            }
        )
    reading_orders = [child for child in page if _xml_local_name(child) == "ReadingOrder"]
    if source_page_type == "blank":
        if (
            regions
            or reading_orders
            or any(
                _xml_local_name(node) == "Unicode" and node.text and node.text.strip()
                for node in page.iter()
            )
        ):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML blank page contains transcription truth"
            )
        structured_truth: dict[str, object] = {
            "image_filename": expected_image_ref,
            "image_height": height,
            "image_width": width,
            "page_type": source_page_type,
            "reading_order": None,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_PAGE_TRUTH_SCHEMA,
            "text_regions": [],
            "unreferenced_region_ids": [],
        }
        return _PageTruth(
            ground_truth_sha256=_sha256_bytes(_canonical_json_bytes(structured_truth)),
            reference_text_sha256=_sha256_bytes(b""),
            empty_text_region_count=0,
            image_width=width,
            image_height=height,
            line_fallback_region_count=0,
            page_truth_status="blank",
            reading_order_root_kind="none",
            reading_order_ref_count=0,
            source_page_type=source_page_type,
            text_region_count=0,
            unreferenced_region_count=0,
            unreferenced_region_types=(),
        )
    if not regions:
        if reading_orders:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE XML reading order exists without TextRegion truth"
            )
        structured_truth = {
            "image_filename": expected_image_ref,
            "image_height": height,
            "image_width": width,
            "page_type": source_page_type,
            "reading_order": None,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_PAGE_TRUTH_SCHEMA,
            "text_regions": [],
            "unreferenced_region_ids": [],
        }
        return _PageTruth(
            ground_truth_sha256=_sha256_bytes(_canonical_json_bytes(structured_truth)),
            reference_text_sha256=None,
            empty_text_region_count=0,
            image_width=width,
            image_height=height,
            line_fallback_region_count=0,
            page_truth_status="no_text_truth",
            reading_order_root_kind="none",
            reading_order_ref_count=0,
            source_page_type=source_page_type,
            text_region_count=0,
            unreferenced_region_count=0,
            unreferenced_region_types=(),
        )
    if not reading_orders:
        unreferenced_ids = sorted(region_types)
        unreferenced_types = Counter(
            region_types[item] or "unspecified" for item in unreferenced_ids
        )
        structured_truth = {
            "image_filename": expected_image_ref,
            "image_height": height,
            "image_width": width,
            "page_type": source_page_type,
            "reading_order": None,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_PAGE_TRUTH_SCHEMA,
            "text_regions": sorted(regions, key=lambda item: cast("str", item["region_id"])),
            "unreferenced_region_ids": unreferenced_ids,
        }
        return _PageTruth(
            ground_truth_sha256=_sha256_bytes(_canonical_json_bytes(structured_truth)),
            reference_text_sha256=None,
            empty_text_region_count=sum(value == "" for value in region_text.values()),
            image_width=width,
            image_height=height,
            line_fallback_region_count=len(line_fallback_region_ids),
            page_truth_status="structured_unordered",
            reading_order_root_kind="none",
            reading_order_ref_count=0,
            source_page_type=source_page_type,
            text_region_count=len(regions),
            unreferenced_region_count=len(regions),
            unreferenced_region_types=tuple(sorted(unreferenced_types.items())),
        )
    if len(reading_orders) != 1 or len(list(reading_orders[0])) != 1:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML content page must contain one reading-order root"
        )
    reading_order_root = list(reading_orders[0])[0]
    if _xml_local_name(reading_order_root) != "OrderedGroup":
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML content reading-order root must be ordered"
        )
    seen_refs: set[str] = set()
    linear_refs: list[str] = []
    reading_order = _reading_order_node(
        reading_order_root,
        region_ids=frozenset(region_types),
        seen_group_ids=set(),
        seen_region_refs=seen_refs,
        linear_refs=linear_refs,
    )
    if not linear_refs:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "PAGE XML content reading order lacks text references"
        )
    unreferenced_ids = sorted(set(region_types) - seen_refs)
    unreferenced_types = Counter(region_types[item] or "unspecified" for item in unreferenced_ids)
    structured_truth = {
        "image_filename": expected_image_ref,
        "image_height": height,
        "image_width": width,
        "page_type": source_page_type,
        "reading_order": reading_order,
        "schema_version": P6_Q01_SCAN_REPLACEMENT_PAGE_TRUTH_SCHEMA,
        "text_regions": sorted(regions, key=lambda item: cast("str", item["region_id"])),
        "unreferenced_region_ids": unreferenced_ids,
    }
    linear_reference_available = not line_fallback_region_ids
    reference_text = (
        "\n".join(cast("str", region_text[region_id]) for region_id in linear_refs)
        if linear_reference_available
        else None
    )
    return _PageTruth(
        ground_truth_sha256=_sha256_bytes(_canonical_json_bytes(structured_truth)),
        reference_text_sha256=(
            _sha256_bytes(reference_text.encode("utf-8")) if reference_text is not None else None
        ),
        empty_text_region_count=sum(value == "" for value in region_text.values()),
        image_width=width,
        image_height=height,
        line_fallback_region_count=len(line_fallback_region_ids),
        page_truth_status=(
            "text_ordered" if linear_reference_available else "structured_partial_order"
        ),
        reading_order_root_kind="ordered",
        reading_order_ref_count=len(seen_refs),
        source_page_type=source_page_type,
        text_region_count=len(regions),
        unreferenced_region_count=len(unreferenced_ids),
        unreferenced_region_types=tuple(sorted(unreferenced_types.items())),
    )


def _resolve_source_root(path: Path) -> Path:
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier source root is unavailable"
        ) from exc
    if _is_link_like(path) or not resolved.is_dir():
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier source root must be a non-linked directory"
        )
    return resolved


def _load_source_controls(
    source: Path,
    *,
    policy: ScanAuthorityReplacementAdapterClassifierPolicyV1,
) -> tuple[dict[str, str], dict[str, _FileSnapshot]]:
    observed: dict[str, str] = {}
    snapshots: dict[str, _FileSnapshot] = {}
    for control, relative in _SOURCE_CONTROL_LOCATIONS.items():
        snapshot = _read_source_file_snapshot(
            source,
            source.joinpath(*relative.parts),
            maximum=_MAX_CONTROL_BYTES,
            label=f"source control {control}",
        )
        if snapshot.sha256 != policy.source_control(control):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                f"source control hash drifted: {control}"
            )
        observed[control] = snapshot.sha256
        snapshots[control] = snapshot
    acquisition = _decode_json(
        snapshots["acquisition_manifest_sha256"], label="acquisition manifest"
    )
    _exact_keys(acquisition, _ACQUISITION_MANIFEST_KEYS, label="acquisition manifest")
    evidence = _object(acquisition["evidence_sha256"], label="acquisition evidence_sha256")
    if (
        acquisition["dataset_id"] != _DATASET_ID
        or acquisition["page_pair_count"] != policy.expected_page_count
        or acquisition["work_group_count"] != policy.expected_work_group_count
        or frozenset(evidence) != frozenset(_EVIDENCE_CONTROL_KEYS)
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "acquisition manifest adapter binding drifted"
        )
    for file_name, control in _EVIDENCE_CONTROL_KEYS.items():
        if evidence[file_name] != observed[control]:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "acquisition evidence binding drifted"
            )
    return observed, snapshots


def _load_corpus_index(
    snapshot: _FileSnapshot, *, expected_pages: int
) -> dict[str, tuple[int, str]]:
    payload = _decode_json(snapshot, label="corpus file manifest")
    _exact_keys(
        payload,
        frozenset({"dataset_id", "file_count", "files", "schema_version"}),
        label="corpus file manifest",
    )
    raw_files = _array(payload["files"], label="corpus files")
    if (
        payload["dataset_id"] != _DATASET_ID
        or payload["schema_version"] != "kernel_p_phase6_scan_authority_replacement_corpus_files_v1"
        or payload["file_count"] != len(raw_files)
        or len(raw_files) != expected_pages * 2
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "corpus file manifest identity or count drifted"
        )
    result: dict[str, tuple[int, str]] = {}
    observed_order: list[str] = []
    for index, raw in enumerate(raw_files):
        item = _object(raw, label=f"corpus files[{index}]")
        _exact_keys(
            item,
            frozenset({"path", "sha256", "size_bytes"}),
            label=f"corpus files[{index}]",
        )
        relative = _safe_corpus_path(item["path"], label=f"corpus files[{index}].path")
        size = _positive_int(item["size_bytes"], label=f"corpus files[{index}].size_bytes")
        sha256 = _sha256(item["sha256"], label=f"corpus files[{index}].sha256")
        if relative in result:
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "corpus file manifest contains duplicate path"
            )
        result[relative] = (size, sha256)
        observed_order.append(relative)
    if observed_order != sorted(observed_order):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "corpus file manifest order drifted"
        )
    return result


def _safe_corpus_path(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    pure = PurePosixPath(text)
    if pure.is_absolute() or "\\" in text or ".." in pure.parts or pure.as_posix() != text:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            f"{label} is not a safe corpus path"
        )
    return text


def _load_pairs(
    snapshot: _FileSnapshot,
    *,
    expected_pages: int,
    corpus_index: Mapping[str, tuple[int, str]],
) -> list[dict[str, str]]:
    payload = _decode_json(snapshot, label="page-pair manifest")
    _exact_keys(
        payload,
        frozenset({"dataset_id", "page_pair_count", "pairs", "schema_version"}),
        label="page-pair manifest",
    )
    raw_pairs = _array(payload["pairs"], label="page pairs")
    if (
        payload["dataset_id"] != _DATASET_ID
        or payload["schema_version"] != "kernel_p_phase6_scan_authority_replacement_page_pairs_v1"
        or payload["page_pair_count"] != len(raw_pairs)
        or len(raw_pairs) != expected_pages
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "page-pair manifest identity or count drifted"
        )
    pairs: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for index, raw in enumerate(raw_pairs):
        pair = _object(raw, label=f"page pairs[{index}]")
        _exact_keys(
            pair,
            frozenset({"image_path", "page_id", "page_xml_path", "work_group"}),
            label=f"page pairs[{index}]",
        )
        work = _string(pair["work_group"], label="page pair work_group")
        page = _string(pair["page_id"], label="page pair page_id")
        image_path = _safe_corpus_path(pair["image_path"], label="page pair image_path")
        xml_path = _safe_corpus_path(pair["page_xml_path"], label="page pair page_xml_path")
        image_parts = PurePosixPath(image_path).parts
        xml_parts = PurePosixPath(xml_path).parts
        if (
            _PAGE_ID_RE.fullmatch(page) is None
            or len(image_parts) != 3
            or image_parts[0] != work
            or image_parts[1] != "OCR-D-IMG"
            or image_parts[2] != f"OCR-D-IMG_{page}.tif"
            or len(xml_parts) != 2
            or xml_parts[0] != work
            or xml_parts[1] != f"OCR-D-GT-PAGE_{page}.xml"
            or image_path not in corpus_index
            or xml_path not in corpus_index
            or (work, page) in seen
        ):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "page-pair source identity drifted"
            )
        seen.add((work, page))
        pairs.append(
            {
                "image_path": image_path,
                "page_id": page,
                "page_xml_path": xml_path,
                "work_group": work,
            }
        )
    if [(item["work_group"], item["page_id"]) for item in pairs] != sorted(seen):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "page-pair canonical order drifted"
        )
    return pairs


def _load_work_groups(
    snapshot: _FileSnapshot,
    *,
    expected_groups: int,
    pairs: list[dict[str, str]],
) -> dict[str, tuple[str, ...]]:
    payload = _decode_json(snapshot, label="work-group manifest")
    _exact_keys(
        payload,
        frozenset(
            {
                "alias_reconciliation",
                "dataset_id",
                "schema_version",
                "work_group_count",
                "work_groups",
            }
        ),
        label="work-group manifest",
    )
    groups = _array(payload["work_groups"], label="work groups")
    if (
        payload["dataset_id"] != _DATASET_ID
        or payload["schema_version"] != "kernel_p_phase6_scan_authority_replacement_work_groups_v1"
        or payload["work_group_count"] != len(groups)
        or len(groups) != expected_groups
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "work-group manifest identity or count drifted"
        )
    observed: dict[str, tuple[str, ...]] = {}
    order: list[str] = []
    for index, raw in enumerate(groups):
        group = _object(raw, label=f"work groups[{index}]")
        _exact_keys(
            group,
            frozenset(
                {
                    "alias_applied",
                    "corpus_directory",
                    "page_count",
                    "page_ids",
                    "ppn",
                    "source_directory",
                    "source_url",
                }
            ),
            label=f"work groups[{index}]",
        )
        work = _string(group["corpus_directory"], label="work group corpus_directory")
        pages = tuple(
            _string(item, label="work group page id")
            for item in _array(group["page_ids"], label="work group page ids")
        )
        if (
            group["page_count"] != len(pages)
            or not pages
            or pages != tuple(sorted(set(pages)))
            or type(group["alias_applied"]) is not bool
            or work in observed
        ):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "work-group page closure drifted"
            )
        _string(group["ppn"], label="work group ppn")
        _string(group["source_directory"], label="work group source_directory")
        _string(group["source_url"], label="work group source_url")
        observed[work] = pages
        order.append(work)
    pair_groups: dict[str, list[str]] = {}
    for pair in pairs:
        pair_groups.setdefault(pair["work_group"], []).append(pair["page_id"])
    expected = {work: tuple(sorted(pages)) for work, pages in sorted(pair_groups.items())}
    if order != sorted(order) or observed != expected:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "work-group manifest does not close over page pairs"
        )
    return observed


def _work_group_ref(work_group: str) -> str:
    identity = {"dataset_id": _DATASET_ID, "work_group": work_group}
    return f"work:{_sha256_bytes(_canonical_json_bytes(identity))[:32]}"


def _case_payload(
    *,
    pair: Mapping[str, str],
    source: Path,
    corpus_index: Mapping[str, tuple[int, str]],
    acquisition_sha256: str,
) -> dict[str, object]:
    image_path = pair["image_path"]
    xml_path = pair["page_xml_path"]
    image_size, image_sha256 = corpus_index[image_path]
    xml_size, xml_sha256 = corpus_index[xml_path]
    if image_size > _MAX_IMAGE_BYTES or xml_size > _MAX_XML_BYTES:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "page-pair file exceeds adapter safety limit"
        )
    image = _read_source_file_snapshot(
        source,
        source.joinpath("corpus", *PurePosixPath(image_path).parts),
        maximum=_MAX_IMAGE_BYTES,
        label="page image",
    )
    page_xml = _read_source_file_snapshot(
        source,
        source.joinpath("corpus", *PurePosixPath(xml_path).parts),
        maximum=_MAX_XML_BYTES,
        label="PAGE XML",
    )
    if (image.size, image.sha256) != (image_size, image_sha256) or (
        page_xml.size,
        page_xml.sha256,
    ) != (xml_size, xml_sha256):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "page-pair bytes drifted from acquisition manifest"
        )
    image_ref = PurePosixPath(image_path)
    expected_image_ref = PurePosixPath(*image_ref.parts[1:]).as_posix()
    truth = _page_xml_truth(page_xml, expected_image_ref=expected_image_ref)
    work_ref = _work_group_ref(pair["work_group"])
    source_case_ref = f"{work_ref}:page:{pair['page_id']}"
    identity = {
        "acquisition_manifest_sha256": acquisition_sha256,
        "dataset_id": _DATASET_ID,
        "input_sha256": image.sha256,
        "page_id": pair["page_id"],
        "page_xml_sha256": page_xml.sha256,
        "release_version": _RELEASE_VERSION,
        "work_group_ref": work_ref,
    }
    rank = _sha256_bytes(_canonical_json_bytes(identity))
    return {
        "case_id": f"ocrd-sbb-{rank[:24]}",
        "case_rank_sha256": rank,
        "dataset_id": _DATASET_ID,
        "degraded_classification": "unclassified",
        "evaluation_role": None,
        "empty_text_region_count": truth.empty_text_region_count,
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "ground_truth_sha256": truth.ground_truth_sha256,
        "image_height": truth.image_height,
        "image_width": truth.image_width,
        "input_sha256": image.sha256,
        "line_fallback_region_count": truth.line_fallback_region_count,
        "page_id": pair["page_id"],
        "page_truth_status": truth.page_truth_status,
        "page_xml_sha256": page_xml.sha256,
        "reading_order_ref_count": truth.reading_order_ref_count,
        "reading_order_root_kind": truth.reading_order_root_kind,
        "reference_text_sha256": truth.reference_text_sha256,
        "release_version": _RELEASE_VERSION,
        "scan_evidence_kind": "source_acquisition_metadata",
        "slice_ids": ["scan"],
        "source_case_ref": source_case_ref,
        "source_page_type": truth.source_page_type,
        "text_region_count": truth.text_region_count,
        "unreferenced_region_count": truth.unreferenced_region_count,
        "unreferenced_region_types": dict(truth.unreferenced_region_types),
        "work_group_ref": work_ref,
    }


def _page_truth_summary(cases: list[dict[str, object]]) -> dict[str, object]:
    unreferenced_types: Counter[str] = Counter()
    source_page_types: Counter[str] = Counter()
    for case in cases:
        source_page_types[_string(case["source_page_type"], label="source_page_type")] += 1
        for region_type, count in _object(
            case["unreferenced_region_types"], label="case unreferenced_region_types"
        ).items():
            unreferenced_types[_string(region_type, label="unreferenced region type")] += (
                _positive_int(count, label="unreferenced region count")
            )
    return {
        "blank_page_count": sum(case["page_truth_status"] == "blank" for case in cases),
        "empty_text_region_count": sum(
            _nonnegative_int(case["empty_text_region_count"], label="empty_text_region_count")
            for case in cases
        ),
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "line_fallback_region_count": sum(
            _nonnegative_int(case["line_fallback_region_count"], label="line_fallback_region_count")
            for case in cases
        ),
        "no_text_truth_page_count": sum(
            case["page_truth_status"] == "no_text_truth" for case in cases
        ),
        "ordered_root_page_count": sum(
            case["reading_order_root_kind"] == "ordered" for case in cases
        ),
        "reading_order_ref_count": sum(
            _nonnegative_int(case["reading_order_ref_count"], label="reading_order_ref_count")
            for case in cases
        ),
        "reference_text_available_count": sum(
            case["reference_text_sha256"] is not None for case in cases
        ),
        "source_page_type_counts": dict(sorted(source_page_types.items())),
        "structured_unordered_page_count": sum(
            case["page_truth_status"] == "structured_unordered" for case in cases
        ),
        "structured_partial_order_page_count": sum(
            case["page_truth_status"] == "structured_partial_order" for case in cases
        ),
        "text_page_count": sum(
            case["page_truth_status"]
            in {"structured_partial_order", "structured_unordered", "text_ordered"}
            for case in cases
        ),
        "text_region_count": sum(
            _nonnegative_int(case["text_region_count"], label="text_region_count") for case in cases
        ),
        "unreferenced_region_count": sum(
            _nonnegative_int(case["unreferenced_region_count"], label="unreferenced_region_count")
            for case in cases
        ),
        "unreferenced_region_types": dict(sorted(unreferenced_types.items())),
    }


def _validate_manifest_shape(value: Mapping[str, object]) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_id",
                "case_count",
                "case_set_sha256",
                "cases",
                "classifications",
                "classifier_policy_id",
                "dataset_id",
                "gate_id",
                "ground_truth_content_persisted",
                "input_bytes_persisted",
                "manifest_sha256",
                "nonclaims",
                "page_truth_summary",
                "policy_sha256",
                "provider_executed",
                "public_artifact_allowed",
                "release_version",
                "role_assignment",
                "schema_version",
                "source_control_binding",
                "source_verified",
                "work_group_case_counts",
                "work_group_count",
            }
        ),
        label="adapter/classifier manifest",
    )
    cases = [_object(item, label="case") for item in _array(payload["cases"], label="cases")]
    if payload["case_count"] != len(cases) or not cases:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier case count drifted"
        )
    acquisition_sha = _sha256(
        _object(payload["source_control_binding"], label="source_control_binding").get(
            "acquisition_manifest_sha256"
        ),
        label="acquisition_manifest_sha256",
    )
    seen_ids: set[str] = set()
    expected_case_keys = frozenset(
        {
            "case_id",
            "case_rank_sha256",
            "dataset_id",
            "degraded_classification",
            "empty_text_region_count",
            "evaluation_role",
            "ground_truth_model",
            "ground_truth_sha256",
            "image_height",
            "image_width",
            "input_sha256",
            "line_fallback_region_count",
            "page_id",
            "page_truth_status",
            "page_xml_sha256",
            "reading_order_ref_count",
            "reading_order_root_kind",
            "reference_text_sha256",
            "release_version",
            "scan_evidence_kind",
            "slice_ids",
            "source_case_ref",
            "source_page_type",
            "text_region_count",
            "unreferenced_region_count",
            "unreferenced_region_types",
            "work_group_ref",
        }
    )
    for case in cases:
        _exact_keys(case, expected_case_keys, label="case")
        case_id = _string(case["case_id"], label="case_id")
        page_id = _string(case["page_id"], label="page_id")
        work_ref = _string(case["work_group_ref"], label="work_group_ref")
        input_sha = _sha256(case["input_sha256"], label="input_sha256")
        xml_sha = _sha256(case["page_xml_sha256"], label="page_xml_sha256")
        rank = _sha256(case["case_rank_sha256"], label="case_rank_sha256")
        identity = {
            "acquisition_manifest_sha256": acquisition_sha,
            "dataset_id": _DATASET_ID,
            "input_sha256": input_sha,
            "page_id": page_id,
            "page_xml_sha256": xml_sha,
            "release_version": _RELEASE_VERSION,
            "work_group_ref": work_ref,
        }
        if (
            case_id != f"ocrd-sbb-{rank[:24]}"
            or rank != _sha256_bytes(_canonical_json_bytes(identity))
            or case_id in seen_ids
            or _PAGE_ID_RE.fullmatch(page_id) is None
            or not re.fullmatch(r"work:[0-9a-f]{32}", work_ref)
            or case["source_case_ref"] != f"{work_ref}:page:{page_id}"
            or case["dataset_id"] != _DATASET_ID
            or case["release_version"] != _RELEASE_VERSION
            or case["degraded_classification"] != "unclassified"
            or case["evaluation_role"] is not None
            or case["ground_truth_model"] != "page_xml_region_truth_reading_order_structure_v1"
            or case["scan_evidence_kind"] != "source_acquisition_metadata"
            or case["slice_ids"] != ["scan"]
        ):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "adapter/classifier case boundary drifted"
            )
        seen_ids.add(case_id)
        _sha256(case["ground_truth_sha256"], label="ground_truth_sha256")
        reference_text_sha256 = case["reference_text_sha256"]
        if reference_text_sha256 is not None:
            _sha256(reference_text_sha256, label="reference_text_sha256")
        _positive_int(case["image_width"], label="image_width")
        _positive_int(case["image_height"], label="image_height")
        status = _string(case["page_truth_status"], label="page_truth_status")
        root_kind = _string(case["reading_order_root_kind"], label="reading_order_root_kind")
        source_page_type = _string(case["source_page_type"], label="source_page_type")
        refs = _nonnegative_int(case["reading_order_ref_count"], label="reading_order_ref_count")
        regions = _nonnegative_int(case["text_region_count"], label="text_region_count")
        line_fallback_regions = _nonnegative_int(
            case["line_fallback_region_count"], label="line_fallback_region_count"
        )
        empty_regions = _nonnegative_int(
            case["empty_text_region_count"], label="empty_text_region_count"
        )
        unreferenced = _nonnegative_int(
            case["unreferenced_region_count"], label="unreferenced_region_count"
        )
        types = _object(case["unreferenced_region_types"], label="unreferenced_region_types")
        for key, count in types.items():
            if not key:
                raise ScanAuthorityReplacementAdapterClassifierValidationError(
                    "unreferenced region type counts are invalid"
                )
            _positive_int(count, label="unreferenced region type count")
        if (
            (
                status == "blank"
                and (
                    source_page_type != "blank"
                    or root_kind != "none"
                    or refs
                    or regions
                    or line_fallback_regions
                    or empty_regions
                    or unreferenced
                    or types
                    or reference_text_sha256 != _sha256_bytes(b"")
                )
            )
            or (
                status == "no_text_truth"
                and (
                    source_page_type == "blank"
                    or root_kind != "none"
                    or refs
                    or regions
                    or line_fallback_regions
                    or empty_regions
                    or unreferenced
                    or types
                    or reference_text_sha256 is not None
                )
            )
            or (
                status == "structured_unordered"
                and (
                    source_page_type == "blank"
                    or root_kind != "none"
                    or refs
                    or regions <= 0
                    or line_fallback_regions > regions
                    or empty_regions > regions
                    or unreferenced != regions
                    or reference_text_sha256 is not None
                )
            )
            or (
                status == "structured_partial_order"
                and (
                    source_page_type == "blank"
                    or root_kind != "ordered"
                    or refs <= 0
                    or regions <= 0
                    or line_fallback_regions <= 0
                    or line_fallback_regions > regions
                    or empty_regions > regions
                    or refs + unreferenced != regions
                    or reference_text_sha256 is not None
                )
            )
            or (
                status == "text_ordered"
                and (
                    source_page_type == "blank"
                    or root_kind != "ordered"
                    or refs <= 0
                    or regions <= 0
                    or line_fallback_regions
                    or empty_regions > regions
                    or refs + unreferenced != regions
                    or reference_text_sha256 is None
                )
            )
            or source_page_type not in _SOURCE_PAGE_TYPES
            or status
            not in {
                "blank",
                "no_text_truth",
                "structured_partial_order",
                "structured_unordered",
                "text_ordered",
            }
            or sum(
                _positive_int(count, label="unreferenced region type count")
                for count in types.values()
            )
            != unreferenced
        ):
            raise ScanAuthorityReplacementAdapterClassifierValidationError(
                "PAGE truth accounting drifted"
            )
    if cases != sorted(cases, key=lambda item: cast("str", item["case_rank_sha256"])):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier cases are not in deterministic rank order"
        )
    if payload["case_set_sha256"] != _sha256_bytes(_canonical_json_bytes(cases)):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier case set seal drifted"
        )
    if payload["page_truth_summary"] != _page_truth_summary(cases):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier PAGE truth summary drifted"
        )
    group_counts = _object(payload["work_group_case_counts"], label="work_group_case_counts")
    expected_group_counts = Counter(cast("str", case["work_group_ref"]) for case in cases)
    if group_counts != dict(sorted(expected_group_counts.items())) or payload[
        "work_group_count"
    ] != len(group_counts):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier work-group accounting drifted"
        )
    classifications = _object(payload["classifications"], label="classifications")
    if classifications != {
        "degraded": {
            "classification_status": "blocked_missing_independent_condition_evidence",
            "positive_count": 0,
            "unclassified_count": len(cases),
        },
        "scan": {
            "classification_status": "positive_for_all_verified_pairs",
            "evidence_kind": "source_acquisition_metadata",
            "positive_count": len(cases),
            "unclassified_count": 0,
        },
    }:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier classification summary drifted"
        )
    if payload["role_assignment"] != {
        "assigned_case_count": 0,
        "assignment_status": "deferred_to_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "trusted_document_group_field": "work_group_ref",
        "unassigned_case_count": len(cases),
    }:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier role boundary drifted"
        )
    controls = _object(payload["source_control_binding"], label="source_control_binding")
    if frozenset(controls) != frozenset(_SOURCE_CONTROL_LOCATIONS):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier source-control set drifted"
        )
    for key, control in controls.items():
        _sha256(control, label=f"source_control_binding.{key}")
    if (
        payload["schema_version"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA
        or payload["gate_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID
        or payload["classifier_policy_id"] != P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["release_version"] != _RELEASE_VERSION
        or payload["source_verified"] is not True
        or payload["ground_truth_content_persisted"] is not False
        or payload["input_bytes_persisted"] is not False
        or payload["provider_executed"] is not False
        or payload["public_artifact_allowed"] is not False
        or _string_tuple(payload["nonclaims"], label="nonclaims") != _NONCLAIMS
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier manifest policy drifted"
        )
    _sha256(payload["policy_sha256"], label="policy_sha256")
    manifest_sha = _sha256(payload["manifest_sha256"], label="manifest_sha256")
    unsigned = dict(payload)
    del unsigned["manifest_sha256"]
    if manifest_sha != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier manifest seal drifted"
        )
    return payload


def validate_scan_authority_replacement_adapter_classifier_manifest_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    return _validate_manifest_shape(value)


def run_scan_authority_replacement_adapter_classifier_v1(
    *,
    acquisition_root: Path,
) -> dict[str, object]:
    policy = load_scan_authority_replacement_adapter_classifier_policy_v1()
    source = _resolve_source_root(acquisition_root)
    try:
        verification = verify_scan_authority_replacement_acquisition_v1(source)
    except ScanAuthorityReplacementAcquisitionError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier source failed acquisition verification"
        ) from exc
    if (
        verification.destination != source
        or verification.page_pair_count != policy.expected_page_count
        or verification.work_group_count != policy.expected_work_group_count
        or verification.acquisition_manifest_sha256
        != policy.source_control("acquisition_manifest_sha256")
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier acquisition verification summary drifted"
        )
    controls, snapshots = _load_source_controls(source, policy=policy)
    corpus_index = _load_corpus_index(
        snapshots["corpus_file_manifest_sha256"],
        expected_pages=policy.expected_page_count,
    )
    pairs = _load_pairs(
        snapshots["page_pair_manifest_sha256"],
        expected_pages=policy.expected_page_count,
        corpus_index=corpus_index,
    )
    work_groups = _load_work_groups(
        snapshots["work_group_manifest_sha256"],
        expected_groups=policy.expected_work_group_count,
        pairs=pairs,
    )
    cases = sorted(
        (
            _case_payload(
                pair=pair,
                source=source,
                corpus_index=corpus_index,
                acquisition_sha256=verification.acquisition_manifest_sha256,
            )
            for pair in pairs
        ),
        key=lambda item: cast("str", item["case_rank_sha256"]),
    )
    group_counts = Counter(cast("str", case["work_group_ref"]) for case in cases)
    if len(group_counts) != len(work_groups):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier work-group projection drifted"
        )
    manifest: dict[str, object] = {
        "adapter_id": P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
        "case_count": len(cases),
        "case_set_sha256": _sha256_bytes(_canonical_json_bytes(cases)),
        "cases": cases,
        "classifications": {
            "degraded": {
                "classification_status": "blocked_missing_independent_condition_evidence",
                "positive_count": 0,
                "unclassified_count": len(cases),
            },
            "scan": {
                "classification_status": "positive_for_all_verified_pairs",
                "evidence_kind": "source_acquisition_metadata",
                "positive_count": len(cases),
                "unclassified_count": 0,
            },
        },
        "classifier_policy_id": P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID,
        "dataset_id": _DATASET_ID,
        "gate_id": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID,
        "ground_truth_content_persisted": False,
        "input_bytes_persisted": False,
        "nonclaims": list(policy.nonclaims),
        "page_truth_summary": _page_truth_summary(cases),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": _RELEASE_VERSION,
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "deferred_to_role_authority_gate",
            "page_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "trusted_document_group_field": "work_group_ref",
            "unassigned_case_count": len(cases),
        },
        "schema_version": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA,
        "source_control_binding": controls,
        "source_verified": True,
        "work_group_case_counts": dict(sorted(group_counts.items())),
        "work_group_count": len(group_counts),
    }
    manifest["manifest_sha256"] = _sha256_bytes(_canonical_json_bytes(manifest))
    validated = _validate_manifest_shape(manifest)
    if (
        validated["policy_sha256"] != policy.policy_sha256
        or validated["source_control_binding"] != dict(policy.source_controls)
        or validated["case_count"] != policy.expected_page_count
        or validated["work_group_count"] != policy.expected_work_group_count
        or (
            policy.expected_case_set_sha256 is not None
            and validated["case_set_sha256"] != policy.expected_case_set_sha256
        )
    ):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier manifest does not match active policy"
        )
    return validated


def verify_scan_authority_replacement_adapter_classifier_manifest_v1(
    *,
    acquisition_root: Path,
    manifest_path: Path,
) -> dict[str, object]:
    persisted = _decode_json(
        _read_file_snapshot(
            manifest_path,
            maximum=_MAX_MANIFEST_BYTES,
            label="adapter/classifier manifest",
        ),
        label="adapter/classifier manifest",
    )
    _validate_manifest_shape(persisted)
    rebuilt = run_scan_authority_replacement_adapter_classifier_v1(
        acquisition_root=acquisition_root
    )
    if persisted != rebuilt:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "persisted adapter/classifier manifest does not match source reconstruction"
        )
    return persisted


def write_scan_authority_replacement_adapter_classifier_manifest_v1(
    *,
    acquisition_root: Path,
    output_path: Path,
) -> dict[str, object]:
    source = _resolve_source_root(acquisition_root)
    try:
        output = output_path.resolve(strict=False)
    except OSError as exc:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier output path is unavailable"
        ) from exc
    if output == source or source in output.parents:
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier evidence must not contaminate the acquired dataset"
        )
    manifest = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=source)
    output.parent.mkdir(parents=True, exist_ok=True)
    if _is_link_like(output.parent) or (_is_link_like(output) if output.exists() else False):
        raise ScanAuthorityReplacementAdapterClassifierValidationError(
            "adapter/classifier output boundary must not be linked"
        )
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".tmp", dir=output.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(_canonical_json_bytes(manifest))
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(output)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return verify_scan_authority_replacement_adapter_classifier_manifest_v1(
        acquisition_root=source,
        manifest_path=output,
    )


__all__ = [
    "P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID",
    "P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA",
    "P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH",
    "P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SCHEMA",
    "P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID",
    "P6_Q01_SCAN_REPLACEMENT_CLASSIFIER_POLICY_ID",
    "ScanAuthorityReplacementAdapterClassifierPolicyV1",
    "ScanAuthorityReplacementAdapterClassifierValidationError",
    "load_scan_authority_replacement_adapter_classifier_policy_v1",
    "run_scan_authority_replacement_adapter_classifier_v1",
    "validate_scan_authority_replacement_adapter_classifier_manifest_v1",
    "verify_scan_authority_replacement_adapter_classifier_manifest_v1",
    "write_scan_authority_replacement_adapter_classifier_manifest_v1",
]

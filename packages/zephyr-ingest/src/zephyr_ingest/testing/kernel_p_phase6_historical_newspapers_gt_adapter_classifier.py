from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Mapping, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_REPOSITORY_ROOT,
    Data01ValidationError,
)
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition import (
    HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
    HistoricalNewspapersSourceBinding,
    parse_historical_newspapers_gt_source_binding_bytes_v1,
    verify_historical_newspapers_promoted_dataset_v1,
)

HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_adapter_classifier_policy_v2"
)
HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_adapter_classifier_manifest_v2"
)
HISTORICAL_NEWSPAPERS_GT_PAGE_TRUTH_SCHEMA: Final[str] = (
    "kernel_p_phase6_historical_newspapers_page_truth_v1"
)
HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ADAPTER-CLASSIFIER01-HF02"
)
HISTORICAL_NEWSPAPERS_GT_ADAPTER_ID: Final[str] = "p6-q01-historical-newspapers-pagexml-v2"
HISTORICAL_NEWSPAPERS_GT_CLASSIFIER_POLICY_ID: Final[str] = (
    "historical-newspapers-scan-provenance-v1"
)
HISTORICAL_NEWSPAPERS_GT_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_historical_newspapers_gt_adapter_classifier_policy.json"
)
HISTORICAL_NEWSPAPERS_GT_POLICY_SHA256: Final[str] = (
    "98d3c676f03be33d71d49e05dd9c2bf8dab2a47ab19c35e5d53797ee88cc2ceb"
)

_DATASET_ID: Final[str] = "historical-newspapers-ground-truth-v1"
_REVISION: Final[str] = "v1"
_MAX_CONTROL_BYTES: Final[int] = 2 * 1024 * 1024
_MAX_IMAGE_BYTES: Final[int] = 2 * 1024 * 1024
_MAX_XML_BYTES: Final[int] = 512 * 1024
_SHA256_LENGTH: Final[int] = 64
_FORBIDDEN_XML_MARKERS: Final[tuple[bytes, ...]] = (b"<!DOCTYPE", b"<!ENTITY")
_CONTROL_FILE_NAMES: Final[tuple[str, ...]] = (
    "acquisition_manifest.json",
    "file_manifest.json",
    "pairing_manifest.json",
    "source_receipt.json",
)
_EXPECTED_SOURCE_CONTROL_HASHES: Final[dict[str, str]] = {
    "acquisition_manifest_sha256": (
        "76497f7f5222c0e2c7661a5eaff0b1cb18348e2fe11cb4fcae4612a4eccaef68"
    ),
    "file_manifest_sha256": ("f5326fee1842d96fecece207e10f4de7e2d25e971c1465945b2b2ffaeaeeffb0"),
    "pairing_manifest_sha256": ("286de77f3b07b17b77934ec9cb0fae350d92fdac9708d18093693b9b33a7a0a9"),
    "source_binding_sha256": ("22a29000457f9f94166f9abec4ecc5c6807696a5145674eb6cb13b1bc15803b5"),
    "source_receipt_sha256": ("05ab1dddb3b55e766eaff099c80f81b16d443dc2208ac92ce185950f3bab3173"),
}
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "degraded_slice_authority_not_claimed",
    "clean_slice_authority_not_claimed",
    "language_slice_authority_not_claimed",
    "role_membership_authority_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_quality_not_claimed",
    "ocr_provider_promotion_not_claimed",
    "sealed_holdout_not_evaluated",
    "production_readiness_not_claimed",
    "Kernel-P-Phase6_complete_not_claimed",
)


class HistoricalNewspapersAdapterClassifierValidationError(ValueError):
    """Raised when adapter/classifier inputs or evidence violate the gate contract."""


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersAdapterClassifierPolicyV2:
    policy_sha256: str
    expected_page_count: int
    source_controls: tuple[tuple[str, str], ...]
    nonclaims: tuple[str, ...]

    def source_control(self, name: str) -> str:
        for key, value in self.source_controls:
            if key == name:
                return value
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"adapter/classifier policy lacks source control: {name}"
        )


@dataclass(frozen=True, slots=True)
class _FileSnapshot:
    data: bytes
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class _PageTruth:
    ground_truth_sha256: str
    source_pairing_truth_sha256: str
    reading_order_root_kind: str
    reading_order_ref_count: int
    text_region_count: int
    unreferenced_region_count: int
    unreferenced_region_types: tuple[tuple[str, int], ...]


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                f"JSON contains duplicate key: {key}"
            )
        result[key] = value
    return result


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _read_file_snapshot(path: Path, *, maximum: int) -> _FileSnapshot:
    try:
        if path.is_symlink():
            raise HistoricalNewspapersAdapterClassifierValidationError(
                f"adapter/classifier input boundary rejected: {path.name}"
            )
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_size <= 0 or before.st_size > maximum:
                raise HistoricalNewspapersAdapterClassifierValidationError(
                    f"adapter/classifier input boundary rejected: {path.name}"
                )
            data = stream.read(maximum + 1)
            after = os.fstat(stream.fileno())
    except OSError as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"required adapter/classifier input is unavailable: {path.name}"
        ) from exc
    if len(data) > maximum:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"adapter/classifier input exceeded byte limit: {path.name}"
        )
    before_identity = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
    after_identity = (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
    if before_identity != after_identity or len(data) != before.st_size:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"adapter/classifier input changed while reading: {path.name}"
        )
    return _FileSnapshot(
        data=data,
        size=len(data),
        sha256=_sha256_bytes(data),
    )


def _decode_json(snapshot: _FileSnapshot, *, label: str) -> dict[str, object]:
    try:
        value = json.loads(snapshot.data, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} is not strict JSON"
        ) from exc
    if type(value) is not dict:
        raise HistoricalNewspapersAdapterClassifierValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _read_json(path: Path, *, label: str, maximum: int = _MAX_CONTROL_BYTES) -> dict[str, object]:
    return _decode_json(
        _read_file_snapshot(path, maximum=maximum),
        label=label,
    )


def _exact_keys(
    value: Mapping[str, object],
    expected: frozenset[str],
    *,
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} keys drifted; "
            f"missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must be an exact object"
        )
    return cast("dict[str, object]", value)


def _array(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise HistoricalNewspapersAdapterClassifierValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must be a non-empty string"
        )
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if len(text) != _SHA256_LENGTH or any(
        character not in "0123456789abcdef" for character in text
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must be lowercase SHA256"
        )
    return text


def _positive_int(value: object, *, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must be a positive integer"
        )
    return value


def _nonnegative_int(value: object, *, label: str) -> int:
    if type(value) is not int or value < 0:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must be a non-negative integer"
        )
    return value


def _string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    items = _array(value, label=label)
    result = tuple(_string(item, label=f"{label}[{index}]") for index, item in enumerate(items))
    if len(set(result)) != len(result):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} must contain unique values"
        )
    return result


def load_historical_newspapers_gt_adapter_classifier_policy_v2(
    path: Path = HISTORICAL_NEWSPAPERS_GT_POLICY_PATH,
) -> HistoricalNewspapersAdapterClassifierPolicyV2:
    snapshot = _read_file_snapshot(path, maximum=_MAX_CONTROL_BYTES)
    policy_sha256 = snapshot.sha256
    if path == HISTORICAL_NEWSPAPERS_GT_POLICY_PATH and (
        policy_sha256 != HISTORICAL_NEWSPAPERS_GT_POLICY_SHA256
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "Historical Newspapers adapter/classifier policy file drifted"
        )
    payload = _decode_json(snapshot, label="adapter/classifier policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter",
                "adapter_id",
                "classifier",
                "classifier_policy_id",
                "dataset_id",
                "expected_page_count",
                "gate_id",
                "nonclaims",
                "revision_or_release",
                "role_isolation",
                "schema_version",
                "source_controls",
            }
        ),
        label="adapter/classifier policy",
    )
    adapter = _object(payload["adapter"], label="adapter")
    _exact_keys(
        adapter,
        frozenset(
            {
                "ground_truth_content_persisted",
                "input_bytes_persisted",
                "ground_truth_model",
                "public_artifact_allowed",
                "source_case_ref_policy",
                "unreferenced_region_policy",
            }
        ),
        label="adapter",
    )
    if adapter != {
        "ground_truth_content_persisted": False,
        "input_bytes_persisted": False,
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "public_artifact_allowed": False,
        "source_case_ref_policy": "pair_id_only_v1",
        "unreferenced_region_policy": "included_in_structured_truth_not_linearized",
    }:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter persistence or truth policy drifted"
        )
    classifier = _object(payload["classifier"], label="classifier")
    _exact_keys(
        classifier,
        frozenset({"degraded", "forbidden_inputs", "scan"}),
        label="classifier",
    )
    scan = _object(classifier["scan"], label="classifier.scan")
    degraded = _object(classifier["degraded"], label="classifier.degraded")
    if scan != {
        "classification_status": "positive_for_all_verified_pairs",
        "evidence_kind": "source_acquisition_metadata",
        "required_archive_kind": "page_images",
        "required_file_extension": ".tif",
    }:
        raise HistoricalNewspapersAdapterClassifierValidationError("scan classifier policy drifted")
    if degraded != {
        "classification_status": "blocked_missing_independent_condition_evidence",
        "positive_evidence_required": [
            "independent_quality_annotation",
            "frozen_image_measurement_profile",
        ],
    }:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "degraded classifier boundary drifted"
        )
    if _string_tuple(classifier["forbidden_inputs"], label="classifier.forbidden_inputs") != (
        "provider_output",
        "provider_error",
        "provider_language_detection",
        "ocr_full.zip",
        "ocr_bin.zip",
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "classifier forbidden input boundary drifted"
        )
    role = _object(payload["role_isolation"], label="role_isolation")
    if role != {
        "assignment_status": "blocked_missing_document_group_identity",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "trusted_document_group_field": None,
    }:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "document-group role isolation boundary drifted"
        )
    controls = _object(payload["source_controls"], label="source_controls")
    if controls != _EXPECTED_SOURCE_CONTROL_HASHES:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier source controls drifted"
        )
    nonclaims = _string_tuple(payload["nonclaims"], label="nonclaims")
    if (
        payload["schema_version"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_POLICY_SCHEMA
        or payload["gate_id"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_ID
        or payload["classifier_policy_id"] != HISTORICAL_NEWSPAPERS_GT_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
        or payload["expected_page_count"] != 50
        or nonclaims != _EXPECTED_NONCLAIMS
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier policy identity drifted"
        )
    return HistoricalNewspapersAdapterClassifierPolicyV2(
        policy_sha256=policy_sha256,
        expected_page_count=50,
        source_controls=tuple(sorted(_EXPECTED_SOURCE_CONTROL_HASHES.items())),
        nonclaims=nonclaims,
    )


def _control_snapshots(
    *,
    source_root: Path,
    policy: HistoricalNewspapersAdapterClassifierPolicyV2,
    source_binding_snapshot: _FileSnapshot,
) -> tuple[dict[str, str], dict[str, _FileSnapshot]]:
    snapshots: dict[str, _FileSnapshot] = {
        "source_binding.json": source_binding_snapshot,
    }
    controls: dict[str, str] = {
        "source_binding_sha256": source_binding_snapshot.sha256,
    }
    for file_name in _CONTROL_FILE_NAMES:
        key = f"{file_name.removesuffix('.json')}_sha256"
        snapshot = _read_file_snapshot(
            source_root / file_name,
            maximum=_MAX_CONTROL_BYTES,
        )
        snapshots[file_name] = snapshot
        controls[key] = snapshot.sha256
    expected = dict(policy.source_controls)
    if controls != expected:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "verified Historical Newspapers source controls do not match policy"
        )
    return controls, snapshots


def _safe_relative_path(value: object, *, prefix: str, suffix: str, label: str) -> str:
    text = _string(value, label=label)
    pure = PurePosixPath(text)
    if (
        pure.is_absolute()
        or "\\" in text
        or ".." in pure.parts
        or len(pure.parts) != 2
        or pure.parts[0] != prefix
        or not pure.name.lower().endswith(suffix)
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} is not a safe selected source path"
        )
    return pure.as_posix()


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
        raise HistoricalNewspapersAdapterClassifierValidationError(f"PAGE XML {label} is unsafe")
    return value


def _reading_order_node(
    node: ET.Element,
    *,
    region_ids: frozenset[str],
    seen_group_ids: set[str],
    seen_region_refs: set[str],
) -> dict[str, object]:
    node_kind = _xml_local_name(node)
    if node_kind in {"RegionRef", "RegionRefIndexed"}:
        region_id = _page_identifier(node.attrib.get("regionRef"), label="region reference")
        if region_id not in region_ids:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML reading order references unknown TextRegion"
            )
        if region_id in seen_region_refs:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML reading order contains duplicate TextRegion reference"
            )
        seen_region_refs.add(region_id)
        return {"kind": "region_ref", "region_id": region_id}
    if node_kind not in {"OrderedGroup", "OrderedGroupIndexed", "UnorderedGroup"}:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML reading order contains unsupported node"
        )
    group_id = _page_identifier(node.attrib.get("id"), label="reading-order group id")
    if group_id in seen_group_ids:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML reading order contains duplicate group id"
        )
    seen_group_ids.add(group_id)
    children = list(node)
    if not children:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML reading-order group must not be empty"
        )
    ordered = node_kind in {"OrderedGroup", "OrderedGroupIndexed"}
    if ordered:
        indexed_children: list[tuple[int, dict[str, object]]] = []
        seen_indexes: set[int] = set()
        for child in children:
            child_kind = _xml_local_name(child)
            if child_kind not in {"OrderedGroupIndexed", "RegionRefIndexed"}:
                raise HistoricalNewspapersAdapterClassifierValidationError(
                    "PAGE XML ordered group contains an unindexed child"
                )
            raw_index = child.attrib.get("index")
            try:
                index = int(raw_index) if raw_index is not None else -1
            except ValueError as exc:
                raise HistoricalNewspapersAdapterClassifierValidationError(
                    "PAGE XML ordered-group index is invalid"
                ) from exc
            if index < 0 or str(index) != raw_index or index in seen_indexes:
                raise HistoricalNewspapersAdapterClassifierValidationError(
                    "PAGE XML ordered-group index is invalid or duplicated"
                )
            seen_indexes.add(index)
            indexed_children.append(
                (
                    index,
                    _reading_order_node(
                        child,
                        region_ids=region_ids,
                        seen_group_ids=seen_group_ids,
                        seen_region_refs=seen_region_refs,
                    ),
                )
            )
        indexed_children.sort(key=lambda item: item[0])
        if [index for index, _ in indexed_children] != list(range(len(indexed_children))):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML ordered-group indexes must be contiguous"
            )
        return {
            "children": [
                {"index": index, "node": child_payload} for index, child_payload in indexed_children
            ],
            "kind": "ordered",
        }
    unordered_children: list[dict[str, object]] = []
    for child in children:
        if _xml_local_name(child) not in {"OrderedGroup", "RegionRef", "UnorderedGroup"}:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML unordered group contains indexed or unsupported child"
            )
        unordered_children.append(
            _reading_order_node(
                child,
                region_ids=region_ids,
                seen_group_ids=seen_group_ids,
                seen_region_refs=seen_region_refs,
            )
        )
    unordered_children.sort(key=_canonical_json_bytes)
    return {"children": unordered_children, "kind": "unordered"}


def _page_xml_truth(
    snapshot: _FileSnapshot,
    *,
    expected_image_name: str,
) -> _PageTruth:
    upper = snapshot.data.upper()
    if any(marker in upper for marker in _FORBIDDEN_XML_MARKERS):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML contains forbidden DTD/entity"
        )
    try:
        root = ET.fromstring(snapshot.data)
    except ET.ParseError as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError("PAGE XML is malformed") from exc
    pages = [node for node in root.iter() if _xml_local_name(node) == "Page"]
    if len(pages) != 1 or pages[0].attrib.get("imageFilename") != expected_image_name:
        raise HistoricalNewspapersAdapterClassifierValidationError("PAGE XML image binding drifted")
    legacy_rows = [
        node.text
        for node in root.iter()
        if _xml_local_name(node) == "Unicode" and node.text is not None and node.text.strip()
    ]
    if not legacy_rows:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML lacks transcription truth"
        )
    page = pages[0]
    regions: list[dict[str, object]] = []
    region_types: dict[str, str | None] = {}
    for region in (child for child in page if _xml_local_name(child) == "TextRegion"):
        region_id = _page_identifier(region.attrib.get("id"), label="TextRegion id")
        if region_id in region_types:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML contains duplicate TextRegion id"
            )
        text_equivalents = [child for child in region if _xml_local_name(child) == "TextEquiv"]
        unicode_nodes = [
            child
            for text_equivalent in text_equivalents
            for child in text_equivalent
            if _xml_local_name(child) == "Unicode"
        ]
        if (
            len(text_equivalents) != 1
            or len(unicode_nodes) != 1
            or unicode_nodes[0].text is None
            or not unicode_nodes[0].text.strip()
        ):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML TextRegion must contain one non-empty Unicode truth"
            )
        region_type = region.attrib.get("type")
        if region_type is not None and (not region_type or len(region_type) > 128):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML TextRegion type is invalid"
            )
        region_types[region_id] = region_type
        regions.append(
            {
                "region_id": region_id,
                "region_type": region_type,
                "unicode": unicode_nodes[0].text,
            }
        )
    if not regions:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML lacks TextRegion truth"
        )
    reading_orders = [child for child in page if _xml_local_name(child) == "ReadingOrder"]
    if len(reading_orders) != 1 or len(list(reading_orders[0])) != 1:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML must contain one reading-order root"
        )
    reading_order_root = list(reading_orders[0])[0]
    root_kind = _xml_local_name(reading_order_root)
    if root_kind not in {"OrderedGroup", "UnorderedGroup"}:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "PAGE XML reading-order root must be ordered or unordered"
        )
    seen_region_refs: set[str] = set()
    reading_order = _reading_order_node(
        reading_order_root,
        region_ids=frozenset(region_types),
        seen_group_ids=set(),
        seen_region_refs=seen_region_refs,
    )
    unreferenced_ids = sorted(set(region_types) - seen_region_refs)
    unreferenced_types = Counter(
        region_types[region_id] or "unspecified" for region_id in unreferenced_ids
    )
    structured_truth = {
        "image_filename": expected_image_name,
        "reading_order": reading_order,
        "schema_version": HISTORICAL_NEWSPAPERS_GT_PAGE_TRUTH_SCHEMA,
        "text_regions": sorted(regions, key=lambda item: cast("str", item["region_id"])),
        "unreferenced_region_ids": unreferenced_ids,
    }
    return _PageTruth(
        ground_truth_sha256=_sha256_bytes(_canonical_json_bytes(structured_truth)),
        source_pairing_truth_sha256=_sha256_bytes("\n".join(legacy_rows).encode("utf-8")),
        reading_order_root_kind="ordered" if root_kind == "OrderedGroup" else "unordered",
        reading_order_ref_count=len(seen_region_refs),
        text_region_count=len(regions),
        unreferenced_region_count=len(unreferenced_ids),
        unreferenced_region_types=tuple(sorted(unreferenced_types.items())),
    )


def _case_payload(
    *,
    pair: Mapping[str, object],
    source_root: Path,
) -> dict[str, object]:
    _exact_keys(
        pair,
        frozenset({"image", "pair_id", "truth_sha256", "xml"}),
        label="pair",
    )
    pair_id = _string(pair["pair_id"], label="pair.pair_id")
    if (
        len(pair_id) > 64
        or not pair_id.isascii()
        or not all(character.isalnum() or character in "-_" for character in pair_id)
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError("pair_id is unsafe")
    image = _object(pair["image"], label="pair.image")
    xml = _object(pair["xml"], label="pair.xml")
    _exact_keys(image, frozenset({"path", "sha256", "size"}), label="pair.image")
    _exact_keys(xml, frozenset({"path", "sha256", "size"}), label="pair.xml")
    image_ref = _safe_relative_path(
        image["path"],
        prefix="images",
        suffix=".tif",
        label="pair.image.path",
    )
    xml_ref = _safe_relative_path(
        xml["path"],
        prefix="page_xml",
        suffix=".xml",
        label="pair.xml.path",
    )
    if PurePosixPath(image_ref).stem != pair_id or PurePosixPath(xml_ref).stem != f"pc-{pair_id}":
        raise HistoricalNewspapersAdapterClassifierValidationError("pair path identity drifted")
    image_snapshot = _read_file_snapshot(
        source_root / Path(*PurePosixPath(image_ref).parts),
        maximum=_MAX_IMAGE_BYTES,
    )
    xml_snapshot = _read_file_snapshot(
        source_root / Path(*PurePosixPath(xml_ref).parts),
        maximum=_MAX_XML_BYTES,
    )
    if (
        image_snapshot.size != _positive_int(image["size"], label="pair.image.size")
        or image_snapshot.sha256 != _sha256(image["sha256"], label="pair.image.sha256")
        or xml_snapshot.size != _positive_int(xml["size"], label="pair.xml.size")
        or xml_snapshot.sha256 != _sha256(xml["sha256"], label="pair.xml.sha256")
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError("pair file observation drifted")
    page_truth = _page_xml_truth(
        xml_snapshot,
        expected_image_name=PurePosixPath(image_ref).name,
    )
    if page_truth.source_pairing_truth_sha256 != _sha256(
        pair["truth_sha256"], label="pair.truth_sha256"
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError("PAGE XML truth binding drifted")
    identity = {
        "dataset_id": _DATASET_ID,
        "input_sha256": image_snapshot.sha256,
        "pair_id": pair_id,
        "revision_or_release": _REVISION,
    }
    case_rank_sha256 = _sha256_bytes(_canonical_json_bytes(identity))
    return {
        "case_id": f"historical-newspapers-{case_rank_sha256[:24]}",
        "case_rank_sha256": case_rank_sha256,
        "dataset_id": _DATASET_ID,
        "degraded_classification": "unclassified",
        "evaluation_role": None,
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "ground_truth_sha256": page_truth.ground_truth_sha256,
        "input_sha256": image_snapshot.sha256,
        "reading_order_ref_count": page_truth.reading_order_ref_count,
        "reading_order_root_kind": page_truth.reading_order_root_kind,
        "revision_or_release": _REVISION,
        "scan_evidence_kind": "source_acquisition_metadata",
        "slice_ids": ["scan"],
        "source_case_ref": f"pair:{pair_id}",
        "source_pairing_truth_sha256": page_truth.source_pairing_truth_sha256,
        "text_region_count": page_truth.text_region_count,
        "unreferenced_region_count": page_truth.unreferenced_region_count,
        "unreferenced_region_types": dict(page_truth.unreferenced_region_types),
    }


def _page_truth_summary(cases: list[dict[str, object]]) -> dict[str, object]:
    unreferenced_types: Counter[str] = Counter()
    for case in cases:
        for region_type, count in _object(
            case["unreferenced_region_types"],
            label="case.unreferenced_region_types",
        ).items():
            unreferenced_types[_string(region_type, label="unreferenced region type")] += (
                _positive_int(count, label=f"unreferenced region type {region_type}")
            )
    return {
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "ordered_root_page_count": sum(
            case["reading_order_root_kind"] == "ordered" for case in cases
        ),
        "reading_order_ref_count": sum(
            _positive_int(case["reading_order_ref_count"], label="reading_order_ref_count")
            for case in cases
        ),
        "text_region_count": sum(
            _positive_int(case["text_region_count"], label="text_region_count") for case in cases
        ),
        "unreferenced_region_count": sum(
            _nonnegative_int(
                case["unreferenced_region_count"],
                label="unreferenced_region_count",
            )
            for case in cases
        ),
        "unreferenced_region_types": dict(sorted(unreferenced_types.items())),
        "unordered_root_page_count": sum(
            case["reading_order_root_kind"] == "unordered" for case in cases
        ),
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
                "control_binding",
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
                "revision_or_release",
                "role_assignment",
                "schema_version",
                "source_verified",
            }
        ),
        label="adapter/classifier manifest",
    )
    cases = _array(payload["cases"], label="cases")
    if payload["case_count"] != len(cases) or not cases:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier case count drifted"
        )
    seen_ids: set[str] = set()
    case_payloads: list[dict[str, object]] = []
    for index, raw_case in enumerate(cases):
        case = _object(raw_case, label=f"cases[{index}]")
        _exact_keys(
            case,
            frozenset(
                {
                    "case_id",
                    "case_rank_sha256",
                    "dataset_id",
                    "degraded_classification",
                    "evaluation_role",
                    "ground_truth_model",
                    "ground_truth_sha256",
                    "input_sha256",
                    "reading_order_ref_count",
                    "reading_order_root_kind",
                    "revision_or_release",
                    "scan_evidence_kind",
                    "slice_ids",
                    "source_case_ref",
                    "source_pairing_truth_sha256",
                    "text_region_count",
                    "unreferenced_region_count",
                    "unreferenced_region_types",
                }
            ),
            label=f"cases[{index}]",
        )
        case_id = _string(case["case_id"], label=f"cases[{index}].case_id")
        if case_id in seen_ids:
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "adapter/classifier contains duplicate case ids"
            )
        seen_ids.add(case_id)
        if (
            case["dataset_id"] != _DATASET_ID
            or case["revision_or_release"] != _REVISION
            or case["degraded_classification"] != "unclassified"
            or case["evaluation_role"] is not None
            or case["ground_truth_model"] != "page_xml_region_truth_reading_order_structure_v1"
            or case["reading_order_root_kind"] not in {"ordered", "unordered"}
            or case["scan_evidence_kind"] != "source_acquisition_metadata"
            or case["slice_ids"] != ["scan"]
            or not _string(case["source_case_ref"], label="source_case_ref").startswith("pair:")
        ):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "adapter/classifier case boundary drifted"
            )
        _sha256(case["case_rank_sha256"], label="case_rank_sha256")
        _sha256(case["input_sha256"], label="input_sha256")
        _sha256(case["ground_truth_sha256"], label="ground_truth_sha256")
        _sha256(
            case["source_pairing_truth_sha256"],
            label="source_pairing_truth_sha256",
        )
        reading_order_ref_count = _positive_int(
            case["reading_order_ref_count"],
            label="reading_order_ref_count",
        )
        text_region_count = _positive_int(
            case["text_region_count"],
            label="text_region_count",
        )
        unreferenced_region_count = _nonnegative_int(
            case["unreferenced_region_count"],
            label="unreferenced_region_count",
        )
        unreferenced_types = _object(
            case["unreferenced_region_types"],
            label="unreferenced_region_types",
        )
        if any(
            not region_type or type(count) is not int or count <= 0
            for region_type, count in unreferenced_types.items()
        ):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "unreferenced region type counts are invalid"
            )
        if (
            reading_order_ref_count + unreferenced_region_count != text_region_count
            or sum(cast("int", count) for count in unreferenced_types.values())
            != unreferenced_region_count
        ):
            raise HistoricalNewspapersAdapterClassifierValidationError(
                "PAGE XML region accounting drifted"
            )
        case_payloads.append(case)
    if cases != sorted(
        case_payloads,
        key=lambda item: cast("str", item["case_rank_sha256"]),
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier cases are not in deterministic rank order"
        )
    if payload["case_set_sha256"] != _sha256_bytes(_canonical_json_bytes(case_payloads)):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier case set seal drifted"
        )
    if payload["page_truth_summary"] != _page_truth_summary(case_payloads):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier PAGE truth summary drifted"
        )
    classifications = _object(payload["classifications"], label="classifications")
    role = _object(payload["role_assignment"], label="role_assignment")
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
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier classification summary drifted"
        )
    if role != {
        "assigned_case_count": 0,
        "assignment_status": "blocked_missing_document_group_identity",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "unassigned_case_count": len(cases),
    }:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier role boundary drifted"
        )
    control_binding = _object(payload["control_binding"], label="control_binding")
    _exact_keys(
        control_binding,
        frozenset(_EXPECTED_SOURCE_CONTROL_HASHES),
        label="control_binding",
    )
    for key, control_value in control_binding.items():
        _sha256(control_value, label=f"control_binding.{key}")
    if (
        payload["schema_version"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA
        or payload["gate_id"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != HISTORICAL_NEWSPAPERS_GT_ADAPTER_ID
        or payload["classifier_policy_id"] != HISTORICAL_NEWSPAPERS_GT_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
        or payload["source_verified"] is not True
        or payload["ground_truth_content_persisted"] is not False
        or payload["input_bytes_persisted"] is not False
        or payload["provider_executed"] is not False
        or payload["public_artifact_allowed"] is not False
        or _string_tuple(payload["nonclaims"], label="nonclaims") != _EXPECTED_NONCLAIMS
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier manifest policy drifted"
        )
    _sha256(payload["policy_sha256"], label="policy_sha256")
    manifest_sha256 = _sha256(payload["manifest_sha256"], label="manifest_sha256")
    unsigned = dict(payload)
    del unsigned["manifest_sha256"]
    if manifest_sha256 != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier manifest seal drifted"
        )
    return payload


def validate_historical_newspapers_gt_adapter_classifier_manifest_v2(
    value: Mapping[str, object],
) -> dict[str, object]:
    """Validate a supplied adapter manifest without trusting claimed seals."""
    return _validate_manifest_shape(value)


def _resolve_path(path: Path, *, strict: bool, label: str) -> Path:
    try:
        return path.resolve(strict=strict)
    except OSError as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            f"{label} is unavailable"
        ) from exc


def _load_bound_source_binding(
    policy: HistoricalNewspapersAdapterClassifierPolicyV2,
) -> tuple[HistoricalNewspapersSourceBinding, _FileSnapshot]:
    snapshot = _read_file_snapshot(
        HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
        maximum=_MAX_CONTROL_BYTES,
    )
    if snapshot.sha256 != policy.source_control("source_binding_sha256"):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "Historical Newspapers source binding does not match policy"
        )
    try:
        binding = parse_historical_newspapers_gt_source_binding_bytes_v1(snapshot.data)
    except Data01ValidationError as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "Historical Newspapers source binding failed validation"
        ) from exc
    return binding, snapshot


def run_historical_newspapers_gt_adapter_classifier_v2(
    *,
    source_root: Path,
) -> dict[str, object]:
    active_policy = load_historical_newspapers_gt_adapter_classifier_policy_v2()
    active_binding, source_binding_snapshot = _load_bound_source_binding(active_policy)
    source = _resolve_path(source_root, strict=True, label="adapter/classifier source root")
    bound_source = _resolve_path(
        Path(active_binding.runtime.promoted_path),
        strict=True,
        label="bound adapter/classifier source root",
    )
    if source != bound_source:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier source root is not the bound promoted dataset"
        )
    try:
        verification = verify_historical_newspapers_promoted_dataset_v1(
            active_binding,
            destination=source,
        )
    except Data01ValidationError as exc:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier source dataset failed acquisition verification"
        ) from exc
    if (
        verification.get("verified") is not True
        or verification.get("page_count") != active_policy.expected_page_count
        or verification.get("unregistered_paths") != []
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier source verification summary drifted"
        )
    controls, control_snapshots = _control_snapshots(
        source_root=source,
        policy=active_policy,
        source_binding_snapshot=source_binding_snapshot,
    )
    pairing = _decode_json(
        control_snapshots["pairing_manifest.json"],
        label="pairing manifest",
    )
    pairs = _array(pairing.get("pairs"), label="pairing manifest pairs")
    if (
        pairing.get("dataset_id") != _DATASET_ID
        or pairing.get("page_count") != active_policy.expected_page_count
        or len(pairs) != active_policy.expected_page_count
    ):
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "pairing manifest identity or count drifted"
        )
    cases = sorted(
        (
            _case_payload(
                pair=_object(raw_pair, label=f"pairing pairs[{index}]"),
                source_root=source,
            )
            for index, raw_pair in enumerate(pairs)
        ),
        key=lambda item: cast("str", item["case_rank_sha256"]),
    )
    manifest: dict[str, object] = {
        "adapter_id": HISTORICAL_NEWSPAPERS_GT_ADAPTER_ID,
        "case_count": len(cases),
        "case_set_sha256": _sha256_bytes(_canonical_json_bytes(cases)),
        "cases": cases,
        "classifications": {
            "degraded": {
                "classification_status": ("blocked_missing_independent_condition_evidence"),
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
        "classifier_policy_id": HISTORICAL_NEWSPAPERS_GT_CLASSIFIER_POLICY_ID,
        "control_binding": controls,
        "dataset_id": _DATASET_ID,
        "gate_id": HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_GATE_ID,
        "ground_truth_content_persisted": False,
        "input_bytes_persisted": False,
        "nonclaims": list(active_policy.nonclaims),
        "page_truth_summary": _page_truth_summary(cases),
        "policy_sha256": active_policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "revision_or_release": _REVISION,
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "blocked_missing_document_group_identity",
            "page_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "unassigned_case_count": len(cases),
        },
        "schema_version": HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA,
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _sha256_bytes(_canonical_json_bytes(manifest))
    return _validate_manifest_shape(manifest)


def verify_historical_newspapers_gt_adapter_classifier_manifest_v2(
    *,
    source_root: Path,
    manifest_path: Path,
) -> dict[str, object]:
    persisted = _read_json(
        manifest_path,
        label="adapter/classifier manifest",
        maximum=_MAX_CONTROL_BYTES,
    )
    _validate_manifest_shape(persisted)
    rebuilt = run_historical_newspapers_gt_adapter_classifier_v2(
        source_root=source_root,
    )
    if persisted != rebuilt:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "persisted adapter/classifier manifest does not match source reconstruction"
        )
    return persisted


def write_historical_newspapers_gt_adapter_classifier_manifest_v2(
    *,
    source_root: Path,
    output_path: Path,
) -> dict[str, object]:
    source = _resolve_path(source_root, strict=True, label="adapter/classifier source root")
    output = _resolve_path(output_path, strict=False, label="adapter/classifier output path")
    if output == source or source in output.parents:
        raise HistoricalNewspapersAdapterClassifierValidationError(
            "adapter/classifier evidence must not contaminate the acquired dataset"
        )
    manifest = run_historical_newspapers_gt_adapter_classifier_v2(
        source_root=source,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.",
        suffix=".tmp",
        dir=output.parent,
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
    return verify_historical_newspapers_gt_adapter_classifier_manifest_v2(
        source_root=source,
        manifest_path=output,
    )


__all__ = [
    "HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_GATE_ID",
    "HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA",
    "HISTORICAL_NEWSPAPERS_GT_ADAPTER_CLASSIFIER_POLICY_SCHEMA",
    "HISTORICAL_NEWSPAPERS_GT_POLICY_PATH",
    "HistoricalNewspapersAdapterClassifierPolicyV2",
    "HistoricalNewspapersAdapterClassifierValidationError",
    "load_historical_newspapers_gt_adapter_classifier_policy_v2",
    "run_historical_newspapers_gt_adapter_classifier_v2",
    "validate_historical_newspapers_gt_adapter_classifier_manifest_v2",
    "verify_historical_newspapers_gt_adapter_classifier_manifest_v2",
    "write_historical_newspapers_gt_adapter_classifier_manifest_v2",
]

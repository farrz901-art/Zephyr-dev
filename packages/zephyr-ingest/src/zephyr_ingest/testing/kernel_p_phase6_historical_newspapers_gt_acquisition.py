from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import urllib.parse
import urllib.request
import urllib.response
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Final, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_REPOSITORY_ROOT,
    ArchiveLimits,
    Data01ValidationError,
    inspect_open_zip_safely,
)

HISTORICAL_NEWSPAPERS_GT_SOURCE_BINDING_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_source_binding_v1"
)
HISTORICAL_NEWSPAPERS_GT_ACQUISITION_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_acquisition_v1"
)
HISTORICAL_NEWSPAPERS_GT_FILE_MANIFEST_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_file_manifest_v1"
)
HISTORICAL_NEWSPAPERS_GT_PAIRING_MANIFEST_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_historical_newspapers_gt_pairing_manifest_v1"
)
HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_historical_newspapers_gt_source_binding.json"
)

_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ACQUISITION01"
_DATASET_ID: Final[str] = "historical-newspapers-ground-truth-v1"
_RECORD_ID: Final[int] = 2583866
_REQUIRED_QUARANTINE_PATH: Final[str] = (
    r"D:\Zephyr_Runtime-P\benchmarks\quarantine\historical-newspapers-gt\1.0"
)
_REQUIRED_PROMOTED_PATH: Final[str] = r"E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0"
_ARCHIVE_KINDS: Final[frozenset[str]] = frozenset({"page_images", "page_xml"})
_MD5_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{32}")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_MAX_BINDING_BYTES: Final[int] = 512 * 1024
_COPY_CHUNK_BYTES: Final[int] = 4 * 1024 * 1024
_FORBIDDEN_XML_MARKERS: Final[tuple[bytes, ...]] = (b"<!DOCTYPE", b"<!ENTITY")
_PINNED_ARCHIVES: Final[Mapping[str, tuple[str, int, str, str, str]]] = {
    "page_images": (
        "img_full.zip",
        31_033_789,
        "d2d9168cefcec0ca16c4582e06d8ef61",
        "6742e74813aef9d9284cce48dcae1860e4c67b1deeeec3a3e4d7e24172f6a4ec",
        ".tif",
    ),
    "page_xml": (
        "gt_page.zip",
        813_883,
        "02598a36eb09d50ccb6276f87d81be6c",
        "bdcc267a2839cd91419b68f69c6f460416999c604312c092a2ca109af476fed2",
        ".xml",
    ),
}


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersArchiveBinding:
    archive_kind: str
    file_name: str
    url: str
    expected_size_bytes: int
    expected_md5: str
    expected_sha256: str
    expected_member_count: int
    required_extension: str
    archive_limits: ArchiveLimits


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersDatasetBinding:
    dataset_id: str
    title: str
    version: str
    record_id: int
    doi: str
    official_record_url: str
    official_api_url: str
    access_right: str
    license_id: str
    license_spdx: str
    creator: str
    record_created: str
    record_updated: str


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersRuntimeBinding:
    quarantine_path: str
    promoted_path: str


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersSourceBinding:
    schema_version: str
    gate_id: str
    source_observed_at: str
    supersedes_blocked_route: str
    expected_page_count: int
    dataset: HistoricalNewspapersDatasetBinding
    runtime: HistoricalNewspapersRuntimeBinding
    archives: tuple[HistoricalNewspapersArchiveBinding, ...]
    excluded_upstream_files: tuple[tuple[str, str], ...]
    candidate_slices_only: tuple[str, ...]
    nonclaims: tuple[str, ...]

    def archive(self, archive_kind: str) -> HistoricalNewspapersArchiveBinding:
        for archive in self.archives:
            if archive.archive_kind == archive_kind:
                return archive
        raise Data01ValidationError(f"Historical Newspapers source binding lacks {archive_kind}")


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersPagePair:
    pair_id: str
    image_member: str
    xml_member: str
    truth_sha256: str


@dataclass(frozen=True, slots=True)
class HistoricalNewspapersAcquisitionResult:
    destination: Path
    page_count: int
    file_manifest_path: Path
    pairing_manifest_path: Path


@dataclass(frozen=True, slots=True)
class _VerifiedArchiveSet:
    archives: Mapping[str, zipfile.ZipFile]
    summaries: tuple[Mapping[str, object], ...]

    def archive(self, archive_kind: str) -> zipfile.ZipFile:
        try:
            return self.archives[archive_kind]
        except KeyError as exc:
            raise Data01ValidationError(
                f"Historical Newspapers verified archive set lacks {archive_kind}"
            ) from exc


def _reject_duplicate_object_pairs(
    pairs: list[tuple[str, object]],
) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Data01ValidationError(f"Historical Newspapers JSON contains duplicate key: {key}")
        result[key] = value
    return result


def _expect_mapping(value: object, *, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise Data01ValidationError(f"{label} must be an object")
    raw = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in raw):
        raise Data01ValidationError(f"{label} keys must be strings")
    return cast("Mapping[str, object]", raw)


def _expect_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise Data01ValidationError(
            f"{label} keys drifted; "
            f"missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )


def _expect_str(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise Data01ValidationError(f"{label} must be a non-empty string")
    return value


def _expect_positive_int(value: object, *, label: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise Data01ValidationError(f"{label} must be a positive integer")
    return value


def _expect_positive_float(value: object, *, label: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value <= 0:
        raise Data01ValidationError(f"{label} must be positive")
    return float(value)


def _expect_string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise Data01ValidationError(f"{label} must be a non-empty string array")
    raw = cast("list[object]", value)
    if not all(isinstance(item, str) and item for item in raw):
        raise Data01ValidationError(f"{label} must be a non-empty string array")
    values = cast("list[str]", raw)
    if len(values) != len(set(values)):
        raise Data01ValidationError(f"{label} must not contain duplicates")
    return tuple(values)


def _validate_zenodo_url(
    value: str,
    *,
    label: str,
    expected_path: str,
) -> None:
    parsed = urllib.parse.urlsplit(value)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "zenodo.org"
        or parsed.port not in {None, 443}
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path != expected_path
        or parsed.query
        or parsed.fragment
    ):
        raise Data01ValidationError(f"{label} is not the pinned Zenodo URL")


def _parse_archive(
    value: object,
    *,
    index: int,
) -> HistoricalNewspapersArchiveBinding:
    payload = _expect_mapping(value, label=f"archives[{index}]")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "archive_kind",
                "archive_limits",
                "expected_md5",
                "expected_member_count",
                "expected_sha256",
                "expected_size_bytes",
                "file_name",
                "required_extension",
                "url",
            }
        ),
        label=f"archives[{index}]",
    )
    archive_kind = _expect_str(payload["archive_kind"], label=f"archives[{index}].archive_kind")
    if archive_kind not in _ARCHIVE_KINDS:
        raise Data01ValidationError("Historical Newspapers archive kind is unsupported")
    file_name = _expect_str(payload["file_name"], label=f"archives[{index}].file_name")
    (
        expected_file_name,
        pinned_size,
        pinned_md5,
        pinned_sha256,
        expected_extension,
    ) = _PINNED_ARCHIVES[archive_kind]
    if file_name != expected_file_name:
        raise Data01ValidationError("Historical Newspapers archive filename drifted")
    url = _expect_str(payload["url"], label=f"archives[{index}].url")
    _validate_zenodo_url(
        url,
        label=f"archives[{index}].url",
        expected_path=f"/api/records/{_RECORD_ID}/files/{file_name}/content",
    )
    expected_md5 = _expect_str(payload["expected_md5"], label=f"archives[{index}].expected_md5")
    expected_sha256 = _expect_str(
        payload["expected_sha256"], label=f"archives[{index}].expected_sha256"
    )
    if _MD5_RE.fullmatch(expected_md5) is None or expected_md5 != pinned_md5:
        raise Data01ValidationError("Historical Newspapers MD5 must be lowercase")
    if _SHA256_RE.fullmatch(expected_sha256) is None or expected_sha256 != pinned_sha256:
        raise Data01ValidationError("Historical Newspapers SHA256 must be lowercase")
    required_extension = _expect_str(
        payload["required_extension"],
        label=f"archives[{index}].required_extension",
    )
    if required_extension != expected_extension:
        raise Data01ValidationError("Historical Newspapers archive extension contract drifted")
    raw_limits = _expect_mapping(
        payload["archive_limits"], label=f"archives[{index}].archive_limits"
    )
    _expect_exact_keys(
        raw_limits,
        expected=frozenset(
            {
                "max_compression_ratio",
                "max_member_bytes",
                "max_member_count",
                "max_total_uncompressed_bytes",
            }
        ),
        label=f"archives[{index}].archive_limits",
    )
    expected_member_count = _expect_positive_int(
        payload["expected_member_count"],
        label=f"archives[{index}].expected_member_count",
    )
    if expected_member_count != 50:
        raise Data01ValidationError("Historical Newspapers archive member count must remain 50")
    limits = ArchiveLimits(
        max_member_count=_expect_positive_int(
            raw_limits["max_member_count"],
            label=f"archives[{index}].archive_limits.max_member_count",
        ),
        max_member_bytes=_expect_positive_int(
            raw_limits["max_member_bytes"],
            label=f"archives[{index}].archive_limits.max_member_bytes",
        ),
        max_total_uncompressed_bytes=_expect_positive_int(
            raw_limits["max_total_uncompressed_bytes"],
            label=(f"archives[{index}].archive_limits.max_total_uncompressed_bytes"),
        ),
        max_compression_ratio=_expect_positive_float(
            raw_limits["max_compression_ratio"],
            label=f"archives[{index}].archive_limits.max_compression_ratio",
        ),
    )
    if limits.max_member_count != expected_member_count:
        raise Data01ValidationError(
            "Historical Newspapers member-count limit must equal expected count"
        )
    expected_size_bytes = _expect_positive_int(
        payload["expected_size_bytes"],
        label=f"archives[{index}].expected_size_bytes",
    )
    if expected_size_bytes != pinned_size:
        raise Data01ValidationError("Historical Newspapers archive size identity drifted")
    return HistoricalNewspapersArchiveBinding(
        archive_kind=archive_kind,
        file_name=file_name,
        url=url,
        expected_size_bytes=expected_size_bytes,
        expected_md5=expected_md5,
        expected_sha256=expected_sha256,
        expected_member_count=expected_member_count,
        required_extension=required_extension,
        archive_limits=limits,
    )


def load_historical_newspapers_gt_source_binding_v1(
    path: Path = HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
) -> HistoricalNewspapersSourceBinding:
    if path.is_symlink() or path.is_junction() or not path.is_file():
        raise Data01ValidationError("Historical Newspapers source binding must be a regular file")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise Data01ValidationError("Historical Newspapers source binding cannot be read") from exc
    return parse_historical_newspapers_gt_source_binding_bytes_v1(raw)


def parse_historical_newspapers_gt_source_binding_bytes_v1(
    raw: bytes,
) -> HistoricalNewspapersSourceBinding:
    if type(raw) is not bytes:
        raise Data01ValidationError("Historical Newspapers source binding must be exact bytes")
    if len(raw) > _MAX_BINDING_BYTES:
        raise Data01ValidationError("Historical Newspapers source binding is too large")
    try:
        payload = _expect_mapping(
            json.loads(raw, object_pairs_hook=_reject_duplicate_object_pairs),
            label="Historical Newspapers source binding",
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError("Historical Newspapers source binding is invalid JSON") from exc
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "archives",
                "candidate_slices_only",
                "dataset",
                "excluded_upstream_files",
                "expected_page_count",
                "gate_id",
                "nonclaims",
                "runtime",
                "schema_version",
                "source_observed_at",
                "supersedes_blocked_route",
            }
        ),
        label="Historical Newspapers source binding",
    )
    if (
        payload["schema_version"] != HISTORICAL_NEWSPAPERS_GT_SOURCE_BINDING_SCHEMA_VERSION
        or payload["gate_id"] != _GATE_ID
    ):
        raise Data01ValidationError("Historical Newspapers source binding identity drifted")
    raw_dataset = _expect_mapping(payload["dataset"], label="dataset")
    _expect_exact_keys(
        raw_dataset,
        expected=frozenset(
            {
                "access_right",
                "creator",
                "dataset_id",
                "doi",
                "license_id",
                "license_spdx",
                "official_api_url",
                "official_record_url",
                "record_created",
                "record_id",
                "record_updated",
                "title",
                "version",
            }
        ),
        label="dataset",
    )
    record_id = _expect_positive_int(raw_dataset["record_id"], label="dataset.record_id")
    if (
        raw_dataset["dataset_id"] != _DATASET_ID
        or record_id != _RECORD_ID
        or raw_dataset["doi"] != "10.5281/zenodo.2583866"
        or raw_dataset["title"] != "Historical Newspapers Ground Truth"
        or raw_dataset["version"] != "v1"
        or raw_dataset["creator"] != "Clemens Neudecker"
        or raw_dataset["record_created"] != "2019-03-05T14:04:28.828621+00:00"
        or raw_dataset["record_updated"] != "2020-01-24T19:24:25.435765+00:00"
        or raw_dataset["access_right"] != "open"
        or raw_dataset["license_id"] != "cc-zero"
        or raw_dataset["license_spdx"] != "CC0-1.0"
    ):
        raise Data01ValidationError("Historical Newspapers dataset or license identity drifted")
    official_record_url = _expect_str(
        raw_dataset["official_record_url"], label="dataset.official_record_url"
    )
    official_api_url = _expect_str(
        raw_dataset["official_api_url"], label="dataset.official_api_url"
    )
    _validate_zenodo_url(
        official_record_url,
        label="dataset.official_record_url",
        expected_path=f"/records/{_RECORD_ID}",
    )
    _validate_zenodo_url(
        official_api_url,
        label="dataset.official_api_url",
        expected_path=f"/api/records/{_RECORD_ID}",
    )
    raw_runtime = _expect_mapping(payload["runtime"], label="runtime")
    _expect_exact_keys(
        raw_runtime,
        expected=frozenset({"promoted_path", "quarantine_path"}),
        label="runtime",
    )
    quarantine_path = _expect_str(raw_runtime["quarantine_path"], label="runtime.quarantine_path")
    promoted_path = _expect_str(raw_runtime["promoted_path"], label="runtime.promoted_path")
    if quarantine_path != _REQUIRED_QUARANTINE_PATH or promoted_path != _REQUIRED_PROMOTED_PATH:
        raise Data01ValidationError("Historical Newspapers external runtime paths drifted")
    raw_archives = payload["archives"]
    if not isinstance(raw_archives, list):
        raise Data01ValidationError("Historical Newspapers archives must be an array")
    archive_values = cast("list[object]", raw_archives)
    if len(archive_values) != 2:
        raise Data01ValidationError("Historical Newspapers source binding requires two archives")
    archives = tuple(_parse_archive(item, index=index) for index, item in enumerate(archive_values))
    if frozenset(archive.archive_kind for archive in archives) != _ARCHIVE_KINDS:
        raise Data01ValidationError("Historical Newspapers archive kinds are incomplete")
    raw_excluded = payload["excluded_upstream_files"]
    if not isinstance(raw_excluded, list):
        raise Data01ValidationError(
            "Historical Newspapers excluded upstream files must be an array"
        )
    excluded_values = cast("list[object]", raw_excluded)
    if len(excluded_values) != 3:
        raise Data01ValidationError("Historical Newspapers excluded upstream files drifted")
    excluded: list[tuple[str, str]] = []
    for index, raw_entry in enumerate(excluded_values):
        entry = _expect_mapping(raw_entry, label=f"excluded_upstream_files[{index}]")
        _expect_exact_keys(
            entry,
            expected=frozenset({"file_name", "reason"}),
            label=f"excluded_upstream_files[{index}]",
        )
        excluded.append(
            (
                _expect_str(
                    entry["file_name"],
                    label=f"excluded_upstream_files[{index}].file_name",
                ),
                _expect_str(
                    entry["reason"],
                    label=f"excluded_upstream_files[{index}].reason",
                ),
            )
        )
    if {item[0] for item in excluded} != {
        "img_bin.zip",
        "ocr_bin.zip",
        "ocr_full.zip",
    }:
        raise Data01ValidationError("Historical Newspapers excluded upstream set drifted")
    candidate_slices = _expect_string_tuple(
        payload["candidate_slices_only"], label="candidate_slices_only"
    )
    if candidate_slices != ("scan", "degraded"):
        raise Data01ValidationError("Historical Newspapers candidate slice boundary drifted")
    nonclaims = _expect_string_tuple(payload["nonclaims"], label="nonclaims")
    required_nonclaims = {
        "slice_authority_not_granted",
        "benchmark_roles_not_assigned",
        "degraded_classifier_not_frozen",
        "provider_quality_not_claimed",
        "provider_promotion_not_claimed",
        "sealed_holdout_not_evaluated",
        "production_readiness_not_claimed",
        "Kernel-P-Phase6_complete_not_claimed",
    }
    if not required_nonclaims.issubset(nonclaims):
        raise Data01ValidationError("Historical Newspapers required nonclaims are missing")
    expected_page_count = _expect_positive_int(
        payload["expected_page_count"], label="expected_page_count"
    )
    if expected_page_count != 50:
        raise Data01ValidationError("Historical Newspapers expected page count drifted")
    source_observed_at = _expect_str(payload["source_observed_at"], label="source_observed_at")
    if source_observed_at != "2026-07-31T00:00:00+08:00":
        raise Data01ValidationError("Historical Newspapers source observation identity drifted")
    supersedes_blocked_route = _expect_str(
        payload["supersedes_blocked_route"],
        label="supersedes_blocked_route",
    )
    if supersedes_blocked_route != "Kernel-P-Phase6-P6-Q01-IMPACT-CC0-ACQUISITION01":
        raise Data01ValidationError("Historical Newspapers supersession boundary drifted")
    return HistoricalNewspapersSourceBinding(
        schema_version=cast("str", payload["schema_version"]),
        gate_id=cast("str", payload["gate_id"]),
        source_observed_at=source_observed_at,
        supersedes_blocked_route=supersedes_blocked_route,
        expected_page_count=expected_page_count,
        dataset=HistoricalNewspapersDatasetBinding(
            dataset_id=cast("str", raw_dataset["dataset_id"]),
            title=_expect_str(raw_dataset["title"], label="dataset.title"),
            version=_expect_str(raw_dataset["version"], label="dataset.version"),
            record_id=record_id,
            doi=cast("str", raw_dataset["doi"]),
            official_record_url=official_record_url,
            official_api_url=official_api_url,
            access_right=cast("str", raw_dataset["access_right"]),
            license_id=cast("str", raw_dataset["license_id"]),
            license_spdx=cast("str", raw_dataset["license_spdx"]),
            creator=_expect_str(raw_dataset["creator"], label="dataset.creator"),
            record_created=_expect_str(
                raw_dataset["record_created"], label="dataset.record_created"
            ),
            record_updated=_expect_str(
                raw_dataset["record_updated"], label="dataset.record_updated"
            ),
        ),
        runtime=HistoricalNewspapersRuntimeBinding(
            quarantine_path=quarantine_path,
            promoted_path=promoted_path,
        ),
        archives=archives,
        excluded_upstream_files=tuple(excluded),
        candidate_slices_only=candidate_slices,
        nonclaims=nonclaims,
    )


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _resolved(path: Path) -> Path:
    try:
        return path.resolve(strict=False)
    except OSError as exc:
        raise Data01ValidationError(
            "Historical Newspapers runtime path cannot be resolved"
        ) from exc


def _assert_external_path(path: Path, *, label: str) -> Path:
    try:
        absolute = Path(os.path.abspath(path))
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be made absolute") from exc
    _ensure_no_link_components(
        absolute,
        stop_at=Path(absolute.anchor),
        label=label,
    )
    resolved = _resolved(absolute)
    repository_root = _resolved(DATA01_REPOSITORY_ROOT)
    if resolved == repository_root or repository_root in resolved.parents:
        raise Data01ValidationError(f"{label} must remain outside the repository")
    return resolved


def _assert_bound_external_path(
    path: Path,
    *,
    bound_path: Path,
    label: str,
) -> Path:
    resolved = _assert_external_path(path, label=label)
    expected = _assert_external_path(bound_path, label=f"{label} binding")
    if resolved != expected:
        raise Data01ValidationError(f"{label} is not the bound external path")
    return resolved


def _ensure_no_link_components(path: Path, *, stop_at: Path, label: str) -> None:
    resolved_stop = _resolved(stop_at)
    current = path
    while True:
        if _is_link_like(current):
            raise Data01ValidationError(f"{label} contains a link-like component")
        if _resolved(current) == resolved_stop:
            return
        if current.parent == current:
            raise Data01ValidationError(f"{label} escapes its reviewed root")
        current = current.parent


def _hash_open_file_md5_sha256(
    stream: BinaryIO,
    *,
    file_name: str,
    expected_size: int,
) -> tuple[str, str]:
    md5 = hashlib.md5(usedforsecurity=False)
    sha256 = hashlib.sha256()
    size = 0
    try:
        opened = os.fstat(stream.fileno())
        if not stat.S_ISREG(opened.st_mode) or opened.st_size != expected_size:
            raise Data01ValidationError(f"Historical Newspapers archive size drifted: {file_name}")
        stream.seek(0)
        while chunk := stream.read(_COPY_CHUNK_BYTES):
            size += len(chunk)
            md5.update(chunk)
            sha256.update(chunk)
        stream.seek(0)
    except OSError as exc:
        raise Data01ValidationError(
            f"Historical Newspapers archive cannot be read: {file_name}"
        ) from exc
    if size != expected_size:
        raise Data01ValidationError(f"Historical Newspapers archive size drifted: {file_name}")
    return md5.hexdigest(), sha256.hexdigest()


def _hash_file_md5_sha256(
    path: Path,
    *,
    expected_size: int,
) -> tuple[str, str]:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError(
            f"Historical Newspapers archive must be a regular file: {path.name}"
        )
    try:
        with path.open("rb") as stream:
            return _hash_open_file_md5_sha256(
                stream,
                file_name=path.name,
                expected_size=expected_size,
            )
    except OSError as exc:
        raise Data01ValidationError(
            f"Historical Newspapers archive cannot be read: {path.name}"
        ) from exc


@contextmanager
def _open_verified_historical_newspapers_archives(
    binding: HistoricalNewspapersSourceBinding,
    *,
    quarantine: Path,
) -> Iterator[_VerifiedArchiveSet]:
    quarantine_resolved = _assert_bound_external_path(
        quarantine,
        bound_path=Path(binding.runtime.quarantine_path),
        label="Historical Newspapers quarantine path",
    )
    _ensure_no_link_components(
        quarantine_resolved,
        stop_at=Path(quarantine_resolved.anchor),
        label="Historical Newspapers quarantine",
    )
    if _is_link_like(quarantine_resolved) or not quarantine_resolved.is_dir():
        raise Data01ValidationError("Historical Newspapers quarantine must be a regular directory")
    summaries: list[dict[str, object]] = []
    opened_archives: dict[str, zipfile.ZipFile] = {}
    with ExitStack() as stack:
        for archive in sorted(binding.archives, key=lambda item: item.archive_kind):
            path = quarantine_resolved / archive.file_name
            if _is_link_like(path) or not path.is_file():
                raise Data01ValidationError(
                    f"Historical Newspapers archive must be a regular file: {path.name}"
                )
            try:
                stream = stack.enter_context(path.open("rb"))
                md5, sha256 = _hash_open_file_md5_sha256(
                    stream,
                    file_name=archive.file_name,
                    expected_size=archive.expected_size_bytes,
                )
                if md5 != archive.expected_md5 or sha256 != archive.expected_sha256:
                    raise Data01ValidationError(
                        f"Historical Newspapers archive hash drifted: {archive.file_name}"
                    )
                opened = stack.enter_context(zipfile.ZipFile(stream))
                inspection = inspect_open_zip_safely(opened, limits=archive.archive_limits)
            except (OSError, zipfile.BadZipFile) as exc:
                raise Data01ValidationError(
                    f"Historical Newspapers archive is invalid: {archive.file_name}"
                ) from exc
            regular_paths = tuple(
                item for item in inspection.paths if item.endswith(archive.required_extension)
            )
            if (
                inspection.file_count != archive.expected_member_count
                or len(regular_paths) != archive.expected_member_count
                or any(PurePosixPath(item).name != item for item in regular_paths)
            ):
                raise Data01ValidationError(
                    f"Historical Newspapers archive membership drifted: {archive.file_name}"
                )
            opened_archives[archive.archive_kind] = opened
            summaries.append(
                {
                    "archive_kind": archive.archive_kind,
                    "file_name": archive.file_name,
                    "member_count": inspection.file_count,
                    "md5": md5,
                    "sha256": sha256,
                    "size_bytes": archive.expected_size_bytes,
                }
            )
        yield _VerifiedArchiveSet(
            archives=opened_archives,
            summaries=tuple(summaries),
        )


def verify_historical_newspapers_archives_v1(
    binding: HistoricalNewspapersSourceBinding,
    *,
    quarantine: Path,
) -> dict[str, object]:
    with _open_verified_historical_newspapers_archives(
        binding,
        quarantine=quarantine,
    ) as verified:
        return {
            "archives": list(verified.summaries),
            "dataset_id": binding.dataset.dataset_id,
            "page_count_expected": binding.expected_page_count,
            "verified": True,
        }


def _validate_page_xml(xml_bytes: bytes, *, member_name: str) -> tuple[str, str]:
    upper = xml_bytes.upper()
    if any(marker in upper for marker in _FORBIDDEN_XML_MARKERS):
        raise Data01ValidationError(
            f"Historical Newspapers PAGE XML contains forbidden DTD/entity: {member_name}"
        )
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise Data01ValidationError(
            f"Historical Newspapers PAGE XML is malformed: {member_name}"
        ) from exc
    pages = [element for element in root.iter() if element.tag.rsplit("}", 1)[-1] == "Page"]
    if len(pages) != 1:
        raise Data01ValidationError(
            f"Historical Newspapers PAGE XML must contain one Page: {member_name}"
        )
    image_name = pages[0].attrib.get("imageFilename")
    if (
        not image_name
        or PurePosixPath(image_name).name != image_name
        or not image_name.lower().endswith(".tif")
    ):
        raise Data01ValidationError(
            f"Historical Newspapers PAGE XML image reference is unsafe: {member_name}"
        )
    truth_rows = [
        element.text
        for element in root.iter()
        if element.tag.rsplit("}", 1)[-1] == "Unicode"
        and element.text is not None
        and element.text.strip()
    ]
    if not truth_rows:
        raise Data01ValidationError(
            f"Historical Newspapers PAGE XML lacks transcription truth: {member_name}"
        )
    truth_bytes = "\n".join(truth_rows).encode("utf-8")
    return image_name, hashlib.sha256(truth_bytes).hexdigest()


def _inspect_historical_newspapers_pairs_from_verified_archives(
    binding: HistoricalNewspapersSourceBinding,
    *,
    images: zipfile.ZipFile,
    xmls: zipfile.ZipFile,
) -> tuple[HistoricalNewspapersPagePair, ...]:
    try:
        image_members = {
            PurePosixPath(member.filename).stem: member.filename
            for member in images.infolist()
            if not member.is_dir()
        }
        if len(image_members) != binding.expected_page_count:
            raise Data01ValidationError("Historical Newspapers image identifiers are not unique")
        pairs: list[HistoricalNewspapersPagePair] = []
        used_images: set[str] = set()
        for xml_member in sorted(
            (member for member in xmls.infolist() if not member.is_dir()),
            key=lambda item: item.filename,
        ):
            xml_name = PurePosixPath(xml_member.filename).name
            if not xml_name.startswith("pc-") or not xml_name.endswith(".xml"):
                raise Data01ValidationError("Historical Newspapers PAGE XML naming drifted")
            pair_id = PurePosixPath(xml_name[3:]).stem
            image_member = image_members.get(pair_id)
            if image_member is None or pair_id in used_images:
                raise Data01ValidationError(
                    "Historical Newspapers TIF/PAGE XML pairing is incomplete"
                )
            xml_bytes = xmls.read(xml_member)
            image_name, truth_sha256 = _validate_page_xml(
                xml_bytes, member_name=xml_member.filename
            )
            if image_name != PurePosixPath(image_member).name:
                raise Data01ValidationError(
                    "Historical Newspapers PAGE XML image reference drifted"
                )
            used_images.add(pair_id)
            pairs.append(
                HistoricalNewspapersPagePair(
                    pair_id=pair_id,
                    image_member=image_member,
                    xml_member=xml_member.filename,
                    truth_sha256=truth_sha256,
                )
            )
    except (OSError, zipfile.BadZipFile, KeyError) as exc:
        raise Data01ValidationError("Historical Newspapers archives cannot be paired") from exc
    if len(pairs) != binding.expected_page_count or len(used_images) != binding.expected_page_count:
        raise Data01ValidationError("Historical Newspapers TIF/PAGE XML pairing count drifted")
    return tuple(pairs)


def inspect_historical_newspapers_pairs_v1(
    binding: HistoricalNewspapersSourceBinding,
    *,
    quarantine: Path,
) -> tuple[HistoricalNewspapersPagePair, ...]:
    with _open_verified_historical_newspapers_archives(
        binding,
        quarantine=quarantine,
    ) as verified:
        return _inspect_historical_newspapers_pairs_from_verified_archives(
            binding,
            images=verified.archive("page_images"),
            xmls=verified.archive("page_xml"),
        )


def _copy_zip_member(
    archive: zipfile.ZipFile,
    *,
    member_name: str,
    target: Path,
) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    try:
        with archive.open(member_name) as source, target.open("xb") as destination:
            while chunk := source.read(_COPY_CHUNK_BYTES):
                destination.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    except (OSError, KeyError) as exc:
        raise Data01ValidationError(
            f"Historical Newspapers archive member cannot be copied: {member_name}"
        ) from exc
    return size, digest.hexdigest()


def _hash_zip_member(
    archive: zipfile.ZipFile,
    *,
    member_name: str,
) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    try:
        with archive.open(member_name) as source:
            while chunk := source.read(_COPY_CHUNK_BYTES):
                digest.update(chunk)
                size += len(chunk)
    except (OSError, KeyError, zipfile.BadZipFile) as exc:
        raise Data01ValidationError(
            f"Historical Newspapers archive member cannot be hashed: {member_name}"
        ) from exc
    return size, digest.hexdigest()


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
    )


def _write_json(path: Path, value: Mapping[str, object]) -> None:
    try:
        path.write_bytes(_canonical_json_bytes(value))
    except OSError as exc:
        raise Data01ValidationError(
            f"Historical Newspapers control artifact cannot be written: {path.name}"
        ) from exc


def _manifest_entry(path: Path, *, root: Path) -> dict[str, object]:
    size, sha256 = _hash_regular_file(path)
    return {
        "path": path.relative_to(root).as_posix(),
        "sha256": sha256,
        "size": size,
    }


def _hash_regular_file(path: Path) -> tuple[int, str]:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError(f"Historical Newspapers expected regular file: {path.name}")
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened.st_mode):
                raise Data01ValidationError(
                    f"Historical Newspapers expected regular file: {path.name}"
                )
            while chunk := stream.read(_COPY_CHUNK_BYTES):
                digest.update(chunk)
                size += len(chunk)
    except OSError as exc:
        raise Data01ValidationError(
            f"Historical Newspapers file cannot be read: {path.name}"
        ) from exc
    return size, digest.hexdigest()


def _hash_promoted_regular_file(path: Path, *, root: Path) -> tuple[int, str]:
    _ensure_no_link_components(
        path,
        stop_at=root,
        label="Historical Newspapers promoted file path",
    )
    return _hash_regular_file(path)


def _scan_promoted_regular_files(root: Path) -> set[str]:
    discovered: set[str] = set()
    pending = [root]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as scanned:
                entries = sorted(scanned, key=lambda item: item.name)
        except OSError as exc:
            raise Data01ValidationError(
                "Historical Newspapers promoted output cannot be scanned"
            ) from exc
        for entry in entries:
            path = Path(entry.path)
            if _is_link_like(path):
                raise Data01ValidationError(
                    "Historical Newspapers promoted output contains a link-like path"
                )
            try:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(path)
                    continue
                if not entry.is_file(follow_symlinks=False):
                    raise Data01ValidationError(
                        "Historical Newspapers promoted output contains a non-regular path"
                    )
            except OSError as exc:
                raise Data01ValidationError(
                    "Historical Newspapers promoted output path cannot be inspected"
                ) from exc
            discovered.add(path.relative_to(root).as_posix())
    return discovered


def _source_receipt_payload(
    binding: HistoricalNewspapersSourceBinding,
) -> dict[str, object]:
    return {
        "access_right": binding.dataset.access_right,
        "archives": [
            {
                "archive_kind": archive.archive_kind,
                "expected_md5": archive.expected_md5,
                "expected_sha256": archive.expected_sha256,
                "expected_size_bytes": archive.expected_size_bytes,
                "file_name": archive.file_name,
                "url": archive.url,
            }
            for archive in sorted(binding.archives, key=lambda item: item.archive_kind)
        ],
        "dataset_id": binding.dataset.dataset_id,
        "doi": binding.dataset.doi,
        "license_id": binding.dataset.license_id,
        "license_spdx": binding.dataset.license_spdx,
        "record_id": binding.dataset.record_id,
        "source_observed_at": binding.source_observed_at,
    }


def _exclusion_manifest_payload(
    binding: HistoricalNewspapersSourceBinding,
) -> dict[str, object]:
    return {
        "dataset_id": binding.dataset.dataset_id,
        "excluded_upstream_files": [
            {"file_name": file_name, "reason": reason}
            for file_name, reason in binding.excluded_upstream_files
        ],
        "schema_version": ("kernel_p_phase6_historical_newspapers_gt_exclusions_v1"),
    }


def _acquisition_manifest_payload(
    binding: HistoricalNewspapersSourceBinding,
    *,
    page_count: int,
) -> dict[str, object]:
    return {
        "benchmark_roles_assigned": False,
        "candidate_slices_only": list(binding.candidate_slices_only),
        "dataset_id": binding.dataset.dataset_id,
        "nonclaims": list(binding.nonclaims),
        "page_count": page_count,
        "provider_execution": False,
        "schema_version": HISTORICAL_NEWSPAPERS_GT_ACQUISITION_SCHEMA_VERSION,
        "slice_authority_granted": False,
    }


def _load_control_payload(path: Path, *, label: str) -> Mapping[str, object]:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError(f"{label} must be a regular file")
    try:
        raw = path.read_bytes()
        payload = _expect_mapping(
            json.loads(raw, object_pairs_hook=_reject_duplicate_object_pairs),
            label=label,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError(f"{label} is invalid") from exc
    if raw != _canonical_json_bytes(payload):
        raise Data01ValidationError(f"{label} is not canonical JSON")
    return payload


def _validate_promoted_pairing_manifest(
    pairing: Mapping[str, object],
    *,
    binding: HistoricalNewspapersSourceBinding,
    destination: Path,
) -> None:
    _expect_exact_keys(
        pairing,
        expected=frozenset({"dataset_id", "page_count", "pairs", "schema_version"}),
        label="Historical Newspapers pairing manifest",
    )
    raw_pairs = pairing["pairs"]
    if not isinstance(raw_pairs, list):
        raise Data01ValidationError("Historical Newspapers pairing manifest pairs must be an array")
    pair_values = cast("list[object]", raw_pairs)
    if (
        pairing["schema_version"] != HISTORICAL_NEWSPAPERS_GT_PAIRING_MANIFEST_SCHEMA_VERSION
        or pairing["dataset_id"] != binding.dataset.dataset_id
        or pairing["page_count"] != binding.expected_page_count
        or len(pair_values) != binding.expected_page_count
    ):
        raise Data01ValidationError("Historical Newspapers pairing manifest identity drifted")
    pair_ids: set[str] = set()
    image_paths: set[str] = set()
    xml_paths: set[str] = set()
    for index, raw_pair in enumerate(pair_values):
        pair = _expect_mapping(raw_pair, label=f"pairs[{index}]")
        _expect_exact_keys(
            pair,
            expected=frozenset({"image", "pair_id", "truth_sha256", "xml"}),
            label=f"pairs[{index}]",
        )
        pair_id = _expect_str(pair["pair_id"], label=f"pairs[{index}].pair_id")
        if not pair_id.isascii() or not pair_id.isdigit() or len(pair_id) != 8:
            raise Data01ValidationError(
                "Historical Newspapers pairing manifest has invalid pair id"
            )
        truth_sha256 = _expect_str(pair["truth_sha256"], label=f"pairs[{index}].truth_sha256")
        if _SHA256_RE.fullmatch(truth_sha256) is None:
            raise Data01ValidationError(
                "Historical Newspapers pairing manifest has invalid truth hash"
            )
        image = _expect_mapping(pair["image"], label=f"pairs[{index}].image")
        xml = _expect_mapping(pair["xml"], label=f"pairs[{index}].xml")
        for label, entry in (("image", image), ("xml", xml)):
            _expect_exact_keys(
                entry,
                expected=frozenset({"path", "sha256", "size"}),
                label=f"pairs[{index}].{label}",
            )
        image_path = _expect_str(image["path"], label=f"pairs[{index}].image.path")
        xml_path = _expect_str(xml["path"], label=f"pairs[{index}].xml.path")
        if (
            image_path != f"images/{pair_id}.tif"
            or xml_path != f"page_xml/pc-{pair_id}.xml"
            or pair_id in pair_ids
            or image_path in image_paths
            or xml_path in xml_paths
        ):
            raise Data01ValidationError(
                "Historical Newspapers pairing manifest path identity drifted"
            )
        pair_ids.add(pair_id)
        image_paths.add(image_path)
        xml_paths.add(xml_path)
        image_target = destination.joinpath(*PurePosixPath(image_path).parts)
        xml_target = destination.joinpath(*PurePosixPath(xml_path).parts)
        image_size, image_sha256 = _hash_promoted_regular_file(
            image_target,
            root=destination,
        )
        xml_size, xml_sha256 = _hash_promoted_regular_file(
            xml_target,
            root=destination,
        )
        expected_image_size = _expect_positive_int(
            image["size"], label=f"pairs[{index}].image.size"
        )
        expected_xml_size = _expect_positive_int(xml["size"], label=f"pairs[{index}].xml.size")
        expected_image_sha256 = _expect_str(image["sha256"], label=f"pairs[{index}].image.sha256")
        expected_xml_sha256 = _expect_str(xml["sha256"], label=f"pairs[{index}].xml.sha256")
        if (
            image_size != expected_image_size
            or image_sha256 != expected_image_sha256
            or xml_size != expected_xml_size
            or xml_sha256 != expected_xml_sha256
            or _SHA256_RE.fullmatch(expected_image_sha256) is None
            or _SHA256_RE.fullmatch(expected_xml_sha256) is None
        ):
            raise Data01ValidationError("Historical Newspapers pairing manifest file hash drifted")
        image_name, derived_truth_sha256 = _validate_page_xml(
            xml_target.read_bytes(),
            member_name=xml_path,
        )
        if image_name != PurePosixPath(image_path).name or derived_truth_sha256 != truth_sha256:
            raise Data01ValidationError(
                "Historical Newspapers pairing manifest truth binding drifted"
            )


def _validate_promoted_material_against_verified_archives(
    binding: HistoricalNewspapersSourceBinding,
    *,
    destination: Path,
    registered: set[str],
) -> None:
    with _open_verified_historical_newspapers_archives(
        binding,
        quarantine=Path(binding.runtime.quarantine_path),
    ) as verified:
        images = verified.archive("page_images")
        xmls = verified.archive("page_xml")
        pairs = _inspect_historical_newspapers_pairs_from_verified_archives(
            binding,
            images=images,
            xmls=xmls,
        )
        expected_paths = {
            "acquisition_manifest.json",
            "exclusion_manifest.json",
            "pairing_manifest.json",
            "source_receipt.json",
        }
        for pair in pairs:
            image_path = f"images/{PurePosixPath(pair.image_member).name}"
            xml_path = f"page_xml/{PurePosixPath(pair.xml_member).name}"
            expected_paths.update({image_path, xml_path})
            archive_image = _hash_zip_member(images, member_name=pair.image_member)
            archive_xml = _hash_zip_member(xmls, member_name=pair.xml_member)
            promoted_image = _hash_promoted_regular_file(
                destination / image_path,
                root=destination,
            )
            promoted_xml = _hash_promoted_regular_file(
                destination / xml_path,
                root=destination,
            )
            if promoted_image != archive_image or promoted_xml != archive_xml:
                raise Data01ValidationError(
                    "Historical Newspapers promoted material differs from verified archives"
                )
        if registered != expected_paths:
            raise Data01ValidationError(
                "Historical Newspapers promoted artifact inventory drifted from verified archives"
            )


def verify_historical_newspapers_promoted_dataset_v1(
    binding: HistoricalNewspapersSourceBinding,
    *,
    destination: Path,
) -> dict[str, object]:
    resolved = _assert_bound_external_path(
        destination,
        bound_path=Path(binding.runtime.promoted_path),
        label="Historical Newspapers promoted path",
    )
    if _is_link_like(resolved) or not resolved.is_dir():
        raise Data01ValidationError(
            "Historical Newspapers promoted destination must be a regular directory"
        )
    actual_with_manifest = _scan_promoted_regular_files(resolved)
    actual = actual_with_manifest - {"file_manifest.json"}
    manifest_path = resolved / "file_manifest.json"
    if _is_link_like(manifest_path) or not manifest_path.is_file():
        raise Data01ValidationError("Historical Newspapers promoted file manifest is missing")
    try:
        manifest_bytes = manifest_path.read_bytes()
        manifest = _expect_mapping(
            json.loads(
                manifest_bytes,
                object_pairs_hook=_reject_duplicate_object_pairs,
            ),
            label="Historical Newspapers file manifest",
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError(
            "Historical Newspapers promoted file manifest is invalid"
        ) from exc
    _expect_exact_keys(
        manifest,
        expected=frozenset({"dataset_id", "files", "schema_version", "self_exclusion"}),
        label="Historical Newspapers file manifest",
    )
    if (
        manifest["schema_version"] != HISTORICAL_NEWSPAPERS_GT_FILE_MANIFEST_SCHEMA_VERSION
        or manifest["dataset_id"] != binding.dataset.dataset_id
        or manifest["self_exclusion"] != "file_manifest.json"
        or manifest_bytes != _canonical_json_bytes(manifest)
    ):
        raise Data01ValidationError("Historical Newspapers promoted file manifest identity drifted")
    raw_files = manifest["files"]
    if not isinstance(raw_files, list) or not raw_files:
        raise Data01ValidationError("Historical Newspapers promoted file manifest has no files")
    registered: set[str] = set()
    for index, raw_entry in enumerate(cast("list[object]", raw_files)):
        entry = _expect_mapping(raw_entry, label=f"files[{index}]")
        _expect_exact_keys(
            entry,
            expected=frozenset({"path", "sha256", "size"}),
            label=f"files[{index}]",
        )
        relative_value = _expect_str(entry["path"], label=f"files[{index}].path")
        relative = PurePosixPath(relative_value)
        if (
            relative.is_absolute()
            or not relative.parts
            or any(part in {"", ".", ".."} for part in relative.parts)
            or relative_value in registered
        ):
            raise Data01ValidationError("Historical Newspapers file manifest contains unsafe paths")
        registered.add(relative_value)
        target = resolved.joinpath(*relative.parts)
        size, sha256 = _hash_promoted_regular_file(target, root=resolved)
        expected_size = _expect_positive_int(entry["size"], label=f"files[{index}].size")
        expected_sha256 = _expect_str(entry["sha256"], label=f"files[{index}].sha256")
        if (
            size != expected_size
            or sha256 != expected_sha256
            or _SHA256_RE.fullmatch(expected_sha256) is None
        ):
            raise Data01ValidationError("Historical Newspapers promoted file hash drifted")
    if actual != registered:
        raise Data01ValidationError(
            "Historical Newspapers promoted output contains unregistered files"
        )
    _validate_promoted_material_against_verified_archives(
        binding,
        destination=resolved,
        registered=registered,
    )
    expected_controls = {
        "acquisition_manifest.json": _acquisition_manifest_payload(
            binding, page_count=binding.expected_page_count
        ),
        "exclusion_manifest.json": _exclusion_manifest_payload(binding),
        "source_receipt.json": _source_receipt_payload(binding),
    }
    for file_name, expected in expected_controls.items():
        observed = _load_control_payload(
            resolved / file_name,
            label=f"Historical Newspapers {file_name}",
        )
        if observed != expected:
            raise Data01ValidationError(
                f"Historical Newspapers {file_name} drifted from source binding"
            )
    pairing = _load_control_payload(
        resolved / "pairing_manifest.json",
        label="Historical Newspapers pairing manifest",
    )
    _validate_promoted_pairing_manifest(
        pairing,
        binding=binding,
        destination=resolved,
    )
    return {
        "dataset_id": binding.dataset.dataset_id,
        "file_count": len(registered),
        "page_count": binding.expected_page_count,
        "unregistered_paths": [],
        "verified": True,
    }


def acquire_historical_newspapers_gt_v1(
    binding: HistoricalNewspapersSourceBinding,
    *,
    quarantine: Path,
    destination: Path,
) -> HistoricalNewspapersAcquisitionResult:
    quarantine_resolved = _assert_bound_external_path(
        quarantine,
        bound_path=Path(binding.runtime.quarantine_path),
        label="Historical Newspapers quarantine path",
    )
    destination_resolved = _assert_bound_external_path(
        destination,
        bound_path=Path(binding.runtime.promoted_path),
        label="Historical Newspapers promoted path",
    )
    if destination_resolved.exists() or _is_link_like(destination_resolved):
        raise Data01ValidationError("Historical Newspapers promoted destination already exists")
    destination_parent = destination_resolved.parent
    destination_parent.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(
        destination_parent,
        stop_at=Path(destination_resolved.anchor),
        label="Historical Newspapers promoted parent",
    )
    staging = Path(
        tempfile.mkdtemp(
            prefix=".historical-newspapers-gt-",
            dir=destination_parent,
        )
    )
    pairs: tuple[HistoricalNewspapersPagePair, ...] = ()
    try:
        images_dir = staging / "images"
        xml_dir = staging / "page_xml"
        images_dir.mkdir()
        xml_dir.mkdir()
        pair_entries: list[dict[str, object]] = []
        with _open_verified_historical_newspapers_archives(
            binding,
            quarantine=quarantine_resolved,
        ) as verified:
            images = verified.archive("page_images")
            xmls = verified.archive("page_xml")
            pairs = _inspect_historical_newspapers_pairs_from_verified_archives(
                binding,
                images=images,
                xmls=xmls,
            )
            for pair in pairs:
                image_target = images_dir / PurePosixPath(pair.image_member).name
                xml_target = xml_dir / PurePosixPath(pair.xml_member).name
                image_size, image_sha256 = _copy_zip_member(
                    images,
                    member_name=pair.image_member,
                    target=image_target,
                )
                xml_size, xml_sha256 = _copy_zip_member(
                    xmls,
                    member_name=pair.xml_member,
                    target=xml_target,
                )
                image_name, truth_sha256 = _validate_page_xml(
                    xml_target.read_bytes(), member_name=pair.xml_member
                )
                if image_name != image_target.name or truth_sha256 != pair.truth_sha256:
                    raise Data01ValidationError(
                        "Historical Newspapers PAGE XML changed during promotion"
                    )
                pair_entries.append(
                    {
                        "image": {
                            "path": image_target.relative_to(staging).as_posix(),
                            "sha256": image_sha256,
                            "size": image_size,
                        },
                        "pair_id": pair.pair_id,
                        "truth_sha256": pair.truth_sha256,
                        "xml": {
                            "path": xml_target.relative_to(staging).as_posix(),
                            "sha256": xml_sha256,
                            "size": xml_size,
                        },
                    }
                )
        _write_json(
            staging / "source_receipt.json",
            _source_receipt_payload(binding),
        )
        _write_json(
            staging / "pairing_manifest.json",
            {
                "dataset_id": binding.dataset.dataset_id,
                "page_count": len(pair_entries),
                "pairs": pair_entries,
                "schema_version": (HISTORICAL_NEWSPAPERS_GT_PAIRING_MANIFEST_SCHEMA_VERSION),
            },
        )
        _write_json(
            staging / "exclusion_manifest.json",
            _exclusion_manifest_payload(binding),
        )
        _write_json(
            staging / "acquisition_manifest.json",
            _acquisition_manifest_payload(binding, page_count=len(pair_entries)),
        )
        registered = sorted(
            (
                path
                for path in staging.rglob("*")
                if path.is_file() and path.name != "file_manifest.json"
            ),
            key=lambda item: item.relative_to(staging).as_posix(),
        )
        _write_json(
            staging / "file_manifest.json",
            {
                "dataset_id": binding.dataset.dataset_id,
                "files": [_manifest_entry(path, root=staging) for path in registered],
                "schema_version": (HISTORICAL_NEWSPAPERS_GT_FILE_MANIFEST_SCHEMA_VERSION),
                "self_exclusion": "file_manifest.json",
            },
        )
        staging.replace(destination_resolved)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    verify_historical_newspapers_promoted_dataset_v1(binding, destination=destination_resolved)
    return HistoricalNewspapersAcquisitionResult(
        destination=destination_resolved,
        page_count=len(pairs),
        file_manifest_path=destination_resolved / "file_manifest.json",
        pairing_manifest_path=destination_resolved / "pairing_manifest.json",
    )


def download_historical_newspapers_archives_v1(
    binding: HistoricalNewspapersSourceBinding,
    *,
    quarantine: Path,
    timeout_seconds: float = 300.0,
) -> dict[str, object]:
    quarantine_resolved = _assert_bound_external_path(
        quarantine,
        bound_path=Path(binding.runtime.quarantine_path),
        label="Historical Newspapers quarantine path",
    )
    quarantine_resolved.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(
        quarantine_resolved,
        stop_at=Path(quarantine_resolved.anchor),
        label="Historical Newspapers quarantine",
    )
    for archive in sorted(binding.archives, key=lambda item: item.archive_kind):
        target = quarantine_resolved / archive.file_name
        if target.exists():
            md5, sha256 = _hash_file_md5_sha256(target, expected_size=archive.expected_size_bytes)
            if md5 != archive.expected_md5 or sha256 != archive.expected_sha256:
                raise Data01ValidationError(
                    f"Historical Newspapers existing archive drifted: {archive.file_name}"
                )
            continue
        temporary = target.with_name(f".{target.name}.part")
        if temporary.exists() or _is_link_like(temporary):
            raise Data01ValidationError("Historical Newspapers partial download already exists")
        request = urllib.request.Request(
            archive.url,
            headers={"User-Agent": "Zephyr-Kernel-P-Phase6/1"},
            method="GET",
        )
        try:
            with (
                urllib.request.urlopen(request, timeout=timeout_seconds) as response,
                temporary.open("xb") as output,
            ):
                typed_response = cast("urllib.response.addinfourl", response)
                final = urllib.parse.urlsplit(typed_response.geturl())
                if final.scheme != "https" or final.hostname != "zenodo.org":
                    raise Data01ValidationError(
                        "Historical Newspapers download redirected off Zenodo"
                    )
                size = 0
                while chunk := typed_response.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > archive.expected_size_bytes:
                        raise Data01ValidationError(
                            "Historical Newspapers download exceeded expected size"
                        )
                    output.write(chunk)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        md5, sha256 = _hash_file_md5_sha256(temporary, expected_size=archive.expected_size_bytes)
        if md5 != archive.expected_md5 or sha256 != archive.expected_sha256:
            temporary.unlink(missing_ok=True)
            raise Data01ValidationError(
                f"Historical Newspapers downloaded archive hash drifted: {archive.file_name}"
            )
        temporary.replace(target)
    return verify_historical_newspapers_archives_v1(binding, quarantine=quarantine_resolved)

from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import re
import shutil
import stat
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import MappingProxyType
from typing import BinaryIO, Final, NoReturn, cast

DATA01_GATE_ID: Final[str] = "Kernel-P-Phase6-DATA01"
DATA01_REGISTRY_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_data01_registry_v1"
DATA01_FILE_MANIFEST_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_data01_files_v1"
DATA01_ACQUISITION_MANIFEST_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_data01_acquisition_v3"
DATA01_ACQUIRED_VERIFICATION_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_data01_acquired_verification_v2"
)
DATA01_DEFAULT_REGISTRY_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5] / "benchmarks" / "registry" / "kernel_p_phase6_data01.json"
)
OMNIDOCBENCH_TERMS_DECISION_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_omnidocbench_terms_decision_v1"
)
OMNIDOCBENCH_TERMS_GATE_ID: Final[str] = "Kernel-P-Phase6-DATA01-OMNIDOCBENCH-TERMS01"
OMNIDOCBENCH_TERMS_DECISION_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_omnidocbench_terms.json"
)
OMNIDOCBENCH_ACQUISITION_GATE_ID: Final[str] = "Kernel-P-Phase6-DATA01-OMNIDOCBENCH-ACQUISITION01"
OMNIDOCBENCH_ACQUISITION_RECEIPT_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_omnidocbench_acquisition_receipt_v1"
)
OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_omnidocbench_acquisition_receipt.json"
)
OMNIDOCBENCH_REPOSITORY_ID: Final[str] = "opendatalab/OmniDocBench"
OMNIDOCBENCH_REVISION: Final[str] = "aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec"
OMNIDOCBENCH_TERMS_SOURCE_URL: Final[str] = (
    "https://huggingface.co/datasets/opendatalab/OmniDocBench/resolve/"
    f"{OMNIDOCBENCH_REVISION}/README.md"
)
OMNIDOCBENCH_TERMS_SOURCE_SHA256: Final[str] = (
    "9ac999a6615ae74009c997c4ddc8a72c52423c2b0384235b4126bdc213576e81"
)
OMNIDOCBENCH_METADATA_API_URL: Final[str] = (
    "https://huggingface.co/api/datasets/opendatalab/OmniDocBench/revision/" + OMNIDOCBENCH_REVISION
)
OMNIDOCBENCH_METADATA_CARD_DATA_STATUS: Final[str] = "absent_at_pinned_revision"
OMNIDOCBENCH_EFFECTIVE_LICENSE_ID: Final[str] = "LicenseRef-OmniDocBench-Research-Only-2026"
OMNIDOCBENCH_REQUIRED_NOTICE_FRAGMENTS: Final[tuple[str, ...]] = (
    "research purposes only",
    "not for commercial use",
)
OMNIDOCBENCH_TERMS_NONCLAIMS: Final[tuple[str, ...]] = (
    "operator_terms_acknowledgement_not_recorded",
    "dataset_acquisition_not_claimed",
    "public_redistribution_not_claimed",
    "commercial_use_not_claimed",
    "benchmark_quality_authority_not_claimed",
    "Phase6_complete_not_claimed",
    "production_readiness_not_claimed",
)
DATA01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
DATA01_EXTERNAL_RUNTIME_ROOT: Final[str] = r"E:\Zephyr_Runtime\benchmarks"
DATA01_RUNTIME_ROOT_ENV: Final[str] = "ZEPHYR_BENCHMARK_ROOT"
DOCLAYNET_SELECTOR_ADAPTER_VERSION: Final[str] = "data01-doclaynet-selector-v1"
DOCLAYNET_CORE_ARCHIVE_URL_V1: Final[str] = (
    "https://codait-cos-dax.s3.us.cloud-object-storage.appdomain.cloud/"
    "dax-doclaynet/1.0.0/DocLayNet_core.zip"
)
DOCLAYNET_CORE_ARCHIVE_NAME_V1: Final[str] = "DocLayNet_core.zip"
DOCLAYNET_CORE_ARCHIVE_SIZE_V1: Final[int] = 30_012_083_650
DOCLAYNET_CORE_SOURCE_ETAG_V1: Final[str] = "52242220284e12538949c5b06eb2777c-448"
DOCLAYNET_RELEASE_V1: Final[str] = "1.0.0"
DOCLAYNET_SOURCE_URL_V1: Final[str] = (
    "https://github.com/DS4SD/DocLayNet/tree/66947398f04d050fed84e89e5509828f2ee17ecf"
)

_REQUIRED_DATASET_IDS: Final[frozenset[str]] = frozenset(
    {"omnidocbench", "doclaynet", "pubtables1m", "cord-v2"}
)
_READY_STATUSES: Final[frozenset[str]] = frozenset(
    {"preflight_ready", "restricted_manual_ack_required"}
)
_ACQUISITION_STATUSES: Final[frozenset[str]] = frozenset(
    {
        "preflight_ready",
        "restricted_manual_ack_required",
        "blocked_missing_upstream_checksum",
    }
)
_LICENSE_DECISIONS: Final[frozenset[str]] = frozenset(
    {"allowed", "restricted_internal_research", "blocked"}
)
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")
_FLOATING_REVISIONS: Final[frozenset[str]] = frozenset(
    {
        "dev",
        "develop",
        "development",
        "main",
        "master",
        "head",
        "latest",
        "release",
        "stable",
        "trunk",
    }
)
_HUGGINGFACE_COMMIT_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
_SECRET_QUERY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "access_token",
        "api_key",
        "authorization",
        "cookie",
        "credential",
        "password",
        "private_key",
        "secret",
        "session",
        "signature",
        "token",
        "x-amz-credential",
        "x-amz-signature",
        "x-goog-signature",
    }
)
_WINDOWS_INVALID_PATH_CHARS: Final[frozenset[str]] = frozenset('<>:"\\|?*')
_WINDOWS_RESERVED_NAMES: Final[frozenset[str]] = frozenset(
    {
        "aux",
        "clock$",
        "con",
        "conin$",
        "conout$",
        "nul",
        "prn",
        *(f"com{index}" for index in range(1, 10)),
        *(f"lpt{index}" for index in range(1, 10)),
        "com\u00b9",
        "com\u00b2",
        "com\u00b3",
        "lpt\u00b9",
        "lpt\u00b2",
        "lpt\u00b3",
    }
)
_MAX_REGISTRY_BYTES: Final[int] = 2 * 1024 * 1024
_MAX_REMOTE_METADATA_BYTES: Final[int] = 32 * 1024 * 1024
_COPY_CHUNK_BYTES: Final[int] = 1024 * 1024
_DOWNLOAD_MAX_ATTEMPTS: Final[int] = 4
_DOWNLOAD_RETRY_DELAYS_SECONDS: Final[tuple[float, ...]] = (1.0, 2.0, 4.0)
_MIN_ACQUISITION_FREE_HEADROOM_BYTES: Final[int] = 64 * 1024 * 1024
_MAX_ACQUISITION_FREE_HEADROOM_BYTES: Final[int] = 1024 * 1024 * 1024
_ACQUISITION_CONTROL_FILES: Final[frozenset[str]] = frozenset(
    {"acquisition_manifest.json", "file_manifest.json"}
)
_RESUMABLE_HUGGINGFACE_DATASET_IDS: Final[frozenset[str]] = frozenset({"pubtables1m"})
_REQUIRED_NONCLAIMS: Final[tuple[str, ...]] = (
    "dataset_acquisition_complete_not_claimed",
    "benchmark_quality_authority_not_claimed",
    "model_quality_not_claimed",
    "release_thresholds_not_defined",
    "production_readiness_not_claimed",
    "Phase6_complete_not_claimed",
)


class Data01ValidationError(ValueError):
    """Raised when DATA01 registry, acquisition, or archive facts are invalid."""


class _RetryableDownloadError(Exception):
    """Internal signal for a bounded transient DATA01 download retry."""


class _InvalidDownloadedFileError(Data01ValidationError):
    """Internal signal for a partial or complete file that must not be resumed."""


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


@dataclass(frozen=True, slots=True)
class ArchiveLimits:
    max_member_count: int
    max_member_bytes: int
    max_total_uncompressed_bytes: int
    max_compression_ratio: float


@dataclass(frozen=True, slots=True)
class RemoteFile:
    path: str
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class ManifestSource:
    kind: str
    api_url: str | None
    download_base_url: str | None
    include_patterns: tuple[str, ...]
    exclude_patterns: tuple[str, ...]
    archive_url: str | None
    archive_name: str | None
    archive_sha256: str | None
    source_etag: str | None
    archive_limits: ArchiveLimits | None


@dataclass(frozen=True, slots=True)
class DatasetEntry:
    dataset_id: str
    dataset_family: str
    source_url: str
    repository_id: str
    revision_or_release: str
    retrieved_at: str | None
    license_id: str
    license_source: str
    redistribution_allowed: bool
    commercial_use_allowed: bool
    splits: tuple[str, ...]
    selection_filter: tuple[str, ...]
    expected_file_count: int | None
    expected_size_bytes: int | None
    file_manifest_sha256: str | None
    adapter_version: str
    ground_truth_format: tuple[str, ...]
    pii_or_sensitive_data_policy: str
    known_contamination: tuple[str, ...]
    intended_metrics: tuple[str, ...]
    prohibited_uses: tuple[str, ...]
    acquisition_status: str
    preflight_blockers: tuple[str, ...]
    external_relative_path: str
    license_decision: str
    license_notice: str
    adapter_truth_policy: str
    public_artifact_allowed: bool
    manifest_source: ManifestSource


@dataclass(frozen=True, slots=True)
class DatasetRegistry:
    schema_version: str
    gate_id: str
    metadata_observed_at: str
    external_runtime_root: str
    network_download_policy: str
    repository_large_dataset_write_allowed: bool
    datasets: tuple[DatasetEntry, ...]
    nonclaims: tuple[str, ...]

    def by_id(self, dataset_id: str) -> DatasetEntry:
        for dataset in self.datasets:
            if dataset.dataset_id == dataset_id:
                return dataset
        raise Data01ValidationError(f"unknown DATA01 dataset_id: {dataset_id}")


@dataclass(frozen=True, slots=True)
class _ResumableStagingFacts:
    staged_data_bytes: int
    largest_partial_bytes: int


@dataclass(frozen=True, slots=True)
class OmniDocBenchTermsDecision:
    schema_version: str
    gate_id: str
    dataset_id: str
    repository_id: str
    revision: str
    terms_source_url: str
    terms_source_sha256: str
    metadata_api_url: str
    metadata_api_card_data_status: str
    machine_readable_license_id: str | None
    effective_license_id: str
    decision: str
    commercial_use_allowed: bool
    redistribution_allowed: bool
    public_source_artifacts_allowed: bool
    internal_research_use_allowed: bool
    operator_acknowledgement_required: bool
    required_notice_fragments: tuple[str, ...]
    nonclaims: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ArchiveInspection:
    archive_kind: str
    member_count: int
    file_count: int
    total_uncompressed_bytes: int
    paths: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _DatasetLegalPolicy:
    repository_id: str
    license_id: str
    license_source: str
    license_decision: str
    license_notice: str
    redistribution_allowed: bool
    commercial_use_allowed: bool
    public_artifact_allowed: bool
    pii_or_sensitive_data_policy: str
    prohibited_uses: tuple[str, ...]
    required_acquisition_status: str | None = None


def _new_archive_entries() -> dict[str, bool]:
    return {}


def _new_archive_ancestor_paths() -> set[str]:
    return set()


_DATASET_LEGAL_POLICIES: Final[Mapping[str, _DatasetLegalPolicy]] = MappingProxyType(
    {
        "omnidocbench": _DatasetLegalPolicy(
            repository_id=OMNIDOCBENCH_REPOSITORY_ID,
            license_id=OMNIDOCBENCH_EFFECTIVE_LICENSE_ID,
            license_source=(
                "https://huggingface.co/datasets/opendatalab/OmniDocBench/blob/"
                "aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec/README.md"
            ),
            license_decision="restricted_internal_research",
            license_notice=(
                "The pinned upstream notice limits the dataset to research and forbids commercial "
                "use; acquisition requires an explicit research-only acknowledgement and outputs "
                "must remain non-public."
            ),
            redistribution_allowed=False,
            commercial_use_allowed=False,
            public_artifact_allowed=False,
            pii_or_sensitive_data_policy=(
                "internal research storage only; do not republish pages or annotations; aggregate "
                "non-text metrics only"
            ),
            prohibited_uses=(
                "commercial use",
                "public corpus redistribution",
                "public CI artifacts containing source pages or annotations",
                "release-authority use without a separate legal decision",
            ),
            required_acquisition_status="restricted_manual_ack_required",
        ),
        "doclaynet": _DatasetLegalPolicy(
            repository_id="docling-project/DocLayNet",
            license_id="CDLA-Permissive-1.0",
            license_source=(
                "https://github.com/DS4SD/DocLayNet/blob/"
                "66947398f04d050fed84e89e5509828f2ee17ecf/LICENSE"
            ),
            license_decision="allowed",
            license_notice=(
                "The official repository identifies DocLayNet as CDLA-Permissive-1.0; DATA01 "
                "selects validation/test only. The official 1.0.0 archive does not publish a "
                "SHA256 in the reviewed first-party sources. DATA01 pins a locally reproduced "
                "SHA256 only after exact size and the pre-existing 448-part source ETag topology "
                "match; this is source-bound acquisition evidence, not an independently published "
                "checksum."
            ),
            redistribution_allowed=True,
            commercial_use_allowed=True,
            public_artifact_allowed=False,
            pii_or_sensitive_data_policy=(
                "external runtime plane only; preserve official split; publish aggregate metrics, "
                "never source pages"
            ),
            prohibited_uses=(
                "training on validation or test pages",
                "public CI artifacts containing source pages",
                "quality claims before benchmark authority thresholds",
                "trust-on-first-use download presented as independently verified",
            ),
        ),
        "pubtables1m": _DatasetLegalPolicy(
            repository_id="bsmock/pubtables-1m",
            license_id="CDLA-Permissive-2.0",
            license_source=(
                "https://huggingface.co/datasets/bsmock/pubtables-1m/blob/"
                "35b1c097807e0b07ec5313879b85956b7b3890db/README.md"
            ),
            license_decision="allowed",
            license_notice=(
                "The pinned Hugging Face dataset card declares CDLA-Permissive-2.0; "
                "DATA01 excludes every train archive and selects only detection/structure "
                "validation and test annotations/images."
            ),
            redistribution_allowed=True,
            commercial_use_allowed=True,
            public_artifact_allowed=False,
            pii_or_sensitive_data_policy=(
                "external runtime plane only; fixed evaluation splits; aggregate reports must not "
                "embed source images or annotation text"
            ),
            prohibited_uses=(
                "train split acquisition in DATA01",
                "public CI artifacts containing source images or annotations",
                "table or layout quality claims before benchmark authority thresholds",
            ),
        ),
        "cord-v2": _DatasetLegalPolicy(
            repository_id="naver-clova-ix/cord-v2",
            license_id="CC-BY-4.0",
            license_source=(
                "https://huggingface.co/datasets/naver-clova-ix/cord-v2/blob/"
                "7f0115a4b758a71d6473b8d085751692da2fef98/README.md"
            ),
            license_decision="allowed",
            license_notice=(
                "CORD v2 is published under CC-BY-4.0. Attribution and source/revision references "
                "must remain attached to reports and derived metadata."
            ),
            redistribution_allowed=True,
            commercial_use_allowed=True,
            public_artifact_allowed=False,
            pii_or_sensitive_data_policy=(
                "external runtime plane only; treat receipt images and text as sensitive benchmark "
                "inputs; publish aggregate metrics only"
            ),
            prohibited_uses=(
                "public CI artifacts containing receipt images or text",
                "general receipt quality claims outside the pinned CORD v2 domain",
                "removal of required CC-BY attribution",
            ),
        ),
    }
)


@dataclass(slots=True)
class _ArchivePathIndex:
    entries: dict[str, bool] = field(default_factory=_new_archive_entries)
    ancestor_paths: set[str] = field(default_factory=_new_archive_ancestor_paths)

    def register(self, *, normalized: str, path_key: str, is_directory: bool) -> None:
        if path_key in self.entries:
            raise Data01ValidationError(f"archive has a duplicate path: {normalized}")
        parts = PurePosixPath(path_key).parts
        ancestors = tuple("/".join(parts[:index]) for index in range(1, len(parts)))
        for ancestor in ancestors:
            if ancestor in self.entries and not self.entries[ancestor]:
                raise Data01ValidationError(f"archive has a file/directory collision: {normalized}")
        if not is_directory and path_key in self.ancestor_paths:
            raise Data01ValidationError(f"archive has a file/directory collision: {normalized}")
        self.entries[path_key] = is_directory
        self.ancestor_paths.update(ancestors)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Data01ValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _assert_open_file_path_identity(
    path: Path,
    *,
    opened_stat: os.stat_result,
    label: str,
) -> None:
    try:
        path_stat = path.lstat()
    except OSError as exc:
        raise Data01ValidationError(f"{label} path identity cannot be inspected: {path}") from exc
    if (
        _is_link_like(path)
        or not stat.S_ISREG(path_stat.st_mode)
        or not os.path.samestat(path_stat, opened_stat)
    ):
        raise Data01ValidationError(f"{label} path identity drifted: {path}")
    _assert_single_link_file(opened_stat, label=label, path=path)
    _assert_single_link_file(path_stat, label=label, path=path)


def _assert_single_link_file(value: os.stat_result, *, label: str, path: Path) -> None:
    if value.st_nlink != 1:
        raise Data01ValidationError(f"{label} must not be a hardlink: {path}")


def _assert_single_link_regular_path(path: Path, *, label: str) -> os.stat_result:
    try:
        with path.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat.st_mode):
                raise Data01ValidationError(f"{label} must be a regular file: {path}")
            _assert_open_file_path_identity(
                path,
                opened_stat=opened_stat,
                label=label,
            )
            return opened_stat
    except Data01ValidationError:
        raise
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be inspected: {path}") from exc


def _stable_stat_facts(value: os.stat_result) -> tuple[int, int, int, int, int]:
    return (value.st_size, value.st_mtime_ns, value.st_ctime_ns, value.st_ino, value.st_nlink)


def _read_bounded_file_bytes(path: Path, *, label: str, max_bytes: int) -> bytes:
    if _is_link_like(path):
        raise Data01ValidationError(f"{label} must not be a symlink or junction: {path}")
    try:
        with path.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat.st_mode):
                raise Data01ValidationError(f"{label} must be a regular file: {path}")
            _assert_open_file_path_identity(path, opened_stat=opened_stat, label=label)
            if opened_stat.st_size > max_bytes:
                raise Data01ValidationError(f"{label} exceeds {max_bytes} bytes")
            raw = stream.read(max_bytes + 1)
            final_stat = os.fstat(stream.fileno())
            if _stable_stat_facts(final_stat) != _stable_stat_facts(opened_stat):
                raise Data01ValidationError(f"{label} changed while being read: {path}")
            _assert_open_file_path_identity(path, opened_stat=final_stat, label=label)
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be read: {path}") from exc
    if len(raw) > max_bytes:
        raise Data01ValidationError(f"{label} exceeds {max_bytes} bytes")
    return raw


def _decode_json_object(raw: bytes, *, label: str) -> dict[str, object]:
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError(f"{label} is not strict UTF-8 JSON") from exc
    return _expect_mapping(value, label=label)


def _load_json_object(path: Path, *, label: str, max_bytes: int) -> dict[str, object]:
    raw = _read_bounded_file_bytes(path, label=label, max_bytes=max_bytes)
    return _decode_json_object(raw, label=label)


def _expect_mapping(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise Data01ValidationError(f"{label} must be a JSON object")
    raw_mapping = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in raw_mapping):
        raise Data01ValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", raw_mapping)


def _expect_exact_keys(value: Mapping[str, object], *, expected: set[str], label: str) -> None:
    actual = set(value)
    if actual != expected:
        missing = sorted(expected - actual)
        unknown = sorted(actual - expected)
        raise Data01ValidationError(
            f"{label} keys mismatch; missing={missing!r}, unknown={unknown!r}"
        )


def _expect_str(value: object, *, label: str, nonempty: bool = True) -> str:
    if not isinstance(value, str) or (nonempty and not value.strip()):
        raise Data01ValidationError(f"{label} must be a non-empty string")
    return value


def _expect_optional_str(value: object, *, label: str) -> str | None:
    if value is None:
        return None
    return _expect_str(value, label=label)


def _expect_bool(value: object, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise Data01ValidationError(f"{label} must be a boolean")
    return value


def _expect_int(value: object, *, label: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise Data01ValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _expect_optional_int(value: object, *, label: str, minimum: int = 0) -> int | None:
    if value is None:
        return None
    return _expect_int(value, label=label, minimum=minimum)


def _expect_str_tuple(value: object, *, label: str, allow_empty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise Data01ValidationError(f"{label} must be an array")
    raw_values = cast("list[object]", value)
    values = tuple(_expect_str(item, label=f"{label}[]") for item in raw_values)
    if not allow_empty and not values:
        raise Data01ValidationError(f"{label} must not be empty")
    if len(set(values)) != len(values):
        raise Data01ValidationError(f"{label} must not contain duplicates")
    return values


def _validate_url(
    value: str, *, label: str, allow_query_keys: frozenset[str] = frozenset()
) -> None:
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise Data01ValidationError(f"{label} must be an unauthenticated HTTPS URL")
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    for key, _ in query:
        lowered = key.casefold()
        if lowered in _SECRET_QUERY_KEYS or lowered not in allow_query_keys:
            raise Data01ValidationError(f"{label} contains a forbidden query key: {key}")


def _validate_revision(value: str, *, label: str) -> None:
    normalized = value.strip().casefold()
    if (
        normalized in _FLOATING_REVISIONS
        or normalized.startswith(("refs/heads/", "refs/tags/"))
        or "/main" in normalized
        or normalized.endswith(("/head", "/latest"))
    ):
        raise Data01ValidationError(f"{label} must not use a floating revision")
    if any(character.isspace() for character in value):
        raise Data01ValidationError(f"{label} must not contain whitespace")


def _validate_dataset_legal_policy(dataset: DatasetEntry) -> None:
    try:
        policy = _DATASET_LEGAL_POLICIES[dataset.dataset_id]
    except KeyError as exc:
        raise Data01ValidationError(
            f"{dataset.dataset_id} has no immutable DATA01 legal policy"
        ) from exc
    actual = (
        dataset.repository_id,
        dataset.license_id,
        dataset.license_source,
        dataset.license_decision,
        dataset.license_notice,
        dataset.redistribution_allowed,
        dataset.commercial_use_allowed,
        dataset.public_artifact_allowed,
        dataset.pii_or_sensitive_data_policy,
        dataset.prohibited_uses,
    )
    expected = (
        policy.repository_id,
        policy.license_id,
        policy.license_source,
        policy.license_decision,
        policy.license_notice,
        policy.redistribution_allowed,
        policy.commercial_use_allowed,
        policy.public_artifact_allowed,
        policy.pii_or_sensitive_data_policy,
        policy.prohibited_uses,
    )
    if actual != expected:
        raise Data01ValidationError(
            f"{dataset.dataset_id} legal policy drifted from the DATA01 trust root"
        )
    if (
        policy.required_acquisition_status is not None
        and dataset.acquisition_status != policy.required_acquisition_status
    ):
        raise Data01ValidationError(
            f"{dataset.dataset_id} must remain {policy.required_acquisition_status}"
        )


def validate_doclaynet_source_binding_v1(dataset: DatasetEntry) -> None:
    source = dataset.manifest_source
    limits = source.archive_limits
    if dataset.dataset_id != "doclaynet":
        raise Data01ValidationError("DocLayNet source binding received the wrong dataset")
    if (
        dataset.source_url != DOCLAYNET_SOURCE_URL_V1
        or dataset.revision_or_release != DOCLAYNET_RELEASE_V1
        or dataset.expected_file_count != 1
        or dataset.expected_size_bytes != DOCLAYNET_CORE_ARCHIVE_SIZE_V1
        or dataset.external_relative_path != "doclaynet/1.0.0"
        or dataset.splits != ("validation", "test")
        or dataset.selection_filter
        != (
            "COCO/val.json",
            "COCO/test.json",
            "PNG files referenced by validation/test annotations",
        )
        or source.kind != "direct_archive"
        or source.archive_url != DOCLAYNET_CORE_ARCHIVE_URL_V1
        or source.archive_name != DOCLAYNET_CORE_ARCHIVE_NAME_V1
        or source.source_etag != DOCLAYNET_CORE_SOURCE_ETAG_V1
        or limits is None
        or limits.max_member_count != 250_000
        or limits.max_member_bytes != 1_073_741_824
        or limits.max_total_uncompressed_bytes != 85_899_345_920
        or limits.max_compression_ratio != 40.0
    ):
        raise Data01ValidationError("doclaynet source binding drifted")


def _validate_huggingface_source_binding(dataset: DatasetEntry) -> None:
    source = dataset.manifest_source
    if source.kind != "huggingface_revision":
        return
    revision = dataset.revision_or_release
    if _HUGGINGFACE_COMMIT_RE.fullmatch(revision) is None:
        raise Data01ValidationError(
            f"{dataset.dataset_id} Hugging Face revision must be a lowercase 40-character commit"
        )
    expected_source_url = f"https://huggingface.co/datasets/{dataset.repository_id}/tree/{revision}"
    expected_api_url = (
        f"https://huggingface.co/api/datasets/{dataset.repository_id}/revision/{revision}"
    )
    expected_download_base_url = (
        f"https://huggingface.co/datasets/{dataset.repository_id}/resolve/{revision}"
    )
    if (
        dataset.source_url != expected_source_url
        or source.api_url != expected_api_url
        or source.download_base_url != expected_download_base_url
    ):
        raise Data01ValidationError(
            f"{dataset.dataset_id} Hugging Face source URLs are not bound to its repository/commit"
        )


def _validate_sha256(value: object, *, label: str, required: bool) -> None:
    if value is None:
        if required:
            raise Data01ValidationError(f"{label} is required")
        return
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise Data01ValidationError(f"{label} must be lowercase SHA256")


def _load_omnidocbench_terms_decision_with_bytes_v1(
    path: Path = OMNIDOCBENCH_TERMS_DECISION_PATH,
) -> tuple[OmniDocBenchTermsDecision, bytes]:
    raw = _read_bounded_file_bytes(
        path,
        label="OmniDocBench terms decision",
        max_bytes=_MAX_REGISTRY_BYTES,
    )
    payload = _decode_json_object(raw, label="OmniDocBench terms decision")
    _expect_exact_keys(
        payload,
        expected={
            "schema_version",
            "gate_id",
            "dataset_id",
            "repository_id",
            "revision",
            "terms_source_url",
            "terms_source_sha256",
            "metadata_api_url",
            "metadata_api_card_data_status",
            "machine_readable_license_id",
            "effective_license_id",
            "decision",
            "commercial_use_allowed",
            "redistribution_allowed",
            "public_source_artifacts_allowed",
            "internal_research_use_allowed",
            "operator_acknowledgement_required",
            "required_notice_fragments",
            "nonclaims",
        },
        label="OmniDocBench terms decision",
    )
    decision = OmniDocBenchTermsDecision(
        schema_version=_expect_str(payload["schema_version"], label="terms.schema_version"),
        gate_id=_expect_str(payload["gate_id"], label="terms.gate_id"),
        dataset_id=_expect_str(payload["dataset_id"], label="terms.dataset_id"),
        repository_id=_expect_str(payload["repository_id"], label="terms.repository_id"),
        revision=_expect_str(payload["revision"], label="terms.revision"),
        terms_source_url=_expect_str(payload["terms_source_url"], label="terms.terms_source_url"),
        terms_source_sha256=_expect_str(
            payload["terms_source_sha256"], label="terms.terms_source_sha256"
        ),
        metadata_api_url=_expect_str(payload["metadata_api_url"], label="terms.metadata_api_url"),
        metadata_api_card_data_status=_expect_str(
            payload["metadata_api_card_data_status"],
            label="terms.metadata_api_card_data_status",
        ),
        machine_readable_license_id=_expect_optional_str(
            payload["machine_readable_license_id"],
            label="terms.machine_readable_license_id",
        ),
        effective_license_id=_expect_str(
            payload["effective_license_id"], label="terms.effective_license_id"
        ),
        decision=_expect_str(payload["decision"], label="terms.decision"),
        commercial_use_allowed=_expect_bool(
            payload["commercial_use_allowed"], label="terms.commercial_use_allowed"
        ),
        redistribution_allowed=_expect_bool(
            payload["redistribution_allowed"], label="terms.redistribution_allowed"
        ),
        public_source_artifacts_allowed=_expect_bool(
            payload["public_source_artifacts_allowed"],
            label="terms.public_source_artifacts_allowed",
        ),
        internal_research_use_allowed=_expect_bool(
            payload["internal_research_use_allowed"],
            label="terms.internal_research_use_allowed",
        ),
        operator_acknowledgement_required=_expect_bool(
            payload["operator_acknowledgement_required"],
            label="terms.operator_acknowledgement_required",
        ),
        required_notice_fragments=_expect_str_tuple(
            payload["required_notice_fragments"],
            label="terms.required_notice_fragments",
        ),
        nonclaims=_expect_str_tuple(payload["nonclaims"], label="terms.nonclaims"),
    )
    _validate_revision(decision.revision, label="terms.revision")
    _validate_url(decision.terms_source_url, label="terms.terms_source_url")
    _validate_url(decision.metadata_api_url, label="terms.metadata_api_url")
    _validate_sha256(
        decision.terms_source_sha256,
        label="terms.terms_source_sha256",
        required=True,
    )
    actual = (
        decision.schema_version,
        decision.gate_id,
        decision.dataset_id,
        decision.repository_id,
        decision.revision,
        decision.terms_source_url,
        decision.terms_source_sha256,
        decision.metadata_api_url,
        decision.metadata_api_card_data_status,
        decision.machine_readable_license_id,
        decision.effective_license_id,
        decision.decision,
        decision.commercial_use_allowed,
        decision.redistribution_allowed,
        decision.public_source_artifacts_allowed,
        decision.internal_research_use_allowed,
        decision.operator_acknowledgement_required,
        decision.required_notice_fragments,
        decision.nonclaims,
    )
    expected = (
        OMNIDOCBENCH_TERMS_DECISION_SCHEMA_VERSION,
        OMNIDOCBENCH_TERMS_GATE_ID,
        "omnidocbench",
        OMNIDOCBENCH_REPOSITORY_ID,
        OMNIDOCBENCH_REVISION,
        OMNIDOCBENCH_TERMS_SOURCE_URL,
        OMNIDOCBENCH_TERMS_SOURCE_SHA256,
        OMNIDOCBENCH_METADATA_API_URL,
        OMNIDOCBENCH_METADATA_CARD_DATA_STATUS,
        None,
        OMNIDOCBENCH_EFFECTIVE_LICENSE_ID,
        "restricted_internal_research",
        False,
        False,
        False,
        True,
        True,
        OMNIDOCBENCH_REQUIRED_NOTICE_FRAGMENTS,
        OMNIDOCBENCH_TERMS_NONCLAIMS,
    )
    if actual != expected:
        raise Data01ValidationError("OmniDocBench terms decision drifted from the trust root")
    return decision, raw


def load_omnidocbench_terms_decision_v1(
    path: Path = OMNIDOCBENCH_TERMS_DECISION_PATH,
) -> OmniDocBenchTermsDecision:
    decision, _ = _load_omnidocbench_terms_decision_with_bytes_v1(path)
    return decision


def omnidocbench_terms_decision_sha256_v1(
    path: Path = OMNIDOCBENCH_TERMS_DECISION_PATH,
) -> str:
    _, raw = _load_omnidocbench_terms_decision_with_bytes_v1(path)
    return hashlib.sha256(raw).hexdigest()


def validate_omnidocbench_terms_acknowledgement_v1(
    terms_decision_sha256: str,
    *,
    decision_path: Path = OMNIDOCBENCH_TERMS_DECISION_PATH,
) -> OmniDocBenchTermsDecision:
    _validate_sha256(
        terms_decision_sha256,
        label="OmniDocBench acknowledged terms decision SHA256",
        required=True,
    )
    decision, raw = _load_omnidocbench_terms_decision_with_bytes_v1(decision_path)
    expected_sha256 = hashlib.sha256(raw).hexdigest()
    if terms_decision_sha256 != expected_sha256:
        raise Data01ValidationError(
            "OmniDocBench acknowledgement does not match the current terms decision"
        )
    return decision


def build_omnidocbench_acquisition_receipt_payload_v1(
    dataset: DatasetEntry,
    files: Sequence[RemoteFile],
    *,
    retrieved_at: str,
    file_manifest_bytes: bytes,
    acquisition_manifest_bytes: bytes,
    restricted_terms_decision_sha256: str,
) -> dict[str, object]:
    if dataset.dataset_id != "omnidocbench":
        raise Data01ValidationError("OmniDocBench acquisition receipt has the wrong dataset")
    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    validate_declared_file_manifest(dataset, files)
    canonical_retrieved_at = _validate_iso_timestamp(
        retrieved_at,
        label="OmniDocBench acquisition receipt.retrieved_at",
    )
    return {
        "schema_version": OMNIDOCBENCH_ACQUISITION_RECEIPT_SCHEMA_VERSION,
        "gate_id": OMNIDOCBENCH_ACQUISITION_GATE_ID,
        "dataset_id": dataset.dataset_id,
        "revision_or_release": dataset.revision_or_release,
        "external_relative_path": dataset.external_relative_path,
        "retrieved_at": canonical_retrieved_at,
        "file_count": len(files),
        "size_bytes": sum(item.size for item in files),
        "file_manifest_sha256": remote_manifest_sha256(files),
        "file_manifest_control_sha256": hashlib.sha256(file_manifest_bytes).hexdigest(),
        "acquisition_manifest_sha256": hashlib.sha256(acquisition_manifest_bytes).hexdigest(),
        "restricted_terms_decision_sha256": restricted_terms_decision_sha256,
        "commercial_use_allowed": dataset.commercial_use_allowed,
        "redistribution_allowed": dataset.redistribution_allowed,
        "public_artifact_allowed": dataset.public_artifact_allowed,
        "quality_authority_claimed": False,
    }


def _load_omnidocbench_acquisition_receipt_v1(path: Path) -> tuple[dict[str, object], bytes]:
    raw = _read_bounded_file_bytes(
        path,
        label="OmniDocBench acquisition receipt",
        max_bytes=_MAX_REGISTRY_BYTES,
    )
    payload = _decode_json_object(raw, label="OmniDocBench acquisition receipt")
    _expect_exact_keys(
        payload,
        expected={
            "schema_version",
            "gate_id",
            "dataset_id",
            "revision_or_release",
            "external_relative_path",
            "retrieved_at",
            "file_count",
            "size_bytes",
            "file_manifest_sha256",
            "file_manifest_control_sha256",
            "acquisition_manifest_sha256",
            "restricted_terms_decision_sha256",
            "commercial_use_allowed",
            "redistribution_allowed",
            "public_artifact_allowed",
            "quality_authority_claimed",
        },
        label="OmniDocBench acquisition receipt",
    )
    validated: dict[str, object] = {
        "schema_version": _expect_str(
            payload["schema_version"],
            label="OmniDocBench acquisition receipt.schema_version",
        ),
        "gate_id": _expect_str(
            payload["gate_id"],
            label="OmniDocBench acquisition receipt.gate_id",
        ),
        "dataset_id": _expect_str(
            payload["dataset_id"],
            label="OmniDocBench acquisition receipt.dataset_id",
        ),
        "revision_or_release": _expect_str(
            payload["revision_or_release"],
            label="OmniDocBench acquisition receipt.revision_or_release",
        ),
        "external_relative_path": _expect_str(
            payload["external_relative_path"],
            label="OmniDocBench acquisition receipt.external_relative_path",
        ),
        "retrieved_at": _validate_iso_timestamp(
            payload["retrieved_at"],
            label="OmniDocBench acquisition receipt.retrieved_at",
        ),
        "file_count": _expect_int(
            payload["file_count"],
            label="OmniDocBench acquisition receipt.file_count",
            minimum=1,
        ),
        "size_bytes": _expect_int(
            payload["size_bytes"],
            label="OmniDocBench acquisition receipt.size_bytes",
            minimum=1,
        ),
        "file_manifest_sha256": _expect_str(
            payload["file_manifest_sha256"],
            label="OmniDocBench acquisition receipt.file_manifest_sha256",
        ),
        "file_manifest_control_sha256": _expect_str(
            payload["file_manifest_control_sha256"],
            label="OmniDocBench acquisition receipt.file_manifest_control_sha256",
        ),
        "acquisition_manifest_sha256": _expect_str(
            payload["acquisition_manifest_sha256"],
            label="OmniDocBench acquisition receipt.acquisition_manifest_sha256",
        ),
        "restricted_terms_decision_sha256": _expect_str(
            payload["restricted_terms_decision_sha256"],
            label="OmniDocBench acquisition receipt.restricted_terms_decision_sha256",
        ),
        "commercial_use_allowed": _expect_bool(
            payload["commercial_use_allowed"],
            label="OmniDocBench acquisition receipt.commercial_use_allowed",
        ),
        "redistribution_allowed": _expect_bool(
            payload["redistribution_allowed"],
            label="OmniDocBench acquisition receipt.redistribution_allowed",
        ),
        "public_artifact_allowed": _expect_bool(
            payload["public_artifact_allowed"],
            label="OmniDocBench acquisition receipt.public_artifact_allowed",
        ),
        "quality_authority_claimed": _expect_bool(
            payload["quality_authority_claimed"],
            label="OmniDocBench acquisition receipt.quality_authority_claimed",
        ),
    }
    for key in (
        "file_manifest_sha256",
        "file_manifest_control_sha256",
        "acquisition_manifest_sha256",
        "restricted_terms_decision_sha256",
    ):
        _validate_sha256(
            validated[key],
            label=f"OmniDocBench acquisition receipt.{key}",
            required=True,
        )
    if raw != _canonical_json_bytes(validated):
        raise Data01ValidationError(
            "OmniDocBench acquisition receipt must use canonical JSON bytes"
        )
    return validated, raw


def _parse_archive_limits(value: object, *, label: str) -> ArchiveLimits | None:
    if value is None:
        return None
    payload = _expect_mapping(value, label=label)
    _expect_exact_keys(
        payload,
        expected={
            "max_member_count",
            "max_member_bytes",
            "max_total_uncompressed_bytes",
            "max_compression_ratio",
        },
        label=label,
    )
    ratio = payload["max_compression_ratio"]
    if isinstance(ratio, bool) or not isinstance(ratio, int | float) or not 1 <= ratio <= 1000:
        raise Data01ValidationError(f"{label}.max_compression_ratio must be between 1 and 1000")
    return ArchiveLimits(
        max_member_count=_expect_int(
            payload["max_member_count"], label=f"{label}.max_member_count", minimum=1
        ),
        max_member_bytes=_expect_int(
            payload["max_member_bytes"], label=f"{label}.max_member_bytes", minimum=1
        ),
        max_total_uncompressed_bytes=_expect_int(
            payload["max_total_uncompressed_bytes"],
            label=f"{label}.max_total_uncompressed_bytes",
            minimum=1,
        ),
        max_compression_ratio=float(ratio),
    )


def _parse_manifest_source(value: object, *, label: str) -> ManifestSource:
    payload = _expect_mapping(value, label=label)
    _expect_exact_keys(
        payload,
        expected={
            "kind",
            "api_url",
            "download_base_url",
            "include_patterns",
            "exclude_patterns",
            "archive_url",
            "archive_name",
            "archive_sha256",
            "source_etag",
            "archive_limits",
        },
        label=label,
    )
    kind = _expect_str(payload["kind"], label=f"{label}.kind")
    if kind not in {"huggingface_revision", "direct_archive"}:
        raise Data01ValidationError(f"{label}.kind is unsupported: {kind}")
    api_url = _expect_optional_str(payload["api_url"], label=f"{label}.api_url")
    download_base_url = _expect_optional_str(
        payload["download_base_url"], label=f"{label}.download_base_url"
    )
    archive_url = _expect_optional_str(payload["archive_url"], label=f"{label}.archive_url")
    archive_name = _expect_optional_str(payload["archive_name"], label=f"{label}.archive_name")
    archive_sha256 = _expect_optional_str(
        payload["archive_sha256"], label=f"{label}.archive_sha256"
    )
    source_etag = _expect_optional_str(payload["source_etag"], label=f"{label}.source_etag")
    include_patterns = _expect_str_tuple(
        payload["include_patterns"], label=f"{label}.include_patterns", allow_empty=True
    )
    exclude_patterns = _expect_str_tuple(
        payload["exclude_patterns"], label=f"{label}.exclude_patterns", allow_empty=True
    )
    if kind == "huggingface_revision":
        if api_url is None or download_base_url is None or not include_patterns:
            raise Data01ValidationError(f"{label} lacks pinned Hugging Face source facts")
        if any(value is not None for value in (archive_url, archive_name, source_etag)):
            raise Data01ValidationError(f"{label} mixes Hugging Face and direct archive facts")
        _validate_url(api_url, label=f"{label}.api_url")
        _validate_url(download_base_url, label=f"{label}.download_base_url")
        _validate_sha256(archive_sha256, label=f"{label}.archive_sha256", required=False)
    else:
        if archive_url is None or archive_name is None:
            raise Data01ValidationError(f"{label} lacks direct archive facts")
        if (
            api_url is not None
            or download_base_url is not None
            or include_patterns
            or exclude_patterns
        ):
            raise Data01ValidationError(
                f"{label} mixes direct archive and manifest selection facts"
            )
        _validate_url(archive_url, label=f"{label}.archive_url")
        _safe_relative_path(archive_name, label=f"{label}.archive_name")
        _validate_sha256(archive_sha256, label=f"{label}.archive_sha256", required=False)
    return ManifestSource(
        kind=kind,
        api_url=api_url,
        download_base_url=download_base_url,
        include_patterns=include_patterns,
        exclude_patterns=exclude_patterns,
        archive_url=archive_url,
        archive_name=archive_name,
        archive_sha256=archive_sha256,
        source_etag=source_etag,
        archive_limits=_parse_archive_limits(
            payload["archive_limits"], label=f"{label}.archive_limits"
        ),
    )


def _parse_dataset(value: object, *, label: str) -> DatasetEntry:
    payload = _expect_mapping(value, label=label)
    _expect_exact_keys(
        payload,
        expected={
            "dataset_id",
            "dataset_family",
            "source_url",
            "repository_id",
            "revision_or_release",
            "retrieved_at",
            "license_id",
            "license_source",
            "redistribution_allowed",
            "commercial_use_allowed",
            "splits",
            "selection_filter",
            "expected_file_count",
            "expected_size_bytes",
            "file_manifest_sha256",
            "adapter_version",
            "ground_truth_format",
            "pii_or_sensitive_data_policy",
            "known_contamination",
            "intended_metrics",
            "prohibited_uses",
            "acquisition_status",
            "preflight_blockers",
            "external_relative_path",
            "license_preflight",
            "adapter_truth_policy",
            "public_artifact_allowed",
            "manifest_source",
        },
        label=label,
    )
    dataset_id = _expect_str(payload["dataset_id"], label=f"{label}.dataset_id")
    if _IDENTIFIER_RE.fullmatch(dataset_id) is None:
        raise Data01ValidationError(f"{label}.dataset_id is invalid")
    source_url = _expect_str(payload["source_url"], label=f"{label}.source_url")
    license_source = _expect_str(payload["license_source"], label=f"{label}.license_source")
    _validate_url(source_url, label=f"{label}.source_url")
    _validate_url(license_source, label=f"{label}.license_source")
    revision = _expect_str(payload["revision_or_release"], label=f"{label}.revision_or_release")
    _validate_revision(revision, label=f"{label}.revision_or_release")
    retrieved_at = _expect_optional_str(payload["retrieved_at"], label=f"{label}.retrieved_at")
    if retrieved_at is not None:
        retrieved_at = _validate_iso_timestamp(retrieved_at, label=f"{label}.retrieved_at")
    status = _expect_str(payload["acquisition_status"], label=f"{label}.acquisition_status")
    if status not in _ACQUISITION_STATUSES:
        raise Data01ValidationError(f"{label}.acquisition_status is unsupported: {status}")
    blockers = _expect_str_tuple(
        payload["preflight_blockers"], label=f"{label}.preflight_blockers", allow_empty=True
    )
    expected_file_count = _expect_optional_int(
        payload["expected_file_count"], label=f"{label}.expected_file_count", minimum=1
    )
    expected_size_bytes = _expect_optional_int(
        payload["expected_size_bytes"], label=f"{label}.expected_size_bytes", minimum=1
    )
    file_manifest_sha256 = _expect_optional_str(
        payload["file_manifest_sha256"], label=f"{label}.file_manifest_sha256"
    )
    requires_complete_manifest = status in _READY_STATUSES
    if requires_complete_manifest and (
        expected_file_count is None or expected_size_bytes is None or file_manifest_sha256 is None
    ):
        raise Data01ValidationError(f"{label} is ready without a complete pinned file manifest")
    _validate_sha256(
        file_manifest_sha256,
        label=f"{label}.file_manifest_sha256",
        required=requires_complete_manifest,
    )
    if status == "preflight_ready" and blockers:
        raise Data01ValidationError(f"{label} is preflight_ready but still has blockers")
    if status != "preflight_ready" and not blockers:
        raise Data01ValidationError(f"{label} must explain every non-ready status")

    license_payload = _expect_mapping(
        payload["license_preflight"], label=f"{label}.license_preflight"
    )
    _expect_exact_keys(
        license_payload,
        expected={"decision", "notice"},
        label=f"{label}.license_preflight",
    )
    license_decision = _expect_str(
        license_payload["decision"], label=f"{label}.license_preflight.decision"
    )
    if license_decision not in _LICENSE_DECISIONS:
        raise Data01ValidationError(f"{label}.license_preflight.decision is unsupported")
    commercial_use = _expect_bool(
        payload["commercial_use_allowed"], label=f"{label}.commercial_use_allowed"
    )
    public_artifact_allowed = _expect_bool(
        payload["public_artifact_allowed"], label=f"{label}.public_artifact_allowed"
    )
    if license_decision == "restricted_internal_research" and (
        commercial_use or public_artifact_allowed or status != "restricted_manual_ack_required"
    ):
        raise Data01ValidationError(f"{label} violates restricted research-only policy")
    if license_decision == "blocked" and status in _READY_STATUSES:
        raise Data01ValidationError(f"{label} has a blocked license but is acquisition-ready")

    external_relative_path = _expect_str(
        payload["external_relative_path"], label=f"{label}.external_relative_path"
    )
    _safe_relative_path(external_relative_path, label=f"{label}.external_relative_path")
    adapter_truth_policy = _expect_str(
        payload["adapter_truth_policy"], label=f"{label}.adapter_truth_policy"
    )
    if adapter_truth_policy != "read_only_source_truth_sha256_guarded":
        raise Data01ValidationError(f"{label}.adapter_truth_policy weakens source truth")

    manifest_source = _parse_manifest_source(
        payload["manifest_source"], label=f"{label}.manifest_source"
    )
    if (
        manifest_source.kind == "direct_archive"
        and manifest_source.archive_sha256 is None
        and status != "blocked_missing_upstream_checksum"
    ):
        raise Data01ValidationError(f"{label} lacks an archive checksum but is not blocked")

    dataset = DatasetEntry(
        dataset_id=dataset_id,
        dataset_family=_expect_str(payload["dataset_family"], label=f"{label}.dataset_family"),
        source_url=source_url,
        repository_id=_expect_str(payload["repository_id"], label=f"{label}.repository_id"),
        revision_or_release=revision,
        retrieved_at=retrieved_at,
        license_id=_expect_str(payload["license_id"], label=f"{label}.license_id"),
        license_source=license_source,
        redistribution_allowed=_expect_bool(
            payload["redistribution_allowed"], label=f"{label}.redistribution_allowed"
        ),
        commercial_use_allowed=commercial_use,
        splits=_expect_str_tuple(payload["splits"], label=f"{label}.splits"),
        selection_filter=_expect_str_tuple(
            payload["selection_filter"], label=f"{label}.selection_filter"
        ),
        expected_file_count=expected_file_count,
        expected_size_bytes=expected_size_bytes,
        file_manifest_sha256=file_manifest_sha256,
        adapter_version=_expect_str(payload["adapter_version"], label=f"{label}.adapter_version"),
        ground_truth_format=_expect_str_tuple(
            payload["ground_truth_format"], label=f"{label}.ground_truth_format"
        ),
        pii_or_sensitive_data_policy=_expect_str(
            payload["pii_or_sensitive_data_policy"],
            label=f"{label}.pii_or_sensitive_data_policy",
        ),
        known_contamination=_expect_str_tuple(
            payload["known_contamination"],
            label=f"{label}.known_contamination",
            allow_empty=True,
        ),
        intended_metrics=_expect_str_tuple(
            payload["intended_metrics"], label=f"{label}.intended_metrics"
        ),
        prohibited_uses=_expect_str_tuple(
            payload["prohibited_uses"], label=f"{label}.prohibited_uses"
        ),
        acquisition_status=status,
        preflight_blockers=blockers,
        external_relative_path=external_relative_path,
        license_decision=license_decision,
        license_notice=_expect_str(
            license_payload["notice"], label=f"{label}.license_preflight.notice"
        ),
        adapter_truth_policy=adapter_truth_policy,
        public_artifact_allowed=public_artifact_allowed,
        manifest_source=manifest_source,
    )
    _validate_dataset_legal_policy(dataset)
    _validate_huggingface_source_binding(dataset)
    if (
        dataset.dataset_id == "doclaynet"
        and dataset.adapter_version != DOCLAYNET_SELECTOR_ADAPTER_VERSION
    ):
        raise Data01ValidationError("doclaynet selector adapter version drifted")
    if dataset.dataset_id == "doclaynet":
        validate_doclaynet_source_binding_v1(dataset)
    return dataset


def load_data01_registry(path: Path = DATA01_DEFAULT_REGISTRY_PATH) -> DatasetRegistry:
    payload = _load_json_object(path, label="DATA01 registry", max_bytes=_MAX_REGISTRY_BYTES)
    _expect_exact_keys(
        payload,
        expected={
            "schema_version",
            "gate_id",
            "metadata_observed_at",
            "external_runtime_root",
            "network_download_policy",
            "repository_large_dataset_write_allowed",
            "datasets",
            "nonclaims",
        },
        label="DATA01 registry",
    )
    schema_version = _expect_str(payload["schema_version"], label="schema_version")
    if schema_version != DATA01_REGISTRY_SCHEMA_VERSION:
        raise Data01ValidationError(f"unsupported DATA01 registry schema: {schema_version}")
    gate_id = _expect_str(payload["gate_id"], label="gate_id")
    if gate_id != DATA01_GATE_ID:
        raise Data01ValidationError(f"unexpected DATA01 gate_id: {gate_id}")
    external_root = _expect_str(payload["external_runtime_root"], label="external_runtime_root")
    if PureWindowsPath(external_root) != PureWindowsPath(DATA01_EXTERNAL_RUNTIME_ROOT):
        raise Data01ValidationError(
            "DATA01 external runtime root must stay on the E: runtime plane"
        )
    network_policy = _expect_str(
        payload["network_download_policy"], label="network_download_policy"
    )
    if network_policy != "only_after_manifest_and_license_preflight":
        raise Data01ValidationError("DATA01 network policy was weakened")
    repository_write = _expect_bool(
        payload["repository_large_dataset_write_allowed"],
        label="repository_large_dataset_write_allowed",
    )
    if repository_write:
        raise Data01ValidationError("large DATA01 datasets must not be written to the repository")
    raw_datasets = payload["datasets"]
    if not isinstance(raw_datasets, list):
        raise Data01ValidationError("datasets must be an array")
    raw_dataset_values = cast("list[object]", raw_datasets)
    datasets = tuple(
        _parse_dataset(item, label=f"datasets[{index}]")
        for index, item in enumerate(raw_dataset_values)
    )
    dataset_ids = [dataset.dataset_id for dataset in datasets]
    if len(set(dataset_ids)) != len(dataset_ids):
        raise Data01ValidationError("DATA01 dataset_id values must be unique")
    if frozenset(dataset_ids) != _REQUIRED_DATASET_IDS:
        raise Data01ValidationError(f"DATA01 initial corpus set mismatch: {sorted(dataset_ids)!r}")
    external_paths = [dataset.external_relative_path.casefold() for dataset in datasets]
    if len(set(external_paths)) != len(external_paths):
        raise Data01ValidationError("DATA01 external dataset paths must be unique")
    nonclaims = _expect_str_tuple(payload["nonclaims"], label="nonclaims")
    if nonclaims != _REQUIRED_NONCLAIMS:
        raise Data01ValidationError("DATA01 nonclaims drifted from the required policy")
    return DatasetRegistry(
        schema_version=schema_version,
        gate_id=gate_id,
        metadata_observed_at=_validate_iso_timestamp(
            payload["metadata_observed_at"], label="metadata_observed_at"
        ),
        external_runtime_root=external_root,
        network_download_policy=network_policy,
        repository_large_dataset_write_allowed=repository_write,
        datasets=datasets,
        nonclaims=nonclaims,
    )


def _validate_iso_timestamp(value: object, *, label: str) -> str:
    timestamp = _expect_str(value, label=label)
    try:
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Data01ValidationError(f"{label} must be ISO-8601") from exc
    if parsed.tzinfo is None:
        raise Data01ValidationError(f"{label} must include a timezone")
    return timestamp


def _canonical_remote_manifest_bytes(files: Sequence[RemoteFile]) -> bytes:
    payload = [
        {"path": item.path, "sha256": item.sha256, "size": item.size}
        for item in sorted(files, key=lambda item: item.path)
    ]
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def remote_manifest_sha256(files: Sequence[RemoteFile]) -> str:
    return hashlib.sha256(_canonical_remote_manifest_bytes(files)).hexdigest()


def _matches_selection(path: str, source: ManifestSource) -> bool:
    included = any(fnmatch.fnmatchcase(path, pattern) for pattern in source.include_patterns)
    excluded = any(fnmatch.fnmatchcase(path, pattern) for pattern in source.exclude_patterns)
    return included and not excluded


def build_huggingface_file_manifest(
    metadata: Mapping[str, object], *, dataset: DatasetEntry
) -> tuple[RemoteFile, ...]:
    source = dataset.manifest_source
    if source.kind != "huggingface_revision":
        raise Data01ValidationError(f"{dataset.dataset_id} is not a Hugging Face manifest source")
    remote_sha = _expect_str(metadata.get("sha"), label="Hugging Face metadata.sha")
    if remote_sha != dataset.revision_or_release:
        raise Data01ValidationError(
            f"{dataset.dataset_id} resolved to unexpected revision {remote_sha}"
        )
    remote_id = _expect_str(metadata.get("id"), label="Hugging Face metadata.id")
    if remote_id.casefold() != dataset.repository_id.casefold():
        raise Data01ValidationError(
            f"{dataset.dataset_id} resolved to unexpected repository {remote_id}"
        )
    siblings = metadata.get("siblings")
    if not isinstance(siblings, list):
        raise Data01ValidationError("Hugging Face metadata.siblings must be an array")
    raw_siblings = cast("list[object]", siblings)
    selected: list[RemoteFile] = []
    seen: set[str] = set()
    for index, raw_item in enumerate(raw_siblings):
        item = _expect_mapping(raw_item, label=f"Hugging Face siblings[{index}]")
        path = _expect_str(item.get("rfilename"), label=f"siblings[{index}].rfilename")
        if not _matches_selection(path, source):
            continue
        safe_path = _safe_relative_path(path, label=f"siblings[{index}].rfilename")
        path_key = safe_path.casefold()
        if path_key in seen:
            raise Data01ValidationError(f"duplicate selected upstream path: {path}")
        seen.add(path_key)
        size = _expect_int(item.get("size"), label=f"siblings[{index}].size", minimum=1)
        lfs = _expect_mapping(item.get("lfs"), label=f"siblings[{index}].lfs")
        sha256 = _expect_str(lfs.get("sha256"), label=f"siblings[{index}].lfs.sha256")
        _validate_sha256(sha256, label=f"siblings[{index}].lfs.sha256", required=True)
        if _expect_int(lfs.get("size"), label=f"siblings[{index}].lfs.size", minimum=1) != size:
            raise Data01ValidationError(f"upstream size facts disagree for {path}")
        selected.append(RemoteFile(path=safe_path, size=size, sha256=sha256))
    files = tuple(sorted(selected, key=lambda item: item.path))
    validate_declared_file_manifest(dataset, files)
    return files


def validate_declared_file_manifest(dataset: DatasetEntry, files: Sequence[RemoteFile]) -> None:
    if dataset.expected_file_count is None or dataset.expected_size_bytes is None:
        raise Data01ValidationError(f"{dataset.dataset_id} has no complete declared manifest")
    if dataset.file_manifest_sha256 is None:
        raise Data01ValidationError(f"{dataset.dataset_id} has no declared manifest SHA256")
    if len(files) != dataset.expected_file_count:
        raise Data01ValidationError(
            f"{dataset.dataset_id} file count drift: {len(files)} != {dataset.expected_file_count}"
        )
    actual_size = sum(item.size for item in files)
    if actual_size != dataset.expected_size_bytes:
        raise Data01ValidationError(
            f"{dataset.dataset_id} size drift: {actual_size} != {dataset.expected_size_bytes}"
        )
    actual_sha = remote_manifest_sha256(files)
    if actual_sha != dataset.file_manifest_sha256:
        raise Data01ValidationError(f"{dataset.dataset_id} file manifest drift: {actual_sha}")


def _validate_restricted_terms_target(
    dataset: DatasetEntry,
    *,
    restricted_terms_decision_sha256: str | None = None,
) -> None:
    if restricted_terms_decision_sha256 is not None and dataset.dataset_id != "omnidocbench":
        raise Data01ValidationError(
            "restricted terms acknowledgement is valid only for omnidocbench"
        )


def assert_acquisition_authorized(
    dataset: DatasetEntry,
    *,
    restricted_terms_decision_sha256: str | None = None,
) -> None:
    _validate_dataset_legal_policy(dataset)
    _validate_huggingface_source_binding(dataset)
    _validate_restricted_terms_target(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    if (
        dataset.dataset_id == "doclaynet"
        and dataset.adapter_version != DOCLAYNET_SELECTOR_ADAPTER_VERSION
    ):
        raise Data01ValidationError("doclaynet selector adapter version drifted")
    if dataset.dataset_id == "doclaynet":
        validate_doclaynet_source_binding_v1(dataset)
    if (
        dataset.manifest_source.kind == "direct_archive"
        and dataset.manifest_source.archive_sha256 is None
    ):
        blockers = "; ".join(dataset.preflight_blockers)
        if not blockers:
            blockers = "trusted direct-archive SHA256 is missing"
        raise Data01ValidationError(f"{dataset.dataset_id} acquisition is blocked: {blockers}")
    if dataset.manifest_source.kind == "direct_archive":
        source = dataset.manifest_source
        if (
            source.archive_name is None
            or source.archive_sha256 is None
            or dataset.expected_size_bytes is None
        ):
            raise Data01ValidationError(
                f"{dataset.dataset_id} direct-archive identity is incomplete"
            )
        validate_declared_file_manifest(
            dataset,
            (
                RemoteFile(
                    path=source.archive_name,
                    size=dataset.expected_size_bytes,
                    sha256=source.archive_sha256,
                ),
            ),
        )
    if dataset.acquisition_status == "preflight_ready":
        if dataset.preflight_blockers:
            blockers = "; ".join(dataset.preflight_blockers)
            raise Data01ValidationError(f"{dataset.dataset_id} acquisition is blocked: {blockers}")
        return
    if dataset.acquisition_status == "restricted_manual_ack_required":
        if restricted_terms_decision_sha256 is not None:
            terms = validate_omnidocbench_terms_acknowledgement_v1(restricted_terms_decision_sha256)
            if (
                dataset.repository_id != terms.repository_id
                or dataset.revision_or_release != terms.revision
                or dataset.license_id != terms.effective_license_id
                or dataset.license_decision != terms.decision
                or dataset.commercial_use_allowed != terms.commercial_use_allowed
                or dataset.redistribution_allowed != terms.redistribution_allowed
                or dataset.public_artifact_allowed != terms.public_source_artifacts_allowed
            ):
                raise Data01ValidationError(
                    "omnidocbench acquisition facts drifted from its terms decision"
                )
            return
        raise Data01ValidationError(
            f"{dataset.dataset_id} requires explicit acknowledgement of research-only terms"
        )
    blockers = "; ".join(dataset.preflight_blockers)
    raise Data01ValidationError(f"{dataset.dataset_id} acquisition is blocked: {blockers}")


def _read_url_bytes(url: str, *, max_bytes: int, timeout_seconds: float) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "Zephyr-DATA01/1"})
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            raw = response.read(max_bytes + 1)
    except (OSError, urllib.error.URLError) as exc:
        raise Data01ValidationError(f"DATA01 upstream metadata request failed: {url}") from exc
    if len(raw) > max_bytes:
        raise Data01ValidationError("DATA01 upstream metadata exceeds the size limit")
    return raw


def verify_omnidocbench_terms_upstream_v1(
    *,
    decision_path: Path = OMNIDOCBENCH_TERMS_DECISION_PATH,
    timeout_seconds: float = 60.0,
) -> dict[str, object]:
    decision, decision_bytes = _load_omnidocbench_terms_decision_with_bytes_v1(decision_path)
    terms_bytes = _read_url_bytes(
        decision.terms_source_url,
        max_bytes=256_000,
        timeout_seconds=timeout_seconds,
    )
    terms_sha256 = hashlib.sha256(terms_bytes).hexdigest()
    if terms_sha256 != decision.terms_source_sha256:
        raise Data01ValidationError(f"OmniDocBench terms source drifted: {terms_sha256}")
    try:
        terms_text = terms_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Data01ValidationError("OmniDocBench terms source is not UTF-8") from exc
    normalized_terms = " ".join(terms_text.casefold().split())
    missing_fragments = tuple(
        fragment
        for fragment in decision.required_notice_fragments
        if fragment.casefold() not in normalized_terms
    )
    if missing_fragments:
        raise Data01ValidationError(
            f"OmniDocBench required terms disappeared: {missing_fragments!r}"
        )

    metadata_bytes = _read_url_bytes(
        decision.metadata_api_url,
        max_bytes=_MAX_REMOTE_METADATA_BYTES,
        timeout_seconds=timeout_seconds,
    )
    try:
        metadata_value = cast(
            "object",
            json.loads(
                metadata_bytes.decode("utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
            ),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError("OmniDocBench metadata is not strict UTF-8 JSON") from exc
    metadata = _expect_mapping(metadata_value, label="OmniDocBench metadata")
    if _expect_str(metadata.get("id"), label="OmniDocBench metadata.id") != decision.repository_id:
        raise Data01ValidationError("OmniDocBench metadata repository drifted")
    if _expect_str(metadata.get("sha"), label="OmniDocBench metadata.sha") != decision.revision:
        raise Data01ValidationError("OmniDocBench metadata revision drifted")
    metadata_api_card_data_status = (
        "present_at_pinned_revision" if "cardData" in metadata else "absent_at_pinned_revision"
    )
    if metadata_api_card_data_status != decision.metadata_api_card_data_status:
        raise Data01ValidationError(
            "OmniDocBench metadata.cardData presence changed; legal review is required"
        )
    machine_readable_license_id: str | None = None
    if "cardData" in metadata:
        card_data = _expect_mapping(
            metadata["cardData"],
            label="OmniDocBench metadata.cardData",
        )
        raw_license = card_data.get("license")
        if raw_license is not None:
            machine_readable_license_id = _expect_str(
                raw_license,
                label="OmniDocBench metadata.cardData.license",
            )
    if machine_readable_license_id != decision.machine_readable_license_id:
        raise Data01ValidationError(
            "OmniDocBench machine-readable license metadata changed; legal review is required"
        )
    return {
        "schema_version": "kernel_p_phase6_omnidocbench_terms_verification_v1",
        "dataset_id": decision.dataset_id,
        "repository_id": decision.repository_id,
        "revision": decision.revision,
        "terms_source_sha256": terms_sha256,
        "terms_decision_sha256": hashlib.sha256(decision_bytes).hexdigest(),
        "metadata_api_card_data_status": metadata_api_card_data_status,
        "machine_readable_license_id": machine_readable_license_id,
        "decision": decision.decision,
        "operator_acknowledgement_recorded": False,
        "dataset_acquisition_claimed": False,
        "benchmark_quality_authority_claimed": False,
    }


def verify_huggingface_upstream(
    dataset: DatasetEntry, *, timeout_seconds: float = 60.0
) -> tuple[RemoteFile, ...]:
    source = dataset.manifest_source
    if source.kind != "huggingface_revision" or source.api_url is None:
        raise Data01ValidationError(f"{dataset.dataset_id} has no Hugging Face metadata source")
    raw = _read_url_bytes(
        f"{source.api_url}?blobs=true",
        max_bytes=_MAX_REMOTE_METADATA_BYTES,
        timeout_seconds=timeout_seconds,
    )
    try:
        payload = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError("Hugging Face metadata is not strict UTF-8 JSON") from exc
    return build_huggingface_file_manifest(
        _expect_mapping(payload, label="Hugging Face metadata"), dataset=dataset
    )


def _safe_relative_path(value: str, *, label: str) -> str:
    if not value or "\\" in value or "\x00" in value:
        raise Data01ValidationError(f"{label} contains an unsafe path separator")
    if value.startswith(("/", "//")) or re.match(r"^[A-Za-z]:", value):
        raise Data01ValidationError(f"{label} must be relative")
    path = PurePosixPath(value)
    parts = path.parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise Data01ValidationError(f"{label} contains traversal or empty components")
    for part in parts:
        try:
            part.encode("utf-8", errors="strict")
        except UnicodeEncodeError as exc:
            raise Data01ValidationError(f"{label} contains invalid Unicode") from exc
        if (
            any(ord(character) < 32 for character in part)
            or any(character in _WINDOWS_INVALID_PATH_CHARS for character in part)
            or part.endswith((" ", "."))
        ):
            raise Data01ValidationError(f"{label} is unsafe on Windows")
        stem = part.split(".", 1)[0].casefold()
        if stem in _WINDOWS_RESERVED_NAMES:
            raise Data01ValidationError(f"{label} uses a reserved Windows path name")
    return path.as_posix()


def _archive_path_key(value: str, *, label: str) -> tuple[str, str]:
    normalized = _safe_relative_path(value.rstrip("/"), label=label)
    return normalized, normalized.casefold()


def _validate_archive_count_and_size(
    *, member_count: int, file_count: int, total_size: int, limits: ArchiveLimits
) -> None:
    if member_count > limits.max_member_count:
        raise Data01ValidationError("archive member count exceeds the configured limit")
    if total_size > limits.max_total_uncompressed_bytes:
        raise Data01ValidationError("archive uncompressed size exceeds the configured limit")
    if file_count == 0:
        raise Data01ValidationError("archive contains no regular files")


def inspect_open_zip_safely(
    archive: zipfile.ZipFile,
    *,
    limits: ArchiveLimits,
) -> ArchiveInspection:
    paths: list[str] = []
    path_index = _ArchivePathIndex()
    total_size = 0
    file_count = 0
    members = archive.infolist()
    if len(members) > limits.max_member_count:
        raise Data01ValidationError("archive member count exceeds the configured limit")
    for index, member in enumerate(members):
        normalized, path_key = _archive_path_key(member.filename, label=f"ZIP member[{index}]")
        unix_mode = member.external_attr >> 16
        file_type = stat.S_IFMT(unix_mode)
        if file_type == stat.S_IFLNK:
            raise Data01ValidationError(f"ZIP symlink entries are forbidden: {normalized}")
        if file_type not in {0, stat.S_IFREG, stat.S_IFDIR}:
            raise Data01ValidationError(f"non-file ZIP entries are forbidden: {normalized}")
        if member.flag_bits & 0x1:
            raise Data01ValidationError(f"encrypted ZIP entries are forbidden: {normalized}")
        is_directory = member.is_dir() or file_type == stat.S_IFDIR
        path_index.register(
            normalized=normalized,
            path_key=path_key,
            is_directory=is_directory,
        )
        paths.append(normalized)
        if is_directory:
            continue
        if member.file_size > limits.max_member_bytes:
            raise Data01ValidationError(f"archive member is too large: {normalized}")
        if member.file_size and member.compress_size == 0:
            raise Data01ValidationError(
                f"archive member has an invalid compressed size: {normalized}"
            )
        ratio = member.file_size / max(member.compress_size, 1)
        if ratio > limits.max_compression_ratio:
            raise Data01ValidationError(f"archive compression ratio is too high: {normalized}")
        total_size += member.file_size
        if total_size > limits.max_total_uncompressed_bytes:
            raise Data01ValidationError("archive uncompressed size exceeds the configured limit")
        file_count += 1
    _validate_archive_count_and_size(
        member_count=len(members), file_count=file_count, total_size=total_size, limits=limits
    )
    return ArchiveInspection(
        archive_kind="zip",
        member_count=len(paths),
        file_count=file_count,
        total_uncompressed_bytes=total_size,
        paths=tuple(paths),
    )


def _inspect_zip(path: Path, *, limits: ArchiveLimits) -> ArchiveInspection:
    try:
        archive = zipfile.ZipFile(path)
    except (OSError, zipfile.BadZipFile) as exc:
        raise Data01ValidationError("archive is not a valid ZIP file") from exc
    with archive:
        return inspect_open_zip_safely(archive, limits=limits)


def _inspect_tar(path: Path, *, limits: ArchiveLimits) -> ArchiveInspection:
    paths: list[str] = []
    path_index = _ArchivePathIndex()
    total_size = 0
    file_count = 0
    try:
        archive_size = path.stat().st_size
    except OSError as exc:
        raise Data01ValidationError("archive size cannot be read") from exc
    try:
        archive = tarfile.open(path, mode="r:*")
    except (OSError, tarfile.TarError) as exc:
        raise Data01ValidationError("archive is not a valid TAR file") from exc
    with archive:
        member_count = 0
        for index, member in enumerate(archive):
            member_count += 1
            if member_count > limits.max_member_count:
                raise Data01ValidationError("archive member count exceeds the configured limit")
            normalized, path_key = _archive_path_key(member.name, label=f"TAR member[{index}]")
            if member.issym() or member.islnk():
                raise Data01ValidationError(f"TAR links are forbidden: {normalized}")
            if not member.isdir() and not member.isfile():
                raise Data01ValidationError(f"non-file TAR entries are forbidden: {normalized}")
            path_index.register(
                normalized=normalized,
                path_key=path_key,
                is_directory=member.isdir(),
            )
            paths.append(normalized)
            if member.isdir():
                continue
            if member.size > limits.max_member_bytes:
                raise Data01ValidationError(f"archive member is too large: {normalized}")
            total_size += member.size
            if total_size > limits.max_total_uncompressed_bytes:
                raise Data01ValidationError(
                    "archive uncompressed size exceeds the configured limit"
                )
            if total_size / max(archive_size, 1) > limits.max_compression_ratio:
                raise Data01ValidationError("TAR compression ratio exceeds the configured limit")
            file_count += 1
        _validate_archive_count_and_size(
            member_count=member_count, file_count=file_count, total_size=total_size, limits=limits
        )
        ratio = total_size / max(archive_size, 1)
        if ratio > limits.max_compression_ratio:
            raise Data01ValidationError("TAR compression ratio exceeds the configured limit")
    return ArchiveInspection(
        archive_kind="tar",
        member_count=member_count,
        file_count=file_count,
        total_uncompressed_bytes=total_size,
        paths=tuple(paths),
    )


def inspect_archive_safely(path: Path, *, limits: ArchiveLimits) -> ArchiveInspection:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError("archive path must be a regular file")
    if zipfile.is_zipfile(path):
        return _inspect_zip(path, limits=limits)
    if tarfile.is_tarfile(path):
        return _inspect_tar(path, limits=limits)
    raise Data01ValidationError("unsupported or malformed archive")


def _copy_stream(source: object, destination: Path) -> None:
    read = getattr(source, "read", None)
    if not callable(read):
        raise Data01ValidationError("archive member stream is unreadable")
    with destination.open("xb") as target:
        while True:
            chunk = cast("bytes", read(_COPY_CHUNK_BYTES))
            if not chunk:
                break
            target.write(chunk)


def _extract_zip(path: Path, *, staging: Path) -> None:
    with zipfile.ZipFile(path) as archive:
        for index, member in enumerate(archive.infolist()):
            relative = _safe_relative_path(
                member.filename.rstrip("/"), label=f"ZIP member[{index}]"
            )
            target = staging.joinpath(*PurePosixPath(relative).parts)
            if member.is_dir() or stat.S_IFMT(member.external_attr >> 16) == stat.S_IFDIR:
                target.mkdir(parents=True, exist_ok=True)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member, mode="r") as source:
                _copy_stream(source, target)


def _extract_tar(path: Path, *, staging: Path) -> None:
    with tarfile.open(path, mode="r:*") as archive:
        for index, member in enumerate(archive):
            relative = _safe_relative_path(member.name.rstrip("/"), label=f"TAR member[{index}]")
            target = staging.joinpath(*PurePosixPath(relative).parts)
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            source = archive.extractfile(member)
            if source is None:
                raise Data01ValidationError(f"TAR member cannot be read: {relative}")
            with source:
                _copy_stream(source, target)


def extract_archive_safely(
    path: Path, *, destination: Path, limits: ArchiveLimits
) -> ArchiveInspection:
    inspection = inspect_archive_safely(path, limits=limits)
    if destination.exists() or _is_link_like(destination):
        raise Data01ValidationError("archive destination must not already exist")
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{destination.name}.data01-", dir=destination.parent))
    try:
        if inspection.archive_kind == "zip":
            _extract_zip(path, staging=staging)
        else:
            _extract_tar(path, staging=staging)
        staging.replace(destination)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return inspection


def hash_file(path: Path, *, expected_size: int | None = None) -> tuple[int, str]:
    if expected_size is not None and expected_size < 0:
        raise Data01ValidationError("expected acquired file size must be non-negative")
    if _is_link_like(path):
        raise Data01ValidationError(f"expected a regular acquired file: {path.name}")
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat.st_mode):
                raise Data01ValidationError(f"expected a regular acquired file: {path.name}")
            _assert_open_file_path_identity(
                path,
                opened_stat=opened_stat,
                label="acquired file",
            )
            if expected_size is not None and opened_stat.st_size != expected_size:
                raise Data01ValidationError(f"acquired file size drift: {path.name}")
            while True:
                read_size = _COPY_CHUNK_BYTES
                if expected_size is not None:
                    read_size = min(read_size, expected_size - size + 1)
                chunk = stream.read(read_size)
                if not chunk:
                    break
                size += len(chunk)
                if expected_size is not None and size > expected_size:
                    raise Data01ValidationError(f"acquired file size drift: {path.name}")
                digest.update(chunk)
            final_stat = os.fstat(stream.fileno())
            if _stable_stat_facts(final_stat) != _stable_stat_facts(opened_stat):
                raise Data01ValidationError(f"acquired file changed while hashing: {path.name}")
            _assert_open_file_path_identity(
                path,
                opened_stat=final_stat,
                label="acquired file",
            )
    except OSError as exc:
        raise Data01ValidationError(f"cannot hash acquired file: {path.name}") from exc
    if expected_size is not None and size != expected_size:
        raise Data01ValidationError(f"acquired file size drift: {path.name}")
    return size, digest.hexdigest()


def _manifest_parent_directories(
    paths: Sequence[str],
    *,
    label: str,
) -> dict[str, str]:
    directories: dict[str, str] = {}
    for relative_path in paths:
        parts = PurePosixPath(relative_path).parts
        for stop in range(1, len(parts)):
            directory = PurePosixPath(*parts[:stop]).as_posix()
            key = directory.casefold()
            previous = directories.setdefault(key, directory)
            if previous != directory:
                raise Data01ValidationError(
                    f"{label} contains case-colliding directories: {previous!r}, {directory!r}"
                )
    return directories


def _file_set_mismatch(*, missing: Sequence[str], unexpected: Sequence[str]) -> NoReturn:
    raise Data01ValidationError(
        f"acquired file set mismatch; missing={sorted(missing)!r}, "
        f"unexpected={sorted(unexpected)!r}"
    )


def validate_acquired_files(
    root: Path,
    files: Sequence[RemoteFile],
    *,
    allowed_control_files: frozenset[str] = frozenset(),
) -> None:
    try:
        invalid_root = _is_link_like(root) or not root.is_dir()
    except OSError as exc:
        raise Data01ValidationError("acquired dataset root cannot be inspected") from exc
    if invalid_root:
        raise Data01ValidationError("acquired dataset root must be a regular directory")
    expected = {item.path.casefold(): item for item in files}
    if len(expected) != len(files):
        raise Data01ValidationError("acquisition manifest contains duplicate paths")
    controls = {
        _safe_relative_path(control_path, label="allowed control path"): control_path
        for control_path in allowed_control_files
    }
    if set(controls) != set(allowed_control_files):
        raise Data01ValidationError("allowed control paths must use canonical relative paths")
    control_keys = {path.casefold(): path for path in controls}
    if len(control_keys) != len(controls):
        raise Data01ValidationError("allowed control paths contain case-colliding paths")
    if set(expected) & set(control_keys):
        raise Data01ValidationError("acquired data paths overlap allowed control paths")
    expected_directories = _manifest_parent_directories(
        tuple(item.path for item in files),
        label="acquisition manifest",
    )
    control_directories = _manifest_parent_directories(
        tuple(controls),
        label="allowed control paths",
    )
    for key, control_directory in control_directories.items():
        previous = expected_directories.setdefault(key, control_directory)
        if previous != control_directory:
            raise Data01ValidationError(
                "acquisition manifest and allowed controls contain case-colliding directories"
            )
    if set(expected) & set(expected_directories):
        raise Data01ValidationError("acquisition manifest overlaps file and directory paths")

    max_nodes = len(expected) + len(controls) + len(expected_directories)
    actual: dict[str, str] = {}
    seen_nodes: dict[str, str] = {}
    pending_directories = [root]
    observed_nodes = 0
    while pending_directories:
        current_directory = pending_directories.pop()
        try:
            with os.scandir(current_directory) as entries:
                for entry in entries:
                    observed_nodes += 1
                    entry_path = Path(entry.path)
                    relative = entry_path.relative_to(root).as_posix()
                    safe_relative = _safe_relative_path(relative, label="acquired path")
                    path_key = safe_relative.casefold()
                    previous = seen_nodes.setdefault(path_key, safe_relative)
                    if previous != safe_relative:
                        raise Data01ValidationError(
                            f"acquired dataset contains a case-colliding path: {safe_relative}"
                        )
                    if _is_link_like(entry_path):
                        raise Data01ValidationError(
                            f"acquired dataset contains a symlink or junction: {safe_relative}"
                        )
                    entry_stat = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(entry_stat.st_mode):
                        if path_key not in expected_directories:
                            _file_set_mismatch(
                                missing=(),
                                unexpected=(f"{safe_relative}/",),
                            )
                        if observed_nodes > max_nodes:
                            raise Data01ValidationError(
                                "acquired dataset tree exceeds its manifest-derived node limit"
                            )
                        pending_directories.append(entry_path)
                        continue
                    if not stat.S_ISREG(entry_stat.st_mode):
                        raise Data01ValidationError(
                            f"acquired dataset contains a non-regular file: {safe_relative}"
                        )
                    _assert_single_link_regular_path(
                        entry_path,
                        label="acquired dataset file",
                    )
                    if safe_relative in controls:
                        if observed_nodes > max_nodes:
                            raise Data01ValidationError(
                                "acquired dataset tree exceeds its manifest-derived node limit"
                            )
                        continue
                    if path_key not in expected:
                        _file_set_mismatch(
                            missing=(),
                            unexpected=(safe_relative,),
                        )
                    if observed_nodes > max_nodes:
                        raise Data01ValidationError(
                            "acquired dataset tree exceeds its manifest-derived node limit"
                        )
                    actual[path_key] = safe_relative
        except OSError as exc:
            raise Data01ValidationError(
                f"acquired dataset directory cannot be inspected: {current_directory}"
            ) from exc
    if set(actual) != set(expected):
        _file_set_mismatch(
            missing=tuple(item.path for key, item in expected.items() if key not in actual),
            unexpected=(),
        )
    for item in files:
        path = root.joinpath(*PurePosixPath(item.path).parts)
        try:
            size, sha256 = hash_file(path, expected_size=item.size)
        except Data01ValidationError as exc:
            raise Data01ValidationError(f"acquired file hash/size drift: {item.path}") from exc
        if size != item.size or sha256 != item.sha256:
            raise Data01ValidationError(f"acquired file hash/size drift: {item.path}")


def _load_acquired_file_manifest(
    path: Path,
    *,
    dataset: DatasetEntry,
) -> tuple[tuple[RemoteFile, ...], bytes]:
    raw = _read_bounded_file_bytes(
        path,
        label="DATA01 acquired file manifest",
        max_bytes=_MAX_REGISTRY_BYTES,
    )
    payload = _decode_json_object(raw, label="DATA01 acquired file manifest")
    _expect_exact_keys(
        payload,
        expected={
            "schema_version",
            "dataset_id",
            "revision_or_release",
            "file_manifest_sha256",
            "files",
        },
        label="DATA01 acquired file manifest",
    )
    raw_files = payload["files"]
    if not isinstance(raw_files, list):
        raise Data01ValidationError("DATA01 acquired file manifest.files must be an array")
    files: list[RemoteFile] = []
    for index, raw_file in enumerate(cast("list[object]", raw_files)):
        item = _expect_mapping(
            raw_file,
            label=f"DATA01 acquired file manifest.files[{index}]",
        )
        _expect_exact_keys(
            item,
            expected={"path", "size", "sha256"},
            label=f"DATA01 acquired file manifest.files[{index}]",
        )
        relative_path = _safe_relative_path(
            _expect_str(
                item["path"],
                label=f"DATA01 acquired file manifest.files[{index}].path",
            ),
            label=f"DATA01 acquired file manifest.files[{index}].path",
        )
        sha256 = _expect_str(
            item["sha256"],
            label=f"DATA01 acquired file manifest.files[{index}].sha256",
        )
        _validate_sha256(
            sha256,
            label=f"DATA01 acquired file manifest.files[{index}].sha256",
            required=True,
        )
        files.append(
            RemoteFile(
                path=relative_path,
                size=_expect_int(
                    item["size"],
                    label=f"DATA01 acquired file manifest.files[{index}].size",
                    minimum=1,
                ),
                sha256=sha256,
            )
        )
    parsed = tuple(files)
    expected = build_file_manifest_payload(dataset, parsed)
    if payload != expected:
        raise Data01ValidationError(
            "DATA01 acquired file manifest drifted from the pinned registry"
        )
    return parsed, raw


def verify_materialized_dataset_at_path_v1(
    dataset: DatasetEntry,
    *,
    destination: Path,
    restricted_terms_decision_sha256: str | None = None,
) -> dict[str, object]:
    """Revalidate DATA01-shaped bytes at an explicitly supplied read-only location."""

    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    if dataset.dataset_id == "cord-v2":
        _validate_cord_acquisition_authority(dataset)
    if _is_link_like(destination) or not destination.is_dir():
        raise Data01ValidationError(
            f"DATA01 acquired dataset is missing or not a regular directory: {destination}"
        )
    file_manifest_path = destination / "file_manifest.json"
    acquisition_manifest_path = destination / "acquisition_manifest.json"
    files, file_manifest_bytes = _load_acquired_file_manifest(
        file_manifest_path,
        dataset=dataset,
    )
    acquisition_manifest_bytes = _read_bounded_file_bytes(
        acquisition_manifest_path,
        label="DATA01 acquired acquisition manifest",
        max_bytes=_MAX_REGISTRY_BYTES,
    )
    acquisition = _decode_json_object(
        acquisition_manifest_bytes,
        label="DATA01 acquired acquisition manifest",
    )
    retrieved_at = _validate_iso_timestamp(
        acquisition.get("retrieved_at"),
        label="DATA01 acquired acquisition manifest.retrieved_at",
    )
    expected_acquisition = build_acquisition_manifest_payload(
        dataset,
        files,
        retrieved_at=datetime.fromisoformat(retrieved_at.replace("Z", "+00:00")),
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    _expect_exact_keys(
        acquisition,
        expected=set(expected_acquisition),
        label="DATA01 acquired acquisition manifest",
    )
    if acquisition != expected_acquisition:
        raise Data01ValidationError(
            "DATA01 acquired acquisition manifest drifted from registry or legal policy"
        )

    acquisition_receipt_bytes: bytes | None = None
    if dataset.dataset_id == "omnidocbench":
        if restricted_terms_decision_sha256 is None:
            raise Data01ValidationError(
                "OmniDocBench verification requires the restricted terms decision SHA256"
            )
        resolved_receipt_path = OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH
        receipt, acquisition_receipt_bytes = _load_omnidocbench_acquisition_receipt_v1(
            resolved_receipt_path
        )
        expected_receipt = build_omnidocbench_acquisition_receipt_payload_v1(
            dataset,
            files,
            retrieved_at=retrieved_at,
            file_manifest_bytes=file_manifest_bytes,
            acquisition_manifest_bytes=acquisition_manifest_bytes,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
        )
        if receipt != expected_receipt:
            raise Data01ValidationError(
                "OmniDocBench acquisition receipt drifted from the promoted corpus"
            )
    validate_acquired_files(
        destination,
        files,
        allowed_control_files=frozenset({"acquisition_manifest.json", "file_manifest.json"}),
    )
    if (
        _read_bounded_file_bytes(
            file_manifest_path,
            label="DATA01 acquired file manifest",
            max_bytes=_MAX_REGISTRY_BYTES,
        )
        != file_manifest_bytes
        or _read_bounded_file_bytes(
            acquisition_manifest_path,
            label="DATA01 acquired acquisition manifest",
            max_bytes=_MAX_REGISTRY_BYTES,
        )
        != acquisition_manifest_bytes
    ):
        raise Data01ValidationError("DATA01 control manifest changed during verification")
    if acquisition_receipt_bytes is not None:
        current_receipt_bytes = _read_bounded_file_bytes(
            OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH,
            label="OmniDocBench acquisition receipt",
            max_bytes=_MAX_REGISTRY_BYTES,
        )
        if current_receipt_bytes != acquisition_receipt_bytes:
            raise Data01ValidationError(
                "OmniDocBench acquisition receipt changed during verification"
            )

    file_manifest_control_sha256 = hashlib.sha256(file_manifest_bytes).hexdigest()
    acquisition_manifest_sha256 = hashlib.sha256(acquisition_manifest_bytes).hexdigest()
    acquisition_receipt_sha256 = (
        hashlib.sha256(acquisition_receipt_bytes).hexdigest()
        if acquisition_receipt_bytes is not None
        else None
    )
    return {
        "schema_version": DATA01_ACQUIRED_VERIFICATION_SCHEMA_VERSION,
        "dataset_id": dataset.dataset_id,
        "revision_or_release": dataset.revision_or_release,
        "destination": str(destination),
        "file_count": len(files),
        "size_bytes": sum(item.size for item in files),
        "file_manifest_sha256": remote_manifest_sha256(files),
        "file_manifest_control_sha256": file_manifest_control_sha256,
        "acquisition_manifest_sha256": acquisition_manifest_sha256,
        "acquisition_receipt_sha256": acquisition_receipt_sha256,
        "control_snapshot_consistent": True,
        "restricted_terms_decision_sha256": restricted_terms_decision_sha256,
        "public_artifact_allowed": dataset.public_artifact_allowed,
        "quality_authority_claimed": False,
    }


def verify_acquired_dataset_v1(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    restricted_terms_decision_sha256: str | None = None,
) -> dict[str, object]:
    """Revalidate a promoted DATA01 dataset on the guarded Windows runtime plane."""

    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    if dataset.dataset_id == "cord-v2":
        _validate_cord_acquisition_authority(dataset)
    destination = _resolve_dataset_destination(runtime_root=runtime_root, dataset=dataset)
    return verify_materialized_dataset_at_path_v1(
        dataset,
        destination=destination,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )


def default_runtime_root() -> Path:
    configured = os.environ.get(DATA01_RUNTIME_ROOT_ENV)
    if configured:
        return Path(configured).expanduser()
    if os.name == "nt":
        return Path(DATA01_EXTERNAL_RUNTIME_ROOT)
    raise Data01ValidationError(
        f"set {DATA01_RUNTIME_ROOT_ENV} outside Windows before writing DATA01 runtime assets"
    )


def build_acquisition_plan(
    registry: DatasetRegistry,
    *,
    restricted_terms_decision_sha256: str | None = None,
) -> dict[str, object]:
    datasets: list[dict[str, object]] = []
    for dataset in registry.datasets:
        authorized = True
        reason: str | None = None
        try:
            assert_acquisition_authorized(
                dataset,
                restricted_terms_decision_sha256=(
                    restricted_terms_decision_sha256
                    if dataset.dataset_id == "omnidocbench"
                    else None
                ),
            )
        except Data01ValidationError as exc:
            authorized = False
            reason = str(exc)
        datasets.append(
            {
                "dataset_id": dataset.dataset_id,
                "external_relative_path": dataset.external_relative_path,
                "network_download_authorized": authorized,
                "reason": reason,
                "revision_or_release": dataset.revision_or_release,
                "expected_file_count": dataset.expected_file_count,
                "expected_size_bytes": dataset.expected_size_bytes,
                "license_decision": dataset.license_decision,
                "public_artifact_allowed": dataset.public_artifact_allowed,
            }
        )
    return {
        "schema_version": "kernel_p_phase6_data01_plan_v1",
        "gate_id": registry.gate_id,
        "external_runtime_root": registry.external_runtime_root,
        "datasets": datasets,
        "quality_authority_claimed": False,
        "corpora_acquired_claimed": False,
    }


def build_file_manifest_payload(
    dataset: DatasetEntry, files: Sequence[RemoteFile]
) -> dict[str, object]:
    validate_declared_file_manifest(dataset, files)
    return {
        "schema_version": DATA01_FILE_MANIFEST_SCHEMA_VERSION,
        "dataset_id": dataset.dataset_id,
        "revision_or_release": dataset.revision_or_release,
        "file_manifest_sha256": remote_manifest_sha256(files),
        "files": [
            {"path": item.path, "size": item.size, "sha256": item.sha256}
            for item in sorted(files, key=lambda item: item.path)
        ],
    }


def build_acquisition_manifest_payload(
    dataset: DatasetEntry,
    files: Sequence[RemoteFile],
    *,
    retrieved_at: datetime,
    restricted_terms_decision_sha256: str | None = None,
) -> dict[str, object]:
    if retrieved_at.tzinfo is None:
        raise Data01ValidationError("retrieved_at must be timezone-aware")
    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    validate_declared_file_manifest(dataset, files)
    restricted_terms_acknowledged = (
        dataset.license_decision == "restricted_internal_research"
        and restricted_terms_decision_sha256 is not None
    )
    return {
        "schema_version": DATA01_ACQUISITION_MANIFEST_SCHEMA_VERSION,
        "dataset_id": dataset.dataset_id,
        "dataset_family": dataset.dataset_family,
        "source_url": dataset.source_url,
        "repository_id": dataset.repository_id,
        "revision_or_release": dataset.revision_or_release,
        "retrieved_at": retrieved_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "license_id": dataset.license_id,
        "license_source": dataset.license_source,
        "license_decision": dataset.license_decision,
        "license_notice": dataset.license_notice,
        "redistribution_allowed": dataset.redistribution_allowed,
        "commercial_use_allowed": dataset.commercial_use_allowed,
        "restricted_terms_acknowledged": restricted_terms_acknowledged,
        "restricted_terms_decision_sha256": restricted_terms_decision_sha256,
        "splits": list(dataset.splits),
        "selection_filter": list(dataset.selection_filter),
        "expected_file_count": dataset.expected_file_count,
        "expected_size_bytes": dataset.expected_size_bytes,
        "file_manifest_sha256": dataset.file_manifest_sha256,
        "adapter_version": dataset.adapter_version,
        "ground_truth_format": list(dataset.ground_truth_format),
        "pii_or_sensitive_data_policy": dataset.pii_or_sensitive_data_policy,
        "known_contamination": list(dataset.known_contamination),
        "intended_metrics": list(dataset.intended_metrics),
        "prohibited_uses": list(dataset.prohibited_uses),
        "adapter_truth_policy": dataset.adapter_truth_policy,
        "public_artifact_allowed": dataset.public_artifact_allowed,
        "quality_authority_claimed": False,
    }


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _dataset_acquisition_lock_path(*, parent: Path, dataset_id: str) -> Path:
    return parent / f".{dataset_id}.acquisition.lock"


@contextmanager
def _exclusive_dataset_acquisition_lock(
    *,
    parent: Path,
    dataset_id: str,
) -> Iterator[None]:
    lock_path = _dataset_acquisition_lock_path(
        parent=parent,
        dataset_id=dataset_id,
    )
    flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_BINARY", 0)
    try:
        descriptor = os.open(lock_path, flags, 0o600)
    except FileExistsError as exc:
        raise Data01ValidationError(
            f"DATA01 acquisition lock already exists for {dataset_id}; "
            "another acquisition is active or stale lock recovery is required"
        ) from exc
    except OSError as exc:
        raise Data01ValidationError(
            f"DATA01 acquisition lock cannot be created for {dataset_id}"
        ) from exc
    stream: BinaryIO | None = None
    lock_stat: os.stat_result | None = None
    try:
        stream = cast("BinaryIO", os.fdopen(descriptor, "w+b"))
        lock_stat = os.fstat(stream.fileno())
        if not stat.S_ISREG(lock_stat.st_mode):
            raise Data01ValidationError(
                f"DATA01 acquisition lock must be a regular file for {dataset_id}"
            )
        _assert_open_file_path_identity(
            lock_path,
            opened_stat=lock_stat,
            label="DATA01 acquisition lock",
        )
        stream.write(
            _canonical_json_bytes(
                {
                    "schema_version": "kernel_p_phase6_data01_acquisition_lock_v1",
                    "dataset_id": dataset_id,
                    "pid": os.getpid(),
                }
            )
        )
        stream.flush()
        os.fsync(stream.fileno())
        lock_stat = os.fstat(stream.fileno())
        _assert_open_file_path_identity(
            lock_path,
            opened_stat=lock_stat,
            label="DATA01 acquisition lock",
        )
    except Exception:
        if stream is None:
            os.close(descriptor)
        else:
            stream.close()
        with suppress(OSError):
            lock_path.unlink(missing_ok=True)
        raise

    try:
        yield
    finally:
        cleanup_error: Data01ValidationError | None = None
        try:
            final_stat = os.fstat(stream.fileno())
            if _stable_stat_facts(final_stat) != _stable_stat_facts(lock_stat):
                raise Data01ValidationError(
                    f"DATA01 acquisition lock changed while held for {dataset_id}"
                )
            _assert_open_file_path_identity(
                lock_path,
                opened_stat=final_stat,
                label="DATA01 acquisition lock",
            )
        except Data01ValidationError as exc:
            cleanup_error = exc
        finally:
            stream.close()
        if cleanup_error is not None:
            raise cleanup_error
        try:
            lock_path.unlink()
        except OSError as exc:
            raise Data01ValidationError(
                f"DATA01 acquisition lock cannot be released for {dataset_id}"
            ) from exc


def _open_atomic_mutation_file(target: Path) -> tuple[Path, BinaryIO]:
    try:
        descriptor, raw_path = tempfile.mkstemp(
            prefix=f".{target.name}.data01-write-",
            dir=target.parent,
        )
    except OSError as exc:
        raise Data01ValidationError(
            f"DATA01 mutation file cannot be created: {target.name}"
        ) from exc
    work_path = Path(raw_path)
    stream: BinaryIO | None = None
    try:
        stream = cast("BinaryIO", os.fdopen(descriptor, "w+b"))
        opened_stat = os.fstat(stream.fileno())
        if not stat.S_ISREG(opened_stat.st_mode):
            raise Data01ValidationError(
                f"DATA01 mutation file must be a regular file: {target.name}"
            )
        _assert_open_file_path_identity(
            work_path,
            opened_stat=opened_stat,
            label="DATA01 mutation file",
        )
        return work_path, stream
    except Exception:
        if stream is None:
            os.close(descriptor)
        else:
            stream.close()
        work_path.unlink(missing_ok=True)
        raise


def _assert_mutation_target_unchanged(
    target: Path,
    *,
    expected_stat: os.stat_result | None,
) -> None:
    target_exists = target.exists() or _is_link_like(target)
    if expected_stat is None:
        if target_exists:
            raise Data01ValidationError(
                f"DATA01 mutation target appeared before promotion: {target.name}"
            )
        return
    try:
        target_stat = target.lstat()
    except OSError as exc:
        raise Data01ValidationError(
            f"DATA01 mutation target cannot be re-inspected: {target.name}"
        ) from exc
    if (
        _is_link_like(target)
        or not stat.S_ISREG(target_stat.st_mode)
        or not os.path.samestat(target_stat, expected_stat)
        or target_stat.st_size != expected_stat.st_size
        or target_stat.st_mtime_ns != expected_stat.st_mtime_ns
    ):
        raise Data01ValidationError(
            f"DATA01 mutation target changed before promotion: {target.name}"
        )


def _promote_atomic_mutation_file(
    *,
    work_path: Path,
    stream: BinaryIO,
    target: Path,
    expected_size: int,
    expected_target_stat: os.stat_result | None,
) -> None:
    stream.flush()
    os.fsync(stream.fileno())
    final_stat = os.fstat(stream.fileno())
    if final_stat.st_size != expected_size:
        raise Data01ValidationError(f"DATA01 mutation file size drifted: {target.name}")
    _assert_open_file_path_identity(
        work_path,
        opened_stat=final_stat,
        label="DATA01 mutation file",
    )
    stream.close()
    _assert_mutation_target_unchanged(
        target,
        expected_stat=expected_target_stat,
    )
    work_path.replace(target)
    promoted_stat = _assert_single_link_regular_path(
        target,
        label="DATA01 promoted mutation file",
    )
    if promoted_stat.st_size != expected_size:
        raise Data01ValidationError(f"DATA01 promoted file size drifted: {target.name}")


def _cleanup_atomic_mutation_file(work_path: Path, stream: BinaryIO) -> None:
    try:
        if not stream.closed:
            stream.close()
        work_path.unlink(missing_ok=True)
    except OSError as exc:
        raise Data01ValidationError(
            f"DATA01 mutation file cannot be cleaned up: {work_path.name}"
        ) from exc


def _write_control_file_bytes(path: Path, payload: bytes) -> None:
    target_exists = path.exists() or _is_link_like(path)
    if target_exists and _is_link_like(path):
        raise Data01ValidationError(f"DATA01 control file must not be a link: {path.name}")
    expected_target_stat = (
        _assert_single_link_regular_path(
            path,
            label="DATA01 control file",
        )
        if target_exists
        else None
    )
    work_path, stream = _open_atomic_mutation_file(path)
    try:
        stream.write(payload)
        _promote_atomic_mutation_file(
            work_path=work_path,
            stream=stream,
            target=path,
            expected_size=len(payload),
            expected_target_stat=expected_target_stat,
        )
    except Data01ValidationError:
        _cleanup_atomic_mutation_file(work_path, stream)
        raise
    except OSError as exc:
        _cleanup_atomic_mutation_file(work_path, stream)
        raise Data01ValidationError(f"DATA01 control file cannot be written: {path.name}") from exc


def _download_staging_root(*, target: Path, expected: RemoteFile) -> tuple[Path, tuple[str, ...]]:
    normalized = _safe_relative_path(expected.path, label="DATA01 download path")
    parts = PurePosixPath(normalized).parts
    staging = target
    for _ in parts:
        staging = staging.parent
    if staging.joinpath(*parts) != target:
        raise Data01ValidationError(f"DATA01 download target drifted: {expected.path}")
    return staging, parts


def _assert_download_path_components(*, staging: Path, parts: Sequence[str]) -> None:
    current = staging
    try:
        if _is_link_like(current) or not current.is_dir():
            raise Data01ValidationError("DATA01 download staging must be a regular directory")
        for part in parts[:-1]:
            current /= part
            if _is_link_like(current) or not current.is_dir():
                raise Data01ValidationError(
                    f"DATA01 download parent is not a regular directory: {current}"
                )
    except Data01ValidationError:
        raise
    except OSError as exc:
        raise Data01ValidationError("DATA01 download path cannot be inspected") from exc


def _download_remote_file_once(
    *,
    url: str,
    target: Path,
    expected: RemoteFile,
    timeout_seconds: float,
) -> None:
    staging, parts = _download_staging_root(target=target, expected=expected)
    _assert_download_path_components(staging=staging, parts=parts)
    digest = hashlib.sha256()
    size = 0
    work_path: Path | None = None
    work_stream: BinaryIO | None = None
    expected_target_stat: os.stat_result | None = None
    target_exists = target.exists() or _is_link_like(target)
    if target_exists and _is_link_like(target):
        raise Data01ValidationError(
            f"partial DATA01 download is not a regular file: {expected.path}"
        )
    try:
        if target_exists:
            with target.open("rb") as source_stream:
                opened_stat = os.fstat(source_stream.fileno())
                if not stat.S_ISREG(opened_stat.st_mode):
                    raise Data01ValidationError(
                        f"partial DATA01 download is not a regular file: {expected.path}"
                    )
                _assert_open_file_path_identity(
                    target,
                    opened_stat=opened_stat,
                    label="partial DATA01 download",
                )
                if opened_stat.st_size > expected.size:
                    raise _InvalidDownloadedFileError(
                        f"partial DATA01 download exceeds declared size: {expected.path}"
                    )
                if opened_stat.st_size < expected.size:
                    work_path, work_stream = _open_atomic_mutation_file(target)
                while chunk := source_stream.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > expected.size:
                        raise _InvalidDownloadedFileError(
                            f"partial DATA01 download exceeds declared size: {expected.path}"
                        )
                    digest.update(chunk)
                    if work_stream is not None:
                        work_stream.write(chunk)
                inspected_stat = os.fstat(source_stream.fileno())
                if _stable_stat_facts(inspected_stat) != _stable_stat_facts(opened_stat):
                    raise Data01ValidationError(
                        f"partial DATA01 download changed while hashing: {expected.path}"
                    )
                _assert_open_file_path_identity(
                    target,
                    opened_stat=inspected_stat,
                    label="partial DATA01 download",
                )
                expected_target_stat = inspected_stat
                if size == expected.size:
                    if digest.hexdigest() != expected.sha256:
                        raise _InvalidDownloadedFileError(
                            f"downloaded file hash/size drift: {expected.path}"
                        )
                    return
        else:
            work_path, work_stream = _open_atomic_mutation_file(target)

        if work_path is None or work_stream is None:
            raise AssertionError("DATA01 partial mutation file was not initialized")

        headers = {"User-Agent": "Zephyr-DATA01/1"}
        if size:
            headers["Range"] = f"bytes={size}-"
        request = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
                resolved_url = cast("str", response.geturl())
                if urllib.parse.urlsplit(resolved_url).scheme != "https":
                    raise Data01ValidationError(
                        f"DATA01 download redirected to a non-HTTPS URL: {expected.path}"
                    )
                remaining_size = expected.size - size
                content_length = response.headers.get("Content-Length")
                if content_length is not None and int(content_length) != remaining_size:
                    raise Data01ValidationError(
                        f"upstream Content-Length drift for {expected.path}: {content_length}"
                    )
                if size:
                    status = response.getcode()
                    expected_content_range = f"bytes {size}-{expected.size - 1}/{expected.size}"
                    if (
                        status != 206
                        or response.headers.get("Content-Range") != expected_content_range
                    ):
                        raise Data01ValidationError(
                            f"upstream rejected strict range resume for {expected.path}"
                        )
                while chunk := response.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > expected.size:
                        raise _InvalidDownloadedFileError(
                            f"upstream payload exceeds declared size: {expected.path}"
                        )
                    digest.update(chunk)
                    work_stream.write(chunk)
        finally:
            _promote_atomic_mutation_file(
                work_path=work_path,
                stream=work_stream,
                target=target,
                expected_size=size,
                expected_target_stat=expected_target_stat,
            )
        _assert_download_path_components(staging=staging, parts=parts)
    except Data01ValidationError:
        raise
    except urllib.error.HTTPError as exc:
        if exc.code in {408, 425, 429} or 500 <= exc.code <= 599:
            raise _RetryableDownloadError(
                f"retryable HTTP status {exc.code}: {expected.path}"
            ) from exc
        raise Data01ValidationError(
            f"DATA01 download returned HTTP status {exc.code}: {expected.path}"
        ) from exc
    except (OSError, urllib.error.URLError) as exc:
        raise _RetryableDownloadError(f"transient download failure: {expected.path}") from exc
    except ValueError as exc:
        raise Data01ValidationError(f"invalid download response: {expected.path}") from exc
    finally:
        if work_path is not None and work_stream is not None:
            _cleanup_atomic_mutation_file(work_path, work_stream)
    if size != expected.size:
        raise _RetryableDownloadError(f"truncated download: {expected.path}")
    if digest.hexdigest() != expected.sha256:
        raise _InvalidDownloadedFileError(f"downloaded file hash/size drift: {expected.path}")


def _download_remote_file(
    *,
    url: str,
    target: Path,
    expected: RemoteFile,
    timeout_seconds: float,
    preserve_partial: bool = False,
) -> None:
    for attempt in range(1, _DOWNLOAD_MAX_ATTEMPTS + 1):
        try:
            _download_remote_file_once(
                url=url,
                target=target,
                expected=expected,
                timeout_seconds=timeout_seconds,
            )
            return
        except _RetryableDownloadError as exc:
            if not preserve_partial:
                _remove_partial_download(target=target, expected=expected)
            if attempt == _DOWNLOAD_MAX_ATTEMPTS:
                raise Data01ValidationError(
                    f"DATA01 download failed after {attempt} attempts: {expected.path}"
                ) from exc
            time.sleep(_DOWNLOAD_RETRY_DELAYS_SECONDS[attempt - 1])
        except _InvalidDownloadedFileError:
            _remove_partial_download(target=target, expected=expected)
            raise
        except Data01ValidationError:
            if not preserve_partial:
                _remove_partial_download(target=target, expected=expected)
            raise
    raise AssertionError("unreachable DATA01 download retry state")


def _remove_partial_download(*, target: Path, expected: RemoteFile) -> None:
    try:
        target.unlink(missing_ok=True)
    except OSError as exc:
        raise Data01ValidationError(
            f"cannot remove invalid DATA01 download: {expected.path}"
        ) from exc


def _validate_external_runtime_root(runtime_root: Path) -> None:
    if os.name != "nt":
        raise Data01ValidationError(
            "DATA01 external writes are authorized only on the Windows E: runtime plane"
        )
    expected = Path(DATA01_EXTERNAL_RUNTIME_ROOT).resolve(strict=False)
    actual = runtime_root.resolve(strict=False)
    if actual != expected:
        raise Data01ValidationError(
            f"DATA01 runtime root must be exactly {DATA01_EXTERNAL_RUNTIME_ROOT}"
        )
    repository_root = DATA01_REPOSITORY_ROOT.resolve(strict=True)
    try:
        actual.relative_to(repository_root)
    except ValueError:
        return
    raise Data01ValidationError("DATA01 runtime assets must not be written inside the repository")


def _resolve_dataset_destination(*, runtime_root: Path, dataset: DatasetEntry) -> Path:
    _validate_external_runtime_root(runtime_root)
    if _is_link_like(runtime_root):
        raise Data01ValidationError("DATA01 runtime root must not be a symlink or junction")
    runtime_root.mkdir(parents=True, exist_ok=True)
    resolved_root = runtime_root.resolve(strict=True)
    destination = resolved_root.joinpath(*PurePosixPath(dataset.external_relative_path).parts)
    resolved_destination = destination.resolve(strict=False)
    try:
        resolved_destination.relative_to(resolved_root)
    except ValueError as exc:
        raise Data01ValidationError("DATA01 dataset destination escapes the runtime root") from exc
    return resolved_destination


def _required_acquisition_free_bytes(
    dataset: DatasetEntry,
    *,
    staged_data_bytes: int = 0,
    copy_on_write_reserve_bytes: int = 0,
) -> int:
    if dataset.expected_size_bytes is None:
        raise Data01ValidationError(
            f"{dataset.dataset_id} has no declared size for acquisition capacity planning"
        )
    if staged_data_bytes < 0 or staged_data_bytes > dataset.expected_size_bytes:
        raise Data01ValidationError(
            f"{dataset.dataset_id} resumable staging size exceeds the declared corpus size"
        )
    if copy_on_write_reserve_bytes < 0 or copy_on_write_reserve_bytes > dataset.expected_size_bytes:
        raise Data01ValidationError(
            f"{dataset.dataset_id} copy-on-write reserve exceeds the declared corpus size"
        )
    proportional_headroom = dataset.expected_size_bytes // 20
    headroom = max(
        _MIN_ACQUISITION_FREE_HEADROOM_BYTES,
        min(_MAX_ACQUISITION_FREE_HEADROOM_BYTES, proportional_headroom),
    )
    return dataset.expected_size_bytes - staged_data_bytes + copy_on_write_reserve_bytes + headroom


def _assert_acquisition_capacity(
    *,
    parent: Path,
    dataset: DatasetEntry,
    staged_data_bytes: int = 0,
    copy_on_write_reserve_bytes: int = 0,
) -> None:
    try:
        free_bytes = shutil.disk_usage(parent).free
    except OSError as exc:
        raise Data01ValidationError("DATA01 acquisition disk capacity cannot be inspected") from exc
    required_bytes = _required_acquisition_free_bytes(
        dataset,
        staged_data_bytes=staged_data_bytes,
        copy_on_write_reserve_bytes=copy_on_write_reserve_bytes,
    )
    if free_bytes < required_bytes:
        raise Data01ValidationError(
            f"insufficient free space for {dataset.dataset_id} acquisition: "
            f"{free_bytes} available, {required_bytes} required"
        )


def _find_acquisition_staging(*, parent: Path, dataset_id: str) -> tuple[Path, ...]:
    try:
        return tuple(sorted(parent.glob(f".{dataset_id}.data01-*")))
    except OSError as exc:
        raise Data01ValidationError("DATA01 acquisition staging paths cannot be inspected") from exc


def _resumable_selection_paths(dataset: DatasetEntry) -> tuple[str, ...]:
    if dataset.dataset_id not in _RESUMABLE_HUGGINGFACE_DATASET_IDS:
        raise Data01ValidationError(f"DATA01 resume is not authorized for {dataset.dataset_id}")
    _validate_pubtables_resumable_authority(dataset)
    paths: list[str] = []
    for pattern in dataset.manifest_source.include_patterns:
        if any(character in pattern for character in "*?["):
            raise Data01ValidationError(f"{dataset.dataset_id} resume requires exact include paths")
        path = _safe_relative_path(
            pattern,
            label=f"{dataset.dataset_id} resumable selection path",
        )
        if not _matches_selection(path, dataset.manifest_source):
            raise Data01ValidationError(
                f"{dataset.dataset_id} resumable include/exclude selection conflicts: {path}"
            )
        paths.append(path)
    if dataset.expected_file_count is None or len(paths) != dataset.expected_file_count:
        raise Data01ValidationError(f"{dataset.dataset_id} resumable selection count drifted")
    path_keys = {path.casefold() for path in paths}
    if len(path_keys) != len(paths):
        raise Data01ValidationError(
            f"{dataset.dataset_id} resumable selection contains case collisions"
        )
    return tuple(paths)


def _inspect_resumable_acquisition_staging(
    staging: Path,
    *,
    expected_files: Mapping[str, int | None],
    expected_total_size: int,
) -> _ResumableStagingFacts:
    try:
        invalid_root = _is_link_like(staging) or not staging.is_dir()
        root_stat = staging.lstat()
    except OSError as exc:
        raise Data01ValidationError("DATA01 resumable staging cannot be inspected") from exc
    if invalid_root or not stat.S_ISDIR(root_stat.st_mode):
        raise Data01ValidationError("DATA01 resumable staging must be a regular directory")

    expected: dict[str, tuple[str, int | None]] = {}
    for raw_path, expected_size in expected_files.items():
        path = _safe_relative_path(raw_path, label="resumable acquisition manifest path")
        path_key = path.casefold()
        previous = expected.setdefault(path_key, (path, expected_size))
        if previous != (path, expected_size):
            raise Data01ValidationError(
                f"resumable acquisition manifest contains a case collision: {path}"
            )
    controls = {path.casefold(): path for path in _ACQUISITION_CONTROL_FILES}
    if set(expected) & set(controls):
        raise Data01ValidationError("resumable acquisition data paths overlap control paths")
    expected_directories = _manifest_parent_directories(
        tuple(path for path, _ in expected.values()) + tuple(_ACQUISITION_CONTROL_FILES),
        label="resumable acquisition manifest",
    )
    max_nodes = len(expected) + len(controls) + len(expected_directories)
    seen_nodes: set[str] = set()
    pending_directories = [staging]
    observed_nodes = 0
    staged_data_bytes = 0
    largest_partial_bytes = 0
    while pending_directories:
        current_directory = pending_directories.pop()
        try:
            with os.scandir(current_directory) as entries:
                for entry in entries:
                    observed_nodes += 1
                    if observed_nodes > max_nodes:
                        raise Data01ValidationError(
                            "DATA01 resumable staging exceeds its manifest-derived node limit"
                        )
                    entry_path = Path(entry.path)
                    relative = _safe_relative_path(
                        entry_path.relative_to(staging).as_posix(),
                        label="resumable acquisition path",
                    )
                    path_key = relative.casefold()
                    if path_key in seen_nodes:
                        raise Data01ValidationError(
                            f"DATA01 resumable staging contains a case collision: {relative}"
                        )
                    seen_nodes.add(path_key)
                    if _is_link_like(entry_path):
                        raise Data01ValidationError(
                            f"DATA01 resumable staging contains a symlink or junction: {relative}"
                        )
                    entry_stat = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(entry_stat.st_mode):
                        if path_key not in expected_directories:
                            raise Data01ValidationError(
                                f"DATA01 resumable staging contains an unexpected directory: "
                                f"{relative}"
                            )
                        pending_directories.append(entry_path)
                        continue
                    if not stat.S_ISREG(entry_stat.st_mode):
                        raise Data01ValidationError(
                            f"DATA01 resumable staging contains a non-regular file: {relative}"
                        )
                    entry_stat = _assert_single_link_regular_path(
                        entry_path,
                        label="DATA01 resumable staging file",
                    )
                    if path_key in controls:
                        if entry_stat.st_size > _MAX_REGISTRY_BYTES:
                            raise Data01ValidationError(
                                f"DATA01 resumable control file is oversized: {relative}"
                            )
                        continue
                    if path_key not in expected:
                        raise Data01ValidationError(
                            f"DATA01 resumable staging contains an unexpected file: {relative}"
                        )
                    expected_size = expected[path_key][1]
                    if expected_size is not None and entry_stat.st_size > expected_size:
                        raise Data01ValidationError(
                            f"DATA01 resumable staging file exceeds declared size: {relative}"
                        )
                    if expected_size is None or entry_stat.st_size < expected_size:
                        largest_partial_bytes = max(
                            largest_partial_bytes,
                            entry_stat.st_size,
                        )
                    staged_data_bytes += entry_stat.st_size
                    if staged_data_bytes > expected_total_size:
                        raise Data01ValidationError(
                            "DATA01 resumable staging exceeds the declared corpus size"
                        )
        except Data01ValidationError:
            raise
        except OSError as exc:
            raise Data01ValidationError(
                f"DATA01 resumable staging directory cannot be inspected: {current_directory}"
            ) from exc
    try:
        final_root_stat = staging.lstat()
    except OSError as exc:
        raise Data01ValidationError("DATA01 resumable staging cannot be re-inspected") from exc
    if (
        _is_link_like(staging)
        or not stat.S_ISDIR(final_root_stat.st_mode)
        or not os.path.samestat(root_stat, final_root_stat)
    ):
        raise Data01ValidationError("DATA01 resumable staging identity drifted")
    return _ResumableStagingFacts(
        staged_data_bytes=staged_data_bytes,
        largest_partial_bytes=largest_partial_bytes,
    )


def _validate_resumable_acquisition_staging_before_network(
    staging: Path,
    dataset: DatasetEntry,
) -> _ResumableStagingFacts:
    expected_size = dataset.expected_size_bytes
    if expected_size is None:
        raise Data01ValidationError(
            f"{dataset.dataset_id} has no declared size for resumable staging"
        )
    return _inspect_resumable_acquisition_staging(
        staging,
        expected_files=dict.fromkeys(_resumable_selection_paths(dataset)),
        expected_total_size=expected_size,
    )


def _validate_resumable_acquisition_staging(
    staging: Path,
    files: Sequence[RemoteFile],
    *,
    expected_total_size: int,
) -> _ResumableStagingFacts:
    return _inspect_resumable_acquisition_staging(
        staging,
        expected_files={item.path: item.size for item in files},
        expected_total_size=expected_total_size,
    )


def _validate_pubtables_resumable_authority(dataset: DatasetEntry) -> None:
    trusted = load_data01_registry().by_id("pubtables1m")
    if dataset != trusted:
        raise Data01ValidationError(
            "PubTables-1M resumable acquisition facts drifted from the trusted DATA01 registry"
        )


def _validate_cord_acquisition_authority(dataset: DatasetEntry) -> None:
    trusted = load_data01_registry().by_id("cord-v2")
    if dataset != trusted:
        raise Data01ValidationError(
            "CORD v2 acquisition facts drifted from the trusted DATA01 registry"
        )


def acquire_huggingface_dataset(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    restricted_terms_decision_sha256: str | None = None,
    timeout_seconds: float = 300.0,
    resume_acquisition: bool = False,
) -> Path:
    """Download one authorized pinned HF selection into the external runtime plane."""

    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    source = dataset.manifest_source
    if source.kind != "huggingface_revision" or source.download_base_url is None:
        raise Data01ValidationError(
            f"{dataset.dataset_id} has no authorized pinned Hugging Face acquisition path"
        )
    resumable = dataset.dataset_id in _RESUMABLE_HUGGINGFACE_DATASET_IDS
    if resume_acquisition and not resumable:
        raise Data01ValidationError(f"DATA01 resume is not authorized for {dataset.dataset_id}")
    if resumable:
        _validate_pubtables_resumable_authority(dataset)
    elif dataset.dataset_id == "cord-v2":
        _validate_cord_acquisition_authority(dataset)
    destination = _resolve_dataset_destination(runtime_root=runtime_root, dataset=dataset)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with _exclusive_dataset_acquisition_lock(
        parent=destination.parent,
        dataset_id=dataset.dataset_id,
    ):
        return _acquire_huggingface_dataset_locked(
            dataset=dataset,
            source=source,
            destination=destination,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
            timeout_seconds=timeout_seconds,
            resume_acquisition=resume_acquisition,
            resumable=resumable,
        )


def _acquire_huggingface_dataset_locked(
    *,
    dataset: DatasetEntry,
    source: ManifestSource,
    destination: Path,
    restricted_terms_decision_sha256: str | None,
    timeout_seconds: float,
    resume_acquisition: bool,
    resumable: bool,
) -> Path:
    download_base_url = source.download_base_url
    if download_base_url is None:
        raise AssertionError("validated Hugging Face source lacks a download base URL")
    if destination.exists() or _is_link_like(destination):
        raise Data01ValidationError(
            f"DATA01 destination already exists; verify or remove it explicitly: {destination}"
        )
    staging_candidates = _find_acquisition_staging(
        parent=destination.parent,
        dataset_id=dataset.dataset_id,
    )
    if staging_candidates and not resume_acquisition:
        recovery = (
            "inspect it and use explicit resume or remove it before retrying"
            if resumable
            else "remove it before retrying"
        )
        raise Data01ValidationError(
            f"stale DATA01 acquisition staging exists for {dataset.dataset_id}; {recovery}"
        )
    if resume_acquisition and len(staging_candidates) != 1:
        raise Data01ValidationError(
            f"resume requires exactly one DATA01 staging directory for {dataset.dataset_id}"
        )
    staging_facts = _ResumableStagingFacts(
        staged_data_bytes=0,
        largest_partial_bytes=0,
    )
    if resume_acquisition:
        staging_facts = _validate_resumable_acquisition_staging_before_network(
            staging_candidates[0],
            dataset,
        )
    _assert_acquisition_capacity(
        parent=destination.parent,
        dataset=dataset,
        staged_data_bytes=staging_facts.staged_data_bytes,
        copy_on_write_reserve_bytes=staging_facts.largest_partial_bytes,
    )
    files = verify_huggingface_upstream(dataset, timeout_seconds=timeout_seconds)
    staging: Path | None = None
    if resume_acquisition:
        staging = staging_candidates[0]
        expected_total_size = dataset.expected_size_bytes
        if expected_total_size is None:
            raise Data01ValidationError(
                f"{dataset.dataset_id} has no declared size for resumable staging"
            )
        staging_facts = _validate_resumable_acquisition_staging(
            staging,
            files,
            expected_total_size=expected_total_size,
        )
    if resumable:
        _assert_acquisition_capacity(
            parent=destination.parent,
            dataset=dataset,
            staged_data_bytes=staging_facts.staged_data_bytes,
            copy_on_write_reserve_bytes=max(
                (file.size for file in files),
                default=0,
            ),
        )
    if staging is None:
        staging = Path(
            tempfile.mkdtemp(prefix=f".{dataset.dataset_id}.data01-", dir=destination.parent)
        )
    try:
        for expected in files:
            relative = PurePosixPath(expected.path)
            target = staging.joinpath(*relative.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            remote_path = urllib.parse.quote(expected.path, safe="/")
            url = f"{download_base_url.rstrip('/')}/{remote_path}?download=true"
            if resumable:
                _download_remote_file(
                    url=url,
                    target=target,
                    expected=expected,
                    timeout_seconds=timeout_seconds,
                    preserve_partial=True,
                )
            else:
                _download_remote_file(
                    url=url,
                    target=target,
                    expected=expected,
                    timeout_seconds=timeout_seconds,
                )
            if source.archive_limits is not None and (
                expected.path.endswith(".zip")
                or expected.path.endswith(".tar")
                or expected.path.endswith(".tar.gz")
                or expected.path.endswith(".tgz")
            ):
                inspect_archive_safely(target, limits=source.archive_limits)

        validate_acquired_files(
            staging,
            files,
            allowed_control_files=_ACQUISITION_CONTROL_FILES,
        )
        file_manifest = build_file_manifest_payload(dataset, files)
        acquisition_manifest = build_acquisition_manifest_payload(
            dataset,
            files,
            retrieved_at=datetime.now(UTC),
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
        )
        _write_control_file_bytes(
            staging / "file_manifest.json",
            _canonical_json_bytes(file_manifest),
        )
        _write_control_file_bytes(
            staging / "acquisition_manifest.json",
            _canonical_json_bytes(acquisition_manifest),
        )
        validate_acquired_files(
            staging,
            files,
            allowed_control_files=_ACQUISITION_CONTROL_FILES,
        )
        staging.replace(destination)
    except Exception:
        if not resumable:
            shutil.rmtree(staging, ignore_errors=True)
        raise
    return destination


def acquire_direct_archive_dataset(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    restricted_terms_decision_sha256: str | None = None,
    timeout_seconds: float = 300.0,
) -> Path:
    """Download one authorized direct archive with a pre-pinned SHA256."""

    assert_acquisition_authorized(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    source = dataset.manifest_source
    if (
        source.kind != "direct_archive"
        or source.archive_url is None
        or source.archive_name is None
        or source.archive_sha256 is None
        or dataset.expected_size_bytes is None
    ):
        raise Data01ValidationError(
            f"{dataset.dataset_id} has no authorized checksum-pinned direct archive"
        )
    expected = RemoteFile(
        path=source.archive_name,
        size=dataset.expected_size_bytes,
        sha256=source.archive_sha256,
    )
    validate_declared_file_manifest(dataset, (expected,))
    destination = _resolve_dataset_destination(runtime_root=runtime_root, dataset=dataset)
    if destination.exists() or _is_link_like(destination):
        raise Data01ValidationError(
            f"DATA01 destination already exists; verify or remove it explicitly: {destination}"
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(
        tempfile.mkdtemp(prefix=f".{dataset.dataset_id}.data01-", dir=destination.parent)
    )
    try:
        target = staging / source.archive_name
        _download_remote_file(
            url=source.archive_url,
            target=target,
            expected=expected,
            timeout_seconds=timeout_seconds,
        )
        if source.archive_limits is None:
            raise Data01ValidationError(
                f"{dataset.dataset_id} direct archive has no extraction safety limits"
            )
        inspect_archive_safely(target, limits=source.archive_limits)
        validate_acquired_files(staging, (expected,))
        (staging / "file_manifest.json").write_bytes(
            _canonical_json_bytes(build_file_manifest_payload(dataset, (expected,)))
        )
        (staging / "acquisition_manifest.json").write_bytes(
            _canonical_json_bytes(
                build_acquisition_manifest_payload(
                    dataset,
                    (expected,),
                    retrieved_at=datetime.now(UTC),
                    restricted_terms_decision_sha256=restricted_terms_decision_sha256,
                )
            )
        )
        validate_acquired_files(
            staging,
            (expected,),
            allowed_control_files=frozenset({"acquisition_manifest.json", "file_manifest.json"}),
        )
        staging.replace(destination)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return destination


def acquire_dataset(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    restricted_terms_decision_sha256: str | None = None,
    timeout_seconds: float = 300.0,
    resume_acquisition: bool = False,
) -> Path:
    _validate_restricted_terms_target(
        dataset,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
    )
    if dataset.dataset_id == "doclaynet":
        if resume_acquisition:
            raise Data01ValidationError(
                "DATA01 resume is authorized only for the PubTables-1M acquisition"
            )
        from zephyr_ingest.testing.kernel_p_phase6_doclaynet_acquisition import (
            acquire_doclaynet_selected_dataset_v1,
        )

        return acquire_doclaynet_selected_dataset_v1(
            dataset,
            runtime_root=runtime_root,
            timeout_seconds=timeout_seconds,
        ).destination
    if dataset.manifest_source.kind == "huggingface_revision":
        return acquire_huggingface_dataset(
            dataset,
            runtime_root=runtime_root,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
            timeout_seconds=timeout_seconds,
            resume_acquisition=resume_acquisition,
        )
    if resume_acquisition:
        raise Data01ValidationError(
            "DATA01 resume is authorized only for the PubTables-1M acquisition"
        )
    return acquire_direct_archive_dataset(
        dataset,
        runtime_root=runtime_root,
        restricted_terms_decision_sha256=restricted_terms_decision_sha256,
        timeout_seconds=timeout_seconds,
    )


def write_runtime_registry_snapshot(
    registry_path: Path,
    *,
    runtime_root: Path,
) -> Path:
    registry = load_data01_registry(registry_path)
    _validate_external_runtime_root(runtime_root)
    if _is_link_like(runtime_root):
        raise Data01ValidationError("DATA01 runtime root must not be a symlink or junction")
    target_dir = runtime_root / "registry"
    target_dir.mkdir(parents=True, exist_ok=True)
    if _is_link_like(target_dir):
        raise Data01ValidationError(
            "runtime DATA01 registry directory must not be a symlink or junction"
        )
    target = target_dir / "kernel_p_phase6_data01.json"
    if _is_link_like(registry_path):
        raise Data01ValidationError("repository DATA01 registry must not be a symlink or junction")
    try:
        source_bytes = registry_path.read_bytes()
    except OSError as exc:
        raise Data01ValidationError("repository DATA01 registry cannot be read") from exc
    if target.exists():
        try:
            drifted = _is_link_like(target) or target.read_bytes() != source_bytes
        except OSError as exc:
            raise Data01ValidationError("runtime DATA01 registry snapshot cannot be read") from exc
        if drifted:
            raise Data01ValidationError(
                "runtime DATA01 registry snapshot already exists with drift"
            )
        return target
    temporary = target.with_suffix(".json.tmp")
    if temporary.exists() or _is_link_like(temporary):
        raise Data01ValidationError("stale runtime DATA01 registry staging file exists")
    try:
        temporary.write_bytes(source_bytes)
        temporary.replace(target)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    loaded = load_data01_registry(target)
    if loaded != registry:
        raise Data01ValidationError("runtime DATA01 registry snapshot failed round-trip validation")
    return target


def rotate_runtime_registry_snapshot(
    registry_path: Path,
    *,
    runtime_root: Path,
    expected_existing_sha256: str,
) -> Path:
    if _SHA256_RE.fullmatch(expected_existing_sha256) is None:
        raise Data01ValidationError("expected runtime registry SHA256 must be lowercase SHA256")
    registry = load_data01_registry(registry_path)
    _validate_external_runtime_root(runtime_root)
    if _is_link_like(runtime_root):
        raise Data01ValidationError("DATA01 runtime root must not be a symlink or junction")
    target_dir = runtime_root / "registry"
    if _is_link_like(target_dir) or not target_dir.is_dir():
        raise Data01ValidationError("runtime DATA01 registry directory must be a regular directory")
    target = target_dir / "kernel_p_phase6_data01.json"
    if _is_link_like(target) or not target.is_file():
        raise Data01ValidationError("runtime DATA01 registry snapshot must be a regular file")
    if _is_link_like(registry_path):
        raise Data01ValidationError("repository DATA01 registry must not be a symlink or junction")
    try:
        source_bytes = registry_path.read_bytes()
        existing_bytes = target.read_bytes()
    except OSError as exc:
        raise Data01ValidationError("DATA01 registry rotation input cannot be read") from exc
    existing_sha256 = hashlib.sha256(existing_bytes).hexdigest()
    if existing_sha256 != expected_existing_sha256:
        raise Data01ValidationError(f"runtime DATA01 registry SHA256 drifted: {existing_sha256}")
    if existing_bytes == source_bytes:
        return target

    history_dir = target_dir / "history"
    history_dir.mkdir(exist_ok=True)
    if _is_link_like(history_dir) or not history_dir.is_dir():
        raise Data01ValidationError("runtime DATA01 registry history must be a regular directory")
    history = history_dir / f"kernel_p_phase6_data01.{existing_sha256}.json"
    if history.exists() or _is_link_like(history):
        if (
            _is_link_like(history)
            or not history.is_file()
            or history.read_bytes() != existing_bytes
        ):
            raise Data01ValidationError("runtime DATA01 registry history entry drifted")
    else:
        history_staging = history.with_suffix(".json.tmp")
        if history_staging.exists() or _is_link_like(history_staging):
            raise Data01ValidationError("stale runtime DATA01 history staging file exists")
        try:
            with history_staging.open("xb") as stream:
                stream.write(existing_bytes)
                stream.flush()
                os.fsync(stream.fileno())
            history_staging.replace(history)
        except Exception:
            history_staging.unlink(missing_ok=True)
            raise

    staging = target.with_suffix(".json.rotate.tmp")
    if staging.exists() or _is_link_like(staging):
        raise Data01ValidationError("stale runtime DATA01 rotation staging file exists")
    try:
        if _is_link_like(target) or target.read_bytes() != existing_bytes:
            raise Data01ValidationError("runtime DATA01 registry changed during rotation")
        with staging.open("xb") as stream:
            stream.write(source_bytes)
            stream.flush()
            os.fsync(stream.fileno())
        staging.replace(target)
    except Exception:
        staging.unlink(missing_ok=True)
        raise
    loaded = load_data01_registry(target)
    if loaded != registry:
        raise Data01ValidationError("rotated runtime DATA01 registry failed round-trip validation")
    return target


__all__ = [
    "ArchiveInspection",
    "ArchiveLimits",
    "DATA01_ACQUIRED_VERIFICATION_SCHEMA_VERSION",
    "DATA01_DEFAULT_REGISTRY_PATH",
    "DATA01_EXTERNAL_RUNTIME_ROOT",
    "DATA01_GATE_ID",
    "DATA01_RUNTIME_ROOT_ENV",
    "DOCLAYNET_CORE_ARCHIVE_NAME_V1",
    "DOCLAYNET_CORE_ARCHIVE_SIZE_V1",
    "DOCLAYNET_CORE_ARCHIVE_URL_V1",
    "DOCLAYNET_CORE_SOURCE_ETAG_V1",
    "DOCLAYNET_RELEASE_V1",
    "DOCLAYNET_SELECTOR_ADAPTER_VERSION",
    "DOCLAYNET_SOURCE_URL_V1",
    "OMNIDOCBENCH_EFFECTIVE_LICENSE_ID",
    "OMNIDOCBENCH_ACQUISITION_GATE_ID",
    "OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH",
    "OMNIDOCBENCH_ACQUISITION_RECEIPT_SCHEMA_VERSION",
    "OMNIDOCBENCH_METADATA_API_URL",
    "OMNIDOCBENCH_METADATA_CARD_DATA_STATUS",
    "OMNIDOCBENCH_REPOSITORY_ID",
    "OMNIDOCBENCH_REQUIRED_NOTICE_FRAGMENTS",
    "OMNIDOCBENCH_REVISION",
    "OMNIDOCBENCH_TERMS_DECISION_PATH",
    "OMNIDOCBENCH_TERMS_DECISION_SCHEMA_VERSION",
    "OMNIDOCBENCH_TERMS_GATE_ID",
    "OMNIDOCBENCH_TERMS_NONCLAIMS",
    "OMNIDOCBENCH_TERMS_SOURCE_SHA256",
    "OMNIDOCBENCH_TERMS_SOURCE_URL",
    "Data01ValidationError",
    "DatasetEntry",
    "DatasetRegistry",
    "ManifestSource",
    "OmniDocBenchTermsDecision",
    "RemoteFile",
    "assert_acquisition_authorized",
    "acquire_dataset",
    "acquire_direct_archive_dataset",
    "acquire_huggingface_dataset",
    "build_acquisition_manifest_payload",
    "build_acquisition_plan",
    "build_file_manifest_payload",
    "build_huggingface_file_manifest",
    "build_omnidocbench_acquisition_receipt_payload_v1",
    "default_runtime_root",
    "extract_archive_safely",
    "hash_file",
    "inspect_archive_safely",
    "inspect_open_zip_safely",
    "load_data01_registry",
    "load_omnidocbench_terms_decision_v1",
    "omnidocbench_terms_decision_sha256_v1",
    "remote_manifest_sha256",
    "rotate_runtime_registry_snapshot",
    "validate_acquired_files",
    "validate_declared_file_manifest",
    "validate_doclaynet_source_binding_v1",
    "validate_omnidocbench_terms_acknowledgement_v1",
    "verify_acquired_dataset_v1",
    "verify_materialized_dataset_at_path_v1",
    "verify_huggingface_upstream",
    "verify_omnidocbench_terms_upstream_v1",
    "write_runtime_registry_snapshot",
]

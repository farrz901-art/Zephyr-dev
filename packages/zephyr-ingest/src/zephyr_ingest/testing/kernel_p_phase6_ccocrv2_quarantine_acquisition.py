from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import shutil
import stat
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Final, Literal, Protocol, cast

from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_recovery_transaction import (
    CCOCRV2_RECOVERY_TRANSACTION_SCHEMA,
    Ccocrv2RecoveryJournalV2,
    Ccocrv2RecoveryTopology,
    Ccocrv2RecoveryTransactionError,
    Ccocrv2TransactionState,
    classify_ccocrv2_recovery_topology_v2,
    exclusive_ccocrv2_recovery_transaction_v2,
    is_ccocrv2_state_topology_compatible_v2,
    is_ccocrv2_transaction_transition_allowed_v2,
)
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_terms_selector import (
    P6_Q01_CCOCRV2_HF_REVISION,
    load_ccocrv2_terms_selector_v1,
)

P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_SCHEMA: Final[str] = (
    "kernel_p_phase6_ccocrv2_quarantine_acquisition_v1"
)
P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01"
)
P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_SCHEMA: Final[str] = (
    "kernel_p_phase6_ccocrv2_quarantine_authorization_v1"
)
P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01-HF01"
)
P6_Q01_CCOCRV2_REPO_ID: Final[str] = "Eioss/CC-OCR-V2"
P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT: Final[int] = 21_307
P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES: Final[int] = 5_189_952_242
P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256: Final[str] = (
    "debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16"
)
P6_Q01_CCOCRV2_QUARANTINE_ROOT_TEXT: Final[str] = (
    f"D:/Zephyr_Runtime-P/benchmarks/quarantine/ccocrv2/{P6_Q01_CCOCRV2_HF_REVISION}"
)
P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT: Final[str] = (
    f"D:/Zephyr_Runtime-P/cache/huggingface/ccocrv2/{P6_Q01_CCOCRV2_HF_REVISION}"
)
P6_Q01_CCOCRV2_QUARANTINE_ROOT: Final[Path] = Path(P6_Q01_CCOCRV2_QUARANTINE_ROOT_TEXT)
P6_Q01_CCOCRV2_HF_CACHE_ROOT: Final[Path] = Path(P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT)
P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ccocrv2_quarantine_policy.json"
)
P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ccocrv2_quarantine_acquisition_receipt.json"
)

_SHA1_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_MAX_INVENTORY_BYTES: Final[int] = 16_000_000
_MAX_AUTHORIZATION_BYTES: Final[int] = 32_000
_MAX_PROMOTION_STATE_BYTES: Final[int] = 4_096
_SELECTOR_EVIDENCE_SHA256: Final[str] = (
    "c143ed14cd3b908cad6806b8248c11ad0ffd84c2ca4f76709d44fd6ff195707d"
)
_AUTHORIZATION_EVIDENCE_SHA256: Final[str] = (
    "9e486f5cb0a6bb423cc3efe91f11760a63f52cf22165f6fdd6b9e7acf3834b69"
)
_AUTHORIZATION_KEYS: Final[frozenset[str]] = frozenset(
    {
        "authorization_scope",
        "benchmark_authority_authorized",
        "dataset_asset_rights_status",
        "evidence_sha256",
        "gate_id",
        "hf_cache_root",
        "internal_quarantine_acquisition_authorized",
        "provider_quality_promotion_authorized",
        "public_or_redistributable_acquisition_authorized",
        "quarantine_root",
        "redistribution_authorized",
        "release_authority_authorized",
        "repository_id",
        "revision_sha",
        "schema_version",
        "selector_evidence_sha256",
        "selector_gate_id",
        "source_grouping_status",
    }
)
_REPOSITORY_RECEIPT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "artifact_redistribution_authorized",
        "benchmark_authority_authorized",
        "corpus_file_count",
        "corpus_size_bytes",
        "dataset_asset_rights_status",
        "gate_id",
        "inventory_sha256",
        "provider_quality_promotion_authorized",
        "release_authority_authorized",
        "repository_id",
        "revision_sha",
        "schema_version",
        "source_grouping_status",
    }
)
_PROMOTION_STATE_KEYS: Final[frozenset[str]] = frozenset({"gate_id", "revision_sha", "state"})
_PROMOTION_STATES: Final[frozenset[str]] = frozenset({"prepared", "corpus_promoted"})
_TRANSACTION_JOURNAL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "gate_id",
        "revision_sha",
        "schema_version",
        "sequence",
        "state",
        "transaction_id",
    }
)


class Ccocrv2QuarantineAcquisitionError(ValueError):
    """Raised when the full pinned quarantine snapshot cannot be trusted."""


@dataclass(frozen=True, slots=True)
class Ccocrv2InternalEvaluationAuthorization:
    purpose: str
    authorization_evidence_sha256: str
    quarantine_root: Path
    hf_cache_root: Path
    unresolved_asset_rights_acknowledged: bool
    redistribution_prohibited: bool


@dataclass(frozen=True, slots=True)
class Ccocrv2RemoteFileV1:
    path: str
    size_bytes: int
    blob_id: str
    lfs_sha256: str | None


@dataclass(frozen=True, slots=True)
class Ccocrv2AcquisitionLayout:
    root: Path
    corpus_root: Path
    evidence_root: Path
    staging_corpus_root: Path
    staging_evidence_root: Path


@dataclass(frozen=True, slots=True)
class Ccocrv2AcquisitionVerification:
    corpus_file_count: int
    corpus_size_bytes: int
    inventory_sha256: str
    revision_sha: str


@dataclass(frozen=True, slots=True)
class Ccocrv2AcquisitionResult:
    layout: Ccocrv2AcquisitionLayout
    verification: Ccocrv2AcquisitionVerification
    repository_receipt: Mapping[str, object]


class _LfsInfoLike(Protocol):
    sha256: str


class _RepoFileLike(Protocol):
    path: str
    size: int
    blob_id: str
    lfs: _LfsInfoLike | None


class _HfApiLike(Protocol):
    def list_repo_tree(
        self,
        repo_id: str,
        path_in_repo: str | None = None,
        *,
        recursive: bool = False,
        expand: bool = False,
        revision: str | None = None,
        repo_type: str | None = None,
        token: str | bool | None = None,
    ) -> Iterable[object]: ...


class _HuggingFaceModuleLike(Protocol):
    HfApi: Callable[[], _HfApiLike]
    snapshot_download: Callable[..., str | list[object]]


class _HuggingFaceConstantsLike(Protocol):
    HF_HOME: str
    HF_HUB_CACHE: str
    HF_XET_CACHE: str


InventoryLoader = Callable[[], Sequence[Ccocrv2RemoteFileV1]]
SnapshotDownloader = Callable[[Path], Path]
FileReplacer = Callable[[Path, Path], None]
PromotionState = Literal["prepared", "corpus_promoted"]
PromotionMarkerOrigin = Literal["main_only", "partial_only", "transition_pair"]


@dataclass(frozen=True, slots=True)
class _PromotionRecoveryEvidence:
    origin: PromotionMarkerOrigin
    state: PromotionState


@dataclass(frozen=True, slots=True)
class _TransactionRecoveryEvidence:
    origin: PromotionMarkerOrigin
    journal: Ccocrv2RecoveryJournalV2


def default_ccocrv2_acquisition_layout_v1() -> Ccocrv2AcquisitionLayout:
    root = P6_Q01_CCOCRV2_QUARANTINE_ROOT
    return Ccocrv2AcquisitionLayout(
        root=root,
        corpus_root=root / "corpus",
        evidence_root=root / "evidence",
        staging_corpus_root=root / ".corpus.partial",
        staging_evidence_root=root / ".evidence.partial",
    )


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _authorization_expected_unsigned_v1() -> Mapping[str, object]:
    return {
        "authorization_scope": "full_pinned_revision_internal_quality_evaluation_only",
        "benchmark_authority_authorized": False,
        "dataset_asset_rights_status": "unresolved",
        "gate_id": P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
        "hf_cache_root": P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT,
        "internal_quarantine_acquisition_authorized": True,
        "provider_quality_promotion_authorized": False,
        "public_or_redistributable_acquisition_authorized": False,
        "quarantine_root": P6_Q01_CCOCRV2_QUARANTINE_ROOT_TEXT,
        "redistribution_authorized": False,
        "release_authority_authorized": False,
        "repository_id": P6_Q01_CCOCRV2_REPO_ID,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "schema_version": P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_SCHEMA,
        "selector_evidence_sha256": _SELECTOR_EVIDENCE_SHA256,
        "selector_gate_id": "Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01",
        "source_grouping_status": "unresolved",
    }


def load_ccocrv2_internal_quarantine_authorization_v1() -> Ccocrv2InternalEvaluationAuthorization:
    try:
        payload: object = json.loads(
            _read_bounded_regular(
                P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH,
                max_bytes=_MAX_AUTHORIZATION_BYTES,
            ),
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "quarantine authorization amendment cannot be loaded"
        ) from exc
    if type(payload) is not dict:
        raise Ccocrv2QuarantineAcquisitionError("quarantine authorization shape drifted")
    amendment = cast("dict[str, object]", payload)
    if frozenset(amendment) != _AUTHORIZATION_KEYS:
        raise Ccocrv2QuarantineAcquisitionError("quarantine authorization shape drifted")
    evidence = amendment.get("evidence_sha256")
    unsigned = dict(amendment)
    del unsigned["evidence_sha256"]
    expected = _authorization_expected_unsigned_v1()
    if (
        type(evidence) is not str
        or evidence != _AUTHORIZATION_EVIDENCE_SHA256
        or hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() != evidence
        or unsigned != expected
    ):
        raise Ccocrv2QuarantineAcquisitionError("quarantine authorization seal drifted")
    return Ccocrv2InternalEvaluationAuthorization(
        purpose="full_pinned_revision_internal_quality_evaluation_only",
        authorization_evidence_sha256=evidence,
        quarantine_root=P6_Q01_CCOCRV2_QUARANTINE_ROOT,
        hf_cache_root=P6_Q01_CCOCRV2_HF_CACHE_ROOT,
        unresolved_asset_rights_acknowledged=True,
        redistribution_prohibited=True,
    )


def internal_evaluation_authorization_v1() -> Ccocrv2InternalEvaluationAuthorization:
    """Load the sealed internal-quarantine amendment; callers cannot self-authorize."""

    return load_ccocrv2_internal_quarantine_authorization_v1()


def _inventory_row_value(item: Ccocrv2RemoteFileV1) -> Mapping[str, object]:
    return {
        "blob_id": item.blob_id,
        "lfs_sha256": item.lfs_sha256,
        "path": item.path,
        "size_bytes": item.size_bytes,
    }


def _inventory_bytes(items: Sequence[Ccocrv2RemoteFileV1]) -> bytes:
    return b"".join(_canonical_json_bytes(_inventory_row_value(item)) for item in items)


def canonical_ccocrv2_inventory_sha256_v1(
    items: Sequence[Ccocrv2RemoteFileV1],
) -> str:
    return hashlib.sha256(_inventory_bytes(items)).hexdigest()


def _validate_rel_path(value: str) -> str:
    if "\\" in value:
        raise Ccocrv2QuarantineAcquisitionError("inventory path uses a backslash")
    path = PurePosixPath(value)
    if not value or path.is_absolute() or ".." in path.parts or "." in path.parts:
        raise Ccocrv2QuarantineAcquisitionError("inventory path is unsafe")
    return path.as_posix()


def _validate_inventory(
    items: Sequence[Ccocrv2RemoteFileV1],
    *,
    expected_file_count: int | None = None,
    expected_size_bytes: int | None = None,
    expected_inventory_sha256: str | None = None,
) -> tuple[Ccocrv2RemoteFileV1, ...]:
    if expected_file_count is None:
        expected_file_count = P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT
    if expected_size_bytes is None:
        expected_size_bytes = P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES
    if expected_inventory_sha256 is None:
        expected_inventory_sha256 = P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256
    ordered = tuple(sorted(items, key=lambda item: item.path))
    if len(ordered) != expected_file_count:
        raise Ccocrv2QuarantineAcquisitionError("remote inventory file count drifted")
    if sum(item.size_bytes for item in ordered) != expected_size_bytes:
        raise Ccocrv2QuarantineAcquisitionError("remote inventory byte count drifted")
    seen: set[str] = set()
    for item in ordered:
        path = _validate_rel_path(item.path)
        if path in seen:
            raise Ccocrv2QuarantineAcquisitionError("remote inventory path is duplicated")
        seen.add(path)
        if item.size_bytes < 0 or _SHA1_RE.fullmatch(item.blob_id) is None:
            raise Ccocrv2QuarantineAcquisitionError("remote inventory identity drifted")
        if item.lfs_sha256 is not None and _SHA256_RE.fullmatch(item.lfs_sha256) is None:
            raise Ccocrv2QuarantineAcquisitionError("remote LFS identity drifted")
    if canonical_ccocrv2_inventory_sha256_v1(ordered) != expected_inventory_sha256:
        raise Ccocrv2QuarantineAcquisitionError("remote inventory digest drifted")
    return ordered


def _huggingface_module() -> _HuggingFaceModuleLike:
    try:
        module = importlib.import_module("huggingface_hub")
    except ImportError as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "huggingface_hub is required only for the authorized acquisition command"
        ) from exc
    return cast("_HuggingFaceModuleLike", module)


def _huggingface_constants_module() -> _HuggingFaceConstantsLike:
    try:
        module = importlib.import_module("huggingface_hub.constants")
    except ImportError as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "huggingface_hub constants are unavailable"
        ) from exc
    return cast("_HuggingFaceConstantsLike", module)


def load_pinned_remote_inventory_v1() -> tuple[Ccocrv2RemoteFileV1, ...]:
    module = _huggingface_module()
    entries = module.HfApi().list_repo_tree(
        P6_Q01_CCOCRV2_REPO_ID,
        recursive=True,
        expand=False,
        revision=P6_Q01_CCOCRV2_HF_REVISION,
        repo_type="dataset",
    )
    files: list[Ccocrv2RemoteFileV1] = []
    for value in entries:
        entry = cast("_RepoFileLike", value)
        if not all(
            (
                type(getattr(entry, "path", None)) is str,
                type(getattr(entry, "size", None)) is int,
                type(getattr(entry, "blob_id", None)) is str,
            )
        ):
            continue
        lfs = getattr(entry, "lfs", None)
        lfs_sha256 = None if lfs is None else getattr(lfs, "sha256", None)
        if lfs_sha256 is not None and type(lfs_sha256) is not str:
            raise Ccocrv2QuarantineAcquisitionError("remote LFS metadata is invalid")
        files.append(
            Ccocrv2RemoteFileV1(
                path=entry.path,
                size_bytes=entry.size,
                blob_id=entry.blob_id,
                lfs_sha256=lfs_sha256,
            )
        )
    return _validate_inventory(files)


def _download_full_pinned_snapshot_v1(
    target: Path,
    *,
    allow_test_target: bool,
) -> Path:
    if not allow_test_target:
        layout = default_ccocrv2_acquisition_layout_v1()
        _validate_layout(layout)
        if target.resolve(strict=False) != layout.staging_corpus_root.resolve(strict=False):
            raise Ccocrv2QuarantineAcquisitionError(
                "snapshot target is outside the authorized quarantine staging root"
            )
    _validate_huggingface_cache_plane()
    module = _huggingface_module()
    _validate_effective_huggingface_cache_plane(_huggingface_constants_module())
    result = module.snapshot_download(
        cache_dir=P6_Q01_CCOCRV2_HF_CACHE_ROOT / "hub",
        repo_id=P6_Q01_CCOCRV2_REPO_ID,
        repo_type="dataset",
        revision=P6_Q01_CCOCRV2_HF_REVISION,
        local_dir=target,
        max_workers=16,
    )
    if type(result) is not str:
        raise Ccocrv2QuarantineAcquisitionError("snapshot downloader returned an invalid path")
    resolved = Path(result).resolve(strict=True)
    if resolved != target.resolve(strict=True):
        raise Ccocrv2QuarantineAcquisitionError("snapshot downloader changed the target path")
    return resolved


def _download_authorized_full_pinned_snapshot_v1(target: Path) -> Path:
    return _download_full_pinned_snapshot_v1(target, allow_test_target=False)


def download_ccocrv2_full_pinned_snapshot_test_seam_v1(target: Path) -> Path:
    return _download_full_pinned_snapshot_v1(target, allow_test_target=True)


def download_ccocrv2_authorized_snapshot_test_seam_v1(target: Path) -> Path:
    return _download_authorized_full_pinned_snapshot_v1(target)


def _lstat_entry_or_none(path: Path, *, label: str) -> os.stat_result | None:
    try:
        return path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise Ccocrv2QuarantineAcquisitionError(f"{label} cannot be inspected") from exc


def _assert_plain_directory(path: Path, *, label: str, required: bool) -> None:
    info = _lstat_entry_or_none(path, label=label)
    if info is None:
        if required:
            raise Ccocrv2QuarantineAcquisitionError(f"{label} is missing")
        return
    if not stat.S_ISDIR(info.st_mode) or path.is_symlink() or path.is_junction():
        raise Ccocrv2QuarantineAcquisitionError(f"{label} must be a plain directory")


def _normalized_external_path(value: str) -> str:
    return value.replace("\\", "/").rstrip("/").casefold()


def _validate_huggingface_cache_plane() -> None:
    expected_home = _normalized_external_path(P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT)
    expected_xet = f"{expected_home}/xet"
    observed_home = _normalized_external_path(os.environ.get("HF_HOME", ""))
    observed_xet = _normalized_external_path(os.environ.get("HF_XET_CACHE", ""))
    if observed_home != expected_home or observed_xet != expected_xet:
        raise Ccocrv2QuarantineAcquisitionError(
            "HF_HOME and HF_XET_CACHE must use the authorized external D-drive cache plane"
        )
    cache_root = P6_Q01_CCOCRV2_HF_CACHE_ROOT.absolute()
    current = cache_root
    while current != current.parent:
        if current.exists() and (current.is_symlink() or current.is_junction()):
            raise Ccocrv2QuarantineAcquisitionError("Hugging Face cache plane traverses a link")
        current = current.parent
    _assert_plain_directory(cache_root, label="Hugging Face cache plane", required=False)


def _validate_effective_huggingface_cache_plane(
    constants: _HuggingFaceConstantsLike,
) -> None:
    expected_home = _normalized_external_path(P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT)
    expected = {
        "HF_HOME": expected_home,
        "HF_HUB_CACHE": f"{expected_home}/hub",
        "HF_XET_CACHE": f"{expected_home}/xet",
    }
    observed = {
        "HF_HOME": _normalized_external_path(constants.HF_HOME),
        "HF_HUB_CACHE": _normalized_external_path(constants.HF_HUB_CACHE),
        "HF_XET_CACHE": _normalized_external_path(constants.HF_XET_CACHE),
    }
    if observed != expected:
        raise Ccocrv2QuarantineAcquisitionError(
            "effective Hugging Face cache configuration was loaded before authorization"
        )


def _validate_layout(
    layout: Ccocrv2AcquisitionLayout,
    *,
    allow_test_layout: bool = False,
) -> None:
    lexical_root = layout.root.absolute()
    current = lexical_root
    while current != current.parent:
        if current.exists() and (current.is_symlink() or current.is_junction()):
            raise Ccocrv2QuarantineAcquisitionError("acquisition root traverses a link")
        current = current.parent
    root = layout.root.resolve(strict=False)
    expected = {
        "corpus": layout.corpus_root,
        "evidence": layout.evidence_root,
        ".corpus.partial": layout.staging_corpus_root,
        ".evidence.partial": layout.staging_evidence_root,
    }
    if any(path.resolve(strict=False) != root / name for name, path in expected.items()):
        raise Ccocrv2QuarantineAcquisitionError("acquisition layout drifted")
    authorized_root = P6_Q01_CCOCRV2_QUARANTINE_ROOT.resolve(strict=False)
    if not allow_test_layout and root != authorized_root:
        raise Ccocrv2QuarantineAcquisitionError(
            "acquisition root is outside the authorized external quarantine plane"
        )
    _assert_plain_directory(root, label="acquisition root", required=False)


def _validate_authorization(value: Ccocrv2InternalEvaluationAuthorization) -> None:
    expected = internal_evaluation_authorization_v1()
    if value != expected:
        raise Ccocrv2QuarantineAcquisitionError(
            "explicit unresolved-rights internal-evaluation authorization is required"
        )
    selector = load_ccocrv2_terms_selector_v1()
    terms = cast("Mapping[str, object]", selector["terms"])
    acquisition = cast("Mapping[str, object]", selector["acquisition"])
    if (
        terms.get("dataset_asset_license_status") != "unresolved"
        or terms.get("redistribution_authorized") is not False
        or acquisition.get("authorized") is not False
    ):
        raise Ccocrv2QuarantineAcquisitionError("terms-selector boundary drifted")


def _safe_open_regular(path: Path) -> tuple[BinaryIO, os.stat_result]:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    for name in ("O_CLOEXEC", "O_NOINHERIT", "O_NOFOLLOW", "O_NONBLOCK"):
        flag = getattr(os, name, None)
        if type(flag) is int:
            flags |= flag
    descriptor = os.open(path, flags)
    info = os.fstat(descriptor)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        os.close(descriptor)
        raise Ccocrv2QuarantineAcquisitionError("corpus entry is not a single-link regular file")
    return os.fdopen(descriptor, "rb"), info


def _hash_local_file(path: Path, item: Ccocrv2RemoteFileV1) -> None:
    stream, before = _safe_open_regular(path)
    sha256 = hashlib.sha256()
    git_blob = hashlib.sha1(usedforsecurity=False)
    git_blob.update(f"blob {item.size_bytes}\0".encode())
    with stream:
        while chunk := stream.read(1024 * 1024):
            sha256.update(chunk)
            git_blob.update(chunk)
        after = os.fstat(stream.fileno())
    if before.st_size != item.size_bytes:
        raise Ccocrv2QuarantineAcquisitionError(f"corpus file identity drifted: {item.path}")
    if after.st_size != before.st_size or after.st_mtime_ns != before.st_mtime_ns:
        raise Ccocrv2QuarantineAcquisitionError(f"corpus file changed while read: {item.path}")
    observed = sha256.hexdigest() if item.lfs_sha256 is not None else git_blob.hexdigest()
    expected = item.lfs_sha256 if item.lfs_sha256 is not None else item.blob_id
    if observed != expected:
        raise Ccocrv2QuarantineAcquisitionError(f"corpus file identity drifted: {item.path}")


def _scan_corpus(root: Path, *, allow_hf_metadata: bool = False) -> set[str]:
    _assert_plain_directory(root, label="corpus root", required=True)
    result: set[str] = set()
    for directory, names, files in os.walk(root, followlinks=False):
        directory_path = Path(directory)
        relative_directory = directory_path.relative_to(root)
        if allow_hf_metadata and relative_directory.parts[:2] == (
            ".cache",
            "huggingface",
        ):
            names[:] = []
            continue
        for name in names:
            child = directory_path / name
            if child.is_symlink() or child.is_junction():
                raise Ccocrv2QuarantineAcquisitionError("corpus directory contains a link")
        for name in files:
            path = directory_path / name
            relative = path.relative_to(root).as_posix()
            if allow_hf_metadata and relative.startswith(".cache/huggingface/"):
                continue
            result.add(_validate_rel_path(relative))
    return result


def _verify_corpus(
    corpus_root: Path,
    inventory: Sequence[Ccocrv2RemoteFileV1],
    *,
    allow_hf_metadata: bool = False,
) -> Ccocrv2AcquisitionVerification:
    expected_paths = {item.path for item in inventory}
    if _scan_corpus(corpus_root, allow_hf_metadata=allow_hf_metadata) != expected_paths:
        raise Ccocrv2QuarantineAcquisitionError("local corpus tree differs from remote inventory")
    for item in inventory:
        _hash_local_file(corpus_root.joinpath(*PurePosixPath(item.path).parts), item)
    inventory_sha256 = canonical_ccocrv2_inventory_sha256_v1(inventory)
    return Ccocrv2AcquisitionVerification(
        corpus_file_count=len(inventory),
        corpus_size_bytes=sum(item.size_bytes for item in inventory),
        inventory_sha256=inventory_sha256,
        revision_sha=P6_Q01_CCOCRV2_HF_REVISION,
    )


def _remove_hf_local_dir_metadata(corpus_root: Path) -> None:
    cache_root = corpus_root / ".cache"
    if not cache_root.exists():
        return
    _assert_plain_directory(cache_root, label="Hugging Face cache root", required=True)
    children = list(cache_root.iterdir())
    if len(children) != 1 or children[0].name != "huggingface":
        raise Ccocrv2QuarantineAcquisitionError("unexpected local-dir cache content")
    hf_root = children[0]
    _assert_plain_directory(hf_root, label="Hugging Face metadata root", required=True)
    for directory, names, files in os.walk(hf_root, followlinks=False):
        directory_path = Path(directory)
        for name in names:
            child = directory_path / name
            if child.is_symlink() or child.is_junction():
                raise Ccocrv2QuarantineAcquisitionError(
                    "local-dir cache contains a linked directory"
                )
        for name in files:
            info = (directory_path / name).lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Ccocrv2QuarantineAcquisitionError(
                    "local-dir cache contains a non-regular file"
                )
    shutil.rmtree(cache_root)


def _write_bytes_atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.partial")
    if _lstat_entry_or_none(partial, label="evidence partial") is not None:
        raise Ccocrv2QuarantineAcquisitionError("stale evidence partial exists")
    with partial.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(partial, path)
    if os.name != "nt":
        directory_descriptor = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)


def _nearest_existing_ancestor(path: Path) -> Path:
    current = path.resolve(strict=False)
    while not current.exists() and current != current.parent:
        current = current.parent
    if not current.exists():
        raise Ccocrv2QuarantineAcquisitionError("storage plane has no existing ancestor")
    return current


def _validate_storage_capacity(
    layout: Ccocrv2AcquisitionLayout,
    *,
    include_cache_plane: bool,
) -> None:
    overhead = 512 * 1024 * 1024
    corpus_required = P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES + overhead
    root_free = shutil.disk_usage(_nearest_existing_ancestor(layout.root)).free
    if not include_cache_plane:
        if root_free < corpus_required:
            raise Ccocrv2QuarantineAcquisitionError("insufficient free space for full snapshot")
        return

    cache_free = shutil.disk_usage(_nearest_existing_ancestor(P6_Q01_CCOCRV2_HF_CACHE_ROOT)).free
    same_drive = (
        _normalized_external_path(P6_Q01_CCOCRV2_QUARANTINE_ROOT_TEXT).split("/", 1)[0]
        == _normalized_external_path(P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT).split("/", 1)[0]
    )
    cache_required = P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES + overhead
    if same_drive:
        if root_free < corpus_required + cache_required:
            raise Ccocrv2QuarantineAcquisitionError(
                "insufficient free space for corpus and Hugging Face cache planes"
            )
    elif root_free < corpus_required or cache_free < cache_required:
        raise Ccocrv2QuarantineAcquisitionError(
            "insufficient free space for corpus or Hugging Face cache plane"
        )


def _promotion_state_path(layout: Ccocrv2AcquisitionLayout) -> Path:
    return layout.root / ".promotion-state.json"


def _promotion_state_partial_path(layout: Ccocrv2AcquisitionLayout) -> Path:
    path = _promotion_state_path(layout)
    return path.with_name(f".{path.name}.partial")


def _write_promotion_state(layout: Ccocrv2AcquisitionLayout, state: str) -> None:
    """Write the legacy v1 marker for migration tests only."""
    if state not in _PROMOTION_STATES:
        raise Ccocrv2QuarantineAcquisitionError("promotion state is unsupported")
    _write_bytes_atomic(
        _promotion_state_path(layout),
        _canonical_json_bytes(
            {
                "gate_id": P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                "state": state,
            }
        ),
    )


def _journal_payload(journal: Ccocrv2RecoveryJournalV2) -> Mapping[str, object]:
    return {
        "gate_id": P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "schema_version": CCOCRV2_RECOVERY_TRANSACTION_SCHEMA,
        "sequence": journal.sequence,
        "state": journal.state.value,
        "transaction_id": journal.transaction_id,
    }


def _normalize_transaction_evidence(
    layout: Ccocrv2AcquisitionLayout,
    evidence: _TransactionRecoveryEvidence,
) -> _TransactionRecoveryEvidence:
    if evidence.origin == "main_only":
        return evidence
    if evidence.origin == "partial_only":
        source = _promotion_state_partial_path(layout)
    else:
        source = _promotion_state_partial_path(layout)
    try:
        os.replace(source, _promotion_state_path(layout))
    except OSError as exc:
        try:
            observed = _validated_transaction_recovery_state(layout)
        except Ccocrv2QuarantineAcquisitionError:
            raise Ccocrv2QuarantineAcquisitionError(
                "transaction journal transition cannot be normalized"
            ) from exc
        if observed.journal != evidence.journal or observed.origin != "main_only":
            raise Ccocrv2QuarantineAcquisitionError(
                "transaction journal normalization outcome is ambiguous"
            ) from exc
        return observed
    normalized = _validated_transaction_recovery_state(layout)
    if normalized.journal != evidence.journal or normalized.origin != "main_only":
        raise Ccocrv2QuarantineAcquisitionError("transaction journal changed while normalized")
    return normalized


def _write_initial_transaction_journal(
    layout: Ccocrv2AcquisitionLayout,
    *,
    transaction_id: str,
) -> _TransactionRecoveryEvidence:
    journal = Ccocrv2RecoveryJournalV2(
        transaction_id=transaction_id,
        sequence=1,
        state=Ccocrv2TransactionState.PREPARED,
    )
    try:
        _write_bytes_atomic(
            _promotion_state_path(layout),
            _canonical_json_bytes(_journal_payload(journal)),
        )
    except OSError as exc:
        try:
            observed = _validated_transaction_recovery_state(layout)
        except Ccocrv2QuarantineAcquisitionError:
            raise Ccocrv2QuarantineAcquisitionError(
                "initial transaction journal write failed"
            ) from exc
        if observed.journal != journal:
            raise Ccocrv2QuarantineAcquisitionError(
                "initial transaction journal write outcome is ambiguous"
            ) from exc
        return _normalize_transaction_evidence(layout, observed)
    return _TransactionRecoveryEvidence(origin="main_only", journal=journal)


def _transition_transaction_journal(
    layout: Ccocrv2AcquisitionLayout,
    current: _TransactionRecoveryEvidence,
    state: Ccocrv2TransactionState,
) -> _TransactionRecoveryEvidence:
    current = _normalize_transaction_evidence(layout, current)
    if _validated_transaction_recovery_state(layout) != current:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal drifted")
    if not is_ccocrv2_transaction_transition_allowed_v2(current.journal.state, state):
        raise Ccocrv2QuarantineAcquisitionError("transaction journal transition is invalid")
    journal = Ccocrv2RecoveryJournalV2(
        transaction_id=current.journal.transaction_id,
        sequence=current.journal.sequence + 1,
        state=state,
    )
    try:
        _write_bytes_atomic(
            _promotion_state_path(layout),
            _canonical_json_bytes(_journal_payload(journal)),
        )
    except OSError as exc:
        try:
            observed = _validated_transaction_recovery_state(layout)
        except Ccocrv2QuarantineAcquisitionError:
            raise Ccocrv2QuarantineAcquisitionError(
                "transaction journal transition failed"
            ) from exc
        if observed.journal != journal:
            raise Ccocrv2QuarantineAcquisitionError(
                "transaction journal transition outcome is ambiguous"
            ) from exc
        return _normalize_transaction_evidence(layout, observed)
    return _TransactionRecoveryEvidence(origin="main_only", journal=journal)


def _current_recovery_topology(
    layout: Ccocrv2AcquisitionLayout,
) -> Ccocrv2RecoveryTopology:
    topology = classify_ccocrv2_recovery_topology_v2(
        corpus=_plain_directory_exists(layout.corpus_root, label="corpus root"),
        evidence=_plain_directory_exists(layout.evidence_root, label="evidence root"),
        staging_corpus=_plain_directory_exists(
            layout.staging_corpus_root,
            label="staging corpus root",
        ),
        staging_evidence=_plain_directory_exists(
            layout.staging_evidence_root,
            label="staging evidence root",
        ),
    )
    if topology is None:
        raise Ccocrv2QuarantineAcquisitionError(
            "interrupted promotion topology is ambiguous; operator recovery refused"
        )
    return topology


def _replace_and_reconcile_topology(
    layout: Ccocrv2AcquisitionLayout,
    *,
    source: Path,
    target: Path,
    before: Ccocrv2RecoveryTopology,
    after: Ccocrv2RecoveryTopology,
    file_replacer: FileReplacer,
) -> OSError | None:
    replacement_error: OSError | None = None
    try:
        file_replacer(source, target)
    except OSError as exc:
        replacement_error = exc
    observed = _current_recovery_topology(layout)
    if observed == after:
        return replacement_error
    if observed == before and replacement_error is not None:
        raise replacement_error
    raise Ccocrv2QuarantineAcquisitionError(
        "filesystem replacement outcome is inconsistent with the transaction topology"
    ) from replacement_error


def _continue_transaction_rollback(
    layout: Ccocrv2AcquisitionLayout,
    recovery: _TransactionRecoveryEvidence,
    *,
    file_replacer: FileReplacer,
) -> _TransactionRecoveryEvidence:
    state = recovery.journal.state
    if state is Ccocrv2TransactionState.PREPARED:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        )
        state = recovery.journal.state
    if state in {
        Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
        Ccocrv2TransactionState.CORPUS_PROMOTED,
        Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
    }:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.ROLLBACK_PENDING:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.CORPUS_RESTORE_PENDING:
        topology = _current_recovery_topology(layout)
        if topology is Ccocrv2RecoveryTopology.CORPUS_PROMOTED:
            _replace_and_reconcile_topology(
                layout,
                source=layout.corpus_root,
                target=layout.staging_corpus_root,
                before=Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
                after=Ccocrv2RecoveryTopology.STAGING_READY,
                file_replacer=file_replacer,
            )
        elif topology is not Ccocrv2RecoveryTopology.STAGING_READY:
            raise Ccocrv2QuarantineAcquisitionError(
                "corpus restore intent has an incompatible topology"
            )
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.CORPUS_RESTORED,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.CORPUS_RESTORED:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING:
        topology = _current_recovery_topology(layout)
        if topology is Ccocrv2RecoveryTopology.STAGING_READY:
            try:
                _remove_owned_staging_evidence(layout)
            except OSError:
                if _current_recovery_topology(layout) is not Ccocrv2RecoveryTopology.RETRY_READY:
                    raise
        elif topology is not Ccocrv2RecoveryTopology.RETRY_READY:
            raise Ccocrv2QuarantineAcquisitionError(
                "evidence cleanup intent has an incompatible topology"
            )
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.RETRY_READY,
        )
    return recovery


def _promote_acquisition(
    layout: Ccocrv2AcquisitionLayout,
    *,
    verification: Ccocrv2AcquisitionVerification,
    file_replacer: FileReplacer,
) -> None:
    recovery = _write_initial_transaction_journal(
        layout,
        transaction_id=verification.inventory_sha256,
    )
    recovery = _transition_transaction_journal(
        layout,
        recovery,
        Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
    )
    try:
        _replace_and_reconcile_topology(
            layout,
            source=layout.staging_corpus_root,
            target=layout.corpus_root,
            before=Ccocrv2RecoveryTopology.STAGING_READY,
            after=Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
            file_replacer=file_replacer,
        )
    except OSError as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "corpus promotion failed and requires recovery before retry"
        ) from exc
    recovery = _transition_transaction_journal(
        layout,
        recovery,
        Ccocrv2TransactionState.CORPUS_PROMOTED,
    )
    recovery = _transition_transaction_journal(
        layout,
        recovery,
        Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
    )
    try:
        _replace_and_reconcile_topology(
            layout,
            source=layout.staging_evidence_root,
            target=layout.evidence_root,
            before=Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
            after=Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
            file_replacer=file_replacer,
        )
    except OSError as promotion_error:
        try:
            recovery = _continue_transaction_rollback(
                layout,
                recovery,
                file_replacer=file_replacer,
            )
            _clear_transaction_markers(layout, expected=recovery)
        except (OSError, Ccocrv2QuarantineAcquisitionError) as recovery_error:
            failures = ExceptionGroup(
                "CC-OCR-V2 evidence promotion and recovery both failed",
                [promotion_error, recovery_error],
            )
            raise Ccocrv2QuarantineAcquisitionError(
                "acquisition promotion is interrupted and requires operator recovery"
            ) from failures
        raise Ccocrv2QuarantineAcquisitionError(
            "evidence promotion failed; corpus promotion was fully rolled back"
        ) from promotion_error
    try:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
        )
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING,
        )
        _verify_promoted_local_evidence(layout)
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.COMPLETE,
        )
        _clear_transaction_markers(layout, expected=recovery)
    except (OSError, Ccocrv2QuarantineAcquisitionError) as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "promotion completed but state cleanup requires recovery"
        ) from exc


def _remove_owned_staging_evidence(layout: Ccocrv2AcquisitionLayout) -> None:
    _assert_plain_directory(
        layout.staging_evidence_root,
        label="staging evidence root",
        required=True,
    )
    shutil.rmtree(layout.staging_evidence_root)


def _validated_promotion_marker_paths(
    layout: Ccocrv2AcquisitionLayout,
) -> tuple[Path, ...]:
    validated: list[Path] = []
    for path in (_promotion_state_path(layout), _promotion_state_partial_path(layout)):
        info = _lstat_entry_or_none(path, label="promotion state marker")
        if info is None:
            continue
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or path.is_symlink()
            or path.is_junction()
        ):
            raise Ccocrv2QuarantineAcquisitionError(
                "promotion state marker is not a single-link regular file"
            )
        validated.append(path)
    return tuple(validated)


def _assert_expected_promotion_recovery_evidence(
    layout: Ccocrv2AcquisitionLayout,
    expected: _PromotionRecoveryEvidence,
) -> None:
    if _validated_recovery_state(layout) != expected:
        raise Ccocrv2QuarantineAcquisitionError("promotion state evidence drifted")


def _clear_promotion_markers(
    layout: Ccocrv2AcquisitionLayout,
    *,
    expected: _PromotionRecoveryEvidence | None = None,
) -> None:
    if expected is not None:
        _assert_expected_promotion_recovery_evidence(layout, expected)
    paths = _validated_promotion_marker_paths(layout)
    for path in paths:
        try:
            path.unlink()
        except OSError:
            if _lstat_entry_or_none(path, label="transaction journal cleanup") is not None:
                raise


def _verify_promoted_local_evidence(
    layout: Ccocrv2AcquisitionLayout,
) -> Ccocrv2AcquisitionVerification:
    inventory = _load_inventory(layout.evidence_root / "source_inventory.jsonl")
    verification = _verify_corpus(layout.corpus_root, inventory)
    receipt = _load_repository_receipt(layout.evidence_root / "acquisition_receipt.json")
    if receipt != _repository_receipt(verification):
        raise Ccocrv2QuarantineAcquisitionError("promoted local acquisition receipt drifted")
    return verification


def _load_promotion_state(path: Path) -> PromotionState:
    try:
        info = path.lstat()
    except OSError as exc:
        raise Ccocrv2QuarantineAcquisitionError(
            "promotion state marker cannot be inspected"
        ) from exc
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or path.is_symlink()
        or path.is_junction()
    ):
        raise Ccocrv2QuarantineAcquisitionError(
            "promotion state marker must be a single-link regular file"
        )
    try:
        value: object = json.loads(
            _read_bounded_regular(path, max_bytes=_MAX_PROMOTION_STATE_BYTES),
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker cannot be loaded") from exc
    if type(value) is not dict:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker shape drifted")
    marker = cast("dict[str, object]", value)
    if frozenset(marker) != _PROMOTION_STATE_KEYS:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker shape drifted")
    if marker["gate_id"] != P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker gate drifted")
    if marker["revision_sha"] != P6_Q01_CCOCRV2_HF_REVISION:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker revision drifted")
    state = marker["state"]
    if type(state) is not str or state not in _PROMOTION_STATES:
        raise Ccocrv2QuarantineAcquisitionError("promotion state marker state drifted")
    return cast("PromotionState", state)


def _load_transaction_journal(path: Path) -> Ccocrv2RecoveryJournalV2:
    try:
        info = path.lstat()
    except OSError as exc:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal cannot be inspected") from exc
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or path.is_symlink()
        or path.is_junction()
    ):
        raise Ccocrv2QuarantineAcquisitionError(
            "transaction journal must be a single-link regular file"
        )
    try:
        value: object = json.loads(
            _read_bounded_regular(path, max_bytes=_MAX_PROMOTION_STATE_BYTES),
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal cannot be loaded") from exc
    if type(value) is not dict:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal shape drifted")
    marker = cast("dict[str, object]", value)
    if frozenset(marker) != _TRANSACTION_JOURNAL_KEYS:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal shape drifted")
    if marker["schema_version"] != CCOCRV2_RECOVERY_TRANSACTION_SCHEMA:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal schema drifted")
    if marker["gate_id"] != P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal gate drifted")
    if marker["revision_sha"] != P6_Q01_CCOCRV2_HF_REVISION:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal revision drifted")
    transaction_id = marker["transaction_id"]
    sequence = marker["sequence"]
    state = marker["state"]
    if type(transaction_id) is not str or _SHA256_RE.fullmatch(transaction_id) is None:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal id drifted")
    if type(sequence) is not int or sequence < 1:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal sequence drifted")
    if type(state) is not str:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal state drifted")
    try:
        typed_state = Ccocrv2TransactionState(state)
    except (TypeError, ValueError) as exc:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal state drifted") from exc
    return Ccocrv2RecoveryJournalV2(
        transaction_id=transaction_id,
        sequence=sequence,
        state=typed_state,
    )


def _validated_transaction_recovery_state(
    layout: Ccocrv2AcquisitionLayout,
) -> _TransactionRecoveryEvidence:
    marker_path = _promotion_state_path(layout)
    partial_path = _promotion_state_partial_path(layout)
    marker_exists = _lstat_entry_or_none(marker_path, label="transaction journal") is not None
    partial_exists = (
        _lstat_entry_or_none(partial_path, label="transaction journal partial") is not None
    )
    if not marker_exists and not partial_exists:
        raise Ccocrv2QuarantineAcquisitionError("transaction recovery journal is missing")
    marker = _load_transaction_journal(marker_path) if marker_exists else None
    partial = _load_transaction_journal(partial_path) if partial_exists else None
    if marker is None:
        if (
            partial is None
            or partial.sequence != 1
            or partial.state is not Ccocrv2TransactionState.PREPARED
        ):
            raise Ccocrv2QuarantineAcquisitionError(
                "transaction journal partial has no valid predecessor"
            )
        return _TransactionRecoveryEvidence(origin="partial_only", journal=partial)
    if partial is None:
        return _TransactionRecoveryEvidence(origin="main_only", journal=marker)
    if (
        marker.transaction_id != partial.transaction_id
        or partial.sequence != marker.sequence + 1
        or not is_ccocrv2_transaction_transition_allowed_v2(marker.state, partial.state)
    ):
        raise Ccocrv2QuarantineAcquisitionError(
            "transaction journal transition evidence is ambiguous"
        )
    return _TransactionRecoveryEvidence(origin="transition_pair", journal=partial)


def _promotion_evidence_uses_v2(layout: Ccocrv2AcquisitionLayout) -> bool:
    values: list[object] = []
    for path in (_promotion_state_path(layout), _promotion_state_partial_path(layout)):
        if _lstat_entry_or_none(path, label="promotion recovery evidence") is None:
            continue
        try:
            values.append(
                json.loads(
                    _read_bounded_regular(path, max_bytes=_MAX_PROMOTION_STATE_BYTES),
                    object_pairs_hook=_reject_duplicate_keys,
                )
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise Ccocrv2QuarantineAcquisitionError(
                "promotion state marker cannot be loaded"
            ) from exc
    schemas: set[object] = set()
    for value in values:
        if type(value) is dict:
            marker = cast("dict[str, object]", value)
            schemas.add(marker.get("schema_version"))
    if CCOCRV2_RECOVERY_TRANSACTION_SCHEMA in schemas:
        if schemas != {CCOCRV2_RECOVERY_TRANSACTION_SCHEMA}:
            raise Ccocrv2QuarantineAcquisitionError(
                "legacy and v2 recovery evidence cannot be mixed"
            )
        return True
    return False


def _clear_transaction_markers(
    layout: Ccocrv2AcquisitionLayout,
    *,
    expected: _TransactionRecoveryEvidence,
) -> None:
    observed = _validated_transaction_recovery_state(layout)
    if observed != expected:
        raise Ccocrv2QuarantineAcquisitionError("transaction journal drifted before cleanup")
    paths = _validated_promotion_marker_paths(layout)
    for path in paths:
        try:
            path.unlink()
        except OSError:
            if _lstat_entry_or_none(path, label="transaction journal cleanup") is not None:
                raise


def _validated_recovery_state(layout: Ccocrv2AcquisitionLayout) -> _PromotionRecoveryEvidence:
    marker_path = _promotion_state_path(layout)
    partial_path = _promotion_state_partial_path(layout)
    marker_exists = _lstat_entry_or_none(marker_path, label="promotion state marker") is not None
    partial_exists = _lstat_entry_or_none(partial_path, label="promotion state partial") is not None
    if not marker_exists and not partial_exists:
        raise Ccocrv2QuarantineAcquisitionError("promotion recovery marker is missing")

    marker_state = _load_promotion_state(marker_path) if marker_exists else None
    partial_state = _load_promotion_state(partial_path) if partial_exists else None
    if marker_state is None:
        if partial_state != "prepared":
            raise Ccocrv2QuarantineAcquisitionError(
                "promotion state partial has no valid predecessor"
            )
        return _PromotionRecoveryEvidence(origin="partial_only", state=partial_state)
    if partial_state is None:
        return _PromotionRecoveryEvidence(origin="main_only", state=marker_state)
    if marker_state != "prepared" or partial_state != "corpus_promoted":
        raise Ccocrv2QuarantineAcquisitionError("promotion state transition evidence is ambiguous")
    return _PromotionRecoveryEvidence(origin="transition_pair", state=partial_state)


def _plain_directory_exists(path: Path, *, label: str) -> bool:
    info = _lstat_entry_or_none(path, label=label)
    if info is None:
        return False
    if not stat.S_ISDIR(info.st_mode) or path.is_symlink() or path.is_junction():
        raise Ccocrv2QuarantineAcquisitionError(f"{label} must be a plain directory")
    return True


def _migrate_legacy_recovery_evidence(
    layout: Ccocrv2AcquisitionLayout,
) -> _TransactionRecoveryEvidence:
    recovery = _validated_recovery_state(layout)
    topology = _current_recovery_topology(layout)
    if (
        recovery
        in {
            _PromotionRecoveryEvidence(origin="partial_only", state="prepared"),
            _PromotionRecoveryEvidence(origin="main_only", state="prepared"),
        }
        and topology is Ccocrv2RecoveryTopology.STAGING_READY
    ):
        state = Ccocrv2TransactionState.PREPARED
    elif (
        recovery
        in {
            _PromotionRecoveryEvidence(origin="main_only", state="prepared"),
            _PromotionRecoveryEvidence(origin="transition_pair", state="corpus_promoted"),
            _PromotionRecoveryEvidence(origin="main_only", state="corpus_promoted"),
        }
        and topology is Ccocrv2RecoveryTopology.CORPUS_PROMOTED
    ):
        state = Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING
    elif (
        recovery == _PromotionRecoveryEvidence(origin="main_only", state="corpus_promoted")
        and topology is Ccocrv2RecoveryTopology.PROMOTION_COMPLETE
    ):
        state = Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING
    else:
        raise Ccocrv2QuarantineAcquisitionError(
            "interrupted promotion topology is ambiguous; operator recovery refused"
        )

    if recovery.origin != "main_only":
        try:
            os.replace(_promotion_state_partial_path(layout), _promotion_state_path(layout))
        except OSError as exc:
            try:
                observed_legacy = _validated_recovery_state(layout)
            except Ccocrv2QuarantineAcquisitionError:
                raise Ccocrv2QuarantineAcquisitionError(
                    "legacy recovery evidence cannot be normalized"
                ) from exc
            if observed_legacy.state != recovery.state or observed_legacy.origin != "main_only":
                raise Ccocrv2QuarantineAcquisitionError(
                    "legacy recovery evidence normalization outcome is ambiguous"
                ) from exc
        normalized = _validated_recovery_state(layout)
        if normalized.state != recovery.state or normalized.origin != "main_only":
            raise Ccocrv2QuarantineAcquisitionError(
                "legacy recovery evidence changed while normalized"
            )
    journal = Ccocrv2RecoveryJournalV2(
        transaction_id=P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256,
        sequence=1,
        state=state,
    )
    try:
        _write_bytes_atomic(
            _promotion_state_path(layout),
            _canonical_json_bytes(_journal_payload(journal)),
        )
    except OSError as exc:
        if not _promotion_evidence_uses_v2(layout):
            raise Ccocrv2QuarantineAcquisitionError(
                "legacy recovery evidence migration failed"
            ) from exc
    migrated = _validated_transaction_recovery_state(layout)
    if migrated.journal != journal:
        raise Ccocrv2QuarantineAcquisitionError(
            "legacy recovery evidence migration outcome is ambiguous"
        )
    return _normalize_transaction_evidence(layout, migrated)


def _finish_promoted_transaction(
    layout: Ccocrv2AcquisitionLayout,
    recovery: _TransactionRecoveryEvidence,
) -> _TransactionRecoveryEvidence:
    state = recovery.journal.state
    if state is Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.EVIDENCE_PROMOTED:
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING,
        )
        state = recovery.journal.state
    if state is Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING:
        _verify_promoted_local_evidence(layout)
        recovery = _transition_transaction_journal(
            layout,
            recovery,
            Ccocrv2TransactionState.COMPLETE,
        )
        state = recovery.journal.state
    elif state is Ccocrv2TransactionState.COMPLETE:
        # COMPLETE may survive a process interruption before journal cleanup. Re-establish
        # corpus/evidence trust before treating that stale journal as safe to remove.
        _verify_promoted_local_evidence(layout)
    if state is not Ccocrv2TransactionState.COMPLETE:
        raise Ccocrv2QuarantineAcquisitionError("promoted transaction journal state is incomplete")
    return recovery


def _recover_interrupted_promotion_unlocked(
    layout: Ccocrv2AcquisitionLayout,
    *,
    file_replacer: FileReplacer,
) -> str:
    if _promotion_evidence_uses_v2(layout):
        recovery = _validated_transaction_recovery_state(layout)
    else:
        recovery = _migrate_legacy_recovery_evidence(layout)
    recovery = _normalize_transaction_evidence(layout, recovery)
    topology = _current_recovery_topology(layout)
    if not is_ccocrv2_state_topology_compatible_v2(recovery.journal.state, topology):
        raise Ccocrv2QuarantineAcquisitionError(
            "transaction journal state and filesystem topology are incompatible"
        )
    if topology is Ccocrv2RecoveryTopology.PROMOTION_COMPLETE:
        recovery = _finish_promoted_transaction(layout, recovery)
        _clear_transaction_markers(layout, expected=recovery)
        return "promoted_complete"
    recovery = _continue_transaction_rollback(
        layout,
        recovery,
        file_replacer=file_replacer,
    )
    if _current_recovery_topology(layout) is not Ccocrv2RecoveryTopology.RETRY_READY:
        raise Ccocrv2QuarantineAcquisitionError("recovery did not converge to retry-ready topology")
    _clear_transaction_markers(layout, expected=recovery)
    return "retry_ready"


def _recover_interrupted_promotion(
    layout: Ccocrv2AcquisitionLayout,
    *,
    file_replacer: FileReplacer,
) -> str:
    try:
        with exclusive_ccocrv2_recovery_transaction_v2(layout.root):
            return _recover_interrupted_promotion_unlocked(
                layout,
                file_replacer=file_replacer,
            )
    except Ccocrv2RecoveryTransactionError as exc:
        raise Ccocrv2QuarantineAcquisitionError(str(exc)) from exc


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise Ccocrv2QuarantineAcquisitionError(f"duplicate JSON key: {key}")
        value[key] = item
    return value


def _read_bounded_regular(path: Path, *, max_bytes: int) -> bytes:
    stream, before = _safe_open_regular(path)
    if before.st_size > max_bytes:
        stream.close()
        raise Ccocrv2QuarantineAcquisitionError("evidence file is oversized")
    with stream:
        raw = stream.read(max_bytes + 1)
        after = os.fstat(stream.fileno())
    if len(raw) > max_bytes:
        raise Ccocrv2QuarantineAcquisitionError("evidence file is oversized")
    if after.st_size != before.st_size or after.st_mtime_ns != before.st_mtime_ns:
        raise Ccocrv2QuarantineAcquisitionError("evidence file changed while read")
    return raw


def _repository_receipt(
    verification: Ccocrv2AcquisitionVerification,
) -> Mapping[str, object]:
    return {
        "artifact_redistribution_authorized": False,
        "benchmark_authority_authorized": False,
        "corpus_file_count": verification.corpus_file_count,
        "corpus_size_bytes": verification.corpus_size_bytes,
        "dataset_asset_rights_status": "unresolved_internal_evaluation_only",
        "gate_id": P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_GATE_ID,
        "inventory_sha256": verification.inventory_sha256,
        "provider_quality_promotion_authorized": False,
        "release_authority_authorized": False,
        "repository_id": P6_Q01_CCOCRV2_REPO_ID,
        "revision_sha": verification.revision_sha,
        "schema_version": P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_SCHEMA,
        "source_grouping_status": "unresolved",
    }


def _load_inventory(path: Path) -> tuple[Ccocrv2RemoteFileV1, ...]:
    raw = _read_bounded_regular(path, max_bytes=_MAX_INVENTORY_BYTES)
    items: list[Ccocrv2RemoteFileV1] = []
    for line in raw.splitlines():
        try:
            value: object = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise Ccocrv2QuarantineAcquisitionError("inventory evidence is invalid JSONL") from exc
        if type(value) is not dict:
            raise Ccocrv2QuarantineAcquisitionError("inventory evidence shape drifted")
        row = cast("dict[str, object]", value)
        if frozenset(row) != frozenset({"blob_id", "lfs_sha256", "path", "size_bytes"}):
            raise Ccocrv2QuarantineAcquisitionError("inventory evidence shape drifted")
        if (
            type(row["path"]) is not str
            or type(row["size_bytes"]) is not int
            or type(row["blob_id"]) is not str
            or (row["lfs_sha256"] is not None and type(row["lfs_sha256"]) is not str)
        ):
            raise Ccocrv2QuarantineAcquisitionError("inventory evidence type drifted")
        items.append(
            Ccocrv2RemoteFileV1(
                path=row["path"],
                size_bytes=row["size_bytes"],
                blob_id=row["blob_id"],
                lfs_sha256=row["lfs_sha256"],
            )
        )
    return _validate_inventory(items)


def acquire_ccocrv2_full_quarantine_v1() -> Ccocrv2AcquisitionResult:
    return _acquire_ccocrv2_full_quarantine_v1(
        authorization=internal_evaluation_authorization_v1(),
        layout=default_ccocrv2_acquisition_layout_v1(),
        inventory_loader=load_pinned_remote_inventory_v1,
        snapshot_downloader=_download_authorized_full_pinned_snapshot_v1,
        file_replacer=os.replace,
        allow_test_layout=False,
    )


def recover_ccocrv2_interrupted_promotion_v1() -> str:
    layout = default_ccocrv2_acquisition_layout_v1()
    _validate_layout(layout, allow_test_layout=False)
    _validate_authorization(internal_evaluation_authorization_v1())
    return _recover_interrupted_promotion(layout, file_replacer=os.replace)


def run_ccocrv2_full_quarantine_test_seam_v1(
    *,
    layout: Ccocrv2AcquisitionLayout,
    inventory_loader: InventoryLoader,
    snapshot_downloader: SnapshotDownloader,
    file_replacer: FileReplacer = os.replace,
) -> Ccocrv2AcquisitionResult:
    return _acquire_ccocrv2_full_quarantine_v1(
        authorization=internal_evaluation_authorization_v1(),
        layout=layout,
        inventory_loader=inventory_loader,
        snapshot_downloader=snapshot_downloader,
        file_replacer=file_replacer,
        allow_test_layout=True,
    )


def recover_ccocrv2_interrupted_promotion_test_seam_v1(
    *,
    layout: Ccocrv2AcquisitionLayout,
    file_replacer: FileReplacer = os.replace,
) -> str:
    _validate_layout(layout, allow_test_layout=True)
    _validate_authorization(internal_evaluation_authorization_v1())
    return _recover_interrupted_promotion(layout, file_replacer=file_replacer)


def _acquire_ccocrv2_full_quarantine_v1(
    *,
    authorization: Ccocrv2InternalEvaluationAuthorization,
    layout: Ccocrv2AcquisitionLayout,
    inventory_loader: InventoryLoader,
    snapshot_downloader: SnapshotDownloader,
    file_replacer: FileReplacer,
    allow_test_layout: bool,
) -> Ccocrv2AcquisitionResult:
    try:
        with exclusive_ccocrv2_recovery_transaction_v2(layout.root):
            return _acquire_ccocrv2_full_quarantine_unlocked_v1(
                authorization=authorization,
                layout=layout,
                inventory_loader=inventory_loader,
                snapshot_downloader=snapshot_downloader,
                file_replacer=file_replacer,
                allow_test_layout=allow_test_layout,
            )
    except Ccocrv2RecoveryTransactionError as exc:
        raise Ccocrv2QuarantineAcquisitionError(str(exc)) from exc


def _acquire_ccocrv2_full_quarantine_unlocked_v1(
    *,
    authorization: Ccocrv2InternalEvaluationAuthorization,
    layout: Ccocrv2AcquisitionLayout,
    inventory_loader: InventoryLoader,
    snapshot_downloader: SnapshotDownloader,
    file_replacer: FileReplacer,
    allow_test_layout: bool,
) -> Ccocrv2AcquisitionResult:
    active = layout
    _validate_layout(active, allow_test_layout=allow_test_layout)
    _validate_authorization(authorization)
    active.root.mkdir(parents=True, exist_ok=True)
    marker_exists = (
        _lstat_entry_or_none(
            _promotion_state_path(active),
            label="promotion state marker",
        )
        is not None
    )
    partial_exists = (
        _lstat_entry_or_none(
            _promotion_state_partial_path(active),
            label="promotion state partial",
        )
        is not None
    )
    if marker_exists or partial_exists:
        raise Ccocrv2QuarantineAcquisitionError(
            "interrupted acquisition promotion requires operator recovery"
        )
    if active.corpus_root.exists() or active.evidence_root.exists():
        raise Ccocrv2QuarantineAcquisitionError("promoted acquisition already exists")
    if active.staging_evidence_root.exists():
        raise Ccocrv2QuarantineAcquisitionError("stale evidence staging directory exists")
    _validate_storage_capacity(active, include_cache_plane=not allow_test_layout)

    inventory = tuple(inventory_loader())
    inventory = _validate_inventory(inventory)
    active.staging_corpus_root.mkdir(parents=True, exist_ok=True)
    snapshot_downloader(active.staging_corpus_root)
    verification = _verify_corpus(
        active.staging_corpus_root,
        inventory,
        allow_hf_metadata=True,
    )
    _remove_hf_local_dir_metadata(active.staging_corpus_root)
    if _scan_corpus(active.staging_corpus_root) != {item.path for item in inventory}:
        raise Ccocrv2QuarantineAcquisitionError("cleaned corpus tree differs from remote inventory")

    active.staging_evidence_root.mkdir(parents=True, exist_ok=False)
    _write_bytes_atomic(
        active.staging_evidence_root / "source_inventory.jsonl",
        _inventory_bytes(inventory),
    )
    receipt = _repository_receipt(verification)
    _write_bytes_atomic(
        active.staging_evidence_root / "acquisition_receipt.json",
        _canonical_json_bytes(receipt),
    )
    _promote_acquisition(
        active,
        verification=verification,
        file_replacer=file_replacer,
    )
    return Ccocrv2AcquisitionResult(
        layout=active,
        verification=verification,
        repository_receipt=receipt,
    )


def _load_repository_receipt(path: Path) -> Mapping[str, object]:
    try:
        value: object = json.loads(
            _read_bounded_regular(path, max_bytes=64_000),
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2QuarantineAcquisitionError("repository receipt cannot be loaded") from exc
    if type(value) is not dict:
        raise Ccocrv2QuarantineAcquisitionError("repository receipt shape drifted")
    receipt = cast("dict[str, object]", value)
    if frozenset(receipt) != _REPOSITORY_RECEIPT_KEYS:
        raise Ccocrv2QuarantineAcquisitionError("repository receipt shape drifted")
    return receipt


def verify_ccocrv2_quarantine_acquisition_v1(
    *,
    receipt_path: Path = P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH,
) -> Ccocrv2AcquisitionVerification:
    return _verify_ccocrv2_quarantine_acquisition_v1(
        layout=default_ccocrv2_acquisition_layout_v1(),
        receipt_path=receipt_path,
        allow_test_layout=False,
    )


def verify_ccocrv2_quarantine_test_seam_v1(
    *,
    layout: Ccocrv2AcquisitionLayout,
    receipt_path: Path,
) -> Ccocrv2AcquisitionVerification:
    return _verify_ccocrv2_quarantine_acquisition_v1(
        layout=layout,
        receipt_path=receipt_path,
        allow_test_layout=True,
    )


def validate_ccocrv2_quarantine_layout_test_seam_v1(
    layout: Ccocrv2AcquisitionLayout,
) -> None:
    _validate_layout(layout)


def ccocrv2_promotion_state_path_test_seam_v1(
    layout: Ccocrv2AcquisitionLayout,
) -> Path:
    return _promotion_state_path(layout)


def write_ccocrv2_promotion_state_test_seam_v1(
    layout: Ccocrv2AcquisitionLayout,
    state: str,
) -> None:
    _write_promotion_state(layout, state)


def clear_ccocrv2_promotion_markers_test_seam_v1(
    layout: Ccocrv2AcquisitionLayout,
) -> None:
    _clear_promotion_markers(layout)


def write_ccocrv2_atomic_bytes_test_seam_v1(path: Path, payload: bytes) -> None:
    _write_bytes_atomic(path, payload)


def validate_ccocrv2_storage_capacity_test_seam_v1(
    layout: Ccocrv2AcquisitionLayout,
    *,
    include_cache_plane: bool,
) -> None:
    _validate_storage_capacity(layout, include_cache_plane=include_cache_plane)


def _verify_ccocrv2_quarantine_acquisition_v1(
    *,
    layout: Ccocrv2AcquisitionLayout,
    receipt_path: Path,
    allow_test_layout: bool,
) -> Ccocrv2AcquisitionVerification:
    active = layout
    _validate_layout(active, allow_test_layout=allow_test_layout)
    inventory_path = active.evidence_root / "source_inventory.jsonl"
    inventory = _load_inventory(inventory_path)
    verification = _verify_corpus(active.corpus_root, inventory)
    expected = _repository_receipt(verification)
    external = _load_repository_receipt(active.evidence_root / "acquisition_receipt.json")
    repository = _load_repository_receipt(receipt_path)
    if external != expected or repository != expected:
        raise Ccocrv2QuarantineAcquisitionError("acquisition receipt drifted")
    if (
        hashlib.sha256(
            _read_bounded_regular(inventory_path, max_bytes=_MAX_INVENTORY_BYTES)
        ).hexdigest()
        != verification.inventory_sha256
    ):
        raise Ccocrv2QuarantineAcquisitionError("inventory evidence hash drifted")
    return verification


__all__ = [
    "P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH",
    "P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT",
    "P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256",
    "P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES",
    "P6_Q01_CCOCRV2_HF_REVISION",
    "P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_GATE_ID",
    "P6_Q01_CCOCRV2_QUARANTINE_ACQUISITION_SCHEMA",
    "P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID",
    "P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH",
    "P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_SCHEMA",
    "P6_Q01_CCOCRV2_HF_CACHE_ROOT",
    "P6_Q01_CCOCRV2_QUARANTINE_ROOT",
    "P6_Q01_CCOCRV2_REPO_ID",
    "Ccocrv2AcquisitionLayout",
    "Ccocrv2AcquisitionResult",
    "Ccocrv2AcquisitionVerification",
    "Ccocrv2InternalEvaluationAuthorization",
    "Ccocrv2QuarantineAcquisitionError",
    "Ccocrv2RemoteFileV1",
    "acquire_ccocrv2_full_quarantine_v1",
    "canonical_ccocrv2_inventory_sha256_v1",
    "default_ccocrv2_acquisition_layout_v1",
    "internal_evaluation_authorization_v1",
    "load_ccocrv2_internal_quarantine_authorization_v1",
    "load_pinned_remote_inventory_v1",
    "recover_ccocrv2_interrupted_promotion_v1",
    "verify_ccocrv2_quarantine_acquisition_v1",
]

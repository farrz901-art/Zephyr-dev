from __future__ import annotations

import csv
import hashlib
import io
import json
import ntpath
import os
import secrets
import stat
import tempfile
from dataclasses import dataclass
from enum import Enum
from pathlib import Path, PurePosixPath
from typing import Final, Mapping, Sequence, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH,
    P6_Q01_PUREDOCBENCH_CORPUS_ROOT,
    P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT,
    PureDocBenchAcquisitionVerification,
    verify_puredocbench_acquisition_v1,
)

P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ADAPTER-CLASSIFIER01"
)
P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_adapter_classifier_policy_v1"
)
P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_adapter_classifier_manifest_v1"
)
P6_Q01_PUREDOCBENCH_ADAPTER_ID: Final[str] = "p6-q01-puredocbench-track-pair-v1"
P6_Q01_PUREDOCBENCH_CLASSIFIER_POLICY_ID: Final[str] = "puredocbench-publisher-track-evidence-v1"
P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_adapter_classifier_policy.json"
)
P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256: Final[str] = (
    "b9b45ea1273818604ec01ec38bd2bd33bebd98a0367c5742120c9599c6b7c5b9"
)

_DATASET_ID: Final[str] = "puredocbench-v1.0"
_HF_REVISION: Final[str] = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
_RELEASE_MANIFEST_REL: Final[PurePosixPath] = PurePosixPath("manifests/release_manifest_1475.csv")
_SOURCE_GROUPS_NAME: Final[str] = "source_groups.json"
_EXPECTED_RELEASE_MANIFEST_SHA256: Final[str] = (
    "ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7"
)
_EXPECTED_SOURCE_GROUPS_SHA256: Final[str] = (
    "6d594cf9ba93309d02bd5431db75334f49175eeb87c5a2ce6f122cc89ef4ff62"
)
_EXPECTED_ACQUISITION_RECEIPT_SHA256: Final[str] = (
    "b5bc6f8134dcb744a5c3de325703d980c2733b845d2ce96a9c669b7e68345bc2"
)
_EXPECTED_PAGE_COUNT: Final[int] = 1_475
_EXPECTED_CLEAN_COUNT: Final[int] = 1_475
_EXPECTED_REAL_DEGRADED_COUNT: Final[int] = 1_275
_EXPECTED_SCREENSHOT_EXCLUDED_COUNT: Final[int] = 200
_EXPECTED_CASE_COUNT: Final[int] = 2_750
_EXPECTED_ROLE_GROUP_COUNT: Final[int] = 66
_EXPECTED_CORPUS_FILE_COUNT: Final[int] = 7_384
_EXPECTED_CORPUS_SIZE_BYTES: Final[int] = 37_597_189_853
_EXCLUDED_REAL_CHAIN_LABELS: Final[frozenset[str]] = frozenset({"screenshot_compressed"})
_ELIGIBLE_REAL_CHAIN_LABELS: Final[frozenset[str]] = frozenset(
    {
        "phone_bent_flash_oblique",
        "phone_bent_flash_top",
        "phone_bent_indoor_normal_oblique",
        "phone_bent_indoor_normal_top",
        "phone_bent_shadow_oblique",
        "phone_creased_flash_oblique",
        "phone_creased_flash_top",
        "phone_creased_indoor_low_oblique",
        "phone_creased_indoor_low_top",
        "phone_creased_indoor_normal_handheld_top",
        "phone_creased_indoor_normal_oblique",
        "phone_creased_indoor_normal_top",
        "phone_creased_outdoor_handheld_top",
        "phone_creased_outdoor_top",
        "phone_flat_flash_oblique",
        "phone_flat_flash_top",
        "phone_flat_indoor_low_oblique",
        "phone_flat_indoor_low_top",
        "phone_flat_indoor_normal_oblique",
        "phone_flat_indoor_normal_top",
        "phone_flat_shadow_top",
        "phone_handheld_flash_oblique",
        "phone_handheld_indoor_normal_oblique",
        "phone_photocopy",
        "phone_through_cover_flash_oblique",
        "phone_through_cover_flash_top",
        "phone_through_cover_indoor_normal_oblique",
        "phone_through_cover_indoor_normal_top",
        "phone_through_cover_shadow_oblique",
        "screen_photography",
    }
)
_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256: Final[str] = (
    "5442cad29b20afe220dd8dbc17d20928d07682d8a6298e08db0cf1d986f40840"
)
_MANIFEST_COLUMNS: Final[tuple[str, ...]] = (
    "page_id",
    "category",
    "subcategory",
    "gt_rel",
    "html_rel",
    "clean_rel",
    "digital_rel",
    "real_rel",
    "real_chain_label",
    "real_chain_cn",
    "paper_condition",
    "lighting_condition",
    "capture_method",
    "page_info_image_path",
    "page_info_matches_expected",
)
_SOURCE_FILE_KINDS: Final[frozenset[str]] = frozenset(
    {"gt", "html", "clean", "digital_degraded", "real_degraded"}
)
_MAX_POLICY_BYTES: Final[int] = 64 * 1024
_MAX_RECEIPT_BYTES: Final[int] = 64 * 1024
_MAX_SOURCE_GROUPS_BYTES: Final[int] = 4 * 1024 * 1024
_MAX_RELEASE_MANIFEST_BYTES: Final[int] = 4 * 1024 * 1024
_MAX_OUTPUT_BYTES: Final[int] = 16 * 1024 * 1024
_SHA256_LENGTH: Final[int] = 64
_WINDOWS_REPARSE_POINT: Final[int] = 0x400
_WINDOWS_RESERVED_COMPONENT_BASES: Final[frozenset[str]] = frozenset(
    {"aux", "clock$", "con", "conin$", "conout$", "nul", "prn"}
    | {f"com{index}" for index in range(1, 10)}
    | {f"lpt{index}" for index in range(1, 10)}
    | {"com\N{SUPERSCRIPT ONE}", "com\N{SUPERSCRIPT TWO}", "com\N{SUPERSCRIPT THREE}"}
    | {"lpt\N{SUPERSCRIPT ONE}", "lpt\N{SUPERSCRIPT TWO}", "lpt\N{SUPERSCRIPT THREE}"}
)
_FORBIDDEN_CLASSIFIER_INPUTS: Final[tuple[str, ...]] = (
    "provider_output",
    "provider_error",
    "provider_quality_metric",
    "model_output",
    "evaluation_role",
    "holdout_membership",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "clean_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "digital_degradation_as_real_degradation_not_claimed",
    "calibration_candidate_holdout_roles_not_assigned",
    "sealed_holdout_not_created",
    "ocr_provider_execution_not_run",
    "ocr_provider_quality_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "production_readiness_not_claimed",
    "Kernel-P-Phase6_complete_not_claimed",
)


class PureDocBenchAdapterClassifierValidationError(ValueError):
    """Raised when PureDocBench adapter/classifier evidence is not trustworthy."""


class PureDocBenchPublicationCommittedCleanupError(PureDocBenchAdapterClassifierValidationError):
    """Raised when valid evidence was committed but post-commit cleanup failed."""

    output_path: Path
    manifest_sha256: str
    cleanup_failures: tuple[str, ...]

    def __init__(
        self,
        *,
        output_path: Path,
        manifest_sha256: str,
        cleanup_failures: tuple[str, ...],
    ) -> None:
        super().__init__("publication committed but cleanup was incomplete")
        self.output_path = output_path
        self.manifest_sha256 = manifest_sha256
        self.cleanup_failures = cleanup_failures


class PureDocBenchPublicationIndeterminateError(PureDocBenchAdapterClassifierValidationError):
    """Raised when failed publication rollback cannot prove the output absent."""

    output_path: Path
    cleanup_failures: tuple[str, ...]

    def __init__(self, *, output_path: Path, cleanup_failures: tuple[str, ...]) -> None:
        super().__init__("publication failed and output rollback was indeterminate")
        self.output_path = output_path
        self.cleanup_failures = cleanup_failures


@dataclass(frozen=True)
class PureDocBenchAdapterClassifierPolicy:
    policy_sha256: str
    role_group_policy: str
    source_case_ref_policy: str
    source_group_policy: str
    expected_page_count: int
    expected_clean_count: int
    expected_real_degraded_count: int
    expected_screenshot_excluded_count: int
    expected_case_count: int


@dataclass(frozen=True)
class _FileSnapshot:
    data: bytes
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class _SourceDescriptor:
    path: str
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class _SourceGroup:
    page_id: str
    files: Mapping[str, _SourceDescriptor]


@dataclass(frozen=True)
class _DirectoryIdentity:
    device: int
    inode: int
    mode: int


@dataclass(frozen=True)
class _PublicationAnchor:
    parent: Path
    identity: _DirectoryIdentity
    directory_descriptor: int | None
    guard_descriptor: int | None
    guard_path: Path | None


class _PublicationState(Enum):
    PREPARED = "prepared"
    PUBLISHED_UNVERIFIED = "published_unverified"
    VALIDATED_COMMITTED = "validated_committed"
    CLEAN = "clean"


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _semantic_sha256(value: object) -> str:
    return _sha256_bytes(_canonical_json_bytes(value))


def _path_has_link_component(path: Path) -> bool:
    current = Path(os.path.abspath(path))
    while True:
        try:
            details = current.lstat()
        except FileNotFoundError:
            pass
        else:
            if stat.S_ISLNK(details.st_mode) or bool(
                getattr(details, "st_file_attributes", 0) & _WINDOWS_REPARSE_POINT
            ):
                return True
        if current.parent == current:
            return False
        current = current.parent


def _validate_windows_path_syntax(value: str) -> None:
    candidate = value.replace("/", "\\")
    folded = candidate.casefold()
    if folded.startswith("\\\\.\\"):
        raise PureDocBenchAdapterClassifierValidationError(
            "Windows device namespace output paths are not allowed"
        )
    if folded.startswith("\\\\?\\unc\\"):
        candidate = "\\\\" + candidate[8:]
    elif folded.startswith("\\\\?\\"):
        candidate = candidate[4:]
        drive, tail = ntpath.splitdrive(candidate)
        if len(drive) != 2 or drive[1] != ":" or not tail.startswith("\\"):
            raise PureDocBenchAdapterClassifierValidationError(
                "Windows extended output path is not a drive or UNC path"
            )

    drive, tail = ntpath.splitdrive(candidate)
    components: list[str] = []
    if drive.startswith("\\\\"):
        authority = tuple(part for part in drive[2:].split("\\") if part)
        if len(authority) != 2:
            raise PureDocBenchAdapterClassifierValidationError(
                "Windows UNC output path must identify a server and share"
            )
        components.extend(authority)
    elif drive and (len(drive) != 2 or drive[1] != ":"):
        raise PureDocBenchAdapterClassifierValidationError("Windows output drive is invalid")
    components.extend(part for part in tail.split("\\") if part)

    for component in components:
        if component in {".", ".."}:
            continue
        if component.endswith((" ", ".")):
            raise PureDocBenchAdapterClassifierValidationError(
                "Windows output path components cannot end in spaces or periods"
            )
        if ":" in component:
            raise PureDocBenchAdapterClassifierValidationError(
                "Windows alternate data stream output paths are not allowed"
            )
        base = component.split(".", maxsplit=1)[0].rstrip(" .").casefold()
        if base in _WINDOWS_RESERVED_COMPONENT_BASES:
            raise PureDocBenchAdapterClassifierValidationError(
                "Windows reserved device output path component is not allowed"
            )


def _boundary_path(path: Path) -> str:
    value = os.fspath(path)
    if os.name != "nt":
        return os.path.normcase(os.path.abspath(value))

    _validate_windows_path_syntax(value)
    normalized = ntpath.normpath(ntpath.abspath(value))
    folded = normalized.casefold()
    if folded.startswith("\\\\?\\unc\\"):
        normalized = "\\\\" + normalized[8:]
    elif folded.startswith("\\\\?\\"):
        normalized = normalized[4:]
    return ntpath.normcase(ntpath.normpath(normalized))


def _path_is_within(path: Path, root: Path) -> bool:
    candidate = _boundary_path(path)
    boundary = _boundary_path(root)
    try:
        path_module = ntpath if os.name == "nt" else os.path
        return path_module.commonpath((candidate, boundary)) == boundary
    except ValueError:
        return False


def _output_protected_roots() -> tuple[Path, ...]:
    return (
        Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT),
        Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT),
        DATA01_REPOSITORY_ROOT,
    )


def _protected_root_identity_keys() -> frozenset[tuple[int, int]]:
    identities: set[tuple[int, int]] = set()
    for root in _output_protected_roots():
        try:
            details = root.stat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise PureDocBenchAdapterClassifierValidationError(
                "protected output root identity cannot be inspected"
            ) from exc
        if not stat.S_ISDIR(details.st_mode):
            raise PureDocBenchAdapterClassifierValidationError(
                "protected output root is not a directory"
            )
        identities.add((details.st_dev, details.st_ino))
    return frozenset(identities)


def _path_has_protected_directory_identity(output: Path) -> bool:
    protected = _protected_root_identity_keys()
    current = Path(os.path.abspath(output.parent))
    while True:
        try:
            details = current.stat()
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise PureDocBenchAdapterClassifierValidationError(
                "output parent ancestry cannot be inspected"
            ) from exc
        else:
            if not stat.S_ISDIR(details.st_mode):
                raise PureDocBenchAdapterClassifierValidationError(
                    "output parent ancestry contains a non-directory"
                )
            if (details.st_dev, details.st_ino) in protected:
                return True
        if current.parent == current:
            return False
        current = current.parent


def _validate_output_candidate(output: Path) -> None:
    if (
        any(_path_is_within(output, root) for root in _output_protected_roots())
        or _path_has_protected_directory_identity(output)
        or output.exists()
        or output.is_symlink()
        or output.is_junction()
        or _path_has_link_component(output.parent)
    ):
        raise PureDocBenchAdapterClassifierValidationError("output path is not safely creatable")


def _snapshot_output_parent(parent: Path) -> _DirectoryIdentity:
    if _path_has_link_component(parent):
        raise PureDocBenchAdapterClassifierValidationError("output parent identity is unsafe")
    try:
        details = parent.stat(follow_symlinks=False)
    except OSError as exc:
        raise PureDocBenchAdapterClassifierValidationError(
            "output parent identity cannot be inspected"
        ) from exc
    if not stat.S_ISDIR(details.st_mode):
        raise PureDocBenchAdapterClassifierValidationError("output parent is not a directory")
    return _DirectoryIdentity(
        device=details.st_dev,
        inode=details.st_ino,
        mode=details.st_mode,
    )


def _revalidate_output_parent(parent: Path, expected: _DirectoryIdentity) -> None:
    if _snapshot_output_parent(parent) != expected:
        raise PureDocBenchAdapterClassifierValidationError(
            "output parent identity changed during publication"
        )


def _open_publication_anchor(parent: Path) -> _PublicationAnchor:
    identity = _snapshot_output_parent(parent)
    if os.name == "nt":
        guard_descriptor, guard_name = tempfile.mkstemp(
            prefix=".puredocbench-publication.", suffix=".guard", dir=parent
        )
        guard_path = Path(guard_name)
        opened = os.fstat(guard_descriptor)
        path_details = guard_path.stat(follow_symlinks=False)
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or (opened.st_dev, opened.st_ino) != (path_details.st_dev, path_details.st_ino)
        ):
            os.close(guard_descriptor)
            guard_path.unlink(missing_ok=True)
            raise PureDocBenchAdapterClassifierValidationError(
                "output publication guard identity is unsafe"
            )
        try:
            _revalidate_output_parent(parent, identity)
        except BaseException:
            os.close(guard_descriptor)
            guard_path.unlink(missing_ok=True)
            raise
        return _PublicationAnchor(
            parent=parent,
            identity=identity,
            directory_descriptor=None,
            guard_descriptor=guard_descriptor,
            guard_path=guard_path,
        )
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        directory_descriptor = os.open(parent, flags)
    except OSError as exc:
        raise PureDocBenchAdapterClassifierValidationError(
            "output parent cannot be anchored"
        ) from exc
    opened = os.fstat(directory_descriptor)
    if not stat.S_ISDIR(opened.st_mode) or (opened.st_dev, opened.st_ino, opened.st_mode) != (
        identity.device,
        identity.inode,
        identity.mode,
    ):
        os.close(directory_descriptor)
        raise PureDocBenchAdapterClassifierValidationError("output parent anchor identity drifted")
    return _PublicationAnchor(
        parent=parent,
        identity=identity,
        directory_descriptor=directory_descriptor,
        guard_descriptor=None,
        guard_path=None,
    )


def _close_publication_anchor(anchor: _PublicationAnchor) -> None:
    failures: list[OSError] = []
    if anchor.guard_descriptor is not None:
        try:
            os.close(anchor.guard_descriptor)
        except OSError as exc:
            failures.append(exc)
    if anchor.guard_path is not None:
        try:
            anchor.guard_path.unlink(missing_ok=True)
        except OSError as exc:
            failures.append(exc)
    if anchor.directory_descriptor is not None:
        try:
            os.close(anchor.directory_descriptor)
        except OSError as exc:
            failures.append(exc)
    if failures:
        raise PureDocBenchAdapterClassifierValidationError(
            "output publication anchor cleanup failed"
        ) from failures[0]


def _anchored_stat(anchor: _PublicationAnchor, name: str, path: Path) -> os.stat_result:
    if anchor.directory_descriptor is not None:
        return os.stat(name, dir_fd=anchor.directory_descriptor, follow_symlinks=False)
    return path.stat(follow_symlinks=False)


def _opened_file_identity(
    anchor: _PublicationAnchor, descriptor: int, *, name: str, path: Path, label: str
) -> tuple[int, int]:
    opened = os.fstat(descriptor)
    try:
        details = _anchored_stat(anchor, name, path)
    except OSError as exc:
        raise PureDocBenchAdapterClassifierValidationError(
            f"{label} identity cannot be inspected"
        ) from exc
    if (
        not stat.S_ISREG(opened.st_mode)
        or opened.st_nlink != 1
        or (opened.st_dev, opened.st_ino) != (details.st_dev, details.st_ino)
    ):
        raise PureDocBenchAdapterClassifierValidationError(
            f"{label} path and opened identity differ"
        )
    return (opened.st_dev, opened.st_ino)


def _anchored_file_identity(
    anchor: _PublicationAnchor, *, name: str, path: Path, label: str
) -> tuple[int, int]:
    try:
        details = _anchored_stat(anchor, name, path)
    except OSError as exc:
        raise PureDocBenchAdapterClassifierValidationError(
            f"{label} identity cannot be inspected"
        ) from exc
    if not stat.S_ISREG(details.st_mode) or details.st_nlink < 1:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be a linked regular file")
    return (details.st_dev, details.st_ino)


def _create_anchored_temporary(
    anchor: _PublicationAnchor, *, output_name: str
) -> tuple[int, str, Path]:
    if anchor.directory_descriptor is None:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{output_name}.", suffix=".tmp", dir=anchor.parent
        )
        path = Path(temporary_name)
        return descriptor, path.name, path
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    for _ in range(10):
        name = f".{output_name}.{secrets.token_hex(12)}.tmp"
        try:
            descriptor = os.open(name, flags, 0o600, dir_fd=anchor.directory_descriptor)
        except FileExistsError:
            continue
        return descriptor, name, anchor.parent / name
    raise PureDocBenchAdapterClassifierValidationError("temporary output name space exhausted")


def _anchored_link(
    anchor: _PublicationAnchor, *, source_name: str, source_path: Path, output: Path
) -> None:
    if anchor.directory_descriptor is None:
        os.link(source_path, output)
        return
    os.link(
        source_name,
        output.name,
        src_dir_fd=anchor.directory_descriptor,
        dst_dir_fd=anchor.directory_descriptor,
        follow_symlinks=False,
    )


def _anchored_unlink(anchor: _PublicationAnchor, *, name: str, path: Path) -> None:
    try:
        if anchor.directory_descriptor is None:
            path.unlink(missing_ok=True)
        else:
            os.unlink(name, dir_fd=anchor.directory_descriptor)
    except FileNotFoundError:
        pass


def _cleanup_publication(
    anchor: _PublicationAnchor,
    *,
    temporary_name: str | None,
    temporary_path: Path | None,
    output: Path,
    remove_output: bool,
) -> tuple[tuple[str, BaseException], ...]:
    failures: list[tuple[str, BaseException]] = []
    if temporary_name is not None and temporary_path is not None:
        try:
            _anchored_unlink(anchor, name=temporary_name, path=temporary_path)
        except BaseException as exc:
            failures.append(("temporary output", exc))
    if remove_output:
        try:
            _anchored_unlink(anchor, name=output.name, path=output)
        except BaseException as exc:
            failures.append(("published output", exc))
    try:
        _close_publication_anchor(anchor)
    except BaseException as exc:
        failures.append(("publication anchor", exc))
    return tuple(failures)


def _read_anchored_regular_file(
    anchor: _PublicationAnchor, *, name: str, path: Path, max_bytes: int, label: str
) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    if anchor.directory_descriptor is None:
        descriptor = os.open(path, flags)
    else:
        descriptor = os.open(name, flags, dir_fd=anchor.directory_descriptor)
    try:
        identity = _opened_file_identity(anchor, descriptor, name=name, path=path, label=label)
        before = os.fstat(descriptor)
        if before.st_size < 1 or before.st_size > max_bytes:
            raise PureDocBenchAdapterClassifierValidationError(f"{label} size is out of bounds")
        chunks: list[bytes] = []
        remaining = before.st_size
        while remaining:
            chunk = os.read(descriptor, min(1024 * 1024, remaining))
            if not chunk:
                raise PureDocBenchAdapterClassifierValidationError(f"{label} was truncated")
            chunks.append(chunk)
            remaining -= len(chunk)
        if os.read(descriptor, 1):
            raise PureDocBenchAdapterClassifierValidationError(f"{label} grew while reading")
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev,
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
        ) or _anchored_file_identity(anchor, name=name, path=path, label=label) != identity:
            raise PureDocBenchAdapterClassifierValidationError(f"{label} changed while reading")
        return b"".join(chunks)
    finally:
        os.close(descriptor)


def _read_regular_file(path: Path, *, max_bytes: int, label: str) -> _FileSnapshot:
    if _path_has_link_component(path):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} path is link-backed")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as exc:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} cannot be opened") from exc
    try:
        before = os.fstat(descriptor)
        try:
            path_before = path.stat(follow_symlinks=False)
        except OSError as exc:
            raise PureDocBenchAdapterClassifierValidationError(
                f"{label} path identity cannot be inspected"
            ) from exc
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise PureDocBenchAdapterClassifierValidationError(
                f"{label} must be a single-link regular file"
            )
        if (path_before.st_dev, path_before.st_ino) != (before.st_dev, before.st_ino):
            raise PureDocBenchAdapterClassifierValidationError(
                f"{label} path and opened identity differ"
            )
        if before.st_size < 1 or before.st_size > max_bytes:
            raise PureDocBenchAdapterClassifierValidationError(f"{label} size is out of bounds")
        chunks: list[bytes] = []
        remaining = before.st_size
        while remaining:
            chunk = os.read(descriptor, min(1024 * 1024, remaining))
            if not chunk:
                raise PureDocBenchAdapterClassifierValidationError(f"{label} was truncated")
            chunks.append(chunk)
            remaining -= len(chunk)
        if os.read(descriptor, 1):
            raise PureDocBenchAdapterClassifierValidationError(f"{label} grew while reading")
        after = os.fstat(descriptor)
        try:
            path_after = path.stat(follow_symlinks=False)
        except OSError as exc:
            raise PureDocBenchAdapterClassifierValidationError(
                f"{label} path identity changed while reading"
            ) from exc
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev,
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
        ):
            raise PureDocBenchAdapterClassifierValidationError(f"{label} changed while reading")
        if (path_after.st_dev, path_after.st_ino) != (after.st_dev, after.st_ino):
            raise PureDocBenchAdapterClassifierValidationError(
                f"{label} path was replaced while reading"
            )
    finally:
        os.close(descriptor)
    data = b"".join(chunks)
    return _FileSnapshot(data=data, sha256=_sha256_bytes(data), size_bytes=len(data))


def _revalidate_snapshot(
    path: Path, snapshot: _FileSnapshot, *, max_bytes: int, label: str
) -> None:
    if _read_regular_file(path, max_bytes=max_bytes, label=label) != snapshot:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} drifted during adaptation")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PureDocBenchAdapterClassifierValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _decode_json(data: bytes, *, label: str) -> Mapping[str, object]:
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} is invalid JSON") from exc
    if not isinstance(value, dict):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be an object")
    return cast("Mapping[str, object]", value)


def _object(value: object, *, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be an object")
    return cast("Mapping[str, object]", value)


def _array(value: object, *, label: str) -> Sequence[object]:
    if not isinstance(value, list):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be an array")
    return cast("Sequence[object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be a non-empty string")
    return value


def _exact_int(value: object, *, label: str) -> int:
    if type(value) is not int:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be an integer")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if len(text) != _SHA256_LENGTH or any(
        character not in "0123456789abcdef" for character in text
    ):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} must be lowercase SHA-256")
    return text


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise PureDocBenchAdapterClassifierValidationError(f"{label} keys drifted")


def _safe_relative(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    relative = PurePosixPath(text)
    if (
        relative.is_absolute()
        or "\\" in text
        or ":" in text
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise PureDocBenchAdapterClassifierValidationError(f"{label} is not a safe relative path")
    return relative.as_posix()


def load_puredocbench_adapter_classifier_policy_v1() -> PureDocBenchAdapterClassifierPolicy:
    snapshot = _read_regular_file(
        P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_PATH,
        max_bytes=_MAX_POLICY_BYTES,
        label="adapter/classifier policy",
    )
    if snapshot.sha256 != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256:
        raise PureDocBenchAdapterClassifierValidationError("adapter/classifier policy SHA drifted")
    payload = _decode_json(snapshot.data, label="adapter/classifier policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter",
                "adapter_id",
                "classifier",
                "classifier_policy_id",
                "dataset",
                "expected_classification_counts",
                "gate_id",
                "nonclaims",
                "role_isolation",
                "schema_version",
            }
        ),
        label="adapter/classifier policy",
    )
    if (
        payload["schema_version"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SCHEMA
        or payload["gate_id"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != P6_Q01_PUREDOCBENCH_ADAPTER_ID
        or payload["classifier_policy_id"] != P6_Q01_PUREDOCBENCH_CLASSIFIER_POLICY_ID
    ):
        raise PureDocBenchAdapterClassifierValidationError(
            "adapter/classifier policy identity drifted"
        )
    dataset = _object(payload["dataset"], label="policy dataset")
    expected_dataset: Mapping[str, object] = {
        "acquisition_receipt_sha256": _EXPECTED_ACQUISITION_RECEIPT_SHA256,
        "corpus_file_count": _EXPECTED_CORPUS_FILE_COUNT,
        "corpus_size_bytes": _EXPECTED_CORPUS_SIZE_BYTES,
        "dataset_id": _DATASET_ID,
        "hf_revision": _HF_REVISION,
        "release_manifest_sha256": _EXPECTED_RELEASE_MANIFEST_SHA256,
        "source_group_count": _EXPECTED_PAGE_COUNT,
        "source_groups_sha256": _EXPECTED_SOURCE_GROUPS_SHA256,
    }
    if dataset != expected_dataset:
        raise PureDocBenchAdapterClassifierValidationError("policy dataset binding drifted")
    adapter = _object(payload["adapter"], label="policy adapter")
    expected_adapter: Mapping[str, object] = {
        "ground_truth_content_persisted": False,
        "ground_truth_format": "puredocbench_layout_dets_json_v1",
        "input_bytes_persisted": False,
        "public_artifact_allowed": False,
        "role_group_policy": ("domain_separated_dataset_revision_category_subcategory_sha256_v1"),
        "source_case_ref_policy": ("domain_separated_dataset_revision_and_page_id_sha256_v1"),
        "source_group_policy": ("domain_separated_dataset_revision_and_page_id_sha256_v1"),
        "track_siblings_share_source_and_role_groups": True,
    }
    if adapter != expected_adapter:
        raise PureDocBenchAdapterClassifierValidationError("adapter policy drifted")
    role_isolation = _object(payload["role_isolation"], label="policy role isolation")
    expected_role_isolation: Mapping[str, object] = {
        "assignment_status": "not_assigned_pending_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "role_group_key": "category/subcategory",
        "track_siblings_must_share_role": True,
    }
    if role_isolation != expected_role_isolation:
        raise PureDocBenchAdapterClassifierValidationError("role-isolation policy drifted")
    counts = _object(payload["expected_classification_counts"], label="policy counts")
    expected_counts: Mapping[str, object] = {
        "clean_candidate": _EXPECTED_CLEAN_COUNT,
        "digital_degraded_excluded": _EXPECTED_PAGE_COUNT,
        "real_degraded_candidate": _EXPECTED_REAL_DEGRADED_COUNT,
        "role_group_count": _EXPECTED_ROLE_GROUP_COUNT,
        "screenshot_compressed_excluded": _EXPECTED_SCREENSHOT_EXCLUDED_COUNT,
        "total_candidate_cases": _EXPECTED_CASE_COUNT,
    }
    if counts != expected_counts:
        raise PureDocBenchAdapterClassifierValidationError("policy classification counts drifted")
    classifier = _object(payload["classifier"], label="policy classifier")
    _exact_keys(
        classifier,
        frozenset({"clean", "degraded", "forbidden_inputs", "provider_output_allowed"}),
        label="policy classifier",
    )
    clean = _object(classifier["clean"], label="policy clean classifier")
    if clean != {
        "evidence_kind": "publisher_clean_track_and_pinned_release_manifest",
        "track": "clean",
    }:
        raise PureDocBenchAdapterClassifierValidationError("clean classifier policy drifted")
    degraded = _object(classifier.get("degraded"), label="policy degraded classifier")
    _exact_keys(
        degraded,
        frozenset(
            {
                "eligible_evidence_kind",
                "eligible_real_chain_labels",
                "excluded_real_chain_labels",
                "synthetic_or_digital_track_satisfies_real_degraded",
                "track",
            }
        ),
        label="policy degraded classifier",
    )
    eligible = _array(degraded["eligible_real_chain_labels"], label="eligible labels")
    if tuple(eligible) != tuple(sorted(_ELIGIBLE_REAL_CHAIN_LABELS)):
        raise PureDocBenchAdapterClassifierValidationError("eligible real-chain labels drifted")
    excluded = _array(degraded.get("excluded_real_chain_labels"), label="excluded labels")
    if tuple(excluded) != tuple(sorted(_EXCLUDED_REAL_CHAIN_LABELS)):
        raise PureDocBenchAdapterClassifierValidationError("excluded real-chain labels drifted")
    if (
        degraded["eligible_evidence_kind"] != "publisher_physical_or_capture_chain_metadata"
        or degraded["synthetic_or_digital_track_satisfies_real_degraded"] is not False
        or degraded["track"] != "real_degraded"
        or tuple(_array(classifier["forbidden_inputs"], label="forbidden classifier inputs"))
        != _FORBIDDEN_CLASSIFIER_INPUTS
        or classifier["provider_output_allowed"] is not False
    ):
        raise PureDocBenchAdapterClassifierValidationError("degraded classifier policy drifted")
    if tuple(_array(payload["nonclaims"], label="policy nonclaims")) != _NONCLAIMS:
        raise PureDocBenchAdapterClassifierValidationError("policy nonclaims drifted")
    return PureDocBenchAdapterClassifierPolicy(
        policy_sha256=snapshot.sha256,
        role_group_policy=cast("str", adapter["role_group_policy"]),
        source_case_ref_policy=cast("str", adapter["source_case_ref_policy"]),
        source_group_policy=cast("str", adapter["source_group_policy"]),
        expected_page_count=_EXPECTED_PAGE_COUNT,
        expected_clean_count=_EXPECTED_CLEAN_COUNT,
        expected_real_degraded_count=_EXPECTED_REAL_DEGRADED_COUNT,
        expected_screenshot_excluded_count=_EXPECTED_SCREENSHOT_EXCLUDED_COUNT,
        expected_case_count=_EXPECTED_CASE_COUNT,
    )


def _parse_source_groups(
    payload: Mapping[str, object], *, expected_count: int
) -> Mapping[str, _SourceGroup]:
    _exact_keys(
        payload,
        frozenset({"dataset_id", "schema_version", "source_group_count", "source_groups"}),
        label="source-group evidence",
    )
    raw_groups = _array(payload["source_groups"], label="source groups")
    if (
        payload["dataset_id"] != _DATASET_ID
        or payload["schema_version"] != "kernel_p_phase6_puredocbench_source_groups_v1"
        or _exact_int(payload["source_group_count"], label="source_group_count") != expected_count
        or len(raw_groups) != expected_count
    ):
        raise PureDocBenchAdapterClassifierValidationError("source-group identity or count drifted")
    groups: dict[str, _SourceGroup] = {}
    for index, raw_group in enumerate(raw_groups):
        group = _object(raw_group, label=f"source_groups[{index}]")
        _exact_keys(group, frozenset({"files", "page_id"}), label=f"source_groups[{index}]")
        page_id = _safe_relative(group["page_id"], label=f"source_groups[{index}].page_id")
        if page_id in groups:
            raise PureDocBenchAdapterClassifierValidationError("duplicate source page_id")
        raw_files = _object(group["files"], label=f"source_groups[{index}].files")
        if frozenset(raw_files) != _SOURCE_FILE_KINDS:
            raise PureDocBenchAdapterClassifierValidationError("source-group file kinds drifted")
        files: dict[str, _SourceDescriptor] = {}
        for kind, raw_descriptor in raw_files.items():
            descriptor = _object(raw_descriptor, label=f"source file {kind}")
            _exact_keys(
                descriptor, frozenset({"path", "sha256", "size_bytes"}), label=f"source file {kind}"
            )
            files[kind] = _SourceDescriptor(
                path=_safe_relative(descriptor["path"], label=f"source file {kind}.path"),
                sha256=_sha256(descriptor["sha256"], label=f"source file {kind}.sha256"),
                size_bytes=_exact_int(
                    descriptor["size_bytes"], label=f"source file {kind}.size_bytes"
                ),
            )
            if files[kind].size_bytes < 1:
                raise PureDocBenchAdapterClassifierValidationError(
                    "source file size must be positive"
                )
        groups[page_id] = _SourceGroup(page_id=page_id, files=files)
    if tuple(groups) != tuple(sorted(groups)):
        raise PureDocBenchAdapterClassifierValidationError("source-group order drifted")
    return groups


def _parse_release_rows(data: bytes, *, expected_count: int) -> tuple[Mapping[str, str], ...]:
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise PureDocBenchAdapterClassifierValidationError("release manifest is not UTF-8") from exc
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if tuple(reader.fieldnames or ()) != _MANIFEST_COLUMNS:
        raise PureDocBenchAdapterClassifierValidationError("release manifest columns drifted")
    rows: list[Mapping[str, str]] = []
    for index, raw in enumerate(reader):
        if None in raw or any(value is None for value in raw.values()):
            raise PureDocBenchAdapterClassifierValidationError(f"release row {index} is malformed")
        row = cast("dict[str, str]", raw)
        if set(row) != set(_MANIFEST_COLUMNS):
            raise PureDocBenchAdapterClassifierValidationError("release row columns drifted")
        rows.append(row)
    if len(rows) != expected_count:
        raise PureDocBenchAdapterClassifierValidationError("release manifest row count drifted")
    page_ids = tuple(row["page_id"] for row in rows)
    if len(set(page_ids)) != len(page_ids) or page_ids != tuple(sorted(page_ids)):
        raise PureDocBenchAdapterClassifierValidationError("release manifest page order drifted")
    return tuple(rows)


def classify_puredocbench_track_test_seam_v1(
    *, track: str, real_chain_label: str | None = None
) -> tuple[str, ...]:
    if track == "clean" and real_chain_label is None:
        return ("clean_candidate",)
    if track == "digital_degraded" and real_chain_label is None:
        return ("digital_degraded_excluded",)
    if track != "real_degraded" or not real_chain_label:
        raise PureDocBenchAdapterClassifierValidationError(
            "unknown or malformed track classification"
        )
    if real_chain_label in _EXCLUDED_REAL_CHAIN_LABELS:
        return ("screenshot_compressed_excluded",)
    if real_chain_label in _ELIGIBLE_REAL_CHAIN_LABELS:
        return ("real_degraded_candidate",)
    raise PureDocBenchAdapterClassifierValidationError("unknown real-degraded chain label")


def _expected_track_path(track: str, relative: str) -> str:
    prefix = "gt" if track == "gt" else "html" if track == "html" else f"images/{track}"
    return f"{prefix}/{_safe_relative(relative, label=f'{track} relative path')}"


def _opaque_ref(kind: str, *values: str) -> str:
    return _semantic_sha256({"kind": kind, "values": list(values)})


def _case(
    *,
    group: _SourceGroup,
    row: Mapping[str, str],
    track: str,
    slice_id: str,
    evidence_kind: str,
    policy_sha256: str,
) -> dict[str, object]:
    source_case_ref = _opaque_ref("source_case", _DATASET_ID, _HF_REVISION, group.page_id)
    source_group_ref = _opaque_ref("source_group", _DATASET_ID, _HF_REVISION, group.page_id)
    role_group = "/".join(group.page_id.split("/")[:2])
    role_group_ref = _opaque_ref("role_group", _DATASET_ID, _HF_REVISION, role_group)
    input_descriptor = group.files[track]
    truth_descriptor = group.files["gt"]
    evidence_payload: Mapping[str, object] = {
        "capture_method": row["capture_method"],
        "evidence_kind": evidence_kind,
        "lighting_condition": row["lighting_condition"],
        "page_id": group.page_id,
        "paper_condition": row["paper_condition"],
        "real_chain_label": row["real_chain_label"],
        "track": track,
    }
    case_id = _opaque_ref("case", source_case_ref, track, policy_sha256)
    return {
        "case_id": case_id,
        "classifier_evidence_kind": evidence_kind,
        "classifier_evidence_sha256": _semantic_sha256(evidence_payload),
        "evaluation_role": None,
        "ground_truth": {
            "format": "puredocbench_layout_dets_json_v1",
            "sha256": truth_descriptor.sha256,
            "size_bytes": truth_descriptor.size_bytes,
        },
        "input": {
            "sha256": input_descriptor.sha256,
            "size_bytes": input_descriptor.size_bytes,
            "track": track,
        },
        "role_eligible": False,
        "role_group_ref": role_group_ref,
        "slice_candidates": [slice_id],
        "source_case_ref": source_case_ref,
        "source_group_ref": source_group_ref,
    }


def _validate_release_row(row: Mapping[str, str], group: _SourceGroup) -> None:
    page_id = _safe_relative(row["page_id"], label="release page_id")
    parts = page_id.split("/")
    if len(parts) < 3 or row["category"] != parts[0] or row["subcategory"] != parts[1]:
        raise PureDocBenchAdapterClassifierValidationError("release category grouping drifted")
    if row["page_info_matches_expected"] != "true":
        raise PureDocBenchAdapterClassifierValidationError("page-info source alignment failed")
    expected_paths = {
        "gt": _expected_track_path("gt", row["gt_rel"]),
        "html": _expected_track_path("html", row["html_rel"]),
        "clean": _expected_track_path("clean", row["clean_rel"]),
        "digital_degraded": _expected_track_path("digital_degraded", row["digital_rel"]),
        "real_degraded": _expected_track_path("real_degraded", row["real_rel"]),
    }
    if any(group.files[kind].path != expected for kind, expected in expected_paths.items()):
        raise PureDocBenchAdapterClassifierValidationError(
            "release/source-group path binding drifted"
        )
    if row["page_info_image_path"] != row["clean_rel"]:
        raise PureDocBenchAdapterClassifierValidationError("page-info image binding drifted")
    for label in (
        "real_chain_label",
        "real_chain_cn",
        "paper_condition",
        "lighting_condition",
        "capture_method",
    ):
        _string(row[label], label=f"release {label}")


def _build_manifest(
    *,
    source_groups_payload: Mapping[str, object],
    release_manifest_bytes: bytes,
    acquisition: PureDocBenchAcquisitionVerification,
    policy: PureDocBenchAdapterClassifierPolicy,
    expected_case_set_sha256: str | None,
) -> dict[str, object]:
    if (
        acquisition.corpus_file_count != _EXPECTED_CORPUS_FILE_COUNT
        or acquisition.corpus_size_bytes != _EXPECTED_CORPUS_SIZE_BYTES
        or acquisition.source_group_count != policy.expected_page_count
        or not acquisition.cleanup_complete
    ):
        raise PureDocBenchAdapterClassifierValidationError("acquisition verification drifted")
    groups = _parse_source_groups(source_groups_payload, expected_count=policy.expected_page_count)
    rows = _parse_release_rows(release_manifest_bytes, expected_count=policy.expected_page_count)
    cases: list[dict[str, object]] = []
    screenshot_excluded = 0
    for row in rows:
        page_id = _safe_relative(row["page_id"], label="release page_id")
        group = groups.get(page_id)
        if group is None:
            raise PureDocBenchAdapterClassifierValidationError(
                "release page is absent from source groups"
            )
        _validate_release_row(row, group)
        cases.append(
            _case(
                group=group,
                row=row,
                track="clean",
                slice_id="clean",
                evidence_kind="publisher_clean_track_and_pinned_release_manifest",
                policy_sha256=policy.policy_sha256,
            )
        )
        classification = classify_puredocbench_track_test_seam_v1(
            track="real_degraded", real_chain_label=row["real_chain_label"]
        )
        if classification == ("screenshot_compressed_excluded",):
            screenshot_excluded += 1
            continue
        cases.append(
            _case(
                group=group,
                row=row,
                track="real_degraded",
                slice_id="degraded",
                evidence_kind="publisher_physical_or_capture_chain_metadata",
                policy_sha256=policy.policy_sha256,
            )
        )
    if set(groups) != {row["page_id"] for row in rows}:
        raise PureDocBenchAdapterClassifierValidationError(
            "release manifest does not close source groups"
        )
    cases.sort(key=lambda case: cast("str", case["case_id"]))
    if (
        len(cases) != policy.expected_case_count
        or screenshot_excluded != policy.expected_screenshot_excluded_count
        or sum(case["slice_candidates"] == ["clean"] for case in cases)
        != policy.expected_clean_count
        or sum(case["slice_candidates"] == ["degraded"] for case in cases)
        != policy.expected_real_degraded_count
    ):
        raise PureDocBenchAdapterClassifierValidationError("observed classification counts drifted")
    source_group_refs = {cast("str", case["source_group_ref"]) for case in cases}
    role_group_refs = {cast("str", case["role_group_ref"]) for case in cases}
    manifest: dict[str, object] = {
        "acquisition": {
            "acquisition_receipt_sha256": _EXPECTED_ACQUISITION_RECEIPT_SHA256,
            "corpus_file_count": acquisition.corpus_file_count,
            "corpus_size_bytes": acquisition.corpus_size_bytes,
            "release_manifest_sha256": _EXPECTED_RELEASE_MANIFEST_SHA256,
            "source_groups_sha256": _EXPECTED_SOURCE_GROUPS_SHA256,
        },
        "adapter_id": P6_Q01_PUREDOCBENCH_ADAPTER_ID,
        "authority_granted": False,
        "case_count": len(cases),
        "case_set_sha256": _semantic_sha256(cases),
        "cases": cases,
        "classification_counts": {
            "clean_candidate": policy.expected_clean_count,
            "digital_degraded_excluded": policy.expected_page_count,
            "real_degraded_candidate": policy.expected_real_degraded_count,
            "screenshot_compressed_excluded": screenshot_excluded,
        },
        "classifier_policy_id": P6_Q01_PUREDOCBENCH_CLASSIFIER_POLICY_ID,
        "dataset_id": _DATASET_ID,
        "gate_id": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_GATE_ID,
        "ground_truth_content_persisted": False,
        "hf_revision": _HF_REVISION,
        "input_bytes_persisted": False,
        "nonclaims": list(_NONCLAIMS),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "not_assigned_pending_role_authority_gate",
            "required_roles": ["calibration", "candidate", "holdout"],
            "role_group_count": len(role_group_refs),
            "track_siblings_must_share_role": True,
        },
        "schema_version": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA,
        "source_group_count": len(source_group_refs),
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _semantic_sha256(manifest)
    return _validate_puredocbench_adapter_classifier_manifest_v1(
        manifest,
        expected_case_set_sha256=expected_case_set_sha256,
    )


def _validate_puredocbench_adapter_classifier_manifest_v1(
    value: Mapping[str, object],
    *,
    expected_case_set_sha256: str | None,
) -> dict[str, object]:
    expected_keys = frozenset(
        {
            "acquisition",
            "adapter_id",
            "authority_granted",
            "case_count",
            "case_set_sha256",
            "cases",
            "classification_counts",
            "classifier_policy_id",
            "dataset_id",
            "gate_id",
            "ground_truth_content_persisted",
            "hf_revision",
            "input_bytes_persisted",
            "manifest_sha256",
            "nonclaims",
            "policy_sha256",
            "provider_executed",
            "public_artifact_allowed",
            "role_assignment",
            "schema_version",
            "source_group_count",
            "source_verified",
        }
    )
    _exact_keys(value, expected_keys, label="adapter/classifier manifest")
    if (
        value["schema_version"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA
        or value["gate_id"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_GATE_ID
        or value["dataset_id"] != _DATASET_ID
        or value["hf_revision"] != _HF_REVISION
        or value["adapter_id"] != P6_Q01_PUREDOCBENCH_ADAPTER_ID
        or value["classifier_policy_id"] != P6_Q01_PUREDOCBENCH_CLASSIFIER_POLICY_ID
        or value["policy_sha256"] != P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
    ):
        raise PureDocBenchAdapterClassifierValidationError("manifest identity drifted")
    for field in (
        "authority_granted",
        "ground_truth_content_persisted",
        "input_bytes_persisted",
        "provider_executed",
        "public_artifact_allowed",
    ):
        if value[field] is not False:
            raise PureDocBenchAdapterClassifierValidationError(f"manifest {field} overclaims")
    if value["source_verified"] is not True:
        raise PureDocBenchAdapterClassifierValidationError("manifest source is not verified")
    acquisition = _object(value["acquisition"], label="manifest acquisition")
    expected_acquisition: Mapping[str, object] = {
        "acquisition_receipt_sha256": _EXPECTED_ACQUISITION_RECEIPT_SHA256,
        "corpus_file_count": _EXPECTED_CORPUS_FILE_COUNT,
        "corpus_size_bytes": _EXPECTED_CORPUS_SIZE_BYTES,
        "release_manifest_sha256": _EXPECTED_RELEASE_MANIFEST_SHA256,
        "source_groups_sha256": _EXPECTED_SOURCE_GROUPS_SHA256,
    }
    if acquisition != expected_acquisition:
        raise PureDocBenchAdapterClassifierValidationError("manifest acquisition drifted")
    expected_counts: Mapping[str, object] = {
        "clean_candidate": _EXPECTED_CLEAN_COUNT,
        "digital_degraded_excluded": _EXPECTED_PAGE_COUNT,
        "real_degraded_candidate": _EXPECTED_REAL_DEGRADED_COUNT,
        "screenshot_compressed_excluded": _EXPECTED_SCREENSHOT_EXCLUDED_COUNT,
    }
    if _object(value["classification_counts"], label="classification counts") != expected_counts:
        raise PureDocBenchAdapterClassifierValidationError("classification summary drifted")
    if _exact_int(value["source_group_count"], label="source_group_count") != _EXPECTED_PAGE_COUNT:
        raise PureDocBenchAdapterClassifierValidationError("manifest source-group count drifted")
    expected_role_assignment: Mapping[str, object] = {
        "assigned_case_count": 0,
        "assignment_status": "not_assigned_pending_role_authority_gate",
        "required_roles": ["calibration", "candidate", "holdout"],
        "role_group_count": _EXPECTED_ROLE_GROUP_COUNT,
        "track_siblings_must_share_role": True,
    }
    if _object(value["role_assignment"], label="role assignment") != expected_role_assignment:
        raise PureDocBenchAdapterClassifierValidationError("role assignment drifted")
    cases = _array(value["cases"], label="manifest cases")
    if (
        _exact_int(value["case_count"], label="case_count") != len(cases)
        or len(cases) != _EXPECTED_CASE_COUNT
    ):
        raise PureDocBenchAdapterClassifierValidationError("manifest case count drifted")
    normalized_cases: list[Mapping[str, object]] = []
    seen_ids: set[str] = set()
    ordered_ids: list[str] = []
    source_tracks: dict[str, set[str]] = {}
    source_case_refs: dict[str, set[str]] = {}
    source_role_refs: dict[str, set[str]] = {}
    source_truth_refs: dict[str, set[str]] = {}
    for index, raw_case in enumerate(cases):
        case = _object(raw_case, label=f"cases[{index}]")
        _exact_keys(
            case,
            frozenset(
                {
                    "case_id",
                    "classifier_evidence_kind",
                    "classifier_evidence_sha256",
                    "evaluation_role",
                    "ground_truth",
                    "input",
                    "role_eligible",
                    "role_group_ref",
                    "slice_candidates",
                    "source_case_ref",
                    "source_group_ref",
                }
            ),
            label=f"cases[{index}]",
        )
        case_id = _sha256(case["case_id"], label="case_id")
        if (
            case_id in seen_ids
            or case["evaluation_role"] is not None
            or case["role_eligible"] is not False
        ):
            raise PureDocBenchAdapterClassifierValidationError("case role or identity drifted")
        seen_ids.add(case_id)
        ordered_ids.append(case_id)
        source_group_ref = _sha256(case["source_group_ref"], label="source_group_ref")
        source_case_ref = _sha256(case["source_case_ref"], label="source_case_ref")
        if source_case_ref == source_group_ref:
            raise PureDocBenchAdapterClassifierValidationError("case source domains collapsed")
        role_group_ref = _sha256(case["role_group_ref"], label="role_group_ref")
        _sha256(case["classifier_evidence_sha256"], label="classifier_evidence_sha256")
        input_descriptor = _object(case["input"], label="case input")
        _exact_keys(
            input_descriptor, frozenset({"sha256", "size_bytes", "track"}), label="case input"
        )
        track = _string(input_descriptor["track"], label="input track")
        if track not in {"clean", "real_degraded"}:
            raise PureDocBenchAdapterClassifierValidationError("case input track drifted")
        if case_id != _opaque_ref(
            "case",
            source_case_ref,
            track,
            P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
        ):
            raise PureDocBenchAdapterClassifierValidationError("case ID derivation drifted")
        _sha256(input_descriptor["sha256"], label="input sha256")
        if _exact_int(input_descriptor["size_bytes"], label="input size") < 1:
            raise PureDocBenchAdapterClassifierValidationError("input size must be positive")
        truth = _object(case["ground_truth"], label="case ground truth")
        _exact_keys(truth, frozenset({"format", "sha256", "size_bytes"}), label="case ground truth")
        if truth["format"] != "puredocbench_layout_dets_json_v1":
            raise PureDocBenchAdapterClassifierValidationError("ground-truth format drifted")
        truth_sha256 = _sha256(truth["sha256"], label="ground-truth sha256")
        if _exact_int(truth["size_bytes"], label="ground-truth size") < 1:
            raise PureDocBenchAdapterClassifierValidationError("ground-truth size must be positive")
        expected_slice = ["clean"] if track == "clean" else ["degraded"]
        if case["slice_candidates"] != expected_slice:
            raise PureDocBenchAdapterClassifierValidationError("case slice classification drifted")
        expected_evidence_kind = (
            "publisher_clean_track_and_pinned_release_manifest"
            if track == "clean"
            else "publisher_physical_or_capture_chain_metadata"
        )
        if case["classifier_evidence_kind"] != expected_evidence_kind:
            raise PureDocBenchAdapterClassifierValidationError("classifier evidence kind drifted")
        source_tracks.setdefault(source_group_ref, set()).add(track)
        source_case_refs.setdefault(source_group_ref, set()).add(source_case_ref)
        source_role_refs.setdefault(source_group_ref, set()).add(role_group_ref)
        source_truth_refs.setdefault(source_group_ref, set()).add(truth_sha256)
        normalized_cases.append(case)
    if ordered_ids != sorted(ordered_ids):
        raise PureDocBenchAdapterClassifierValidationError("case order drifted")
    if len(source_tracks) != _EXPECTED_PAGE_COUNT or any(
        "clean" not in tracks for tracks in source_tracks.values()
    ):
        raise PureDocBenchAdapterClassifierValidationError("source-group coverage drifted")
    if (
        sum("real_degraded" in tracks for tracks in source_tracks.values())
        != _EXPECTED_REAL_DEGRADED_COUNT
    ):
        raise PureDocBenchAdapterClassifierValidationError("degraded source-group coverage drifted")
    if (
        any(len(refs) != 1 for refs in source_case_refs.values())
        or any(len(refs) != 1 for refs in source_role_refs.values())
        or any(len(refs) != 1 for refs in source_truth_refs.values())
    ):
        raise PureDocBenchAdapterClassifierValidationError("track sibling binding drifted")
    if len({next(iter(refs)) for refs in source_role_refs.values()}) != _EXPECTED_ROLE_GROUP_COUNT:
        raise PureDocBenchAdapterClassifierValidationError("role-group coverage drifted")
    case_set_sha256 = _sha256(value["case_set_sha256"], label="case_set_sha256")
    if case_set_sha256 != _semantic_sha256(normalized_cases):
        raise PureDocBenchAdapterClassifierValidationError("case-set seal drifted")
    if expected_case_set_sha256 is not None and case_set_sha256 != expected_case_set_sha256:
        raise PureDocBenchAdapterClassifierValidationError(
            "authoritative case-set commitment drifted"
        )
    if tuple(_array(value["nonclaims"], label="manifest nonclaims")) != _NONCLAIMS:
        raise PureDocBenchAdapterClassifierValidationError("manifest nonclaims drifted")
    unsigned = dict(value)
    manifest_sha = _sha256(unsigned.pop("manifest_sha256"), label="manifest_sha256")
    if manifest_sha != _semantic_sha256(unsigned):
        raise PureDocBenchAdapterClassifierValidationError("manifest seal drifted")
    return dict(value)


def validate_puredocbench_adapter_classifier_manifest_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    return _validate_puredocbench_adapter_classifier_manifest_v1(
        value,
        expected_case_set_sha256=_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256,
    )


def run_puredocbench_adapter_classifier_test_seam_v1(
    *,
    source_groups_payload: Mapping[str, object],
    release_manifest_bytes: bytes,
    acquisition: PureDocBenchAcquisitionVerification,
) -> dict[str, object]:
    return _build_manifest(
        source_groups_payload=source_groups_payload,
        release_manifest_bytes=release_manifest_bytes,
        acquisition=acquisition,
        policy=load_puredocbench_adapter_classifier_policy_v1(),
        expected_case_set_sha256=None,
    )


def run_puredocbench_adapter_classifier_v1() -> dict[str, object]:
    policy = load_puredocbench_adapter_classifier_policy_v1()
    corpus_root = Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT)
    evidence_root = Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT)
    source_groups_path = evidence_root / _SOURCE_GROUPS_NAME
    manifest_path = corpus_root.joinpath(*_RELEASE_MANIFEST_REL.parts)
    source_groups = _read_regular_file(
        source_groups_path,
        max_bytes=_MAX_SOURCE_GROUPS_BYTES,
        label="source-group evidence",
    )
    release_manifest = _read_regular_file(
        manifest_path,
        max_bytes=_MAX_RELEASE_MANIFEST_BYTES,
        label="release manifest",
    )
    receipt = _read_regular_file(
        P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH,
        max_bytes=_MAX_RECEIPT_BYTES,
        label="repository acquisition receipt",
    )
    if (
        source_groups.sha256 != _EXPECTED_SOURCE_GROUPS_SHA256
        or release_manifest.sha256 != _EXPECTED_RELEASE_MANIFEST_SHA256
        or receipt.sha256 != _EXPECTED_ACQUISITION_RECEIPT_SHA256
    ):
        raise PureDocBenchAdapterClassifierValidationError("pinned source control drifted")
    acquisition = verify_puredocbench_acquisition_v1()
    manifest = _build_manifest(
        source_groups_payload=_decode_json(source_groups.data, label="source-group evidence"),
        release_manifest_bytes=release_manifest.data,
        acquisition=acquisition,
        policy=policy,
        expected_case_set_sha256=_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256,
    )
    _revalidate_snapshot(
        source_groups_path,
        source_groups,
        max_bytes=_MAX_SOURCE_GROUPS_BYTES,
        label="source-group evidence",
    )
    _revalidate_snapshot(
        manifest_path,
        release_manifest,
        max_bytes=_MAX_RELEASE_MANIFEST_BYTES,
        label="release manifest",
    )
    _revalidate_snapshot(
        P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH,
        receipt,
        max_bytes=_MAX_RECEIPT_BYTES,
        label="repository acquisition receipt",
    )
    return manifest


def verify_puredocbench_adapter_classifier_manifest_v1(*, manifest_path: Path) -> dict[str, object]:
    persisted = _decode_json(
        _read_regular_file(
            manifest_path,
            max_bytes=_MAX_OUTPUT_BYTES,
            label="persisted adapter/classifier manifest",
        ).data,
        label="persisted adapter/classifier manifest",
    )
    validate_puredocbench_adapter_classifier_manifest_v1(persisted)
    rebuilt = run_puredocbench_adapter_classifier_v1()
    if persisted != rebuilt:
        raise PureDocBenchAdapterClassifierValidationError(
            "persisted adapter/classifier manifest does not match source reconstruction"
        )
    return rebuilt


def write_puredocbench_adapter_classifier_manifest_v1(*, output_path: Path) -> dict[str, object]:
    requested_output = Path(output_path)
    _boundary_path(requested_output)
    output = Path(os.path.abspath(requested_output))
    _validate_output_candidate(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    _validate_output_candidate(output)
    anchor = _open_publication_anchor(output.parent)
    temporary_name: str | None = None
    temporary_path: Path | None = None
    state = _PublicationState.PREPARED
    validated_result: dict[str, object] | None = None
    primary_error: BaseException | None = None
    try:
        manifest = run_puredocbench_adapter_classifier_v1()
        _validate_output_candidate(output)
        _revalidate_output_parent(output.parent, anchor.identity)
        payload = _canonical_json_bytes(manifest)
        if len(payload) > _MAX_OUTPUT_BYTES:
            raise PureDocBenchAdapterClassifierValidationError(
                "adapter/classifier manifest is too large"
            )
        descriptor, temporary_name, temporary_path = _create_anchored_temporary(
            anchor, output_name=output.name
        )
        with os.fdopen(descriptor, "wb") as stream:
            temporary_identity = _opened_file_identity(
                anchor,
                stream.fileno(),
                name=temporary_name,
                path=temporary_path,
                label="temporary output",
            )
            _revalidate_output_parent(output.parent, anchor.identity)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        if (
            _anchored_file_identity(
                anchor,
                name=temporary_name,
                path=temporary_path,
                label="temporary output",
            )
            != temporary_identity
        ):
            raise PureDocBenchAdapterClassifierValidationError(
                "temporary output identity changed during publication"
            )
        _validate_output_candidate(output)
        _revalidate_output_parent(output.parent, anchor.identity)
        try:
            _anchored_link(
                anchor,
                source_name=temporary_name,
                source_path=temporary_path,
                output=output,
            )
        except OSError as exc:
            raise PureDocBenchAdapterClassifierValidationError(
                "output could not be published without replacement"
            ) from exc
        state = _PublicationState.PUBLISHED_UNVERIFIED
        if (
            _anchored_file_identity(
                anchor,
                name=output.name,
                path=output,
                label="published output",
            )
            != temporary_identity
            or _anchored_file_identity(
                anchor,
                name=temporary_name,
                path=temporary_path,
                label="temporary output",
            )
            != temporary_identity
        ):
            raise PureDocBenchAdapterClassifierValidationError(
                "published output identity differs from temporary output"
            )
        _revalidate_output_parent(output.parent, anchor.identity)
        _anchored_unlink(anchor, name=temporary_name, path=temporary_path)
        temporary_name = None
        temporary_path = None
        persisted = _decode_json(
            _read_anchored_regular_file(
                anchor,
                name=output.name,
                path=output,
                max_bytes=_MAX_OUTPUT_BYTES,
                label="persisted adapter/classifier manifest",
            ),
            label="persisted adapter/classifier manifest",
        )
        _revalidate_output_parent(output.parent, anchor.identity)
        validated = validate_puredocbench_adapter_classifier_manifest_v1(persisted)
        if validated != manifest:
            raise PureDocBenchAdapterClassifierValidationError(
                "persisted adapter/classifier manifest changed during publication"
            )
        state = _PublicationState.VALIDATED_COMMITTED
        validated_result = validated
    except BaseException as exc:
        primary_error = exc

    cleanup_failures = _cleanup_publication(
        anchor,
        temporary_name=temporary_name,
        temporary_path=temporary_path,
        output=output,
        remove_output=state is _PublicationState.PUBLISHED_UNVERIFIED,
    )
    cleanup_labels = tuple(label for label, _failure in cleanup_failures)
    if primary_error is not None:
        if cleanup_failures:
            if (
                state is _PublicationState.PUBLISHED_UNVERIFIED
                and "published output" in cleanup_labels
            ):
                indeterminate_error = PureDocBenchPublicationIndeterminateError(
                    output_path=output,
                    cleanup_failures=cleanup_labels,
                )
                for label, failure in cleanup_failures:
                    indeterminate_error.add_note(
                        f"{label} cleanup failed: {type(failure).__name__}: {failure}"
                    )
                raise indeterminate_error from primary_error
            cleanup_error = PureDocBenchAdapterClassifierValidationError(
                "publication failed and cleanup was incomplete"
            )
            for label, failure in cleanup_failures:
                cleanup_error.add_note(
                    f"{label} cleanup failed: {type(failure).__name__}: {failure}"
                )
            raise cleanup_error from primary_error
        raise primary_error.with_traceback(primary_error.__traceback__)
    if cleanup_failures:
        if state is _PublicationState.VALIDATED_COMMITTED and validated_result is not None:
            committed_error = PureDocBenchPublicationCommittedCleanupError(
                output_path=output,
                manifest_sha256=cast("str", validated_result["manifest_sha256"]),
                cleanup_failures=cleanup_labels,
            )
            for label, failure in cleanup_failures:
                committed_error.add_note(
                    f"{label} cleanup failed: {type(failure).__name__}: {failure}"
                )
            raise committed_error from cleanup_failures[0][1]
        post_commit_error = PureDocBenchAdapterClassifierValidationError(
            "publication cleanup was incomplete"
        )
        for label, failure in cleanup_failures:
            post_commit_error.add_note(
                f"{label} cleanup failed: {type(failure).__name__}: {failure}"
            )
        raise post_commit_error from cleanup_failures[0][1]
    if validated_result is None or state is not _PublicationState.VALIDATED_COMMITTED:
        raise PureDocBenchAdapterClassifierValidationError(
            "publication completed without a validated manifest"
        )
    state = _PublicationState.CLEAN
    return validated_result


__all__ = [
    "P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_GATE_ID",
    "P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA",
    "P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_PATH",
    "P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SCHEMA",
    "P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256",
    "PureDocBenchAdapterClassifierPolicy",
    "PureDocBenchAdapterClassifierValidationError",
    "PureDocBenchPublicationCommittedCleanupError",
    "PureDocBenchPublicationIndeterminateError",
    "classify_puredocbench_track_test_seam_v1",
    "load_puredocbench_adapter_classifier_policy_v1",
    "run_puredocbench_adapter_classifier_test_seam_v1",
    "run_puredocbench_adapter_classifier_v1",
    "validate_puredocbench_adapter_classifier_manifest_v1",
    "verify_puredocbench_adapter_classifier_manifest_v1",
    "write_puredocbench_adapter_classifier_manifest_v1",
]

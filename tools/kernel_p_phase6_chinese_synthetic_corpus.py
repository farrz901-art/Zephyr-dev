from __future__ import annotations

import argparse
import ctypes
import hashlib
import importlib
import json
import os
import shutil
import stat
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from ctypes import wintypes
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Final, Protocol, cast

from zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus import (
    ChineseSyntheticCorpusValidationError,
    build_chinese_synthetic_public_receipt_v1,
    expected_chinese_synthetic_corpus_path_v1,
    load_chinese_synthetic_public_receipt_v1,
    resolve_chinese_synthetic_corpus_root_v1,
    validate_chinese_synthetic_public_receipt_v1,
    verify_chinese_synthetic_corpus_v1,
)

_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
_DEFAULT_RECEIPT_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_synthetic_corpus_receipt.json"
)
_WORK_DIRECTORY_NAME: Final[str] = ".chinese-synthetic-construction-v1"
_MUTATION_LOCK_NAME: Final[str] = ".chinese-synthetic-mutation-v1.lock"
_CONSTRUCTION_JOURNAL_NAME: Final[str] = ".chinese-synthetic-construction-transaction-v1.json"
_CONSTRUCTION_JOURNAL_SCHEMA_V1: Final[str] = "chinese_synthetic_construction_journal_v1"
_CONSTRUCTION_JOURNAL_SCHEMA: Final[str] = "chinese_synthetic_construction_journal_v2"
_CONSTRUCTION_PHASES: Final[frozenset[str]] = frozenset(
    {
        "prepared",
        "receipt_backed_up",
        "corpus_published",
        "receipt_published",
        "pair_verified",
    }
)
_RECONSTRUCTION_JOURNAL_NAME: Final[str] = ".chinese-synthetic-reconstruction-v1.json"
_RECONSTRUCTION_JOURNAL_SCHEMA: Final[str] = "chinese_synthetic_reconstruction_journal_v1"
_RECONSTRUCTION_PHASES: Final[frozenset[str]] = frozenset(
    {
        "prepared",
        "corpus_backed_up",
        "receipt_backed_up",
        "replacement_verified",
    }
)
_MUTATION_THREAD_LOCK = threading.Lock()
_MOVEFILE_REPLACE_EXISTING: Final[int] = 0x1
_MOVEFILE_WRITE_THROUGH: Final[int] = 0x8
_MAXIMUM_JOURNAL_BYTES: Final[int] = 4096
_MAXIMUM_PUBLIC_RECEIPT_BYTES: Final[int] = 256 * 1024
_FILE_ATTRIBUTE_REPARSE_POINT: Final[int] = 0x400


@dataclass(frozen=True)
class _ConstructionJournalState:
    phase: str
    prior_receipt_present: bool
    prior_receipt_sha256: str | None
    prior_receipt_size: int | None


class _MsvcrtLockModule(Protocol):
    LK_NBLCK: int
    LK_UNLCK: int

    def locking(self, fd: int, mode: int, nbytes: int) -> None: ...


class _FcntlLockModule(Protocol):
    LOCK_EX: int
    LOCK_NB: int
    LOCK_UN: int

    def flock(self, fd: int, operation: int) -> None: ...


def _path_entry_exists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise ChineseSyntheticCorpusValidationError(
            f"{path.name} path identity cannot be inspected"
        ) from None
    return True


def _path_has_link_component(path: Path) -> bool:
    current = path.absolute()
    while True:
        try:
            if current.is_symlink() or current.is_junction():
                return True
        except OSError:
            raise ChineseSyntheticCorpusValidationError(
                f"{path.name} path identity cannot be inspected"
            ) from None
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _is_reparse_point(value: os.stat_result) -> bool:
    attributes = getattr(value, "st_file_attributes", 0)
    return bool(attributes & _FILE_ATTRIBUTE_REPARSE_POINT)


def _validate_regular_identity(
    *,
    path: Path,
    before: os.stat_result,
    opened: os.stat_result,
    after: os.stat_result,
    label: str,
) -> None:
    if (
        not stat.S_ISREG(before.st_mode)
        or not stat.S_ISREG(opened.st_mode)
        or not stat.S_ISREG(after.st_mode)
        or before.st_nlink != 1
        or opened.st_nlink != 1
        or after.st_nlink != 1
        or _is_reparse_point(before)
        or _is_reparse_point(opened)
        or _is_reparse_point(after)
        or not os.path.samestat(before, opened)
        or not os.path.samestat(opened, after)
    ):
        raise ChineseSyntheticCorpusValidationError(
            f"{label} must be one stable single-link regular file"
        )


def _open_owned_lock_file(path: Path) -> BinaryIO:
    if _path_has_link_component(path.parent):
        raise ChineseSyntheticCorpusValidationError("mutation lock parent traverses a link")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, 0o600)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(
            "mutation lock cannot be opened safely"
        ) from None
    try:
        before = path.lstat()
        opened = os.fstat(descriptor)
        after = path.lstat()
        _validate_regular_identity(
            path=path,
            before=before,
            opened=opened,
            after=after,
            label="mutation lock",
        )
        return os.fdopen(descriptor, "r+b", buffering=0)
    except Exception:
        os.close(descriptor)
        raise


def _assert_existing_owned_regular_file(
    path: Path,
    *,
    label: str,
    trusted_parent: bool = False,
) -> None:
    if (
        path.is_symlink()
        or path.is_junction()
        or (not trusted_parent and _path_has_link_component(path.parent))
    ):
        raise ChineseSyntheticCorpusValidationError(f"{label} traverses a link")
    try:
        before = path.lstat()
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        try:
            opened = os.fstat(descriptor)
            after = path.lstat()
        finally:
            os.close(descriptor)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be inspected safely") from None
    _validate_regular_identity(
        path=path,
        before=before,
        opened=opened,
        after=after,
        label=label,
    )


def _write_durable_sidecar(path: Path, raw: bytes, *, label: str) -> None:
    if _path_has_link_component(path.parent):
        raise ChineseSyntheticCorpusValidationError(f"{label} parent traverses a link")
    if _path_entry_exists(path):
        _assert_existing_owned_regular_file(path, label=label)
    temporary = path.with_suffix(".json.tmp")
    if _path_entry_exists(temporary):
        raise ChineseSyntheticCorpusValidationError(
            f"{label} temporary file requires operator inspection"
        )
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_EXCL
        | getattr(os, "O_BINARY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        descriptor = os.open(temporary, flags, 0o600)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(
            f"{label} temporary file cannot be created safely"
        ) from None
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            opened = os.fstat(handle.fileno())
        before = temporary.lstat()
        after = temporary.lstat()
        _validate_regular_identity(
            path=temporary,
            before=before,
            opened=opened,
            after=after,
            label=f"{label} temporary file",
        )
        _replace_path(temporary, path)
    except Exception:
        # A failed durable write is retained under the reserved temp name for recovery/inspection.
        raise


def _read_owned_sidecar(
    path: Path,
    *,
    label: str,
    maximum_bytes: int = _MAXIMUM_JOURNAL_BYTES,
) -> bytes:
    if _path_has_link_component(path):
        raise ChineseSyntheticCorpusValidationError(f"{label} traverses a link")
    try:
        before = path.lstat()
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        try:
            opened = os.fstat(descriptor)
            raw = os.read(descriptor, maximum_bytes + 1)
        finally:
            os.close(descriptor)
        after = path.lstat()
    except OSError:
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be read safely") from None
    _validate_regular_identity(
        path=path,
        before=before,
        opened=opened,
        after=after,
        label=label,
    )
    if len(raw) > maximum_bytes or len(raw) != after.st_size:
        raise ChineseSyntheticCorpusValidationError(f"{label} is not bounded and stable")
    return raw


def _unlink_owned_sidecar_if_present(path: Path, *, label: str) -> None:
    if not _path_entry_exists(path):
        return
    _assert_existing_owned_regular_file(path, label=label)
    parent = path.parent.resolve(strict=True)
    path.unlink()
    _sync_directory(parent)


def _sync_regular_file(path: Path, *, trusted_parent: bool = False) -> None:
    _assert_existing_owned_regular_file(
        path,
        label=f"sync target {path.name}",
        trusted_parent=trusted_parent,
    )
    with path.open("r+b") as handle:
        os.fsync(handle.fileno())


def _sync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(path, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _windows_replace_path(source: Path, destination: Path) -> None:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    move_file_ex = kernel32.MoveFileExW
    move_file_ex.argtypes = (wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD)
    move_file_ex.restype = wintypes.BOOL
    flags = _MOVEFILE_REPLACE_EXISTING | _MOVEFILE_WRITE_THROUGH
    if not move_file_ex(str(source), str(destination), flags):
        error = ctypes.get_last_error()
        raise OSError(error, ctypes.FormatError(error), str(source), str(destination))


def _replace_path(source: Path, destination: Path) -> None:
    if _path_has_link_component(source) or _path_has_link_component(destination.parent):
        raise ChineseSyntheticCorpusValidationError("replacement path traverses a link")
    if source.is_file():
        _assert_existing_owned_regular_file(source, label=f"replacement source {source.name}")
    elif not source.is_dir():
        raise ChineseSyntheticCorpusValidationError("replacement source is not a regular path")
    if _path_entry_exists(destination) and (destination.is_symlink() or destination.is_junction()):
        raise ChineseSyntheticCorpusValidationError("replacement destination is a link")
    source_parent = source.parent.resolve(strict=True)
    destination_parent = destination.parent.resolve(strict=True)
    if os.name == "nt":
        _windows_replace_path(source, destination)
    else:
        source.replace(destination)
    if destination.is_file():
        _sync_regular_file(destination)
    _sync_directory(destination_parent)
    if source_parent != destination_parent:
        _sync_directory(source_parent)


def _sync_tree(path: Path) -> None:
    files = sorted(candidate for candidate in path.rglob("*") if candidate.is_file())
    for candidate in files:
        _sync_regular_file(candidate, trusted_parent=True)
    directories = sorted(
        (candidate for candidate in path.rglob("*") if candidate.is_dir()),
        key=lambda candidate: len(candidate.parts),
        reverse=True,
    )
    for candidate in directories:
        _sync_directory(candidate)
    _sync_directory(path)


def _acquire_platform_lock(handle: BinaryIO) -> None:
    handle.seek(0)
    if os.name == "nt":
        windows_module = cast("_MsvcrtLockModule", importlib.import_module("msvcrt"))
        windows_module.locking(handle.fileno(), windows_module.LK_NBLCK, 1)
    else:
        posix_module = cast("_FcntlLockModule", importlib.import_module("fcntl"))
        posix_module.flock(handle.fileno(), posix_module.LOCK_EX | posix_module.LOCK_NB)


def _release_platform_lock(handle: BinaryIO) -> None:
    handle.seek(0)
    if os.name == "nt":
        windows_module = cast("_MsvcrtLockModule", importlib.import_module("msvcrt"))
        windows_module.locking(handle.fileno(), windows_module.LK_UNLCK, 1)
    else:
        posix_module = cast("_FcntlLockModule", importlib.import_module("fcntl"))
        posix_module.flock(handle.fileno(), posix_module.LOCK_UN)


@contextmanager
def _exclusive_mutation(root: Path) -> Iterator[None]:
    if not _MUTATION_THREAD_LOCK.acquire(blocking=False):
        raise ChineseSyntheticCorpusValidationError(
            "another synthetic corpus mutation is already active"
        )
    handle: BinaryIO | None = None
    platform_locked = False
    try:
        lock_path = root / _MUTATION_LOCK_NAME
        handle = _open_owned_lock_file(lock_path)
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
            os.fsync(handle.fileno())
        try:
            _acquire_platform_lock(handle)
        except OSError:
            raise ChineseSyntheticCorpusValidationError(
                "another synthetic corpus mutation is already active"
            ) from None
        platform_locked = True
        yield
    finally:
        try:
            if handle is not None:
                try:
                    if platform_locked:
                        _release_platform_lock(handle)
                finally:
                    handle.close()
        finally:
            _MUTATION_THREAD_LOCK.release()


def _write_public_receipt(path: Path, payload: object) -> None:
    if _path_has_link_component(path.parent):
        raise ChineseSyntheticCorpusValidationError("public receipt parent traverses a link")
    resolved_parent = path.parent.resolve(strict=True)
    if resolved_parent != _DEFAULT_RECEIPT_PATH.parent.resolve(strict=True):
        raise ChineseSyntheticCorpusValidationError("public receipt destination is not authorized")
    raw = json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    _write_durable_sidecar(path, raw, label="public receipt")


def _remove_path(path: Path) -> None:
    if _path_has_link_component(path):
        raise ChineseSyntheticCorpusValidationError(f"refusing to remove linked path {path.name}")
    parent = path.parent.resolve(strict=True)
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()
    _sync_directory(parent)


def _reconstruction_paths(
    *,
    root: Path,
    destination: Path,
) -> tuple[Path, Path, Path, Path, Path]:
    return (
        root / _RECONSTRUCTION_JOURNAL_NAME,
        destination.with_name(f"{destination.name}.pre-hf03-backup"),
        _DEFAULT_RECEIPT_PATH.with_name(f"{_DEFAULT_RECEIPT_PATH.name}.pre-hf03-backup"),
        destination.with_name(f"{destination.name}.failed-hf03"),
        _DEFAULT_RECEIPT_PATH.with_name(f"{_DEFAULT_RECEIPT_PATH.name}.failed-hf03"),
    )


def _construction_paths(*, root: Path) -> tuple[Path, Path]:
    return (
        root / _CONSTRUCTION_JOURNAL_NAME,
        _DEFAULT_RECEIPT_PATH.with_name(
            f"{_DEFAULT_RECEIPT_PATH.name}.pre-hf05-construction-backup"
        ),
    )


def _owned_sidecar_identity(path: Path, *, label: str) -> tuple[str, int]:
    raw = _read_owned_sidecar(
        path,
        label=label,
        maximum_bytes=_MAXIMUM_PUBLIC_RECEIPT_BYTES,
    )
    return hashlib.sha256(raw).hexdigest(), len(raw)


def _validate_construction_receipt_identity(
    *,
    path: Path,
    state: _ConstructionJournalState,
    label: str,
) -> None:
    if state.prior_receipt_sha256 is None or state.prior_receipt_size is None:
        raise ChineseSyntheticCorpusValidationError(
            "legacy construction journal requires the prior receipt backup"
        )
    observed_sha256, observed_size = _owned_sidecar_identity(path, label=label)
    if observed_sha256 != state.prior_receipt_sha256 or observed_size != state.prior_receipt_size:
        raise ChineseSyntheticCorpusValidationError("prior public receipt identity drifted")


def _write_construction_journal(
    path: Path,
    *,
    phase: str,
    prior_receipt_present: bool,
    prior_receipt_sha256: str | None,
    prior_receipt_size: int | None,
) -> None:
    if phase not in _CONSTRUCTION_PHASES:
        raise ChineseSyntheticCorpusValidationError("construction journal phase is invalid")
    if prior_receipt_present:
        if (
            not isinstance(prior_receipt_sha256, str)
            or len(prior_receipt_sha256) != 64
            or any(character not in "0123456789abcdef" for character in prior_receipt_sha256)
            or type(prior_receipt_size) is not int
            or prior_receipt_size < 0
        ):
            raise ChineseSyntheticCorpusValidationError("prior public receipt identity is invalid")
    elif prior_receipt_sha256 is not None or prior_receipt_size is not None:
        raise ChineseSyntheticCorpusValidationError(
            "absent prior public receipt cannot have an identity"
        )
    payload = {
        "phase": phase,
        "prior_receipt_present": prior_receipt_present,
        "prior_receipt_sha256": prior_receipt_sha256,
        "prior_receipt_size": prior_receipt_size,
        "schema_version": _CONSTRUCTION_JOURNAL_SCHEMA,
    }
    raw = (
        json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        + b"\n"
    )
    _write_durable_sidecar(path, raw, label="construction journal")


def _load_construction_journal(path: Path) -> _ConstructionJournalState:
    try:
        value = json.loads(_read_owned_sidecar(path, label="construction journal"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ChineseSyntheticCorpusValidationError("construction journal is invalid") from None
    if type(value) is not dict:
        raise ChineseSyntheticCorpusValidationError("construction journal fields drifted")
    schema_version = value.get("schema_version")
    if schema_version == _CONSTRUCTION_JOURNAL_SCHEMA_V1:
        if (
            set(value) != {"phase", "prior_receipt_present", "schema_version"}
            or value.get("phase") not in _CONSTRUCTION_PHASES
            or type(value.get("prior_receipt_present")) is not bool
        ):
            raise ChineseSyntheticCorpusValidationError("construction journal fields drifted")
        return _ConstructionJournalState(
            phase=cast("str", value["phase"]),
            prior_receipt_present=cast("bool", value["prior_receipt_present"]),
            prior_receipt_sha256=None,
            prior_receipt_size=None,
        )
    if (
        schema_version != _CONSTRUCTION_JOURNAL_SCHEMA
        or set(value)
        != {
            "phase",
            "prior_receipt_present",
            "prior_receipt_sha256",
            "prior_receipt_size",
            "schema_version",
        }
        or value.get("phase") not in _CONSTRUCTION_PHASES
        or type(value.get("prior_receipt_present")) is not bool
    ):
        raise ChineseSyntheticCorpusValidationError("construction journal fields drifted")
    phase = value["phase"]
    prior_receipt_present = value["prior_receipt_present"]
    prior_receipt_sha256 = value["prior_receipt_sha256"]
    prior_receipt_size = value["prior_receipt_size"]
    if not isinstance(phase, str) or not isinstance(prior_receipt_present, bool):
        raise ChineseSyntheticCorpusValidationError("construction journal fields are invalid")
    if prior_receipt_present:
        if (
            not isinstance(prior_receipt_sha256, str)
            or len(prior_receipt_sha256) != 64
            or any(character not in "0123456789abcdef" for character in prior_receipt_sha256)
            or type(prior_receipt_size) is not int
            or prior_receipt_size < 0
        ):
            raise ChineseSyntheticCorpusValidationError(
                "construction journal prior receipt identity is invalid"
            )
    elif prior_receipt_sha256 is not None or prior_receipt_size is not None:
        raise ChineseSyntheticCorpusValidationError(
            "construction journal absent receipt identity drifted"
        )
    return _ConstructionJournalState(
        phase=phase,
        prior_receipt_present=prior_receipt_present,
        prior_receipt_sha256=cast("str | None", prior_receipt_sha256),
        prior_receipt_size=cast("int | None", prior_receipt_size),
    )


def _write_reconstruction_journal(path: Path, *, phase: str) -> None:
    if phase not in _RECONSTRUCTION_PHASES:
        raise ChineseSyntheticCorpusValidationError("reconstruction journal phase is invalid")
    payload = {
        "phase": phase,
        "schema_version": _RECONSTRUCTION_JOURNAL_SCHEMA,
    }
    raw = (
        json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        + b"\n"
    )
    _write_durable_sidecar(path, raw, label="reconstruction journal")


def _load_reconstruction_phase(path: Path) -> str:
    try:
        value = json.loads(_read_owned_sidecar(path, label="reconstruction journal"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal is invalid") from None
    if (
        type(value) is not dict
        or set(value) != {"phase", "schema_version"}
        or value.get("schema_version") != _RECONSTRUCTION_JOURNAL_SCHEMA
        or value.get("phase") not in _RECONSTRUCTION_PHASES
    ):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal fields drifted")
    phase = value["phase"]
    if not isinstance(phase, str):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal phase is invalid")
    return phase


def _validate_current_pair(*, root: Path, destination: Path) -> None:
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
    load_chinese_synthetic_public_receipt_v1(manifest=manifest)


def _assert_construction_rollback_is_safe(
    *,
    state: _ConstructionJournalState,
    receipt_backup: Path,
    destination_was_published: bool,
) -> None:
    if state.prior_receipt_present:
        if state.prior_receipt_sha256 is None or state.prior_receipt_size is None:
            raise ChineseSyntheticCorpusValidationError(
                "legacy construction journal cannot prove prior receipt identity"
            )
        if _path_entry_exists(receipt_backup):
            _assert_existing_owned_regular_file(
                receipt_backup,
                label="prior public receipt backup",
            )
            if state.prior_receipt_sha256 is not None:
                _validate_construction_receipt_identity(
                    path=receipt_backup,
                    state=state,
                    label="prior public receipt backup",
                )
            return
        if not _path_entry_exists(_DEFAULT_RECEIPT_PATH):
            raise ChineseSyntheticCorpusValidationError("prior public receipt cannot be restored")
        _validate_construction_receipt_identity(
            path=_DEFAULT_RECEIPT_PATH,
            state=state,
            label="prior public receipt",
        )
        return
    if (
        _path_entry_exists(_DEFAULT_RECEIPT_PATH)
        and not destination_was_published
        and state.phase in {"prepared", "receipt_backed_up"}
    ):
        raise ChineseSyntheticCorpusValidationError(
            "unowned public receipt requires operator inspection"
        )


def _rollback_construction(
    *,
    root: Path,
    destination: Path,
    state: _ConstructionJournalState,
) -> None:
    journal, receipt_backup = _construction_paths(root=root)
    work = root / _WORK_DIRECTORY_NAME
    destination_was_published = _path_entry_exists(destination)
    _assert_construction_rollback_is_safe(
        state=state,
        receipt_backup=receipt_backup,
        destination_was_published=destination_was_published,
    )
    if destination_was_published:
        if not destination.is_dir() or _path_has_link_component(destination):
            raise ChineseSyntheticCorpusValidationError(
                "incomplete construction corpus requires operator inspection"
            )
        _remove_path(destination)

    receipt_temporary = _DEFAULT_RECEIPT_PATH.with_suffix(".json.tmp")
    _unlink_owned_sidecar_if_present(
        receipt_temporary,
        label="public receipt temporary file",
    )
    if state.prior_receipt_present:
        if _path_entry_exists(receipt_backup):
            _unlink_owned_sidecar_if_present(
                _DEFAULT_RECEIPT_PATH,
                label="incomplete public receipt",
            )
            _replace_path(receipt_backup, _DEFAULT_RECEIPT_PATH)
    elif _path_entry_exists(_DEFAULT_RECEIPT_PATH):
        _unlink_owned_sidecar_if_present(
            _DEFAULT_RECEIPT_PATH,
            label="incomplete public receipt",
        )

    build_completed = destination_was_published or state.phase in {
        "corpus_published",
        "receipt_published",
        "pair_verified",
    }
    if build_completed and _path_entry_exists(work):
        _remove_path(work)
    _unlink_owned_sidecar_if_present(
        journal.with_suffix(".json.tmp"),
        label="construction journal temporary file",
    )
    _unlink_owned_sidecar_if_present(journal, label="construction journal")


def _finalize_construction(*, root: Path, destination: Path) -> None:
    journal, receipt_backup = _construction_paths(root=root)
    _validate_current_pair(root=root, destination=destination)
    work = root / _WORK_DIRECTORY_NAME
    if _path_entry_exists(work):
        _remove_path(work)
    _unlink_owned_sidecar_if_present(
        receipt_backup,
        label="prior public receipt backup",
    )
    _unlink_owned_sidecar_if_present(
        journal.with_suffix(".json.tmp"),
        label="construction journal temporary file",
    )
    _unlink_owned_sidecar_if_present(journal, label="construction journal")


def _recover_construction_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    journal, _ = _construction_paths(root=root)
    state = _load_construction_journal(journal)
    if state.phase == "pair_verified":
        try:
            _validate_current_pair(root=root, destination=destination)
        except ChineseSyntheticCorpusValidationError:
            _rollback_construction(
                root=root,
                destination=destination,
                state=state,
            )
            outcome = "incomplete_construction_rolled_back_after_invalid_pair"
        else:
            _finalize_construction(root=root, destination=destination)
            outcome = "construction_finalized"
    else:
        _rollback_construction(
            root=root,
            destination=destination,
            state=state,
        )
        outcome = "incomplete_construction_rolled_back"
    return {"recovered": True, "recovery_outcome": outcome}


def _rollback_reconstruction(*, root: Path, destination: Path) -> None:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    if corpus_backup.exists():
        if destination.exists():
            if failed_corpus.exists():
                raise ChineseSyntheticCorpusValidationError(
                    "reconstruction failed corpus requires operator inspection"
                )
            _replace_path(destination, failed_corpus)
        _replace_path(corpus_backup, destination)
    if receipt_backup.exists():
        if _DEFAULT_RECEIPT_PATH.exists():
            if failed_receipt.exists():
                raise ChineseSyntheticCorpusValidationError(
                    "reconstruction failed receipt requires operator inspection"
                )
            _replace_path(_DEFAULT_RECEIPT_PATH, failed_receipt)
        _replace_path(receipt_backup, _DEFAULT_RECEIPT_PATH)
    _validate_current_pair(root=root, destination=destination)
    _remove_path(failed_corpus)
    _remove_path(failed_receipt)
    _unlink_owned_sidecar_if_present(
        journal.with_suffix(".json.tmp"),
        label="reconstruction journal temporary file",
    )
    _unlink_owned_sidecar_if_present(journal, label="reconstruction journal")


def _finalize_reconstruction(*, root: Path, destination: Path) -> None:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    _validate_current_pair(root=root, destination=destination)
    _remove_path(corpus_backup)
    _remove_path(receipt_backup)
    _remove_path(failed_corpus)
    _remove_path(failed_receipt)
    _unlink_owned_sidecar_if_present(
        journal.with_suffix(".json.tmp"),
        label="reconstruction journal temporary file",
    )
    _unlink_owned_sidecar_if_present(journal, label="reconstruction journal")


def _recover_reconstruction_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    journal, _, _, _, _ = _reconstruction_paths(root=root, destination=destination)
    phase = _load_reconstruction_phase(journal)
    if phase == "replacement_verified":
        try:
            _validate_current_pair(root=root, destination=destination)
        except ChineseSyntheticCorpusValidationError:
            _, corpus_backup, receipt_backup, _, _ = _reconstruction_paths(
                root=root, destination=destination
            )
            if not corpus_backup.is_dir() or not receipt_backup.is_file():
                raise ChineseSyntheticCorpusValidationError(
                    "verified replacement is invalid and complete prior backups are unavailable"
                ) from None
            _rollback_reconstruction(root=root, destination=destination)
            outcome = "previous_pair_restored_after_invalid_replacement"
        else:
            _finalize_reconstruction(root=root, destination=destination)
            outcome = "replacement_finalized"
    else:
        _rollback_reconstruction(root=root, destination=destination)
        outcome = "previous_pair_restored"
    return {"recovered": True, "recovery_outcome": outcome}


def _recover_reconstruction() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    with _exclusive_mutation(root):
        construction_journal, _ = _construction_paths(root=root)
        reconstruction_journal, _, _, _, _ = _reconstruction_paths(
            root=root,
            destination=destination,
        )
        construction_temp = construction_journal.with_suffix(".json.tmp")
        reconstruction_temp = reconstruction_journal.with_suffix(".json.tmp")
        if not _path_entry_exists(construction_journal) and _path_entry_exists(construction_temp):
            _load_construction_journal(construction_temp)
            _replace_path(construction_temp, construction_journal)
        if not _path_entry_exists(reconstruction_journal) and _path_entry_exists(
            reconstruction_temp
        ):
            _load_reconstruction_phase(reconstruction_temp)
            _replace_path(reconstruction_temp, reconstruction_journal)
        construction_present = _path_entry_exists(construction_journal)
        reconstruction_present = _path_entry_exists(reconstruction_journal)
        if construction_present and reconstruction_present:
            raise ChineseSyntheticCorpusValidationError(
                "multiple mutation journals require operator inspection"
            )
        if construction_present:
            return _recover_construction_under_lock(root=root, destination=destination)
        if reconstruction_present:
            return _recover_reconstruction_under_lock(root=root, destination=destination)
        raise ChineseSyntheticCorpusValidationError("no mutation journal requires recovery")


def _publish_constructed_pair_under_lock(
    *,
    root: Path,
    destination: Path,
    corpus_published: Callable[[], None] | None = None,
    receipt_published: Callable[[], None] | None = None,
) -> dict[str, object]:
    if destination.exists():
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus already exists; verify it instead of overwriting it"
        )
    work = root / _WORK_DIRECTORY_NAME
    if work.exists():
        raise ChineseSyntheticCorpusValidationError(
            "synthetic construction workspace already exists and requires operator inspection"
        )
    work.mkdir()
    first = work / "proof-a"
    second = work / "proof-b"
    build_completed = False
    try:
        public_receipt = build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=first,
            second=second,
        )
        build_completed = True
        manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
        _sync_tree(first)
        destination.parent.mkdir(parents=True, exist_ok=True)
        _replace_path(first, destination)
        if corpus_published is not None:
            corpus_published()
        verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
        validate_chinese_synthetic_public_receipt_v1(public_receipt, manifest=manifest)
        _write_public_receipt(_DEFAULT_RECEIPT_PATH, public_receipt)
        if receipt_published is not None:
            receipt_published()
        _validate_current_pair(root=root, destination=destination)
    finally:
        if build_completed:
            if second.exists():
                shutil.rmtree(second)
            if first.exists():
                shutil.rmtree(first)
            if work.exists() and not any(work.iterdir()):
                work.rmdir()
    determinism = public_receipt.get("determinism")
    if not isinstance(determinism, dict):
        raise ChineseSyntheticCorpusValidationError("public receipt determinism is invalid")
    return {
        "case_count": manifest["case_count"],
        "constructed": True,
        "dataset_id": manifest["dataset_id"],
        "document_group_count": manifest["document_group_count"],
        "manifest_sha256": manifest["manifest_sha256"],
        "determinism_proof_sha256": determinism["proof_sha256"],
    }


def _construct_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    construction_journal, receipt_backup = _construction_paths(root=root)
    reconstruction_paths = _reconstruction_paths(root=root, destination=destination)
    work = root / _WORK_DIRECTORY_NAME
    construction_temp = construction_journal.with_suffix(".json.tmp")
    reconstruction_temp = reconstruction_paths[0].with_suffix(".json.tmp")
    receipt_temp = _DEFAULT_RECEIPT_PATH.with_suffix(".json.tmp")
    if (
        _path_entry_exists(destination)
        or _path_entry_exists(work)
        or _path_entry_exists(construction_journal)
        or _path_entry_exists(construction_temp)
        or _path_entry_exists(receipt_backup)
        or _path_entry_exists(receipt_temp)
        or _path_entry_exists(reconstruction_temp)
        or any(_path_entry_exists(path) for path in reconstruction_paths)
    ):
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus construction requires a clean recoverable transaction boundary"
        )
    prior_receipt_present = _path_entry_exists(_DEFAULT_RECEIPT_PATH)
    prior_receipt_sha256: str | None = None
    prior_receipt_size: int | None = None
    if prior_receipt_present:
        prior_receipt_sha256, prior_receipt_size = _owned_sidecar_identity(
            _DEFAULT_RECEIPT_PATH,
            label="prior public receipt",
        )

    def record_phase(phase: str) -> None:
        _write_construction_journal(
            construction_journal,
            phase=phase,
            prior_receipt_present=prior_receipt_present,
            prior_receipt_sha256=prior_receipt_sha256,
            prior_receipt_size=prior_receipt_size,
        )

    record_phase("prepared")
    result: dict[str, object] | None = None
    try:
        if prior_receipt_present:
            _replace_path(_DEFAULT_RECEIPT_PATH, receipt_backup)
        record_phase("receipt_backed_up")

        def record_corpus_published() -> None:
            record_phase("corpus_published")

        def record_receipt_published() -> None:
            record_phase("receipt_published")

        result = _publish_constructed_pair_under_lock(
            root=root,
            destination=destination,
            corpus_published=record_corpus_published,
            receipt_published=record_receipt_published,
        )
        record_phase("pair_verified")
    except Exception:
        try:
            state = _load_construction_journal(construction_journal)
            if state.phase == "pair_verified":
                recovery = _recover_construction_under_lock(
                    root=root,
                    destination=destination,
                )
                if recovery["recovery_outcome"] == "construction_finalized":
                    if result is None:
                        raise ChineseSyntheticCorpusValidationError(
                            "committed construction result is unavailable"
                        )
                    return result
            else:
                _rollback_construction(
                    root=root,
                    destination=destination,
                    state=state,
                )
        except Exception as recovery_error:
            raise ChineseSyntheticCorpusValidationError(
                "construction recovery is incomplete; journal and evidence were retained"
            ) from recovery_error
        raise
    if result is None:
        raise ChineseSyntheticCorpusValidationError("construction result is unavailable")
    try:
        _finalize_construction(root=root, destination=destination)
    except Exception as recovery_error:
        raise ChineseSyntheticCorpusValidationError(
            "verified construction requires journal recovery finalization"
        ) from recovery_error
    return result


def _construct() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    with _exclusive_mutation(root):
        return _construct_under_lock(root=root, destination=destination)


def _reconstruct_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    construction_journal, construction_receipt_backup = _construction_paths(root=root)
    work = root / _WORK_DIRECTORY_NAME
    receipt_temp = _DEFAULT_RECEIPT_PATH.with_suffix(".json.tmp")
    if (
        not destination.is_dir()
        or not _DEFAULT_RECEIPT_PATH.is_file()
        or _path_entry_exists(work)
        or _path_entry_exists(construction_journal)
        or _path_entry_exists(construction_journal.with_suffix(".json.tmp"))
        or _path_entry_exists(construction_receipt_backup)
        or _path_entry_exists(receipt_temp)
        or _path_entry_exists(journal)
        or _path_entry_exists(journal.with_suffix(".json.tmp"))
        or _path_entry_exists(corpus_backup)
        or _path_entry_exists(receipt_backup)
        or _path_entry_exists(failed_corpus)
        or _path_entry_exists(failed_receipt)
    ):
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus reconstruction requires a clean recoverable transaction boundary"
        )
    _validate_current_pair(root=root, destination=destination)
    _write_reconstruction_journal(journal, phase="prepared")
    result: dict[str, object] | None = None
    try:
        _replace_path(destination, corpus_backup)
        _write_reconstruction_journal(journal, phase="corpus_backed_up")
        _replace_path(_DEFAULT_RECEIPT_PATH, receipt_backup)
        _write_reconstruction_journal(journal, phase="receipt_backed_up")
        result = _publish_constructed_pair_under_lock(root=root, destination=destination)
        _validate_current_pair(root=root, destination=destination)
        _write_reconstruction_journal(journal, phase="replacement_verified")
    except Exception:
        try:
            phase = _load_reconstruction_phase(journal)
            if phase == "replacement_verified":
                recovery = _recover_reconstruction_under_lock(
                    root=root,
                    destination=destination,
                )
                if recovery["recovery_outcome"] == "replacement_finalized":
                    if result is None:
                        raise ChineseSyntheticCorpusValidationError(
                            "committed reconstruction result is unavailable"
                        )
                    result["reconstructed"] = True
                    return result
            else:
                _rollback_reconstruction(root=root, destination=destination)
        except Exception as recovery_error:
            raise ChineseSyntheticCorpusValidationError(
                "reconstruction recovery is incomplete; journal and evidence were retained"
            ) from recovery_error
        raise
    if result is None:
        raise ChineseSyntheticCorpusValidationError("reconstruction result is unavailable")
    try:
        _finalize_reconstruction(root=root, destination=destination)
    except Exception as recovery_error:
        raise ChineseSyntheticCorpusValidationError(
            "verified reconstruction requires journal recovery finalization"
        ) from recovery_error
    result["reconstructed"] = True
    return result


def _reconstruct() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    with _exclusive_mutation(root):
        return _reconstruct_under_lock(root=root, destination=destination)


def _verify() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    journal, _, _, _, _ = _reconstruction_paths(root=root, destination=destination)
    construction_journal, _ = _construction_paths(root=root)
    if (
        _path_entry_exists(journal)
        or _path_entry_exists(journal.with_suffix(".json.tmp"))
        or _path_entry_exists(construction_journal)
        or _path_entry_exists(construction_journal.with_suffix(".json.tmp"))
        or _path_entry_exists(_DEFAULT_RECEIPT_PATH.with_suffix(".json.tmp"))
    ):
        raise ChineseSyntheticCorpusValidationError(
            "mutation journal requires recovery before verification"
        )
    manifest = verify_chinese_synthetic_corpus_v1(
        root=root,
        destination=destination,
    )
    load_chinese_synthetic_public_receipt_v1(manifest=manifest)
    return {
        "case_count": manifest["case_count"],
        "dataset_id": manifest["dataset_id"],
        "document_group_count": manifest["document_group_count"],
        "manifest_sha256": manifest["manifest_sha256"],
        "verified": True,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Construct or verify the controlled synthetic Chinese OCR corpus."
    )
    parser.add_argument("action", choices=("construct", "reconstruct", "recover", "verify"))
    return parser


def main() -> int:
    args = _parser().parse_args()
    if args.action == "construct":
        result = _construct()
    elif args.action == "reconstruct":
        result = _reconstruct()
    elif args.action == "recover":
        result = _recover_reconstruction()
    else:
        result = _verify()
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

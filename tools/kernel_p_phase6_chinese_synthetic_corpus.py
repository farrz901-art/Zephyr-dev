from __future__ import annotations

import argparse
import ctypes
import importlib
import json
import os
import shutil
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from ctypes import wintypes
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


class _MsvcrtLockModule(Protocol):
    LK_NBLCK: int
    LK_UNLCK: int

    def locking(self, fd: int, mode: int, nbytes: int) -> None: ...


class _FcntlLockModule(Protocol):
    LOCK_EX: int
    LOCK_NB: int
    LOCK_UN: int

    def flock(self, fd: int, operation: int) -> None: ...


def _sync_regular_file(path: Path) -> None:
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
        _sync_regular_file(candidate)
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
        handle = lock_path.open("a+b")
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
    resolved_parent = path.parent.resolve(strict=True)
    if resolved_parent != _DEFAULT_RECEIPT_PATH.parent.resolve(strict=True):
        raise ChineseSyntheticCorpusValidationError("public receipt destination is not authorized")
    raw = json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    temporary = path.with_suffix(".json.tmp")
    with temporary.open("wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    _replace_path(temporary, path)


def _remove_path(path: Path) -> None:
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
    temporary = path.with_suffix(".json.tmp")
    with temporary.open("wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    _replace_path(temporary, path)


def _load_reconstruction_phase(path: Path) -> str:
    try:
        value = json.loads(path.read_bytes())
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
    _remove_path(journal.with_suffix(".json.tmp"))
    journal.unlink()


def _finalize_reconstruction(*, root: Path, destination: Path) -> None:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    _validate_current_pair(root=root, destination=destination)
    _remove_path(corpus_backup)
    _remove_path(receipt_backup)
    _remove_path(failed_corpus)
    _remove_path(failed_receipt)
    _remove_path(journal.with_suffix(".json.tmp"))
    journal.unlink()


def _recover_reconstruction_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    journal, _, _, _, _ = _reconstruction_paths(root=root, destination=destination)
    if not journal.is_file():
        raise ChineseSyntheticCorpusValidationError("no reconstruction journal requires recovery")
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
        return _recover_reconstruction_under_lock(root=root, destination=destination)


def _construct_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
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
    try:
        public_receipt = build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=first,
            second=second,
        )
        manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
        _sync_tree(first)
        destination.parent.mkdir(parents=True, exist_ok=True)
        _replace_path(first, destination)
        verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
        validate_chinese_synthetic_public_receipt_v1(public_receipt, manifest=manifest)
        _write_public_receipt(_DEFAULT_RECEIPT_PATH, public_receipt)
        _validate_current_pair(root=root, destination=destination)
    finally:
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


def _construct() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    with _exclusive_mutation(root):
        return _construct_under_lock(root=root, destination=destination)


def _reconstruct_under_lock(*, root: Path, destination: Path) -> dict[str, object]:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    if (
        not destination.is_dir()
        or not _DEFAULT_RECEIPT_PATH.is_file()
        or journal.exists()
        or corpus_backup.exists()
        or receipt_backup.exists()
        or failed_corpus.exists()
        or failed_receipt.exists()
    ):
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus reconstruction requires a clean recoverable transaction boundary"
        )
    _validate_current_pair(root=root, destination=destination)
    _write_reconstruction_journal(journal, phase="prepared")
    try:
        _replace_path(destination, corpus_backup)
        _write_reconstruction_journal(journal, phase="corpus_backed_up")
        _replace_path(_DEFAULT_RECEIPT_PATH, receipt_backup)
        _write_reconstruction_journal(journal, phase="receipt_backed_up")
        result = _construct_under_lock(root=root, destination=destination)
        _validate_current_pair(root=root, destination=destination)
        _write_reconstruction_journal(journal, phase="replacement_verified")
    except Exception:
        try:
            _rollback_reconstruction(root=root, destination=destination)
        except Exception as recovery_error:
            raise ChineseSyntheticCorpusValidationError(
                "reconstruction recovery is incomplete; journal and evidence were retained"
            ) from recovery_error
        raise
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
    if journal.exists():
        raise ChineseSyntheticCorpusValidationError(
            "reconstruction journal requires recovery before verification"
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

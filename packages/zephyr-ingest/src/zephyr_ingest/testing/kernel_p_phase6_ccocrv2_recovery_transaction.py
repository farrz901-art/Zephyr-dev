from __future__ import annotations

import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from importlib import import_module
from pathlib import Path
from typing import BinaryIO, Final, Protocol, cast

CCOCRV2_RECOVERY_TRANSACTION_SCHEMA: Final[str] = "kernel_p_phase6_ccocrv2_recovery_transaction_v2"


class Ccocrv2RecoveryTransactionError(RuntimeError):
    """Raised when exclusive transaction ownership cannot be established."""


class _FcntlLike(Protocol):
    LOCK_EX: int
    LOCK_NB: int
    LOCK_UN: int

    def flock(self, descriptor: int, operation: int) -> None: ...


class Ccocrv2RecoveryTopology(StrEnum):
    STAGING_READY = "staging_ready"
    CORPUS_PROMOTED = "corpus_promoted"
    PROMOTION_COMPLETE = "promotion_complete"
    RETRY_READY = "retry_ready"


class Ccocrv2TransactionState(StrEnum):
    PREPARED = "prepared"
    CORPUS_PROMOTION_PENDING = "corpus_promotion_pending"
    CORPUS_PROMOTED = "corpus_promoted"
    EVIDENCE_PROMOTION_PENDING = "evidence_promotion_pending"
    EVIDENCE_PROMOTED = "evidence_promoted"
    COMMIT_VERIFICATION_PENDING = "commit_verification_pending"
    COMPLETE = "complete"
    ROLLBACK_PENDING = "rollback_pending"
    CORPUS_RESTORE_PENDING = "corpus_restore_pending"
    CORPUS_RESTORED = "corpus_restored"
    EVIDENCE_CLEANUP_PENDING = "evidence_cleanup_pending"
    RETRY_READY = "retry_ready"


@dataclass(frozen=True, slots=True)
class Ccocrv2RecoveryJournalV2:
    transaction_id: str
    sequence: int
    state: Ccocrv2TransactionState


_ALLOWED_TRANSITIONS: Final[dict[Ccocrv2TransactionState, frozenset[Ccocrv2TransactionState]]] = {
    Ccocrv2TransactionState.PREPARED: frozenset(
        {
            Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        }
    ),
    Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING: frozenset(
        {
            Ccocrv2TransactionState.CORPUS_PROMOTED,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        }
    ),
    Ccocrv2TransactionState.CORPUS_PROMOTED: frozenset(
        {
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        }
    ),
    Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING: frozenset(
        {
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        }
    ),
    Ccocrv2TransactionState.EVIDENCE_PROMOTED: frozenset(
        {Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING}
    ),
    Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING: frozenset(
        {Ccocrv2TransactionState.COMPLETE}
    ),
    Ccocrv2TransactionState.COMPLETE: frozenset(),
    Ccocrv2TransactionState.ROLLBACK_PENDING: frozenset(
        {Ccocrv2TransactionState.CORPUS_RESTORE_PENDING}
    ),
    Ccocrv2TransactionState.CORPUS_RESTORE_PENDING: frozenset(
        {Ccocrv2TransactionState.CORPUS_RESTORED}
    ),
    Ccocrv2TransactionState.CORPUS_RESTORED: frozenset(
        {Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING}
    ),
    Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING: frozenset(
        {Ccocrv2TransactionState.RETRY_READY}
    ),
    Ccocrv2TransactionState.RETRY_READY: frozenset(),
}

_ALLOWED_TOPOLOGIES: Final[dict[Ccocrv2TransactionState, frozenset[Ccocrv2RecoveryTopology]]] = {
    Ccocrv2TransactionState.PREPARED: frozenset({Ccocrv2RecoveryTopology.STAGING_READY}),
    Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING: frozenset(
        {
            Ccocrv2RecoveryTopology.STAGING_READY,
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
        }
    ),
    Ccocrv2TransactionState.CORPUS_PROMOTED: frozenset({Ccocrv2RecoveryTopology.CORPUS_PROMOTED}),
    Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING: frozenset(
        {
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
            Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
        }
    ),
    Ccocrv2TransactionState.EVIDENCE_PROMOTED: frozenset(
        {Ccocrv2RecoveryTopology.PROMOTION_COMPLETE}
    ),
    Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING: frozenset(
        {Ccocrv2RecoveryTopology.PROMOTION_COMPLETE}
    ),
    Ccocrv2TransactionState.COMPLETE: frozenset({Ccocrv2RecoveryTopology.PROMOTION_COMPLETE}),
    Ccocrv2TransactionState.ROLLBACK_PENDING: frozenset(
        {
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
            Ccocrv2RecoveryTopology.STAGING_READY,
        }
    ),
    Ccocrv2TransactionState.CORPUS_RESTORE_PENDING: frozenset(
        {
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
            Ccocrv2RecoveryTopology.STAGING_READY,
        }
    ),
    Ccocrv2TransactionState.CORPUS_RESTORED: frozenset(
        {
            Ccocrv2RecoveryTopology.STAGING_READY,
            Ccocrv2RecoveryTopology.RETRY_READY,
        }
    ),
    Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING: frozenset(
        {
            Ccocrv2RecoveryTopology.STAGING_READY,
            Ccocrv2RecoveryTopology.RETRY_READY,
        }
    ),
    Ccocrv2TransactionState.RETRY_READY: frozenset({Ccocrv2RecoveryTopology.RETRY_READY}),
}


def is_ccocrv2_transaction_transition_allowed_v2(
    previous: Ccocrv2TransactionState,
    current: Ccocrv2TransactionState,
) -> bool:
    return current in _ALLOWED_TRANSITIONS[previous]


def is_ccocrv2_state_topology_compatible_v2(
    state: Ccocrv2TransactionState,
    topology: Ccocrv2RecoveryTopology,
) -> bool:
    return topology in _ALLOWED_TOPOLOGIES[state]


def classify_ccocrv2_recovery_topology_v2(
    *,
    corpus: bool,
    evidence: bool,
    staging_corpus: bool,
    staging_evidence: bool,
) -> Ccocrv2RecoveryTopology | None:
    flags = (corpus, evidence, staging_corpus, staging_evidence)
    mapping = {
        (False, False, True, True): Ccocrv2RecoveryTopology.STAGING_READY,
        (True, False, False, True): Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
        (True, True, False, False): Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
        (False, False, True, False): Ccocrv2RecoveryTopology.RETRY_READY,
    }
    return mapping.get(flags)


def _acquire_platform_lock(stream: BinaryIO) -> None:
    stream.seek(0)
    if os.name == "nt":
        import msvcrt

        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            raise Ccocrv2RecoveryTransactionError(
                "CC-OCR-V2 acquisition transaction is already active"
            ) from exc
        return

    fcntl = cast("_FcntlLike", import_module("fcntl"))

    try:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        raise Ccocrv2RecoveryTransactionError(
            "CC-OCR-V2 acquisition transaction is already active"
        ) from exc


def _release_platform_lock(stream: BinaryIO) -> None:
    stream.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        return

    fcntl = cast("_FcntlLike", import_module("fcntl"))

    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


@contextmanager
def exclusive_ccocrv2_recovery_transaction_v2(root: Path) -> Iterator[None]:
    """Hold the process-scoped writer lock without stale-file ownership semantics."""
    lock_path = root / ".acquisition-transaction.lock"
    root.mkdir(parents=True, exist_ok=True)
    try:
        stream = cast("BinaryIO", lock_path.open("a+b"))
    except OSError as exc:
        raise Ccocrv2RecoveryTransactionError(
            "CC-OCR-V2 acquisition transaction lock cannot be opened"
        ) from exc
    try:
        info = os.fstat(stream.fileno())
        path_info = lock_path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or (info.st_dev, info.st_ino) != (path_info.st_dev, path_info.st_ino)
            or lock_path.is_symlink()
            or lock_path.is_junction()
        ):
            raise Ccocrv2RecoveryTransactionError(
                "CC-OCR-V2 acquisition transaction lock is not trusted"
            )
        if info.st_size == 0:
            stream.write(b"0")
            stream.flush()
            os.fsync(stream.fileno())
        _acquire_platform_lock(stream)
        try:
            locked_info = os.fstat(stream.fileno())
            locked_path_info = lock_path.lstat()
            if (locked_info.st_dev, locked_info.st_ino) != (
                locked_path_info.st_dev,
                locked_path_info.st_ino,
            ):
                raise Ccocrv2RecoveryTransactionError(
                    "CC-OCR-V2 acquisition transaction lock changed while acquired"
                )
            yield
            final_info = os.fstat(stream.fileno())
            final_path_info = lock_path.lstat()
            if (final_info.st_dev, final_info.st_ino) != (
                final_path_info.st_dev,
                final_path_info.st_ino,
            ):
                raise Ccocrv2RecoveryTransactionError(
                    "CC-OCR-V2 acquisition transaction lock changed while held"
                )
        finally:
            _release_platform_lock(stream)
    finally:
        stream.close()

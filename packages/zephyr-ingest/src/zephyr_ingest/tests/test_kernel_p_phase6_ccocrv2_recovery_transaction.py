from __future__ import annotations

import subprocess
import sys
from itertools import product
from pathlib import Path

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_recovery_transaction import (
    Ccocrv2RecoveryTopology,
    Ccocrv2RecoveryTransactionError,
    Ccocrv2TransactionState,
    classify_ccocrv2_recovery_topology_v2,
    exclusive_ccocrv2_recovery_transaction_v2,
    is_ccocrv2_state_topology_compatible_v2,
    is_ccocrv2_transaction_transition_allowed_v2,
)


def test_topology_classifier_has_exactly_four_stable_states() -> None:
    classified = {
        flags: classify_ccocrv2_recovery_topology_v2(
            corpus=flags[0],
            evidence=flags[1],
            staging_corpus=flags[2],
            staging_evidence=flags[3],
        )
        for flags in product((False, True), repeat=4)
    }

    assert {flags for flags, value in classified.items() if value is not None} == {
        (False, False, True, True),
        (True, False, False, True),
        (True, True, False, False),
        (False, False, True, False),
    }
    assert {value for value in classified.values() if value is not None} == set(
        Ccocrv2RecoveryTopology
    )


def test_transaction_transition_and_topology_contract_is_fail_closed() -> None:
    assert is_ccocrv2_transaction_transition_allowed_v2(
        Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
        Ccocrv2TransactionState.ROLLBACK_PENDING,
    )
    assert not is_ccocrv2_transaction_transition_allowed_v2(
        Ccocrv2TransactionState.PREPARED,
        Ccocrv2TransactionState.COMPLETE,
    )
    assert is_ccocrv2_state_topology_compatible_v2(
        Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
        Ccocrv2RecoveryTopology.STAGING_READY,
    )
    assert not is_ccocrv2_state_topology_compatible_v2(
        Ccocrv2TransactionState.COMPLETE,
        Ccocrv2RecoveryTopology.RETRY_READY,
    )


def test_transaction_transition_graph_is_exact() -> None:
    expected = {
        (Ccocrv2TransactionState.PREPARED, Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING),
        (Ccocrv2TransactionState.PREPARED, Ccocrv2TransactionState.ROLLBACK_PENDING),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
            Ccocrv2TransactionState.CORPUS_PROMOTED,
        ),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        ),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTED,
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
        ),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTED,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
            Ccocrv2TransactionState.ROLLBACK_PENDING,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
            Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING,
        ),
        (
            Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING,
            Ccocrv2TransactionState.COMPLETE,
        ),
        (
            Ccocrv2TransactionState.ROLLBACK_PENDING,
            Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
        ),
        (
            Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
            Ccocrv2TransactionState.CORPUS_RESTORED,
        ),
        (
            Ccocrv2TransactionState.CORPUS_RESTORED,
            Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING,
            Ccocrv2TransactionState.RETRY_READY,
        ),
    }
    observed = {
        (previous, current)
        for previous in Ccocrv2TransactionState
        for current in Ccocrv2TransactionState
        if is_ccocrv2_transaction_transition_allowed_v2(previous, current)
    }

    assert observed == expected


def test_transaction_state_topology_matrix_is_exact() -> None:
    expected = {
        (Ccocrv2TransactionState.PREPARED, Ccocrv2RecoveryTopology.STAGING_READY),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
            Ccocrv2RecoveryTopology.STAGING_READY,
        ),
        (
            Ccocrv2TransactionState.CORPUS_PROMOTION_PENDING,
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
        ),
        (Ccocrv2TransactionState.CORPUS_PROMOTED, Ccocrv2RecoveryTopology.CORPUS_PROMOTED),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTION_PENDING,
            Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_PROMOTED,
            Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
        ),
        (
            Ccocrv2TransactionState.COMMIT_VERIFICATION_PENDING,
            Ccocrv2RecoveryTopology.PROMOTION_COMPLETE,
        ),
        (Ccocrv2TransactionState.COMPLETE, Ccocrv2RecoveryTopology.PROMOTION_COMPLETE),
        (Ccocrv2TransactionState.ROLLBACK_PENDING, Ccocrv2RecoveryTopology.CORPUS_PROMOTED),
        (Ccocrv2TransactionState.ROLLBACK_PENDING, Ccocrv2RecoveryTopology.STAGING_READY),
        (
            Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
            Ccocrv2RecoveryTopology.CORPUS_PROMOTED,
        ),
        (
            Ccocrv2TransactionState.CORPUS_RESTORE_PENDING,
            Ccocrv2RecoveryTopology.STAGING_READY,
        ),
        (Ccocrv2TransactionState.CORPUS_RESTORED, Ccocrv2RecoveryTopology.STAGING_READY),
        (Ccocrv2TransactionState.CORPUS_RESTORED, Ccocrv2RecoveryTopology.RETRY_READY),
        (
            Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING,
            Ccocrv2RecoveryTopology.STAGING_READY,
        ),
        (
            Ccocrv2TransactionState.EVIDENCE_CLEANUP_PENDING,
            Ccocrv2RecoveryTopology.RETRY_READY,
        ),
        (Ccocrv2TransactionState.RETRY_READY, Ccocrv2RecoveryTopology.RETRY_READY),
    }
    observed = {
        (state, topology)
        for state in Ccocrv2TransactionState
        for topology in Ccocrv2RecoveryTopology
        if is_ccocrv2_state_topology_compatible_v2(state, topology)
    }

    assert observed == expected


def test_transaction_lock_rejects_a_second_writer_and_releases(tmp_path: Path) -> None:
    with exclusive_ccocrv2_recovery_transaction_v2(tmp_path):
        with pytest.raises(
            Ccocrv2RecoveryTransactionError,
            match="already active",
        ):
            with exclusive_ccocrv2_recovery_transaction_v2(tmp_path):
                raise AssertionError("second writer must not enter")

    with exclusive_ccocrv2_recovery_transaction_v2(tmp_path):
        pass


def test_transaction_lock_rejects_a_second_process_and_releases(tmp_path: Path) -> None:
    child = """
import sys
from pathlib import Path
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_recovery_transaction import (
    exclusive_ccocrv2_recovery_transaction_v2,
)

try:
    with exclusive_ccocrv2_recovery_transaction_v2(Path(sys.argv[1])):
        print("acquired")
except Exception as exc:
    print(f"{type(exc).__name__}:{exc}")
    raise SystemExit(23)
"""

    with exclusive_ccocrv2_recovery_transaction_v2(tmp_path):
        blocked = subprocess.run(
            [sys.executable, "-c", child, str(tmp_path)],
            check=False,
            capture_output=True,
            text=True,
        )
    released = subprocess.run(
        [sys.executable, "-c", child, str(tmp_path)],
        check=False,
        capture_output=True,
        text=True,
    )

    assert blocked.returncode == 23
    assert "already active" in blocked.stdout
    assert released.returncode == 0
    assert released.stdout.strip() == "acquired"

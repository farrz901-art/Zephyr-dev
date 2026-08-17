from __future__ import annotations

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

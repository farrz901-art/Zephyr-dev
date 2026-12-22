from __future__ import annotations

from collections.abc import Mapping

from zephyr_core.contracts.v2.public_element_contracts import (
    validate_public_chunk_v1,
    validate_public_element_v1,
)


def public_element_has_machine_evidence_leak_v1(payload: Mapping[str, object]) -> bool:
    try:
        validate_public_element_v1(payload)
    except (TypeError, ValueError) as exc:
        return "machine evidence" in str(exc).lower() or "top-level keys" in str(exc).lower()
    return False


def public_chunk_has_machine_evidence_leak_v1(payload: Mapping[str, object]) -> bool:
    try:
        validate_public_chunk_v1(payload)
    except (TypeError, ValueError) as exc:
        return "machine evidence" in str(exc).lower() or "top-level keys" in str(exc).lower()
    return False


def verify_public_element_boundary_v1(payload: Mapping[str, object]) -> bool:
    validate_public_element_v1(payload)
    return True


def verify_public_chunk_boundary_v1(payload: Mapping[str, object]) -> bool:
    validate_public_chunk_v1(payload)
    return True

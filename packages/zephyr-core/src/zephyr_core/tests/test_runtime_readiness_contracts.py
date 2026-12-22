from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    ModuleRuntimeReadinessV1,
    RuntimeReadinessSummaryV1,
    validate_module_runtime_readiness_v1,
    validate_runtime_readiness_summary_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _module_payload() -> ModuleRuntimeReadinessV1:
    return {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "module_id": "chunker",
        "module_family": "chunk",
        "selected": True,
        "inserted_by_planner": False,
        "required": True,
        "contract_known": True,
        "currently_implemented": True,
        "runtime_ready": True,
        "side_effect_free": True,
        "requires_model": False,
        "requires_network": False,
        "requires_external_service": False,
        "requires_credentials": False,
        "deterministic": True,
        "readiness_source": "module_runtime_registry",
        "missing_reason": None,
    }


def _summary_payload() -> RuntimeReadinessSummaryV1:
    return {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "required_modules": ["chunker"],
        "runtime_ready_modules": ["chunker"],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [_module_payload()],
        "warnings": [],
        "errors": [],
    }


def test_module_runtime_readiness_round_trips() -> None:
    payload = _module_payload()
    restored = validate_module_runtime_readiness_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_runtime_readiness_summary_round_trips() -> None:
    payload = _summary_payload()
    restored = validate_runtime_readiness_summary_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_schema_version_is_fixed() -> None:
    assert RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION == 1


def test_ok_requires_reachable_and_runtime_ready() -> None:
    payload = {
        **_summary_payload(),
        "ok": True,
        "runtime_ready": False,
    }
    with pytest.raises(ValueError, match="ok=true requires"):
        validate_runtime_readiness_summary_v1(payload)


def test_deterministic_sorted_unique_lists_are_enforced() -> None:
    payload = {
        **_summary_payload(),
        "required_modules": ["chunker", "chunker"],
    }
    with pytest.raises(ValueError, match="sorted unique"):
        validate_runtime_readiness_summary_v1(payload)

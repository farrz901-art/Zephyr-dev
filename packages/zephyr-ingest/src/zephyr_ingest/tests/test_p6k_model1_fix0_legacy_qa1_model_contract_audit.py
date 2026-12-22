from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest
from tools import p6k_qa1_repository_architecture_debt_audit as qa1_audit

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

MODEL_PROVIDER_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_contracts.py"
)


def _model_provider_contract_text() -> str:
    return Path(MODEL_PROVIDER_CONTRACT_PATH).read_text(encoding="utf-8")


def _is_model_provider_contract_safe_runtime_marker(
    *,
    rel_path: str,
    marker: str,
    text: str,
) -> bool:
    helper = cast(
        "Callable[..., bool]",
        getattr(qa1_audit, "_is_model_provider_contract_safe_runtime_marker"),
    )
    return helper(rel_path=rel_path, marker=marker, text=text)


def test_model1_fix0_qa1_audit_has_no_remaining_p1_findings() -> None:
    report = qa1_audit.build_report()

    assert report["summary"]["findings_by_priority"]["P0"] == 0
    assert report["summary"]["findings_by_priority"]["P1"] == 0


def test_model1_fix0_core_contract_runtime_marker_finding_is_absent() -> None:
    report = qa1_audit.build_report()
    finding_ids = {item["id"] for item in report["findings"]}

    assert "QA1-P1-core-contract-runtime-markers" not in finding_ids


@pytest.mark.parametrize("marker", ["docker", "paddle", "torch"])
def test_model1_contract_safe_runtime_profile_vocabulary_is_allowed(marker: str) -> None:
    assert _is_model_provider_contract_safe_runtime_marker(
        rel_path=MODEL_PROVIDER_CONTRACT_PATH,
        marker=marker,
        text=_model_provider_contract_text(),
    )


@pytest.mark.parametrize(
    ("marker", "runtime_text"),
    [
        ("torch", "import torch\n"),
        ("torch", "torch.zeros([1])\n"),
        ("paddle", "import paddle\n"),
        ("paddle", "paddle.nn.Layer\n"),
        ("docker", "import docker\n"),
        ("docker", "docker.from_env()\n"),
    ],
)
def test_model1_contract_safe_helper_rejects_synthetic_runtime_markers(
    marker: str,
    runtime_text: str,
) -> None:
    assert not _is_model_provider_contract_safe_runtime_marker(
        rel_path=MODEL_PROVIDER_CONTRACT_PATH,
        marker=marker,
        text=runtime_text,
    )


def test_model1_contract_safe_helper_rejects_accepted_runtime_material_fields() -> None:
    synthetic_text = "class UnsafeModelRef(TypedDict):\n    endpoint_url: str\n    docker: str\n"

    assert not _is_model_provider_contract_safe_runtime_marker(
        rel_path=MODEL_PROVIDER_CONTRACT_PATH,
        marker="docker",
        text=synthetic_text,
    )


def test_model1_contract_safe_helper_is_path_specific() -> None:
    assert not _is_model_provider_contract_safe_runtime_marker(
        rel_path="packages/zephyr-core/src/zephyr_core/contracts/v2/other_contracts.py",
        marker="docker",
        text=_model_provider_contract_text(),
    )

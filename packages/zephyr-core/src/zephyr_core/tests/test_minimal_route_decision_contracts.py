from __future__ import annotations

import copy
from pathlib import Path
from typing import cast

import pytest

import zephyr_core.contracts.v2.route_decision as route_decision_module
from zephyr_core.contracts.v2 import (
    MINIMAL_ROUTE_DECISION_KIND,
    MINIMAL_ROUTE_DECISION_SCHEMA_VERSION,
    canonical_minimal_route_decision_json_v1,
    compute_minimal_route_decision_sha256_v1,
    validate_minimal_route_decision_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _decision(
    *,
    status: str = "selected",
    selected_flow_kind: str | None = "it",
    candidate_flow_kinds: list[str] | None = None,
    route_runtime_available: bool = True,
) -> dict[str, object]:
    return {
        "schema_version": MINIMAL_ROUTE_DECISION_SCHEMA_VERSION,
        "decision_kind": MINIMAL_ROUTE_DECISION_KIND,
        "route_decision_id": "route_decision_v1_demo",
        "run_id": "run-p1-g04",
        "task_id": "task-p1-g04",
        "workflow_id": "workflow-p1",
        "workflow_run_id": "workflow-run-p1",
        "decision_status": status,
        "selected_flow_kind": selected_flow_kind,
        "candidate_flow_kinds": candidate_flow_kinds or ["it", "uns"],
        "decision_reason": "local source contract selected bounded local flow",
        "route_policy": "local_source_contract_v1",
        "route_runtime_available": route_runtime_available,
        "source_ref": "source.local_json.customer",
        "source_identity_ref": "source_identity.customer",
        "source_identity_sha256": "1" * 64,
        "artifact_manifest_ref": "artifact_manifest.json",
        "input_refs": ["source_identity.customer"],
        "evidence_refs": ["artifact_manifest.json"],
        "created_at_utc": "2026-06-25T00:00:00Z",
        "route_decision_sha256": None,
        "metadata": {"profile": "minimal"},
    }


def test_selected_route_decision_validates() -> None:
    decision = validate_minimal_route_decision_v1(_decision())

    assert decision["decision_status"] == "selected"
    assert decision["selected_flow_kind"] == "it"
    assert decision["route_runtime_available"] is True


def test_unavailable_route_decision_validates() -> None:
    decision = validate_minimal_route_decision_v1(
        _decision(
            status="unavailable",
            selected_flow_kind=None,
            route_runtime_available=False,
        )
    )

    assert decision["decision_status"] == "unavailable"
    assert decision["selected_flow_kind"] is None


def test_skipped_route_decision_validates() -> None:
    decision = validate_minimal_route_decision_v1(
        _decision(
            status="skipped",
            selected_flow_kind=None,
            route_runtime_available=False,
        )
    )

    assert decision["decision_status"] == "skipped"
    assert decision["route_runtime_available"] is False


def test_selected_requires_selected_flow_kind() -> None:
    invalid = _decision(selected_flow_kind=None)

    with pytest.raises(ValueError, match="selected_flow_kind"):
        validate_minimal_route_decision_v1(invalid)


def test_selected_flow_kind_must_be_candidate() -> None:
    invalid = _decision(candidate_flow_kinds=["uns"])

    with pytest.raises(ValueError, match="candidate_flow_kinds"):
        validate_minimal_route_decision_v1(invalid)


def test_unavailable_or_skipped_rejects_selected_flow_kind() -> None:
    unavailable = _decision(status="unavailable", route_runtime_available=False)

    with pytest.raises(ValueError, match="null flow kind"):
        validate_minimal_route_decision_v1(unavailable)


def test_candidate_flow_kinds_must_be_sorted_unique() -> None:
    unsorted = _decision(candidate_flow_kinds=["uns", "it"])
    duplicate = _decision(candidate_flow_kinds=["it", "it"])

    with pytest.raises(ValueError, match="sorted unique"):
        validate_minimal_route_decision_v1(unsorted)
    with pytest.raises(ValueError, match="sorted unique"):
        validate_minimal_route_decision_v1(duplicate)


def test_route_runtime_available_consistent_with_status() -> None:
    selected_unavailable = _decision(route_runtime_available=False)
    skipped_available = _decision(
        status="skipped",
        selected_flow_kind=None,
        route_runtime_available=True,
    )

    with pytest.raises(ValueError, match="route availability"):
        validate_minimal_route_decision_v1(selected_unavailable)
    with pytest.raises(ValueError, match="unavailable route"):
        validate_minimal_route_decision_v1(skipped_available)


def test_canonical_hash_is_deterministic() -> None:
    decision_a = validate_minimal_route_decision_v1(_decision())
    decision_b = validate_minimal_route_decision_v1(_decision())
    before = copy.deepcopy(decision_a)

    digest_a = compute_minimal_route_decision_sha256_v1(decision_a)
    digest_b = compute_minimal_route_decision_sha256_v1(decision_b)
    decision_a["route_decision_sha256"] = digest_a
    decision_b["route_decision_sha256"] = digest_b

    assert digest_a == digest_b
    assert before["route_decision_sha256"] is None
    assert canonical_minimal_route_decision_json_v1(cast("dict[str, object]", decision_a)).endswith(
        "\n"
    )
    assert validate_minimal_route_decision_v1(decision_a)["route_decision_sha256"] == digest_a


def test_secret_like_metadata_input_refs_evidence_refs_rejected() -> None:
    metadata_secret = _decision()
    metadata_secret["metadata"] = {"api_key": "not allowed"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_minimal_route_decision_v1(metadata_secret)

    input_secret = _decision()
    input_secret["input_refs"] = ["token=not-allowed"]
    with pytest.raises(ValueError, match="secret"):
        validate_minimal_route_decision_v1(input_secret)

    evidence_secret = _decision()
    evidence_secret["evidence_refs"] = ["authorization: bearer value"]
    with pytest.raises(ValueError, match="secret"):
        validate_minimal_route_decision_v1(evidence_secret)


def test_absolute_local_path_refs_rejected() -> None:
    source_path = _decision()
    source_path["source_ref"] = "C:/tmp/source.json"
    with pytest.raises(ValueError, match="absolute local path"):
        validate_minimal_route_decision_v1(source_path)

    input_path = _decision()
    input_path["input_refs"] = ["/tmp/input.json"]
    with pytest.raises(ValueError, match="local paths"):
        validate_minimal_route_decision_v1(input_path)

    evidence_path = _decision()
    evidence_path["evidence_refs"] = ["file:///tmp/evidence.json"]
    with pytest.raises(ValueError, match="local paths"):
        validate_minimal_route_decision_v1(evidence_path)


def test_core_file_does_not_contain_runtime_path_markers() -> None:
    assert route_decision_module.__file__ is not None
    source_path = Path(route_decision_module.__file__)
    source = source_path.read_text(encoding="utf-8")
    forbidden_markers = (
        "Path(",
        "from pathlib import Path",
        "import pathlib",
        "open(",
        "read_text",
        "write_text",
        "replace(",
        "subprocess",
        "os.environ",
    )

    assert not any(marker in source for marker in forbidden_markers)

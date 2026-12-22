from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_cord_numeric_classifier as classifier_module
from zephyr_ingest.testing.kernel_p_phase6_cord_numeric_classifier import (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH,
    P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID,
    P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH,
    P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256,
    CordNumericClassifierValidationError,
    classify_canonical_ground_truth_v1,
    load_cord_numeric_classifier_evidence_v1,
    load_cord_numeric_classifier_policy_v1,
    run_cord_numeric_classifier_v1,
    validate_cord_numeric_classifier_evidence_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    acquire_cord_adapter_runtime_read_lease_v1,
    load_cord_adapter_runtime_profile_v1,
)

_REPOSITORY_ROOT = Path(__file__).resolve().parents[5]
_WORKER_PATH = _REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_cord_numeric_classifier_worker.py"
_ADAPTER_WORKER_PATH = _REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_cord_v2_parquet_worker.py"
_SLICE_AUTHORITY_PATH = (
    _REPOSITORY_ROOT / "benchmarks" / "registry" / "kernel_p_phase6_ocr_slice_authority.json"
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    payload["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def _worker_environment(work_root: Path, *, runtime_python: Path) -> dict[str, str]:
    environment = {
        "HF_HUB_OFFLINE": "1",
        "PATH": str(runtime_python.parent),
        "PYTHONHASHSEED": "0",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
        "PYTHONUTF8": "1",
        "TEMP": str(work_root),
        "TMP": str(work_root),
        "TRANSFORMERS_OFFLINE": "1",
        "ZEPHYR_NETWORK_POLICY": "python_audit_and_fixed_local_volume_only_v2",
    }
    for name in ("COMSPEC", "PATHEXT", "SYSTEMDRIVE", "SYSTEMROOT", "WINDIR"):
        value = os.environ.get(name)
        if value is not None:
            environment[name] = value
    return environment


def test_numeric_classifier_policy_is_closed_reference_side_only() -> None:
    policy = load_cord_numeric_classifier_policy_v1()
    payload = json.loads(P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH.read_bytes())

    assert policy.minimum_alphanumeric_characters == 32
    assert policy.minimum_numeric_characters == 24
    assert policy.minimum_numeric_tokens == 12
    assert policy.minimum_tokens == 12
    assert policy.minimum_numeric_token_ratio_basis_points == 3_000
    assert policy.minimum_numeric_character_ratio_basis_points == 2_000
    assert payload["gate_id"] == P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID
    assert payload["evidence_kind"] == "ground_truth_numeric_statistics"
    assert payload["holdout_policy"] == {
        "access_allowed": False,
        "authorized_roles": ["calibration", "candidate"],
        "source_split": "test",
        "status": "not_authorized",
    }
    assert payload["selection_policy"]["ground_truth_content_used_for_ranking"] is False
    assert payload["forbidden_evidence_kinds"] == [
        "provider_error",
        "provider_numeric_output",
        "provider_output",
    ]


def test_numeric_classifier_requires_every_density_predicate() -> None:
    positive = classify_canonical_ground_truth_v1(
        "ITEM 123 456 789 101 112 131 415 161 718 192 021 222"
    )
    too_few_numeric_tokens = classify_canonical_ground_truth_v1(
        "ITEM TOTAL SHOP 123 456 789 101 112 131 415 161 718 192 021"
    )
    too_low_numeric_ratio = classify_canonical_ground_truth_v1(
        " ".join(
            ["merchant"] * 30
            + [
                "123",
                "456",
                "789",
                "101",
                "112",
                "131",
                "415",
                "161",
                "718",
                "192",
                "021",
                "222",
            ]
        )
    )

    assert positive.classified_numeric_dense is True
    assert too_few_numeric_tokens.classified_numeric_dense is False
    assert too_low_numeric_ratio.classified_numeric_dense is False


@pytest.mark.parametrize(
    ("failed_predicate", "text"),
    [
        (
            "minimum_alphanumeric_characters",
            "abcdefg00 " + " ".join(["00"] * 11),
        ),
        (
            "minimum_numeric_character_ratio_basis_points",
            ("a" * 97) + "00 " + " ".join(["00"] * 11),
        ),
        (
            "minimum_numeric_characters",
            ("a" * 17) + "0 " + " ".join(["00"] * 11),
        ),
        (
            "minimum_numeric_token_ratio_basis_points",
            " ".join(["00"] * 12 + ["a"] * 29),
        ),
        (
            "minimum_numeric_tokens",
            " ".join(["0000"] + ["00"] * 10 + ["a"] * 9),
        ),
    ],
)
def test_numeric_classifier_policy_rejects_each_independent_predicate_from_real_text(
    failed_predicate: str,
    text: str,
) -> None:
    policy = load_cord_numeric_classifier_policy_v1()
    statistics = classify_canonical_ground_truth_v1(text)
    predicates = {
        "minimum_alphanumeric_characters": (
            statistics.alphanumeric_character_count >= policy.minimum_alphanumeric_characters
        ),
        "minimum_numeric_character_ratio_basis_points": (
            statistics.numeric_character_ratio_basis_points
            >= policy.minimum_numeric_character_ratio_basis_points
        ),
        "minimum_numeric_characters": (
            statistics.numeric_character_count >= policy.minimum_numeric_characters
        ),
        "minimum_numeric_token_ratio_basis_points": (
            statistics.numeric_token_ratio_basis_points
            >= policy.minimum_numeric_token_ratio_basis_points
        ),
        "minimum_numeric_tokens": (statistics.numeric_token_count >= policy.minimum_numeric_tokens),
        "minimum_tokens": statistics.token_count >= policy.minimum_tokens,
    }

    assert statistics.numeric_character_ratio_basis_points == (
        statistics.numeric_character_count * 10_000 // statistics.alphanumeric_character_count
    )
    assert statistics.numeric_token_ratio_basis_points == (
        statistics.numeric_token_count * 10_000 // statistics.token_count
    )
    assert {name for name, passed in predicates.items() if not passed} == {failed_predicate}
    assert statistics.classified_numeric_dense is False


def test_minimum_tokens_is_defensive_redundancy_under_frozen_policy() -> None:
    policy = load_cord_numeric_classifier_policy_v1()

    assert policy.minimum_numeric_tokens >= policy.minimum_tokens
    for token_count in range(policy.minimum_tokens):
        for numeric_token_count in range(token_count + 1):
            assert numeric_token_count < policy.minimum_numeric_tokens

    reachable = classify_canonical_ground_truth_v1(" ".join(["0"] * 11))
    assert reachable.numeric_token_count <= reachable.token_count
    assert reachable.token_count < policy.minimum_tokens
    assert reachable.numeric_token_count < policy.minimum_numeric_tokens


def test_numeric_classifier_normalizes_fullwidth_decimal_characters() -> None:
    statistics = classify_canonical_ground_truth_v1(
        "ITEM １２３ ４５６ ７８９ １０１ １１２ １３１ ４１５ １６１ ７１８ １９２ ０２１ ２２２"
    )

    assert statistics.numeric_token_count == 12
    assert statistics.numeric_character_count == 36
    assert statistics.classified_numeric_dense is True


def test_checked_in_numeric_evidence_binds_real_development_counts() -> None:
    evidence = load_cord_numeric_classifier_evidence_v1()
    roles = cast("list[dict[str, object]]", evidence["roles"])

    assert evidence["classification_case_count"] == 900
    assert evidence["classification_case_set_sha256"] == (
        "b68833a34cd4f547367141c6db82e0c507012d7c2d7fac410541981589dc1b04"
    )
    assert [
        (
            role["evaluation_role"],
            role["source_split"],
            role["total_count"],
            role["positive_count"],
            role["selected_case_count"],
        )
        for role in roles
    ] == [
        ("calibration", "train", 800, 298, 25),
        ("candidate", "validation", 100, 31, 25),
    ]
    assert evidence["ground_truth_persisted"] is False
    assert evidence["holdout_accessed"] is False
    assert evidence["provider_executed"] is False
    assert evidence["public_artifact_allowed"] is False


def test_checked_in_numeric_membership_contains_only_hashes_and_statistics() -> None:
    evidence = load_cord_numeric_classifier_evidence_v1()
    serialized = P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH.read_text(encoding="utf-8")
    roles = cast("list[dict[str, object]]", evidence["roles"])
    selected = [
        cast("dict[str, object]", item)
        for role in roles
        for item in cast("list[object]", role["selected_cases"])
    ]

    assert '"ground_truth_text"' not in serialized
    assert '"raw_ground_truth"' not in serialized
    assert "data/test-" not in serialized
    assert all(item["source_split"] in {"train", "validation"} for item in selected)
    assert all(item["slice_ids"] == ["numeric_dense", "receipt"] for item in selected)
    assert all(
        cast("dict[str, object]", item["numeric_statistics"])["classified_numeric_dense"] is True
        for item in selected
    )


def test_numeric_evidence_rejects_policy_false_positive_even_when_resealed() -> None:
    evidence = copy.deepcopy(load_cord_numeric_classifier_evidence_v1())
    roles = cast("list[dict[str, object]]", evidence["roles"])
    calibration = roles[0]
    selected = cast("list[dict[str, object]]", calibration["selected_cases"])
    statistics = cast("dict[str, object]", selected[0]["numeric_statistics"])
    statistics["numeric_token_count"] = 1
    statistics["numeric_token_ratio_basis_points"] = 10_000 // cast(
        "int", statistics["token_count"]
    )
    calibration["selected_case_set_sha256"] = hashlib.sha256(
        _canonical_json_bytes(selected)
    ).hexdigest()
    _reseal(evidence)

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="selected numeric case drifted",
    ):
        validate_cord_numeric_classifier_evidence_v1(evidence)


def test_numeric_evidence_rejects_unexpected_provider_field_even_when_resealed() -> None:
    evidence = copy.deepcopy(load_cord_numeric_classifier_evidence_v1())
    roles = cast("list[dict[str, object]]", evidence["roles"])
    selected = cast("list[dict[str, object]]", roles[0]["selected_cases"])
    selected[0]["provider_output"] = "forbidden"
    roles[0]["selected_case_set_sha256"] = hashlib.sha256(
        _canonical_json_bytes(selected)
    ).hexdigest()
    _reseal(evidence)

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="selected_cases\\[0\\] must be an exact object",
    ):
        validate_cord_numeric_classifier_evidence_v1(evidence)


def test_numeric_policy_byte_drift_is_rejected(tmp_path: Path) -> None:
    payload = json.loads(P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH.read_bytes())
    payload["thresholds"]["minimum_numeric_tokens"] = 11
    path = tmp_path / "policy.json"
    path.write_bytes(_canonical_json_bytes(payload))

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="policy drifted",
    ):
        load_cord_numeric_classifier_policy_v1(path)


def test_numeric_worker_and_main_slice_authority_preserve_boundaries() -> None:
    worker_sha256 = hashlib.sha256(_WORKER_PATH.read_bytes()).hexdigest()
    worker_source = _WORKER_PATH.read_text(encoding="utf-8")
    slice_authority = json.loads(_SLICE_AUTHORITY_PATH.read_bytes())
    numeric = next(
        item for item in slice_authority["slice_definitions"] if item["slice_id"] == "numeric_dense"
    )

    assert worker_sha256 == "9e6c89094dfd809135a635f48031810de353db38f0239ee46835457995a14ee0"
    assert "_kernel_p_phase6_cord_v2_parquet_worker.py" in worker_source
    assert 'actual_splits != {"train", "validation"}' not in worker_source
    assert '"holdout_authorization_sha256": None' not in worker_source
    assert numeric["coverage_status"] == "blocked_pending_authority_data"
    assert numeric["authorized_dataset_ids"] == []
    assert numeric["classifier_policy_id"] == "numeric_dense_v1_pending_data_gate"


def test_numeric_worker_sha_is_revalidated_after_execution_lease_acquisition(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    runtime_python = tmp_path / "runtime" / "Scripts" / "python.exe"
    runtime_python.parent.mkdir(parents=True)
    runtime_python.write_bytes(b"fake-runtime")
    work_root = tmp_path / "work"
    work_root.mkdir()
    lease_state = {"active": False}
    hash_calls = 0
    worker_invoked = False

    class _FakeRuntimeLease:
        def __enter__(self) -> _FakeRuntimeLease:
            lease_state["active"] = True
            return self

        def __exit__(self, *_args: object) -> None:
            lease_state["active"] = False

        def assert_unchanged(self) -> None:
            return None

    def fake_hash(_path: Path, *, maximum: int = 4_000_000) -> str:
        nonlocal hash_calls
        del maximum
        hash_calls += 1
        if hash_calls == 1:
            assert lease_state["active"] is False
            return P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256
        assert lease_state["active"] is True
        return "0" * 64

    def fake_adapter(**_kwargs: object) -> dict[str, object]:
        return {
            "candidate_set_sha256": "1" * 64,
            "file_observations": [],
        }

    def fake_lease(**_kwargs: object) -> _FakeRuntimeLease:
        return _FakeRuntimeLease()

    def fail_if_invoked(**_kwargs: object) -> bytes:
        nonlocal worker_invoked
        worker_invoked = True
        pytest.fail("drifted classifier worker must not execute")

    profile = SimpleNamespace(
        runtime_python_relative_path="runtime/Scripts/python.exe",
        runtime_bundle_file_count=1,
        runtime_bundle_sha256="2" * 64,
    )
    monkeypatch.setattr(classifier_module, "_sha256_file", fake_hash)
    monkeypatch.setattr(classifier_module, "run_cord_v2_parquet_adapter_v1", fake_adapter)
    monkeypatch.setattr(
        classifier_module,
        "load_cord_adapter_runtime_profile_v1",
        lambda: profile,
    )
    monkeypatch.setattr(
        classifier_module,
        "acquire_cord_adapter_runtime_read_lease_v1",
        fake_lease,
    )
    monkeypatch.setattr(classifier_module, "_invoke_classifier_worker", fail_if_invoked)

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="numeric classifier worker source drifted",
    ):
        run_cord_numeric_classifier_v1(
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=work_root,
        )

    assert hash_calls == 2
    assert lease_state["active"] is False
    assert worker_invoked is False


@pytest.mark.auth_local_real
@pytest.mark.parametrize("attack", ["holdout_split", "provider_field"])
def test_real_numeric_worker_rejects_forbidden_request_boundaries(
    attack: str,
    tmp_path: Path,
) -> None:
    corpus_root_raw = os.environ.get("ZEPHYR_P6_Q01_CORD_CORPUS_ROOT")
    runtime_root_raw = os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT")
    if corpus_root_raw is None or runtime_root_raw is None:
        pytest.skip("real CORD numeric classifier proof requires explicit external opt-in")
    corpus_root = Path(corpus_root_raw).resolve(strict=True)
    runtime_root = Path(runtime_root_raw).resolve(strict=True)
    profile = load_cord_adapter_runtime_profile_v1()
    runtime_python = (runtime_root / profile.runtime_python_relative_path).resolve(strict=True)
    work_root = tmp_path / f"worker-{attack}"
    work_root.mkdir()
    policy_payload = json.loads(P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH.read_bytes())
    thresholds = cast("dict[str, object]", policy_payload["thresholds"])
    request: dict[str, object] = {
        "adapter_candidate_set_sha256": "1" * 64,
        "corpus_root": str(corpus_root),
        "dataset_id": "cord-v2",
        "files": [
            {
                "path": "data/test-00000-of-00001.parquet",
                "sha256": "2" * 64,
                "size_bytes": 1,
                "source_split": "test",
            }
        ],
        "holdout_authorization_sha256": None,
        "operation": "development_inventory",
        "policy": {
            "classifier_policy_id": policy_payload["classifier_policy_id"],
            "minimum_alphanumeric_characters": thresholds["minimum_alphanumeric_characters"],
            "minimum_numeric_character_ratio_basis_points": thresholds[
                "minimum_numeric_character_ratio_basis_points"
            ],
            "minimum_numeric_characters": thresholds["minimum_numeric_characters"],
            "minimum_numeric_token_ratio_basis_points": thresholds[
                "minimum_numeric_token_ratio_basis_points"
            ],
            "minimum_numeric_tokens": thresholds["minimum_numeric_tokens"],
            "minimum_tokens": thresholds["minimum_tokens"],
            "normalization": policy_payload["normalization"],
            "numeric_character_definition": policy_payload["numeric_character_definition"],
            "ratio_rounding": policy_payload["ratio_rounding"],
            "tokenization": policy_payload["tokenization"],
        },
        "revision_or_release": "7f0115a4b758a71d6473b8d085751692da2fef98",
        "schema_version": "kernel_p_phase6_cord_numeric_classifier_request_v1",
    }
    if attack == "provider_field":
        request["provider_output"] = "forbidden"

    with acquire_cord_adapter_runtime_read_lease_v1(
        runtime_python=runtime_python,
        worker_path=_WORKER_PATH,
        expected_file_count=profile.runtime_bundle_file_count,
        expected_closure_sha256=profile.runtime_bundle_sha256,
    ):
        with acquire_cord_adapter_runtime_read_lease_v1(
            runtime_python=runtime_python,
            worker_path=_ADAPTER_WORKER_PATH,
            expected_file_count=profile.runtime_bundle_file_count,
            expected_closure_sha256=profile.runtime_bundle_sha256,
        ):
            completed = subprocess.run(
                (
                    str(runtime_python),
                    "-I",
                    "-S",
                    "-B",
                    str(_WORKER_PATH),
                ),
                cwd=_REPOSITORY_ROOT,
                env=_worker_environment(work_root, runtime_python=runtime_python),
                input=_canonical_json_bytes(request),
                capture_output=True,
                check=False,
                timeout=120.0,
            )

    assert completed.returncode == 2
    assert completed.stdout == b""
    assert completed.stderr.splitlines() == [b"cord_numeric_classifier_worker_rejected"]


@pytest.mark.auth_local_real
def test_real_cord_numeric_classifier_repeats_and_matches_checked_evidence(
    tmp_path: Path,
) -> None:
    corpus_root_raw = os.environ.get("ZEPHYR_P6_Q01_CORD_CORPUS_ROOT")
    runtime_root_raw = os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT")
    if corpus_root_raw is None or runtime_root_raw is None:
        pytest.skip("real CORD numeric classifier proof requires explicit external opt-in")
    work_root = tmp_path / "work"
    work_root.mkdir()

    first = run_cord_numeric_classifier_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )
    second = run_cord_numeric_classifier_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )

    assert first == second
    assert first == load_cord_numeric_classifier_evidence_v1()

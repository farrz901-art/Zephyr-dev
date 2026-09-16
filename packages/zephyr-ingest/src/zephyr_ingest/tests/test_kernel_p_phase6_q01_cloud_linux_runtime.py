from __future__ import annotations

import ast
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_q01_cloud_linux_runtime as cloud_runtime
from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_provider_baseline import (
    load_p6_q01_provider_reproduction_comparison_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_linux_runtime import (
    P6_Q01_CLOUD_LINUX_GATE_ID,
    P6_Q01_CLOUD_LINUX_POLICY_PATH,
    P6Q01CloudLinuxRuntimeValidationError,
    build_p6_q01_cloud_linux_runtime_identity_v1,
    load_p6_q01_cloud_linux_runtime_policy_v1,
    validate_p6_q01_cloud_linux_asset_identity_v1,
    validate_p6_q01_cloud_linux_runtime_identity_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_runtime_profile import (
    load_p6_q01_cloud_runtime_profile_v1,
)

_REPOSITORY_ROOT = Path(__file__).resolve().parents[5]
_SHA = "a" * 64


def _canonical(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def _seal(payload: dict[str, object], field: str) -> dict[str, object]:
    payload[field] = hashlib.sha256(_canonical(payload)).hexdigest()
    return payload


def _runtime_identity() -> dict[str, object]:
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()
    return _seal(
        {
            "benchmark_network": "disabled",
            "distributions": [
                {"file_count": 1, "name": "paddleocr", "record_sha256": _SHA, "version": "3.5.0"},
                {
                    "file_count": 1,
                    "name": "paddlepaddle",
                    "record_sha256": _SHA,
                    "version": "3.3.1",
                },
                {"file_count": 1, "name": "pyarrow", "record_sha256": _SHA, "version": "25.0.0"},
            ],
            "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
            "implementation": "CPython",
            "machine": "linux_amd64",
            "platform_id": "kaggle_notebook_linux_amd64",
            "policy_sha256": policy.policy_sha256,
            "provider_profile": "ppocrv5-server-cpu-offline",
            "python_executable_sha256": _SHA,
            "python_version": "3.12.13",
            "repository_revision": "b" * 40,
            "runtime_image_identity_source": "operator_supplied_platform_evidence",
            "runtime_image_sha256": _SHA,
            "schema_version": "kernel_p_phase6_q01_cloud_linux_runtime_identity_v1",
        },
        "runtime_identity_sha256",
    )


def _asset_identity() -> dict[str, object]:
    return _seal(
        {
            "dataset": {
                "acquired_verification_sha256": _SHA,
                "dataset_id": "cord-v2",
                "file_manifest_sha256": _SHA,
                "repository_id": "naver-clova-ix/cord-v2",
                "revision_or_release": "7f0115a4b758a71d6473b8d085751692da2fef98",
                "selected_case_count": 2,
                "selected_case_set_sha256": _SHA,
                "selection_manifest_sha256": [_SHA, _SHA],
                "test_holdout_accessed": False,
            },
            "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
            "model": {
                "detection_tree_sha256": PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
                "model_manifest_sha256": _SHA,
                "profile": "ppocrv5-server-cpu-offline",
                "recognition_tree_sha256": PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
            },
            "schema_version": "kernel_p_phase6_q01_cloud_linux_asset_identity_v1",
        },
        "asset_identity_sha256",
    )


def _rich_authority_case() -> dict[str, object]:
    return {
        "case_id": "cord-v2-00ce0d482d493ab8c89afed5",
        "dataset_id": "cord-v2",
        "evaluation_role": "calibration",
        "ground_truth_sha256": _SHA,
        "input_sha256": _SHA,
        "revision_or_release": "7f0115a4b758a71d6473b8d085751692da2fef98",
        "selector_rank_sha256": _SHA,
        "slice_ids": ["receipt"],
        "source_case_ref": "data/train-00000-of-00004-b4aaeceff1d90ecb.parquet#row=136",
        "source_split": "train",
    }


def test_linux_runtime_policy_and_parent_cloud_profile_validate() -> None:
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()

    assert policy.payload["gate_id"] == P6_Q01_CLOUD_LINUX_GATE_ID
    assert cast("dict[str, object]", policy.payload["provider_policy"])["allow_gpu"] is False
    assert (
        cast("dict[str, object]", policy.payload["platform_policy"])["benchmark_network"]
        == "disabled"
    )
    assert load_p6_q01_cloud_runtime_profile_v1().payload["execution_policy"] == {
        "current_adapter_platform": "windows_amd64",
        "entrypoint": "tools/kernel_p_phase6_q01_provider_baseline.py",
        "operation": "provider_metrics_only",
        "status": "blocked_pending_linux_adapter_runtime_identity",
        "target_platform": "linux_amd64",
    }


def test_returned_cloud_runs_have_closed_reproduction_comparison_evidence() -> None:
    comparison = load_p6_q01_provider_reproduction_comparison_v1(
        _REPOSITORY_ROOT
        / "benchmarks"
        / "registry"
        / "kernel_p_phase6_q01_cloud_linux_reproduction_comparison.json"
    )

    assert comparison["comparison_status"] == "controls_match_observations_drifted"
    assert comparison["control_plane_match"] is True
    assert comparison["observation_match"] is False
    assert comparison["changed_top_level_fields"] == ["cases"]
    reports: list[dict[str, object]] = []
    for report_name in ("baseline_report", "current_report"):
        report = cast("dict[str, object]", comparison[report_name])
        reports.append(report)
        assert report["execution_status"] == "observed_runtime_pass"
        assert report["repetitions"] == 3
        assert len(cast("list[object]", report["cases"])) == 2

    assert reports[0]["aggregate"] == reports[1]["aggregate"]
    baseline_cases = cast("list[dict[str, object]]", reports[0]["cases"])
    current_cases = cast("list[dict[str, object]]", reports[1]["cases"])
    for baseline_case, current_case in zip(baseline_cases, current_cases, strict=True):
        assert baseline_case["case_id"] == current_case["case_id"]
        expected_repeat_drift = (
            {"raw_output_sha256"} if baseline_case["evaluation_role"] == "calibration" else set()
        )
        baseline_repeats = cast("list[dict[str, object]]", baseline_case["repeats"])
        current_repeats = cast("list[dict[str, object]]", current_case["repeats"])
        for baseline_repeat, current_repeat in zip(baseline_repeats, current_repeats, strict=True):
            assert {
                field
                for field in baseline_repeat
                if baseline_repeat[field] != current_repeat[field]
            } == expected_repeat_drift
            assert (
                baseline_repeat["prediction_text_sha256"]
                == current_repeat["prediction_text_sha256"]
            )
            assert baseline_repeat["block_count"] == current_repeat["block_count"]
            assert baseline_repeat["metrics"] == current_repeat["metrics"]


def test_q_policy_prefers_original_huggingface_dataset_without_promoting_authority() -> None:
    policy = (
        _REPOSITORY_ROOT
        / "docs"
        / "Idel_kernel"
        / "04"
        / "03_PHASE6_Q_WORKSTREAM_EXECUTION_POLICY.md"
    ).read_text(encoding="utf-8")

    assert "prefer a direct reference to that original Dataset repository" in policy
    assert "immutable revision" in policy
    assert "does not promote dataset rights, benchmark authority, or release" in policy


def test_operator_environment_template_has_paths_and_secret_names_only() -> None:
    template = (
        _REPOSITORY_ROOT / "benchmarks" / "cloud" / "p6_q01_cloud_operator.env.example"
    ).read_text(encoding="utf-8")

    for name in (
        "ZEPHYR_CLOUD_REPOSITORY_ROOT",
        "ZEPHYR_CLOUD_CORPUS_ROOT",
        "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
        "ZEPHYR_CLOUD_WORK_ROOT",
        "ZEPHYR_CLOUD_MODEL_ROOT",
        "ZEPHYR_CLOUD_TEMP_ROOT",
        "ZEPHYR_CLOUD_OUTPUT_ROOT",
        "ZEPHYR_CLOUD_RUNTIME_IMAGE_SHA256",
        "ZEPHYR_CLOUD_BENCHMARK_NETWORK=disabled",
    ):
        assert name in template
    assert "HF_TOKEN=" not in template
    assert "KAGGLE_USERNAME=" not in template
    assert "KAGGLE_KEY=" not in template
    assert "<lowercase-sha256>" in template


def test_runtime_and_asset_identity_validators_accept_closed_payloads() -> None:
    assert validate_p6_q01_cloud_linux_runtime_identity_v1(_runtime_identity())["machine"] == (
        "linux_amd64"
    )
    assert (
        validate_p6_q01_cloud_linux_asset_identity_v1(_asset_identity())["dataset"]
        == (_asset_identity()["dataset"])
    )


def test_runtime_identity_rejects_resealed_distribution_drift() -> None:
    identity = _runtime_identity()
    del identity["runtime_identity_sha256"]
    cast("dict[str, object]", cast("list[object]", identity["distributions"])[2])["version"] = (
        "26.0.0"
    )
    _seal(identity, "runtime_identity_sha256")

    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="distribution set"):
        validate_p6_q01_cloud_linux_runtime_identity_v1(identity)


def test_runtime_identity_rejects_resealed_image_source_drift() -> None:
    identity = _runtime_identity()
    del identity["runtime_identity_sha256"]
    identity["runtime_image_identity_source"] = "self_observed"
    _seal(identity, "runtime_identity_sha256")

    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="policy drifted"):
        validate_p6_q01_cloud_linux_runtime_identity_v1(identity)


def test_asset_identity_rejects_resealed_holdout_or_model_drift() -> None:
    identity = _asset_identity()
    del identity["asset_identity_sha256"]
    cast("dict[str, object]", identity["dataset"])["test_holdout_accessed"] = True
    _seal(identity, "asset_identity_sha256")

    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="dataset identity"):
        validate_p6_q01_cloud_linux_asset_identity_v1(identity)

    identity = _asset_identity()
    del identity["asset_identity_sha256"]
    cast("dict[str, object]", identity["model"])["detection_tree_sha256"] = "0" * 64
    _seal(identity, "asset_identity_sha256")
    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="model identity"):
        validate_p6_q01_cloud_linux_asset_identity_v1(identity)


def test_runtime_builder_cannot_claim_linux_from_non_linux_process(tmp_path: Path) -> None:
    if sys.platform == "linux":
        pytest.skip("negative platform proof is exercised on non-Linux development hosts")
    runtime_root = tmp_path / "runtime"
    runtime_root.mkdir()

    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="closed Linux"):
        build_p6_q01_cloud_linux_runtime_identity_v1(
            platform_id="kaggle_notebook_linux_amd64",
            repository_revision="b" * 40,
            runtime_image_sha256=_SHA,
            adapter_runtime_root=runtime_root,
        )


def test_linux_worker_is_network_guarded_and_has_no_cloud_downloader_imports() -> None:
    worker = _REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_q01_cloud_linux_cord_worker.py"
    source = worker.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imported.update(
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    )

    assert imported.isdisjoint({"datasets", "huggingface_hub", "kaggle", "requests", "urllib"})
    assert "sys.addaudithook(_deny_network)" in source
    assert '"test_holdout_accessed": False' in source


def test_materializer_case_projection_keeps_only_worker_contract_fields() -> None:
    authority_case = _rich_authority_case()

    projected = cloud_runtime._project_materializer_cases([authority_case])

    assert projected == [
        {
            "case_id": authority_case["case_id"],
            "evaluation_role": authority_case["evaluation_role"],
            "ground_truth_sha256": authority_case["ground_truth_sha256"],
            "input_sha256": authority_case["input_sha256"],
            "slice_ids": authority_case["slice_ids"],
            "source_case_ref": authority_case["source_case_ref"],
            "source_split": authority_case["source_split"],
        }
    ]
    assert set(authority_case) - set(projected[0]) == {
        "dataset_id",
        "revision_or_release",
        "selector_rank_sha256",
    }


def test_materializer_transport_does_not_leak_extra_authority_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work_root = tmp_path / "work"
    dataset_root = tmp_path / "corpus"
    work_root.mkdir()
    dataset_root.mkdir()
    authority_case = _rich_authority_case()
    captured_request: dict[str, object] = {}

    def _run(_args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        request = json.loads(cast("bytes", kwargs["input"]))
        captured_request.update(cast("dict[str, object]", request))
        return subprocess.CompletedProcess(
            args=["materializer"],
            returncode=0,
            stdout=_canonical(
                {
                    "case_count": 1,
                    "cases": [{"case_id": authority_case["case_id"]}],
                    "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
                    "network_accessed": False,
                    "profile_id": cloud_runtime.P6_Q01_CLOUD_LINUX_PROFILE_ID,
                    "schema_version": ("kernel_p_phase6_q01_cloud_linux_materialize_result_v1"),
                    "test_holdout_accessed": False,
                }
            ),
            stderr=b"",
        )

    monkeypatch.setattr(cloud_runtime.subprocess, "run", _run)

    materialized, private_root, _digest = cloud_runtime._invoke_materializer(
        dataset_root=dataset_root,
        work_root=work_root,
        cases=[authority_case],
        files=[],
    )

    transported_cases = cast("list[dict[str, object]]", captured_request["cases"])
    assert materialized == [{"case_id": authority_case["case_id"]}]
    assert private_root.is_dir()
    assert set(transported_cases[0]) == {
        "case_id",
        "evaluation_role",
        "ground_truth_sha256",
        "input_sha256",
        "slice_ids",
        "source_case_ref",
        "source_split",
    }
    assert {
        "dataset_id",
        "revision_or_release",
        "selector_rank_sha256",
    }.isdisjoint(transported_cases[0])


def test_cloud_cli_rejects_invalid_return_without_traceback(tmp_path: Path) -> None:
    tool = _REPOSITORY_ROOT / "tools" / "kernel_p_phase6_q01_cloud_linux_runtime.py"
    result = subprocess.run(
        [sys.executable, str(tool), "verify", "--output-root", str(tmp_path / "missing")],
        cwd=_REPOSITORY_ROOT,
        capture_output=True,
        check=False,
        text=True,
        timeout=30,
    )

    assert result.returncode == 2
    assert result.stdout == ""
    assert result.stderr == "p6_q01_cloud_linux_runtime_rejected\n"
    assert "Traceback" not in result.stderr


def test_policy_rejects_resealed_source_binding_drift(tmp_path: Path) -> None:
    policy = json.loads(P6_Q01_CLOUD_LINUX_POLICY_PATH.read_text(encoding="utf-8"))
    policy["source_bindings"][0]["sha256"] = "0" * 64
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(policy), encoding="utf-8")

    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="source binding drifted"):
        load_p6_q01_cloud_linux_runtime_policy_v1(path)


def test_output_bundle_is_validated_before_complete_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_root = tmp_path / "output"
    output_root.mkdir()
    observed_roots: list[Path] = []

    def _validate(root: Path) -> dict[str, object]:
        observed_roots.append(root)
        assert sorted(path.name for path in root.iterdir()) == [
            "cloud_asset_identity.json",
            "cloud_execution_receipt.json",
            "cloud_runtime_readiness.json",
            "linux_runtime_identity.json",
            "provider_observed_baseline.json",
        ]
        return {"validated": True}

    monkeypatch.setattr(cloud_runtime, "revalidate_p6_q01_cloud_linux_output_v1", _validate)
    result = cloud_runtime._publish_output_bundle(
        output_root=output_root,
        runtime_identity={"runtime_identity_sha256": _SHA},
        asset_identity={"asset_identity_sha256": _SHA},
        readiness={"readiness_sha256": _SHA},
        provider_report={"execution_status": "observed", "report_sha256": _SHA},
        policy_sha256=_SHA,
    )

    assert result == {"validated": True}
    assert len(observed_roots) == 2
    assert observed_roots[0] != output_root
    assert observed_roots[1] == output_root
    assert not tuple(tmp_path.glob(".output.staging-*"))


def test_output_bundle_validation_failure_leaves_no_partial_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_root = tmp_path / "output"
    output_root.mkdir()

    def _reject(_root: Path) -> dict[str, object]:
        raise P6Q01CloudLinuxRuntimeValidationError("injected pre-publication rejection")

    monkeypatch.setattr(cloud_runtime, "revalidate_p6_q01_cloud_linux_output_v1", _reject)
    with pytest.raises(P6Q01CloudLinuxRuntimeValidationError, match="pre-publication"):
        cloud_runtime._publish_output_bundle(
            output_root=output_root,
            runtime_identity={"runtime_identity_sha256": _SHA},
            asset_identity={"asset_identity_sha256": _SHA},
            readiness={"readiness_sha256": _SHA},
            provider_report={"execution_status": "observed", "report_sha256": _SHA},
            policy_sha256=_SHA,
        )

    assert output_root.is_dir()
    assert not tuple(output_root.iterdir())
    assert not tuple(tmp_path.glob(".output.staging-*"))

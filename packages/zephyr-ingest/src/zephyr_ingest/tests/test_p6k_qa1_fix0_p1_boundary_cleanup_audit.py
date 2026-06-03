from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from tools import _p6k_m0_common as benchmark_common
from tools import p6k_qa1_fix0_p1_boundary_cleanup_audit as fix0_audit
from tools import p6k_qa1_repository_architecture_debt_audit as qa1_audit

from it_stream import ItLogV1, ItProcessResultV1, ItRecordV1, ItStateV1
from zephyr_core import (
    RunMetaV1,
)
from zephyr_core.versioning import RUN_META_SCHEMA_VERSION
from zephyr_ingest._internal import artifacts as artifacts_mod
from zephyr_ingest._internal import flow_artifact_adapters as adapters_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_fix0_audit_report_shape_and_p1_resolution() -> None:
    report = fix0_audit.build_report()

    assert report["phase"] == "P6K-QA1-FIX0"
    assert report["fix_scope"] == "P1 boundary cleanup only"
    assert report["p0_introduced"] is False
    assert report["qa1_p1_ordinary_ci_heavy_dev_install_fixed"] is True
    assert report["qa1_p1_tool_hardcoded_local_benchmark_paths_fixed"] is True
    assert report["qa1_p1_ingest_it_artifact_coupling_fixed"] is True
    assert report["qa1_p1_tool_imports_test_helpers_fixed"] is True
    assert report["p2_p3_broad_cleanup_deferred"] is True
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["runtime_behavior_changed"] is False
    assert report["base_changed"] is False
    assert report["commercial_logic_added"] is False
    assert report["qa1_audit_rerun"] is True
    assert report["qa1_remaining_p0"] == 0
    assert report["qa1_remaining_p1"] == 0
    assert report["fixed_findings_absent_from_qa1"] is True

    qa1_report = qa1_audit.build_report()
    finding_ids = {item["id"] for item in qa1_report["findings"]}
    assert "QA1-P1-ordinary-ci-heavy-dev-install" not in finding_ids
    assert "QA1-P1-tool-hardcoded-local-benchmark-paths" not in finding_ids
    assert "QA1-P1-ingest-it-artifact-coupling" not in finding_ids
    assert "QA1-P1-tool-imports-test-helpers" not in finding_ids


def test_fix0_audit_main_writes_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "fix0_report.json"

    rc = fix0_audit.main(["--json", "--out", str(out_path)])

    assert rc == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["phase"] == "P6K-QA1-FIX0"
    assert payload["qa1_remaining_p1"] == 0
    rendered = json.loads(capsys.readouterr().out)
    assert rendered["phase"] == "P6K-QA1-FIX0"


def test_benchmark_paths_are_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZEPHYR_P6K_BENCHMARK_INPUT_ROOT", "tmp/custom_input")
    monkeypatch.setenv("ZEPHYR_P6K_BENCHMARK_OUTPUT_ROOT", "tmp/custom_output")

    plan = benchmark_common.benchmark_plan()

    assert plan["input_root"] == "tmp/custom_input"
    assert plan["output_root"] == "tmp/custom_output"
    assert plan["configurable_env"] == {
        "input_root": "ZEPHYR_P6K_BENCHMARK_INPUT_ROOT",
        "output_root": "ZEPHYR_P6K_BENCHMARK_OUTPUT_ROOT",
    }


def test_dump_partition_artifacts_uses_flow_adapter_hook(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[dict[str, Any]] = []

    def fake_dump_flow_specific_artifacts(
        *,
        out_dir: Path,
        result: ItProcessResultV1,
        pipeline_version: str,
        run_provenance: object,
    ) -> None:
        calls.append(
            {
                "out_dir": out_dir,
                "backend": result.backend,
                "pipeline_version": pipeline_version,
                "run_provenance": run_provenance,
            }
        )

    monkeypatch.setattr(
        artifacts_mod,
        "dump_flow_specific_artifacts",
        fake_dump_flow_specific_artifacts,
    )

    def fake_write_package_manifest_for_run(
        *,
        out_dir: Path,
        source_sha256: str,
        run_meta: dict[str, Any],
    ) -> None:
        del out_dir, source_sha256, run_meta

    monkeypatch.setattr(
        artifacts_mod,
        "write_package_manifest_for_run",
        fake_write_package_manifest_for_run,
    )

    meta = RunMetaV1(
        run_id="r-it",
        pipeline_version="p-it",
        timestamp_utc="2026-05-23T00:00:00Z",
        schema_version=RUN_META_SCHEMA_VERSION,
        outcome=None,
        document=None,
        engine=None,
        error=None,
    )
    result = ItProcessResultV1(
        filename="records.json",
        sha256="sha-it",
        size_bytes=12,
        backend="airbyte-message-json",
        stream="customers",
        records=[ItRecordV1(data={"id": 1})],
        states=[],
        logs=[],
        warnings=[],
    )

    out_dir = artifacts_mod.dump_partition_artifacts(
        out_root=tmp_path / "out",
        sha256="sha-it",
        meta=meta,
        result=result,
    )

    assert out_dir == tmp_path / "out" / "sha-it"
    assert len(calls) == 1
    assert calls[0]["backend"] == "airbyte-message-json"
    assert calls[0]["pipeline_version"] == "p-it"
    assert (out_dir / "run_meta.json").exists()
    assert not (out_dir / "elements.json").exists()
    assert not (out_dir / "normalized.txt").exists()


def test_it_flow_artifact_adapter_lazy_import(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[dict[str, Any]] = []

    class _FakeAdapter:
        def dump_it_stream_artifacts(
            self,
            *,
            out_dir: Path,
            result: ItProcessResultV1,
            pipeline_version: str,
            run_provenance: object,
        ) -> None:
            calls.append(
                {
                    "out_dir": out_dir,
                    "backend": result.backend,
                    "pipeline_version": pipeline_version,
                    "run_provenance": run_provenance,
                }
            )

    def fake_import_module(name: str) -> object:
        assert name == "it_stream.artifact_adapter"
        return _FakeAdapter()

    monkeypatch.setattr(adapters_mod, "import_module", fake_import_module)

    it_result = ItProcessResultV1(
        filename="records.json",
        sha256="sha-it",
        size_bytes=10,
        backend="airbyte-message-json",
        stream="customers",
        records=[ItRecordV1(data={"id": 1})],
        states=[ItStateV1(data={"cursor": "c1"})],
        logs=[ItLogV1(level="INFO", message="ok")],
        warnings=[],
    )

    adapters_mod.dump_flow_specific_artifacts(
        out_dir=tmp_path / "it-out",
        result=it_result,
        pipeline_version="p-it",
        run_provenance=None,
    )

    assert len(calls) == 1
    assert calls[0]["backend"] == "airbyte-message-json"
    assert calls[0]["pipeline_version"] == "p-it"


def test_representative_smoke_no_longer_imports_test_helpers() -> None:
    smoke_text = Path("tools/p5_nm_representative_smoke.py").read_text(encoding="utf-8")
    support_text = Path("tools/_p5_nm_support.py").read_text(encoding="utf-8")

    assert ".tests._p45_" not in smoke_text
    assert ".tests.test_p45_" not in smoke_text
    assert "from _p5_nm_support import" in smoke_text
    assert "LoadedP45Env" in support_text


def test_ci_uses_lean_install_target() -> None:
    makefile_text = Path("Makefile").read_text(encoding="utf-8")
    ci_text = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")

    assert "install-ci:" in makefile_text
    assert "uv sync --locked --all-packages --group test" in makefile_text
    assert "install-all:" in makefile_text
    assert "--all-extras" in makefile_text
    assert ci_text.count("run: make install-ci") == 5
    assert "uv sync --locked --all-groups --all-packages" not in ci_text

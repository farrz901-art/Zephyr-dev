from __future__ import annotations

from pathlib import Path

import pytest

from it_stream import ItProcessResultV1, ItRecordV1
from zephyr_core import RunMetaV1
from zephyr_core.versioning import RUN_META_SCHEMA_VERSION
from zephyr_ingest._internal import artifacts as artifacts_mod
from zephyr_ingest._internal import flow_artifact_adapters as adapters_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_dump_partition_artifacts_uses_flow_adapter_hook(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[dict[str, object]] = []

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
        run_meta: dict[str, object],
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


def test_it_flow_artifact_adapter_remains_lazily_imported(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[dict[str, object]] = []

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

    result = ItProcessResultV1(
        filename="records.json",
        sha256="sha-it",
        size_bytes=10,
        backend="airbyte-message-json",
        stream="customers",
        records=[ItRecordV1(data={"id": 1})],
        states=[],
        logs=[],
        warnings=[],
    )

    adapters_mod.dump_flow_specific_artifacts(
        out_dir=tmp_path / "it-out",
        result=result,
        pipeline_version="p-it",
        run_provenance=None,
    )

    assert len(calls) == 1
    assert calls[0]["backend"] == "airbyte-message-json"
    assert calls[0]["pipeline_version"] == "p-it"


def test_representative_smoke_does_not_import_test_helpers() -> None:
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


def test_active_docs_root_excludes_transcript_residue() -> None:
    assert not Path("docs/1.txt").exists()
    assert not Path("docs/phase.txt").exists()
    assert not Path("docs/archive/transcripts/1.txt").exists()
    assert Path("docs/archive/transcripts/phase.txt").exists()


def test_spec_registry_uses_neutral_example_path() -> None:
    registry_text = Path("packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py").read_text(
        encoding="utf-8"
    )

    assert "Github_Projects/Zephyr" not in registry_text
    assert '"/path/to/repo"' in registry_text


def test_makefile_exposes_pytest_cleanup_target() -> None:
    makefile_text = Path("Makefile").read_text(encoding="utf-8")
    cleanup_tool = Path("tools/pytest_tmp_cleanup.py").read_text(encoding="utf-8")

    assert "pytest-clean:" in makefile_text
    assert "test-clean: pytest-clean" in makefile_text
    assert "tools/pytest_tmp_cleanup.py" in makefile_text
    assert 'TARGETS = (".pytest_tmp_artifacts", ".pytest_cache")' in cleanup_tool

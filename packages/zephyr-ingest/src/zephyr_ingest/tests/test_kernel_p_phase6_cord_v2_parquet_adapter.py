from __future__ import annotations

import ast
import hashlib
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_cord_v2_parquet_adapter as adapter_module
from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    P6_Q01_ADAPTER01_MANIFEST_SCHEMA,
    P6_Q01_ADAPTER01_PROFILE_ID,
    P6_Q01_ADAPTER01_PROFILE_PATH,
    P6_Q01_ADAPTER01_WORKER_PATH,
    CordAdapterRuntimeProfileV1,
    CordV2ParquetAdapterValidationError,
    load_cord_adapter_runtime_profile_v1,
    run_cord_v2_parquet_adapter_v1,
    validate_cord_v2_parquet_adapter_manifest_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    RemoteFile,
    build_acquisition_manifest_payload,
    build_file_manifest_payload,
    load_data01_registry,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_AUTHORITY_STATUS,
    load_ocr_corpus_authority_registry_v1,
    validate_ocr_selection_manifest_payload_v1,
)

_FILES = (
    RemoteFile(
        "data/test-00000-of-00001-9c204eb3f4e11791.parquet",
        234202795,
        "51c65f1788faff392abe2a0b55b023eb23e9be551c509138eaa3a832514224e7",
    ),
    RemoteFile(
        "data/train-00000-of-00004-b4aaeceff1d90ecb.parquet",
        490224630,
        "da3994eee1bf9bd3c57f0d53a72c3a6812c8696c5ba26245987949ddf73483cc",
    ),
    RemoteFile(
        "data/train-00001-of-00004-7dbbe248962764c5.parquet",
        441418432,
        "cce4def16a0d6a6c75f80be712f7494c56c318a8829b712f5c62650155c9e58e",
    ),
    RemoteFile(
        "data/train-00002-of-00004-688fe1305a55e5cc.parquet",
        443802181,
        "591e2db8fe8b1d364b054f46e8c375b7f00e72578914ba46a573b6858162cab2",
    ),
    RemoteFile(
        "data/train-00003-of-00004-2d0cd200555ed7fd.parquet",
        455555434,
        "1ffd9de8d6fbcee7630fd4cdfedff05b9b7fabc0fae4fc17557c5fe7cf178748",
    ),
    RemoteFile(
        "data/validation-00000-of-00001-cc3c5779fe22e8ca.parquet",
        242080800,
        "0d0f6dac11fdcc549de2746aa9f53136a3bc22a2a1aff2b0b847f7622ad60c15",
    ),
)


def _canonical_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _write_control_manifests(tmp_path: Path) -> tuple[Path, Path]:
    dataset = load_data01_registry().by_id("cord-v2")
    corpus_root = tmp_path / "cord" / "v2" / "7f0115a4b758a71d6473b8d085751692da2fef98"
    corpus_root.mkdir(parents=True)
    (corpus_root / "file_manifest.json").write_text(
        json.dumps(
            build_file_manifest_payload(dataset, _FILES),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    (corpus_root / "acquisition_manifest.json").write_text(
        json.dumps(
            build_acquisition_manifest_payload(
                dataset,
                _FILES,
                retrieved_at=datetime(2026, 7, 26, 10, 55, 12, 688533, tzinfo=UTC),
            ),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    work_root = tmp_path / "work"
    work_root.mkdir()
    return corpus_root, work_root


def _candidate_for_file(item: RemoteFile, source_split: str) -> dict[str, object]:
    return {
        "dataset_id": "cord-v2",
        "ground_truth_sha256": hashlib.sha256(f"truth:{item.path}".encode()).hexdigest(),
        "input_sha256": hashlib.sha256(f"image:{item.path}".encode()).hexdigest(),
        "revision_or_release": "7f0115a4b758a71d6473b8d085751692da2fef98",
        "slice_ids": ["receipt"],
        "source_case_ref": f"{item.path}#row=0",
        "source_split": source_split,
    }


def _fake_worker_result(
    request: dict[str, object],
    profile: CordAdapterRuntimeProfileV1,
) -> bytes:
    files = cast("list[dict[str, object]]", request["files"])
    candidates = [
        _candidate_for_file(
            next(item for item in _FILES if item.path == value["path"]),
            cast("str", value["source_split"]),
        )
        for value in files
    ]
    candidates.sort(key=lambda item: cast("str", item["source_case_ref"]))
    observations = [
        {
            "parquet_schema_sha256": hashlib.sha256(b"cord-schema-v1").hexdigest(),
            "path": value["path"],
            "row_count": 1,
            "sha256": value["sha256"],
            "size_bytes": value["size_bytes"],
            "source_split": value["source_split"],
        }
        for value in files
    ]
    payload = {
        "adapter_id": request["adapter_id"],
        "candidate_count": len(candidates),
        "candidate_set_sha256": hashlib.sha256(_canonical_bytes(candidates)).hexdigest(),
        "candidates": candidates,
        "dataset_id": request["dataset_id"],
        "file_observations": observations,
        "operation": request["operation"],
        "profile_id": request["profile_id"],
        "revision_or_release": request["revision_or_release"],
        "runtime_facts": profile.runtime_facts(),
        "schema_version": "kernel_p_phase6_cord_v2_adapter_worker_result_v1",
    }
    return _canonical_bytes(payload)


def _patch_worker(
    monkeypatch: pytest.MonkeyPatch,
    captured: list[dict[str, object]],
) -> CordAdapterRuntimeProfileV1:
    profile = load_cord_adapter_runtime_profile_v1()

    def runtime_python(
        _external_runtime_root: Path,
        *,
        profile: CordAdapterRuntimeProfileV1,
    ) -> Path:
        del profile
        return Path(sys.executable)

    monkeypatch.setattr(
        adapter_module,
        "_runtime_python",
        runtime_python,
    )

    def invoke(**kwargs: object) -> bytes:
        request = dict(cast("dict[str, object]", kwargs["request"]))
        captured.append(request)
        return _fake_worker_result(request, profile)

    monkeypatch.setattr(adapter_module, "_invoke_worker", invoke)
    return profile


def test_closed_runtime_profile_and_authority_migration_are_bound() -> None:
    profile = load_cord_adapter_runtime_profile_v1()
    assert profile.profile_id == P6_Q01_ADAPTER01_PROFILE_ID
    assert profile.python_version == "3.12.6"
    assert profile.pyarrow_version == "25.0.0"
    assert profile.distribution_inventory[0].name == "pyarrow"
    assert profile.worker_source_ref == ("tools/_kernel_p_phase6_cord_v2_parquet_worker.py")

    registry = load_ocr_corpus_authority_registry_v1()
    adapter = registry.external_adapter_decisions[0]
    assert registry.revision == "2"
    assert registry.authority_status == P6_Q01_DATA01_AUTHORITY_STATUS
    assert adapter.implementation_status == "implemented_external_profile_bound"
    assert adapter.runtime_profile_id == profile.profile_id
    assert adapter.runtime_profile_sha256 == profile.profile_sha256
    assert adapter.worker_source_sha256 == profile.worker_source_sha256
    assert "adapter_quality_not_claimed" in registry.nonclaims
    assert "ocr_release_authority_ready_not_claimed" in registry.nonclaims


def test_profile_rejects_dependency_or_worker_tampering(tmp_path: Path) -> None:
    payload = json.loads(P6_Q01_ADAPTER01_PROFILE_PATH.read_text(encoding="utf-8"))
    payload["pyarrow_version"] = "25.0.1"
    drifted = tmp_path / "profile.json"
    drifted.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(CordV2ParquetAdapterValidationError, match="closed profile"):
        load_cord_adapter_runtime_profile_v1(drifted)

    payload["pyarrow_version"] = "25.0.0"
    payload["worker_source_sha256"] = "0" * 64
    drifted.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(CordV2ParquetAdapterValidationError, match="closed profile"):
        load_cord_adapter_runtime_profile_v1(drifted)


def test_worker_source_has_no_network_client_surface() -> None:
    worker_source = P6_Q01_ADAPTER01_WORKER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(worker_source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", maxsplit=1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported.add(node.module.split(".", maxsplit=1)[0])
    assert imported.isdisjoint(
        {
            "aiohttp",
            "boto3",
            "http",
            "httpx",
            "requests",
            "socket",
            "urllib",
        }
    )
    assert worker_source.index("_bootstrap_runtime_integrity()") < worker_source.index(
        "sys.path.insert"
    )
    assert "\ntry:\n    _bootstrap_runtime_integrity()\nexcept " in worker_source
    assert worker_source.index("sys.path.insert") < worker_source.index("import pyarrow as pa")
    assert "actual_files != registered_files" in worker_source
    assert "target_stat.st_nlink != 1" in worker_source
    assert "current.is_symlink() or current.is_junction()" in worker_source
    profile = json.loads(P6_Q01_ADAPTER01_PROFILE_PATH.read_text(encoding="utf-8"))
    assert profile["python_invocation_flags"] == ["-I", "-S", "-B"]


def test_development_adapter_excludes_test_and_emits_hash_only_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)

    manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=tmp_path,
        work_root=work_root,
        calibration_limit=3,
        candidate_limit=1,
    )

    request = captured[0]
    request_files = cast("list[dict[str, object]]", request["files"])
    assert {item["source_split"] for item in request_files} == {"train", "validation"}
    assert all("test-" not in cast("str", item["path"]) for item in request_files)
    assert request["holdout_authorization_sha256"] is None
    assert manifest["schema_version"] == P6_Q01_ADAPTER01_MANIFEST_SCHEMA
    assert manifest["candidate_count"] == 5
    assert manifest["test_holdout_accessed"] is False
    assert manifest["ground_truth_persisted"] is False
    assert manifest["input_bytes_persisted"] is False
    assert manifest["public_artifact_allowed"] is False
    assert (
        validate_cord_v2_parquet_adapter_manifest_v1(
            manifest,
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
        )
        == manifest
    )
    serialized = json.dumps(manifest, ensure_ascii=True, sort_keys=True)
    assert str(tmp_path) not in serialized
    assert 'ground_truth"' not in serialized
    assert "image_bytes" not in serialized
    selections = cast("list[dict[str, object]]", manifest["selection_manifests"])
    assert [item["evaluation_role"] for item in selections] == [
        "calibration",
        "candidate",
    ]
    assert [item["case_count"] for item in selections] == [3, 1]
    for selection in selections:
        assert validate_ocr_selection_manifest_payload_v1(selection) == selection


def test_development_adapter_is_deterministic(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)

    first = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=tmp_path,
        work_root=work_root,
    )
    second = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=tmp_path,
        work_root=work_root,
    )

    assert first == second
    assert first["adapter_manifest_sha256"] == second["adapter_manifest_sha256"]
    assert captured[0] == captured[1]


def test_development_rejects_holdout_authorization_before_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)
    authorization = tmp_path / "holdout.auth"
    authorization.write_text("private holdout authorization\n", encoding="utf-8")

    with pytest.raises(
        CordV2ParquetAdapterValidationError,
        match="cannot receive holdout authorization",
    ):
        run_cord_v2_parquet_adapter_v1(
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
            holdout_authorization_path=authorization,
        )
    assert not captured


def test_holdout_is_not_authorized_by_adapter01(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)

    with pytest.raises(
        CordV2ParquetAdapterValidationError,
        match="not authorized by ADAPTER01",
    ):
        run_cord_v2_parquet_adapter_v1(
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
            operation="release_holdout_inventory",
        )
    assert not captured


def test_control_manifest_and_worker_result_tampering_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    file_manifest_path = corpus_root / "file_manifest.json"
    file_manifest = json.loads(file_manifest_path.read_text(encoding="utf-8"))
    file_manifest["files"][1]["sha256"] = "0" * 64
    file_manifest_path.write_text(json.dumps(file_manifest), encoding="utf-8")
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)
    with pytest.raises(CordV2ParquetAdapterValidationError):
        run_cord_v2_parquet_adapter_v1(
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
        )
    assert not captured


def test_persisted_adapter_manifest_tampering_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)
    manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=tmp_path,
        work_root=work_root,
    )
    candidates = cast("list[dict[str, object]]", manifest["candidates"])
    candidates[0]["ground_truth_sha256"] = "0" * 64

    with pytest.raises(
        CordV2ParquetAdapterValidationError,
        match="candidate set hash|seal",
    ):
        validate_cord_v2_parquet_adapter_manifest_v1(
            manifest,
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
        )


def test_persisted_resealed_candidate_tampering_fails_worker_reconstruction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus_root, work_root = _write_control_manifests(tmp_path)
    captured: list[dict[str, object]] = []
    _patch_worker(monkeypatch, captured)
    manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=tmp_path,
        work_root=work_root,
        calibration_limit=1,
        candidate_limit=1,
    )
    selections = cast("list[dict[str, object]]", manifest["selection_manifests"])
    selected_refs = {
        cast("str", case["source_case_ref"])
        for selection in selections
        for case in cast("list[dict[str, object]]", selection["cases"])
    }
    candidates = cast("list[dict[str, object]]", manifest["candidates"])
    candidate = next(
        item for item in candidates if cast("str", item["source_case_ref"]) not in selected_refs
    )
    candidate["input_sha256"] = "0" * 64
    manifest["candidate_set_sha256"] = hashlib.sha256(_canonical_bytes(candidates)).hexdigest()
    unsigned = dict(manifest)
    del unsigned["adapter_manifest_sha256"]
    manifest["adapter_manifest_sha256"] = hashlib.sha256(_canonical_bytes(unsigned)).hexdigest()

    with pytest.raises(
        CordV2ParquetAdapterValidationError,
        match="locked worker reconstruction",
    ):
        validate_cord_v2_parquet_adapter_manifest_v1(
            manifest,
            corpus_root=corpus_root,
            external_runtime_root=tmp_path,
            work_root=work_root,
        )


@pytest.mark.auth_local_real
def test_real_external_cord_development_adapter_repeats_deterministically(
    tmp_path: Path,
) -> None:
    corpus_root_raw = os.environ.get("ZEPHYR_P6_Q01_CORD_CORPUS_ROOT")
    runtime_root_raw = os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT")
    if corpus_root_raw is None or runtime_root_raw is None:
        pytest.skip("real CORD adapter proof requires explicit external runtime opt-in")
    work_root = tmp_path / "work"
    work_root.mkdir()

    first = run_cord_v2_parquet_adapter_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )
    second = run_cord_v2_parquet_adapter_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )

    assert first == second
    assert first["candidate_count"] == 900
    assert first["test_holdout_accessed"] is False

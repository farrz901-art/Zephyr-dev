from __future__ import annotations

import hashlib
import inspect
import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_data01 as data01
import zephyr_ingest.testing.kernel_p_phase6_q01_cloud_cord_acquisition as cloud_acquisition
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    Data01ValidationError,
    DatasetEntry,
    RemoteFile,
    remote_manifest_sha256,
)
from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_cord_acquisition import (
    P6_Q01_CLOUD_CORD_FILE_COUNT,
    P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256,
    P6_Q01_CLOUD_CORD_REPOSITORY_ID,
    P6_Q01_CLOUD_CORD_REVISION,
    P6_Q01_CLOUD_CORD_SIZE_BYTES,
    P6Q01CloudCordAcquisitionError,
    acquire_p6_q01_cloud_cord_v2,
    verify_p6_q01_cloud_cord_v2,
)

_REPOSITORY_ROOT = Path(__file__).resolve().parents[5]


def _prepare_synthetic_dataset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[DatasetEntry, bytes]:
    payload = b"synthetic parquet bytes"
    remote_file = RemoteFile(
        path="data/train-00000-of-00001-test.parquet",
        size=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(),
    )
    dataset = replace(
        data01.load_data01_registry().by_id("cord-v2"),
        expected_file_count=1,
        expected_size_bytes=len(payload),
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path="cord/v2/cloud-test",
    )
    repository_marker = tmp_path / "not-the-runtime-root"
    repository_marker.mkdir()
    monkeypatch.setattr(cloud_acquisition.sys, "platform", "linux")
    monkeypatch.setattr(
        cloud_acquisition,
        "DATA01_REPOSITORY_ROOT",
        repository_marker,
    )
    monkeypatch.setattr(cloud_acquisition, "_trusted_cord_dataset", lambda: dataset)
    monkeypatch.setattr(
        cloud_acquisition,
        "verify_huggingface_upstream",
        lambda _dataset, *, timeout_seconds: (remote_file,),
    )
    monkeypatch.setattr(data01, "_validate_cord_acquisition_authority", lambda _dataset: None)

    def _download(*, url: str, target: Path, expected: RemoteFile, timeout_seconds: float) -> None:
        assert P6_Q01_CLOUD_CORD_REVISION in url
        assert expected == remote_file
        assert timeout_seconds == 5
        target.write_bytes(payload)

    monkeypatch.setattr(cloud_acquisition, "_download_cloud_file", _download)
    return dataset, payload


def test_trusted_cloud_cord_identity_reuses_frozen_data01_contract() -> None:
    dataset = cloud_acquisition._trusted_cord_dataset()

    assert dataset.repository_id == P6_Q01_CLOUD_CORD_REPOSITORY_ID
    assert dataset.revision_or_release == P6_Q01_CLOUD_CORD_REVISION
    assert dataset.expected_file_count == P6_Q01_CLOUD_CORD_FILE_COUNT
    assert dataset.expected_size_bytes == P6_Q01_CLOUD_CORD_SIZE_BYTES
    assert dataset.file_manifest_sha256 == P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256
    assert dataset.splits == ("train", "validation", "test")


def test_cloud_acquisition_is_atomic_and_reuses_data01_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset, payload = _prepare_synthetic_dataset(tmp_path, monkeypatch)
    runtime_root = tmp_path / "cloud-corpora"

    verification = acquire_p6_q01_cloud_cord_v2(
        runtime_root=runtime_root,
        timeout_seconds=5,
    )
    destination = runtime_root.joinpath(*dataset.external_relative_path.split("/"))

    assert verification["dataset_id"] == "cord-v2"
    assert verification["file_manifest_sha256"] == dataset.file_manifest_sha256
    assert (destination / "data" / "train-00000-of-00001-test.parquet").read_bytes() == payload
    assert (
        json.loads((destination / "file_manifest.json").read_text(encoding="utf-8"))[
            "file_manifest_sha256"
        ]
        == dataset.file_manifest_sha256
    )
    assert (
        json.loads((destination / "acquisition_manifest.json").read_text(encoding="utf-8"))[
            "revision_or_release"
        ]
        == dataset.revision_or_release
    )
    assert verify_p6_q01_cloud_cord_v2(runtime_root=runtime_root) == verification
    assert not tuple(destination.parent.glob(".cord-v2.cloud-*"))
    assert not (destination.parent / ".cord-v2.cloud-acquisition.lock").exists()


def test_cloud_acquisition_failure_removes_staging_and_never_promotes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset, _ = _prepare_synthetic_dataset(tmp_path, monkeypatch)
    runtime_root = tmp_path / "cloud-corpora"

    def _reject_download(**_kwargs: object) -> None:
        raise P6Q01CloudCordAcquisitionError("injected hash mismatch")

    monkeypatch.setattr(cloud_acquisition, "_download_cloud_file", _reject_download)
    with pytest.raises(P6Q01CloudCordAcquisitionError, match="hash mismatch"):
        acquire_p6_q01_cloud_cord_v2(runtime_root=runtime_root, timeout_seconds=5)

    destination = runtime_root.joinpath(*dataset.external_relative_path.split("/"))
    assert not destination.exists()
    assert not tuple(destination.parent.glob(".cord-v2.cloud-*"))
    assert not (destination.parent / ".cord-v2.cloud-acquisition.lock").exists()


def test_cloud_acquisition_never_removes_another_writer_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset, _ = _prepare_synthetic_dataset(tmp_path, monkeypatch)
    runtime_root = tmp_path / "cloud-corpora"
    destination = runtime_root.joinpath(*dataset.external_relative_path.split("/"))
    destination.parent.mkdir(parents=True)
    lock_path = destination.parent / ".cord-v2.cloud-acquisition.lock"
    lock_path.write_text("other-writer", encoding="utf-8")

    with pytest.raises(P6Q01CloudCordAcquisitionError, match="another cloud CORD acquisition"):
        acquire_p6_q01_cloud_cord_v2(runtime_root=runtime_root, timeout_seconds=5)

    assert lock_path.read_text(encoding="utf-8") == "other-writer"


def test_cloud_verification_rejects_tampered_materialized_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset, _ = _prepare_synthetic_dataset(tmp_path, monkeypatch)
    runtime_root = tmp_path / "cloud-corpora"
    acquire_p6_q01_cloud_cord_v2(runtime_root=runtime_root, timeout_seconds=5)
    selected = runtime_root.joinpath(
        *dataset.external_relative_path.split("/"),
        "data",
        "train-00000-of-00001-test.parquet",
    )
    selected.write_bytes(b"tampered")

    with pytest.raises(P6Q01CloudCordAcquisitionError, match="DATA01 contract"):
        verify_p6_q01_cloud_cord_v2(runtime_root=runtime_root)


def test_cloud_acquisition_rejects_non_linux_runtime_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cloud_acquisition.sys, "platform", "win32")

    with pytest.raises(P6Q01CloudCordAcquisitionError, match="only on a Linux"):
        acquire_p6_q01_cloud_cord_v2(runtime_root=tmp_path, timeout_seconds=5)


def test_windows_data01_guard_is_preserved_and_cloud_path_is_independent() -> None:
    windows_guard = inspect.getsource(data01._validate_external_runtime_root)
    cloud_source = inspect.getsource(cloud_acquisition)

    assert 'if os.name != "nt"' in windows_guard
    assert "authorized only on the Windows E: runtime plane" in windows_guard
    assert "acquire_dataset(" not in cloud_source
    assert "acquire_huggingface_dataset(" not in cloud_source


def test_kaggle_notebook_uses_cloud_acquisition_and_keeps_fixed_boundaries() -> None:
    notebook_path = (
        _REPOSITORY_ROOT / "benchmarks" / "cloud" / "kaggle" / "p6_q01_cord_cloud_proof.ipynb"
    )
    notebook = json.loads(notebook_path.read_text(encoding="utf-8"))
    source = "\n".join(
        "".join(cast("list[str]", cell["source"]))
        for cell in cast("list[dict[str, object]]", notebook["cells"])
    )

    assert "tools/kernel_p_phase6_q01_cloud_cord_acquisition.py" in source
    assert "tools/kernel_p_phase6_data01.py" not in source
    assert "32413e16bbd15d20e4f9dcfb247c8e8154d823c6" in source
    assert P6_Q01_CLOUD_CORD_REVISION in source
    assert P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256 in source
    assert '"ZEPHYR_CLOUD_BENCHMARK_NETWORK": "disabled"' in source
    assert "env=uv_env" in source


def test_cloud_acquisition_cli_rejects_without_traceback(tmp_path: Path) -> None:
    tool = _REPOSITORY_ROOT / "tools" / "kernel_p_phase6_q01_cloud_cord_acquisition.py"
    result = subprocess.run(
        [sys.executable, str(tool), "verify", "--runtime-root", str(tmp_path)],
        cwd=_REPOSITORY_ROOT,
        capture_output=True,
        check=False,
        text=True,
        timeout=30,
    )

    assert result.returncode == 2
    assert result.stdout == ""
    assert result.stderr == "p6_q01_cloud_cord_acquisition_rejected\n"
    assert "Traceback" not in result.stderr


def test_read_only_materialized_verifier_rejects_missing_directory(tmp_path: Path) -> None:
    dataset = data01.load_data01_registry().by_id("cord-v2")
    with pytest.raises(Data01ValidationError, match="missing or not a regular directory"):
        data01.verify_materialized_dataset_at_path_v1(
            dataset,
            destination=tmp_path / "missing",
        )

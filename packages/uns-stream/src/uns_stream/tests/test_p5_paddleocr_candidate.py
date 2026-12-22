from __future__ import annotations

import json
import subprocess
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import cast

import pytest

import uns_stream.paddleocr_candidate as candidate
from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PADDLEOCR_V5_MODEL_ROOT_ENV,
    PaddleOcrV5Adapter,
    PaddleOcrV5DependencyMissingError,
    PaddleOcrV5ExecutionError,
    PaddleOcrV5ModelAssetsMissingError,
    PaddleOcrV5ModelAssetsValidationError,
    PaddleOcrV5TimeoutError,
    probe_paddleocr_v5_dependency_v1,
    resolve_paddleocr_v5_model_root_v1,
    validate_paddleocr_v5_model_assets_v1,
    write_paddleocr_v5_model_manifest_v1,
)


def _model_root(tmp_path: Path) -> Path:
    root = tmp_path / "runtime" / "models" / "paddleocr" / "ppocrv5"
    (root / "server-det").mkdir(parents=True)
    (root / "server-rec").mkdir(parents=True)
    (root / "server-det" / "inference.pdmodel").write_bytes(b"det-v5")
    (root / "server-rec" / "inference.pdmodel").write_bytes(b"rec-v5")
    return root


def test_model_assets_require_explicit_absolute_root_and_no_fallback(tmp_path: Path) -> None:
    with pytest.raises(PaddleOcrV5ModelAssetsMissingError, match="must be configured"):
        resolve_paddleocr_v5_model_root_v1(None, environ={})
    with pytest.raises(PaddleOcrV5ModelAssetsValidationError, match="absolute"):
        resolve_paddleocr_v5_model_root_v1(Path("relative/models"), environ={})

    root = _model_root(tmp_path)
    assert (
        resolve_paddleocr_v5_model_root_v1(
            None,
            environ={PADDLEOCR_V5_MODEL_ROOT_ENV: str(root)},
        )
        == root.resolve()
    )


def test_model_manifest_binds_exact_profile_and_tree_hashes(tmp_path: Path) -> None:
    root = _model_root(tmp_path)
    manifest_path = write_paddleocr_v5_model_manifest_v1(root)

    assets = validate_paddleocr_v5_model_assets_v1(root)
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert assets.model_root == root.resolve()
    assert payload["profile"] == "ppocrv5-server-cpu-offline"
    assert payload["paddleocr_version"] == "3.5.0"
    assert payload["paddlepaddle_version"] == "3.3.1"
    assert payload["download_performed_by_runtime"] is False
    assert len(assets.detection_tree_sha256) == 64
    assert len(assets.recognition_tree_sha256) == 64


def test_model_manifest_rejects_tampered_assets(tmp_path: Path) -> None:
    root = _model_root(tmp_path)
    write_paddleocr_v5_model_manifest_v1(root)
    (root / "server-rec" / "inference.pdmodel").write_bytes(b"tampered")

    with pytest.raises(PaddleOcrV5ModelAssetsValidationError, match="hash"):
        validate_paddleocr_v5_model_assets_v1(root)


def test_dependency_probe_requires_exact_registered_distribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _accepted_version(name: str) -> str:
        return {"paddleocr": "3.5.0", "paddlepaddle": "3.3.1"}[name]

    def _wrong_version(name: str) -> str:
        return {"paddleocr": "3.5.0", "paddlepaddle": "3.2.0"}[name]

    monkeypatch.setattr(candidate, "version", _accepted_version)
    assert probe_paddleocr_v5_dependency_v1() == "3.5.0"

    monkeypatch.setattr(candidate, "version", _wrong_version)
    with pytest.raises(PaddleOcrV5DependencyMissingError, match="registered version"):
        probe_paddleocr_v5_dependency_v1()


def test_dependency_probe_fails_closed_when_runtime_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _missing(_name: str) -> str:
        raise PackageNotFoundError("missing")

    monkeypatch.setattr(candidate, "version", _missing)
    with pytest.raises(PaddleOcrV5DependencyMissingError, match="not installed"):
        probe_paddleocr_v5_dependency_v1()


def test_adapter_normalizes_worker_output_without_exposing_stderr(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _model_root(tmp_path)
    write_paddleocr_v5_model_manifest_v1(root)
    assets = validate_paddleocr_v5_model_assets_v1(root)
    worker_payload = {
        "ok": True,
        "blocks": [
            {
                "text": "candidate text",
                "confidence": 0.875,
                "polygon": [[0, 0], [8, 0], [8, 4], [0, 4]],
            }
        ],
    }

    monkeypatch.setenv("ZEPHYR_TEST_TOKEN", "must-not-reach-worker")
    monkeypatch.setenv("PYTHONPATH", "must-not-control-worker-imports")

    def _run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        command = cast("list[str]", args[0])
        result_path = Path(command[command.index("--result-path") + 1])
        result_path.write_bytes(json.dumps(worker_payload).encode("utf-8"))
        environment = cast("dict[str, str]", kwargs["env"])
        assert "ZEPHYR_TEST_TOKEN" not in environment
        assert "PYTHONPATH" not in environment
        assert environment["PADDLE_PDX_DISABLE_MODEL_SOURCE_CHECK"] == "True"
        assert environment["HOME"] == str((tmp_path / "temp").resolve())
        assert environment["LOCALAPPDATA"] == str((tmp_path / "temp").resolve())
        assert kwargs["stdout"] == subprocess.DEVNULL
        assert kwargs["stderr"] == subprocess.DEVNULL
        return subprocess.CompletedProcess(
            args=("worker",),
            returncode=0,
            stdout=b"",
            stderr=b"",
        )

    monkeypatch.setattr(candidate.subprocess, "run", _run)
    result = PaddleOcrV5Adapter(assets=assets, temp_root=tmp_path / "temp").invoke(
        b"image",
        timeout_ms=1000,
        max_input_bytes=1024,
        max_blocks=4,
        max_text_chars=100,
        max_output_bytes=4096,
    )

    assert result.blocks[0].text == "candidate text"
    assert result.blocks[0].polygon == ((0, 0), (8, 0), (8, 4), (0, 4))
    assert len(result.raw_output_sha256) == 64


def test_adapter_maps_subprocess_timeout_to_bounded_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _model_root(tmp_path)
    write_paddleocr_v5_model_manifest_v1(root)
    assets = validate_paddleocr_v5_model_assets_v1(root)

    def _timeout(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        del args, kwargs
        raise subprocess.TimeoutExpired(cmd="worker", timeout=0.1)

    monkeypatch.setattr(candidate.subprocess, "run", _timeout)
    with pytest.raises(PaddleOcrV5TimeoutError, match="timed out"):
        PaddleOcrV5Adapter(assets=assets, temp_root=tmp_path / "temp").invoke(
            b"image",
            timeout_ms=100,
            max_input_bytes=1024,
            max_blocks=4,
            max_text_chars=100,
            max_output_bytes=4096,
        )


def test_adapter_rejects_oversized_worker_result_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _model_root(tmp_path)
    write_paddleocr_v5_model_manifest_v1(root)
    assets = validate_paddleocr_v5_model_assets_v1(root)

    def _run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        del kwargs
        command = cast("list[str]", args[0])
        result_path = Path(command[command.index("--result-path") + 1])
        result_path.write_bytes(b"x" * 65)
        return subprocess.CompletedProcess(args=("worker",), returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(candidate.subprocess, "run", _run)
    with pytest.raises(PaddleOcrV5ExecutionError, match="max_output_bytes"):
        PaddleOcrV5Adapter(assets=assets, temp_root=tmp_path / "temp").invoke(
            b"image",
            timeout_ms=1000,
            max_input_bytes=1024,
            max_blocks=4,
            max_text_chars=100,
            max_output_bytes=64,
        )


def test_approved_model_tree_hashes_are_explicit() -> None:
    assert PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256 == (
        "e453e7d4ad030f3c2aead276c8d5945e37d095f8181baf756a5e3478099f2d04"
    )
    assert PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256 == (
        "90b783a27472aab69d9b13b057feb39455fb5c090a006c68deb91de74e8868c3"
    )


def test_module_has_no_model_downloader_or_repository_fallback() -> None:
    exported = set(candidate.__all__)
    source = Path(candidate.__file__).read_text(encoding="utf-8")

    assert not any("download" in name.lower() for name in exported)
    assert ".tmp/paddleocr" not in source.replace("\\", "/")
    assert 'env.get("LOCALAPPDATA")' not in source
    assert 'os.environ.get("LOCALAPPDATA")' not in source

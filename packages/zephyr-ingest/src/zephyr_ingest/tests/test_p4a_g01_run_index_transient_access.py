from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest

from zephyr_core import ErrorCode, ZephyrError
from zephyr_ingest._internal import run_index


def _read_with_retry() -> Callable[[Path], str]:
    return cast(
        "Callable[[Path], str]",
        getattr(run_index, "_read_text_with_transient_access_retry"),
    )


def _retry_delays() -> tuple[float, ...]:
    return cast(
        "tuple[float, ...]",
        getattr(run_index, "_PACKAGE_MANIFEST_READ_RETRY_DELAYS_SECONDS"),
    )


def _load_manifest_if_available() -> Callable[[Path], object | None]:
    return cast(
        "Callable[[Path], object | None]",
        getattr(run_index, "_load_manifest_if_available"),
    )


def _write_discovered_manifest(tmp_path: Path, content: str) -> Path:
    out_root = tmp_path / "out"
    package_dir = out_root / "package"
    package_dir.mkdir(parents=True)
    (package_dir / "package_manifest.json").write_text(content, encoding="utf-8")
    return out_root


def test_manifest_read_retries_transient_access_denials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path = tmp_path / "package_manifest.json"
    attempts = 0
    sleep_calls: list[float] = []

    def _read_text(
        path: Path,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        del errors
        nonlocal attempts
        assert path == manifest_path
        assert encoding == "utf-8"
        attempts += 1
        if attempts < 3:
            raise PermissionError(13, "injected transient manifest access denial", str(path))
        return '{"ready":true}\n'

    monkeypatch.setattr(Path, "read_text", _read_text)
    monkeypatch.setattr(run_index.time, "sleep", sleep_calls.append)

    assert _read_with_retry()(manifest_path) == '{"ready":true}\n'
    assert attempts == 3
    assert sleep_calls == list(_retry_delays()[:2])


def test_manifest_read_reraises_access_denial_after_bounded_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path = tmp_path / "package_manifest.json"
    denial = PermissionError(13, "persistent manifest access denial", str(manifest_path))
    attempts = 0
    sleep_calls: list[float] = []

    def _read_text(
        path: Path,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        del errors
        nonlocal attempts
        assert path == manifest_path
        assert encoding == "utf-8"
        attempts += 1
        raise denial

    monkeypatch.setattr(Path, "read_text", _read_text)
    monkeypatch.setattr(run_index.time, "sleep", sleep_calls.append)

    with pytest.raises(PermissionError) as captured:
        _read_with_retry()(manifest_path)

    assert captured.value is denial
    assert attempts == len(_retry_delays()) + 1
    assert sleep_calls == list(_retry_delays())


def test_manifest_read_does_not_retry_unrelated_io_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path = tmp_path / "package_manifest.json"
    failure = OSError("unrelated manifest read failure")
    attempts = 0
    sleep_calls: list[float] = []

    def _read_text(
        path: Path,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        del errors
        nonlocal attempts
        assert path == manifest_path
        assert encoding == "utf-8"
        attempts += 1
        raise failure

    monkeypatch.setattr(Path, "read_text", _read_text)
    monkeypatch.setattr(run_index.time, "sleep", sleep_calls.append)

    with pytest.raises(OSError) as captured:
        _read_with_retry()(manifest_path)

    assert captured.value is failure
    assert attempts == 1
    assert sleep_calls == []


def test_manifest_discovery_treats_disappearing_path_as_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path = tmp_path / "package_manifest.json"
    sleep_calls: list[float] = []

    def _read_text(
        path: Path,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        del errors
        assert path == manifest_path
        assert encoding == "utf-8"
        raise FileNotFoundError(2, "injected manifest disappearance", str(path))

    monkeypatch.setattr(Path, "read_text", _read_text)
    monkeypatch.setattr(run_index.time, "sleep", sleep_calls.append)

    assert _load_manifest_if_available()(manifest_path) is None
    assert sleep_calls == []


@pytest.mark.parametrize("content", ["[]\n", "null\n", '"manifest"\n'])
def test_run_index_rejects_existing_non_object_package_manifest(
    tmp_path: Path,
    content: str,
) -> None:
    out_root = _write_discovered_manifest(tmp_path, content)

    with pytest.raises(ZephyrError) as captured:
        run_index.refresh_run_index_for_run(out_root=out_root, run_id="run-hf02")

    assert captured.value.code == ErrorCode.DELIVERY_INVALID_PAYLOAD
    assert captured.value.details == {
        "manifest_path": str(out_root / "package" / "package_manifest.json")
    }


def test_run_index_rejects_existing_malformed_package_manifest(tmp_path: Path) -> None:
    out_root = _write_discovered_manifest(tmp_path, "{\n")

    with pytest.raises(json.JSONDecodeError):
        run_index.refresh_run_index_for_run(out_root=out_root, run_id="run-hf02")


def test_run_index_rejects_existing_contract_invalid_package_manifest(tmp_path: Path) -> None:
    out_root = _write_discovered_manifest(tmp_path, "{}\n")

    with pytest.raises(ValueError, match="schema_version must be 1"):
        run_index.refresh_run_index_for_run(out_root=out_root, run_id="run-hf02")

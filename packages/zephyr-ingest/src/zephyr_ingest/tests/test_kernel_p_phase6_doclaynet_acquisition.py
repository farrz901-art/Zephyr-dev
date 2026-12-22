from __future__ import annotations

import hashlib
import io
import json
import os
import urllib.error
import zipfile
from collections.abc import Callable
from dataclasses import replace
from email.message import Message
from http.client import IncompleteRead
from pathlib import Path
from typing import BinaryIO, cast
from urllib.request import Request

import pytest

from zephyr_ingest.testing import kernel_p_phase6_data01 as data01
from zephyr_ingest.testing import kernel_p_phase6_doclaynet_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    ArchiveLimits,
    Data01ValidationError,
    DatasetEntry,
    RemoteFile,
    load_data01_registry,
    remote_manifest_sha256,
)
from zephyr_ingest.testing.kernel_p_phase6_doclaynet_acquisition import (
    DocLayNetUpstreamObservation,
    acquire_doclaynet_selected_dataset_v1,
    bootstrap_doclaynet_checksum_candidate_v1,
    download_doclaynet_part_v1,
    hash_doclaynet_archive_identity_v1,
    observe_doclaynet_upstream_v1,
)

_LIMITS = ArchiveLimits(
    max_member_count=100,
    max_member_bytes=1024 * 1024,
    max_total_uncompressed_bytes=8 * 1024 * 1024,
    max_compression_ratio=100.0,
)


def _png(label: str) -> bytes:
    return b"\x89PNG\r\n\x1a\n" + label.encode("ascii")


def _coco(*, image_id: int, filename: str) -> bytes:
    return json.dumps(
        {
            "annotations": [{"id": image_id, "image_id": image_id}],
            "images": [
                {
                    "file_name": filename,
                    "height": 1025,
                    "id": image_id,
                    "width": 1025,
                }
            ],
        },
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _archive_bytes(*, omit_test_png: bool = False, unsafe_member: bool = False) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, mode="w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr("COCO/val.json", _coco(image_id=1, filename="val.png"))
        archive.writestr("COCO/test.json", _coco(image_id=2, filename="test.png"))
        archive.writestr("COCO/train.json", _coco(image_id=3, filename="train.png"))
        archive.writestr("PNG/val.png", _png("validation"))
        if not omit_test_png:
            archive.writestr("PNG/test.png", _png("test"))
        archive.writestr("PNG/train.png", _png("train"))
        archive.writestr("PNG/unreferenced.png", _png("unreferenced"))
        if unsafe_member:
            archive.writestr("../escape.txt", b"escape")
    return stream.getvalue()


def _multipart_etag(parts: tuple[bytes, ...]) -> str:
    digests = [
        hashlib.md5(part, usedforsecurity=False).digest()  # noqa: S324
        for part in parts
    ]
    aggregate = hashlib.md5(b"".join(digests), usedforsecurity=False).hexdigest()  # noqa: S324
    return f"{aggregate}-{len(parts)}"


def _observation(payload: bytes, *, part_size: int) -> DocLayNetUpstreamObservation:
    parts = tuple(
        payload[offset : offset + part_size] for offset in range(0, len(payload), part_size)
    )
    return DocLayNetUpstreamObservation(
        archive_url="https://example.test/DocLayNet_core.zip",
        archive_name="DocLayNet_core.zip",
        content_length=len(payload),
        source_etag=_multipart_etag(parts),
        last_modified="Tue, 02 Aug 2022 16:12:13 GMT",
        multipart_part_count=len(parts),
        multipart_part_size_bytes=part_size,
        final_part_size_bytes=len(parts[-1]),
    )


def _ready_dataset(payload: bytes, observation: DocLayNetUpstreamObservation):
    dataset = load_data01_registry().by_id("doclaynet")
    sha256 = hashlib.sha256(payload).hexdigest()
    archive_file = RemoteFile(
        path="DocLayNet_core.zip",
        size=len(payload),
        sha256=sha256,
    )
    return replace(
        dataset,
        acquisition_status="preflight_ready",
        preflight_blockers=(),
        expected_file_count=1,
        expected_size_bytes=len(payload),
        file_manifest_sha256=remote_manifest_sha256((archive_file,)),
        external_relative_path="doclaynet/test-selected",
        manifest_source=replace(
            dataset.manifest_source,
            archive_url=observation.archive_url,
            archive_sha256=sha256,
            source_etag=observation.source_etag,
            archive_limits=_LIMITS,
        ),
    )


def _bootstrap_dataset() -> DatasetEntry:
    dataset = load_data01_registry().by_id("doclaynet")
    return replace(
        dataset,
        acquisition_status="blocked_missing_upstream_checksum",
        preflight_blockers=("checksum bootstrap pending",),
        manifest_source=replace(dataset.manifest_source, archive_sha256=None),
    )


class _FakeResponse:
    def __init__(
        self,
        payload: bytes,
        *,
        url: str,
        headers: dict[str, str],
        status: int,
    ) -> None:
        self._stream = io.BytesIO(payload)
        self._url = url
        self.headers = Message()
        for key, value in headers.items():
            self.headers[key] = value
        self.status = status

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def geturl(self) -> str:
        return self._url

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)


def _runtime_root_passthrough(runtime_root: Path) -> Path:
    return runtime_root


def _allow_synthetic_doclaynet_dataset(
    dataset: DatasetEntry,
    *,
    require_sha256: bool,
) -> None:
    del dataset, require_sha256


def _allow_synthetic_acquisition(
    dataset: DatasetEntry,
    *,
    restricted_terms_decision_sha256: str | None = None,
) -> None:
    del dataset, restricted_terms_decision_sha256


def _allow_synthetic_source_binding(dataset: DatasetEntry) -> None:
    del dataset


def test_observation_binds_size_etag_and_multipart_topology(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataset = _bootstrap_dataset()
    source = dataset.manifest_source
    assert source.archive_url is not None
    assert source.source_etag is not None
    expected_size = cast("int", dataset.expected_size_bytes)
    values = iter(
        (
            (expected_size, source.source_etag, "official-time", 448),
            (67_043_328, source.source_etag, "official-time", 448),
            (43_716_034, source.source_etag, "official-time", 448),
        )
    )

    def fake_head(
        url: str,
        *,
        timeout_seconds: float,
        expected_archive_url: str,
        expected_status: int,
    ) -> tuple[int, str, str, int | None]:
        del url, timeout_seconds, expected_archive_url, expected_status
        return next(values)

    monkeypatch.setattr(acquisition, "_head", fake_head)

    observation = observe_doclaynet_upstream_v1(dataset)

    assert observation.multipart_part_count == 448
    assert observation.multipart_part_size_bytes == 67_043_328
    assert observation.final_part_size_bytes == 43_716_034


def test_observation_rejects_etag_or_part_topology_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataset = _bootstrap_dataset()
    source = dataset.manifest_source
    assert source.source_etag is not None
    expected_size = cast("int", dataset.expected_size_bytes)
    values = iter(
        (
            (expected_size, source.source_etag, "official-time", 448),
            (67_043_328, source.source_etag, "official-time", 448),
            (1, source.source_etag, "official-time", 448),
        )
    )

    def fake_head(
        url: str,
        *,
        timeout_seconds: float,
        expected_archive_url: str,
        expected_status: int,
    ) -> tuple[int, str, str, int | None]:
        del url, timeout_seconds, expected_archive_url, expected_status
        return next(values)

    monkeypatch.setattr(acquisition, "_head", fake_head)

    with pytest.raises(Data01ValidationError, match="sizes do not match"):
        observe_doclaynet_upstream_v1(dataset)


def test_observation_accepts_only_exact_part_queries_and_head_statuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataset = _bootstrap_dataset()
    source = dataset.manifest_source
    assert source.archive_url is not None
    assert source.source_etag is not None
    expected_size = cast("int", dataset.expected_size_bytes)
    requested_urls: list[str] = []

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        del timeout
        typed_request = cast("Request", request)
        requested_urls.append(typed_request.full_url)
        query = typed_request.full_url.partition("?")[2]
        if not query:
            size = expected_size
            status = 200
        elif query == "partNumber=1":
            size = 67_043_328
            status = 206
        elif query == "partNumber=448":
            size = 43_716_034
            status = 206
        else:
            raise AssertionError(f"unexpected DocLayNet query: {query}")
        return _FakeResponse(
            b"",
            url=typed_request.full_url,
            status=status,
            headers={
                "Content-Length": str(size),
                "ETag": f'"{source.source_etag}"',
                "Last-Modified": "Tue, 02 Aug 2022 16:12:13 GMT",
                "x-amz-mp-parts-count": "448",
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)

    observation = observe_doclaynet_upstream_v1(dataset)

    assert observation.content_length == expected_size
    assert requested_urls == [
        source.archive_url,
        f"{source.archive_url}?partNumber=1",
        f"{source.archive_url}?partNumber=448",
    ]


def test_observation_rejects_part_head_without_http_206(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataset = load_data01_registry().by_id("doclaynet")
    source = dataset.manifest_source
    assert source.archive_url is not None
    assert source.source_etag is not None
    expected_size = cast("int", dataset.expected_size_bytes)

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        del timeout
        typed_request = cast("Request", request)
        is_part = "partNumber=" in typed_request.full_url
        return _FakeResponse(
            b"",
            url=typed_request.full_url,
            status=200,
            headers={
                "Content-Length": str(67_043_328 if is_part else expected_size),
                "ETag": f'"{source.source_etag}"',
                "Last-Modified": "Tue, 02 Aug 2022 16:12:13 GMT",
                "x-amz-mp-parts-count": "448",
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)

    with pytest.raises(Data01ValidationError, match="HTTP 206"):
        observe_doclaynet_upstream_v1(dataset)


def test_ranged_part_download_resumes_and_checks_response_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcdefgh"
    observation = _observation(payload, part_size=4)
    target = tmp_path / "0001.part"
    target.write_bytes(b"ab")
    captured_range: str | None = None

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        nonlocal captured_range
        del timeout
        headers = cast("Request", request).headers
        captured_range = headers["Range"]
        return _FakeResponse(
            b"cd",
            url=observation.archive_url,
            status=206,
            headers={
                "Content-Length": "2",
                "Content-Range": f"bytes 2-3/{len(payload)}",
                "ETag": f'"{observation.source_etag}"',
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)
    download_doclaynet_part_v1(
        observation=observation,
        index=1,
        target=target,
        timeout_seconds=1.0,
    )

    assert captured_range == "bytes=2-3"
    assert target.read_bytes() == b"abcd"


def test_ranged_part_download_rejects_redirect_to_other_object(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcd"
    observation = _observation(payload, part_size=4)
    target = tmp_path / "0001.part"

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        del request, timeout
        return _FakeResponse(
            payload,
            url="https://example.test/other.zip",
            status=206,
            headers={
                "Content-Length": str(len(payload)),
                "Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                "ETag": f'"{observation.source_etag}"',
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)

    with pytest.raises(Data01ValidationError, match="redirected outside"):
        download_doclaynet_part_v1(
            observation=observation,
            index=1,
            target=target,
            timeout_seconds=1.0,
            retry_delay_seconds=0.0,
        )

    assert not target.exists()


def test_ranged_part_download_retries_transient_transport_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcd"
    observation = _observation(payload, part_size=4)
    target = tmp_path / "0001.part"
    attempts = 0

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        nonlocal attempts
        del request, timeout
        attempts += 1
        if attempts == 1:
            raise urllib.error.URLError("transient")
        return _FakeResponse(
            payload,
            url=observation.archive_url,
            status=206,
            headers={
                "Content-Length": str(len(payload)),
                "Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                "ETag": f'"{observation.source_etag}"',
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)
    download_doclaynet_part_v1(
        observation=observation,
        index=1,
        target=target,
        timeout_seconds=1.0,
        retry_delay_seconds=0.0,
    )

    assert attempts == 2
    assert target.read_bytes() == payload


def test_ranged_part_download_retries_incomplete_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcd"
    observation = _observation(payload, part_size=4)
    target = tmp_path / "0001.part"
    attempts = 0

    class _IncompleteResponse(_FakeResponse):
        def read(self, size: int = -1) -> bytes:
            del size
            raise IncompleteRead(b"", len(payload))

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        nonlocal attempts
        del request, timeout
        attempts += 1
        response_type = _IncompleteResponse if attempts == 1 else _FakeResponse
        return response_type(
            payload,
            url=observation.archive_url,
            status=206,
            headers={
                "Content-Length": str(len(payload)),
                "Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                "ETag": f'"{observation.source_etag}"',
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)
    download_doclaynet_part_v1(
        observation=observation,
        index=1,
        target=target,
        timeout_seconds=1.0,
        retry_delay_seconds=0.0,
    )

    assert attempts == 2
    assert target.read_bytes() == payload


def test_ranged_part_download_resumes_zero_byte_interrupted_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcd"
    observation = _observation(payload, part_size=4)
    target = tmp_path / "0001.part"
    target.touch()

    def fake_urlopen(request: object, *, timeout: float) -> _FakeResponse:
        del request, timeout
        return _FakeResponse(
            payload,
            url=observation.archive_url,
            status=206,
            headers={
                "Content-Length": str(len(payload)),
                "Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                "ETag": f'"{observation.source_etag}"',
            },
        )

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", fake_urlopen)
    download_doclaynet_part_v1(
        observation=observation,
        index=1,
        target=target,
        timeout_seconds=1.0,
        retry_delay_seconds=0.0,
    )

    assert target.read_bytes() == payload


def test_archive_identity_recomputes_sha256_and_official_multipart_etag(
    tmp_path: Path,
) -> None:
    payload = b"abcdefghijkl"
    observation = _observation(payload, part_size=5)
    archive = tmp_path / "archive.zip"
    archive.write_bytes(payload)

    size, sha256, etag = hash_doclaynet_archive_identity_v1(
        archive,
        observation=observation,
    )

    assert size == len(payload)
    assert sha256 == hashlib.sha256(payload).hexdigest()
    assert etag == observation.source_etag


def test_checksum_bootstrap_is_resumable_canonical_and_cleans_parts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcdefghijkl"
    observation = _observation(payload, part_size=5)
    dataset = _bootstrap_dataset()
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(
        acquisition,
        "observe_doclaynet_upstream_v1",
        fake_observe,
    )

    def fake_download_part(
        *,
        observation: DocLayNetUpstreamObservation,
        index: int,
        target: Path,
        timeout_seconds: float,
    ) -> None:
        del timeout_seconds
        start = (index - 1) * observation.multipart_part_size_bytes
        target.write_bytes(payload[start : start + observation.part_size(index)])

    monkeypatch.setattr(acquisition, "download_doclaynet_part_v1", fake_download_part)
    result = bootstrap_doclaynet_checksum_candidate_v1(
        dataset,
        runtime_root=tmp_path,
        max_workers=2,
    )

    assert result.archive_path.read_bytes() == payload
    assert result.archive_sha256 == hashlib.sha256(payload).hexdigest()
    assert result.recomputed_source_etag == observation.source_etag
    manifest_bytes = result.manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    canonical = (json.dumps(manifest, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode(
        "utf-8"
    )
    assert manifest_bytes == canonical
    assert manifest["upstream_published_sha256"] is None
    assert not (result.archive_path.parent / "parts").exists()
    repeated = bootstrap_doclaynet_checksum_candidate_v1(
        dataset,
        runtime_root=tmp_path,
        max_workers=2,
    )
    assert repeated.archive_sha256 == result.archive_sha256
    assert repeated.manifest_path.read_bytes() == manifest_bytes

    manifest["unexpected"] = "tampered"
    result.manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(Data01ValidationError, match="does not match the archive"):
        bootstrap_doclaynet_checksum_candidate_v1(
            dataset,
            runtime_root=tmp_path,
            max_workers=2,
        )


def test_checksum_bootstrap_rejects_download_that_misses_pinned_sha(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcdefghijkl"
    observation = _observation(payload, part_size=5)
    dataset = replace(
        _ready_dataset(payload, observation),
        manifest_source=replace(
            _ready_dataset(payload, observation).manifest_source,
            archive_sha256="0" * 64,
        ),
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    def fake_download_part(
        *,
        observation: DocLayNetUpstreamObservation,
        index: int,
        target: Path,
        timeout_seconds: float,
    ) -> None:
        del timeout_seconds
        start = (index - 1) * observation.multipart_part_size_bytes
        target.write_bytes(payload[start : start + observation.part_size(index)])

    monkeypatch.setattr(acquisition, "observe_doclaynet_upstream_v1", fake_observe)
    monkeypatch.setattr(acquisition, "download_doclaynet_part_v1", fake_download_part)

    with pytest.raises(Data01ValidationError, match="does not match the pinned value"):
        bootstrap_doclaynet_checksum_candidate_v1(
            dataset,
            runtime_root=tmp_path,
            max_workers=2,
        )


def test_existing_candidate_rejects_unknown_quarantine_part_before_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcdefghijkl"
    observation = _observation(payload, part_size=5)
    dataset = _bootstrap_dataset()
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(acquisition, "observe_doclaynet_upstream_v1", fake_observe)
    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    parts = quarantine / "parts"
    parts.mkdir(parents=True)
    (quarantine / "DocLayNet_core.zip.candidate").write_bytes(payload)
    unknown = parts / "unknown.bin"
    unknown.write_bytes(b"do-not-delete")

    with pytest.raises(Data01ValidationError, match="unexpected.*unknown.bin"):
        bootstrap_doclaynet_checksum_candidate_v1(
            dataset,
            runtime_root=tmp_path,
            max_workers=2,
        )

    assert unknown.read_bytes() == b"do-not-delete"


def test_checksum_bootstrap_rejects_multipart_identity_mismatch_without_candidate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"abcdefghijkl"
    observation = _observation(payload, part_size=5)
    dataset = _bootstrap_dataset()
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(
        acquisition,
        "observe_doclaynet_upstream_v1",
        fake_observe,
    )

    def fake_download_part(
        *,
        observation: DocLayNetUpstreamObservation,
        index: int,
        target: Path,
        timeout_seconds: float,
    ) -> None:
        del timeout_seconds
        start = (index - 1) * observation.multipart_part_size_bytes
        part = payload[start : start + observation.part_size(index)]
        target.write_bytes(b"X" + part[1:] if index == 2 else part)

    monkeypatch.setattr(acquisition, "download_doclaynet_part_v1", fake_download_part)
    with pytest.raises(Data01ValidationError, match="multipart identity"):
        bootstrap_doclaynet_checksum_candidate_v1(
            dataset,
            runtime_root=tmp_path,
            max_workers=2,
        )

    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    assert not (quarantine / "DocLayNet_core.zip.candidate").exists()
    assert not (quarantine / ".DocLayNet_core.zip.assembling").exists()


def test_selected_acquisition_extracts_only_validation_and_test_and_writes_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _archive_bytes()
    observation = _observation(payload, part_size=max(1, len(payload) // 3))
    dataset = _ready_dataset(payload, observation)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )
    monkeypatch.setattr(
        data01,
        "validate_doclaynet_source_binding_v1",
        _allow_synthetic_source_binding,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(
        acquisition,
        "observe_doclaynet_upstream_v1",
        fake_observe,
    )

    downloaded_parts: list[int] = []

    def fake_download_part(
        *,
        observation: DocLayNetUpstreamObservation,
        index: int,
        target: Path,
        timeout_seconds: float,
    ) -> None:
        del timeout_seconds
        downloaded_parts.append(index)
        start = (index - 1) * observation.multipart_part_size_bytes
        target.write_bytes(payload[start : start + observation.part_size(index)])

    monkeypatch.setattr(acquisition, "download_doclaynet_part_v1", fake_download_part)

    result = acquire_doclaynet_selected_dataset_v1(
        dataset,
        runtime_root=tmp_path,
    )

    selected = result.destination / "selected"
    assert (selected / "COCO" / "val.json").is_file()
    assert (selected / "COCO" / "test.json").is_file()
    assert (selected / "PNG" / "val.png").is_file()
    assert (selected / "PNG" / "test.png").is_file()
    assert not (selected / "COCO" / "train.json").exists()
    assert not (selected / "PNG" / "train.png").exists()
    assert not (selected / "PNG" / "unreferenced.png").exists()
    assert len(result.selection.selected_images) == 2
    assert (result.destination / "evidence" / "doclaynet_selection.json").is_file()
    assert (result.destination / "evidence" / "selected_file_manifest.json").is_file()
    manifest = json.loads((result.destination / "acquisition_manifest.json").read_bytes())
    closure = cast("dict[str, object]", manifest["doclaynet_selected_closure"])
    assert closure["train_extracted"] is False
    assert closure["selected_splits"] == ["validation", "test"]
    assert result.verified_archive_path.name.endswith(".verified")
    assert downloaded_parts == list(range(1, observation.multipart_part_count + 1))


@pytest.mark.parametrize("drift_kind", ["archive-content", "archive-path"])
def test_selected_acquisition_rejects_verified_archive_drift_before_promotion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    drift_kind: str,
) -> None:
    payload = _archive_bytes()
    observation = _observation(payload, part_size=max(1, len(payload) // 3))
    dataset = _ready_dataset(payload, observation)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )
    monkeypatch.setattr(
        data01,
        "validate_doclaynet_source_binding_v1",
        _allow_synthetic_source_binding,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(acquisition, "observe_doclaynet_upstream_v1", fake_observe)
    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    quarantine.mkdir(parents=True)
    (quarantine / "DocLayNet_core.zip.verified").write_bytes(payload)

    if drift_kind == "archive-content":
        hash_calls = 0

        def drift_second_hash(
            stream: BinaryIO,
            *,
            observation: DocLayNetUpstreamObservation,
        ) -> tuple[int, str, str]:
            nonlocal hash_calls
            hash_calls += 1
            stream.seek(0)
            identity = (
                len(stream.read()),
                hashlib.sha256(payload).hexdigest(),
                observation.source_etag,
            )
            if hash_calls == 2:
                return identity[0], "0" * 64, identity[2]
            return identity

        monkeypatch.setattr(
            acquisition,
            "_hash_doclaynet_archive_stream_identity_v1",
            drift_second_hash,
        )
        expected_message = "changed during selected extraction"
    else:
        path_check_calls = 0

        def drift_second_path_check(archive_path: Path, stream: BinaryIO) -> None:
            nonlocal path_check_calls
            del archive_path, stream
            path_check_calls += 1
            if path_check_calls == 2:
                raise Data01ValidationError("DocLayNet verified archive path identity drifted")

        monkeypatch.setattr(
            acquisition,
            "_assert_open_archive_path_identity",
            drift_second_path_check,
        )
        expected_message = "path identity drifted"

    with pytest.raises(Data01ValidationError, match=expected_message):
        acquire_doclaynet_selected_dataset_v1(dataset, runtime_root=tmp_path)

    assert not (tmp_path / "doclaynet" / "test-selected").exists()
    assert not tuple((tmp_path / "doclaynet").glob(".doclaynet-selected-data01-*"))


def test_selected_acquisition_holds_stable_archive_during_real_path_swap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _archive_bytes()
    observation = _observation(payload, part_size=max(1, len(payload) // 3))
    dataset = _ready_dataset(payload, observation)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )
    monkeypatch.setattr(
        data01,
        "validate_doclaynet_source_binding_v1",
        _allow_synthetic_source_binding,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(acquisition, "observe_doclaynet_upstream_v1", fake_observe)
    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    quarantine.mkdir(parents=True)
    verified = quarantine / "DocLayNet_core.zip.verified"
    verified.write_bytes(payload)
    replacement = quarantine / "DocLayNet_core.zip.replacement"
    replacement.write_bytes(payload + b"replacement")
    real_select = cast(
        "Callable[..., object]",
        getattr(acquisition, "_select_doclaynet_archive_members"),
    )
    replacement_succeeded = False

    def swap_path_then_select(
        archive: zipfile.ZipFile,
        *,
        selected_root: Path,
        dataset: DatasetEntry,
    ) -> object:
        nonlocal replacement_succeeded
        try:
            replacement.replace(verified)
        except PermissionError:
            replacement_succeeded = False
        else:
            replacement_succeeded = True
        return real_select(archive, selected_root=selected_root, dataset=dataset)

    monkeypatch.setattr(
        acquisition,
        "_select_doclaynet_archive_members",
        swap_path_then_select,
    )

    if os.name == "nt":
        result = acquire_doclaynet_selected_dataset_v1(dataset, runtime_root=tmp_path)
        assert replacement_succeeded is False
        assert (result.destination / "selected" / "PNG" / "val.png").read_bytes() == _png(
            "validation"
        )
    else:
        with pytest.raises(Data01ValidationError, match="path identity drifted"):
            acquire_doclaynet_selected_dataset_v1(dataset, runtime_root=tmp_path)
        assert replacement_succeeded is True
        assert not (tmp_path / "doclaynet" / "test-selected").exists()


def test_selected_acquisition_rejects_linked_quarantine_component(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _archive_bytes()
    observation = _observation(payload, part_size=max(1, len(payload) // 3))
    dataset = _ready_dataset(payload, observation)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    quarantine_target = tmp_path / "quarantine-target"
    quarantine_target.mkdir()
    (quarantine_target / "DocLayNet_core.zip.candidate").write_bytes(payload)
    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    quarantine.parent.mkdir(parents=True)
    try:
        quarantine.symlink_to(quarantine_target, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    monkeypatch.setattr(acquisition, "observe_doclaynet_upstream_v1", fake_observe)

    with pytest.raises(Data01ValidationError, match="contains a link component"):
        acquire_doclaynet_selected_dataset_v1(dataset, runtime_root=tmp_path)

    assert not (tmp_path / "doclaynet" / "test-selected").exists()


@pytest.mark.parametrize(
    ("scenario", "message"),
    [
        pytest.param(
            "missing_selected_member",
            "lacks selected member",
            id="missing-selected-member",
        ),
        pytest.param(
            "unsafe_member",
            "traversal or empty components",
            id="unsafe-member",
        ),
    ],
)
def test_selected_acquisition_fails_closed_without_promoted_destination(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    message: str,
) -> None:
    payload = _archive_bytes(
        omit_test_png=scenario == "missing_selected_member",
        unsafe_member=scenario == "unsafe_member",
    )
    observation = _observation(payload, part_size=max(1, len(payload) // 3))
    dataset = _ready_dataset(payload, observation)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", _runtime_root_passthrough)
    monkeypatch.setattr(
        acquisition,
        "_validate_doclaynet_dataset",
        _allow_synthetic_doclaynet_dataset,
    )
    monkeypatch.setattr(
        acquisition,
        "assert_acquisition_authorized",
        _allow_synthetic_acquisition,
    )
    monkeypatch.setattr(
        data01,
        "validate_doclaynet_source_binding_v1",
        _allow_synthetic_source_binding,
    )

    def fake_observe(
        supplied_dataset: DatasetEntry,
        *,
        timeout_seconds: float = 60.0,
    ) -> DocLayNetUpstreamObservation:
        del supplied_dataset, timeout_seconds
        return observation

    monkeypatch.setattr(
        acquisition,
        "observe_doclaynet_upstream_v1",
        fake_observe,
    )
    quarantine = tmp_path / "quarantine" / "doclaynet" / "1.0.0"
    quarantine.mkdir(parents=True)
    (quarantine / "DocLayNet_core.zip.candidate").write_bytes(payload)

    with pytest.raises(Data01ValidationError, match=message):
        acquire_doclaynet_selected_dataset_v1(dataset, runtime_root=tmp_path)

    assert not (tmp_path / "doclaynet" / "test-selected").exists()
    assert not tuple((tmp_path / "doclaynet").glob(".doclaynet-selected-data01-*"))

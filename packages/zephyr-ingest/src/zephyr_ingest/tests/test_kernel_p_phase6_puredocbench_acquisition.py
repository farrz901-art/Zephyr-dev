from __future__ import annotations

import hashlib
import io
import json
import tarfile
from collections.abc import Callable, Mapping
from email.message import Message
from pathlib import Path, PurePosixPath
from typing import cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_puredocbench_acquisition as acquisition


class _FakeResponse:
    def __init__(
        self,
        payload: bytes,
        *,
        status: int,
        content_range: str | None = None,
    ) -> None:
        self._payload = io.BytesIO(payload)
        self._status = status
        self.headers = Message()
        self.headers["Content-Length"] = str(len(payload))
        if content_range is not None:
            self.headers["Content-Range"] = content_range

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def geturl(self) -> str:
        return "https://cdn-lfs.hf.co/puredocbench-part"

    def getcode(self) -> int:
        return self._status

    def read(self, size: int = -1) -> bytes:
        return self._payload.read(size)


def _manifest_bytes() -> bytes:
    return (
        "page_id,category,subcategory,gt_rel,html_rel,clean_rel,digital_rel,real_rel\n"
        "page-1,category,subcategory,page-1.json,page-1.html,page-1.png,"
        "page-1.png,page-1-real.png\n"
    ).encode()


def _release_files() -> dict[str, bytes]:
    root = "puredocbench-v1.0"
    files = {
        f"{root}/manifests/release_manifest_1475.csv": _manifest_bytes(),
        f"{root}/gt/page-1.json": b'{"layout_dets":[],"page_info":{}}\n',
        f"{root}/html/page-1.html": b"<p>one</p>\n",
        f"{root}/images/clean/page-1.png": b"clean",
        f"{root}/images/digital_degraded/page-1.png": b"digital",
        f"{root}/images/real_degraded/page-1-real.png": b"real",
    }
    for name in (
        "DATASET_CARD.md",
        "LICENSE",
        "README.md",
        "croissant.json",
        "dataset-metadata.json",
        "dataset-metadata.template.json",
        "datasets-metadata.json",
        "release_file_manifest_sha256.txt",
    ):
        files[f"{root}/{name}"] = f"metadata:{name}\n".encode()
    return files


def _tar_bytes(
    files: dict[str, bytes] | None = None,
    *,
    extra: tarfile.TarInfo | None = None,
) -> bytes:
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, payload in (files or _release_files()).items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
        if extra is not None:
            archive.addfile(extra)
    return output.getvalue()


def _parts(tmp_path: Path, payload: bytes, *, count: int = 3) -> tuple[Path, ...]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    boundaries = [len(payload) * index // count for index in range(count + 1)]
    result: list[Path] = []
    for index in range(count):
        path = tmp_path / f"part-{index:03d}.verified"
        path.write_bytes(payload[boundaries[index] : boundaries[index + 1]])
        result.append(path)
    return tuple(result)


def _inspect(paths: tuple[Path, ...], payload: bytes):
    return acquisition.inspect_puredocbench_split_tar_v1(
        paths,
        expected_archive_sha256=hashlib.sha256(payload).hexdigest(),
        archive_root="puredocbench-v1.0",
    )


def test_split_tar_inventory_crosses_part_boundaries_without_combined_archive(
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    paths = _parts(tmp_path, payload, count=7)

    inventory = _inspect(paths, payload)

    assert inventory.archive_size_bytes == len(payload)
    assert inventory.regular_file_count == 14
    assert inventory.archive_sha256 == hashlib.sha256(payload).hexdigest()
    assert not (tmp_path / "pdb_full.tar").exists()


@pytest.mark.parametrize(
    ("name", "member_type"),
    [
        ("../escape.txt", tarfile.REGTYPE),
        ("/absolute.txt", tarfile.REGTYPE),
        ("other-root/file.txt", tarfile.REGTYPE),
        ("puredocbench-v1.0/unknown/file.txt", tarfile.REGTYPE),
        ("puredocbench-v1.0/gt/link", tarfile.SYMTYPE),
        ("puredocbench-v1.0/gt/hardlink", tarfile.LNKTYPE),
    ],
)
def test_split_tar_rejects_unsafe_members(
    tmp_path: Path,
    name: str,
    member_type: bytes,
) -> None:
    member = tarfile.TarInfo(name)
    member.type = member_type
    member.linkname = "target"
    payload = _tar_bytes(extra=member)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError):
        _inspect(_parts(tmp_path, payload), payload)


def test_split_tar_rejects_duplicate_member(tmp_path: Path) -> None:
    duplicate = tarfile.TarInfo("puredocbench-v1.0/gt/page-1.json")
    payload = _tar_bytes(extra=duplicate)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="duplicate"):
        _inspect(_parts(tmp_path, payload), payload)


def test_split_tar_rejects_wrong_order_or_reconstructed_hash(tmp_path: Path) -> None:
    payload = _tar_bytes()
    paths = _parts(tmp_path, payload)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError):
        _inspect(tuple(reversed(paths)), payload)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="SHA256"):
        acquisition.inspect_puredocbench_split_tar_v1(
            paths,
            expected_archive_sha256="0" * 64,
            archive_root="puredocbench-v1.0",
        )


def test_part_download_resumes_only_from_exact_bound_range(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = b"0123456789"
    part = acquisition.PureDocBenchArchivePart(
        "pdb_full.tar.part-000",
        len(payload),
        hashlib.sha256(payload).hexdigest(),
    )
    partial = tmp_path / f".{part.name}.partial"
    partial.write_bytes(payload[:4])
    response = _FakeResponse(
        payload[4:],
        status=206,
        content_range="bytes 4-9/10",
    )

    def open_response(_request: object, *, timeout: float) -> _FakeResponse:
        assert timeout == 1.0
        return response

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", open_response)

    verified = acquisition.download_puredocbench_archive_part_v1(part, tmp_path, timeout=1.0)

    assert verified.read_bytes() == payload
    assert not partial.exists()


def test_part_download_rejects_wrong_content_range(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = b"0123456789"
    part = acquisition.PureDocBenchArchivePart(
        "pdb_full.tar.part-000",
        len(payload),
        hashlib.sha256(payload).hexdigest(),
    )
    partial = tmp_path / f".{part.name}.partial"
    partial.write_bytes(payload[:4])
    response = _FakeResponse(payload[4:], status=206, content_range="bytes 0-5/10")

    def open_response(_request: object, *, timeout: float) -> _FakeResponse:
        assert timeout == 1.0
        return response

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", open_response)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="range resume"):
        acquisition.download_puredocbench_archive_part_v1(part, tmp_path, timeout=1.0)

    assert partial.read_bytes() == payload[:4]


def test_complete_corrupt_partial_is_removed_for_clean_retry(tmp_path: Path) -> None:
    payload = b"0123456789"
    part = acquisition.PureDocBenchArchivePart(
        "pdb_full.tar.part-000",
        len(payload),
        hashlib.sha256(payload).hexdigest(),
    )
    partial = tmp_path / f".{part.name}.partial"
    partial.write_bytes(b"x" * len(payload))

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="checksum drifted"):
        acquisition.download_puredocbench_archive_part_v1(part, tmp_path, timeout=1.0)

    assert not partial.exists()


def test_extract_and_validate_release_manifest_with_five_bound_tracks(tmp_path: Path) -> None:
    payload = _tar_bytes()
    paths = _parts(tmp_path / "parts", payload)
    staging = tmp_path / "staging"

    hashes = acquisition.extract_puredocbench_split_tar_v1(
        paths,
        staging_root=staging,
        archive_root="puredocbench-v1.0",
    )
    groups = acquisition.validate_puredocbench_release_manifest_v1(
        staging / "puredocbench-v1.0",
        extracted_hashes=hashes,
        archive_root="puredocbench-v1.0",
        manifest_rel=PurePosixPath("manifests/release_manifest_1475.csv"),
        expected_page_count=1,
        expected_manifest_sha256=hashlib.sha256(_manifest_bytes()).hexdigest(),
    )

    assert len(groups) == 1
    files = cast("Mapping[str, object]", groups[0]["files"])
    assert set(files) == {
        "gt",
        "html",
        "clean",
        "digital_degraded",
        "real_degraded",
    }


def test_manifest_validation_rejects_missing_or_traversing_source(tmp_path: Path) -> None:
    files = _release_files()
    manifest_name = "puredocbench-v1.0/manifests/release_manifest_1475.csv"
    files[manifest_name] = _manifest_bytes().replace(b"page-1.json", b"../page.json")
    payload = _tar_bytes(files)
    paths = _parts(tmp_path / "parts", payload)
    staging = tmp_path / "staging"
    hashes = acquisition.extract_puredocbench_split_tar_v1(
        paths,
        staging_root=staging,
        archive_root="puredocbench-v1.0",
    )

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="unsafe gt_rel"):
        acquisition.validate_puredocbench_release_manifest_v1(
            staging / "puredocbench-v1.0",
            extracted_hashes=hashes,
            archive_root="puredocbench-v1.0",
            manifest_rel=PurePosixPath("manifests/release_manifest_1475.csv"),
            expected_page_count=1,
            expected_manifest_sha256=hashlib.sha256(files[manifest_name]).hexdigest(),
        )


def _configure_synthetic_acquisition(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    payload: bytes,
) -> tuple[acquisition.PureDocBenchAcquisitionLayout, Path]:
    part = acquisition.PureDocBenchArchivePart(
        "pdb_full.tar.part-000",
        len(payload),
        hashlib.sha256(payload).hexdigest(),
    )
    layout = acquisition.PureDocBenchAcquisitionLayout(
        parts_root=tmp_path / "D" / "parts",
        corpus_root=tmp_path / "E" / "corpus",
        evidence_root=tmp_path / "E" / "evidence",
    )
    layout.parts_root.mkdir(parents=True)
    verified = layout.parts_root / f"{part.name}.verified"
    verified.write_bytes(payload)
    inventory = acquisition.inspect_puredocbench_split_tar_v1(
        (verified,),
        expected_archive_sha256=part.sha256,
        archive_root="puredocbench-v1.0",
    )
    monkeypatch.setattr(acquisition, "_PARTS", (part,))
    monkeypatch.setattr(
        acquisition, "_EXPECTED_ARCHIVE_SHA256", hashlib.sha256(payload).hexdigest()
    )
    monkeypatch.setattr(acquisition, "_EXPECTED_PAGE_COUNT", 1)
    monkeypatch.setattr(acquisition, "_EXPECTED_ARCHIVE_MEMBER_COUNT", inventory.member_count)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_ARCHIVE_REGULAR_FILE_COUNT",
        inventory.regular_file_count,
    )
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_ARCHIVE_DIRECTORY_COUNT",
        inventory.directory_count,
    )
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_EXTRACTED_SIZE_BYTES",
        inventory.extracted_size_bytes,
    )
    expected_evidence_sha256: dict[str, str] = {}
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_PINNED_EVIDENCE_SHA256",
        expected_evidence_sha256,
    )
    original_write_json = cast(
        "Callable[[Path, object], str]",
        getattr(acquisition, "_write_json"),
    )

    def capture_pinned_evidence_sha256(path: Path, value: object) -> str:
        sha256 = original_write_json(path, value)
        if path.name in {
            "archive_inventory.json",
            "archive_metadata.json",
            "source_groups.json",
        }:
            expected_evidence_sha256[path.name] = sha256
        return sha256

    monkeypatch.setattr(acquisition, "_write_json", capture_pinned_evidence_sha256)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_MANIFEST_NORMALIZED_SHA256",
        hashlib.sha256(_manifest_bytes()).hexdigest(),
    )
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_MANIFEST_RAW_SHA256",
        hashlib.sha256(_manifest_bytes()).hexdigest(),
    )

    def allow_layout(_layout: acquisition.PureDocBenchAcquisitionLayout) -> None:
        return None

    monkeypatch.setattr(acquisition, "_validate_authorized_layout", allow_layout)
    monkeypatch.setattr(acquisition, "_storage_preflight", allow_layout)
    return layout, verified


def test_full_acquisition_promotes_evidence_then_cleans_archive_parts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)

    result = acquisition.acquire_puredocbench_v1(layout=layout)

    assert result.page_count == 1
    assert result.source_file_count == 5
    assert result.deleted_archive_bytes == len(payload)
    assert not verified.exists()
    assert list(layout.parts_root.iterdir()) == []
    assert (layout.corpus_root / "gt" / "page-1.json").is_file()
    cleanup = json.loads((layout.evidence_root / "cleanup_receipt.json").read_text())
    receipt = json.loads((layout.evidence_root / "acquisition_receipt.json").read_text())
    assert cleanup["parts_remaining"] == 0
    assert cleanup["combined_archive_materialized"] is False
    assert receipt["authority_granted"] is False
    assert receipt["provider_executed"] is False
    assert all("D:\\" not in item and "E:\\" not in item for item in receipt["nonclaims"])

    repository_receipt = acquisition.build_puredocbench_repository_receipt_v1(
        corpus_root=layout.corpus_root,
        evidence_root=layout.evidence_root,
        parts_root=layout.parts_root,
    )
    receipt_path = tmp_path / "repository_receipt.json"
    receipt_path.write_bytes(
        (
            json.dumps(
                repository_receipt,
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
    )
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_PARTS_ROOT", str(layout.parts_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_CORPUS_ROOT", str(layout.corpus_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT", str(layout.evidence_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)

    verification = acquisition.verify_puredocbench_acquisition_v1()

    assert verification.corpus_file_count == 14
    assert verification.source_group_count == 1
    assert verification.cleanup_complete is True


def test_failed_manifest_validation_preserves_verified_parts_and_no_promotion(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    monkeypatch.setattr(acquisition, "_EXPECTED_PAGE_COUNT", 2)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="page count"):
        acquisition.acquire_puredocbench_v1(layout=layout)

    assert verified.is_file()
    assert not layout.corpus_root.exists()
    assert not layout.evidence_root.exists()
    assert not layout.corpus_root.with_name(".corpus.staging").exists()


def test_cleanup_rejects_targets_outside_bound_parts_root(tmp_path: Path) -> None:
    root = tmp_path / "parts"
    root.mkdir()
    outside = tmp_path / "outside.verified"
    outside.write_bytes(b"archive")

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="escaped"):
        acquisition.cleanup_puredocbench_verified_parts_v1((outside,), parts_root=root)

    assert outside.is_file()


def test_partial_cleanup_failure_is_resumable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    root = tmp_path / "parts"
    root.mkdir()
    first = root / "first.verified"
    second = root / "second.verified"
    first.write_bytes(b"first")
    second.write_bytes(b"second")
    original = Path.unlink
    injected = False

    def fail_second_unlink(path: Path, *, missing_ok: bool = False) -> None:
        nonlocal injected
        if path == second and not injected:
            injected = True
            raise OSError("injected partial cleanup failure")
        original(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", fail_second_unlink)

    with pytest.raises(OSError, match="injected partial cleanup failure"):
        acquisition.cleanup_puredocbench_verified_parts_v1((first, second), parts_root=root)

    assert not first.exists()
    assert second.is_file()
    monkeypatch.setattr(Path, "unlink", original)

    deleted = acquisition.cleanup_puredocbench_verified_parts_v1(
        (first, second),
        parts_root=root,
        allow_already_deleted=True,
    )

    assert deleted == len(b"second")
    assert list(root.iterdir()) == []


def test_evidence_promotion_failure_rolls_back_corpus_and_preserves_parts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    original = cast(
        "Callable[[Path, Path], None]",
        getattr(acquisition, "_promote_directory"),
    )
    calls = 0

    def fail_second_promotion(source: Path, target: Path) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("injected evidence promotion failure")
        original(source, target)

    monkeypatch.setattr(acquisition, "_promote_directory", fail_second_promotion)

    with pytest.raises(OSError, match="injected evidence promotion failure"):
        acquisition.acquire_puredocbench_v1(layout=layout)

    assert verified.is_file()
    assert not layout.corpus_root.exists()
    assert not layout.evidence_root.exists()
    assert not layout.corpus_root.with_name(".corpus.staging").exists()
    assert not layout.evidence_root.with_name(".evidence.staging").exists()


def test_cleanup_receipt_failure_resumes_without_redownloading_parts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    original = cast(
        "Callable[[Path, object], str]",
        getattr(acquisition, "_write_json"),
    )

    def fail_cleanup_receipt(path: Path, value: object) -> str:
        if path.name == "cleanup_receipt.json":
            raise OSError("injected cleanup receipt failure")
        return original(path, value)

    monkeypatch.setattr(acquisition, "_write_json", fail_cleanup_receipt)

    with pytest.raises(OSError, match="injected cleanup receipt failure"):
        acquisition.acquire_puredocbench_v1(layout=layout)

    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()
    assert not verified.exists()
    assert list(layout.parts_root.iterdir()) == []
    assert not (layout.evidence_root / "cleanup_receipt.json").exists()
    assert (layout.evidence_root / ".cleanup_intent.json").is_file()

    monkeypatch.setattr(acquisition, "_write_json", original)
    result = acquisition.acquire_puredocbench_v1(layout=layout)

    assert result.page_count == 1
    assert (layout.evidence_root / "cleanup_receipt.json").is_file()
    assert not (layout.evidence_root / ".cleanup_intent.json").exists()
    assert list(layout.parts_root.iterdir()) == []


def test_cleanup_recovery_rejects_missing_parts_without_intent(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    original = cast(
        "Callable[[Path, object], str]",
        getattr(acquisition, "_write_json"),
    )

    def fail_cleanup_receipt(path: Path, value: object) -> str:
        if path.name == "cleanup_receipt.json":
            raise OSError("injected cleanup receipt failure")
        return original(path, value)

    monkeypatch.setattr(acquisition, "_write_json", fail_cleanup_receipt)
    with pytest.raises(OSError, match="injected cleanup receipt failure"):
        acquisition.acquire_puredocbench_v1(layout=layout)

    (layout.evidence_root / ".cleanup_intent.json").unlink()
    monkeypatch.setattr(acquisition, "_write_json", original)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="without a valid cleanup"):
        acquisition.acquire_puredocbench_v1(layout=layout)


def test_cleanup_recovery_rejects_evidence_drift_after_corpus_check(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    original_write = cast(
        "Callable[[Path, object], str]",
        getattr(acquisition, "_write_json"),
    )

    def fail_cleanup_receipt(path: Path, value: object) -> str:
        if path.name == "cleanup_receipt.json":
            raise OSError("injected cleanup receipt failure")
        return original_write(path, value)

    monkeypatch.setattr(acquisition, "_write_json", fail_cleanup_receipt)
    with pytest.raises(OSError, match="injected cleanup receipt failure"):
        acquisition.acquire_puredocbench_v1(layout=layout)
    monkeypatch.setattr(acquisition, "_write_json", original_write)
    original_verify = cast(
        "Callable[..., tuple[int, int, int]]",
        getattr(acquisition, "_verify_promoted_corpus"),
    )

    def mutate_after_corpus_check(
        *,
        corpus_root: Path,
        groups_payload: Mapping[str, object],
        metadata_payload: Mapping[str, object],
        expected_corpus_size: int | None,
    ) -> tuple[int, int, int]:
        result = original_verify(
            corpus_root=corpus_root,
            groups_payload=groups_payload,
            metadata_payload=metadata_payload,
            expected_corpus_size=expected_corpus_size,
        )
        source_groups_path = layout.evidence_root / "source_groups.json"
        source_groups = json.loads(source_groups_path.read_text(encoding="utf-8"))
        source_groups["mutated_during_recovery"] = True
        source_groups_path.write_bytes(
            (json.dumps(source_groups, sort_keys=True, separators=(",", ":")) + "\n").encode(
                "utf-8"
            )
        )
        return result

    monkeypatch.setattr(acquisition, "_verify_promoted_corpus", mutate_after_corpus_check)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="drifted"):
        acquisition.acquire_puredocbench_v1(layout=layout)


def test_repository_receipt_builder_rejects_same_size_corpus_tamper(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    html_path = layout.corpus_root / "html" / "page-1.html"
    assert len(b"<p>one</p>\n") == len(b"<p>two</p>\n")
    html_path.write_bytes(b"<p>two</p>\n")

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="source identity drifted"):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rejects_same_size_raw_manifest_drift(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    manifest_path = layout.corpus_root / "manifests" / "release_manifest_1475.csv"
    original = manifest_path.read_bytes()
    tampered = original.replace(b"\n", b"\r")
    assert len(tampered) == len(original)
    manifest_path.write_bytes(tampered)

    with pytest.raises(
        acquisition.PureDocBenchAcquisitionError,
        match="manifest raw SHA256 drifted",
    ):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rejects_manifest_drift_during_verification(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    manifest_path = layout.corpus_root / "manifests" / "release_manifest_1475.csv"
    original_scan = cast(
        "Callable[..., set[str]]",
        getattr(acquisition, "_scan_regular_files"),
    )

    def mutate_manifest_during_scan(root: Path, *, max_nodes: int = 20_000) -> set[str]:
        observed = original_scan(root, max_nodes=max_nodes)
        if root != layout.corpus_root:
            return observed
        original = manifest_path.read_bytes()
        tampered = original.replace(b"\n", b"\r")
        assert len(tampered) == len(original)
        manifest_path.write_bytes(tampered)
        return observed

    monkeypatch.setattr(acquisition, "_scan_regular_files", mutate_manifest_during_scan)

    with pytest.raises(
        acquisition.PureDocBenchAcquisitionError,
        match="manifest drifted during verification",
    ):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rejects_manifest_pinned_byte_count_drift(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    manifest_path = layout.corpus_root / "manifests" / "release_manifest_1475.csv"
    original = manifest_path.read_bytes()
    tampered = original.replace(b"\n", b"\r\n")
    assert len(tampered) > len(original)
    manifest_path.write_bytes(tampered)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_MANIFEST_RAW_SHA256",
        hashlib.sha256(tampered).hexdigest(),
    )

    with pytest.raises(
        acquisition.PureDocBenchAcquisitionError,
        match="pinned byte count drifted",
    ):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rejects_rebound_source_descriptor_and_receipt(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    tampered = b"<p>two</p>\n"
    (layout.corpus_root / "html" / "page-1.html").write_bytes(tampered)
    source_groups_path = layout.evidence_root / "source_groups.json"
    source_groups = json.loads(source_groups_path.read_text(encoding="utf-8"))
    descriptor = source_groups["source_groups"][0]["files"]["html"]
    descriptor["size_bytes"] = len(tampered)
    descriptor["sha256"] = hashlib.sha256(tampered).hexdigest()
    source_groups_bytes = (
        json.dumps(source_groups, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    source_groups_path.write_bytes(source_groups_bytes)
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["source_groups_sha256"] = hashlib.sha256(source_groups_bytes).hexdigest()
    receipt_path.write_bytes(
        (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    )

    with pytest.raises(
        acquisition.PureDocBenchAcquisitionError,
        match="pinned evidence commitment drifted",
    ):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rejects_rebound_metadata_descriptor_and_receipt(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    tampered = b"tampered README\n"
    (layout.corpus_root / "README.md").write_bytes(tampered)
    metadata_path = layout.evidence_root / "archive_metadata.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    descriptor = metadata["files"]["README.md"]
    descriptor["size_bytes"] = len(tampered)
    descriptor["sha256"] = hashlib.sha256(tampered).hexdigest()
    metadata_bytes = (json.dumps(metadata, sort_keys=True, separators=(",", ":")) + "\n").encode(
        "utf-8"
    )
    metadata_path.write_bytes(metadata_bytes)
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["archive_metadata_sha256"] = hashlib.sha256(metadata_bytes).hexdigest()
    receipt_path.write_bytes(
        (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    )

    with pytest.raises(
        acquisition.PureDocBenchAcquisitionError,
        match="pinned evidence commitment drifted",
    ):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_validates_embedded_evidence_hashes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    source_groups_path = layout.evidence_root / "source_groups.json"
    source_groups = json.loads(source_groups_path.read_text(encoding="utf-8"))
    source_groups["unbound_extension"] = True
    source_groups_bytes = (
        json.dumps(source_groups, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    source_groups_path.write_bytes(source_groups_bytes)
    expected_commitments = cast(
        "dict[str, str]",
        getattr(acquisition, "_EXPECTED_PINNED_EVIDENCE_SHA256"),
    )
    expected_commitments["source_groups.json"] = hashlib.sha256(source_groups_bytes).hexdigest()

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="receipt facts drifted"):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


@pytest.mark.parametrize(
    ("evidence_name", "field", "receipt_hash_field", "error"),
    [
        (
            "archive_inventory.json",
            "member_count",
            "archive_inventory_sha256",
            "archive inventory facts drifted",
        ),
        (
            "archive_metadata.json",
            "file_count",
            "archive_metadata_sha256",
            "archive metadata facts drifted",
        ),
    ],
)
def test_repository_receipt_builder_rejects_sha_rebound_false_evidence_semantics(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    evidence_name: str,
    field: str,
    receipt_hash_field: str,
    error: str,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    evidence_path = layout.evidence_root / evidence_name
    evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
    evidence[field] = -1
    evidence_bytes = (json.dumps(evidence, sort_keys=True, separators=(",", ":")) + "\n").encode(
        "utf-8"
    )
    evidence_path.write_bytes(evidence_bytes)
    expected_commitments = cast(
        "dict[str, str]",
        getattr(acquisition, "_EXPECTED_PINNED_EVIDENCE_SHA256"),
    )
    expected_commitments[evidence_name] = hashlib.sha256(evidence_bytes).hexdigest()
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt[receipt_hash_field] = hashlib.sha256(evidence_bytes).hexdigest()
    receipt_path.write_bytes(
        (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    )

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match=error):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_requires_empty_parts_plane(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    (layout.parts_root / "unexpected.part").write_bytes(b"stale")

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="cleanup is incomplete"):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_repository_receipt_builder_rechecks_parts_plane_after_corpus_hash(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    original = cast(
        "Callable[..., tuple[int, int, int]]",
        getattr(acquisition, "_verify_promoted_corpus"),
    )

    def add_late_part(
        *,
        corpus_root: Path,
        groups_payload: Mapping[str, object],
        metadata_payload: Mapping[str, object],
        expected_corpus_size: int | None,
    ) -> tuple[int, int, int]:
        result = original(
            corpus_root=corpus_root,
            groups_payload=groups_payload,
            metadata_payload=metadata_payload,
            expected_corpus_size=expected_corpus_size,
        )
        (layout.parts_root / "late.part").write_bytes(b"late")
        return result

    monkeypatch.setattr(acquisition, "_verify_promoted_corpus", add_late_part)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="cleanup is incomplete"):
        acquisition.build_puredocbench_repository_receipt_v1(
            corpus_root=layout.corpus_root,
            evidence_root=layout.evidence_root,
            parts_root=layout.parts_root,
        )


def test_offline_verifier_rejects_control_evidence_mutated_during_corpus_check(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = _tar_bytes()
    layout, _verified = _configure_synthetic_acquisition(monkeypatch, tmp_path, payload)
    acquisition.acquire_puredocbench_v1(layout=layout)
    repository_receipt = acquisition.build_puredocbench_repository_receipt_v1(
        corpus_root=layout.corpus_root,
        evidence_root=layout.evidence_root,
        parts_root=layout.parts_root,
    )
    receipt_path = tmp_path / "repository_receipt.json"
    receipt_path.write_bytes(
        (
            json.dumps(
                repository_receipt,
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
    )
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_PARTS_ROOT", str(layout.parts_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_CORPUS_ROOT", str(layout.corpus_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT", str(layout.evidence_root))
    monkeypatch.setattr(acquisition, "P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)
    original = cast(
        "Callable[..., tuple[int, int, int]]",
        getattr(acquisition, "_verify_promoted_corpus"),
    )

    def mutate_after_corpus_check(
        *,
        corpus_root: Path,
        groups_payload: Mapping[str, object],
        metadata_payload: Mapping[str, object],
        expected_corpus_size: int | None,
    ) -> tuple[int, int, int]:
        result = original(
            corpus_root=corpus_root,
            groups_payload=groups_payload,
            metadata_payload=metadata_payload,
            expected_corpus_size=expected_corpus_size,
        )
        source_groups_path = layout.evidence_root / "source_groups.json"
        source_groups = json.loads(source_groups_path.read_text(encoding="utf-8"))
        source_groups["mutated_after_initial_snapshot"] = True
        source_groups_path.write_bytes(
            (json.dumps(source_groups, sort_keys=True, separators=(",", ":")) + "\n").encode(
                "utf-8"
            )
        )
        return result

    monkeypatch.setattr(acquisition, "_verify_promoted_corpus", mutate_after_corpus_check)

    with pytest.raises(acquisition.PureDocBenchAcquisitionError, match="during verification"):
        acquisition.verify_puredocbench_acquisition_v1()

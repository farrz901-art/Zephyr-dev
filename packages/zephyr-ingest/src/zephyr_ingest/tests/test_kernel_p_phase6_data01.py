from __future__ import annotations

import hashlib
import io
import json
import stat
import tarfile
import zipfile
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    DATA01_EXTERNAL_RUNTIME_ROOT,
    ArchiveLimits,
    Data01ValidationError,
    RemoteFile,
    assert_acquisition_authorized,
    build_acquisition_manifest_payload,
    build_acquisition_plan,
    build_file_manifest_payload,
    build_huggingface_file_manifest,
    extract_archive_safely,
    inspect_archive_safely,
    load_data01_registry,
    remote_manifest_sha256,
    validate_acquired_files,
    validate_declared_file_manifest,
    write_runtime_registry_snapshot,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_SMALL_LIMITS = ArchiveLimits(
    max_member_count=10,
    max_member_bytes=1024,
    max_total_uncompressed_bytes=4096,
    max_compression_ratio=20,
)


def _remote_file(path: str, content: bytes) -> RemoteFile:
    return RemoteFile(path=path, size=len(content), sha256=hashlib.sha256(content).hexdigest())


def _write_zip(path: Path, entries: dict[str, bytes]) -> None:
    with zipfile.ZipFile(path, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            archive.writestr(name, content)


def _write_tar(path: Path, entries: dict[str, bytes]) -> None:
    with tarfile.open(path, mode="w:gz") as archive:
        for name, content in entries.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))


def test_registry_covers_mandatory_initial_corpora_and_external_plane() -> None:
    registry = load_data01_registry()

    assert registry.external_runtime_root == DATA01_EXTERNAL_RUNTIME_ROOT
    assert registry.network_download_policy == "only_after_manifest_and_license_preflight"
    assert registry.repository_large_dataset_write_allowed is False
    assert {dataset.dataset_id for dataset in registry.datasets} == {
        "omnidocbench",
        "doclaynet",
        "pubtables1m",
        "cord-v2",
    }
    assert all(dataset.retrieved_at is None for dataset in registry.datasets)
    assert "dataset_acquisition_complete_not_claimed" in registry.nonclaims
    assert "benchmark_quality_authority_not_claimed" in registry.nonclaims
    assert "production_readiness_not_claimed" in registry.nonclaims


def test_registry_preserves_license_and_source_preflight_boundaries() -> None:
    registry = load_data01_registry()
    omni = registry.by_id("omnidocbench")
    doclaynet = registry.by_id("doclaynet")
    pubtables = registry.by_id("pubtables1m")
    cord = registry.by_id("cord-v2")

    assert omni.license_decision == "restricted_internal_research"
    assert omni.commercial_use_allowed is False
    assert omni.redistribution_allowed is False
    assert omni.public_artifact_allowed is False
    assert omni.acquisition_status == "restricted_manual_ack_required"
    assert doclaynet.license_id == "CDLA-Permissive-1.0"
    assert doclaynet.acquisition_status == "blocked_missing_upstream_checksum"
    assert doclaynet.manifest_source.archive_sha256 is None
    assert pubtables.license_id == "CDLA-Permissive-2.0"
    assert pubtables.splits == ("validation", "test")
    assert all("Train" not in pattern for pattern in pubtables.manifest_source.include_patterns)
    assert cord.license_id == "CC-BY-4.0"
    assert cord.splits == ("train", "validation", "test")
    assert pubtables.acquisition_status == cord.acquisition_status == "preflight_ready"


def test_registry_pins_revisions_urls_and_file_manifest_facts() -> None:
    registry = load_data01_registry()

    for dataset in registry.datasets:
        revision = dataset.revision_or_release.casefold()
        assert revision not in {"main", "master", "head", "latest", "stable"}
        assert "refs/heads" not in revision
        assert "/main" not in dataset.source_url
        assert dataset.external_relative_path.startswith(
            ("omnidocbench/", "doclaynet/", "pubtables1m/", "cord/")
        )
        assert dataset.adapter_truth_policy == "read_only_source_truth_sha256_guarded"

    assert registry.by_id("omnidocbench").file_manifest_sha256 == (
        "4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00"
    )
    assert registry.by_id("pubtables1m").expected_file_count == 8
    assert registry.by_id("pubtables1m").expected_size_bytes == 20_450_970_386
    assert registry.by_id("cord-v2").expected_file_count == 6
    assert registry.by_id("cord-v2").expected_size_bytes == 2_307_284_272


def test_acquisition_authorization_fails_closed() -> None:
    registry = load_data01_registry()

    assert_acquisition_authorized(registry.by_id("pubtables1m"))
    assert_acquisition_authorized(registry.by_id("cord-v2"))
    with pytest.raises(Data01ValidationError, match="research-only terms"):
        assert_acquisition_authorized(registry.by_id("omnidocbench"))
    assert_acquisition_authorized(
        registry.by_id("omnidocbench"), acknowledge_restricted_research=True
    )
    with pytest.raises(Data01ValidationError, match="acquisition is blocked"):
        assert_acquisition_authorized(registry.by_id("doclaynet"))


def test_acquisition_plan_does_not_claim_download_or_quality() -> None:
    plan = build_acquisition_plan(load_data01_registry())
    datasets = cast("list[dict[str, object]]", plan["datasets"])
    status = {
        cast(str, item["dataset_id"]): cast(bool, item["network_download_authorized"])
        for item in datasets
    }

    assert status == {
        "omnidocbench": False,
        "doclaynet": False,
        "pubtables1m": True,
        "cord-v2": True,
    }
    assert plan["quality_authority_claimed"] is False
    assert plan["corpora_acquired_claimed"] is False


def test_huggingface_manifest_validation_pins_revision_count_size_and_sha() -> None:
    original = load_data01_registry().by_id("cord-v2")
    files = (
        _remote_file("data/train-00000.parquet", b"train"),
        _remote_file("data/test-00000.parquet", b"test"),
    )
    dataset = replace(
        original,
        expected_file_count=2,
        expected_size_bytes=sum(item.size for item in files),
        file_manifest_sha256=remote_manifest_sha256(files),
    )
    metadata: dict[str, object] = {
        "id": dataset.repository_id,
        "sha": dataset.revision_or_release,
        "siblings": [
            {
                "rfilename": item.path,
                "size": item.size,
                "lfs": {"size": item.size, "sha256": item.sha256},
            }
            for item in reversed(files)
        ],
    }

    assert build_huggingface_file_manifest(metadata, dataset=dataset) == tuple(
        sorted(files, key=lambda item: item.path)
    )

    drifted = dict(metadata)
    drifted["sha"] = "0" * 40
    with pytest.raises(Data01ValidationError, match="unexpected revision"):
        build_huggingface_file_manifest(drifted, dataset=dataset)


def test_huggingface_manifest_rejects_missing_lfs_sha_and_manifest_drift() -> None:
    original = load_data01_registry().by_id("cord-v2")
    file = _remote_file("data/test.parquet", b"test")
    dataset = replace(
        original,
        expected_file_count=1,
        expected_size_bytes=file.size,
        file_manifest_sha256=remote_manifest_sha256((file,)),
    )
    base: dict[str, object] = {
        "id": dataset.repository_id,
        "sha": dataset.revision_or_release,
        "siblings": [
            {
                "rfilename": file.path,
                "size": file.size,
                "lfs": {"size": file.size, "sha256": file.sha256},
            }
        ],
    }

    missing_lfs: dict[str, object] = {**base, "siblings": [{"rfilename": file.path, "size": 4}]}
    with pytest.raises(Data01ValidationError, match="must be a JSON object"):
        build_huggingface_file_manifest(missing_lfs, dataset=dataset)

    with pytest.raises(Data01ValidationError, match="file manifest drift"):
        build_huggingface_file_manifest(
            base,
            dataset=replace(dataset, file_manifest_sha256="f" * 64),
        )


def test_file_manifest_and_acquisition_manifest_keep_required_truth_fields() -> None:
    original = load_data01_registry().by_id("cord-v2")
    file = _remote_file("data/test.parquet", b"test")
    dataset = replace(
        original,
        expected_file_count=1,
        expected_size_bytes=file.size,
        file_manifest_sha256=remote_manifest_sha256((file,)),
    )

    file_manifest = build_file_manifest_payload(dataset, (file,))
    acquisition = build_acquisition_manifest_payload(
        dataset,
        (file,),
        retrieved_at=datetime(2026, 7, 24, 1, 2, 3, tzinfo=UTC),
    )

    assert file_manifest["file_manifest_sha256"] == dataset.file_manifest_sha256
    for field in (
        "dataset_id",
        "dataset_family",
        "source_url",
        "repository_id",
        "revision_or_release",
        "retrieved_at",
        "license_id",
        "license_source",
        "redistribution_allowed",
        "commercial_use_allowed",
        "splits",
        "selection_filter",
        "expected_file_count",
        "expected_size_bytes",
        "file_manifest_sha256",
        "adapter_version",
        "ground_truth_format",
        "pii_or_sensitive_data_policy",
        "known_contamination",
        "intended_metrics",
        "prohibited_uses",
    ):
        assert field in acquisition
    assert acquisition["quality_authority_claimed"] is False


def test_acquired_file_validation_rejects_missing_unexpected_and_mutated_truth(
    tmp_path: Path,
) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    path = root / "truth.json"
    path.write_bytes(b"truth")
    expected = (_remote_file("truth.json", b"truth"),)

    validate_acquired_files(root, expected)

    path.write_bytes(b"tampered")
    with pytest.raises(Data01ValidationError, match="hash/size drift"):
        validate_acquired_files(root, expected)
    path.write_bytes(b"truth")
    (root / "unexpected.txt").write_text("extra", encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="file set mismatch"):
        validate_acquired_files(root, expected)


def test_acquired_file_validation_rejects_control_symlink(tmp_path: Path) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "truth.json").write_bytes(b"truth")
    outside = tmp_path / "outside.json"
    outside.write_text("secret", encoding="utf-8")
    control = root / "acquisition_manifest.json"
    try:
        control.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Data01ValidationError, match="contains a symlink"):
        validate_acquired_files(
            root,
            (_remote_file("truth.json", b"truth"),),
            allowed_control_files=frozenset({"acquisition_manifest.json"}),
        )


def test_acquired_file_validation_rejects_case_colliding_files(tmp_path: Path) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "Truth.json").write_bytes(b"truth")
    (root / "truth.json").write_bytes(b"truth")
    if len(tuple(root.iterdir())) < 2:
        pytest.skip("filesystem is case-insensitive")

    with pytest.raises(Data01ValidationError, match="case-colliding path"):
        validate_acquired_files(root, (_remote_file("Truth.json", b"truth"),))


def test_validate_declared_file_manifest_rejects_count_size_and_digest_drift() -> None:
    original = load_data01_registry().by_id("cord-v2")
    file = _remote_file("data/test.parquet", b"test")
    dataset = replace(
        original,
        expected_file_count=1,
        expected_size_bytes=file.size,
        file_manifest_sha256=remote_manifest_sha256((file,)),
    )

    validate_declared_file_manifest(dataset, (file,))
    with pytest.raises(Data01ValidationError, match="file count drift"):
        validate_declared_file_manifest(replace(dataset, expected_file_count=2), (file,))
    with pytest.raises(Data01ValidationError, match="size drift"):
        validate_declared_file_manifest(replace(dataset, expected_size_bytes=99), (file,))
    with pytest.raises(Data01ValidationError, match="file manifest drift"):
        validate_declared_file_manifest(replace(dataset, file_manifest_sha256="0" * 64), (file,))


def test_safe_zip_inspection_and_atomic_extraction(tmp_path: Path) -> None:
    archive = tmp_path / "safe.zip"
    _write_zip(archive, {"annotations/test.json": b"{}", "images/page.png": b"PNG"})

    inspection = inspect_archive_safely(archive, limits=_SMALL_LIMITS)
    destination = tmp_path / "extracted"
    extracted = extract_archive_safely(archive, destination=destination, limits=_SMALL_LIMITS)

    assert inspection == extracted
    assert inspection.file_count == 2
    assert (destination / "annotations" / "test.json").read_bytes() == b"{}"
    assert (destination / "images" / "page.png").read_bytes() == b"PNG"


@pytest.mark.parametrize(
    "unsafe_name",
    ["../escape.txt", "/absolute.txt", "C:/drive.txt", "safe/../../escape.txt", "NUL.txt"],
)
def test_zip_path_traversal_and_windows_aliases_are_rejected(
    tmp_path: Path, unsafe_name: str
) -> None:
    archive = tmp_path / "unsafe.zip"
    _write_zip(archive, {unsafe_name: b"bad"})

    with pytest.raises(Data01ValidationError):
        inspect_archive_safely(archive, limits=_SMALL_LIMITS)
    assert not (tmp_path / "escape.txt").exists()


def test_zip_symlink_case_collision_and_bomb_ratio_are_rejected(tmp_path: Path) -> None:
    symlink_archive = tmp_path / "symlink.zip"
    with zipfile.ZipFile(symlink_archive, mode="w") as archive:
        info = zipfile.ZipInfo("link.txt")
        info.create_system = 3
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(info, "target.txt")
    with pytest.raises(Data01ValidationError, match="symlink"):
        inspect_archive_safely(symlink_archive, limits=_SMALL_LIMITS)

    collision_archive = tmp_path / "collision.zip"
    _write_zip(collision_archive, {"A.txt": b"a", "a.txt": b"b"})
    with pytest.raises(Data01ValidationError, match="duplicate path"):
        inspect_archive_safely(collision_archive, limits=_SMALL_LIMITS)

    parent_collision = tmp_path / "parent-collision.zip"
    _write_zip(parent_collision, {"folder": b"file", "folder/child.txt": b"child"})
    with pytest.raises(Data01ValidationError, match="file/directory collision"):
        inspect_archive_safely(parent_collision, limits=_SMALL_LIMITS)

    special_archive = tmp_path / "special.zip"
    with zipfile.ZipFile(special_archive, mode="w") as archive:
        special = zipfile.ZipInfo("pipe")
        special.create_system = 3
        special.external_attr = (stat.S_IFIFO | 0o600) << 16
        archive.writestr(special, b"")
    with pytest.raises(Data01ValidationError, match="non-file ZIP"):
        inspect_archive_safely(special_archive, limits=_SMALL_LIMITS)

    bomb_archive = tmp_path / "ratio.zip"
    _write_zip(bomb_archive, {"zeros.bin": b"0" * 1000})
    strict_limits = replace(_SMALL_LIMITS, max_compression_ratio=2)
    with pytest.raises(Data01ValidationError, match="compression ratio"):
        inspect_archive_safely(bomb_archive, limits=strict_limits)


def test_tar_path_traversal_and_links_are_rejected(tmp_path: Path) -> None:
    traversal = tmp_path / "traversal.tar.gz"
    _write_tar(traversal, {"../escape.txt": b"bad"})
    with pytest.raises(Data01ValidationError):
        inspect_archive_safely(traversal, limits=_SMALL_LIMITS)

    link_archive = tmp_path / "link.tar.gz"
    with tarfile.open(link_archive, mode="w:gz") as archive:
        info = tarfile.TarInfo(name="link.txt")
        info.type = tarfile.SYMTYPE
        info.linkname = "../outside.txt"
        archive.addfile(info)
    with pytest.raises(Data01ValidationError, match="links are forbidden"):
        inspect_archive_safely(link_archive, limits=_SMALL_LIMITS)


def test_safe_tar_extraction_preserves_only_regular_files(tmp_path: Path) -> None:
    archive = tmp_path / "safe.tar.gz"
    _write_tar(archive, {"annotations/test.json": b"{}", "images/page.bin": b"page"})
    destination = tmp_path / "tar-extracted"

    inspection = extract_archive_safely(archive, destination=destination, limits=_SMALL_LIMITS)

    assert inspection.archive_kind == "tar"
    assert inspection.file_count == 2
    assert (destination / "annotations" / "test.json").read_bytes() == b"{}"


def test_registry_control_plane_contains_no_large_data_or_secret_url() -> None:
    registry_bytes = DATA01_DEFAULT_REGISTRY_PATH.read_bytes()
    registry_text = registry_bytes.decode("utf-8").casefold()

    assert len(registry_bytes) < 100_000
    assert "x-amz-signature" not in registry_text
    assert "access_token=" not in registry_text
    assert "api_key=" not in registry_text
    assert "password=" not in registry_text
    assert "cookie=" not in registry_text
    assert "?download=" not in registry_text


def test_external_registry_writer_rejects_repository_local_runtime_root(tmp_path: Path) -> None:
    with pytest.raises(Data01ValidationError, match="external writes|runtime root must be exactly"):
        write_runtime_registry_snapshot(DATA01_DEFAULT_REGISTRY_PATH, runtime_root=tmp_path)


def test_registry_unknown_key_and_floating_revision_fail_closed(tmp_path: Path) -> None:
    payload = cast("dict[str, object]", json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_text("utf-8")))
    payload["unexpected"] = True
    path = tmp_path / "unknown.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="keys mismatch"):
        load_data01_registry(path)

    payload.pop("unexpected")
    payload["metadata_observed_at"] = "2026-07-24"
    invalid_timestamp = tmp_path / "invalid-timestamp.json"
    invalid_timestamp.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="must include a timezone"):
        load_data01_registry(invalid_timestamp)

    payload["metadata_observed_at"] = "2026-07-24T00:00:00Z"
    datasets = cast("list[dict[str, object]]", payload["datasets"])
    datasets[0]["revision_or_release"] = "main"
    floating = tmp_path / "floating.json"
    floating.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="floating revision"):
        load_data01_registry(floating)

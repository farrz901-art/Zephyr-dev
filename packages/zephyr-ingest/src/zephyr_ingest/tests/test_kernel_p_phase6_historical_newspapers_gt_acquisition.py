from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import zipfile
from dataclasses import replace
from pathlib import Path
from typing import Protocol, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_data01 import Data01ValidationError
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition import (
    HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
    HistoricalNewspapersArchiveBinding,
    HistoricalNewspapersRuntimeBinding,
    HistoricalNewspapersSourceBinding,
    acquire_historical_newspapers_gt_v1,
    inspect_historical_newspapers_pairs_v1,
    load_historical_newspapers_gt_source_binding_v1,
    verify_historical_newspapers_archives_v1,
    verify_historical_newspapers_promoted_dataset_v1,
)


class _VerifiedPairInspector(Protocol):
    def __call__(
        self,
        binding: HistoricalNewspapersSourceBinding,
        *,
        images: zipfile.ZipFile,
        xmls: zipfile.ZipFile,
    ) -> tuple[acquisition.HistoricalNewspapersPagePair, ...]: ...


@pytest.fixture(autouse=True)
def external_runtime_test_boundary(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        acquisition,
        "DATA01_REPOSITORY_ROOT",
        tmp_path / "repository-root-sentinel",
    )


def _page_xml(*, image_name: str, truth: str = "Ground truth") -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2010-03-19">'
        f'<Page imageFilename="{image_name}" imageHeight="10" imageWidth="10">'
        '<TextRegion id="r1"><TextEquiv>'
        f"<Unicode>{truth}</Unicode>"
        "</TextEquiv></TextRegion></Page></PcGts>"
    ).encode()


def _write_archive(
    path: Path,
    *,
    members: dict[str, bytes],
) -> tuple[int, str, str]:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in sorted(members.items()):
            archive.writestr(name, content)
    content = path.read_bytes()

    return (
        len(content),
        hashlib.md5(content, usedforsecurity=False).hexdigest(),
        hashlib.sha256(content).hexdigest(),
    )


def _synthetic_binding(
    tmp_path: Path,
    *,
    xml_image_name: str = "00000001.tif",
    xml_truth: str = "Ground truth",
) -> tuple[HistoricalNewspapersSourceBinding, Path, Path]:
    source = tmp_path / "quarantine"
    destination = tmp_path / "promoted"
    source.mkdir(parents=True)
    image_bytes = b"TIFF synthetic bytes"
    image_size, image_md5, image_sha256 = _write_archive(
        source / "img_full.zip",
        members={"00000001.tif": image_bytes},
    )
    xml_bytes = _page_xml(
        image_name=xml_image_name,
        truth=xml_truth,
    )
    xml_size, xml_md5, xml_sha256 = _write_archive(
        source / "gt_page.zip",
        members={"pc-00000001.xml": xml_bytes},
    )
    original = load_historical_newspapers_gt_source_binding_v1()
    archives = (
        replace(
            original.archive("page_images"),
            expected_size_bytes=image_size,
            expected_md5=image_md5,
            expected_sha256=image_sha256,
            expected_member_count=1,
            archive_limits=replace(
                original.archive("page_images").archive_limits,
                max_member_count=1,
            ),
        ),
        replace(
            original.archive("page_xml"),
            expected_size_bytes=xml_size,
            expected_md5=xml_md5,
            expected_sha256=xml_sha256,
            expected_member_count=1,
            archive_limits=replace(
                original.archive("page_xml").archive_limits,
                max_member_count=1,
            ),
        ),
    )
    binding = replace(
        original,
        expected_page_count=1,
        runtime=HistoricalNewspapersRuntimeBinding(
            quarantine_path=str(source),
            promoted_path=str(destination),
        ),
        archives=archives,
    )
    return binding, source, destination


def _load_registry_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH.read_bytes()),
    )


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
    )


def _move_promoted_images_outside_root(destination: Path) -> tuple[Path, Path]:
    images = destination / "images"
    external = destination.parent / "external-images"
    shutil.copytree(images, external)
    shutil.rmtree(images)
    return images, external


def _move_promoted_root_outside_binding(destination: Path) -> Path:
    external = destination.parent / "external-promoted-root"
    shutil.move(destination, external)
    return external


def test_source_binding_pins_cc0_and_only_required_ground_truth_archives() -> None:
    binding = load_historical_newspapers_gt_source_binding_v1()

    assert binding.dataset.record_id == 2583866
    assert binding.dataset.doi == "10.5281/zenodo.2583866"
    assert binding.dataset.access_right == "open"
    assert binding.dataset.license_id == "cc-zero"
    assert binding.dataset.license_spdx == "CC0-1.0"
    assert {archive.file_name for archive in binding.archives} == {
        "img_full.zip",
        "gt_page.zip",
    }
    assert {item[0] for item in binding.excluded_upstream_files} == {
        "img_bin.zip",
        "ocr_bin.zip",
        "ocr_full.zip",
    }
    assert binding.candidate_slices_only == ("scan", "degraded")
    assert "slice_authority_not_granted" in binding.nonclaims


def test_source_binding_rejects_license_and_archive_hash_drift(
    tmp_path: Path,
) -> None:
    payload = _load_registry_payload()
    dataset = cast("dict[str, object]", payload["dataset"])
    dataset["license_spdx"] = "CC-BY-4.0"
    path = tmp_path / "binding.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="license identity drifted"):
        load_historical_newspapers_gt_source_binding_v1(path)

    payload = _load_registry_payload()
    archives = cast("list[dict[str, object]]", payload["archives"])
    archives[0]["expected_sha256"] = "0" * 64
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="SHA256"):
        load_historical_newspapers_gt_source_binding_v1(path)


def test_synthetic_pairing_and_promotion_are_deterministic(tmp_path: Path) -> None:
    first_binding, first_source, first_destination = _synthetic_binding(tmp_path / "first")
    second_binding, second_source, second_destination = _synthetic_binding(tmp_path / "second")

    assert verify_historical_newspapers_archives_v1(first_binding, quarantine=first_source)[
        "verified"
    ]
    pairs = inspect_historical_newspapers_pairs_v1(first_binding, quarantine=first_source)
    assert [pair.pair_id for pair in pairs] == ["00000001"]

    first = acquire_historical_newspapers_gt_v1(
        first_binding,
        quarantine=first_source,
        destination=first_destination,
    )
    second = acquire_historical_newspapers_gt_v1(
        second_binding,
        quarantine=second_source,
        destination=second_destination,
    )

    assert first.page_count == second.page_count == 1
    for name in (
        "acquisition_manifest.json",
        "exclusion_manifest.json",
        "file_manifest.json",
        "pairing_manifest.json",
        "source_receipt.json",
    ):
        assert (first.destination / name).read_bytes() == (second.destination / name).read_bytes()
    verification = verify_historical_newspapers_promoted_dataset_v1(
        first_binding, destination=first.destination
    )
    assert verification["unregistered_paths"] == []


def test_acquisition_keeps_verified_archives_open_through_extraction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    original_inspect = cast(
        "_VerifiedPairInspector",
        getattr(
            acquisition,
            "_inspect_historical_newspapers_pairs_from_verified_archives",
        ),
    )

    def inspect_then_try_to_replace(
        current_binding: HistoricalNewspapersSourceBinding,
        *,
        images: zipfile.ZipFile,
        xmls: zipfile.ZipFile,
    ) -> tuple[acquisition.HistoricalNewspapersPagePair, ...]:
        pairs = original_inspect(current_binding, images=images, xmls=xmls)
        replacement = source / "replacement.zip"
        _write_archive(
            replacement,
            members={"00000001.tif": b"REPLACED_AFTER_VERIFICATION"},
        )
        try:
            os.replace(replacement, source / "img_full.zip")
        except OSError:
            replacement.unlink(missing_ok=True)
        return pairs

    monkeypatch.setattr(
        acquisition,
        "_inspect_historical_newspapers_pairs_from_verified_archives",
        inspect_then_try_to_replace,
    )

    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )

    assert (result.destination / "images" / "00000001.tif").read_bytes() == (
        b"TIFF synthetic bytes"
    )


def test_pairing_rejects_mismatched_image_reference(tmp_path: Path) -> None:
    binding, source, _ = _synthetic_binding(
        tmp_path,
        xml_image_name="other.tif",
    )

    with pytest.raises(Data01ValidationError, match="image reference drifted"):
        inspect_historical_newspapers_pairs_v1(binding, quarantine=source)


def test_pairing_rejects_dtd_or_entity_markup(tmp_path: Path) -> None:
    binding, source, _ = _synthetic_binding(
        tmp_path,
        xml_truth="Ground truth",
    )
    xml_archive = source / "gt_page.zip"
    xml_size, xml_md5, xml_sha256 = _write_archive(
        xml_archive,
        members={
            "pc-00000001.xml": (
                b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY x "x">]>'
                b'<PcGts><Page imageFilename="00000001.tif">'
                b"<Unicode>&x;</Unicode></Page></PcGts>"
            )
        },
    )
    archives = tuple(
        replace(
            archive,
            expected_size_bytes=xml_size,
            expected_md5=xml_md5,
            expected_sha256=xml_sha256,
        )
        if archive.archive_kind == "page_xml"
        else archive
        for archive in binding.archives
    )
    binding = replace(binding, archives=archives)

    with pytest.raises(Data01ValidationError, match="forbidden DTD/entity"):
        inspect_historical_newspapers_pairs_v1(binding, quarantine=source)


def test_archive_hash_drift_and_unregistered_output_fail_closed(
    tmp_path: Path,
) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    with (source / "img_full.zip").open("ab") as stream:
        stream.write(b"tamper")
    with pytest.raises(Data01ValidationError, match="size drifted"):
        verify_historical_newspapers_archives_v1(binding, quarantine=source)

    binding, source, destination = _synthetic_binding(tmp_path / "clean")
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    (result.destination / "unexpected.txt").write_text("unexpected", encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="unregistered files"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


def test_promoted_verifier_rejects_symlinked_artifact_directory(tmp_path: Path) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    images, external = _move_promoted_images_outside_root(result.destination)
    try:
        images.symlink_to(external, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    with pytest.raises(Data01ValidationError, match="link-like path"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


def test_promoted_verifier_rejects_symlinked_promoted_root(tmp_path: Path) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    external = _move_promoted_root_outside_binding(result.destination)
    try:
        destination.symlink_to(external, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    with pytest.raises(Data01ValidationError, match="link-like component"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=destination)
    with pytest.raises(Data01ValidationError, match="link-like component"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=external)


@pytest.mark.skipif(os.name != "nt", reason="Windows junction behavior")
def test_promoted_verifier_rejects_junctioned_artifact_directory(tmp_path: Path) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    images, external = _move_promoted_images_outside_root(result.destination)
    completed = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", str(images), str(external)],
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if completed.returncode != 0:
        pytest.skip("Windows junction creation is unavailable")

    with pytest.raises(Data01ValidationError, match="link-like path"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


@pytest.mark.skipif(os.name != "nt", reason="Windows junction behavior")
def test_promoted_verifier_rejects_junctioned_promoted_root(tmp_path: Path) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    external = _move_promoted_root_outside_binding(result.destination)
    completed = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", str(destination), str(external)],
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if completed.returncode != 0:
        pytest.skip("Windows junction creation is unavailable")

    with pytest.raises(Data01ValidationError, match="link-like component"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=destination)
    with pytest.raises(Data01ValidationError, match="link-like component"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=external)


def test_promoted_manifest_rejects_missing_or_tampered_files(tmp_path: Path) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    target = next((result.destination / "images").iterdir())
    target.write_bytes(b"tampered")

    with pytest.raises(Data01ValidationError, match="file hash drifted"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


def test_coordinated_control_and_file_manifest_tamper_is_rejected(
    tmp_path: Path,
) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    acquisition_path = result.destination / "acquisition_manifest.json"
    acquisition_payload = cast(
        "dict[str, object]",
        json.loads(acquisition_path.read_bytes()),
    )
    acquisition_payload["provider_execution"] = True
    acquisition_bytes = _canonical_json_bytes(acquisition_payload)
    acquisition_path.write_bytes(acquisition_bytes)

    file_manifest_path = result.destination / "file_manifest.json"
    file_manifest = cast(
        "dict[str, object]",
        json.loads(file_manifest_path.read_bytes()),
    )
    files = cast("list[dict[str, object]]", file_manifest["files"])
    acquisition_entry = next(
        entry for entry in files if entry["path"] == "acquisition_manifest.json"
    )
    acquisition_entry["size"] = len(acquisition_bytes)
    acquisition_entry["sha256"] = hashlib.sha256(acquisition_bytes).hexdigest()
    file_manifest_path.write_bytes(_canonical_json_bytes(file_manifest))

    with pytest.raises(
        Data01ValidationError,
        match="acquisition_manifest.json drifted from source binding",
    ):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


def test_coordinated_corpus_and_manifest_tamper_is_rejected_by_verified_archives(
    tmp_path: Path,
) -> None:
    binding, source, destination = _synthetic_binding(tmp_path)
    result = acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=source,
        destination=destination,
    )
    image_path = result.destination / "images" / "00000001.tif"
    image_path.write_bytes(b"coordinated corpus tamper")

    pairing_path = result.destination / "pairing_manifest.json"
    pairing = cast("dict[str, object]", json.loads(pairing_path.read_bytes()))
    pairs = cast("list[dict[str, object]]", pairing["pairs"])
    image_entry = cast("dict[str, object]", pairs[0]["image"])
    image_bytes = image_path.read_bytes()
    image_entry["size"] = len(image_bytes)
    image_entry["sha256"] = hashlib.sha256(image_bytes).hexdigest()
    pairing_path.write_bytes(_canonical_json_bytes(pairing))

    file_manifest_path = result.destination / "file_manifest.json"
    file_manifest = cast(
        "dict[str, object]",
        json.loads(file_manifest_path.read_bytes()),
    )
    files = cast("list[dict[str, object]]", file_manifest["files"])
    for entry in files:
        relative = cast("str", entry["path"])
        if relative not in {"images/00000001.tif", "pairing_manifest.json"}:
            continue
        content = (result.destination / relative).read_bytes()
        entry["size"] = len(content)
        entry["sha256"] = hashlib.sha256(content).hexdigest()
    file_manifest_path.write_bytes(_canonical_json_bytes(file_manifest))

    with pytest.raises(Data01ValidationError, match="differs from verified archives"):
        verify_historical_newspapers_promoted_dataset_v1(binding, destination=result.destination)


def test_public_acquisition_rejects_unbound_paths(tmp_path: Path) -> None:
    binding = load_historical_newspapers_gt_source_binding_v1()
    with pytest.raises(Data01ValidationError, match="bound external path"):
        verify_historical_newspapers_archives_v1(binding, quarantine=tmp_path)


def test_archive_binding_type_is_closed() -> None:
    binding = load_historical_newspapers_gt_source_binding_v1()
    archive = binding.archive("page_images")
    assert isinstance(archive, HistoricalNewspapersArchiveBinding)


@pytest.mark.auth_local_real
def test_real_promoted_historical_newspapers_ground_truth_revalidates() -> None:
    root = os.environ.get("ZEPHYR_P6_Q01_HISTORICAL_NEWSPAPERS_GT_ROOT")
    if root is None:
        pytest.skip("real Historical Newspapers GT proof requires explicit external runtime opt-in")
    binding = load_historical_newspapers_gt_source_binding_v1()
    destination = Path(root)

    result = verify_historical_newspapers_promoted_dataset_v1(
        binding,
        destination=destination,
    )

    assert result["verified"] is True
    assert result["page_count"] == 50
    assert result["file_count"] == 104
    assert result["unregistered_paths"] == []
    assert (
        hashlib.sha256((destination / "file_manifest.json").read_bytes()).hexdigest()
        == "f5326fee1842d96fecece207e10f4de7e2d25e971c1465945b2b2ffaeaeeffb0"
    )
    assert (
        hashlib.sha256((destination / "pairing_manifest.json").read_bytes()).hexdigest()
        == "286de77f3b07b17b77934ec9cb0fae350d92fdac9708d18093693b9b33a7a0a9"
    )

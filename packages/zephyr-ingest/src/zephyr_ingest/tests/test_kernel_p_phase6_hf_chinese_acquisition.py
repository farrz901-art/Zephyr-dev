from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import subprocess
import tarfile
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import BinaryIO, NoReturn, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_hf_chinese_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_acquisition import (
    HfChineseAcquisitionError,
    HfChineseAcquisitionLayout,
    HfChineseRemoteFile,
    run_hf_chinese_acquisition_test_seam_v1,
)


def _blob_id(value: bytes) -> str:
    digest = hashlib.sha1(usedforsecurity=False)
    digest.update(f"blob {len(value)}\0".encode())
    digest.update(value)
    return digest.hexdigest()


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _fixture_rows() -> tuple[dict[str, str], ...]:
    return (
        {"language": "zh", "markdown": "中文一", "pdf_name": "doc-a_1.pdf"},
        {"language": "zh", "markdown": "中文二", "pdf_name": "doc-a_2.pdf"},
        {"language": "en", "markdown": "English", "pdf_name": "doc-b_1.pdf"},
    )


def _fixture_assets(
    tmp_path: Path,
    *,
    extra_member: tarfile.TarInfo | None = None,
    omit_pdf: str | None = None,
) -> tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]]:
    rows = _fixture_rows()
    data = b"".join(
        (json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()
        for row in rows
    )
    archive_io = io.BytesIO()
    with tarfile.open(fileobj=archive_io, mode="w:gz") as archive:
        directory = tarfile.TarInfo("pdfs")
        directory.type = tarfile.DIRTYPE
        archive.addfile(directory)
        for row in rows:
            pdf_name = row["pdf_name"]
            if pdf_name == omit_pdf:
                continue
            payload = f"PDF:{pdf_name}".encode()
            member = tarfile.TarInfo(f"pdfs/{pdf_name}")
            member.size = len(payload)
            archive.addfile(member, io.BytesIO(payload))
        if extra_member is not None:
            payload = b"extra"
            extra_member.size = len(payload)
            archive.addfile(extra_member, io.BytesIO(payload))
    assets = {
        ".gitattributes": b"*.gz filter=lfs\n",
        "README.md": b"license: apache-2.0\nsampled from private document datasets\n",
        "data.jsonl": data,
        "pdfs.tar.gz": archive_io.getvalue(),
    }
    inventory = tuple(
        HfChineseRemoteFile(
            path=name,
            size_bytes=len(value),
            blob_id=("0" * 40 if name == "pdfs.tar.gz" else _blob_id(value)),
            lfs_sha256=(hashlib.sha256(value).hexdigest() if name == "pdfs.tar.gz" else None),
            content_sha256=(
                hashlib.sha256(value).hexdigest() if name in {"README.md", "data.jsonl"} else None
            ),
        )
        for name, value in sorted(assets.items())
    )
    del tmp_path
    return assets, inventory


def _layout(tmp_path: Path) -> HfChineseAcquisitionLayout:
    root = tmp_path / "external" / "ocrflux"
    return HfChineseAcquisitionLayout(
        root=root,
        materialized_root=root / "materialized",
        cache_root=root / "cache",
        staging_root=root / ".materialized.partial",
    )


def _terms_fetcher(url: str) -> bytes:
    if url.endswith("terms-of-service"):
        return b"Effective Date: September 15, 2022; use at your own risk"
    return b"Supported license metadata: apache-2.0"


def _downloader_for(
    assets: Mapping[str, bytes],
):
    def download(
        target: Path,
        cache_root: Path,
        inventory: Sequence[HfChineseRemoteFile],
    ) -> Mapping[str, Path]:
        del cache_root
        target.mkdir(parents=True)
        result: dict[str, Path] = {}
        for item in inventory:
            path = target / item.path
            path.write_bytes(assets[item.path])
            result[item.path] = path
        return result

    return download


@pytest.fixture
def fixture_contract(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    assets, inventory = _fixture_assets(tmp_path)
    monkeypatch.setattr(acquisition, "_EXPECTED_ROW_COUNT", 3)
    monkeypatch.setattr(acquisition, "_EXPECTED_ZH_ROW_COUNT", 2)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_REMOTE_FILES",
        tuple(
            (
                item.path,
                item.size_bytes,
                item.blob_id,
                item.lfs_sha256,
                item.content_sha256,
            )
            for item in inventory
        ),
    )
    return assets, inventory


def test_acquisition_materializes_exact_external_corpus_and_evidence(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)

    result = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )

    assert result.verification.row_count == 3
    assert result.verification.zh_row_count == 2
    assert result.verification.pdf_count == 3
    assert result.verification.document_group_count == 2
    assert result.repository_receipt["decision"] == (
        "pinned_public_hf_assets_materialized_in_external_quarantine"
    )
    assert (layout.corpus_root / "data.jsonl").is_file()
    assert sorted(path.name for path in (layout.corpus_root / "pdfs").iterdir()) == [
        "doc-a_1.pdf",
        "doc-a_2.pdf",
        "doc-b_1.pdf",
    ]
    assert not layout.staging_root.exists()
    assert not (layout.materialized_root / "source").exists()


def test_acquisition_is_offline_reverifiable_and_idempotent(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    first = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )

    def forbidden() -> Sequence[HfChineseRemoteFile]:
        raise AssertionError("network inventory must not be called for a verified acquisition")

    def forbidden_download(
        target: Path,
        cache_root: Path,
        inventory: Sequence[HfChineseRemoteFile],
    ) -> Mapping[str, Path]:
        del target, cache_root, inventory
        raise AssertionError("download called")

    second = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=lambda _: (_ for _ in ()).throw(AssertionError("terms fetch called")),
        inventory_loader=forbidden,
        downloader=forbidden_download,
    )

    assert second.verification == first.verification
    assert second.repository_receipt == first.repository_receipt


def test_acquisition_rebuilds_fresh_root_with_new_observation_time(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    observed_times = iter(("2026-09-17T08:00:00Z", "2026-09-17T09:00:00Z"))
    monkeypatch.setattr(acquisition, "_utc_now_string", lambda: next(observed_times))
    first = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    shutil.rmtree(layout.materialized_root)

    rebuilt = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
        trusted_receipt=first.repository_receipt,
    )

    assert rebuilt.verification == first.verification
    assert rebuilt.repository_receipt["dataset"] == first.repository_receipt["dataset"]
    first_terms = first.repository_receipt["terms_observation"]
    assert type(first_terms) is dict
    expected_terms = dict(cast("dict[str, object]", first_terms))
    expected_terms["observed_at_utc"] = "2026-09-17T09:00:00Z"
    assert rebuilt.repository_receipt["terms_observation"] == expected_terms
    assert (
        rebuilt.repository_receipt["evidence_sha256"] != first.repository_receipt["evidence_sha256"]
    )
    assert layout.materialized_root.is_dir()


def test_acquisition_rechecks_terms_before_remote_inventory(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    _, inventory = fixture_contract
    inventory_called = False

    def load_inventory() -> Sequence[HfChineseRemoteFile]:
        nonlocal inventory_called
        inventory_called = True
        return inventory

    def empty_download(
        target: Path,
        cache_root: Path,
        inventory: Sequence[HfChineseRemoteFile],
    ) -> Mapping[str, Path]:
        del target, cache_root, inventory
        return {}

    with pytest.raises(HfChineseAcquisitionError, match="terms semantics"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=_layout(tmp_path),
            terms_fetcher=lambda _: b"changed terms",
            inventory_loader=load_inventory,
            downloader=empty_download,
        )

    assert inventory_called is False


def test_acquisition_rejects_remote_inventory_drift(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    drifted = (*inventory[:-1], HfChineseRemoteFile("extra", 1, "0" * 40, None, None))

    with pytest.raises(HfChineseAcquisitionError, match="remote inventory drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=_layout(tmp_path),
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: drifted,
            downloader=_downloader_for(assets),
        )


def test_acquisition_recovers_only_a_bound_interrupted_transaction(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    layout.staging_root.mkdir(parents=True)
    (layout.staging_root / ".acquisition_transaction.json").write_text(
        json.dumps(
            {
                "gate_id": "Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01",
                "repository_id": "ChatDOC/OCRFlux-bench-single",
                "revision_sha": "2ef2080038c7ce9696e34d2b59a7e81c3eb0c600",
                "state": "materializing",
            }
        ),
        encoding="utf-8",
    )
    (layout.staging_root / "partial.bin").write_bytes(b"partial")

    result = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )

    assert result.verification.pdf_count == 3
    assert not layout.staging_root.exists()


def test_acquisition_rejects_unbound_stale_staging(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    layout.staging_root.mkdir(parents=True)
    (layout.staging_root / "unknown.bin").write_bytes(b"unknown")

    with pytest.raises(HfChineseAcquisitionError, match="staging marker is missing"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


def test_acquisition_rejects_download_hash_drift(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    tampered = dict(assets)
    tampered["README.md"] += b"tampered"

    with pytest.raises(HfChineseAcquisitionError, match="size drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=_layout(tmp_path),
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(tampered),
        )


def test_acquisition_rejects_unsafe_archive_member(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    extra = tarfile.TarInfo("../escape.pdf")
    assets, inventory = _fixture_assets(tmp_path, extra_member=extra)
    monkeypatch.setattr(acquisition, "_EXPECTED_ROW_COUNT", 3)
    monkeypatch.setattr(acquisition, "_EXPECTED_ZH_ROW_COUNT", 2)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_REMOTE_FILES",
        tuple((x.path, x.size_bytes, x.blob_id, x.lfs_sha256, x.content_sha256) for x in inventory),
    )

    with pytest.raises(HfChineseAcquisitionError, match="member path is unsafe"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=_layout(tmp_path),
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )
    assert not _layout(tmp_path).staging_root.exists()


def test_acquisition_rejects_missing_or_unreferenced_archive_pdf(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, inventory = _fixture_assets(tmp_path, omit_pdf="doc-b_1.pdf")
    monkeypatch.setattr(acquisition, "_EXPECTED_ROW_COUNT", 3)
    monkeypatch.setattr(acquisition, "_EXPECTED_ZH_ROW_COUNT", 2)
    monkeypatch.setattr(
        acquisition,
        "_EXPECTED_REMOTE_FILES",
        tuple((x.path, x.size_bytes, x.blob_id, x.lfs_sha256, x.content_sha256) for x in inventory),
    )

    with pytest.raises(HfChineseAcquisitionError, match="mapping is incomplete"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=_layout(tmp_path),
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


def test_acquisition_rechecks_archive_hash_after_extraction(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, inventory = fixture_contract
    call_count = 0

    def drift_after_extraction(stream: BinaryIO) -> tuple[int, str]:
        nonlocal call_count
        call_count += 1
        stream.seek(0)
        raw = stream.read()
        stream.seek(0)
        size = len(raw)
        sha256 = hashlib.sha256(raw).hexdigest()
        if call_count == 2:
            return size, "0" * 64
        return size, sha256

    monkeypatch.setattr(acquisition, "_hash_open_file", drift_after_extraction)
    layout = _layout(tmp_path)

    with pytest.raises(HfChineseAcquisitionError, match="archive changed during extraction"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )

    assert not layout.materialized_root.exists()
    assert not layout.staging_root.exists()


def test_acquisition_verifies_staging_before_atomic_publication(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)

    def reject_candidate(
        candidate_layout: HfChineseAcquisitionLayout,
        *,
        materialized_root: Path | None = None,
        trusted_receipt: Mapping[str, object] | None = None,
    ) -> NoReturn:
        del candidate_layout, materialized_root, trusted_receipt
        raise HfChineseAcquisitionError("forced prepublication verification failure")

    monkeypatch.setattr(acquisition, "_verify_materialized", reject_candidate)

    with pytest.raises(HfChineseAcquisitionError, match="prepublication verification failure"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )

    assert not layout.materialized_root.exists()
    assert not layout.staging_root.exists()


def test_offline_verification_rejects_pdf_tampering(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    (layout.corpus_root / "pdfs" / "doc-a_1.pdf").write_bytes(b"tampered")

    with pytest.raises(HfChineseAcquisitionError, match="size drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


def test_offline_verification_rejects_resealed_asset_tampering(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    accepted = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    pdf = layout.corpus_root / "pdfs" / "doc-a_1.pdf"
    changed = b"RESEALED-TAMPERED-PDF"
    pdf.write_bytes(changed)
    manifest_path = layout.evidence_root / "pdf_asset_manifest.jsonl"
    manifest_rows = [json.loads(line) for line in manifest_path.read_text("utf-8").splitlines()]
    for row in manifest_rows:
        if row["pdf_name"] == pdf.name:
            row["size_bytes"] = len(changed)
            row["sha256"] = hashlib.sha256(changed).hexdigest()
    manifest_raw = b"".join(_canonical_json_bytes(row) for row in manifest_rows)
    manifest_path.write_bytes(manifest_raw)
    manifest_sha256 = hashlib.sha256(manifest_raw).hexdigest()
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text("utf-8"))
    receipt["dataset"]["pdf_manifest_sha256"] = manifest_sha256
    receipt["dataset"]["corpus_bytes"] = (layout.corpus_root / "data.jsonl").stat().st_size + sum(
        row["size_bytes"] for row in manifest_rows
    )
    unsigned = dict(receipt)
    unsigned.pop("evidence_sha256")
    receipt["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    receipt_path.write_bytes(_canonical_json_bytes(receipt))

    with pytest.raises(HfChineseAcquisitionError, match="trusted receipt identity drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
            trusted_receipt=accepted.repository_receipt,
        )


def test_offline_verification_rejects_resealed_terms_evidence(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    accepted = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    terms_path = layout.evidence_root / "terms_observation.json"
    terms = json.loads(terms_path.read_text("utf-8"))
    terms["observed_at_utc"] = "2099-01-01T00:00:00Z"
    terms["hugging_face_terms_sha256"] = "0" * 64
    terms_path.write_bytes(_canonical_json_bytes(terms))
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text("utf-8"))
    receipt["terms_observation"] = terms
    unsigned = dict(receipt)
    unsigned.pop("evidence_sha256")
    receipt["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    receipt_path.write_bytes(_canonical_json_bytes(receipt))

    with pytest.raises(HfChineseAcquisitionError, match="trusted receipt identity drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
            trusted_receipt=accepted.repository_receipt,
        )


@pytest.mark.parametrize(
    "observed_at_utc",
    [
        "2026-9-7T8:0:0Z",
        "2026-09-17T08:00:00z",
        "2026-09-17T08:00:00+00:00",
        "2026-09-17T08:00:00.000Z",
        "2026-02-30T08:00:00Z",
    ],
)
def test_offline_verification_rejects_noncanonical_or_invalid_terms_timestamp(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    observed_at_utc: str,
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    accepted = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    terms_path = layout.evidence_root / "terms_observation.json"
    terms = json.loads(terms_path.read_text("utf-8"))
    terms["observed_at_utc"] = observed_at_utc
    terms_path.write_bytes(_canonical_json_bytes(terms))
    receipt_path = layout.evidence_root / "acquisition_receipt.json"
    receipt = json.loads(receipt_path.read_text("utf-8"))
    receipt["terms_observation"] = terms
    unsigned = dict(receipt)
    unsigned.pop("evidence_sha256")
    receipt["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    receipt_path.write_bytes(_canonical_json_bytes(receipt))

    with pytest.raises(HfChineseAcquisitionError, match="terms observation timestamp drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
            trusted_receipt=accepted.repository_receipt,
        )


def test_offline_verification_rejects_file_added_during_verification(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    accepted = run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    original_parse = cast(
        "Callable[[Path], tuple[dict[str, str], ...]]",
        getattr(acquisition, "_parse_data_jsonl"),
    )

    def add_unexpected_file(path: Path) -> tuple[dict[str, str], ...]:
        (layout.materialized_root / "unexpected.bin").write_bytes(b"unregistered")
        return original_parse(path)

    monkeypatch.setattr(acquisition, "_parse_data_jsonl", add_unexpected_file)

    with pytest.raises(HfChineseAcquisitionError, match="changed during verification"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
            trusted_receipt=accepted.repository_receipt,
        )


def test_offline_verification_rejects_duplicate_manifest_identity(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    manifest_path = layout.evidence_root / "pdf_asset_manifest.jsonl"
    rows = manifest_path.read_text("utf-8").splitlines()
    manifest_path.write_text("\n".join((rows[0], rows[0], rows[2])) + "\n", encoding="utf-8")

    with pytest.raises(HfChineseAcquisitionError, match="manifest value drifted"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


def test_offline_verification_rejects_materialized_root_link(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    real_root = layout.root / "materialized-real"
    layout.materialized_root.replace(real_root)
    try:
        layout.materialized_root.symlink_to(real_root, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    with pytest.raises(HfChineseAcquisitionError, match="root is unsafe"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows junction proof")
def test_offline_verification_rejects_materialized_root_junction(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    real_root = layout.root / "materialized-real"
    layout.materialized_root.replace(real_root)
    completed = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(layout.materialized_root), str(real_root)],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        pytest.skip(f"junction creation is unavailable: {completed.stderr.strip()}")

    with pytest.raises(HfChineseAcquisitionError, match="root is unsafe"):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


@pytest.mark.parametrize(
    ("relative_path", "expected_error"),
    [
        ("evidence/acquisition_receipt.json", "acquisition receipt keys drifted"),
        ("evidence/source_inventory.json", "source inventory binding drifted"),
        ("evidence/terms_observation.json", "materialized acquisition binding drifted"),
    ],
)
def test_offline_verification_rejects_control_evidence_tampering(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
    relative_path: str,
    expected_error: str,
) -> None:
    assets, inventory = fixture_contract
    layout = _layout(tmp_path)
    run_hf_chinese_acquisition_test_seam_v1(
        layout=layout,
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    target = layout.materialized_root.joinpath(*relative_path.split("/"))
    payload = json.loads(target.read_text("utf-8"))
    payload["tampered"] = True
    target.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(HfChineseAcquisitionError, match=expected_error):
        run_hf_chinese_acquisition_test_seam_v1(
            layout=layout,
            terms_fetcher=_terms_fetcher,
            inventory_loader=lambda: inventory,
            downloader=_downloader_for(assets),
        )


def test_public_repository_receipt_contains_no_absolute_path_or_asset_bytes(
    tmp_path: Path,
    fixture_contract: tuple[dict[str, bytes], tuple[HfChineseRemoteFile, ...]],
) -> None:
    assets, inventory = fixture_contract
    result = run_hf_chinese_acquisition_test_seam_v1(
        layout=_layout(tmp_path),
        terms_fetcher=_terms_fetcher,
        inventory_loader=lambda: inventory,
        downloader=_downloader_for(assets),
    )
    serialized = json.dumps(result.repository_receipt, sort_keys=True)

    assert str(tmp_path) not in serialized
    assert "markdown" not in serialized
    assert "doc-a_1.pdf" not in serialized
    assert result.repository_receipt["nonclaims"] == [
        "legal_clearance_not_claimed",
        "per_asset_rights_clearance_not_claimed",
        "original_document_redistribution_not_authorized",
        "commercial_product_use_not_authorized",
        "chinese_slice_authority_not_claimed",
        "evaluation_role_membership_not_claimed",
        "sealed_holdout_not_claimed",
        "ocr_provider_execution_not_claimed",
        "ocr_quality_not_claimed",
        "production_readiness_not_claimed",
        "phase6_complete_not_claimed",
    ]


def test_default_layout_requires_explicit_external_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(acquisition.P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV, raising=False)

    with pytest.raises(HfChineseAcquisitionError, match="is required"):
        acquisition.default_hf_chinese_acquisition_layout_v1()


def test_default_layout_rejects_repository_root(monkeypatch: pytest.MonkeyPatch) -> None:
    repository = Path(acquisition.__file__).resolve().parents[5]
    monkeypatch.setenv(
        acquisition.P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV,
        str(repository / "forbidden-corpus"),
    )

    with pytest.raises(HfChineseAcquisitionError, match="outside the repository"):
        acquisition.default_hf_chinese_acquisition_layout_v1()


def test_checked_in_receipt_binds_real_acquisition_evidence() -> None:
    receipt = acquisition.load_hf_chinese_acquisition_receipt_v1()

    assert receipt["evidence_sha256"] == (
        "54b58a6145e71cea71eb2becd899c4526636c808ebba70aa211a7a2f7e684f7a"
    )
    dataset = receipt["dataset"]
    assert type(dataset) is dict
    assert dataset["pdf_count"] == 2_000
    assert dataset["document_group_count"] == 853
    assert dataset["archive_sha256"] == (
        "4cd5b1815cc59c69a64038c7dde7bef418f60e00c4b6e512c9b0dd445f28c95f"
    )


def test_checked_in_receipt_rejects_resealed_tampering(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receipt = json.loads(acquisition.P6_Q01_HF_CHINESE_ACQUISITION_RECEIPT_PATH.read_text("utf-8"))
    receipt["authority_effect"]["provider_executed"] = True
    unsigned = dict(receipt)
    unsigned.pop("evidence_sha256")
    receipt["evidence_sha256"] = hashlib.sha256(
        (
            json.dumps(unsigned, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode()
    ).hexdigest()
    tampered = tmp_path / "receipt.json"
    tampered.write_text(
        json.dumps(receipt, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        acquisition,
        "P6_Q01_HF_CHINESE_ACQUISITION_FILE_SHA256",
        hashlib.sha256(tampered.read_bytes()).hexdigest(),
    )

    with pytest.raises(HfChineseAcquisitionError, match="authority effect drifted"):
        acquisition.load_hf_chinese_acquisition_receipt_v1(tampered)

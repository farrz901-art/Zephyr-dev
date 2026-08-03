from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import urllib.request
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import (
    kernel_p_phase6_scan_authority_replacement_acquisition as acquisition,
)
from zephyr_ingest.testing.kernel_p_phase6_data01 import ArchiveInspection, ArchiveLimits
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_acquisition import (
    P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID,
    P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA,
    ScanAuthorityReplacementAcquisitionError,
    ScanAuthorityReplacementFileBinding,
    ScanAuthorityReplacementSourceBinding,
    build_scan_authority_replacement_source_binding_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_MAPPING_HEADER = (
    "directory name in data publication,"
    "PPN in the digitised collections of the Staatsbibliothek zu Berlin,"
    "link to work in the digitised collections\r\n"
)
_ALIAS_SOURCE = "glauanno_66072944X_Erster Teil I"
_ALIAS_CORPUS = "glauanno_66072944X_Erster_Teil_I"


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _md5(value: bytes) -> str:
    return hashlib.md5(value, usedforsecurity=False).hexdigest()


def _canonical(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _corpus_files() -> dict[str, bytes]:
    return {
        "alpha/OCR-D-GT-PAGE_00000001.xml": b"<PcGts>alpha</PcGts>",
        "alpha/OCR-D-IMG/OCR-D-IMG_00000001.tif": b"II*alpha-tif",
        f"{_ALIAS_CORPUS}/OCR-D-GT-PAGE_00000002.xml": b"<PcGts>alias</PcGts>",
        f"{_ALIAS_CORPUS}/OCR-D-IMG/OCR-D-IMG_00000002.tif": b"II*alias-tif",
    }


def _archive_bytes(
    files: Mapping[str, bytes] | None = None,
    *,
    extra_path: str | None = None,
) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path, content in (files or _corpus_files()).items():
            archive.writestr(path, content)
        if extra_path is not None:
            archive.writestr(extra_path, b"unexpected")
    return stream.getvalue()


def _file_listing(paths: tuple[str, ...] | None = None) -> bytes:
    selected = paths or tuple(_corpus_files())
    rows = [",filename", *(f"{index},{path}" for index, path in enumerate(selected, start=1))]
    return ("\r\n".join(rows) + "\r\n").encode("utf-8")


def _directory_mapping(*, alias_source: str = _ALIAS_SOURCE) -> bytes:
    return (
        _MAPPING_HEADER
        + "alpha,PPN0001,https://digital.staatsbibliothek-berlin.de/werkansicht/?PPN=PPN0001\r\n"
        + f"{alias_source},PPN0002,"
        "https://digital.staatsbibliothek-berlin.de/werkansicht/?PPN=PPN0002\r\n"
    ).encode("utf-8")


def _binding_and_payloads(
    *,
    archive: bytes | None = None,
    listing: bytes | None = None,
    mapping: bytes | None = None,
    expected_file_listing_count: int = 4,
) -> tuple[ScanAuthorityReplacementSourceBinding, dict[str, bytes]]:
    payloads = {
        "MappingDirectoryName-PPN.csv": mapping or _directory_mapping(),
        "OCR-D-GT-VD-SBB-filelisting.csv": listing or _file_listing(),
        "OCR-D-GT-VD-SBB.md": b"# Synthetic official metadata\n",
        "OCR-D-GT-VD-SBB.zip": archive or _archive_bytes(),
    }
    files = tuple(
        ScanAuthorityReplacementFileBinding(
            key=key,
            size_bytes=len(value),
            md5=_md5(value),
            sha256=_sha256(value),
            download_url=(f"https://zenodo.org/api/records/17395956/files/{key}/content"),
        )
        for key, value in payloads.items()
    )
    return (
        ScanAuthorityReplacementSourceBinding(
            dataset_id="ocr-d-gt-vd-sbb",
            release_version="1",
            record_id=17_395_956,
            selector_semantic_sha256=(
                "cc3c39d93af866f235b59e15cc0d57bc202a91cdc4606e6cb9706d979332ffe8"
            ),
            selector_file_sha256=(
                "18b94b685b5e8bd35f70e57c8965240cc6d48637755605879310cd66d170c28b"
            ),
            expected_file_listing_count=expected_file_listing_count,
            expected_page_pair_count=2,
            expected_work_group_count=2,
            expected_alias_source=_ALIAS_SOURCE,
            expected_alias_corpus=_ALIAS_CORPUS,
            archive_limits=ArchiveLimits(
                max_member_count=16,
                max_member_bytes=1024 * 1024,
                max_total_uncompressed_bytes=4 * 1024 * 1024,
                max_compression_ratio=100.0,
            ),
            files=files,
        ),
        payloads,
    )


def _write_verified_files(
    root: Path,
    payloads: Mapping[str, bytes],
) -> dict[str, Path]:
    root.mkdir(parents=True)
    paths: dict[str, Path] = {}
    for key, value in payloads.items():
        path = root / f"{key}.verified"
        path.write_bytes(value)
        paths[key] = path
    return paths


@dataclass(frozen=True)
class _SyntheticAcquisition:
    destination: Path


class _FakeDownloadResponse(io.BytesIO):
    headers: Mapping[str, str]

    def __init__(
        self,
        payload: bytes,
        *,
        url: str,
        status: int = 200,
        content_range: str | None = None,
    ) -> None:
        super().__init__(payload)
        self.headers = {"Content-Length": str(len(payload))}
        if content_range is not None:
            self.headers["Content-Range"] = content_range
        self._url = url
        self._status = status

    def geturl(self) -> str:
        return self._url

    def getcode(self) -> int:
        return self._status


class _FullBodyThenRetryableErrorResponse(_FakeDownloadResponse):
    def __init__(self, payload: bytes, *, url: str) -> None:
        super().__init__(payload, url=url)
        self._body_returned = False

    def read(self, size: int | None = -1) -> bytes:
        if self._body_returned:
            raise OSError("connection reset after complete response body")
        self._body_returned = True
        return super().read(size)


def _allow_synthetic_binding(
    supplied: ScanAuthorityReplacementSourceBinding,
    *,
    expected: ScanAuthorityReplacementSourceBinding,
) -> None:
    assert supplied == expected


def _allow_test_runtime_root(supplied: Path, *, expected: Path) -> Path:
    assert supplied == expected
    return expected


def _materialize(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    archive: bytes | None = None,
    listing: bytes | None = None,
    mapping: bytes | None = None,
    expected_file_listing_count: int = 4,
) -> _SyntheticAcquisition:
    binding, payloads = _binding_and_payloads(
        archive=archive,
        listing=listing,
        mapping=mapping,
        expected_file_listing_count=expected_file_listing_count,
    )
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    _write_verified_files(quarantine, payloads)

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_synthetic_binding(supplied: ScanAuthorityReplacementSourceBinding) -> None:
        _allow_synthetic_binding(supplied, expected=binding)

    def allow_test_runtime_root(supplied: Path) -> Path:
        assert supplied in {
            tmp_path,
            Path(acquisition.P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT),
        }
        return tmp_path

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_binding", allow_synthetic_binding)
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    result = acquisition.materialize_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        retrieved_at=datetime(2026, 8, 3, tzinfo=UTC),
    )
    return _SyntheticAcquisition(result.destination)


def _rehash_evidence(destination: Path, name: str) -> None:
    evidence = destination / "evidence" / name
    manifest_path = destination / "acquisition_manifest.json"
    manifest = cast("dict[str, object]", json.loads(manifest_path.read_bytes()))
    hashes = cast("dict[str, object]", manifest["evidence_sha256"])
    hashes[name] = _sha256(evidence.read_bytes())
    manifest_path.write_bytes(_canonical(manifest))


def test_checked_in_selector_builds_exact_acquisition_binding() -> None:
    binding = build_scan_authority_replacement_source_binding_v1()

    assert binding.dataset_id == "ocr-d-gt-vd-sbb"
    assert binding.record_id == 17_395_956
    assert binding.expected_file_listing_count == 696
    assert binding.expected_page_pair_count == 348
    assert binding.expected_work_group_count == 67
    assert {item.key for item in binding.files} == {
        "MappingDirectoryName-PPN.csv",
        "OCR-D-GT-VD-SBB-filelisting.csv",
        "OCR-D-GT-VD-SBB.md",
        "OCR-D-GT-VD-SBB.zip",
    }
    archive = binding.by_key("OCR-D-GT-VD-SBB.zip")
    assert archive.size_bytes == 796_742_989
    assert archive.sha256 == "19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975"


def test_synthetic_full_page_acquisition_is_closed_and_repeatable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)

    first = acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)
    second = acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)

    assert first == second
    assert first.corpus_file_count == 4
    assert first.page_pair_count == 2
    assert first.work_group_count == 2
    manifest = json.loads((materialized.destination / "acquisition_manifest.json").read_bytes())
    assert manifest["schema_version"] == P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA
    assert manifest["gate_id"] == P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID
    assert manifest["nonclaims"] == [
        "scan_slice_authority_not_claimed",
        "scan_adapter_not_claimed",
        "evaluation_role_membership_not_claimed",
        "sealed_holdout_not_claimed",
        "mandatory_slice_coverage_complete_not_claimed",
        "ocr_provider_executed_not_claimed",
        "ocr_provider_quality_not_claimed",
        "threshold_calibration_not_claimed",
        "production_readiness_not_claimed",
        "phase6_complete_not_claimed",
    ]


@pytest.mark.parametrize("unsafe_path", ["../escape.txt", "/absolute.txt", "C:/escape.txt"])
def test_archive_path_escape_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unsafe_path: str,
) -> None:
    archive = _archive_bytes(extra_path=unsafe_path)

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="archive safety inspection"):
        _materialize(tmp_path, monkeypatch, archive=archive)


def test_archive_must_match_official_file_listing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listed = (*tuple(_corpus_files())[:-1], "alpha/OCR-D-GT-PAGE_99999999.xml")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="official file listing",
    ):
        _materialize(tmp_path, monkeypatch, listing=_file_listing(listed))


def test_archive_path_replacement_cannot_change_extracted_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive_path = (
        tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1" / "OCR-D-GT-VD-SBB.zip.verified"
    )
    forged_files = dict.fromkeys(_corpus_files(), b"forged")
    replacement = tmp_path / "replacement.zip"
    replacement.write_bytes(_archive_bytes(forged_files))
    original_inspect = acquisition.inspect_open_zip_safely
    replacement_succeeded = False

    def replace_during_inspection(
        archive: zipfile.ZipFile,
        *,
        limits: ArchiveLimits,
    ) -> ArchiveInspection:
        nonlocal replacement_succeeded
        inspection = original_inspect(archive, limits=limits)
        try:
            replacement.replace(archive_path)
            replacement_succeeded = True
        except OSError:
            pass
        return inspection

    monkeypatch.setattr(acquisition, "inspect_open_zip_safely", replace_during_inspection)
    if replacement_succeeded:
        pytest.fail("archive replacement state changed before inspection callback")
    materialized: _SyntheticAcquisition | None = None
    failure_message: str | None = None
    try:
        materialized = _materialize(tmp_path, monkeypatch)
    except ScanAuthorityReplacementAcquisitionError as exc:
        failure_message = str(exc)
    if replacement_succeeded:
        assert replacement_succeeded
        assert failure_message is not None
        assert "bound file changed while open" in failure_message
        return
    assert failure_message is None
    assert materialized is not None
    extracted = materialized.destination / "corpus" / "alpha" / "OCR-D-GT-PAGE_00000001.xml"
    assert extracted.read_bytes() == _corpus_files()["alpha/OCR-D-GT-PAGE_00000001.xml"]


def test_missing_pair_side_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus = _corpus_files()
    corpus.pop(f"{_ALIAS_CORPUS}/OCR-D-IMG/OCR-D-IMG_00000002.tif")
    archive = _archive_bytes(corpus)
    listing = _file_listing(tuple(corpus))
    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="pairing drifted"):
        _materialize(
            tmp_path,
            monkeypatch,
            archive=archive,
            listing=listing,
            expected_file_listing_count=3,
        )


def test_only_pinned_directory_alias_is_accepted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="does not reconcile"):
        _materialize(tmp_path, monkeypatch, mapping=_directory_mapping(alias_source="other"))


def test_corpus_byte_tamper_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    target = materialized.destination / "corpus" / "alpha" / "OCR-D-GT-PAGE_00000001.xml"
    target.write_bytes(b"tampered")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="file size drifted|drifted"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_corpus_and_manifest_tamper_is_rejected_against_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    target = materialized.destination / "corpus" / "alpha" / "OCR-D-GT-PAGE_00000001.xml"
    replacement = b"<PcGts>forged</PcGts>"
    target.write_bytes(replacement)
    manifest_path = materialized.destination / "evidence" / "corpus_file_manifest.json"
    manifest = cast("dict[str, object]", json.loads(manifest_path.read_bytes()))
    files = cast("list[dict[str, object]]", manifest["files"])
    entry = next(
        item
        for item in files
        if item["path"] == target.relative_to(materialized.destination / "corpus").as_posix()
    )
    entry["size_bytes"] = len(replacement)
    entry["sha256"] = _sha256(replacement)
    manifest_path.write_bytes(_canonical(manifest))
    _rehash_evidence(materialized.destination, "corpus_file_manifest.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="differs from the verified archive",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_archive_inspection_tamper_is_rejected_against_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "archive_inspection.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    total_bytes = cast("int", payload["total_uncompressed_bytes"])
    payload["total_uncompressed_bytes"] = total_bytes + 1
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "archive_inspection.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="differs from the verified archive",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_pair_reference_tamper_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "page_pair_manifest.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    pairs = cast("list[dict[str, object]]", payload["pairs"])
    pairs[0]["image_path"] = pairs[1]["image_path"]
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "page_pair_manifest.json")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="page-pair reference"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_alias_tamper_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "work_group_manifest.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    alias = cast("dict[str, object]", payload["alias_reconciliation"])
    alias["status"] = "silently_normalized"
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "work_group_manifest.json")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="alias reconciliation"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_work_mapping_tamper_is_rejected_against_source_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "work_group_manifest.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    groups = cast("list[dict[str, object]]", payload["work_groups"])
    groups[0]["ppn"] = "PPNFORGED"
    groups[0]["source_url"] = "https://digital.staatsbibliothek-berlin.de/forged"
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "work_group_manifest.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="work-group alias binding drifted",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_page_pair_reordering_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "page_pair_manifest.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    pairs = cast("list[dict[str, object]]", payload["pairs"])
    payload["pairs"] = list(reversed(pairs))
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "page_pair_manifest.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="page-pair canonical order drifted",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_work_group_reordering_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "work_group_manifest.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    groups = cast("list[dict[str, object]]", payload["work_groups"])
    payload["work_groups"] = list(reversed(groups))
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "work_group_manifest.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="work-group page closure drifted",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_rehashed_source_receipt_tamper_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "source_receipt.json"
    payload = cast("dict[str, object]", json.loads(path.read_bytes()))
    payload["record_id"] = 1
    path.write_bytes(_canonical(payload))
    _rehash_evidence(materialized.destination, "source_receipt.json")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="source receipt"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_duplicate_key_evidence_is_rejected_even_when_rehashed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "source_receipt.json"
    payload = path.read_text(encoding="utf-8").replace(
        '  "record_id": 17395956,',
        '  "record_id": 1,\n  "record_id": 17395956,',
    )
    path.write_text(payload, encoding="utf-8")
    _rehash_evidence(materialized.destination, "source_receipt.json")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="duplicate JSON key"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_oversized_json_evidence_is_rejected_before_parsing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    path = materialized.destination / "evidence" / "source_receipt.json"
    path.write_bytes(b"{" + b" " * (9 * 1024 * 1024) + b"}")
    _rehash_evidence(materialized.destination, "source_receipt.json")

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="exceeds its bounded regular-file contract",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_unregistered_output_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    (materialized.destination / "corpus" / "unexpected.bin").write_bytes(b"unexpected")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="output closure"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_complete_partial_download_is_verified_before_promotion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        (quarantine / f".{key}.partial").write_bytes(payload)

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    results = acquisition.download_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        timeout_seconds=1.0,
    )

    assert set(results) == set(payloads)
    for key, payload in payloads.items():
        assert results[key].name == f"{key}.verified"
        assert results[key].read_bytes() == payload
        assert not (quarantine / f".{key}.partial").exists()


def test_zero_byte_partial_download_restarts_without_exhausting_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        partial = quarantine / f".{key}.partial"
        partial.write_bytes(b"" if key == selected.key else payload)
    response = _FakeDownloadResponse(payloads[selected.key], url=selected.download_url)

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def return_response(_request: object, *, timeout: float) -> _FakeDownloadResponse:
        assert timeout == 1.0
        return response

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", return_response)

    results = acquisition.download_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        timeout_seconds=1.0,
    )

    assert results[selected.key].read_bytes() == payloads[selected.key]
    assert not (quarantine / f".{selected.key}.partial").exists()


def test_complete_body_before_retryable_eof_is_promoted_without_second_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        (quarantine / f".{key}.partial").write_bytes(b"" if key == selected.key else payload)
    response = _FullBodyThenRetryableErrorResponse(
        payloads[selected.key],
        url=selected.download_url,
    )
    network_calls = 0

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def return_response(
        _request: urllib.request.Request,
        *,
        timeout: float,
    ) -> _FullBodyThenRetryableErrorResponse:
        nonlocal network_calls
        assert timeout == 1.0
        network_calls += 1
        if network_calls != 1:
            pytest.fail("a complete verified partial triggered another network request")
        return response

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", return_response)

    results = acquisition.download_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        timeout_seconds=1.0,
    )

    assert network_calls == 1
    assert results[selected.key].read_bytes() == payloads[selected.key]


def test_complete_body_is_not_promoted_when_local_fsync_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        path = (
            quarantine / f".{key}.partial"
            if key == selected.key
            else quarantine / f"{key}.verified"
        )
        path.write_bytes(b"" if key == selected.key else payload)
    response = _FakeDownloadResponse(payloads[selected.key], url=selected.download_url)
    network_calls = 0

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def return_response(
        _request: urllib.request.Request,
        *,
        timeout: float,
    ) -> _FakeDownloadResponse:
        nonlocal network_calls
        assert timeout == 1.0
        network_calls += 1
        return response

    def fail_fsync(_fd: int) -> None:
        raise OSError("simulated local durability failure")

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", return_response)
    monkeypatch.setattr(acquisition.os, "fsync", fail_fsync)

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="could not be persisted safely",
    ):
        acquisition.download_scan_authority_replacement_files_v1(
            runtime_root=tmp_path,
            timeout_seconds=1.0,
        )

    assert network_calls == 1
    assert not (quarantine / f"{selected.key}.verified").exists()
    assert not (quarantine / f".{selected.key}.partial").exists()


def test_failed_durability_and_cleanup_cannot_be_promoted_on_reentry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    selected_partial = quarantine / f".{selected.key}.partial"
    for key, payload in payloads.items():
        path = selected_partial if key == selected.key else quarantine / f"{key}.verified"
        path.write_bytes(b"" if key == selected.key else payload)
    response = _FakeDownloadResponse(payloads[selected.key], url=selected.download_url)
    real_fsync = acquisition.os.fsync
    real_unlink = Path.unlink
    network_calls = 0

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def return_response(
        _request: urllib.request.Request,
        *,
        timeout: float,
    ) -> _FakeDownloadResponse:
        nonlocal network_calls
        assert timeout == 1.0
        network_calls += 1
        return response

    def fail_fsync(_fd: int) -> None:
        raise OSError("simulated local durability failure")

    def fail_selected_unlink(self: Path, *, missing_ok: bool = False) -> None:
        if self == selected_partial:
            raise PermissionError("simulated cleanup failure")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", return_response)
    monkeypatch.setattr(acquisition.os, "fsync", fail_fsync)
    monkeypatch.setattr(Path, "unlink", fail_selected_unlink)

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="failed partial could not be removed safely",
    ):
        acquisition.download_scan_authority_replacement_files_v1(
            runtime_root=tmp_path,
            timeout_seconds=1.0,
        )
    assert selected_partial.exists()
    assert not (quarantine / f"{selected.key}.verified").exists()
    assert network_calls == 1

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="could not be persisted safely",
    ):
        acquisition.download_scan_authority_replacement_files_v1(
            runtime_root=tmp_path,
            timeout_seconds=1.0,
        )
    assert selected_partial.exists()
    assert not (quarantine / f"{selected.key}.verified").exists()
    assert network_calls == 1

    monkeypatch.setattr(acquisition.os, "fsync", real_fsync)
    results = acquisition.download_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        timeout_seconds=1.0,
    )

    assert results[selected.key].read_bytes() == payloads[selected.key]
    assert not selected_partial.exists()
    assert network_calls == 1


def test_nonzero_partial_uses_strict_range_and_promotes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    payload = payloads[selected.key]
    prefix_size = len(payload) // 2
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, value in payloads.items():
        partial_payload = value[:prefix_size] if key == selected.key else value
        (quarantine / f".{key}.partial").write_bytes(partial_payload)
    expected_range = f"bytes {prefix_size}-{len(payload) - 1}/{len(payload)}"
    response = _FakeDownloadResponse(
        payload[prefix_size:],
        url=selected.download_url,
        status=206,
        content_range=expected_range,
    )
    observed_ranges: list[str | None] = []

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def return_response(
        request: urllib.request.Request,
        *,
        timeout: float,
    ) -> _FakeDownloadResponse:
        assert timeout == 1.0
        observed_ranges.append(request.get_header("Range"))
        return response

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", return_response)

    results = acquisition.download_scan_authority_replacement_files_v1(
        runtime_root=tmp_path,
        timeout_seconds=1.0,
    )

    assert observed_ranges == [f"bytes={prefix_size}-"]
    assert results[selected.key].read_bytes() == payload


def test_complete_partial_with_wrong_hash_is_rejected_without_network(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        value = b"x" * len(payload) if key == selected.key else payload
        (quarantine / f".{key}.partial").write_bytes(value)

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    def unexpected_network_read(*_args: object, **_kwargs: object) -> object:
        pytest.fail("an invalid complete partial reached the network")

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", unexpected_network_read)

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="downloaded file identity drifted",
    ):
        acquisition.download_scan_authority_replacement_files_v1(
            runtime_root=tmp_path,
            timeout_seconds=1.0,
        )

    assert not (quarantine / f"{selected.key}.verified").exists()


def test_hard_linked_partial_is_rejected_before_network_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, payloads = _binding_and_payloads()
    selected = binding.by_key("OCR-D-GT-VD-SBB.md")
    quarantine = tmp_path / "quarantine" / "ocr-d-gt-vd-sbb" / "1"
    quarantine.mkdir(parents=True)
    for key, payload in payloads.items():
        if key != selected.key:
            (quarantine / f".{key}.partial").write_bytes(payload)
    outside = tmp_path / "outside.partial"
    outside.write_bytes(payloads[selected.key][:1])
    partial = quarantine / f".{selected.key}.partial"
    try:
        os.link(outside, partial)
    except OSError as exc:
        pytest.skip(f"hardlink creation unavailable: {exc}")

    def unexpected_network_read(*_args: object, **_kwargs: object) -> object:
        pytest.fail("hard-linked partial reached the network")

    def selected_binding() -> ScanAuthorityReplacementSourceBinding:
        return binding

    def allow_test_runtime_root(supplied: Path) -> Path:
        return _allow_test_runtime_root(supplied, expected=tmp_path)

    monkeypatch.setattr(
        acquisition,
        "build_scan_authority_replacement_source_binding_v1",
        selected_binding,
    )
    monkeypatch.setattr(acquisition, "_validate_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(acquisition.urllib.request, "urlopen", unexpected_network_read)

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="must not be hard-linked"):
        acquisition.download_scan_authority_replacement_files_v1(
            runtime_root=tmp_path,
            timeout_seconds=1.0,
        )

    assert outside.read_bytes() == payloads[selected.key][:1]


def test_public_runtime_root_rejects_repo_or_arbitrary_path(tmp_path: Path) -> None:
    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="runtime root must be"):
        acquisition.download_scan_authority_replacement_files_v1(runtime_root=tmp_path)


def test_public_verifier_rejects_relocated_complete_tree(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    relocated_parent = tmp_path / "relocated"
    relocated = relocated_parent / "acquired"
    relocated_parent.mkdir()
    shutil.copytree(materialized.destination, relocated)
    shutil.copy2(
        materialized.destination.parent / "OCR-D-GT-VD-SBB.zip.verified",
        relocated_parent / "OCR-D-GT-VD-SBB.zip.verified",
    )

    with pytest.raises(
        ScanAuthorityReplacementAcquisitionError,
        match="not the bound external runtime path",
    ):
        acquisition.verify_scan_authority_replacement_acquisition_v1(relocated)


def test_runtime_verifier_rejects_linked_unregistered_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"outside")
    link = materialized.destination / "corpus" / "linked.bin"
    try:
        link.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="contains a link"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


def test_runtime_verifier_rejects_hard_linked_corpus_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    materialized = _materialize(tmp_path, monkeypatch)
    target = materialized.destination / "corpus" / "alpha" / "OCR-D-GT-PAGE_00000001.xml"
    outside = tmp_path / "outside.xml"
    outside.write_bytes(target.read_bytes())
    target.unlink()
    try:
        os.link(outside, target)
    except OSError as exc:
        pytest.skip(f"hardlink creation unavailable: {exc}")

    with pytest.raises(ScanAuthorityReplacementAcquisitionError, match="must not be hard-linked"):
        acquisition.verify_scan_authority_replacement_acquisition_v1(materialized.destination)


@pytest.mark.auth_local_real
def test_authorized_real_scan_replacement_acquisition_verifies() -> None:
    root = os.environ.get("ZEPHYR_P6_Q01_SCAN_AUTHORITY_REPLACEMENT_ROOT")
    if root is None:
        pytest.skip("authorized scan replacement acquisition root is not configured")

    result = acquisition.verify_scan_authority_replacement_acquisition_v1(Path(root))

    assert result.corpus_file_count == 696
    assert result.page_pair_count == 348
    assert result.work_group_count == 67
    assert result.verified_archive_path.name == "OCR-D-GT-VD-SBB.zip.verified"

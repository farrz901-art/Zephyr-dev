from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition import (
    P6_Q01_CCOCRV2_HF_REVISION,
    P6_Q01_CCOCRV2_REPO_ID,
    Ccocrv2AcquisitionLayout,
    Ccocrv2InternalEvaluationAuthorization,
    Ccocrv2QuarantineAcquisitionError,
    Ccocrv2RemoteFileV1,
    acquire_ccocrv2_full_quarantine_v1,
    canonical_ccocrv2_inventory_sha256_v1,
    download_full_pinned_snapshot_v1,
    internal_evaluation_authorization_v1,
    load_pinned_remote_inventory_v1,
    verify_ccocrv2_quarantine_acquisition_v1,
)


def _git_blob_id(payload: bytes) -> str:
    digest = hashlib.sha1(usedforsecurity=False)
    digest.update(f"blob {len(payload)}\0".encode())
    digest.update(payload)
    return digest.hexdigest()


def _fixture_inventory() -> tuple[Ccocrv2RemoteFileV1, ...]:
    readme = b"CC-OCR-V2\n"
    image = b"fixture-image-bytes"
    return (
        Ccocrv2RemoteFileV1(
            path="README.md",
            size_bytes=len(readme),
            blob_id=_git_blob_id(readme),
            lfs_sha256=None,
        ),
        Ccocrv2RemoteFileV1(
            path="recognition/sample.png",
            size_bytes=len(image),
            blob_id="0" * 40,
            lfs_sha256=hashlib.sha256(image).hexdigest(),
        ),
    )


def _layout(tmp_path: Path) -> Ccocrv2AcquisitionLayout:
    root = tmp_path / "ccocrv2"
    return Ccocrv2AcquisitionLayout(
        root=root,
        corpus_root=root / "corpus",
        evidence_root=root / "evidence",
        staging_corpus_root=root / ".corpus.partial",
        staging_evidence_root=root / ".evidence.partial",
    )


def _authorization() -> Ccocrv2InternalEvaluationAuthorization:
    return internal_evaluation_authorization_v1(
        acknowledge_unresolved_asset_rights=True,
        prohibit_redistribution=True,
    )


def _write_fixture_snapshot(target: Path) -> Path:
    target.mkdir(parents=True, exist_ok=True)
    (target / "README.md").write_bytes(b"CC-OCR-V2\n")
    (target / "recognition").mkdir()
    (target / "recognition" / "sample.png").write_bytes(b"fixture-image-bytes")
    cache = target / ".cache" / "huggingface" / "download"
    cache.mkdir(parents=True)
    (cache / "README.md.metadata").write_text("cache-only\n", encoding="utf-8")
    return target


@pytest.fixture
def fixture_inventory_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    inventory = _fixture_inventory()
    monkeypatch.setattr(acquisition, "P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT", len(inventory))
    monkeypatch.setattr(
        acquisition,
        "P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES",
        sum(item.size_bytes for item in inventory),
    )
    monkeypatch.setattr(
        acquisition,
        "P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256",
        canonical_ccocrv2_inventory_sha256_v1(inventory),
    )


def test_internal_authorization_is_exact_and_preserves_rights_nonclaims() -> None:
    authorization = _authorization()

    assert authorization == Ccocrv2InternalEvaluationAuthorization(
        purpose="full_pinned_revision_internal_quality_evaluation_only",
        unresolved_asset_rights_acknowledged=True,
        redistribution_prohibited=True,
    )
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="explicit unresolved-rights"):
        internal_evaluation_authorization_v1(
            acknowledge_unresolved_asset_rights=False,
            prohibit_redistribution=True,
        )


def test_acquisition_writes_full_inventory_and_offline_verifies(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    result = acquire_ccocrv2_full_quarantine_v1(
        authorization=_authorization(),
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    receipt_path = tmp_path / "repository-receipt.json"
    receipt_path.write_text(
        json.dumps(result.repository_receipt, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )

    verification = verify_ccocrv2_quarantine_acquisition_v1(
        layout=layout,
        receipt_path=receipt_path,
    )

    assert verification.corpus_file_count == 2
    assert verification.corpus_size_bytes == sum(item.size_bytes for item in _fixture_inventory())
    assert verification.revision_sha == P6_Q01_CCOCRV2_HF_REVISION
    assert (layout.evidence_root / "source_inventory.jsonl").is_file()
    assert (layout.evidence_root / "acquisition_receipt.json").is_file()
    assert not (layout.corpus_root / ".cache").exists()
    assert result.repository_receipt["dataset_asset_rights_status"] == (
        "unresolved_internal_evaluation_only"
    )
    for key in (
        "artifact_redistribution_authorized",
        "benchmark_authority_authorized",
        "provider_quality_promotion_authorized",
        "release_authority_authorized",
    ):
        assert result.repository_receipt[key] is False


def test_acquisition_rejects_inexact_authorization(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    authorization = Ccocrv2InternalEvaluationAuthorization(
        purpose="quality_evaluation",
        unresolved_asset_rights_acknowledged=True,
        redistribution_prohibited=True,
    )
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="explicit unresolved-rights"):
        acquire_ccocrv2_full_quarantine_v1(
            authorization=authorization,
            layout=_layout(tmp_path),
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
        )


def test_acquisition_rejects_partial_or_extra_snapshot(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary

    def incomplete(target: Path) -> Path:
        target.mkdir(parents=True, exist_ok=True)
        (target / "README.md").write_bytes(b"CC-OCR-V2\n")
        return target

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="tree differs"):
        acquire_ccocrv2_full_quarantine_v1(
            authorization=_authorization(),
            layout=_layout(tmp_path),
            inventory_loader=_fixture_inventory,
            snapshot_downloader=incomplete,
        )


def test_offline_verifier_rejects_corpus_and_receipt_tampering(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    result = acquire_ccocrv2_full_quarantine_v1(
        authorization=_authorization(),
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    receipt_path = tmp_path / "repository-receipt.json"
    receipt_path.write_text(json.dumps(result.repository_receipt), encoding="utf-8")
    (layout.corpus_root / "README.md").write_bytes(b"tampered\n")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="identity drifted"):
        verify_ccocrv2_quarantine_acquisition_v1(
            layout=layout,
            receipt_path=receipt_path,
        )


def test_offline_verifier_rejects_reintroduced_downloader_metadata(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    result = acquire_ccocrv2_full_quarantine_v1(
        authorization=_authorization(),
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    receipt_path = tmp_path / "repository-receipt.json"
    receipt_path.write_text(json.dumps(result.repository_receipt), encoding="utf-8")
    cache = layout.corpus_root / ".cache" / "huggingface"
    cache.mkdir(parents=True)
    (cache / "unexpected.metadata").write_text("not corpus\n", encoding="utf-8")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="tree differs"):
        verify_ccocrv2_quarantine_acquisition_v1(
            layout=layout,
            receipt_path=receipt_path,
        )


def test_default_downloader_is_full_revision_without_subset_filters(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed: dict[str, object] = {}

    def snapshot_download(**kwargs: object) -> str:
        observed.update(kwargs)
        target = cast("Path", kwargs["local_dir"])
        target.mkdir(parents=True)
        return str(target)

    module = SimpleNamespace(snapshot_download=snapshot_download)
    monkeypatch.setattr(acquisition, "_huggingface_module", lambda: module)
    target = tmp_path / "full-snapshot"

    assert download_full_pinned_snapshot_v1(target) == target.resolve()
    assert observed == {
        "local_dir": target,
        "max_workers": 16,
        "repo_id": P6_Q01_CCOCRV2_REPO_ID,
        "repo_type": "dataset",
        "revision": P6_Q01_CCOCRV2_HF_REVISION,
    }
    assert "allow_patterns" not in observed
    assert "ignore_patterns" not in observed


def test_remote_inventory_loader_uses_pinned_full_tree_without_expand(
    monkeypatch: pytest.MonkeyPatch,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    observed: dict[str, object] = {}
    entries: list[object] = [
        SimpleNamespace(
            path=item.path,
            size=item.size_bytes,
            blob_id=item.blob_id,
            lfs=(None if item.lfs_sha256 is None else SimpleNamespace(sha256=item.lfs_sha256)),
        )
        for item in _fixture_inventory()
    ]

    class FakeApi:
        def list_repo_tree(self, repo_id: str, **kwargs: object) -> list[object]:
            observed["repo_id"] = repo_id
            observed.update(kwargs)
            return entries

    module = SimpleNamespace(HfApi=FakeApi)
    monkeypatch.setattr(acquisition, "_huggingface_module", lambda: module)

    assert load_pinned_remote_inventory_v1() == _fixture_inventory()
    assert observed == {
        "expand": False,
        "recursive": True,
        "repo_id": P6_Q01_CCOCRV2_REPO_ID,
        "repo_type": "dataset",
        "revision": P6_Q01_CCOCRV2_HF_REVISION,
    }


def test_inventory_path_and_link_boundaries_fail_closed(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    unsafe = list(_fixture_inventory())
    unsafe[0] = Ccocrv2RemoteFileV1(
        path="../README.md",
        size_bytes=unsafe[0].size_bytes,
        blob_id=unsafe[0].blob_id,
        lfs_sha256=None,
    )
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="unsafe"):
        acquire_ccocrv2_full_quarantine_v1(
            authorization=_authorization(),
            layout=_layout(tmp_path),
            inventory_loader=lambda: unsafe,
            snapshot_downloader=_write_fixture_snapshot,
        )

    if not hasattr(Path, "symlink_to"):
        return
    layout = _layout(tmp_path)
    linked_root = tmp_path / "linked"
    linked_root.mkdir()
    try:
        layout.root.symlink_to(linked_root, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="link"):
        acquire_ccocrv2_full_quarantine_v1(
            authorization=_authorization(),
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
        )

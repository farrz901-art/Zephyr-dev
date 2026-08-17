from __future__ import annotations

import hashlib
import inspect
import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition import (
    P6_Q01_CCOCRV2_HF_CACHE_ROOT,
    P6_Q01_CCOCRV2_HF_REVISION,
    P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH,
    P6_Q01_CCOCRV2_QUARANTINE_ROOT,
    P6_Q01_CCOCRV2_REPO_ID,
    Ccocrv2AcquisitionLayout,
    Ccocrv2InternalEvaluationAuthorization,
    Ccocrv2QuarantineAcquisitionError,
    Ccocrv2RemoteFileV1,
    acquire_ccocrv2_full_quarantine_v1,
    canonical_ccocrv2_inventory_sha256_v1,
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
    return internal_evaluation_authorization_v1()


def _effective_cache_constants() -> SimpleNamespace:
    root = acquisition.P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT
    return SimpleNamespace(
        HF_HOME=root,
        HF_HUB_CACHE=f"{root}/hub",
        HF_XET_CACHE=f"{root}/xet",
    )


def _write_promotion_marker(path: Path, state: str) -> None:
    path.write_text(
        json.dumps(
            {
                "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                "state": state,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )


def _write_v2_transaction_journal(layout: Ccocrv2AcquisitionLayout, state: str) -> Path:
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    marker.write_text(
        json.dumps(
            {
                "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                "schema_version": acquisition.CCOCRV2_RECOVERY_TRANSACTION_SCHEMA,
                "sequence": 7,
                "state": state,
                "transaction_id": (acquisition.P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    return marker


def _write_fixture_snapshot(target: Path) -> Path:
    target.mkdir(parents=True, exist_ok=True)
    (target / "README.md").write_bytes(b"CC-OCR-V2\n")
    (target / "recognition").mkdir(exist_ok=True)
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


def test_internal_authorization_is_sealed_and_preserves_rights_nonclaims() -> None:
    authorization = _authorization()

    assert authorization == Ccocrv2InternalEvaluationAuthorization(
        purpose="full_pinned_revision_internal_quality_evaluation_only",
        authorization_evidence_sha256=(
            "9e486f5cb0a6bb423cc3efe91f11760a63f52cf22165f6fdd6b9e7acf3834b69"
        ),
        quarantine_root=P6_Q01_CCOCRV2_QUARANTINE_ROOT,
        hf_cache_root=P6_Q01_CCOCRV2_HF_CACHE_ROOT,
        unresolved_asset_rights_acknowledged=True,
        redistribution_prohibited=True,
    )


def test_internal_authorization_rejects_registry_tampering(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = json.loads(P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH.read_text("utf-8"))
    payload["internal_quarantine_acquisition_authorized"] = False
    tampered = tmp_path / "authorization.json"
    tampered.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(
        acquisition,
        "P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_PATH",
        tampered,
    )

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="authorization seal drifted"):
        internal_evaluation_authorization_v1()


def test_production_entrypoints_are_closed_over_layout_authorization_and_io() -> None:
    acquire_parameters = inspect.signature(acquire_ccocrv2_full_quarantine_v1).parameters
    verify_parameters = inspect.signature(verify_ccocrv2_quarantine_acquisition_v1).parameters

    assert not acquire_parameters
    assert "layout" not in verify_parameters
    assert "download_full_pinned_snapshot_v1" not in acquisition.__all__
    assert not hasattr(acquisition, "download_full_pinned_snapshot_v1")


def test_acquisition_writes_full_inventory_and_offline_verifies(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    receipt_path = tmp_path / "repository-receipt.json"
    receipt_path.write_text(
        json.dumps(result.repository_receipt, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )

    verification = acquisition.verify_ccocrv2_quarantine_test_seam_v1(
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


def test_production_layout_validation_rejects_unapproved_root(
    tmp_path: Path,
) -> None:
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="authorized external quarantine"):
        acquisition.validate_ccocrv2_quarantine_layout_test_seam_v1(_layout(tmp_path))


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
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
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
    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    receipt_path = tmp_path / "repository-receipt.json"
    receipt_path.write_text(json.dumps(result.repository_receipt), encoding="utf-8")
    (layout.corpus_root / "README.md").write_bytes(b"tampered\n")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="identity drifted"):
        acquisition.verify_ccocrv2_quarantine_test_seam_v1(
            layout=layout,
            receipt_path=receipt_path,
        )


def test_offline_verifier_rejects_reintroduced_downloader_metadata(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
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
        acquisition.verify_ccocrv2_quarantine_test_seam_v1(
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
    monkeypatch.setattr(
        acquisition,
        "_huggingface_constants_module",
        _effective_cache_constants,
    )
    monkeypatch.setenv("HF_HOME", acquisition.P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT)
    monkeypatch.setenv(
        "HF_XET_CACHE",
        f"{acquisition.P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT}/xet",
    )
    target = tmp_path / "full-snapshot"

    assert (
        acquisition.download_ccocrv2_full_pinned_snapshot_test_seam_v1(target) == target.resolve()
    )
    assert observed == {
        "cache_dir": P6_Q01_CCOCRV2_HF_CACHE_ROOT / "hub",
        "local_dir": target,
        "max_workers": 16,
        "repo_id": P6_Q01_CCOCRV2_REPO_ID,
        "repo_type": "dataset",
        "revision": P6_Q01_CCOCRV2_HF_REVISION,
    }
    assert "allow_patterns" not in observed
    assert "ignore_patterns" not in observed


def test_default_downloader_rejects_unapproved_cache_plane(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HF_HOME", str(tmp_path / "cache"))
    monkeypatch.delenv("HF_XET_CACHE", raising=False)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="authorized external D-drive"):
        acquisition.download_ccocrv2_full_pinned_snapshot_test_seam_v1(tmp_path / "snapshot")


def test_default_downloader_rejects_preloaded_effective_cache_plane(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = acquisition.P6_Q01_CCOCRV2_HF_CACHE_ROOT_TEXT
    monkeypatch.setenv("HF_HOME", root)
    monkeypatch.setenv("HF_XET_CACHE", f"{root}/xet")

    def snapshot_download(**kwargs: object) -> str:
        target = kwargs["local_dir"]
        assert isinstance(target, Path)
        return str(target)

    monkeypatch.setattr(
        acquisition,
        "_huggingface_module",
        lambda: SimpleNamespace(snapshot_download=snapshot_download),
    )
    monkeypatch.setattr(
        acquisition,
        "_huggingface_constants_module",
        lambda: SimpleNamespace(
            HF_HOME=str(tmp_path / "preloaded-cache"),
            HF_HUB_CACHE=str(tmp_path / "preloaded-cache" / "hub"),
            HF_XET_CACHE=str(tmp_path / "preloaded-cache" / "xet"),
        ),
    )

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="loaded before authorization"):
        acquisition.download_ccocrv2_full_pinned_snapshot_test_seam_v1(tmp_path / "snapshot")


def test_production_downloader_rejects_arbitrary_snapshot_target(tmp_path: Path) -> None:
    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="quarantine staging root"):
        acquisition.download_ccocrv2_authorized_snapshot_test_seam_v1(
            tmp_path / "outside-authorized-quarantine"
        )


def test_combined_corpus_and_cache_capacity_is_preflighted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    required_per_plane = acquisition.P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES + 512 * 1024 * 1024

    def existing_ancestor(path: Path) -> Path:
        del path
        return tmp_path

    def disk_usage(path: Path) -> SimpleNamespace:
        del path
        return SimpleNamespace(free=required_per_plane * 2 - 1)

    monkeypatch.setattr(
        acquisition,
        "_nearest_existing_ancestor",
        existing_ancestor,
    )
    monkeypatch.setattr(
        acquisition.shutil,
        "disk_usage",
        disk_usage,
    )

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="corpus and Hugging Face cache"):
        acquisition.validate_ccocrv2_storage_capacity_test_seam_v1(
            _layout(tmp_path),
            include_cache_plane=True,
        )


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
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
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
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
        )


def test_evidence_promotion_failure_rolls_back_and_allows_clean_reentry(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)

    def fail_evidence_promotion(source: Path, target: Path) -> None:
        if source == layout.staging_evidence_root:
            raise OSError("injected evidence promotion failure")
        os.replace(source, target)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="fully rolled back"):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=fail_evidence_promotion,
        )

    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not layout.corpus_root.exists()
    assert not layout.evidence_root.exists()
    assert not acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).exists()

    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    assert result.layout.corpus_root.is_dir()
    assert result.layout.evidence_root.is_dir()


def test_success_cleanup_rejects_hard_linked_marker(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    hardlink = tmp_path / "promotion-state-hardlink.json"

    def replace_and_link_marker(source: Path, target: Path) -> None:
        os.replace(source, target)
        if source == layout.staging_evidence_root:
            marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
            os.link(marker, hardlink)

    with pytest.raises(
        Ccocrv2QuarantineAcquisitionError,
        match="state cleanup requires recovery",
    ):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=replace_and_link_marker,
        )

    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    assert marker.is_file()
    assert hardlink.is_file()
    assert marker.stat().st_nlink == 2
    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()


def test_rollback_rejects_hard_linked_marker_before_mutating_promoted_corpus(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    hardlink = tmp_path / "promotion-state-hardlink.json"

    def fail_evidence_after_linking_marker(source: Path, target: Path) -> None:
        if source == layout.staging_evidence_root:
            marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
            os.link(marker, hardlink)
            raise OSError("injected evidence promotion failure")
        os.replace(source, target)

    with pytest.raises(
        Ccocrv2QuarantineAcquisitionError,
        match="requires operator recovery",
    ) as captured:
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=fail_evidence_after_linking_marker,
        )

    assert isinstance(captured.value.__cause__, ExceptionGroup)
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    assert marker.is_file()
    assert hardlink.is_file()
    assert marker.stat().st_nlink == 2
    assert layout.corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()


def test_corpus_promotion_failure_is_recoverable_before_retry(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)

    def fail_corpus_promotion(source: Path, target: Path) -> None:
        if source == layout.staging_corpus_root:
            raise OSError("injected corpus promotion failure")
        os.replace(source, target)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="corpus promotion failed"):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=fail_corpus_promotion,
        )

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).is_file()
    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()

    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    assert result.layout.corpus_root.is_dir()
    assert result.layout.evidence_root.is_dir()


@pytest.mark.parametrize("raising_source", ["corpus", "evidence"])
def test_promotion_reconciles_replace_that_moves_then_raises(
    tmp_path: Path,
    fixture_inventory_boundary: None,
    raising_source: str,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)

    def replace_then_raise(source: Path, target: Path) -> None:
        os.replace(source, target)
        selected = (
            source == layout.staging_corpus_root
            if raising_source == "corpus"
            else source == layout.staging_evidence_root
        )
        if selected:
            raise OSError(f"injected post-{raising_source}-move error")

    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
        file_replacer=replace_then_raise,
    )

    assert result.layout.corpus_root.is_dir()
    assert result.layout.evidence_root.is_dir()
    assert not acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).exists()


def test_rollback_reconciles_evidence_cleanup_that_deletes_then_raises(
    tmp_path: Path,
    fixture_inventory_boundary: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    actual_rmtree = acquisition.shutil.rmtree

    def fail_evidence_promotion(source: Path, target: Path) -> None:
        if source == layout.staging_evidence_root:
            raise OSError("injected evidence promotion failure")
        os.replace(source, target)

    def remove_then_raise(path: Path) -> None:
        actual_rmtree(path)
        if path == layout.staging_evidence_root:
            raise OSError("injected post-evidence-cleanup error")

    monkeypatch.setattr(acquisition.shutil, "rmtree", remove_then_raise)
    with pytest.raises(
        Ccocrv2QuarantineAcquisitionError,
        match="fully rolled back",
    ):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=fail_evidence_promotion,
        )

    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).exists()


def test_completed_promotion_with_stale_marker_is_verified_before_cleanup(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(
        layout,
        "corpus_promoted",
    )

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "promoted_complete"
    )
    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()
    assert not acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).exists()


def test_v2_complete_journal_revalidates_promoted_evidence_before_cleanup(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    marker = _write_v2_transaction_journal(layout, "complete")

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "promoted_complete"
    )
    assert not marker.exists()


@pytest.mark.parametrize(
    ("relative_path", "replacement", "error_match"),
    [
        ("corpus/README.md", b"tampered\n", "corpus file identity drifted"),
        ("evidence/acquisition_receipt.json", b"{}\n", "receipt shape drifted"),
    ],
)
def test_v2_complete_journal_rejects_promoted_artifact_drift_before_cleanup(
    tmp_path: Path,
    fixture_inventory_boundary: None,
    relative_path: str,
    replacement: bytes,
    error_match: str,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )
    marker = _write_v2_transaction_journal(layout, "complete")
    (layout.root / relative_path).write_bytes(replacement)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match=error_match):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert marker.is_file()


def test_promotion_and_rollback_failure_preserves_both_errors_and_blocks_reentry(
    tmp_path: Path,
    fixture_inventory_boundary: None,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)

    def fail_evidence_and_rollback(source: Path, target: Path) -> None:
        if source in {layout.staging_evidence_root, layout.corpus_root}:
            raise OSError(f"injected failure for {source.name}")
        os.replace(source, target)

    with pytest.raises(
        Ccocrv2QuarantineAcquisitionError,
        match="requires operator recovery",
    ) as captured:
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
            file_replacer=fail_evidence_and_rollback,
        )

    cause = captured.value.__cause__
    assert isinstance(cause, ExceptionGroup)
    typed_cause = cast("ExceptionGroup[Exception]", cause)
    assert len(typed_cause.exceptions) == 2
    assert layout.corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).is_file()

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="operator recovery"):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=_fixture_inventory,
            snapshot_downloader=_write_fixture_snapshot,
        )

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (b"not-json\n", "cannot be loaded"),
        (
            b'{"gate_id":"duplicate","gate_id":"duplicate",'
            b'"revision_sha":"duplicate","state":"prepared"}\n',
            "duplicate JSON key",
        ),
        (
            json.dumps(
                {
                    "gate_id": "wrong-gate",
                    "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                    "state": "prepared",
                }
            ).encode(),
            "gate drifted",
        ),
        (
            json.dumps(
                {
                    "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                    "revision_sha": "0" * 40,
                    "state": "prepared",
                }
            ).encode(),
            "revision drifted",
        ),
        (
            json.dumps(
                {
                    "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                    "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                    "state": "unknown",
                }
            ).encode(),
            "state drifted",
        ),
        (
            json.dumps(
                {
                    "extra": False,
                    "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                    "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                    "state": "prepared",
                }
            ).encode(),
            "shape drifted",
        ),
    ],
)
def test_recovery_rejects_untrusted_marker_without_mutating_staging(
    tmp_path: Path,
    payload: bytes,
    message: str,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    marker.write_bytes(payload)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match=message):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()


def test_recovery_rejects_non_directory_staging_without_deleting_evidence(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.root.mkdir(parents=True)
    layout.staging_corpus_root.write_text("not a directory\n", encoding="utf-8")
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="plain directory"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_file()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()


def test_recovery_rejects_linked_marker_without_mutating_staging(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    target = tmp_path / "marker-target.json"
    target.write_text(
        json.dumps(
            {
                "gate_id": acquisition.P6_Q01_CCOCRV2_QUARANTINE_AUTHORIZATION_GATE_ID,
                "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
                "state": "prepared",
            }
        ),
        encoding="utf-8",
    )
    try:
        marker.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="single-link regular"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_symlink()


@pytest.mark.parametrize("marker_kind", ["main", "partial"])
def test_acquisition_preflight_rejects_dangling_promotion_marker_before_inventory(
    tmp_path: Path,
    marker_kind: str,
) -> None:
    layout = _layout(tmp_path)
    layout.root.mkdir(parents=True)
    main = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    marker = main if marker_kind == "main" else main.with_name(f".{main.name}.partial")
    try:
        marker.symlink_to(layout.root / "missing-marker-target.json")
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")
    calls: list[str] = []

    def inventory_loader() -> tuple[Ccocrv2RemoteFileV1, ...]:
        calls.append("inventory")
        return _fixture_inventory()

    def snapshot_downloader(target: Path) -> Path:
        calls.append("download")
        return _write_fixture_snapshot(target)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="operator recovery"):
        acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
            layout=layout,
            inventory_loader=inventory_loader,
            snapshot_downloader=snapshot_downloader,
        )

    assert calls == []
    assert marker.is_symlink()


def test_atomic_marker_write_rejects_dangling_partial(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.root.mkdir(parents=True)
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    try:
        partial.symlink_to(layout.root / "missing-partial-target.json")
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="stale evidence partial"):
        acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")

    assert not marker.exists()
    assert partial.is_symlink()


@pytest.mark.skipif(os.name == "nt", reason="directory fsync is a POSIX durability primitive")
def test_atomic_journal_write_syncs_file_and_parent_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "evidence" / "journal.json"
    synced_modes: list[int] = []
    actual_fsync = acquisition.os.fsync

    def record_fsync(descriptor: int) -> None:
        synced_modes.append(acquisition.os.fstat(descriptor).st_mode)
        actual_fsync(descriptor)

    monkeypatch.setattr(acquisition.os, "fsync", record_fsync)
    acquisition.write_ccocrv2_atomic_bytes_test_seam_v1(path, b"{}\n")

    assert path.read_bytes() == b"{}\n"
    assert any(stat.S_ISREG(mode) for mode in synced_modes)
    assert any(stat.S_ISDIR(mode) for mode in synced_modes)


def test_recovery_rejects_dangling_marker_without_mutating_staging(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    try:
        marker.symlink_to(layout.root / "missing-marker-target.json")
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="single-link regular"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_symlink()


@pytest.mark.parametrize("marker_kind", ["main", "partial"])
def test_marker_cleanup_rejects_dangling_entry(tmp_path: Path, marker_kind: str) -> None:
    layout = _layout(tmp_path)
    layout.root.mkdir(parents=True)
    main = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    marker = main if marker_kind == "main" else main.with_name(f".{main.name}.partial")
    try:
        marker.symlink_to(layout.root / "missing-marker-target.json")
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="single-link regular"):
        acquisition.clear_ccocrv2_promotion_markers_test_seam_v1(layout)

    assert marker.is_symlink()


def test_marker_cleanup_validates_all_entries_before_unlinking(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.root.mkdir(parents=True)
    main = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    partial = main.with_name(f".{main.name}.partial")
    partial.mkdir()

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="single-link regular"):
        acquisition.clear_ccocrv2_promotion_markers_test_seam_v1(layout)

    assert main.is_file()
    assert partial.is_dir()


def test_recovery_rejects_hard_linked_marker_without_mutating_staging(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    hardlink = tmp_path / "marker-hardlink.json"
    try:
        os.link(marker, hardlink)
    except OSError as exc:
        pytest.skip(f"hard-link creation is unavailable: {exc}")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="single-link regular"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()


def test_recovery_post_move_marker_drift_preserves_recoverable_intent(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    (layout.corpus_root / "payload.bin").write_bytes(b"payload")
    layout.staging_evidence_root.mkdir()
    (layout.staging_evidence_root / "evidence.json").write_text("{}\n", encoding="utf-8")
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "corpus_promoted")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    hardlink = tmp_path / "marker-hardlink.json"

    def replace_then_link_marker(source: Path, target: Path) -> None:
        os.replace(source, target)
        if source == layout.corpus_root:
            os.link(marker, hardlink)

    with pytest.raises(
        Ccocrv2QuarantineAcquisitionError,
        match="single-link regular",
    ):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(
            layout=layout,
            file_replacer=replace_then_link_marker,
        )

    assert not layout.corpus_root.exists()
    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()
    assert marker.stat().st_nlink == 2

    hardlink.unlink()
    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not marker.exists()


def test_recovery_reconciles_corpus_restore_that_moves_then_raises(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "corpus_promoted")

    def replace_then_raise(source: Path, target: Path) -> None:
        os.replace(source, target)
        if source == layout.corpus_root:
            raise OSError("injected post-restore error")

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(
            layout=layout,
            file_replacer=replace_then_raise,
        )
        == "retry_ready"
    )

    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout).exists()


def test_recovery_rejects_marker_state_topology_mismatch(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()
    assert marker.is_file()


def test_recovery_accepts_valid_initial_partial_marker(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "prepared")

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not partial.exists()


def test_recovery_reconciles_journal_normalization_that_moves_then_raises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "prepared")
    actual_replace = acquisition.os.replace

    def replace_then_raise(source: Path, target: Path) -> None:
        actual_replace(source, target)
        if source == partial and target == marker:
            raise OSError("injected post-journal-normalization error")

    monkeypatch.setattr(acquisition.os, "replace", replace_then_raise)
    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not marker.exists()


def test_success_reconciles_journal_unlink_that_deletes_then_raises(
    tmp_path: Path,
    fixture_inventory_boundary: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del fixture_inventory_boundary
    layout = _layout(tmp_path)
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    actual_unlink = Path.unlink

    def unlink_then_raise(path: Path, missing_ok: bool = False) -> None:
        actual_unlink(path, missing_ok=missing_ok)
        if path == marker:
            raise OSError("injected post-journal-cleanup error")

    monkeypatch.setattr(Path, "unlink", unlink_then_raise)
    result = acquisition.run_ccocrv2_full_quarantine_test_seam_v1(
        layout=layout,
        inventory_loader=_fixture_inventory,
        snapshot_downloader=_write_fixture_snapshot,
    )

    assert result.layout.corpus_root.is_dir()
    assert result.layout.evidence_root.is_dir()
    assert not marker.exists()


def test_recovery_rejects_ambiguous_marker_transition_without_mutation(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    partial.write_bytes(marker.read_bytes())

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="transition evidence"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()
    assert partial.is_file()


def test_recovery_rejects_partial_only_prepared_after_corpus_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "prepared")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.corpus_root.is_dir()
    assert not layout.staging_corpus_root.exists()
    assert layout.staging_evidence_root.is_dir()
    assert partial.is_file()


def test_recovery_accepts_valid_transition_pair_after_corpus_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "corpus_promoted")

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert not layout.corpus_root.exists()
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not marker.exists()
    assert not partial.exists()


def test_recovery_rejects_transition_pair_after_completed_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "corpus_promoted")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()
    assert marker.is_file()
    assert partial.is_file()


def test_recovery_accepts_main_prepared_marker_after_corpus_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)

    assert (
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)
        == "retry_ready"
    )
    assert not layout.corpus_root.exists()
    assert layout.staging_corpus_root.is_dir()
    assert not layout.staging_evidence_root.exists()
    assert not marker.exists()


def test_recovery_rejects_partial_prepared_marker_after_completed_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.corpus_root.mkdir(parents=True)
    layout.evidence_root.mkdir()
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "prepared")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.corpus_root.is_dir()
    assert layout.evidence_root.is_dir()
    assert partial.is_file()


def test_recovery_rejects_transition_pair_before_corpus_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "prepared")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)
    partial = marker.with_name(f".{marker.name}.partial")
    _write_promotion_marker(partial, "corpus_promoted")

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()
    assert partial.is_file()


def test_recovery_rejects_main_corpus_promoted_marker_before_corpus_promotion(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    layout.staging_corpus_root.mkdir(parents=True)
    layout.staging_evidence_root.mkdir()
    acquisition.write_ccocrv2_promotion_state_test_seam_v1(layout, "corpus_promoted")
    marker = acquisition.ccocrv2_promotion_state_path_test_seam_v1(layout)

    with pytest.raises(Ccocrv2QuarantineAcquisitionError, match="topology is ambiguous"):
        acquisition.recover_ccocrv2_interrupted_promotion_test_seam_v1(layout=layout)

    assert layout.staging_corpus_root.is_dir()
    assert layout.staging_evidence_root.is_dir()
    assert marker.is_file()

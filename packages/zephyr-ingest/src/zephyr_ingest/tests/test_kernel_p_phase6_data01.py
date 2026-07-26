from __future__ import annotations

import hashlib
import io
import json
import os
import stat
import tarfile
import urllib.request
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from time import perf_counter
from types import ModuleType
from typing import IO, Protocol, cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_data01 as data01
from zephyr_ingest.testing import kernel_p_phase6_doclaynet_acquisition as acquisition
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    DATA01_EXTERNAL_RUNTIME_ROOT,
    OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH,
    OMNIDOCBENCH_EFFECTIVE_LICENSE_ID,
    OMNIDOCBENCH_METADATA_API_URL,
    OMNIDOCBENCH_METADATA_CARD_DATA_STATUS,
    OMNIDOCBENCH_REPOSITORY_ID,
    OMNIDOCBENCH_REVISION,
    OMNIDOCBENCH_TERMS_DECISION_PATH,
    OMNIDOCBENCH_TERMS_GATE_ID,
    OMNIDOCBENCH_TERMS_SOURCE_SHA256,
    OMNIDOCBENCH_TERMS_SOURCE_URL,
    ArchiveLimits,
    Data01ValidationError,
    DatasetEntry,
    RemoteFile,
    acquire_dataset,
    acquire_huggingface_dataset,
    assert_acquisition_authorized,
    build_acquisition_manifest_payload,
    build_acquisition_plan,
    build_file_manifest_payload,
    build_huggingface_file_manifest,
    build_omnidocbench_acquisition_receipt_payload_v1,
    extract_archive_safely,
    inspect_archive_safely,
    load_data01_registry,
    load_omnidocbench_terms_decision_v1,
    omnidocbench_terms_decision_sha256_v1,
    remote_manifest_sha256,
    rotate_runtime_registry_snapshot,
    validate_acquired_files,
    validate_declared_file_manifest,
    validate_omnidocbench_terms_acknowledgement_v1,
    verify_acquired_dataset_v1,
    verify_omnidocbench_terms_upstream_v1,
    write_runtime_registry_snapshot,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


@dataclass(frozen=True)
class _DiskUsage:
    total: int
    used: int
    free: int


_SMALL_LIMITS = ArchiveLimits(
    max_member_count=10,
    max_member_bytes=1024,
    max_total_uncompressed_bytes=4096,
    max_compression_ratio=20,
)


class _BoundedFileReader(Protocol):
    def __call__(self, path: Path, *, label: str, max_bytes: int) -> bytes: ...


class _SafeRelativePath(Protocol):
    def __call__(self, value: str, *, label: str) -> str: ...


class _RemoteFileDownloader(Protocol):
    def __call__(
        self,
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None: ...


class _ControlFileWriter(Protocol):
    def __call__(self, path: Path, payload: bytes) -> None: ...


class _DatasetValidator(Protocol):
    def __call__(self, dataset: DatasetEntry) -> None: ...


class _ResumableSelectionPaths(Protocol):
    def __call__(self, dataset: DatasetEntry) -> tuple[str, ...]: ...


class _SingleLinkPathValidator(Protocol):
    def __call__(self, path: Path, *, label: str) -> os.stat_result: ...


class _ResumableStagingInspector(Protocol):
    def __call__(
        self,
        staging: Path,
        *,
        expected_files: Mapping[str, int | None],
        expected_total_size: int,
    ) -> object: ...


class _AcquisitionLockPath(Protocol):
    def __call__(self, *, parent: Path, dataset_id: str) -> Path: ...


def _remote_file(path: str, content: bytes) -> RemoteFile:
    return RemoteFile(path=path, size=len(content), sha256=hashlib.sha256(content).hexdigest())


def _create_hardlink_or_skip(*, source: Path, link: Path) -> None:
    try:
        os.link(source, link)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")


def _allow_synthetic_pubtables_authority(
    monkeypatch: pytest.MonkeyPatch,
    dataset: DatasetEntry,
) -> None:
    def validate(received: DatasetEntry) -> None:
        assert received == dataset

    monkeypatch.setattr(data01, "_validate_pubtables_resumable_authority", validate)


def _allow_synthetic_cord_authority(
    monkeypatch: pytest.MonkeyPatch,
    dataset: DatasetEntry,
) -> None:
    def validate(received: DatasetEntry) -> None:
        assert received == dataset

    monkeypatch.setattr(data01, "_validate_cord_acquisition_authority", validate)


def _pubtables_resume_dataset(
    files: tuple[RemoteFile, ...],
    *,
    external_relative_path: str,
) -> DatasetEntry:
    base = load_data01_registry().by_id("pubtables1m")
    return replace(
        base,
        expected_file_count=len(files),
        expected_size_bytes=sum(item.size for item in files),
        file_manifest_sha256=remote_manifest_sha256(files),
        external_relative_path=external_relative_path,
        manifest_source=replace(
            base.manifest_source,
            include_patterns=tuple(item.path for item in files),
            exclude_patterns=(),
        ),
    )


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode()


def _write_omnidocbench_acquisition_receipt(
    path: Path,
    *,
    dataset: DatasetEntry,
    files: tuple[RemoteFile, ...],
    destination: Path,
    terms_sha256: str,
) -> Path:
    file_manifest_bytes = (destination / "file_manifest.json").read_bytes()
    acquisition_manifest_bytes = (destination / "acquisition_manifest.json").read_bytes()
    acquisition = cast(
        "dict[str, object]",
        json.loads(acquisition_manifest_bytes),
    )
    receipt = build_omnidocbench_acquisition_receipt_payload_v1(
        dataset,
        files,
        retrieved_at=cast("str", acquisition["retrieved_at"]),
        file_manifest_bytes=file_manifest_bytes,
        acquisition_manifest_bytes=acquisition_manifest_bytes,
        restricted_terms_decision_sha256=terms_sha256,
    )
    path.write_bytes(_canonical_json_bytes(receipt))
    return path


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


def _load_data01_cli() -> ModuleType:
    path = data01.DATA01_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_data01.py"
    spec = spec_from_file_location("kernel_p_phase6_data01_cli_test", path)
    if spec is None or spec.loader is None:
        raise AssertionError("DATA01 CLI module cannot be loaded")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_data01_cli_check_is_read_only_and_action_modes_are_exclusive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cli = _load_data01_cli()
    action_calls = 0

    def unexpected_action(*args: object, **kwargs: object) -> object:
        del args, kwargs
        nonlocal action_calls
        action_calls += 1
        raise AssertionError("read-only DATA01 check invoked an action")

    for name in (
        "acquire_dataset",
        "bootstrap_doclaynet_checksum_candidate_v1",
        "observe_doclaynet_upstream_v1",
        "rotate_runtime_registry_snapshot",
        "verify_acquired_dataset_v1",
        "verify_huggingface_upstream",
        "verify_omnidocbench_terms_upstream_v1",
        "write_runtime_registry_snapshot",
    ):
        monkeypatch.setattr(cli, name, unexpected_action)
    main = cast("Callable[[list[str] | None], int]", getattr(cli, "main"))

    assert main(["--check", "--json"]) == 0
    assert action_calls == 0
    assert main(["--resume-acquisition", "--json"]) == 2
    for conflicting_args in (
        ["--check", "--acquire", "doclaynet"],
        ["--check", "--verify-upstream"],
        ["--check", "--verify-omnidocbench-terms"],
        ["--check", "--verify-acquired", "omnidocbench"],
        ["--verify-upstream", "--verify-omnidocbench-terms"],
        ["--acquire", "doclaynet", "--bootstrap-doclaynet-checksum"],
        ["--write-runtime-registry", "--observe-doclaynet"],
    ):
        with pytest.raises(SystemExit) as exc_info:
            main(conflicting_args)
        assert exc_info.value.code == 2
    assert action_calls == 0


def test_omnidocbench_terms_decision_is_source_bound_and_restricted() -> None:
    decision = load_omnidocbench_terms_decision_v1()

    assert decision.gate_id == OMNIDOCBENCH_TERMS_GATE_ID
    assert decision.repository_id == OMNIDOCBENCH_REPOSITORY_ID
    assert decision.revision == OMNIDOCBENCH_REVISION
    assert decision.terms_source_url == OMNIDOCBENCH_TERMS_SOURCE_URL
    assert decision.terms_source_sha256 == OMNIDOCBENCH_TERMS_SOURCE_SHA256
    assert decision.metadata_api_url == OMNIDOCBENCH_METADATA_API_URL
    assert decision.metadata_api_card_data_status == OMNIDOCBENCH_METADATA_CARD_DATA_STATUS
    assert decision.machine_readable_license_id is None
    assert decision.effective_license_id == OMNIDOCBENCH_EFFECTIVE_LICENSE_ID
    assert decision.decision == "restricted_internal_research"
    assert decision.internal_research_use_allowed is True
    assert decision.operator_acknowledgement_required is True
    assert decision.commercial_use_allowed is False
    assert decision.redistribution_allowed is False
    assert decision.public_source_artifacts_allowed is False
    assert "operator_terms_acknowledgement_not_recorded" in decision.nonclaims
    assert "benchmark_quality_authority_not_claimed" in decision.nonclaims
    assert (
        omnidocbench_terms_decision_sha256_v1()
        == hashlib.sha256(OMNIDOCBENCH_TERMS_DECISION_PATH.read_bytes()).hexdigest()
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("machine_readable_license_id", "cc-by-nc-4.0"),
        ("metadata_api_card_data_status", "present_at_pinned_revision"),
        ("commercial_use_allowed", True),
        ("redistribution_allowed", True),
        ("public_source_artifacts_allowed", True),
        ("operator_acknowledgement_required", False),
        ("revision", "b" * 40),
        ("terms_source_sha256", "0" * 64),
    ],
)
def test_omnidocbench_terms_decision_rejects_policy_drift(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(OMNIDOCBENCH_TERMS_DECISION_PATH.read_text(encoding="utf-8")),
    )
    payload[field] = value
    path = tmp_path / "terms.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="terms decision drifted"):
        load_omnidocbench_terms_decision_v1(path)


def test_omnidocbench_terms_upstream_verifier_binds_bytes_and_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    terms_bytes = (
        b"Copyright Statement: dataset is for research purposes only and not for commercial use."
    )
    terms_sha256 = hashlib.sha256(terms_bytes).hexdigest()
    payload = cast(
        "dict[str, object]",
        json.loads(OMNIDOCBENCH_TERMS_DECISION_PATH.read_text(encoding="utf-8")),
    )
    payload["terms_source_sha256"] = terms_sha256
    decision_path = tmp_path / "terms.json"
    decision_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    decision_bytes = decision_path.read_bytes()
    monkeypatch.setattr(data01, "OMNIDOCBENCH_TERMS_SOURCE_SHA256", terms_sha256)
    requested: list[str] = []
    decision_reads = 0
    original_read_bounded = cast(
        "_BoundedFileReader",
        getattr(data01, "_read_bounded_file_bytes"),
    )

    def counted_read_bounded(path: Path, *, label: str, max_bytes: int) -> bytes:
        nonlocal decision_reads
        if path == decision_path:
            decision_reads += 1
            if decision_reads > 1:
                raise AssertionError("full terms verifier reread its decision file")
        return original_read_bounded(path, label=label, max_bytes=max_bytes)

    def fake_read_url_bytes(url: str, *, max_bytes: int, timeout_seconds: float) -> bytes:
        assert max_bytes > 0
        assert timeout_seconds == 5
        requested.append(url)
        if url == OMNIDOCBENCH_TERMS_SOURCE_URL:
            return terms_bytes
        assert url == OMNIDOCBENCH_METADATA_API_URL
        return json.dumps(
            {
                "id": OMNIDOCBENCH_REPOSITORY_ID,
                "sha": OMNIDOCBENCH_REVISION,
            }
        ).encode()

    monkeypatch.setattr(data01, "_read_url_bytes", fake_read_url_bytes)
    monkeypatch.setattr(data01, "_read_bounded_file_bytes", counted_read_bounded)

    result = verify_omnidocbench_terms_upstream_v1(
        decision_path=decision_path,
        timeout_seconds=5,
    )

    assert requested == [OMNIDOCBENCH_TERMS_SOURCE_URL, OMNIDOCBENCH_METADATA_API_URL]
    assert decision_reads == 1
    assert result["terms_source_sha256"] == terms_sha256
    assert result["terms_decision_sha256"] == hashlib.sha256(decision_bytes).hexdigest()
    assert result["metadata_api_card_data_status"] == "absent_at_pinned_revision"
    assert result["machine_readable_license_id"] is None
    assert result["operator_acknowledgement_recorded"] is False
    assert result["dataset_acquisition_claimed"] is False
    assert result["benchmark_quality_authority_claimed"] is False


@pytest.mark.parametrize(
    ("metadata_extension", "error_match"),
    [
        ({"cardData": {"license": "cc-by-nc-4.0"}}, "cardData presence changed"),
        ({"cardData": {}}, "cardData presence changed"),
    ],
)
def test_omnidocbench_terms_verifier_rejects_card_data_presence_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    metadata_extension: dict[str, object],
    error_match: str,
) -> None:
    terms_bytes = b"research purposes only; not for commercial use"
    terms_sha256 = hashlib.sha256(terms_bytes).hexdigest()
    payload = cast(
        "dict[str, object]",
        json.loads(OMNIDOCBENCH_TERMS_DECISION_PATH.read_text(encoding="utf-8")),
    )
    payload["terms_source_sha256"] = terms_sha256
    decision_path = tmp_path / "terms.json"
    decision_path.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(data01, "OMNIDOCBENCH_TERMS_SOURCE_SHA256", terms_sha256)

    def fake_read_url_bytes(url: str, *, max_bytes: int, timeout_seconds: float) -> bytes:
        del max_bytes, timeout_seconds
        if url == OMNIDOCBENCH_TERMS_SOURCE_URL:
            return terms_bytes
        return json.dumps(
            {
                "id": OMNIDOCBENCH_REPOSITORY_ID,
                "sha": OMNIDOCBENCH_REVISION,
                **metadata_extension,
            }
        ).encode()

    monkeypatch.setattr(data01, "_read_url_bytes", fake_read_url_bytes)

    with pytest.raises(Data01ValidationError, match=error_match):
        verify_omnidocbench_terms_upstream_v1(
            decision_path=decision_path,
            timeout_seconds=5,
        )


def test_data01_cli_terms_verification_is_read_only_and_non_acknowledging(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cli = _load_data01_cli()
    calls = 0

    def fake_verify() -> dict[str, object]:
        nonlocal calls
        calls += 1
        return {
            "operator_acknowledgement_recorded": False,
            "dataset_acquisition_claimed": False,
            "benchmark_quality_authority_claimed": False,
        }

    monkeypatch.setattr(cli, "verify_omnidocbench_terms_upstream_v1", fake_verify)
    main = cast("Callable[[list[str] | None], int]", getattr(cli, "main"))

    assert main(["--verify-omnidocbench-terms", "--json"]) == 0
    output = cast("dict[str, object]", json.loads(capsys.readouterr().out))
    verification = cast(
        "dict[str, object]",
        output["omnidocbench_terms_verification"],
    )
    assert calls == 1
    assert output["acquired_path"] is None
    assert output["runtime_registry_path"] is None
    assert verification["operator_acknowledgement_recorded"] is False
    assert verification["dataset_acquisition_claimed"] is False
    assert verification["benchmark_quality_authority_claimed"] is False


def test_omnidocbench_terms_acknowledgement_requires_current_decision_sha() -> None:
    current_sha256 = omnidocbench_terms_decision_sha256_v1()

    validate_omnidocbench_terms_acknowledgement_v1(current_sha256)
    with pytest.raises(Data01ValidationError, match="does not match"):
        validate_omnidocbench_terms_acknowledgement_v1("0" * 64)
    with pytest.raises(Data01ValidationError, match="lowercase SHA256"):
        validate_omnidocbench_terms_acknowledgement_v1("not-a-sha256")


def test_omnidocbench_terms_hash_validates_the_same_file_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    decision_path = tmp_path / "terms.json"
    decision_bytes = OMNIDOCBENCH_TERMS_DECISION_PATH.read_bytes()
    decision_path.write_bytes(decision_bytes)
    original_read_bounded = cast(
        "_BoundedFileReader",
        getattr(data01, "_read_bounded_file_bytes"),
    )
    decision_reads = 0

    def counted_read_bounded(path: Path, *, label: str, max_bytes: int) -> bytes:
        nonlocal decision_reads
        if path == decision_path:
            decision_reads += 1
            if decision_reads > 1:
                raise AssertionError("terms decision was read more than once")
        return original_read_bounded(path, label=label, max_bytes=max_bytes)

    monkeypatch.setattr(data01, "_read_bounded_file_bytes", counted_read_bounded)

    assert (
        omnidocbench_terms_decision_sha256_v1(decision_path)
        == hashlib.sha256(decision_bytes).hexdigest()
    )
    assert decision_reads == 1


def test_data01_cli_terms_acknowledgement_is_acquisition_bound(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cli = _load_data01_cli()
    current_sha256 = omnidocbench_terms_decision_sha256_v1()
    captured: dict[str, object] = {}

    def fake_acquire_dataset(
        dataset: DatasetEntry,
        *,
        runtime_root: Path,
        restricted_terms_decision_sha256: str | None,
        resume_acquisition: bool,
    ) -> Path:
        captured.update(
            dataset_id=dataset.dataset_id,
            runtime_root=runtime_root,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
            resume_acquisition=resume_acquisition,
        )
        return runtime_root / dataset.external_relative_path

    monkeypatch.setattr(cli, "acquire_dataset", fake_acquire_dataset)
    main = cast("Callable[[list[str] | None], int]", getattr(cli, "main"))

    assert main(["--check", "--acknowledge-restricted-research", current_sha256]) == 2
    assert captured == {}
    assert "valid only with --acquire omnidocbench" in capsys.readouterr().out

    assert (
        main(
            [
                "--acquire",
                "omnidocbench",
                "--runtime-root",
                str(tmp_path),
                "--acknowledge-restricted-research",
                current_sha256,
                "--json",
            ]
        )
        == 0
    )
    output = cast("dict[str, object]", json.loads(capsys.readouterr().out))
    assert captured == {
        "dataset_id": "omnidocbench",
        "runtime_root": tmp_path,
        "restricted_terms_decision_sha256": current_sha256,
        "resume_acquisition": False,
    }
    assert output["acquired_path"] == str(tmp_path / "omnidocbench" / OMNIDOCBENCH_REVISION)


def test_data01_cli_offline_verification_binds_restricted_terms(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cli = _load_data01_cli()
    current_sha256 = omnidocbench_terms_decision_sha256_v1()
    captured: dict[str, object] = {}

    def fake_verify_acquired(
        dataset: DatasetEntry,
        *,
        runtime_root: Path,
        restricted_terms_decision_sha256: str | None,
    ) -> dict[str, object]:
        captured.update(
            dataset_id=dataset.dataset_id,
            runtime_root=runtime_root,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
        )
        return {
            "schema_version": "kernel_p_phase6_data01_acquired_verification_v1",
            "dataset_id": dataset.dataset_id,
            "quality_authority_claimed": False,
        }

    monkeypatch.setattr(cli, "verify_acquired_dataset_v1", fake_verify_acquired)
    main = cast("Callable[[list[str] | None], int]", getattr(cli, "main"))

    assert (
        main(
            [
                "--verify-acquired",
                "omnidocbench",
                "--runtime-root",
                str(tmp_path),
                "--acknowledge-restricted-research",
                current_sha256,
                "--json",
            ]
        )
        == 0
    )
    output = cast("dict[str, object]", json.loads(capsys.readouterr().out))
    assert captured == {
        "dataset_id": "omnidocbench",
        "runtime_root": tmp_path,
        "restricted_terms_decision_sha256": current_sha256,
    }
    assert output["acquired_path"] is None
    assert output["acquired_verification"] == {
        "schema_version": "kernel_p_phase6_data01_acquired_verification_v1",
        "dataset_id": "omnidocbench",
        "quality_authority_claimed": False,
    }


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
    assert registry.by_id("doclaynet").retrieved_at == "2026-07-25T06:48:50.524410Z"
    assert all(
        dataset.retrieved_at is None
        for dataset in registry.datasets
        if dataset.dataset_id != "doclaynet"
    )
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
    assert doclaynet.acquisition_status == "preflight_ready"
    assert (
        doclaynet.manifest_source.archive_sha256
        == "af4cd16150209ee1df353c1b619489668408257e72f5e6bfbb906f1059506d2a"
    )
    assert pubtables.license_id == "CDLA-Permissive-2.0"
    assert pubtables.splits == ("validation", "test")
    assert all("Train" not in pattern for pattern in pubtables.manifest_source.include_patterns)
    assert cord.license_id == "CC-BY-4.0"
    assert cord.splits == ("train", "validation", "test")
    assert pubtables.acquisition_status == cord.acquisition_status == "preflight_ready"


def test_pubtables_selection_is_exactly_the_pinned_validation_and_test_archives() -> None:
    dataset = load_data01_registry().by_id("pubtables1m")

    assert dataset.manifest_source.include_patterns == (
        "PubTables-1M-Detection_Annotations_Test.tar.gz",
        "PubTables-1M-Detection_Annotations_Val.tar.gz",
        "PubTables-1M-Detection_Images_Test.tar.gz",
        "PubTables-1M-Detection_Images_Val.tar.gz",
        "PubTables-1M-Structure_Annotations_Test.tar.gz",
        "PubTables-1M-Structure_Annotations_Val.tar.gz",
        "PubTables-1M-Structure_Images_Test.tar.gz",
        "PubTables-1M-Structure_Images_Val.tar.gz",
    )
    assert dataset.manifest_source.exclude_patterns == ("*Train*",)
    assert dataset.splits == ("validation", "test")
    assert dataset.expected_file_count == 8
    assert dataset.expected_size_bytes == 20_450_970_386
    assert dataset.file_manifest_sha256 == (
        "c63da66e283840c210353da0c735e6cb032f6b90dc343ee34d2af3a931a6bdef"
    )
    archive_limits = dataset.manifest_source.archive_limits
    assert archive_limits is not None
    assert archive_limits.max_compression_ratio == 32
    assert archive_limits.max_member_bytes == 256 * 1024 * 1024
    assert archive_limits.max_member_count == 1_100_000
    assert archive_limits.max_total_uncompressed_bytes == 40 * 1024 * 1024 * 1024


def test_registry_rejects_legal_policy_and_nonclaim_drift(tmp_path: Path) -> None:
    def fresh_payload() -> dict[str, object]:
        return cast(
            "dict[str, object]",
            json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_text(encoding="utf-8")),
        )

    legal_drift = fresh_payload()
    datasets = cast("list[dict[str, object]]", legal_drift["datasets"])
    omni = datasets[0]
    license_preflight = cast("dict[str, object]", omni["license_preflight"])
    license_preflight["decision"] = "allowed"
    omni["acquisition_status"] = "preflight_ready"
    omni["preflight_blockers"] = []
    omni["commercial_use_allowed"] = True
    omni["redistribution_allowed"] = True
    omni["public_artifact_allowed"] = True
    legal_path = tmp_path / "legal-drift.json"
    legal_path.write_text(json.dumps(legal_drift), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="legal policy drifted"):
        load_data01_registry(legal_path)

    for field, drifted_value in (
        ("license_notice", "Commercial use is permitted."),
        ("pii_or_sensitive_data_policy", "public source material"),
        ("prohibited_uses", ["none"]),
    ):
        audit_drift = fresh_payload()
        datasets = cast("list[dict[str, object]]", audit_drift["datasets"])
        omni = datasets[0]
        if field == "license_notice":
            license_preflight = cast("dict[str, object]", omni["license_preflight"])
            license_preflight["notice"] = drifted_value
        else:
            omni[field] = drifted_value
        audit_path = tmp_path / f"{field}-drift.json"
        audit_path.write_text(json.dumps(audit_drift), encoding="utf-8")
        with pytest.raises(Data01ValidationError, match="legal policy drifted"):
            load_data01_registry(audit_path)

    nonclaim_drift = fresh_payload()
    nonclaim_drift["nonclaims"] = ["Phase6_complete"]
    nonclaim_path = tmp_path / "nonclaim-drift.json"
    nonclaim_path.write_text(json.dumps(nonclaim_drift), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="nonclaims drifted"):
        load_data01_registry(nonclaim_path)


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
    assert (
        registry.by_id("cord-v2").file_manifest_sha256
        == "fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78"
    )


def test_acquisition_authorization_fails_closed() -> None:
    registry = load_data01_registry()
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()
    omnidocbench = registry.by_id("omnidocbench")

    assert_acquisition_authorized(registry.by_id("pubtables1m"))
    assert_acquisition_authorized(registry.by_id("cord-v2"))
    with pytest.raises(Data01ValidationError, match="research-only terms"):
        assert_acquisition_authorized(omnidocbench)
    with pytest.raises(Data01ValidationError, match="does not match"):
        assert_acquisition_authorized(
            omnidocbench,
            restricted_terms_decision_sha256="0" * 64,
        )
    with pytest.raises(Data01ValidationError, match="lowercase SHA256"):
        assert_acquisition_authorized(
            omnidocbench,
            restricted_terms_decision_sha256=cast("str | None", True),
        )
    assert_acquisition_authorized(
        omnidocbench,
        restricted_terms_decision_sha256=terms_sha256,
    )
    with pytest.raises(Data01ValidationError, match="valid only for omnidocbench"):
        assert_acquisition_authorized(
            registry.by_id("pubtables1m"),
            restricted_terms_decision_sha256=terms_sha256,
        )
    assert_acquisition_authorized(registry.by_id("doclaynet"))


def test_acquisition_authorization_revalidates_huggingface_source_binding() -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    forged = replace(
        dataset,
        manifest_source=replace(
            dataset.manifest_source,
            api_url="https://example.test/api/forged",
        ),
    )

    with pytest.raises(Data01ValidationError, match="source URLs are not bound"):
        assert_acquisition_authorized(forged)


def test_pubtables_resumable_authority_is_the_exact_trusted_registry_entry() -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    validate = cast(
        "_DatasetValidator",
        getattr(data01, "_validate_pubtables_resumable_authority"),
    )

    validate(dataset)
    with pytest.raises(Data01ValidationError, match="trusted DATA01 registry"):
        validate(
            replace(
                dataset,
                external_relative_path="pubtables1m/forged-destination",
            )
        )


def test_pubtables_forged_acquisition_facts_are_rejected_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    forged = replace(
        dataset,
        expected_file_count=1,
        expected_size_bytes=1,
        file_manifest_sha256="0" * 64,
        external_relative_path="pubtables1m/forged",
        manifest_source=replace(
            dataset.manifest_source,
            include_patterns=("forged.bin",),
            exclude_patterns=(),
        ),
    )
    network_called = False

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        raise AssertionError("network must not be reached")

    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="trusted DATA01 registry"):
        acquire_huggingface_dataset(forged, runtime_root=tmp_path)

    assert network_called is False


def test_cord_acquisition_authority_is_the_exact_trusted_registry_entry() -> None:
    dataset = load_data01_registry().by_id("cord-v2")
    validate = cast(
        "_DatasetValidator",
        getattr(data01, "_validate_cord_acquisition_authority"),
    )

    validate(dataset)
    with pytest.raises(Data01ValidationError, match="trusted DATA01 registry"):
        validate(
            replace(
                dataset,
                external_relative_path="cord/v2/forged-destination",
            )
        )


def test_cord_forged_acquisition_and_verification_facts_fail_before_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = load_data01_registry().by_id("cord-v2")
    forged = replace(
        dataset,
        revision_or_release="0" * 40,
        source_url="https://huggingface.co/datasets/naver-clova-ix/cord-v2/tree/" + "0" * 40,
        expected_file_count=1,
        expected_size_bytes=1,
        file_manifest_sha256="0" * 64,
        external_relative_path="cord/v2/forged",
        manifest_source=replace(
            dataset.manifest_source,
            api_url=(
                "https://huggingface.co/api/datasets/naver-clova-ix/cord-v2/revision/" + "0" * 40
            ),
            download_base_url=(
                "https://huggingface.co/datasets/naver-clova-ix/cord-v2/resolve/" + "0" * 40
            ),
            include_patterns=("data/forged.parquet",),
        ),
    )
    network_called = False

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        raise AssertionError("forged CORD facts must fail before network")

    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="trusted DATA01 registry"):
        acquire_huggingface_dataset(forged, runtime_root=tmp_path)
    with pytest.raises(Data01ValidationError, match="trusted DATA01 registry"):
        verify_acquired_dataset_v1(forged, runtime_root=tmp_path)

    assert network_called is False
    assert tuple(tmp_path.iterdir()) == ()


def test_pubtables_resumable_selection_applies_include_and_exclude_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    selected_path = dataset.manifest_source.include_patterns[0]
    conflicted = replace(
        dataset,
        expected_file_count=1,
        manifest_source=replace(
            dataset.manifest_source,
            include_patterns=(selected_path,),
            exclude_patterns=(selected_path,),
        ),
    )
    _allow_synthetic_pubtables_authority(monkeypatch, conflicted)
    selection_paths = cast(
        "_ResumableSelectionPaths",
        getattr(data01, "_resumable_selection_paths"),
    )

    with pytest.raises(Data01ValidationError, match="include/exclude selection conflicts"):
        selection_paths(conflicted)


def test_acquisition_plan_does_not_claim_download_or_quality() -> None:
    plan = build_acquisition_plan(load_data01_registry())
    datasets = cast("list[dict[str, object]]", plan["datasets"])
    status = {
        cast(str, item["dataset_id"]): cast(bool, item["network_download_authorized"])
        for item in datasets
    }

    assert status == {
        "omnidocbench": False,
        "doclaynet": True,
        "pubtables1m": True,
        "cord-v2": True,
    }
    acknowledged_plan = build_acquisition_plan(
        load_data01_registry(),
        restricted_terms_decision_sha256=omnidocbench_terms_decision_sha256_v1(),
    )
    acknowledged_datasets = cast(
        "list[dict[str, object]]",
        acknowledged_plan["datasets"],
    )
    assert all(cast(bool, item["network_download_authorized"]) for item in acknowledged_datasets)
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
        "license_decision",
        "license_notice",
        "restricted_terms_acknowledged",
        "restricted_terms_decision_sha256",
    ):
        assert field in acquisition
    assert acquisition["quality_authority_claimed"] is False
    assert acquisition["restricted_terms_acknowledged"] is False
    assert acquisition["restricted_terms_decision_sha256"] is None


def test_restricted_acquisition_manifest_persists_terms_acknowledgement() -> None:
    original = load_data01_registry().by_id("omnidocbench")
    file = _remote_file("OmniDocBench.json", b"{}")
    dataset = replace(
        original,
        expected_file_count=1,
        expected_size_bytes=file.size,
        file_manifest_sha256=remote_manifest_sha256((file,)),
    )

    with pytest.raises(Data01ValidationError, match="research-only terms"):
        build_acquisition_manifest_payload(
            dataset,
            (file,),
            retrieved_at=datetime(2026, 7, 24, tzinfo=UTC),
        )
    with pytest.raises(Data01ValidationError, match="does not match"):
        build_acquisition_manifest_payload(
            dataset,
            (file,),
            retrieved_at=datetime(2026, 7, 24, tzinfo=UTC),
            restricted_terms_decision_sha256="0" * 64,
        )
    current_terms_sha256 = omnidocbench_terms_decision_sha256_v1()
    acquisition = build_acquisition_manifest_payload(
        dataset,
        (file,),
        retrieved_at=datetime(2026, 7, 24, tzinfo=UTC),
        restricted_terms_decision_sha256=current_terms_sha256,
    )

    assert acquisition["license_decision"] == "restricted_internal_research"
    assert acquisition["restricted_terms_acknowledged"] is True
    assert acquisition["restricted_terms_decision_sha256"] == current_terms_sha256
    assert acquisition["commercial_use_allowed"] is False
    assert acquisition["public_artifact_allowed"] is False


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


def test_acquired_file_validation_rejects_data_hardlink(tmp_path: Path) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"truth")
    _create_hardlink_or_skip(source=outside, link=root / "truth.json")

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        validate_acquired_files(root, (_remote_file("truth.json", b"truth"),))

    assert outside.read_bytes() == b"truth"


def test_acquired_file_validation_rejects_control_hardlink(tmp_path: Path) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "truth.json").write_bytes(b"truth")
    outside = tmp_path / "outside.json"
    outside.write_bytes(b"outside-control")
    _create_hardlink_or_skip(
        source=outside,
        link=root / "acquisition_manifest.json",
    )

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        validate_acquired_files(
            root,
            (_remote_file("truth.json", b"truth"),),
            allowed_control_files=frozenset({"acquisition_manifest.json"}),
        )

    assert outside.read_bytes() == b"outside-control"


def test_acquired_file_validation_rejects_case_colliding_files(tmp_path: Path) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "Truth.json").write_bytes(b"truth")
    (root / "truth.json").write_bytes(b"truth")
    if len(tuple(root.iterdir())) < 2:
        pytest.skip("filesystem is case-insensitive")

    with pytest.raises(Data01ValidationError, match="case-colliding path"):
        validate_acquired_files(root, (_remote_file("Truth.json", b"truth"),))


def test_acquired_file_validation_does_not_descend_into_unexpected_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "truth.json").write_bytes(b"truth")
    unexpected = root / "unexpected"
    unexpected.mkdir()
    (unexpected / "must-not-be-inspected.txt").write_text("extra", encoding="utf-8")
    original_safe_relative_path = cast(
        "_SafeRelativePath",
        getattr(data01, "_safe_relative_path"),
    )

    def reject_unbounded_descent(value: str, *, label: str) -> str:
        if value.startswith("unexpected/"):
            raise AssertionError("validator descended into an unexpected directory")
        return original_safe_relative_path(value, label=label)

    monkeypatch.setattr(data01, "_safe_relative_path", reject_unbounded_descent)
    with pytest.raises(Data01ValidationError, match=r"file set mismatch.*unexpected/"):
        validate_acquired_files(root, (_remote_file("truth.json", b"truth"),))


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
    [
        "../escape.txt",
        "/absolute.txt",
        "C:/drive.txt",
        "safe/../../escape.txt",
        "NUL.txt",
        "bad?.txt",
        "bad*.txt",
        "bad|name.txt",
        "bad<name>.txt",
        "line\nfeed.txt",
        "CONIN$",
        "CONOUT$",
        "COM\u00b9.txt",
        "COM\u00b2.txt",
        "COM\u00b3.txt",
        "LPT\u00b9.json",
        "LPT\u00b2.json",
        "LPT\u00b3.json",
    ],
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

    reverse_parent_collision = tmp_path / "reverse-parent-collision.zip"
    _write_zip(reverse_parent_collision, {"folder/child.txt": b"child", "folder": b"file"})
    with pytest.raises(Data01ValidationError, match="file/directory collision"):
        inspect_archive_safely(reverse_parent_collision, limits=_SMALL_LIMITS)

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


def test_archive_path_validation_scales_to_large_member_sets(tmp_path: Path) -> None:
    archive_path = tmp_path / "large-member-set.zip"
    member_count = 20_000
    with zipfile.ZipFile(archive_path, mode="w", compression=zipfile.ZIP_STORED) as archive:
        for index in range(member_count):
            archive.writestr(f"pages/page-{index:05d}.json", b"{}")
    limits = ArchiveLimits(
        max_member_count=member_count,
        max_member_bytes=16,
        max_total_uncompressed_bytes=member_count * 2,
        max_compression_ratio=2,
    )

    started = perf_counter()
    inspection = inspect_archive_safely(archive_path, limits=limits)
    elapsed = perf_counter() - started

    assert inspection.file_count == member_count
    assert elapsed < 15


@pytest.mark.parametrize("archive_kind", ["zip", "tar"])
@pytest.mark.parametrize("limit_case", ["member_count", "member_size", "total_size"])
def test_archive_limits_fail_closed_during_inspection(
    tmp_path: Path, archive_kind: str, limit_case: str
) -> None:
    entries = {"first.txt": b"ab", "second.txt": b"cd"}
    limits = _SMALL_LIMITS
    expected_error = ""
    if limit_case == "member_count":
        limits = replace(limits, max_member_count=1)
        expected_error = "member count"
    elif limit_case == "member_size":
        limits = replace(limits, max_member_bytes=1)
        expected_error = "member is too large"
    else:
        limits = replace(limits, max_total_uncompressed_bytes=3)
        expected_error = "uncompressed size"

    archive_path = tmp_path / f"limit-{limit_case}.{archive_kind}"
    if archive_kind == "zip":
        _write_zip(archive_path, entries)
    else:
        _write_tar(archive_path, entries)

    with pytest.raises(Data01ValidationError, match=expected_error):
        inspect_archive_safely(archive_path, limits=limits)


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
    registry_files = (
        DATA01_DEFAULT_REGISTRY_PATH,
        OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH,
    )
    registry_bytes = b"\n".join(path.read_bytes() for path in registry_files)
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


def test_remote_download_retries_transient_failures_with_default_partial_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    expected = _remote_file("images/page.png", content)
    target = tmp_path / expected.path
    target.parent.mkdir()
    retryable_error = cast(
        "type[Exception]",
        getattr(data01, "_RetryableDownloadError"),
    )
    attempts = 0
    delays: list[float] = []

    def flaky_download_once(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, timeout_seconds
        nonlocal attempts
        attempts += 1
        assert expected.path == "images/page.png"
        assert not target.exists()
        if attempts < 3:
            target.write_bytes(b"partial")
            raise retryable_error("connection reset")
        target.write_bytes(content)

    def record_delay(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr(data01, "_download_remote_file_once", flaky_download_once)
    monkeypatch.setattr(data01.time, "sleep", record_delay)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    download(
        url="https://example.test/page.png",
        target=target,
        expected=expected,
        timeout_seconds=5,
    )

    assert attempts == 3
    assert delays == [1.0, 2.0]
    assert target.read_bytes() == content


def test_remote_download_retry_exhaustion_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _remote_file("images/page.png", b"complete")
    target = tmp_path / expected.path
    target.parent.mkdir()
    retryable_error = cast(
        "type[Exception]",
        getattr(data01, "_RetryableDownloadError"),
    )
    attempts = 0
    delays: list[float] = []

    def always_fail(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, expected, timeout_seconds
        nonlocal attempts
        attempts += 1
        target.write_bytes(b"partial")
        raise retryable_error("connection reset")

    def record_delay(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr(data01, "_download_remote_file_once", always_fail)
    monkeypatch.setattr(data01.time, "sleep", record_delay)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    with pytest.raises(Data01ValidationError, match="failed after 4 attempts"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
        )

    assert attempts == 4
    assert delays == [1.0, 2.0, 4.0]
    assert not target.exists()


def test_remote_download_preserves_partial_only_when_explicitly_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _remote_file("images/page.png", b"complete")
    target = tmp_path / expected.path
    target.parent.mkdir()
    retryable_error = cast(
        "type[Exception]",
        getattr(data01, "_RetryableDownloadError"),
    )
    attempts = 0

    def always_fail(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, expected, timeout_seconds
        nonlocal attempts
        attempts += 1
        target.write_bytes(b"partial")
        raise retryable_error("connection reset")

    def no_delay(seconds: float) -> None:
        del seconds

    monkeypatch.setattr(data01, "_download_remote_file_once", always_fail)
    monkeypatch.setattr(data01.time, "sleep", no_delay)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    with pytest.raises(Data01ValidationError, match="failed after 4 attempts"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
            preserve_partial=True,
        )

    assert attempts == 4
    assert target.read_bytes() == b"partial"


def test_remote_download_retries_truncated_transfer_but_not_hash_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    expected = _remote_file("images/page.png", content)
    target = tmp_path / expected.path
    target.parent.mkdir()
    responses = (content[:4], content[4:])
    response_index = 0
    delays: list[float] = []

    class FakeResponse:
        def __init__(self, payload: bytes, *, start: int) -> None:
            self._stream = io.BytesIO(payload)
            self.status = 200 if start == 0 else 206
            self.headers = {"Content-Length": str(expected.size - start)}
            if start:
                self.headers["Content-Range"] = f"bytes {start}-{expected.size - 1}/{expected.size}"

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def geturl(self) -> str:
            return "https://example.test/page.png"

        def getcode(self) -> int:
            return self.status

        def read(self, size: int) -> bytes:
            return self._stream.read(size)

    def fake_urlopen(request: object, *, timeout: float) -> FakeResponse:
        nonlocal response_index
        assert timeout == 5
        request_range = cast(urllib.request.Request, request).get_header("Range")
        start = (
            0
            if request_range is None
            else int(request_range.removeprefix("bytes=").removesuffix("-"))
        )
        response = FakeResponse(responses[response_index], start=start)
        response_index += 1
        return response

    def record_delay(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr(data01.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(data01.time, "sleep", record_delay)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    download(
        url="https://example.test/page.png",
        target=target,
        expected=expected,
        timeout_seconds=5,
        preserve_partial=True,
    )

    assert response_index == 2
    assert delays == [1.0]
    assert target.read_bytes() == content

    target.unlink()
    corrupt = b"corrupt!"
    assert len(corrupt) == expected.size

    def corrupt_urlopen(request: object, *, timeout: float) -> FakeResponse:
        del request
        assert timeout == 5
        return FakeResponse(corrupt, start=0)

    monkeypatch.setattr(data01.urllib.request, "urlopen", corrupt_urlopen)
    with pytest.raises(Data01ValidationError, match="hash/size drift"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
        )
    assert delays == [1.0]
    assert not target.exists()


def test_remote_download_uses_copy_on_write_for_partial_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    expected = _remote_file("page.png", content)
    target = tmp_path / expected.path
    target.write_bytes(content[:4])
    target_open_modes: list[str] = []
    path_type = type(target)
    original_open = path_type.open

    class FakeResponse:
        headers = {
            "Content-Length": str(len(content) - 4),
            "Content-Range": f"bytes 4-{len(content) - 1}/{len(content)}",
        }

        def __init__(self) -> None:
            self._stream = io.BytesIO(content[4:])

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def geturl(self) -> str:
            return "https://example.test/page.png"

        def getcode(self) -> int:
            return 206

        def read(self, size: int) -> bytes:
            return self._stream.read(size)

    def counting_open(self: Path, mode: str = "r") -> IO[bytes]:
        if self == target:
            target_open_modes.append(mode)
        return cast("IO[bytes]", original_open(self, mode))

    def fake_urlopen(request: object, *, timeout: float) -> FakeResponse:
        del request
        assert timeout == 5
        return FakeResponse()

    monkeypatch.setattr(path_type, "open", counting_open)
    monkeypatch.setattr(data01.urllib.request, "urlopen", fake_urlopen)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    download(
        url="https://example.test/page.png",
        target=target,
        expected=expected,
        timeout_seconds=5,
        preserve_partial=True,
    )

    assert target_open_modes == ["rb", "rb"]
    assert target.read_bytes() == content
    assert tuple(tmp_path.glob(".page.png.data01-write-*")) == ()


def test_remote_download_copy_on_write_contains_mid_transfer_hardlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    partial = content[:4]
    expected = _remote_file("page.png", content)
    target = tmp_path / expected.path
    target.write_bytes(partial)
    outside_alias = tmp_path / "outside-alias.bin"

    class FakeResponse:
        headers = {
            "Content-Length": str(len(content) - len(partial)),
            "Content-Range": (f"bytes {len(partial)}-{len(content) - 1}/{len(content)}"),
        }

        def __init__(self) -> None:
            self._stream = io.BytesIO(content[len(partial) :])
            self._linked = False

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def geturl(self) -> str:
            return "https://example.test/page.png"

        def getcode(self) -> int:
            return 206

        def read(self, size: int) -> bytes:
            if not self._linked:
                _create_hardlink_or_skip(source=target, link=outside_alias)
                self._linked = True
            return self._stream.read(size)

    def fake_urlopen(request: object, *, timeout: float) -> FakeResponse:
        typed_request = cast(urllib.request.Request, request)
        assert typed_request.get_header("Range") == f"bytes={len(partial)}-"
        assert timeout == 5
        return FakeResponse()

    monkeypatch.setattr(data01.urllib.request, "urlopen", fake_urlopen)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    download(
        url="https://example.test/page.png",
        target=target,
        expected=expected,
        timeout_seconds=5,
        preserve_partial=True,
    )

    assert target.read_bytes() == content
    assert outside_alias.read_bytes() == partial
    assert target.stat().st_nlink == 1
    assert outside_alias.stat().st_nlink == 1
    assert tuple(tmp_path.glob(".page.png.data01-write-*")) == ()


@pytest.mark.parametrize(
    ("status", "content_range"),
    [
        (200, None),
        (206, None),
        (206, "bytes 3-7/8"),
        (206, "bytes 4-6/8"),
    ],
)
def test_remote_download_rejects_non_exact_range_responses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    content_range: str | None,
) -> None:
    content = b"complete"
    expected = _remote_file("page.png", content)
    target = tmp_path / expected.path
    target.write_bytes(content[:4])

    class FakeResponse:
        def __init__(self) -> None:
            self.headers = {"Content-Length": "4"}
            if content_range is not None:
                self.headers["Content-Range"] = content_range

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def geturl(self) -> str:
            return "https://example.test/page.png"

        def getcode(self) -> int:
            return status

        def read(self, size: int) -> bytes:
            del size
            return b""

    def fake_urlopen(request: object, *, timeout: float) -> FakeResponse:
        del request
        assert timeout == 5
        return FakeResponse()

    monkeypatch.setattr(data01.urllib.request, "urlopen", fake_urlopen)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    with pytest.raises(Data01ValidationError, match="strict range resume"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
            preserve_partial=True,
        )

    assert target.read_bytes() == content[:4]


def test_remote_download_rejects_symlink_target_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _remote_file("page.png", b"complete")
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"outside")
    target = tmp_path / expected.path
    try:
        target.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")
    network_called = False

    def unexpected_urlopen(request: object, *, timeout: float) -> object:
        nonlocal network_called
        del request, timeout
        network_called = True
        raise AssertionError("network must not be reached")

    monkeypatch.setattr(data01.urllib.request, "urlopen", unexpected_urlopen)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    with pytest.raises(Data01ValidationError, match="not a regular file"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
            preserve_partial=True,
        )

    assert network_called is False
    assert outside.read_bytes() == b"outside"


def test_remote_download_rejects_hardlink_target_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _remote_file("page.png", b"complete")
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"outside")
    target = tmp_path / expected.path
    _create_hardlink_or_skip(source=outside, link=target)
    network_called = False

    def unexpected_urlopen(request: object, *, timeout: float) -> object:
        nonlocal network_called
        del request, timeout
        network_called = True
        raise AssertionError("network must not be reached")

    monkeypatch.setattr(data01.urllib.request, "urlopen", unexpected_urlopen)
    download = cast(
        "_RemoteFileDownloader",
        getattr(data01, "_download_remote_file"),
    )

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        download(
            url="https://example.test/page.png",
            target=target,
            expected=expected,
            timeout_seconds=5,
            preserve_partial=True,
        )

    assert network_called is False
    assert outside.read_bytes() == b"outside"


def test_control_file_writer_rejects_hardlink_before_truncation(tmp_path: Path) -> None:
    outside = tmp_path / "outside.json"
    outside.write_bytes(b"outside-control")
    control = tmp_path / "file_manifest.json"
    _create_hardlink_or_skip(source=outside, link=control)
    write_control = cast(
        "_ControlFileWriter",
        getattr(data01, "_write_control_file_bytes"),
    )

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        write_control(control, b"replacement")

    assert outside.read_bytes() == b"outside-control"


def test_control_file_writer_copy_on_write_contains_mid_write_hardlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control = tmp_path / "file_manifest.json"
    original_payload = b"old-control"
    replacement = b'{"schema_version":"replacement"}\n'
    control.write_bytes(original_payload)
    outside_alias = tmp_path / "outside-control.json"
    original_fsync = data01.os.fsync
    linked = False

    def link_during_fsync(descriptor: int) -> None:
        nonlocal linked
        if not linked:
            _create_hardlink_or_skip(source=control, link=outside_alias)
            linked = True
        original_fsync(descriptor)

    monkeypatch.setattr(data01.os, "fsync", link_during_fsync)
    write_control = cast(
        "_ControlFileWriter",
        getattr(data01, "_write_control_file_bytes"),
    )

    write_control(control, replacement)

    assert linked is True
    assert control.read_bytes() == replacement
    assert outside_alias.read_bytes() == original_payload
    assert control.stat().st_nlink == 1
    assert outside_alias.stat().st_nlink == 1
    assert tuple(tmp_path.glob(".file_manifest.json.data01-write-*")) == ()


def test_control_file_writer_rejects_target_replacement_observed_before_promotion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control = tmp_path / "file_manifest.json"
    control.write_bytes(b"old-control")
    concurrent_payload = b"concurrent-owner"
    original_fsync = data01.os.fsync
    replaced = False

    def replace_during_fsync(descriptor: int) -> None:
        nonlocal replaced
        if not replaced:
            replacement = tmp_path / "concurrent.json"
            replacement.write_bytes(concurrent_payload)
            replacement.replace(control)
            replaced = True
        original_fsync(descriptor)

    monkeypatch.setattr(data01.os, "fsync", replace_during_fsync)
    write_control = cast(
        "_ControlFileWriter",
        getattr(data01, "_write_control_file_bytes"),
    )

    with pytest.raises(Data01ValidationError, match="changed before promotion"):
        write_control(control, b"writer-payload")

    assert replaced is True
    assert control.read_bytes() == concurrent_payload
    assert tuple(tmp_path.glob(".file_manifest.json.data01-write-*")) == ()


def test_huggingface_acquisition_writes_validated_atomic_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"contract-valid parquet bytes"
    remote_file = _remote_file("data/test.parquet", content)
    dataset = replace(
        load_data01_registry().by_id("cord-v2"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path="cord/v2/acquisition-test",
    )
    _allow_synthetic_cord_authority(monkeypatch, dataset)

    def allow_test_runtime_root(runtime_root: Path) -> None:
        assert runtime_root == tmp_path

    def fake_verify(
        received: DatasetEntry, *, timeout_seconds: float = 60.0
    ) -> tuple[RemoteFile, ...]:
        assert received == dataset
        assert timeout_seconds == 5
        return (remote_file,)

    def fake_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        assert url.startswith("https://huggingface.co/")
        assert expected == remote_file
        assert timeout_seconds == 5
        target.write_bytes(content)

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01, "_download_remote_file", fake_download)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
        timeout_seconds=5,
    )
    verification = verify_acquired_dataset_v1(
        dataset,
        runtime_root=tmp_path,
    )

    validate_acquired_files(
        destination,
        (remote_file,),
        allowed_control_files=frozenset({"acquisition_manifest.json", "file_manifest.json"}),
    )
    acquisition = cast(
        "dict[str, object]",
        json.loads((destination / "acquisition_manifest.json").read_text(encoding="utf-8")),
    )
    assert acquisition["license_decision"] == "allowed"
    assert acquisition["restricted_terms_acknowledged"] is False
    assert acquisition["restricted_terms_decision_sha256"] is None
    assert verification["dataset_id"] == "cord-v2"
    assert verification["file_count"] == 1
    assert verification["size_bytes"] == remote_file.size
    assert verification["control_snapshot_consistent"] is True
    assert not tuple(destination.parent.glob(f".{dataset.dataset_id}.data01-*"))
    assert not (destination.parent / ".cord-v2.acquisition.lock").exists()


def test_huggingface_acquisition_failure_never_promotes_partial_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _remote_file("data/a.parquet", b"a")
    second = _remote_file("data/b.parquet", b"b")
    files = (first, second)
    dataset = replace(
        load_data01_registry().by_id("cord-v2"),
        expected_file_count=2,
        expected_size_bytes=2,
        file_manifest_sha256=remote_manifest_sha256(files),
        external_relative_path="cord/v2/failure-test",
    )
    _allow_synthetic_cord_authority(monkeypatch, dataset)

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        del received, timeout_seconds
        return files

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)

    def fail_second_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, timeout_seconds
        if expected == second:
            raise Data01ValidationError("simulated second-file failure")
        target.write_bytes(b"a")

    monkeypatch.setattr(data01, "_download_remote_file", fail_second_download)

    with pytest.raises(Data01ValidationError, match="second-file failure"):
        acquire_huggingface_dataset(dataset, runtime_root=tmp_path)

    destination = tmp_path / "cord" / "v2" / "failure-test"
    assert not destination.exists()
    staging_paths = tuple(destination.parent.glob(f".{dataset.dataset_id}.data01-*"))
    assert staging_paths == ()
    assert not (destination.parent / ".cord-v2.acquisition.lock").exists()


def test_huggingface_acquisition_rejects_concurrent_writer_for_same_dataset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    remote_file = _remote_file("data/selected.bin", content)
    dataset = _pubtables_resume_dataset(
        (remote_file,),
        external_relative_path="pubtables1m/concurrent-writer",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    nested_rejected = False
    verify_calls = 0

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        nonlocal nested_rejected, verify_calls
        assert received == dataset
        del timeout_seconds
        verify_calls += 1
        with pytest.raises(Data01ValidationError, match="acquisition lock already exists"):
            acquire_huggingface_dataset(
                dataset,
                runtime_root=tmp_path,
            )
        nested_rejected = True
        return (remote_file,)

    def complete_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None:
        del url, timeout_seconds
        assert expected == remote_file
        assert preserve_partial is True
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01, "_download_remote_file", complete_download)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
    )

    assert nested_rejected is True
    assert verify_calls == 1
    assert (destination / remote_file.path).read_bytes() == content
    assert not (destination.parent / ".pubtables1m.acquisition.lock").exists()


def test_huggingface_acquisition_stale_lock_fails_closed_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    remote_file = _remote_file("data/selected.bin", content)
    dataset = _pubtables_resume_dataset(
        (remote_file,),
        external_relative_path="pubtables1m/stale-lock",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    parent = tmp_path / "pubtables1m"
    parent.mkdir()
    lock_path_for = cast(
        "_AcquisitionLockPath",
        getattr(data01, "_dataset_acquisition_lock_path"),
    )
    lock_path = lock_path_for(
        parent=parent,
        dataset_id=dataset.dataset_id,
    )
    lock_path.write_bytes(b"stale-lock")
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        raise AssertionError("stale acquisition lock must fail before network")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="stale lock recovery is required"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
        )

    assert network_called is False
    assert lock_path.read_bytes() == b"stale-lock"


def test_huggingface_acquisition_rejects_insufficient_capacity_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = replace(
        load_data01_registry().by_id("pubtables1m"),
        external_relative_path="pubtables1m/capacity-test",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    expected_size_bytes = dataset.expected_size_bytes
    assert expected_size_bytes is not None
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    def insufficient_disk_usage(_: object) -> _DiskUsage:
        return _DiskUsage(
            total=expected_size_bytes,
            used=0,
            free=expected_size_bytes,
        )

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)
    monkeypatch.setattr(data01.shutil, "disk_usage", insufficient_disk_usage)

    with pytest.raises(Data01ValidationError, match="insufficient free space"):
        acquire_huggingface_dataset(dataset, runtime_root=tmp_path)

    assert network_called is False
    assert not (tmp_path / "pubtables1m" / "capacity-test").exists()
    assert not tuple((tmp_path / "pubtables1m").glob(".pubtables1m.data01-*"))


def test_huggingface_acquisition_rejects_stale_staging_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = replace(
        load_data01_registry().by_id("pubtables1m"),
        external_relative_path="pubtables1m/stale-test",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    parent = tmp_path / "pubtables1m"
    stale = parent / ".pubtables1m.data01-interrupted"
    stale.mkdir(parents=True)
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="stale DATA01 acquisition staging"):
        acquire_huggingface_dataset(dataset, runtime_root=tmp_path)

    assert network_called is False
    assert stale.is_dir()
    assert not (parent / "stale-test").exists()


@pytest.mark.parametrize("staging_count", [0, 2])
def test_pubtables_resume_requires_exactly_one_staging_before_network(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    staging_count: int,
) -> None:
    dataset = replace(
        load_data01_registry().by_id("pubtables1m"),
        external_relative_path=f"pubtables1m/staging-count-{staging_count}",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    parent = tmp_path / "pubtables1m"
    parent.mkdir(parents=True)
    for index in range(staging_count):
        (parent / f".pubtables1m.data01-{index}").mkdir()
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="exactly one DATA01 staging"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False


def test_pubtables_resume_rejects_unexpected_staging_path_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = replace(
        load_data01_registry().by_id("pubtables1m"),
        external_relative_path="pubtables1m/unexpected-staging",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    staging = tmp_path / "pubtables1m" / ".pubtables1m.data01-interrupted"
    staging.mkdir(parents=True)
    (staging / "unexpected.bin").write_bytes(b"unexpected")
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="unexpected file"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False


def test_pubtables_resume_rejects_staging_symlink_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = replace(
        load_data01_registry().by_id("pubtables1m"),
        external_relative_path="pubtables1m/link-staging",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    staging = tmp_path / "pubtables1m" / ".pubtables1m.data01-interrupted"
    staging.mkdir(parents=True)
    selected_path = dataset.manifest_source.include_patterns[0]
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"outside")
    target = staging / selected_path
    try:
        target.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="symlink or junction"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False
    assert outside.read_bytes() == b"outside"


def test_pubtables_resume_rejects_staging_data_hardlink_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    destination = tmp_path / dataset.external_relative_path
    staging = destination.parent / ".pubtables1m.data01-interrupted"
    staging.mkdir(parents=True)
    selected_path = dataset.manifest_source.include_patterns[0]
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"outside-data")
    target = staging / selected_path
    target.parent.mkdir(parents=True, exist_ok=True)
    _create_hardlink_or_skip(source=outside, link=target)
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        raise AssertionError("network must not be reached")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False
    assert outside.read_bytes() == b"outside-data"


def test_pubtables_resume_rejects_staging_control_hardlink_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = load_data01_registry().by_id("pubtables1m")
    destination = tmp_path / dataset.external_relative_path
    staging = destination.parent / ".pubtables1m.data01-interrupted"
    staging.mkdir(parents=True)
    outside = tmp_path / "outside-control.json"
    outside.write_bytes(b"outside-control")
    _create_hardlink_or_skip(
        source=outside,
        link=staging / "file_manifest.json",
    )
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        raise AssertionError("network must not be reached")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="must not be a hardlink"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False
    assert outside.read_bytes() == b"outside-control"


def test_resumable_staging_uses_current_opened_stat_for_declared_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    staging = tmp_path / ".pubtables1m.data01-interrupted"
    target = staging / "data" / "selected.bin"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"x")
    original_validate = cast(
        "_SingleLinkPathValidator",
        getattr(data01, "_assert_single_link_regular_path"),
    )
    changed = False

    def grow_before_open(path: Path, *, label: str) -> os.stat_result:
        nonlocal changed
        if path == target and not changed:
            target.write_bytes(b"oversized")
            changed = True
        return original_validate(path, label=label)

    monkeypatch.setattr(data01, "_assert_single_link_regular_path", grow_before_open)
    inspect_staging = cast(
        "_ResumableStagingInspector",
        getattr(data01, "_inspect_resumable_acquisition_staging"),
    )

    with pytest.raises(Data01ValidationError, match="exceeds declared size"):
        inspect_staging(
            staging,
            expected_files={"data/selected.bin": 1},
            expected_total_size=1,
        )

    assert changed is True


def test_non_pubtables_huggingface_resume_is_rejected_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset = replace(
        load_data01_registry().by_id("cord-v2"),
        external_relative_path="cord/v2/resume-not-authorized",
    )
    network_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def unexpected_verify(
        received: DatasetEntry, *, timeout_seconds: float
    ) -> tuple[RemoteFile, ...]:
        nonlocal network_called
        del received, timeout_seconds
        network_called = True
        return ()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", unexpected_verify)

    with pytest.raises(Data01ValidationError, match="resume is not authorized for cord-v2"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert network_called is False


def test_pubtables_acquisition_failure_retains_only_hidden_resumable_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    remote_file = _remote_file("data/selected.bin", content)
    files = (remote_file,)
    dataset = _pubtables_resume_dataset(
        files,
        external_relative_path="pubtables1m/interrupted-initial",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        del timeout_seconds
        return files

    def interrupted_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None:
        del url, expected, timeout_seconds
        assert preserve_partial is True
        target.write_bytes(content[:4])
        raise Data01ValidationError("simulated PubTables interruption")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01, "_download_remote_file", interrupted_download)

    with pytest.raises(Data01ValidationError, match="simulated PubTables"):
        acquire_huggingface_dataset(dataset, runtime_root=tmp_path)

    destination = tmp_path / dataset.external_relative_path
    assert not destination.exists()
    staging_paths = tuple(destination.parent.glob(".pubtables1m.data01-*"))
    assert len(staging_paths) == 1
    assert (staging_paths[0] / remote_file.path).read_bytes() == content[:4]


def test_huggingface_acquisition_explicitly_resumes_one_validated_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_content = b"complete-a"
    second_content = b"complete-b"
    first = _remote_file("data/a.parquet", first_content)
    second = _remote_file("data/b.parquet", second_content)
    files = (first, second)
    dataset = _pubtables_resume_dataset(
        files,
        external_relative_path="pubtables1m/resume-test",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    parent = tmp_path / "pubtables1m"
    staging = parent / ".pubtables1m.data01-interrupted"
    (staging / "data").mkdir(parents=True)
    (staging / first.path).write_bytes(first_content)
    (staging / second.path).write_bytes(second_content[:4])
    network_calls = 0

    class FakeResponse:
        status = 206
        headers = {
            "Content-Length": str(len(second_content) - 4),
            "Content-Range": f"bytes 4-{len(second_content) - 1}/{len(second_content)}",
        }

        def __init__(self) -> None:
            self._stream = io.BytesIO(second_content[4:])

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def geturl(self) -> str:
            return "https://example.test/data/b.parquet"

        def getcode(self) -> int:
            return self.status

        def read(self, size: int) -> bytes:
            return self._stream.read(size)

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        assert timeout_seconds == 5
        return files

    def fake_urlopen(request: object, *, timeout: float) -> FakeResponse:
        nonlocal network_calls
        network_calls += 1
        assert timeout == 5
        typed_request = cast(urllib.request.Request, request)
        assert typed_request.get_header("Range") == "bytes=4-"
        assert typed_request.full_url.endswith("data/b.parquet?download=true")
        return FakeResponse()

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01.urllib.request, "urlopen", fake_urlopen)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
        timeout_seconds=5,
        resume_acquisition=True,
    )

    assert network_calls == 1
    assert destination == tmp_path / "pubtables1m" / "resume-test"
    assert (destination / first.path).read_bytes() == first_content
    assert (destination / second.path).read_bytes() == second_content
    assert (destination / "file_manifest.json").is_file()
    assert (destination / "acquisition_manifest.json").is_file()
    assert not staging.exists()


def test_pubtables_resume_recovers_interrupted_control_manifest_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"complete"
    remote_file = _remote_file("data/selected.bin", content)
    files = (remote_file,)
    dataset = _pubtables_resume_dataset(
        files,
        external_relative_path="pubtables1m/control-recovery",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    staging = tmp_path / "pubtables1m" / ".pubtables1m.data01-interrupted"
    (staging / "data").mkdir(parents=True)
    (staging / remote_file.path).write_bytes(content)
    (staging / "file_manifest.json").write_bytes(b"interrupted file manifest")
    (staging / "acquisition_manifest.json").write_bytes(b"interrupted acquisition manifest")

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        del timeout_seconds
        return files

    def unexpected_urlopen(request: object, *, timeout: float) -> object:
        del request, timeout
        raise AssertionError("complete staged files must not contact the download endpoint")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01.urllib.request, "urlopen", unexpected_urlopen)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
        resume_acquisition=True,
    )

    assert (
        json.loads((destination / "file_manifest.json").read_bytes())["dataset_id"] == "pubtables1m"
    )
    assert (
        json.loads((destination / "acquisition_manifest.json").read_bytes())["dataset_id"]
        == "pubtables1m"
    )
    assert not staging.exists()


def test_pubtables_resume_capacity_accounts_for_copy_on_write_overhead(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"x" * 100
    remote_file = _remote_file("data/selected.bin", content)
    files = (remote_file,)
    dataset = _pubtables_resume_dataset(
        files,
        external_relative_path="pubtables1m/remaining-capacity",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    staging = tmp_path / "pubtables1m" / ".pubtables1m.data01-interrupted"
    (staging / "data").mkdir(parents=True)
    (staging / remote_file.path).write_bytes(content[:80])
    headroom = cast(
        "int",
        getattr(data01, "_MIN_ACQUISITION_FREE_HEADROOM_BYTES"),
    )
    capacity_checks = 0

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        del timeout_seconds
        return files

    def exact_remaining_capacity(_: object) -> _DiskUsage:
        nonlocal capacity_checks
        capacity_checks += 1
        return _DiskUsage(total=headroom + 120, used=0, free=headroom + 120)

    def complete_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None:
        del url, timeout_seconds
        assert expected == remote_file
        assert preserve_partial is True
        target.write_bytes(content)

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01.shutil, "disk_usage", exact_remaining_capacity)
    monkeypatch.setattr(data01, "_download_remote_file", complete_download)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
        resume_acquisition=True,
    )

    assert capacity_checks == 2
    assert (destination / remote_file.path).read_bytes() == content


def test_pubtables_resume_rejects_insufficient_retry_capacity_before_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"x" * 100
    remote_file = _remote_file("data/selected.bin", content)
    dataset = _pubtables_resume_dataset(
        (remote_file,),
        external_relative_path="pubtables1m/insufficient-mutation-capacity",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    staging = tmp_path / "pubtables1m" / ".pubtables1m.data01-interrupted"
    (staging / "data").mkdir(parents=True)
    (staging / remote_file.path).write_bytes(content[:80])
    headroom = cast(
        "int",
        getattr(data01, "_MIN_ACQUISITION_FREE_HEADROOM_BYTES"),
    )
    metadata_called = False
    download_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def insufficient_capacity(_: object) -> _DiskUsage:
        return _DiskUsage(total=headroom + 119, used=0, free=headroom + 119)

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        nonlocal metadata_called
        assert received == dataset
        del timeout_seconds
        metadata_called = True
        return (remote_file,)

    def unexpected_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None:
        nonlocal download_called
        del url, target, expected, timeout_seconds, preserve_partial
        download_called = True
        raise AssertionError("retry-unsafe capacity must fail before archive download")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01.shutil, "disk_usage", insufficient_capacity)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01, "_download_remote_file", unexpected_download)

    with pytest.raises(Data01ValidationError, match="insufficient free space"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            resume_acquisition=True,
        )

    assert metadata_called is True
    assert download_called is False


def test_initial_pubtables_capacity_reserves_largest_file_for_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"x" * 100
    remote_file = _remote_file("data/selected.bin", content)
    dataset = _pubtables_resume_dataset(
        (remote_file,),
        external_relative_path="pubtables1m/initial-retry-capacity",
    )
    _allow_synthetic_pubtables_authority(monkeypatch, dataset)
    headroom = cast(
        "int",
        getattr(data01, "_MIN_ACQUISITION_FREE_HEADROOM_BYTES"),
    )
    capacity_checks = 0
    download_called = False

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        del timeout_seconds
        return (remote_file,)

    def insufficient_retry_reserve(_: object) -> _DiskUsage:
        nonlocal capacity_checks
        capacity_checks += 1
        return _DiskUsage(total=headroom + 199, used=0, free=headroom + 199)

    def unexpected_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
        preserve_partial: bool = False,
    ) -> None:
        nonlocal download_called
        del url, target, expected, timeout_seconds, preserve_partial
        download_called = True
        raise AssertionError("initial retry reserve must fail before archive download")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01.shutil, "disk_usage", insufficient_retry_reserve)
    monkeypatch.setattr(data01, "_download_remote_file", unexpected_download)

    with pytest.raises(Data01ValidationError, match="insufficient free space"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
        )

    assert capacity_checks == 2
    assert download_called is False


def test_omnidocbench_acquisition_and_offline_verification_bind_restricted_terms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b'{"dataset":"omnidocbench","truth":[]}'
    remote_file = _remote_file("OmniDocBench.json", content)
    dataset = replace(
        load_data01_registry().by_id("omnidocbench"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path=f"omnidocbench/{OMNIDOCBENCH_REVISION}-test",
    )
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()

    def allow_test_runtime_root(runtime_root: Path) -> None:
        assert runtime_root == tmp_path

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        assert timeout_seconds == 300
        return (remote_file,)

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)

    def fake_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, timeout_seconds
        assert expected == remote_file
        target.write_bytes(content)

    monkeypatch.setattr(data01, "_download_remote_file", fake_download)

    destination = acquire_huggingface_dataset(
        dataset,
        runtime_root=tmp_path,
        restricted_terms_decision_sha256=terms_sha256,
    )
    receipt_path = _write_omnidocbench_acquisition_receipt(
        tmp_path / "omnidocbench_acquisition_receipt.json",
        dataset=dataset,
        files=(remote_file,),
        destination=destination,
        terms_sha256=terms_sha256,
    )
    monkeypatch.setattr(data01, "OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)
    verification = verify_acquired_dataset_v1(
        dataset,
        runtime_root=tmp_path,
        restricted_terms_decision_sha256=terms_sha256,
    )

    acquisition = cast(
        "dict[str, object]",
        json.loads((destination / "acquisition_manifest.json").read_text(encoding="utf-8")),
    )
    assert acquisition["restricted_terms_acknowledged"] is True
    assert acquisition["restricted_terms_decision_sha256"] == terms_sha256
    assert acquisition["commercial_use_allowed"] is False
    assert acquisition["redistribution_allowed"] is False
    assert acquisition["public_artifact_allowed"] is False
    assert verification == {
        "schema_version": "kernel_p_phase6_data01_acquired_verification_v2",
        "dataset_id": "omnidocbench",
        "revision_or_release": OMNIDOCBENCH_REVISION,
        "destination": str(destination),
        "file_count": 1,
        "size_bytes": remote_file.size,
        "file_manifest_sha256": remote_manifest_sha256((remote_file,)),
        "file_manifest_control_sha256": hashlib.sha256(
            (destination / "file_manifest.json").read_bytes()
        ).hexdigest(),
        "acquisition_manifest_sha256": hashlib.sha256(
            (destination / "acquisition_manifest.json").read_bytes()
        ).hexdigest(),
        "acquisition_receipt_sha256": hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
        "control_snapshot_consistent": True,
        "restricted_terms_decision_sha256": terms_sha256,
        "public_artifact_allowed": False,
        "quality_authority_claimed": False,
    }


def test_omnidocbench_download_failure_preserves_pre_resume_cleanup_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"truth"
    remote_file = _remote_file("OmniDocBench.json", content)
    dataset = replace(
        load_data01_registry().by_id("omnidocbench"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path=f"omnidocbench/{OMNIDOCBENCH_REVISION}-failure-test",
    )
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()

    def allow_test_runtime_root(_: Path) -> None:
        return

    def fake_verify(received: DatasetEntry, *, timeout_seconds: float) -> tuple[RemoteFile, ...]:
        assert received == dataset
        del timeout_seconds
        return (remote_file,)

    def fail_download(
        *,
        url: str,
        target: Path,
        expected: RemoteFile,
        timeout_seconds: float,
    ) -> None:
        del url, expected, timeout_seconds
        target.write_bytes(b"partial")
        raise Data01ValidationError("simulated OmniDocBench transfer failure")

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    monkeypatch.setattr(data01, "verify_huggingface_upstream", fake_verify)
    monkeypatch.setattr(data01, "_download_remote_file", fail_download)

    with pytest.raises(Data01ValidationError, match="simulated OmniDocBench"):
        acquire_huggingface_dataset(
            dataset,
            runtime_root=tmp_path,
            restricted_terms_decision_sha256=terms_sha256,
        )

    destination = tmp_path / dataset.external_relative_path
    assert not destination.exists()
    assert not tuple(destination.parent.glob(".omnidocbench.data01-*"))


def test_omnidocbench_offline_verification_rejects_truth_or_policy_tamper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"truth"
    remote_file = _remote_file("OmniDocBench.json", content)
    dataset = replace(
        load_data01_registry().by_id("omnidocbench"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path=f"omnidocbench/{OMNIDOCBENCH_REVISION}-tamper-test",
    )
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()

    def allow_test_runtime_root(runtime_root: Path) -> None:
        assert runtime_root == tmp_path

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    destination = tmp_path / dataset.external_relative_path
    destination.mkdir(parents=True)
    (destination / remote_file.path).write_bytes(content)
    (destination / "file_manifest.json").write_text(
        json.dumps(
            build_file_manifest_payload(dataset, (remote_file,)),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    acquisition = build_acquisition_manifest_payload(
        dataset,
        (remote_file,),
        retrieved_at=datetime(2026, 7, 25, tzinfo=UTC),
        restricted_terms_decision_sha256=terms_sha256,
    )
    acquisition["public_artifact_allowed"] = True
    (destination / "acquisition_manifest.json").write_text(
        json.dumps(acquisition, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(Data01ValidationError, match="legal policy"):
        verify_acquired_dataset_v1(
            dataset,
            runtime_root=tmp_path,
            restricted_terms_decision_sha256=terms_sha256,
        )

    acquisition["public_artifact_allowed"] = False
    (destination / "acquisition_manifest.json").write_text(
        json.dumps(acquisition, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    receipt_path = _write_omnidocbench_acquisition_receipt(
        tmp_path / "omnidocbench_acquisition_receipt.json",
        dataset=dataset,
        files=(remote_file,),
        destination=destination,
        terms_sha256=terms_sha256,
    )
    monkeypatch.setattr(data01, "OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)
    (destination / remote_file.path).write_bytes(b"other")
    with pytest.raises(Data01ValidationError, match="hash/size drift"):
        verify_acquired_dataset_v1(
            dataset,
            runtime_root=tmp_path,
            restricted_terms_decision_sha256=terms_sha256,
        )


def test_omnidocbench_receipt_rejects_retrieved_at_tamper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"truth"
    remote_file = _remote_file("OmniDocBench.json", content)
    dataset = replace(
        load_data01_registry().by_id("omnidocbench"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path=f"omnidocbench/{OMNIDOCBENCH_REVISION}-receipt-test",
    )
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()

    def allow_test_runtime_root(_: Path) -> None:
        return

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    destination = tmp_path / dataset.external_relative_path
    destination.mkdir(parents=True)
    (destination / remote_file.path).write_bytes(content)
    (destination / "file_manifest.json").write_text(
        json.dumps(
            build_file_manifest_payload(dataset, (remote_file,)),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    acquisition_payload = build_acquisition_manifest_payload(
        dataset,
        (remote_file,),
        retrieved_at=datetime(2026, 7, 25, tzinfo=UTC),
        restricted_terms_decision_sha256=terms_sha256,
    )
    acquisition_path = destination / "acquisition_manifest.json"
    acquisition_path.write_text(
        json.dumps(acquisition_payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    receipt_path = _write_omnidocbench_acquisition_receipt(
        tmp_path / "omnidocbench_acquisition_receipt.json",
        dataset=dataset,
        files=(remote_file,),
        destination=destination,
        terms_sha256=terms_sha256,
    )
    monkeypatch.setattr(data01, "OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)

    acquisition_payload["retrieved_at"] = "2037-01-01T00:00:00Z"
    acquisition_path.write_text(
        json.dumps(acquisition_payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(Data01ValidationError, match="acquisition receipt drifted"):
        verify_acquired_dataset_v1(
            dataset,
            runtime_root=tmp_path,
            restricted_terms_decision_sha256=terms_sha256,
        )


@pytest.mark.parametrize(
    ("field", "drifted_value", "error"),
    [
        ("commercial_use_allowed", 0, "must be a boolean"),
        ("redistribution_allowed", 0, "must be a boolean"),
        ("public_artifact_allowed", 0, "must be a boolean"),
        ("quality_authority_claimed", 0, "must be a boolean"),
        ("file_count", 1652.0, "must be an integer"),
        ("size_bytes", 1488530162.0, "must be an integer"),
    ],
)
def test_omnidocbench_receipt_rejects_equal_but_wrong_json_types(
    tmp_path: Path,
    field: str,
    drifted_value: object,
    error: str,
) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH.read_text(encoding="utf-8")),
    )
    payload[field] = drifted_value
    path = tmp_path / "receipt.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(Data01ValidationError, match=error):
        receipt_loader = cast(
            "Callable[[Path], tuple[dict[str, object], bytes]]",
            getattr(data01, "_load_omnidocbench_acquisition_receipt_v1"),
        )
        receipt_loader(path)


def test_omnidocbench_receipt_requires_canonical_json_bytes(tmp_path: Path) -> None:
    payload = json.loads(OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH.read_text(encoding="utf-8"))
    path = tmp_path / "receipt.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )

    with pytest.raises(Data01ValidationError, match="canonical JSON bytes"):
        receipt_loader = cast(
            "Callable[[Path], tuple[dict[str, object], bytes]]",
            getattr(data01, "_load_omnidocbench_acquisition_receipt_v1"),
        )
        receipt_loader(path)


def test_omnidocbench_verifier_detects_control_manifest_change_during_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"truth"
    remote_file = _remote_file("OmniDocBench.json", content)
    dataset = replace(
        load_data01_registry().by_id("omnidocbench"),
        expected_file_count=1,
        expected_size_bytes=remote_file.size,
        file_manifest_sha256=remote_manifest_sha256((remote_file,)),
        external_relative_path=f"omnidocbench/{OMNIDOCBENCH_REVISION}-snapshot-test",
    )
    terms_sha256 = omnidocbench_terms_decision_sha256_v1()

    def allow_test_runtime_root(_: Path) -> None:
        return

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    destination = tmp_path / dataset.external_relative_path
    destination.mkdir(parents=True)
    (destination / remote_file.path).write_bytes(content)
    (destination / "file_manifest.json").write_text(
        json.dumps(
            build_file_manifest_payload(dataset, (remote_file,)),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    acquisition_path = destination / "acquisition_manifest.json"
    acquisition_path.write_text(
        json.dumps(
            build_acquisition_manifest_payload(
                dataset,
                (remote_file,),
                retrieved_at=datetime(2026, 7, 25, tzinfo=UTC),
                restricted_terms_decision_sha256=terms_sha256,
            ),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    receipt_path = _write_omnidocbench_acquisition_receipt(
        tmp_path / "omnidocbench_acquisition_receipt.json",
        dataset=dataset,
        files=(remote_file,),
        destination=destination,
        terms_sha256=terms_sha256,
    )
    monkeypatch.setattr(data01, "OMNIDOCBENCH_ACQUISITION_RECEIPT_PATH", receipt_path)
    original_validate = data01.validate_acquired_files

    def validate_then_mutate(
        root: Path,
        files: tuple[RemoteFile, ...],
        *,
        allowed_control_files: frozenset[str] = frozenset(),
    ) -> None:
        original_validate(
            root,
            files,
            allowed_control_files=allowed_control_files,
        )
        acquisition_path.write_bytes(acquisition_path.read_bytes() + b" ")

    monkeypatch.setattr(data01, "validate_acquired_files", validate_then_mutate)
    with pytest.raises(Data01ValidationError, match="control manifest changed"):
        verify_acquired_dataset_v1(
            dataset,
            runtime_root=tmp_path,
            restricted_terms_decision_sha256=terms_sha256,
        )


def test_hash_file_rejects_declared_size_drift_before_hashing(tmp_path: Path) -> None:
    path = tmp_path / "oversized.bin"
    path.write_bytes(b"too-large")

    with pytest.raises(Data01ValidationError, match="acquired file size drift"):
        data01.hash_file(path, expected_size=1)


def test_doclaynet_missing_or_drifted_checksum_remains_blocked_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden_network(*_: object, **__: object) -> None:
        raise AssertionError("blocked DocLayNet acquisition reached the network")

    monkeypatch.setattr(acquisition.urllib.request, "urlopen", forbidden_network)
    doclaynet = load_data01_registry().by_id("doclaynet")
    checksum_missing = replace(
        doclaynet,
        acquisition_status="blocked_missing_upstream_checksum",
        preflight_blockers=("checksum missing",),
        manifest_source=replace(
            doclaynet.manifest_source,
            archive_sha256=None,
        ),
    )
    falsely_checksum_ready = replace(
        doclaynet,
        manifest_source=replace(
            doclaynet.manifest_source,
            archive_sha256="0" * 64,
        ),
    )
    with pytest.raises(Data01ValidationError, match="no pinned archive SHA256"):
        acquire_dataset(checksum_missing, runtime_root=tmp_path)
    with pytest.raises(Data01ValidationError, match="file manifest drift"):
        acquire_dataset(falsely_checksum_ready, runtime_root=tmp_path)


def test_acquire_dataset_rejects_restricted_terms_before_doclaynet_dispatch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_calls = 0

    def forbidden_dispatch(*_: object, **__: object) -> None:
        nonlocal dispatch_calls
        dispatch_calls += 1
        raise AssertionError("invalid restricted terms reached DocLayNet dispatch")

    monkeypatch.setattr(
        acquisition,
        "acquire_doclaynet_selected_dataset_v1",
        forbidden_dispatch,
    )

    with pytest.raises(Data01ValidationError, match="valid only for omnidocbench"):
        acquire_dataset(
            load_data01_registry().by_id("doclaynet"),
            runtime_root=tmp_path,
            restricted_terms_decision_sha256="0" * 64,
        )

    assert dispatch_calls == 0


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_url", "https://example.test/not-doclaynet"),
        ("revision_or_release", "2.0.0"),
        ("expected_size_bytes", 1),
        ("external_relative_path", "doclaynet/other"),
    ],
)
def test_registry_rejects_doclaynet_source_binding_drift(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    payload = json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_bytes())
    datasets = cast("list[dict[str, object]]", payload["datasets"])
    doclaynet = next(item for item in datasets if item["dataset_id"] == "doclaynet")
    doclaynet[field] = value
    path = tmp_path / "registry.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="source binding drifted"):
        load_data01_registry(path)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("archive_url", "https://example.test/DocLayNet_core.zip"),
        ("archive_name", "other.zip"),
        ("source_etag", "00000000000000000000000000000000-448"),
    ],
)
def test_registry_rejects_doclaynet_archive_binding_drift(
    tmp_path: Path,
    field: str,
    value: str,
) -> None:
    payload = json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_bytes())
    datasets = cast("list[dict[str, object]]", payload["datasets"])
    doclaynet = next(item for item in datasets if item["dataset_id"] == "doclaynet")
    source = cast("dict[str, object]", doclaynet["manifest_source"])
    source[field] = value
    path = tmp_path / "registry.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="source binding drifted"):
        load_data01_registry(path)


def test_registry_rejects_doclaynet_archive_limit_drift(tmp_path: Path) -> None:
    payload = json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_bytes())
    datasets = cast("list[dict[str, object]]", payload["datasets"])
    doclaynet = next(item for item in datasets if item["dataset_id"] == "doclaynet")
    source = cast("dict[str, object]", doclaynet["manifest_source"])
    limits = cast("dict[str, object]", source["archive_limits"])
    limits["max_compression_ratio"] = 100
    path = tmp_path / "registry.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="source binding drifted"):
        load_data01_registry(path)


def test_runtime_registry_writer_round_trip_and_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def allow_test_runtime_root(_: Path) -> None:
        return

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)

    target = write_runtime_registry_snapshot(
        DATA01_DEFAULT_REGISTRY_PATH,
        runtime_root=tmp_path,
    )

    assert load_data01_registry(target) == load_data01_registry()
    assert (
        write_runtime_registry_snapshot(
            DATA01_DEFAULT_REGISTRY_PATH,
            runtime_root=tmp_path,
        )
        == target
    )
    target.write_text("{}", encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="already exists with drift"):
        write_runtime_registry_snapshot(
            DATA01_DEFAULT_REGISTRY_PATH,
            runtime_root=tmp_path,
        )


def test_runtime_registry_rotation_requires_old_sha_and_preserves_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def allow_test_runtime_root(_: Path) -> None:
        return

    monkeypatch.setattr(data01, "_validate_external_runtime_root", allow_test_runtime_root)
    source_bytes = DATA01_DEFAULT_REGISTRY_PATH.read_bytes()
    old_payload = json.loads(source_bytes)
    old_payload["metadata_observed_at"] = "2026-07-23T00:00:00Z"
    old_bytes = (
        json.dumps(old_payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    old_sha256 = hashlib.sha256(old_bytes).hexdigest()
    target_dir = tmp_path / "registry"
    target_dir.mkdir()
    target = target_dir / "kernel_p_phase6_data01.json"
    target.write_bytes(old_bytes)

    with pytest.raises(Data01ValidationError, match="SHA256 drifted"):
        rotate_runtime_registry_snapshot(
            DATA01_DEFAULT_REGISTRY_PATH,
            runtime_root=tmp_path,
            expected_existing_sha256="0" * 64,
        )

    rotated = rotate_runtime_registry_snapshot(
        DATA01_DEFAULT_REGISTRY_PATH,
        runtime_root=tmp_path,
        expected_existing_sha256=old_sha256,
    )

    assert rotated.read_bytes() == source_bytes
    history = target_dir / "history" / f"kernel_p_phase6_data01.{old_sha256}.json"
    assert history.read_bytes() == old_bytes
    assert load_data01_registry(rotated) == load_data01_registry()

    with pytest.raises(Data01ValidationError, match="SHA256 drifted"):
        rotate_runtime_registry_snapshot(
            DATA01_DEFAULT_REGISTRY_PATH,
            runtime_root=tmp_path,
            expected_existing_sha256=old_sha256,
        )
    current_sha256 = hashlib.sha256(source_bytes).hexdigest()
    assert (
        rotate_runtime_registry_snapshot(
            DATA01_DEFAULT_REGISTRY_PATH,
            runtime_root=tmp_path,
            expected_existing_sha256=current_sha256,
        )
        == target
    )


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
    datasets[0]["revision_or_release"] = "develop"
    floating = tmp_path / "floating.json"
    floating.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="floating revision"):
        load_data01_registry(floating)

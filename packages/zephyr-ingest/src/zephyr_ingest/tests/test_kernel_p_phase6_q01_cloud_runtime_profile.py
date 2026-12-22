from __future__ import annotations

import ast
import copy
import json
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_runtime_profile import (
    P6_Q01_CLOUD_PROFILE_GATE_ID,
    P6_Q01_CLOUD_PROFILE_PATH,
    P6_Q01_CLOUD_REPOSITORY_ROOT,
    P6Q01CloudRuntimeProfileValidationError,
    build_p6_q01_cloud_runtime_readiness_v1,
    load_p6_q01_cloud_runtime_profile_v1,
    load_p6_q01_cloud_runtime_readiness_v1,
    validate_p6_q01_cloud_runtime_readiness_v1,
    write_p6_q01_cloud_runtime_readiness_v1,
)

_REVISION = "1" * 40
_IMAGE_SHA = "2" * 64


@pytest.fixture
def external_root() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="zephyr-q01-cloud-") as value:
        yield Path(value)


def _environment(tmp_path: Path) -> dict[str, str]:
    environment: dict[str, str] = {}
    names = (
        "ZEPHYR_CLOUD_REPOSITORY_ROOT",
        "ZEPHYR_CLOUD_CORPUS_ROOT",
        "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
        "ZEPHYR_CLOUD_WORK_ROOT",
        "ZEPHYR_CLOUD_MODEL_ROOT",
        "ZEPHYR_CLOUD_TEMP_ROOT",
        "ZEPHYR_CLOUD_OUTPUT_ROOT",
    )
    for index, name in enumerate(names):
        if name == "ZEPHYR_CLOUD_REPOSITORY_ROOT":
            environment[name] = str(P6_Q01_CLOUD_REPOSITORY_ROOT)
            continue
        root = tmp_path / f"root-{index}"
        root.mkdir(parents=True)
        environment[name] = str(root)
    return environment


def _build(tmp_path: Path) -> dict[str, object]:
    return build_p6_q01_cloud_runtime_readiness_v1(
        repository_revision=_REVISION,
        branch="master",
        repository_clean=True,
        platform_id="kaggle_notebook_linux_amd64",
        runtime_image_sha256=_IMAGE_SHA,
        environment=_environment(tmp_path),
    )


def _reseal(report: dict[str, object]) -> None:
    unsigned = dict(report)
    del unsigned["readiness_sha256"]
    encoded = (
        json.dumps(
            unsigned,
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode()
    import hashlib

    report["readiness_sha256"] = hashlib.sha256(encoded).hexdigest()


def test_closed_profile_binds_current_execution_sources() -> None:
    profile = load_p6_q01_cloud_runtime_profile_v1()

    assert profile.payload["gate_id"] == P6_Q01_CLOUD_PROFILE_GATE_ID
    assert profile.payload["execution_policy"] == {
        "current_adapter_platform": "windows_amd64",
        "entrypoint": "tools/kernel_p_phase6_q01_provider_baseline.py",
        "operation": "provider_metrics_only",
        "status": "blocked_pending_linux_adapter_runtime_identity",
        "target_platform": "linux_amd64",
    }
    assert profile.payload["asset_policy"] == {
        "asset_identity_status": "not_verified_pending_linux_runtime_gate",
        "automatic_download": False,
        "corpus_dataset_id": "cord-v2",
        "corpus_repository_id": "naver-clova-ix/cord-v2",
        "corpus_revision": "7f0115a4b758a71d6473b8d085751692da2fef98",
        "mount_policy": "directory_preflight_only_assets_unverified_v1",
        "provider_model_policy": "prevalidated_ppocrv5_model_tree_v1",
    }
    assert len(profile.profile_sha256) == 64


def test_cloud_readiness_is_path_free_and_truthfully_blocked(external_root: Path) -> None:
    report = _build(external_root)
    serialized = json.dumps(report, sort_keys=True)

    assert report["execution_status"] == "blocked_pending_linux_adapter_runtime_identity"
    assert report["execution_ready"] is False
    assert report["asset_identity_status"] == "not_verified_pending_linux_runtime_gate"
    assert report["portability_boundary"] == {
        "current_adapter_platform": "windows_amd64",
        "required_next_evidence": "linux_adapter_and_provider_runtime_identity",
        "target_platform": "linux_amd64",
    }
    nonclaims = report["nonclaims"]
    assert type(nonclaims) is list
    assert "cloud_provider_execution_complete_not_claimed" in nonclaims
    assert "external_asset_identity_verified_not_claimed" in nonclaims
    mounts = report["mounts"]
    assert type(mounts) is list
    assert {
        "directory_present": True,
        "environment_variable": "ZEPHYR_CLOUD_CORPUS_ROOT",
        "identity_status": "not_verified",
    } in mounts
    assert str(external_root) not in serialized
    assert "provider_observed_baseline.json" in serialized


def test_huggingface_platform_uses_same_closed_boundary(external_root: Path) -> None:
    report = build_p6_q01_cloud_runtime_readiness_v1(
        repository_revision=_REVISION,
        branch="master",
        repository_clean=True,
        platform_id="huggingface_space_linux_amd64",
        runtime_image_sha256=_IMAGE_SHA,
        environment=_environment(external_root),
    )

    assert report["platform_id"] == "huggingface_space_linux_amd64"
    assert report["network_during_benchmark"] == "disabled"


@pytest.mark.parametrize(
    ("field", "value", "match"),
    [
        ("branch", "feature/cloud", "branch master"),
        ("platform_id", "generic_linux", "platform is not allowed"),
        ("repository_revision", "short", "full git SHA"),
        ("runtime_image_sha256", "bad", "lowercase SHA-256"),
    ],
)
def test_invalid_execution_identity_is_rejected(
    external_root: Path,
    field: str,
    value: str,
    match: str,
) -> None:
    repository_revision = value if field == "repository_revision" else _REVISION
    branch = value if field == "branch" else "master"
    platform_id = value if field == "platform_id" else "kaggle_notebook_linux_amd64"
    runtime_image_sha256 = value if field == "runtime_image_sha256" else _IMAGE_SHA

    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match=match):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=repository_revision,
            branch=branch,
            repository_clean=True,
            platform_id=platform_id,
            runtime_image_sha256=runtime_image_sha256,
            environment=_environment(external_root),
        )


def test_missing_or_aliased_mount_is_rejected(external_root: Path) -> None:
    environment = _environment(external_root)
    del environment["ZEPHYR_CLOUD_MODEL_ROOT"]
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="missing required"):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )

    environment = _environment(external_root / "alias")
    environment["ZEPHYR_CLOUD_MODEL_ROOT"] = environment["ZEPHYR_CLOUD_CORPUS_ROOT"]
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="must be distinct"):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )


def test_dirty_checkout_or_external_root_inside_checkout_is_rejected(
    external_root: Path,
) -> None:
    environment = _environment(external_root)
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="clean checkout"):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=_REVISION,
            branch="master",
            repository_clean=False,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )

    environment["ZEPHYR_CLOUD_CORPUS_ROOT"] = str(P6_Q01_CLOUD_REPOSITORY_ROOT / "benchmarks")
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="outside the repository"):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )


def test_symlink_mount_is_rejected_when_available(external_root: Path) -> None:
    environment = _environment(external_root)
    target = external_root / "symlink-target"
    target.mkdir()
    link = external_root / "symlink-root"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink is unavailable: {exc}")
    environment["ZEPHYR_CLOUD_MODEL_ROOT"] = str(link)

    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="traverses a symlink"):
        build_p6_q01_cloud_runtime_readiness_v1(
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )


def test_tampered_readiness_is_rejected_even_when_resealed(external_root: Path) -> None:
    report = _build(external_root)
    tampered = copy.deepcopy(report)
    tampered["execution_status"] = "observed_runtime_pass"
    _reseal(tampered)

    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="policy drifted"):
        validate_p6_q01_cloud_runtime_readiness_v1(tampered)


def test_profile_source_binding_drift_is_rejected(tmp_path: Path) -> None:
    profile = json.loads(P6_Q01_CLOUD_PROFILE_PATH.read_text(encoding="utf-8"))
    profile["source_bindings"][0]["sha256"] = "0" * 64
    drifted = tmp_path / "profile.json"
    drifted.write_text(json.dumps(profile), encoding="utf-8")

    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="source binding drifted"):
        load_p6_q01_cloud_runtime_profile_v1(drifted)


def test_readiness_writer_is_immutable_and_round_trips(external_root: Path) -> None:
    environment = _environment(external_root / "environment")
    wrong_output = external_root / "cloud_runtime_readiness.json"
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="configured output root"):
        write_p6_q01_cloud_runtime_readiness_v1(
            wrong_output,
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )
    output = Path(environment["ZEPHYR_CLOUD_OUTPUT_ROOT"]) / "cloud_runtime_readiness.json"

    assert (
        write_p6_q01_cloud_runtime_readiness_v1(
            output,
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )
        == output
    )
    persisted = load_p6_q01_cloud_runtime_readiness_v1(output)
    assert validate_p6_q01_cloud_runtime_readiness_v1(persisted) == persisted
    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="already exists"):
        write_p6_q01_cloud_runtime_readiness_v1(
            output,
            repository_revision=_REVISION,
            branch="master",
            repository_clean=True,
            platform_id="kaggle_notebook_linux_amd64",
            runtime_image_sha256=_IMAGE_SHA,
            environment=environment,
        )


def test_readiness_loader_rejects_duplicate_json_keys(external_root: Path) -> None:
    readiness = external_root / "duplicate-readiness.json"
    readiness.write_text('{"schema_version":"one","schema_version":"two"}', encoding="utf-8")

    with pytest.raises(P6Q01CloudRuntimeProfileValidationError, match="duplicate JSON key"):
        load_p6_q01_cloud_runtime_readiness_v1(readiness)


def test_cloud_control_plane_has_no_downloader_or_network_client_imports() -> None:
    module_path = (
        Path(__file__).parents[1] / "testing" / ("kernel_p_phase6_q01_cloud_runtime_profile.py")
    )
    tool_path = (
        Path(__file__).parents[5] / "tools" / ("kernel_p_phase6_q01_cloud_runtime_profile.py")
    )
    forbidden = {"datasets", "huggingface_hub", "kaggle", "requests", "urllib"}
    for path in (module_path, tool_path):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = {
            alias.name.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        imported.update(
            node.module.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module is not None
        )
        assert imported.isdisjoint(forbidden)

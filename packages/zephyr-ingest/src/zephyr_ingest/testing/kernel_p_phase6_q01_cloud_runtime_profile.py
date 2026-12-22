from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, cast

P6_Q01_CLOUD_PROFILE_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-CLOUD-RUNTIME-PROFILE01"
P6_Q01_CLOUD_PROFILE_ID: Final[str] = "p6-q01-cloud-runtime-linux-amd64-v1"
P6_Q01_CLOUD_PROFILE_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_runtime_profile_v1"
P6_Q01_CLOUD_READINESS_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_runtime_readiness_v1"
P6_Q01_CLOUD_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_CLOUD_PROFILE_PATH: Final[Path] = (
    P6_Q01_CLOUD_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_q01_cloud_runtime_profile.json"
)

_BLOCKED_STATUS: Final[str] = "blocked_pending_linux_adapter_runtime_identity"
_ALLOWED_PLATFORMS: Final[tuple[str, ...]] = (
    "huggingface_space_linux_amd64",
    "kaggle_notebook_linux_amd64",
)
_REQUIRED_ENVIRONMENT: Final[tuple[str, ...]] = (
    "ZEPHYR_CLOUD_REPOSITORY_ROOT",
    "ZEPHYR_CLOUD_CORPUS_ROOT",
    "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
    "ZEPHYR_CLOUD_WORK_ROOT",
    "ZEPHYR_CLOUD_MODEL_ROOT",
    "ZEPHYR_CLOUD_TEMP_ROOT",
    "ZEPHYR_CLOUD_OUTPUT_ROOT",
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "cloud_provider_execution_complete_not_claimed",
    "cross_platform_reproduction_not_claimed",
    "external_asset_identity_verified_not_claimed",
    "ocr_provider_quality_not_claimed",
    "provider_thresholds_frozen_not_claimed",
    "release_holdout_evaluated_not_claimed",
    "phase6_complete_not_claimed",
    "production_readiness_not_claimed",
)
_EXPECTED_SOURCE_REFS: Final[tuple[str, ...]] = (
    "benchmarks/registry/kernel_p_phase6_cord_v2_adapter_runtime_profile.json",
    "benchmarks/registry/kernel_p_phase6_data01.json",
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_ocr_provider_baseline.py",
    "tools/kernel_p_phase6_q01_provider_baseline.py",
)
_MAX_PROFILE_BYTES: Final[int] = 64_000
_MAX_READINESS_BYTES: Final[int] = 128_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_GIT_SHA_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
_SAFE_BRANCH_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9._/-]{1,128}")
_ABSOLUTE_PATH_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:[A-Za-z]:[\\/]|/(?:home|kaggle|mnt|tmp|var|workspace)/)"
)


class P6Q01CloudRuntimeProfileValidationError(ValueError):
    """Raised when the cloud execution profile or readiness evidence is invalid."""


@dataclass(frozen=True, slots=True)
class P6Q01CloudRuntimeProfileV1:
    payload: dict[str, object]
    profile_sha256: str


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256(value: object, *, label: str) -> str:
    if type(value) is not str or _SHA256_RE.fullmatch(value) is None:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be lowercase SHA-256")
    return value


def _plain_object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _plain_list(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be an exact list")
    return cast("list[object]", value)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} keys drifted")


def _safe_ref(value: object, *, label: str) -> str:
    if type(value) is not str:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be a string")
    ref = value
    path = PurePosixPath(ref)
    if (
        not ref
        or "\\" in ref
        or path.is_absolute()
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be a safe relative ref")
    return ref


def _read_bounded_json(path: Path, *, maximum: int, label: str) -> tuple[dict[str, object], bytes]:
    try:
        if path.is_symlink():
            raise P6Q01CloudRuntimeProfileValidationError(f"{label} cannot be a symlink")
        resolved = path.resolve(strict=True)
        info = resolved.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > maximum:
            raise P6Q01CloudRuntimeProfileValidationError(f"{label} is not a bounded regular file")
        raw = resolved.read_bytes()
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} cannot be loaded") from exc
    return _plain_object(value, label=label), raw


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise P6Q01CloudRuntimeProfileValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _sha256_file(path: Path) -> str:
    try:
        if path.is_symlink():
            raise P6Q01CloudRuntimeProfileValidationError("bound source cannot be a symlink")
        resolved = path.resolve(strict=True)
        info = resolved.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > 4_000_000:
            raise P6Q01CloudRuntimeProfileValidationError(
                "bound source is not a bounded regular file"
            )
        return _sha256_bytes(resolved.read_bytes())
    except OSError as exc:
        raise P6Q01CloudRuntimeProfileValidationError("bound source cannot be hashed") from exc


def _validate_source_bindings(value: object, *, repository_root: Path) -> list[dict[str, object]]:
    items = _plain_list(value, label="source_bindings")
    bindings: list[dict[str, object]] = []
    for index, item in enumerate(items):
        binding = _plain_object(item, label=f"source_bindings[{index}]")
        _exact_keys(binding, frozenset({"path", "sha256"}), label=f"source_bindings[{index}]")
        ref = _safe_ref(binding["path"], label=f"source_bindings[{index}].path")
        digest = _sha256(binding["sha256"], label=f"source_bindings[{index}].sha256")
        if _sha256_file(repository_root / PurePosixPath(ref)) != digest:
            raise P6Q01CloudRuntimeProfileValidationError(f"source binding drifted: {ref}")
        bindings.append({"path": ref, "sha256": digest})
    if tuple(cast("str", item["path"]) for item in bindings) != _EXPECTED_SOURCE_REFS:
        raise P6Q01CloudRuntimeProfileValidationError("source binding set drifted")
    return bindings


def load_p6_q01_cloud_runtime_profile_v1(
    path: Path = P6_Q01_CLOUD_PROFILE_PATH,
    *,
    repository_root: Path = P6_Q01_CLOUD_REPOSITORY_ROOT,
) -> P6Q01CloudRuntimeProfileV1:
    """Load the closed cloud profile and bind it to the current execution sources."""

    payload, raw = _read_bounded_json(
        path,
        maximum=_MAX_PROFILE_BYTES,
        label="Q01 cloud runtime profile",
    )
    _exact_keys(
        payload,
        frozenset(
            {
                "asset_policy",
                "compute_policy",
                "execution_policy",
                "gate_id",
                "nonclaims",
                "output_policy",
                "path_policy",
                "profile_id",
                "repository_policy",
                "revision",
                "schema_version",
                "source_bindings",
            }
        ),
        label="Q01 cloud runtime profile",
    )
    asset = _plain_object(payload["asset_policy"], label="asset_policy")
    compute = _plain_object(payload["compute_policy"], label="compute_policy")
    execution = _plain_object(payload["execution_policy"], label="execution_policy")
    output = _plain_object(payload["output_policy"], label="output_policy")
    paths = _plain_object(payload["path_policy"], label="path_policy")
    repository = _plain_object(payload["repository_policy"], label="repository_policy")
    _exact_keys(
        asset,
        frozenset(
            {
                "automatic_download",
                "asset_identity_status",
                "corpus_dataset_id",
                "corpus_repository_id",
                "corpus_revision",
                "mount_policy",
                "provider_model_policy",
            }
        ),
        label="asset_policy",
    )
    _exact_keys(
        compute,
        frozenset(
            {
                "accelerator_policy",
                "allowed_platform_ids",
                "network_during_benchmark",
                "python_version_family",
            }
        ),
        label="compute_policy",
    )
    _exact_keys(
        execution,
        frozenset(
            {
                "current_adapter_platform",
                "entrypoint",
                "operation",
                "status",
                "target_platform",
            }
        ),
        label="execution_policy",
    )
    _exact_keys(
        output,
        frozenset(
            {
                "persist_absolute_paths",
                "provider_report",
                "readiness_report",
                "unexpected_outputs_allowed",
            }
        ),
        label="output_policy",
    )
    _exact_keys(
        repository,
        frozenset(
            {
                "branch",
                "clean_checkout_required",
                "external_roots_outside_checkout_required",
                "revision_policy",
            }
        ),
        label="repository_policy",
    )
    _exact_keys(
        paths,
        frozenset(
            {
                "required_environment_variables",
                "roots_must_be_distinct",
                "symlink_components_allowed",
            }
        ),
        label="path_policy",
    )
    if (
        payload["schema_version"] != P6_Q01_CLOUD_PROFILE_SCHEMA
        or payload["gate_id"] != P6_Q01_CLOUD_PROFILE_GATE_ID
        or payload["profile_id"] != P6_Q01_CLOUD_PROFILE_ID
        or payload["revision"] != "1"
        or asset
        != {
            "asset_identity_status": "not_verified_pending_linux_runtime_gate",
            "automatic_download": False,
            "corpus_dataset_id": "cord-v2",
            "corpus_repository_id": "naver-clova-ix/cord-v2",
            "corpus_revision": "7f0115a4b758a71d6473b8d085751692da2fef98",
            "mount_policy": "directory_preflight_only_assets_unverified_v1",
            "provider_model_policy": "prevalidated_ppocrv5_model_tree_v1",
        }
        or compute
        != {
            "accelerator_policy": "cpu_or_gpu_explicit_runtime_image",
            "allowed_platform_ids": list(_ALLOWED_PLATFORMS),
            "network_during_benchmark": "disabled",
            "python_version_family": "3.12",
        }
        or execution
        != {
            "current_adapter_platform": "windows_amd64",
            "entrypoint": "tools/kernel_p_phase6_q01_provider_baseline.py",
            "operation": "provider_metrics_only",
            "status": _BLOCKED_STATUS,
            "target_platform": "linux_amd64",
        }
        or output
        != {
            "persist_absolute_paths": False,
            "provider_report": "provider_observed_baseline.json",
            "readiness_report": "cloud_runtime_readiness.json",
            "unexpected_outputs_allowed": False,
        }
        or repository
        != {
            "branch": "master",
            "clean_checkout_required": True,
            "external_roots_outside_checkout_required": True,
            "revision_policy": "full_git_commit_sha_v1",
        }
        or paths
        != {
            "required_environment_variables": list(_REQUIRED_ENVIRONMENT),
            "roots_must_be_distinct": True,
            "symlink_components_allowed": False,
        }
        or payload["nonclaims"] != list(_EXPECTED_NONCLAIMS)
    ):
        raise P6Q01CloudRuntimeProfileValidationError("Q01 cloud runtime profile policy drifted")
    _validate_source_bindings(payload["source_bindings"], repository_root=repository_root)
    return P6Q01CloudRuntimeProfileV1(payload=payload, profile_sha256=_sha256_bytes(raw))


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


def _regular_directory(path: Path, *, label: str) -> Path:
    try:
        if _path_has_link_component(path):
            raise P6Q01CloudRuntimeProfileValidationError(f"{label} traverses a symlink")
        resolved = path.resolve(strict=True)
        if not resolved.is_dir():
            raise P6Q01CloudRuntimeProfileValidationError(f"{label} must be a directory")
    except OSError as exc:
        raise P6Q01CloudRuntimeProfileValidationError(f"{label} is unavailable") from exc
    return resolved


def _validated_environment_roots(
    environment: Mapping[str, str],
) -> tuple[list[dict[str, object]], Path]:
    roots: list[Path] = []
    mounts: list[dict[str, object]] = []
    for name in _REQUIRED_ENVIRONMENT:
        raw = environment.get(name)
        if not raw:
            raise P6Q01CloudRuntimeProfileValidationError(f"missing required environment: {name}")
        root = _regular_directory(Path(raw), label=name)
        roots.append(root)
        if name == "ZEPHYR_CLOUD_REPOSITORY_ROOT":
            identity_status = "source_bindings_verified"
        elif name in {
            "ZEPHYR_CLOUD_CORPUS_ROOT",
            "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
            "ZEPHYR_CLOUD_MODEL_ROOT",
        }:
            identity_status = "not_verified"
        else:
            identity_status = "not_applicable_mutable_root"
        mounts.append(
            {
                "directory_present": True,
                "environment_variable": name,
                "identity_status": identity_status,
            }
        )
    normalized = [os.path.normcase(str(path)) for path in roots]
    if len(set(normalized)) != len(normalized):
        raise P6Q01CloudRuntimeProfileValidationError("cloud runtime roots must be distinct")
    repository_root = roots[0]
    for root in roots[1:]:
        if root.is_relative_to(repository_root):
            raise P6Q01CloudRuntimeProfileValidationError(
                "external cloud runtime roots must remain outside the repository checkout"
            )
    return mounts, repository_root


def build_p6_q01_cloud_runtime_readiness_v1(
    *,
    repository_revision: str,
    branch: str,
    repository_clean: bool,
    platform_id: str,
    runtime_image_sha256: str,
    environment: Mapping[str, str],
    profile_path: Path = P6_Q01_CLOUD_PROFILE_PATH,
) -> dict[str, object]:
    """Build path-free evidence for the current blocked Linux cloud migration boundary."""

    if _GIT_SHA_RE.fullmatch(repository_revision) is None:
        raise P6Q01CloudRuntimeProfileValidationError("repository_revision must be a full git SHA")
    if _SAFE_BRANCH_RE.fullmatch(branch) is None or branch != "master":
        raise P6Q01CloudRuntimeProfileValidationError("cloud execution requires branch master")
    if repository_clean is not True:
        raise P6Q01CloudRuntimeProfileValidationError("cloud execution requires a clean checkout")
    if platform_id not in _ALLOWED_PLATFORMS:
        raise P6Q01CloudRuntimeProfileValidationError("cloud platform is not allowed")
    image_sha256 = _sha256(runtime_image_sha256, label="runtime_image_sha256")
    mounts, repository_root = _validated_environment_roots(environment)
    profile = load_p6_q01_cloud_runtime_profile_v1(
        profile_path,
        repository_root=repository_root,
    )
    report: dict[str, object] = {
        "asset_identity_status": "not_verified_pending_linux_runtime_gate",
        "branch": branch,
        "execution_entrypoint": "tools/kernel_p_phase6_q01_provider_baseline.py",
        "execution_ready": False,
        "execution_status": _BLOCKED_STATUS,
        "gate_id": P6_Q01_CLOUD_PROFILE_GATE_ID,
        "mounts": mounts,
        "network_during_benchmark": "disabled",
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "output_contract": {
            "provider_report": "provider_observed_baseline.json",
            "readiness_report": "cloud_runtime_readiness.json",
        },
        "platform_id": platform_id,
        "portability_boundary": {
            "current_adapter_platform": "windows_amd64",
            "required_next_evidence": "linux_adapter_and_provider_runtime_identity",
            "target_platform": "linux_amd64",
        },
        "profile_id": P6_Q01_CLOUD_PROFILE_ID,
        "profile_sha256": profile.profile_sha256,
        "repository_clean": True,
        "repository_revision": repository_revision,
        "runtime_image_sha256": image_sha256,
        "schema_version": P6_Q01_CLOUD_READINESS_SCHEMA,
        "source_bindings": profile.payload["source_bindings"],
    }
    report["readiness_sha256"] = _sha256_bytes(_canonical_json_bytes(report))
    return validate_p6_q01_cloud_runtime_readiness_v1(report, profile_path=profile_path)


def validate_p6_q01_cloud_runtime_readiness_v1(
    payload: Mapping[str, object],
    *,
    profile_path: Path = P6_Q01_CLOUD_PROFILE_PATH,
) -> dict[str, object]:
    """Validate a path-free readiness artifact against the current closed profile."""

    report = dict(payload)
    _exact_keys(
        report,
        frozenset(
            {
                "branch",
                "asset_identity_status",
                "execution_entrypoint",
                "execution_ready",
                "execution_status",
                "gate_id",
                "mounts",
                "network_during_benchmark",
                "nonclaims",
                "output_contract",
                "platform_id",
                "portability_boundary",
                "profile_id",
                "profile_sha256",
                "readiness_sha256",
                "repository_clean",
                "repository_revision",
                "runtime_image_sha256",
                "schema_version",
                "source_bindings",
            }
        ),
        label="Q01 cloud readiness",
    )
    profile = load_p6_q01_cloud_runtime_profile_v1(profile_path)
    if (
        report["schema_version"] != P6_Q01_CLOUD_READINESS_SCHEMA
        or report["gate_id"] != P6_Q01_CLOUD_PROFILE_GATE_ID
        or report["profile_id"] != P6_Q01_CLOUD_PROFILE_ID
        or report["profile_sha256"] != profile.profile_sha256
        or report["branch"] != "master"
        or report["asset_identity_status"] != "not_verified_pending_linux_runtime_gate"
        or report["execution_ready"] is not False
        or report["repository_clean"] is not True
        or report["platform_id"] not in _ALLOWED_PLATFORMS
        or report["execution_entrypoint"] != "tools/kernel_p_phase6_q01_provider_baseline.py"
        or report["execution_status"] != _BLOCKED_STATUS
        or report["network_during_benchmark"] != "disabled"
        or report["nonclaims"] != list(_EXPECTED_NONCLAIMS)
        or report["source_bindings"] != profile.payload["source_bindings"]
        or report["output_contract"]
        != {
            "provider_report": "provider_observed_baseline.json",
            "readiness_report": "cloud_runtime_readiness.json",
        }
        or report["portability_boundary"]
        != {
            "current_adapter_platform": "windows_amd64",
            "required_next_evidence": "linux_adapter_and_provider_runtime_identity",
            "target_platform": "linux_amd64",
        }
    ):
        raise P6Q01CloudRuntimeProfileValidationError("Q01 cloud readiness policy drifted")
    revision = report["repository_revision"]
    if type(revision) is not str or _GIT_SHA_RE.fullmatch(revision) is None:
        raise P6Q01CloudRuntimeProfileValidationError("repository revision drifted")
    _sha256(report["runtime_image_sha256"], label="runtime_image_sha256")
    mounts = _plain_list(report["mounts"], label="mounts")
    expected_mounts: list[dict[str, object]] = []
    for name in _REQUIRED_ENVIRONMENT:
        if name == "ZEPHYR_CLOUD_REPOSITORY_ROOT":
            identity_status = "source_bindings_verified"
        elif name in {
            "ZEPHYR_CLOUD_CORPUS_ROOT",
            "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
            "ZEPHYR_CLOUD_MODEL_ROOT",
        }:
            identity_status = "not_verified"
        else:
            identity_status = "not_applicable_mutable_root"
        expected_mounts.append(
            {
                "directory_present": True,
                "environment_variable": name,
                "identity_status": identity_status,
            }
        )
    if mounts != expected_mounts:
        raise P6Q01CloudRuntimeProfileValidationError("cloud mount evidence drifted")
    serialized = _canonical_json_bytes(report)
    if len(serialized) > _MAX_READINESS_BYTES or _ABSOLUTE_PATH_RE.search(serialized.decode()):
        raise P6Q01CloudRuntimeProfileValidationError(
            "cloud readiness leaks a path or is oversized"
        )
    seal = _sha256(report["readiness_sha256"], label="readiness_sha256")
    unsigned = dict(report)
    del unsigned["readiness_sha256"]
    if seal != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise P6Q01CloudRuntimeProfileValidationError("cloud readiness seal drifted")
    return report


def load_p6_q01_cloud_runtime_readiness_v1(
    readiness_path: Path,
    *,
    profile_path: Path = P6_Q01_CLOUD_PROFILE_PATH,
) -> dict[str, object]:
    """Load one bounded regular cloud readiness file before complete validation."""

    payload, _ = _read_bounded_json(
        readiness_path,
        maximum=_MAX_READINESS_BYTES,
        label="Q01 cloud readiness",
    )
    return validate_p6_q01_cloud_runtime_readiness_v1(payload, profile_path=profile_path)


def write_p6_q01_cloud_runtime_readiness_v1(
    output_path: Path,
    *,
    repository_revision: str,
    branch: str,
    repository_clean: bool,
    platform_id: str,
    runtime_image_sha256: str,
    environment: Mapping[str, str],
    profile_path: Path = P6_Q01_CLOUD_PROFILE_PATH,
) -> Path:
    """Write one immutable cloud readiness artifact without persisting mount paths."""

    if output_path.exists() or output_path.is_symlink():
        raise P6Q01CloudRuntimeProfileValidationError("cloud readiness output already exists")
    parent = _regular_directory(output_path.parent, label="cloud readiness output parent")
    output_root_raw = environment.get("ZEPHYR_CLOUD_OUTPUT_ROOT")
    if not output_root_raw:
        raise P6Q01CloudRuntimeProfileValidationError("cloud output root is required")
    output_root = _regular_directory(Path(output_root_raw), label="ZEPHYR_CLOUD_OUTPUT_ROOT")
    if parent != output_root or output_path.name != "cloud_runtime_readiness.json":
        raise P6Q01CloudRuntimeProfileValidationError(
            "cloud readiness output must use the configured output root and fixed filename"
        )
    report = build_p6_q01_cloud_runtime_readiness_v1(
        repository_revision=repository_revision,
        branch=branch,
        repository_clean=repository_clean,
        platform_id=platform_id,
        runtime_image_sha256=runtime_image_sha256,
        environment=environment,
        profile_path=profile_path,
    )
    temporary = parent / f"{output_path.name}.tmp"
    if temporary.exists() or temporary.is_symlink():
        raise P6Q01CloudRuntimeProfileValidationError("cloud readiness staging output exists")
    try:
        temporary.write_bytes(json.dumps(report, indent=2, sort_keys=True).encode() + b"\n")
        temporary.replace(output_path)
    except OSError as exc:
        temporary.unlink(missing_ok=True)
        raise P6Q01CloudRuntimeProfileValidationError("cloud readiness cannot be written") from exc
    return output_path


__all__ = [
    "P6_Q01_CLOUD_PROFILE_GATE_ID",
    "P6_Q01_CLOUD_PROFILE_ID",
    "P6_Q01_CLOUD_PROFILE_PATH",
    "P6_Q01_CLOUD_PROFILE_SCHEMA",
    "P6_Q01_CLOUD_READINESS_SCHEMA",
    "P6Q01CloudRuntimeProfileV1",
    "P6Q01CloudRuntimeProfileValidationError",
    "build_p6_q01_cloud_runtime_readiness_v1",
    "load_p6_q01_cloud_runtime_readiness_v1",
    "load_p6_q01_cloud_runtime_profile_v1",
    "validate_p6_q01_cloud_runtime_readiness_v1",
    "write_p6_q01_cloud_runtime_readiness_v1",
]

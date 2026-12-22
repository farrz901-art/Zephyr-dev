from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, cast

from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
    PADDLEOCR_V5_PROFILE,
    PADDLEOCR_V5_REQUIRED_VERSION,
    PaddleOcrV5ModelAssetsMissingError,
    PaddleOcrV5ModelAssetsValidationError,
    validate_paddleocr_v5_model_assets_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    Data01ValidationError,
    load_data01_registry,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_provider_baseline import (
    P6Q01ProviderBaselineExecutionError,
    P6Q01ProviderBaselineValidationError,
    build_p6_q01_provider_baseline_from_materialized_cases_v1,
    validate_p6_q01_provider_baseline_report_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    OcrSliceAuthorityValidationError,
    load_ocr_slice_case_membership_selection_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_cord_acquisition import (
    P6Q01CloudCordAcquisitionError,
    verify_p6_q01_cloud_cord_v2,
)
from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_runtime_profile import (
    build_p6_q01_cloud_runtime_readiness_v1,
    validate_p6_q01_cloud_runtime_readiness_v1,
)

P6_Q01_CLOUD_LINUX_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-CLOUD-LINUX-RUNTIME01"
P6_Q01_CLOUD_LINUX_PROFILE_ID: Final[str] = "p6-q01-cloud-linux-cord-ppocrv5-v1"
P6_Q01_CLOUD_LINUX_POLICY_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_linux_runtime_policy_v1"
P6_Q01_CLOUD_LINUX_RUNTIME_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_cloud_linux_runtime_identity_v1"
)
P6_Q01_CLOUD_LINUX_ASSET_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_linux_asset_identity_v1"
P6_Q01_CLOUD_LINUX_RECEIPT_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_cloud_linux_execution_receipt_v1"
)
P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_CLOUD_LINUX_POLICY_PATH: Final[Path] = (
    P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_q01_cloud_linux_runtime_policy.json"
)
P6_Q01_CLOUD_LINUX_WORKER_PATH: Final[Path] = (
    P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_q01_cloud_linux_cord_worker.py"
)

_DATASET_ID: Final[str] = "cord-v2"
_DATASET_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
_EXPECTED_PLATFORM_IDS: Final[frozenset[str]] = frozenset(
    {"huggingface_space_linux_amd64", "kaggle_notebook_linux_amd64"}
)
_EXPECTED_DISTRIBUTIONS: Final[dict[str, str]] = {
    "paddleocr": PADDLEOCR_V5_REQUIRED_VERSION,
    "paddlepaddle": PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
    "pyarrow": "25.0.0",
}
_MATERIALIZER_CASE_FIELDS: Final[tuple[str, ...]] = (
    "case_id",
    "evaluation_role",
    "ground_truth_sha256",
    "input_sha256",
    "slice_ids",
    "source_case_ref",
    "source_split",
)
_OUTPUT_FILES: Final[tuple[str, ...]] = (
    "cloud_asset_identity.json",
    "cloud_execution_receipt.json",
    "cloud_runtime_readiness.json",
    "linux_runtime_identity.json",
    "provider_observed_baseline.json",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "cross_platform_metric_equality_not_claimed",
    "gpu_runtime_not_claimed",
    "ocr_provider_quality_not_claimed",
    "provider_thresholds_frozen_not_claimed",
    "release_holdout_evaluated_not_claimed",
    "phase6_complete_not_claimed",
    "production_readiness_not_claimed",
)
_MAX_JSON_BYTES: Final[int] = 16 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_GIT_SHA_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}")
_ABSOLUTE_PATH_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:[A-Za-z]:[\\/]|/(?:home|kaggle|mnt|tmp|var|workspace)/)"
)


class P6Q01CloudLinuxRuntimeValidationError(ValueError):
    """Raised when Linux runtime, asset, or returned evidence identity is invalid."""


class P6Q01CloudLinuxRuntimeExecutionError(RuntimeError):
    """Raised when the isolated cloud adapter or OCR observation cannot execute."""


@dataclass(frozen=True, slots=True)
class P6Q01CloudLinuxRuntimePolicyV1:
    payload: dict[str, object]
    policy_sha256: str


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path, *, maximum: int = 4_000_000) -> str:
    try:
        if path.is_symlink():
            raise P6Q01CloudLinuxRuntimeValidationError("source binding cannot be a symlink")
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > maximum:
            raise P6Q01CloudLinuxRuntimeValidationError("source binding is outside its bounds")
        return _sha256_bytes(path.read_bytes())
    except OSError as exc:
        raise P6Q01CloudLinuxRuntimeValidationError("source binding cannot be read") from exc


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise P6Q01CloudLinuxRuntimeValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _list(value: object, *, label: str, maximum: int = 64) -> list[object]:
    if type(value) is not list:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} must be a bounded exact list")
    items = cast("list[object]", value)
    if len(items) > maximum:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} must be a bounded exact list")
    return items


def _exact(value: Mapping[str, object], keys: frozenset[str], *, label: str) -> None:
    if frozenset(value) != keys:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or "\x00" in value:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} is invalid")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} is not lowercase SHA-256")
    return text


def _safe_ref(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    parsed = PurePosixPath(text)
    if (
        "\\" in text
        or parsed.is_absolute()
        or any(part in {"", ".", ".."} for part in parsed.parts)
    ):
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} is not a safe relative ref")
    return text


def _read_json(
    path: Path, *, label: str, maximum: int = _MAX_JSON_BYTES
) -> tuple[dict[str, object], bytes]:
    try:
        if path.is_symlink():
            raise P6Q01CloudLinuxRuntimeValidationError(f"{label} cannot be a symlink")
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or not 1 <= info.st_size <= maximum:
            raise P6Q01CloudLinuxRuntimeValidationError(f"{label} is outside its bounds")
        raw = path.read_bytes()
        decoded = json.loads(raw.decode(), object_pairs_hook=_reject_duplicate_keys)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} cannot be loaded") from exc
    return _object(decoded, label=label), raw


def _seal(payload: dict[str, object], *, field: str) -> dict[str, object]:
    if field in payload:
        raise P6Q01CloudLinuxRuntimeValidationError("payload is already sealed")
    payload[field] = _sha256_bytes(_canonical_json_bytes(payload))
    return payload


def _validate_seal(payload: Mapping[str, object], *, field: str, label: str) -> None:
    seal = _sha256(payload.get(field), label=f"{label}.{field}")
    unsigned = dict(payload)
    del unsigned[field]
    if seal != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise P6Q01CloudLinuxRuntimeValidationError(f"{label} seal drifted")


def _validate_source_bindings(value: object) -> list[dict[str, object]]:
    bindings: list[dict[str, object]] = []
    refs: list[str] = []
    for index, raw in enumerate(_list(value, label="source_bindings", maximum=16)):
        item = _object(raw, label=f"source_bindings[{index}]")
        _exact(item, frozenset({"path", "sha256"}), label=f"source_bindings[{index}]")
        ref = _safe_ref(item["path"], label=f"source_bindings[{index}].path")
        digest = _sha256(item["sha256"], label=f"source_bindings[{index}].sha256")
        if _sha256_file(P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT / PurePosixPath(ref)) != digest:
            raise P6Q01CloudLinuxRuntimeValidationError(f"source binding drifted: {ref}")
        refs.append(ref)
        bindings.append({"path": ref, "sha256": digest})
    if refs != sorted(refs) or len(refs) != len(set(refs)):
        raise P6Q01CloudLinuxRuntimeValidationError("source bindings are not canonical")
    return bindings


def load_p6_q01_cloud_linux_runtime_policy_v1(
    path: Path = P6_Q01_CLOUD_LINUX_POLICY_PATH,
) -> P6Q01CloudLinuxRuntimePolicyV1:
    payload, raw = _read_json(path, label="cloud Linux runtime policy", maximum=128_000)
    _exact(
        payload,
        frozenset(
            {
                "dataset_policy",
                "gate_id",
                "nonclaims",
                "output_files",
                "platform_policy",
                "profile_id",
                "provider_policy",
                "revision",
                "runtime_policy",
                "schema_version",
                "source_bindings",
            }
        ),
        label="cloud Linux runtime policy",
    )
    if (
        payload["schema_version"] != P6_Q01_CLOUD_LINUX_POLICY_SCHEMA
        or payload["gate_id"] != P6_Q01_CLOUD_LINUX_GATE_ID
        or payload["profile_id"] != P6_Q01_CLOUD_LINUX_PROFILE_ID
        or payload["revision"] != "1"
        or payload["nonclaims"] != list(_NONCLAIMS)
        or payload["output_files"] != list(_OUTPUT_FILES)
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("cloud Linux runtime policy drifted")
    platform_policy = _object(payload["platform_policy"], label="platform_policy")
    if platform_policy != {
        "allowed_platform_ids": sorted(_EXPECTED_PLATFORM_IDS),
        "architecture": "linux_amd64",
        "benchmark_network": "disabled",
        "preparation_network": "operator_controlled",
    }:
        raise P6Q01CloudLinuxRuntimeValidationError("platform policy drifted")
    runtime_policy = _object(payload["runtime_policy"], label="runtime_policy")
    if runtime_policy != {
        "distributions": _EXPECTED_DISTRIBUTIONS,
        "implementation": "CPython",
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "python_version_family": "3.12",
        "runtime_identity": "observed_image_python_and_distribution_record_hashes_v1",
    }:
        raise P6Q01CloudLinuxRuntimeValidationError("runtime policy drifted")
    dataset = _object(payload["dataset_policy"], label="dataset_policy")
    if dataset != {
        "dataset_id": _DATASET_ID,
        "evaluation_roles": ["calibration", "candidate"],
        "repository_id": "naver-clova-ix/cord-v2",
        "revision": _DATASET_REVISION,
        "test_holdout_accessed": False,
    }:
        raise P6Q01CloudLinuxRuntimeValidationError("dataset policy drifted")
    provider = _object(payload["provider_policy"], label="provider_policy")
    if provider != {
        "allow_gpu": False,
        "allow_model_download": False,
        "allow_network": False,
        "metric_protocol": "p6_q01_provider01_cer_wer_numeric_v1",
        "minimum_repetitions": 3,
        "model_tree_policy": "approved_ppocrv5_server_tree_v1",
    }:
        raise P6Q01CloudLinuxRuntimeValidationError("provider policy drifted")
    _validate_source_bindings(payload["source_bindings"])
    return P6Q01CloudLinuxRuntimePolicyV1(payload=payload, policy_sha256=_sha256_bytes(raw))


def _distribution_identity(name: str, expected_version: str) -> dict[str, object]:
    try:
        distribution = importlib.metadata.distribution(name)
    except importlib.metadata.PackageNotFoundError as exc:
        raise P6Q01CloudLinuxRuntimeValidationError(
            f"required distribution is missing: {name}"
        ) from exc
    if distribution.version != expected_version:
        raise P6Q01CloudLinuxRuntimeValidationError(f"distribution version drifted: {name}")
    files = tuple(distribution.files or ())
    record_refs = tuple(ref for ref in files if str(ref).endswith(".dist-info/RECORD"))
    if len(record_refs) != 1:
        raise P6Q01CloudLinuxRuntimeValidationError(f"distribution RECORD is unavailable: {name}")
    record = Path(str(distribution.locate_file(record_refs[0]))).resolve(strict=True)
    return {
        "file_count": len(files),
        "name": name,
        "record_sha256": _sha256_file(record, maximum=16_000_000),
        "version": distribution.version,
    }


def build_p6_q01_cloud_linux_runtime_identity_v1(
    *,
    platform_id: str,
    repository_revision: str,
    runtime_image_sha256: str,
    adapter_runtime_root: Path,
) -> dict[str, object]:
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()
    if platform_id not in _EXPECTED_PLATFORM_IDS:
        raise P6Q01CloudLinuxRuntimeValidationError("cloud Linux platform is unsupported")
    if _GIT_SHA_RE.fullmatch(repository_revision) is None:
        raise P6Q01CloudLinuxRuntimeValidationError("repository revision must be a full git SHA")
    image_sha = _sha256(runtime_image_sha256, label="runtime_image_sha256")
    runtime_root = adapter_runtime_root.resolve(strict=True)
    executable = Path(sys.executable).resolve(strict=True)
    if (
        sys.platform != "linux"
        or platform.python_implementation() != "CPython"
        or platform.machine().lower() not in {"amd64", "x86_64"}
        or sys.version_info[:2] != (3, 12)
        or not executable.is_relative_to(runtime_root)
    ):
        raise P6Q01CloudLinuxRuntimeValidationError(
            "process is not the closed Linux adapter runtime"
        )
    distributions = [
        _distribution_identity(name, version)
        for name, version in sorted(_EXPECTED_DISTRIBUTIONS.items())
    ]
    payload: dict[str, object] = {
        "benchmark_network": "disabled",
        "distributions": distributions,
        "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
        "implementation": "CPython",
        "machine": "linux_amd64",
        "platform_id": platform_id,
        "policy_sha256": policy.policy_sha256,
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "python_executable_sha256": _sha256_file(executable, maximum=256_000_000),
        "python_version": platform.python_version(),
        "repository_revision": repository_revision,
        "runtime_image_identity_source": "operator_supplied_platform_evidence",
        "runtime_image_sha256": image_sha,
        "schema_version": P6_Q01_CLOUD_LINUX_RUNTIME_SCHEMA,
    }
    return _seal(payload, field="runtime_identity_sha256")


def validate_p6_q01_cloud_linux_runtime_identity_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    identity = dict(payload)
    _exact(
        identity,
        frozenset(
            {
                "benchmark_network",
                "distributions",
                "gate_id",
                "implementation",
                "machine",
                "platform_id",
                "policy_sha256",
                "provider_profile",
                "python_executable_sha256",
                "python_version",
                "repository_revision",
                "runtime_identity_sha256",
                "runtime_image_identity_source",
                "runtime_image_sha256",
                "schema_version",
            }
        ),
        label="Linux runtime identity",
    )
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()
    if (
        identity["schema_version"] != P6_Q01_CLOUD_LINUX_RUNTIME_SCHEMA
        or identity["gate_id"] != P6_Q01_CLOUD_LINUX_GATE_ID
        or identity["benchmark_network"] != "disabled"
        or identity["implementation"] != "CPython"
        or identity["machine"] != "linux_amd64"
        or identity["platform_id"] not in _EXPECTED_PLATFORM_IDS
        or identity["provider_profile"] != PADDLEOCR_V5_PROFILE
        or identity["policy_sha256"] != policy.policy_sha256
        or identity["runtime_image_identity_source"] != "operator_supplied_platform_evidence"
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("Linux runtime identity policy drifted")
    if (
        _GIT_SHA_RE.fullmatch(_string(identity["repository_revision"], label="repository_revision"))
        is None
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("runtime repository revision is invalid")
    for field in ("python_executable_sha256", "runtime_image_sha256"):
        _sha256(identity[field], label=field)
    version = _string(identity["python_version"], label="python_version")
    if not version.startswith("3.12."):
        raise P6Q01CloudLinuxRuntimeValidationError("runtime Python version drifted")
    distributions = _list(identity["distributions"], label="distributions", maximum=3)
    observed: dict[str, str] = {}
    for index, raw in enumerate(distributions):
        item = _object(raw, label=f"distributions[{index}]")
        _exact(
            item,
            frozenset({"file_count", "name", "record_sha256", "version"}),
            label=f"distributions[{index}]",
        )
        name = _string(item["name"], label="distribution name")
        version = _string(item["version"], label="distribution version")
        count = item["file_count"]
        if type(count) is not int or count <= 0:
            raise P6Q01CloudLinuxRuntimeValidationError("distribution file count is invalid")
        _sha256(item["record_sha256"], label="distribution RECORD hash")
        observed[name] = version
    if observed != _EXPECTED_DISTRIBUTIONS:
        raise P6Q01CloudLinuxRuntimeValidationError("runtime distribution set drifted")
    _validate_seal(identity, field="runtime_identity_sha256", label="Linux runtime identity")
    return identity


def _selected_cases() -> tuple[list[dict[str, object]], list[str]]:
    cases: list[dict[str, object]] = []
    selection_hashes: list[str] = []
    for role in ("calibration", "candidate"):
        selection = load_ocr_slice_case_membership_selection_v1(role)
        selection_hashes.append(cast("str", selection["selection_manifest_sha256"]))
        for raw_case in cast("list[dict[str, object]]", selection["cases"]):
            cases.append(dict(raw_case))
    cases.sort(key=lambda item: cast("str", item["case_id"]))
    return cases, selection_hashes


def _load_selected_files(
    dataset_root: Path, cases: Sequence[Mapping[str, object]]
) -> list[dict[str, object]]:
    manifest, _ = _read_json(dataset_root / "file_manifest.json", label="CORD file manifest")
    files = _list(manifest.get("files"), label="CORD file manifest.files", maximum=8)
    by_ref: dict[str, dict[str, object]] = {}
    for raw in files:
        item = _object(raw, label="CORD file manifest entry")
        _exact(item, frozenset({"path", "sha256", "size"}), label="CORD file manifest entry")
        ref = _safe_ref(item["path"], label="CORD file path")
        by_ref[ref] = item
    selected_refs = {
        cast("str", case["source_case_ref"]).split("#row=", maxsplit=1)[0] for case in cases
    }
    selected: list[dict[str, object]] = []
    for ref in sorted(selected_refs):
        selected_item = by_ref.get(ref)
        if selected_item is None:
            raise P6Q01CloudLinuxRuntimeValidationError("selected case file is absent")
        size = selected_item["size"]
        if type(size) is not int or size <= 0:
            raise P6Q01CloudLinuxRuntimeValidationError("selected file size is invalid")
        selected.append(
            {
                "path": ref,
                "sha256": _sha256(selected_item["sha256"], label="selected file hash"),
                "size_bytes": size,
            }
        )
    return selected


def build_p6_q01_cloud_linux_asset_identity_v1(
    *, corpus_runtime_root: Path, model_root: Path
) -> tuple[dict[str, object], Path, list[dict[str, object]], list[dict[str, object]], list[str]]:
    registry = load_data01_registry()
    dataset = registry.by_id(_DATASET_ID)
    try:
        verification = verify_p6_q01_cloud_cord_v2(runtime_root=corpus_runtime_root)
        assets = validate_paddleocr_v5_model_assets_v1(model_root)
        cases, selection_hashes = _selected_cases()
    except (
        Data01ValidationError,
        OcrSliceAuthorityValidationError,
        P6Q01CloudCordAcquisitionError,
        PaddleOcrV5ModelAssetsMissingError,
        PaddleOcrV5ModelAssetsValidationError,
    ) as exc:
        raise P6Q01CloudLinuxRuntimeValidationError(
            "external cloud assets failed identity validation"
        ) from exc
    dataset_root = corpus_runtime_root.joinpath(
        *PurePosixPath(dataset.external_relative_path).parts
    )
    selected_files = _load_selected_files(dataset_root, cases)
    acquired_verification = {
        field: verification[field]
        for field in (
            "acquisition_manifest_sha256",
            "acquisition_receipt_sha256",
            "control_snapshot_consistent",
            "dataset_id",
            "file_count",
            "file_manifest_control_sha256",
            "file_manifest_sha256",
            "public_artifact_allowed",
            "quality_authority_claimed",
            "restricted_terms_decision_sha256",
            "revision_or_release",
            "schema_version",
            "size_bytes",
        )
    }
    payload: dict[str, object] = {
        "dataset": {
            "acquired_verification_sha256": _sha256_bytes(
                _canonical_json_bytes(acquired_verification)
            ),
            "dataset_id": dataset.dataset_id,
            "file_manifest_sha256": dataset.file_manifest_sha256,
            "repository_id": dataset.repository_id,
            "revision_or_release": dataset.revision_or_release,
            "selected_case_count": len(cases),
            "selected_case_set_sha256": _sha256_bytes(_canonical_json_bytes(cases)),
            "selection_manifest_sha256": selection_hashes,
            "test_holdout_accessed": False,
        },
        "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
        "model": {
            "detection_tree_sha256": assets.detection_tree_sha256,
            "model_manifest_sha256": assets.manifest_sha256,
            "profile": PADDLEOCR_V5_PROFILE,
            "recognition_tree_sha256": assets.recognition_tree_sha256,
        },
        "schema_version": P6_Q01_CLOUD_LINUX_ASSET_SCHEMA,
    }
    return (
        _seal(payload, field="asset_identity_sha256"),
        dataset_root,
        cases,
        selected_files,
        selection_hashes,
    )


def validate_p6_q01_cloud_linux_asset_identity_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    identity = dict(payload)
    _exact(
        identity,
        frozenset({"asset_identity_sha256", "dataset", "gate_id", "model", "schema_version"}),
        label="cloud asset identity",
    )
    if (
        identity["schema_version"] != P6_Q01_CLOUD_LINUX_ASSET_SCHEMA
        or identity["gate_id"] != P6_Q01_CLOUD_LINUX_GATE_ID
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("cloud asset identity policy drifted")
    dataset = _object(identity["dataset"], label="asset dataset")
    _exact(
        dataset,
        frozenset(
            {
                "acquired_verification_sha256",
                "dataset_id",
                "file_manifest_sha256",
                "repository_id",
                "revision_or_release",
                "selected_case_count",
                "selected_case_set_sha256",
                "selection_manifest_sha256",
                "test_holdout_accessed",
            }
        ),
        label="asset dataset",
    )
    if (
        dataset["dataset_id"] != _DATASET_ID
        or dataset["repository_id"] != "naver-clova-ix/cord-v2"
        or dataset["revision_or_release"] != _DATASET_REVISION
        or dataset["selected_case_count"] != 2
        or dataset["test_holdout_accessed"] is not False
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("cloud dataset identity drifted")
    for field in (
        "acquired_verification_sha256",
        "file_manifest_sha256",
        "selected_case_set_sha256",
    ):
        _sha256(dataset[field], label=field)
    selections = _list(dataset["selection_manifest_sha256"], label="selection hashes", maximum=2)
    if len(selections) != 2:
        raise P6Q01CloudLinuxRuntimeValidationError("selection hash count drifted")
    for selection in selections:
        _sha256(selection, label="selection hash")
    model = _object(identity["model"], label="asset model")
    _exact(
        model,
        frozenset(
            {"detection_tree_sha256", "model_manifest_sha256", "profile", "recognition_tree_sha256"}
        ),
        label="asset model",
    )
    if (
        model["profile"] != PADDLEOCR_V5_PROFILE
        or model["detection_tree_sha256"] != PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256
        or model["recognition_tree_sha256"] != PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("approved model identity drifted")
    _sha256(model["model_manifest_sha256"], label="model manifest hash")
    _validate_seal(identity, field="asset_identity_sha256", label="cloud asset identity")
    return identity


def _project_materializer_cases(
    cases: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    projected: list[dict[str, object]] = []
    for index, case in enumerate(cases):
        try:
            projected.append({field: case[field] for field in _MATERIALIZER_CASE_FIELDS})
        except KeyError as exc:
            raise P6Q01CloudLinuxRuntimeValidationError(
                f"materializer case projection is missing a required field: cases[{index}]"
            ) from exc
    return projected


def _invoke_materializer(
    *,
    dataset_root: Path,
    work_root: Path,
    cases: list[dict[str, object]],
    files: list[dict[str, object]],
) -> tuple[list[dict[str, object]], Path, str]:
    materializer_cases = _project_materializer_cases(cases)
    private_root = Path(tempfile.mkdtemp(prefix="p6-q01-cloud-linux-", dir=work_root)).resolve(
        strict=True
    )
    request = {
        "cases": materializer_cases,
        "corpus_root": str(dataset_root),
        "dataset_id": _DATASET_ID,
        "files": files,
        "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
        "output_root": str(private_root),
        "profile_id": P6_Q01_CLOUD_LINUX_PROFILE_ID,
        "revision_or_release": _DATASET_REVISION,
        "schema_version": "kernel_p_phase6_q01_cloud_linux_materialize_request_v1",
        "work_root": str(work_root),
    }
    environment = {
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
        "PATH": os.environ.get("PATH", ""),
        "ZEPHYR_CLOUD_BENCHMARK_NETWORK": "disabled",
    }
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-B", str(P6_Q01_CLOUD_LINUX_WORKER_PATH)],
            input=_canonical_json_bytes(request),
            capture_output=True,
            check=False,
            cwd=work_root,
            env=environment,
            timeout=300,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        shutil.rmtree(private_root, ignore_errors=True)
        raise P6Q01CloudLinuxRuntimeExecutionError(
            "Linux CORD materializer did not complete"
        ) from exc
    if result.returncode != 0 or result.stderr:
        shutil.rmtree(private_root, ignore_errors=True)
        raise P6Q01CloudLinuxRuntimeExecutionError("Linux CORD materializer rejected the request")
    try:
        decoded = json.loads(result.stdout, object_pairs_hook=_reject_duplicate_keys)
        payload = _object(decoded, label="Linux materializer result")
        if (
            payload.get("schema_version") != "kernel_p_phase6_q01_cloud_linux_materialize_result_v1"
            or payload.get("gate_id") != P6_Q01_CLOUD_LINUX_GATE_ID
            or payload.get("profile_id") != P6_Q01_CLOUD_LINUX_PROFILE_ID
            or payload.get("case_count") != len(materializer_cases)
            or payload.get("test_holdout_accessed") is not False
            or payload.get("network_accessed") is not False
        ):
            raise P6Q01CloudLinuxRuntimeValidationError("Linux materializer result drifted")
        materialized = [
            _object(item, label="materialized case")
            for item in _list(payload.get("cases"), label="materialized cases", maximum=4)
        ]
    except (UnicodeDecodeError, json.JSONDecodeError, P6Q01CloudLinuxRuntimeValidationError) as exc:
        shutil.rmtree(private_root, ignore_errors=True)
        raise P6Q01CloudLinuxRuntimeExecutionError(
            "Linux CORD materializer returned invalid evidence"
        ) from exc
    return materialized, private_root, _sha256_bytes(result.stdout)


def _write_immutable(path: Path, payload: Mapping[str, object]) -> Path:
    try:
        with path.open("xb") as stream:
            stream.write(_canonical_json_bytes(payload))
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise P6Q01CloudLinuxRuntimeExecutionError(
            f"cannot write immutable artifact: {path.name}"
        ) from exc
    return path


def _publish_output_bundle(
    *,
    output_root: Path,
    runtime_identity: Mapping[str, object],
    asset_identity: Mapping[str, object],
    readiness: Mapping[str, object],
    provider_report: Mapping[str, object],
    policy_sha256: str,
) -> dict[str, object]:
    try:
        if output_root.is_symlink():
            raise P6Q01CloudLinuxRuntimeExecutionError("cloud output root cannot be a symlink")
        root = output_root.resolve(strict=True)
        if not stat.S_ISDIR(root.stat().st_mode) or any(root.iterdir()):
            raise P6Q01CloudLinuxRuntimeExecutionError(
                "cloud output root must be an empty directory"
            )
        staging = Path(tempfile.mkdtemp(prefix=f".{root.name}.staging-", dir=root.parent)).resolve(
            strict=True
        )
    except OSError as exc:
        raise P6Q01CloudLinuxRuntimeExecutionError(
            "cloud output staging cannot be prepared"
        ) from exc

    try:
        runtime_path = _write_immutable(staging / "linux_runtime_identity.json", runtime_identity)
        asset_path = _write_immutable(staging / "cloud_asset_identity.json", asset_identity)
        readiness_path = _write_immutable(staging / "cloud_runtime_readiness.json", readiness)
        provider_path = _write_immutable(
            staging / "provider_observed_baseline.json", provider_report
        )
        receipt: dict[str, object] = {
            "asset_identity_sha256": asset_identity["asset_identity_sha256"],
            "execution_status": provider_report["execution_status"],
            "gate_id": P6_Q01_CLOUD_LINUX_GATE_ID,
            "network_accessed": False,
            "nonclaims": list(_NONCLAIMS),
            "output_sha256": {
                asset_path.name: _sha256_file(asset_path, maximum=_MAX_JSON_BYTES),
                provider_path.name: _sha256_file(provider_path, maximum=_MAX_JSON_BYTES),
                readiness_path.name: _sha256_file(readiness_path, maximum=_MAX_JSON_BYTES),
                runtime_path.name: _sha256_file(runtime_path, maximum=_MAX_JSON_BYTES),
            },
            "policy_sha256": policy_sha256,
            "private_material_removed": True,
            "provider_report_sha256": provider_report["report_sha256"],
            "runtime_identity_sha256": runtime_identity["runtime_identity_sha256"],
            "schema_version": P6_Q01_CLOUD_LINUX_RECEIPT_SCHEMA,
            "test_holdout_accessed": False,
        }
        _seal(receipt, field="receipt_sha256")
        _write_immutable(staging / "cloud_execution_receipt.json", receipt)

        # Validate the complete closure before making any artifact externally visible.
        revalidate_p6_q01_cloud_linux_output_v1(staging)
        root.rmdir()
        try:
            staging.replace(root)
        except OSError:
            root.mkdir(exist_ok=True)
            raise
    except (
        OSError,
        P6Q01CloudLinuxRuntimeExecutionError,
        P6Q01CloudLinuxRuntimeValidationError,
    ):
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return revalidate_p6_q01_cloud_linux_output_v1(root)


def _current_repository_revision() -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise P6Q01CloudLinuxRuntimeValidationError(
            "current repository revision is unavailable"
        ) from exc
    revision = result.stdout.strip()
    if result.returncode != 0 or _GIT_SHA_RE.fullmatch(revision) is None:
        raise P6Q01CloudLinuxRuntimeValidationError("current repository revision is unavailable")
    return revision


def run_p6_q01_cloud_linux_runtime_v1(
    *,
    environment: Mapping[str, str],
    repository_revision: str,
    branch: str,
    repository_clean: bool,
    repetitions: int = 3,
    timeout_ms: int = 120_000,
) -> dict[str, object]:
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()
    platform_id = _string(environment.get("ZEPHYR_CLOUD_PLATFORM_ID"), label="cloud platform id")
    image_sha = _sha256(
        environment.get("ZEPHYR_CLOUD_RUNTIME_IMAGE_SHA256"), label="runtime image hash"
    )
    if environment.get("ZEPHYR_CLOUD_BENCHMARK_NETWORK") != "disabled":
        raise P6Q01CloudLinuxRuntimeValidationError("benchmark network must be disabled")
    roots = {
        name: Path(_string(environment.get(name), label=name)).resolve(strict=True)
        for name in (
            "ZEPHYR_CLOUD_REPOSITORY_ROOT",
            "ZEPHYR_CLOUD_CORPUS_ROOT",
            "ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT",
            "ZEPHYR_CLOUD_WORK_ROOT",
            "ZEPHYR_CLOUD_MODEL_ROOT",
            "ZEPHYR_CLOUD_TEMP_ROOT",
            "ZEPHYR_CLOUD_OUTPUT_ROOT",
        )
    }
    if (
        roots["ZEPHYR_CLOUD_REPOSITORY_ROOT"]
        != P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT.resolve(strict=True)
        or repository_revision != _current_repository_revision()
    ):
        raise P6Q01CloudLinuxRuntimeValidationError(
            "cloud execution is not bound to the current checkout"
        )
    readiness = build_p6_q01_cloud_runtime_readiness_v1(
        repository_revision=repository_revision,
        branch=branch,
        repository_clean=repository_clean,
        platform_id=platform_id,
        runtime_image_sha256=image_sha,
        environment=environment,
    )
    runtime_identity = build_p6_q01_cloud_linux_runtime_identity_v1(
        platform_id=platform_id,
        repository_revision=repository_revision,
        runtime_image_sha256=image_sha,
        adapter_runtime_root=roots["ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT"],
    )
    asset_identity, dataset_root, cases, files, selection_hashes = (
        build_p6_q01_cloud_linux_asset_identity_v1(
            corpus_runtime_root=roots["ZEPHYR_CLOUD_CORPUS_ROOT"],
            model_root=roots["ZEPHYR_CLOUD_MODEL_ROOT"],
        )
    )
    adapter_binding = {
        "adapter_manifest_sha256": "pending_materialization",
        "authority_registry_sha256": load_ocr_slice_case_membership_selection_v1("calibration")[
            "authority_registry_sha256"
        ],
        "candidate_set_sha256": cast("dict[str, object]", asset_identity["dataset"])[
            "selected_case_set_sha256"
        ],
        "data01_registry_sha256": _sha256_file(
            P6_Q01_CLOUD_LINUX_REPOSITORY_ROOT
            / "benchmarks"
            / "registry"
            / "kernel_p_phase6_data01.json"
        ),
        "selection_manifest_sha256": selection_hashes,
    }
    materialized, private_root, adapter_manifest_sha = _invoke_materializer(
        dataset_root=dataset_root,
        work_root=roots["ZEPHYR_CLOUD_WORK_ROOT"],
        cases=cases,
        files=files,
    )
    adapter_binding["adapter_manifest_sha256"] = adapter_manifest_sha
    try:
        provider_report = build_p6_q01_provider_baseline_from_materialized_cases_v1(
            adapter_binding=adapter_binding,
            cases=cases,
            materialized=materialized,
            private_root=private_root,
            model_root=roots["ZEPHYR_CLOUD_MODEL_ROOT"],
            temp_root=roots["ZEPHYR_CLOUD_TEMP_ROOT"],
            repetitions=repetitions,
            timeout_ms=timeout_ms,
        )
    except (
        OSError,
        P6Q01ProviderBaselineExecutionError,
        P6Q01ProviderBaselineValidationError,
    ) as exc:
        raise P6Q01CloudLinuxRuntimeExecutionError(
            "provider metrics protocol rejected cloud observations"
        ) from exc
    post_asset_identity, _, post_cases, post_files, post_selection_hashes = (
        build_p6_q01_cloud_linux_asset_identity_v1(
            corpus_runtime_root=roots["ZEPHYR_CLOUD_CORPUS_ROOT"],
            model_root=roots["ZEPHYR_CLOUD_MODEL_ROOT"],
        )
    )
    if (
        post_asset_identity != asset_identity
        or post_cases != cases
        or post_files != files
        or post_selection_hashes != selection_hashes
    ):
        raise P6Q01CloudLinuxRuntimeValidationError(
            "external cloud assets changed during benchmark execution"
        )
    return _publish_output_bundle(
        output_root=roots["ZEPHYR_CLOUD_OUTPUT_ROOT"],
        runtime_identity=runtime_identity,
        asset_identity=asset_identity,
        readiness=readiness,
        provider_report=provider_report,
        policy_sha256=policy.policy_sha256,
    )


def revalidate_p6_q01_cloud_linux_output_v1(output_root: Path) -> dict[str, object]:
    try:
        root = output_root.resolve(strict=True)
        actual = sorted(path.name for path in root.iterdir() if path.is_file())
    except OSError as exc:
        raise P6Q01CloudLinuxRuntimeValidationError(
            "returned cloud output cannot be inspected"
        ) from exc
    if actual != list(_OUTPUT_FILES) or any(path.is_dir() for path in root.iterdir()):
        raise P6Q01CloudLinuxRuntimeValidationError("returned cloud output file set drifted")
    runtime, _ = _read_json(root / "linux_runtime_identity.json", label="returned runtime identity")
    readiness, _ = _read_json(
        root / "cloud_runtime_readiness.json", label="returned cloud readiness"
    )
    asset, _ = _read_json(root / "cloud_asset_identity.json", label="returned asset identity")
    provider, _ = _read_json(
        root / "provider_observed_baseline.json", label="returned provider report"
    )
    receipt, _ = _read_json(
        root / "cloud_execution_receipt.json", label="returned execution receipt"
    )
    runtime = validate_p6_q01_cloud_linux_runtime_identity_v1(runtime)
    asset = validate_p6_q01_cloud_linux_asset_identity_v1(asset)
    try:
        readiness = validate_p6_q01_cloud_runtime_readiness_v1(readiness)
    except ValueError as exc:
        raise P6Q01CloudLinuxRuntimeValidationError("returned cloud readiness is invalid") from exc
    current_revision = _current_repository_revision()
    if (
        runtime["repository_revision"] != current_revision
        or readiness.get("repository_revision") != current_revision
    ):
        raise P6Q01CloudLinuxRuntimeValidationError(
            "returned cloud evidence is not bound to the current checkout"
        )
    try:
        provider = validate_p6_q01_provider_baseline_report_v1(provider)
    except P6Q01ProviderBaselineValidationError as exc:
        raise P6Q01CloudLinuxRuntimeValidationError("returned provider report is invalid") from exc
    _exact(
        receipt,
        frozenset(
            {
                "asset_identity_sha256",
                "execution_status",
                "gate_id",
                "network_accessed",
                "nonclaims",
                "output_sha256",
                "policy_sha256",
                "private_material_removed",
                "provider_report_sha256",
                "receipt_sha256",
                "runtime_identity_sha256",
                "schema_version",
                "test_holdout_accessed",
            }
        ),
        label="execution receipt",
    )
    policy = load_p6_q01_cloud_linux_runtime_policy_v1()
    if (
        receipt["schema_version"] != P6_Q01_CLOUD_LINUX_RECEIPT_SCHEMA
        or receipt["gate_id"] != P6_Q01_CLOUD_LINUX_GATE_ID
        or receipt["network_accessed"] is not False
        or receipt["private_material_removed"] is not True
        or receipt["test_holdout_accessed"] is not False
        or receipt["nonclaims"] != list(_NONCLAIMS)
        or receipt["policy_sha256"] != policy.policy_sha256
        or receipt["execution_status"] != provider["execution_status"]
        or receipt["provider_report_sha256"] != provider["report_sha256"]
        or receipt["runtime_identity_sha256"] != runtime["runtime_identity_sha256"]
        or receipt["asset_identity_sha256"] != asset["asset_identity_sha256"]
    ):
        raise P6Q01CloudLinuxRuntimeValidationError("execution receipt binding drifted")
    hashes = _object(receipt["output_sha256"], label="output hashes")
    expected_hash_refs: frozenset[str] = frozenset(
        {
            "cloud_asset_identity.json",
            "cloud_runtime_readiness.json",
            "linux_runtime_identity.json",
            "provider_observed_baseline.json",
        }
    )
    if tuple(sorted(hashes)) != tuple(sorted(expected_hash_refs)):
        raise P6Q01CloudLinuxRuntimeValidationError("execution receipt output set drifted")
    for ref, value in hashes.items():
        if _sha256_file(root / ref, maximum=_MAX_JSON_BYTES) != _sha256(value, label=f"{ref} hash"):
            raise P6Q01CloudLinuxRuntimeValidationError("returned output hash drifted")
    _validate_seal(receipt, field="receipt_sha256", label="execution receipt")
    serialized = _canonical_json_bytes(
        {
            "runtime": runtime,
            "asset": asset,
            "provider": provider,
            "readiness": readiness,
            "receipt": receipt,
        }
    ).decode()
    if _ABSOLUTE_PATH_RE.search(serialized):
        raise P6Q01CloudLinuxRuntimeValidationError(
            "returned cloud evidence leaks an absolute path"
        )
    return {
        "asset_identity": asset,
        "provider_report": provider,
        "readiness": readiness,
        "receipt": receipt,
        "runtime_identity": runtime,
    }


__all__ = [
    "P6_Q01_CLOUD_LINUX_GATE_ID",
    "P6_Q01_CLOUD_LINUX_POLICY_PATH",
    "P6_Q01_CLOUD_LINUX_PROFILE_ID",
    "P6Q01CloudLinuxRuntimeExecutionError",
    "P6Q01CloudLinuxRuntimePolicyV1",
    "P6Q01CloudLinuxRuntimeValidationError",
    "build_p6_q01_cloud_linux_asset_identity_v1",
    "build_p6_q01_cloud_linux_runtime_identity_v1",
    "load_p6_q01_cloud_linux_runtime_policy_v1",
    "revalidate_p6_q01_cloud_linux_output_v1",
    "run_p6_q01_cloud_linux_runtime_v1",
    "validate_p6_q01_cloud_linux_asset_identity_v1",
    "validate_p6_q01_cloud_linux_runtime_identity_v1",
]

"""Pre-site isolated worker for the P5-G07 local Qwen3 embedding candidate."""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib
import importlib.metadata
import json
import math
import os
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Protocol, TypeGuard, cast

_PROVIDER_VERSION = "1"
_PROVIDER_PROFILE = "qwen3-embedding-0.6b-local-cpu-v1"
_MODEL_ID = "Qwen/Qwen3-Embedding-0.6B"
_DIMENSIONS = 1024
_APPROVED_MODEL_REVISION = "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3"
_APPROVED_MODEL_TREE_SHA256 = "bb69b9ce2cf9f59713d0cce393b732a48431a3fe50d63f34306500f7b34d9cbd"
_APPROVED_PYTHON_VERSION = "3.12.6"
_APPROVED_RUNTIME_PYTHON_SHA256 = "3470f7919170d235d7e6079691462c4b217745ec67ee612e745730e46d98f238"
_APPROVED_PYVENV_CONFIG_SHA256 = "153581dab3b0d07f00fa2cdd2d5f2a7e871b349f51171735e7ee47320b8df3ef"
_BASE_RUNTIME_MANIFEST_FILENAME = "qwen3_embedding_base_runtime_manifest.json"
_APPROVED_BASE_RUNTIME_MANIFEST_SHA256 = (
    "b7f5fe124a0fd2e5968bb7a7e30acbd8060ae452055a5338cd88f6a0999f57bd"
)
_VENV_RUNTIME_MANIFEST_FILENAME = "qwen3_embedding_venv_runtime_manifest.json"
_APPROVED_VENV_RUNTIME_MANIFEST_SHA256 = (
    "423bc65ca29f289f9e4a17682669567980d5a627f2a244144a2c9e3e1190f645"
)
_APPROVED_DISTRIBUTION_COUNT = 30
_APPROVED_DISTRIBUTION_INVENTORY_SHA256 = (
    "f35db23e0324d4f02ce335ccdedbee7fa47c29caee1f04c16755e24bcf266be1"
)
_APPROVED_DISTRIBUTION_INVENTORY = (
    ("certifi", "2026.6.17", "f010bf8e6401172bf2ac5eb50c0a44e60d4f5917b88a8f95ac05e37633a1803b"),
    (
        "charset-normalizer",
        "3.4.9",
        "7a7f49fb17a01d95ddf2a0265dc0416f27215e0def67a204df2d35b8f884bfd9",
    ),
    ("colorama", "0.4.6", "88413e126edc8a81419b409279ef89424081f27bccd4aeec0140d6f03f1ade7f"),
    ("filelock", "3.31.0", "6399ca09b1c46d67a05266d6831230909ece68916f6786782ed8759b508f3f51"),
    ("fsspec", "2026.6.0", "49d74c7ad21b7267b1843b7e95c11bc559cf91a9790f14eaa62071304e137e9a"),
    (
        "huggingface-hub",
        "0.36.2",
        "c06204b7d752e45bad1cbc99e3b9083901709dfa61e6dcd5f8a4b4bd1fb8e4cf",
    ),
    ("idna", "3.18", "0000de5fb7e3bbce46a586fb959f8e46543a2fbeae256ff5c3327222a952f533"),
    ("jinja2", "3.1.6", "4551b3fb657b85a9f01e961c0f8a235da65d758149b619400211964b3ac02bdc"),
    ("joblib", "1.5.3", "de09a1190b65801ed7ada8395671b94da2278e33d15356223b2b2d3201180e76"),
    (
        "markupsafe",
        "3.0.3",
        "3fccc26f889a0d7ed3f84148f7045bcc5e014e51aa3bfd07d8e2e35eec3587cb",
    ),
    ("mpmath", "1.3.0", "09cbd04e87d0c5ab64aab08291b31883e4ea27e8d2c640710e0beb1995e86b9b"),
    ("narwhals", "2.24.0", "84b81901888fba4975b695f2ebdab261d0d9652ddb6520616022844e80f0879a"),
    ("networkx", "3.6.1", "f6833bb525b720a7809dd6280817601af3dbd78efef02d9e55d4b887ec1f52da"),
    ("numpy", "2.5.1", "a7d6736b5073138c7a3dab61e90af6390003c747ce07da074229f3734c6badf1"),
    ("packaging", "26.2", "34a791dcc687723f1d7601aa68319f6d51aa00e44d85818995dd33a1b7c5a49c"),
    ("pyyaml", "6.0.3", "6fef717920e6590ce79f8f922755690f9d1f3199508e9d79baeb382ea4813c9c"),
    ("regex", "2026.7.10", "52b49554f8c7dff1f926737369acc871fa8387f0c2c724ffd0c13ccc17c6658e"),
    ("requests", "2.34.2", "fc8c5216d0e865d815bd04cc240b5adc5d56f6c3dbe9aef3b4ea3b83d735bdfe"),
    ("safetensors", "0.8.0", "5104da9df47c2cfd517218e0450554a9045addf1f97b31cc83fda17f1e556625"),
    (
        "scikit-learn",
        "1.9.0",
        "c565de2da08d772c70af34ab4af6c57a91666e4f31287874b07d0fba21b63142",
    ),
    ("scipy", "1.18.0", "0153cf7f2fbb1398aaff83ba9a390584a724d2c767619e122f542378582833cf"),
    (
        "sentence-transformers",
        "5.6.0",
        "0c0d12c96d9271ecac1ac0d28575d609a0c1b79d90a81ebfbc0790869dafe914",
    ),
    ("sympy", "1.14.0", "7d2695e8e16755256c3730c13f0a2f78482fd474979fa5b5821af629e3dacca2"),
    (
        "threadpoolctl",
        "3.6.0",
        "21fd60a7b59ad0785db0d87b7f45a58b9c6961097749168c577efa5b1619e95e",
    ),
    ("tokenizers", "0.22.2", "d943687f4a80a55035b20111b22b042511fcd31cedc244ff7b3b8c8e0521254d"),
    ("torch", "2.13.0", "5bde1156b5b350b0ab3d3c5b72db4db79f96c0d93e5f513a901d2d427a188e63"),
    ("tqdm", "4.69.0", "d233592530a580bd12a5c5f07df0d53c4c59303c8ab834e50cca3b28f74bb00e"),
    (
        "transformers",
        "4.57.6",
        "c252b589839f27b8df5c12d7d489265fe420fcd429d00a74cc741f134f8e6e3b",
    ),
    (
        "typing-extensions",
        "4.16.0",
        "9e07fea845cac76293d927afa7157a14ecba39b318bc8af236b8de530b7656c1",
    ),
    ("urllib3", "2.7.0", "4869c7ca2082c964b4e2bb8244deda15cfa069d93e4543d3a16eca6a63cbb81f"),
)
_APPROVED_DISTRIBUTIONS = {
    name: (version, record_sha256)
    for name, version, record_sha256 in _APPROVED_DISTRIBUTION_INVENTORY
}
_LOCAL_SOCKET_AUDIT_EVENTS = frozenset({"socket.gethostname"})
_REQUEST_FIELDS = frozenset(
    {
        "schema_version",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "python_version",
        "runtime_python_sha256",
        "pyvenv_config_sha256",
        "base_runtime_manifest_sha256",
        "venv_runtime_manifest_sha256",
        "distribution_count",
        "distribution_inventory",
        "distribution_inventory_sha256",
        "sentence_transformers_version",
        "sentence_transformers_record_sha256",
        "transformers_version",
        "transformers_record_sha256",
        "torch_version",
        "torch_record_sha256",
        "dimensions",
        "normalize",
        "items",
        "input_sha256",
        "max_model_tree_entries",
        "max_model_tree_bytes",
        "max_venv_tree_entries",
        "max_venv_tree_bytes",
    }
)
_ITEM_FIELDS = frozenset(
    {
        "source_ref",
        "chunk_id",
        "chunk_index",
        "text",
        "text_sha256",
        "source_element_ids",
    }
)


class _ArrayResult(Protocol):
    def tolist(self) -> object: ...


class _SentenceTransformerModel(Protocol):
    device: object

    def encode(
        self,
        sentences: list[str],
        *,
        batch_size: int,
        show_progress_bar: bool,
        convert_to_numpy: bool,
        normalize_embeddings: bool,
    ) -> object: ...

    def parameters(self) -> Iterable[object]: ...


class _SentenceTransformerFactory(Protocol):
    def __call__(
        self,
        model_name_or_path: str,
        *,
        device: str,
        trust_remote_code: bool,
        local_files_only: bool,
    ) -> _SentenceTransformerModel: ...


class _Cuda(Protocol):
    def is_available(self) -> bool: ...


class _Torch(Protocol):
    cuda: _Cuda


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-root", type=Path, required=True)
    parser.add_argument("--request-json", type=Path, required=True)
    parser.add_argument("--output-json", type=Path, required=True)
    return parser.parse_args()


def _network_audit_hook(event: str, args: tuple[object, ...]) -> None:
    del args
    if event.startswith("socket.") and event not in _LOCAL_SOCKET_AUDIT_EVENTS:
        raise RuntimeError("network authority is not granted")


def _assert_network_guard_operational() -> None:
    import socket

    try:
        candidate = socket.socket()
    except RuntimeError as exc:
        if str(exc) != "network authority is not granted":
            raise RuntimeError("Python network guard is not operational") from exc
        return
    candidate.close()
    raise RuntimeError("Python network guard is not operational")


def _assert_pre_site_isolation() -> None:
    if (
        sys.flags.isolated != 1
        or sys.flags.no_site != 1
        or sys.flags.no_user_site != 1
        or sys.flags.dont_write_bytecode != 1
        or not sys.flags.safe_path
        or "site" in sys.modules
    ):
        raise RuntimeError("worker did not start in pre-site isolated mode")


def _load_request(request_path: Path, output_path: Path) -> dict[str, object]:
    request = request_path.expanduser().resolve()
    output = output_path.expanduser().resolve()
    if (
        not request_path.is_absolute()
        or _path_has_link_component(request_path)
        or not request.is_file()
        or not output_path.is_absolute()
        or _path_has_link_component(output_path)
        or output.parent != request.parent
    ):
        raise RuntimeError("worker paths are invalid")
    try:
        decoded: object = json.loads(request.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("worker request is invalid") from exc
    if not _is_exact_object(decoded) or frozenset(decoded) != _REQUEST_FIELDS:
        raise RuntimeError("worker request is invalid")
    _validate_request(decoded)
    return decoded


def _validate_request(request: Mapping[str, object]) -> None:
    if (
        request["schema_version"] != 1
        or request["provider_profile"] != _PROVIDER_PROFILE
        or request["model_id"] != _MODEL_ID
        or request["model_revision"] != _APPROVED_MODEL_REVISION
        or request["model_tree_sha256"] != _APPROVED_MODEL_TREE_SHA256
        or request["python_version"] != _APPROVED_PYTHON_VERSION
        or request["runtime_python_sha256"] != _APPROVED_RUNTIME_PYTHON_SHA256
        or request["pyvenv_config_sha256"] != _APPROVED_PYVENV_CONFIG_SHA256
        or request["base_runtime_manifest_sha256"] != _APPROVED_BASE_RUNTIME_MANIFEST_SHA256
        or request["venv_runtime_manifest_sha256"] != _APPROVED_VENV_RUNTIME_MANIFEST_SHA256
        or request["distribution_count"] != _APPROVED_DISTRIBUTION_COUNT
        or request["distribution_inventory_sha256"] != _APPROVED_DISTRIBUTION_INVENTORY_SHA256
        or request["sentence_transformers_version"]
        != _APPROVED_DISTRIBUTIONS["sentence-transformers"][0]
        or request["sentence_transformers_record_sha256"]
        != _APPROVED_DISTRIBUTIONS["sentence-transformers"][1]
        or request["transformers_version"] != _APPROVED_DISTRIBUTIONS["transformers"][0]
        or request["transformers_record_sha256"] != _APPROVED_DISTRIBUTIONS["transformers"][1]
        or request["torch_version"] != _APPROVED_DISTRIBUTIONS["torch"][0]
        or request["torch_record_sha256"] != _APPROVED_DISTRIBUTIONS["torch"][1]
        or request["dimensions"] != _DIMENSIONS
        or request["normalize"] is not True
    ):
        raise RuntimeError("worker request is invalid")
    distribution_inventory = _validated_distribution_inventory(request["distribution_inventory"])
    if distribution_inventory != _APPROVED_DISTRIBUTION_INVENTORY:
        raise RuntimeError("worker distribution inventory is invalid")
    revision = request["model_revision"]
    if (
        not isinstance(revision, str)
        or not revision
        or len(revision) > 256
        or any(character.isspace() for character in revision)
    ):
        raise RuntimeError("worker request is invalid")
    for name in (
        "model_tree_sha256",
        "input_sha256",
        "pyvenv_config_sha256",
        "base_runtime_manifest_sha256",
        "venv_runtime_manifest_sha256",
        "distribution_inventory_sha256",
    ):
        value = request[name]
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
        ):
            raise RuntimeError("worker request is invalid")
    for name, upper in (
        ("max_model_tree_entries", 1_000_000),
        ("max_model_tree_bytes", 1024**4),
        ("max_venv_tree_entries", 1_000_000),
        ("max_venv_tree_bytes", 1024**4),
    ):
        value = request[name]
        if type(value) is not int or not 1 <= value <= upper:
            raise RuntimeError("worker request is invalid")
    items = request["items"]
    if not _is_exact_array(items) or not 1 <= len(items) <= 8:
        raise RuntimeError("worker request is invalid")
    normalized: list[dict[str, object]] = []
    total_chars = 0
    total_bytes = 0
    for expected_index, item in enumerate(items):
        if not _is_exact_object(item) or frozenset(item) != _ITEM_FIELDS:
            raise RuntimeError("worker request is invalid")
        text = item["text"]
        if (
            type(text) is not str
            or not text
            or len(text) > 16_384
            or item["text_sha256"] != _sha256_text(text)
            or item["chunk_index"] != expected_index
        ):
            raise RuntimeError("worker request is invalid")
        for name in ("source_ref", "chunk_id"):
            value = item[name]
            if type(value) is not str or not value or len(value) > 256:
                raise RuntimeError("worker request is invalid")
        source_elements = item["source_element_ids"]
        if (
            not _is_exact_array(source_elements)
            or not source_elements
            or any(type(value) is not str or not value for value in source_elements)
        ):
            raise RuntimeError("worker request is invalid")
        total_chars += len(text)
        total_bytes += len(text.encode("utf-8"))
        normalized.append(dict(item))
    if total_chars > 65_536 or total_bytes > 262_144:
        raise RuntimeError("worker request exceeds input cap")
    if request["input_sha256"] != _sha256_json(normalized):
        raise RuntimeError("worker input hash is invalid")


def _validated_distribution_inventory(value: object) -> tuple[tuple[str, str, str], ...]:
    if not _is_exact_array(value) or len(value) != _APPROVED_DISTRIBUTION_COUNT:
        raise RuntimeError("worker distribution inventory is invalid")
    rows: list[tuple[str, str, str]] = []
    for raw_identity in value:
        if not _is_exact_object(raw_identity) or set(raw_identity) != {
            "name",
            "version",
            "record_sha256",
        }:
            raise RuntimeError("worker distribution inventory is invalid")
        name = _canonical_distribution_name(raw_identity["name"])
        version = raw_identity["version"]
        record_sha256 = raw_identity["record_sha256"]
        if (
            type(version) is not str
            or not version
            or len(version) > 128
            or type(record_sha256) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", record_sha256)
        ):
            raise RuntimeError("worker distribution inventory is invalid")
        rows.append((name, version, record_sha256))
    inventory = tuple(rows)
    inventory_sha256 = _sha256_text("\n".join("\0".join(row) for row in inventory))
    if (
        inventory != tuple(sorted(inventory))
        or inventory_sha256 != _APPROVED_DISTRIBUTION_INVENTORY_SHA256
    ):
        raise RuntimeError("worker distribution inventory is invalid")
    return inventory


def _validate_model_root(model_root: Path, request: Mapping[str, object]) -> Path:
    expanded = model_root.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise RuntimeError("registered model root is invalid")
    resolved = expanded.resolve()
    if not resolved.is_dir():
        raise RuntimeError("registered model root is invalid")
    observed = _sha256_directory_tree(
        resolved,
        max_entries=cast("int", request["max_model_tree_entries"]),
        max_bytes=cast("int", request["max_model_tree_bytes"]),
    )
    if observed != request["model_tree_sha256"]:
        raise RuntimeError("registered model tree is invalid")
    return resolved


def _validate_runtime_python_identity(request: Mapping[str, object]) -> tuple[Path, Path]:
    executable = Path(sys.executable).resolve()
    if (
        _python_version() != request["python_version"]
        or _sha256_file(executable) != request["runtime_python_sha256"]
    ):
        raise RuntimeError("registered Qwen3 embedding Python runtime is invalid")
    venv_root = executable.parent.parent.resolve()
    pyvenv_config = venv_root / "pyvenv.cfg"
    base_runtime_manifest = venv_root / _BASE_RUNTIME_MANIFEST_FILENAME
    venv_runtime_manifest = venv_root / _VENV_RUNTIME_MANIFEST_FILENAME
    if (
        _path_has_link_component(pyvenv_config)
        or not pyvenv_config.is_file()
        or pyvenv_config.stat().st_size > 4096
        or _sha256_file(pyvenv_config) != request["pyvenv_config_sha256"]
        or _path_has_link_component(base_runtime_manifest)
        or not base_runtime_manifest.is_file()
        or base_runtime_manifest.stat().st_size > 4 * 1024 * 1024
        or _sha256_file(base_runtime_manifest) != request["base_runtime_manifest_sha256"]
        or _path_has_link_component(venv_runtime_manifest)
        or not venv_runtime_manifest.is_file()
        or venv_runtime_manifest.stat().st_size > 8 * 1024 * 1024
        or _sha256_file(venv_runtime_manifest) != request["venv_runtime_manifest_sha256"]
    ):
        raise RuntimeError("registered Qwen3 embedding base runtime identity is invalid")
    base_runtime_home = _base_runtime_home_from_pyvenv(pyvenv_config)
    if Path(sys.base_prefix).resolve() != base_runtime_home:
        raise RuntimeError("registered Qwen3 embedding base runtime binding is invalid")
    site_packages = (venv_root / "Lib" / "site-packages").resolve()
    if (
        _path_has_link_component(site_packages)
        or not site_packages.is_dir()
        or not site_packages.is_relative_to(venv_root)
    ):
        raise RuntimeError("registered Qwen3 embedding package root is invalid")
    return venv_root, site_packages


def _validate_venv_runtime_integrity(
    request: Mapping[str, object],
    *,
    venv_root: Path,
) -> dict[Path, tuple[int, str]]:
    manifest_path = (venv_root / _VENV_RUNTIME_MANIFEST_FILENAME).resolve()
    try:
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("registered Qwen3 embedding venv manifest is invalid") from exc
    max_entries = cast("int", request["max_venv_tree_entries"])
    max_bytes = cast("int", request["max_venv_tree_bytes"])
    if (
        not _is_exact_object(decoded)
        or set(decoded) != {"schema_version", "python_version", "files"}
        or decoded["schema_version"] != 1
        or decoded["python_version"] != _APPROVED_PYTHON_VERSION
        or not _is_exact_array(decoded["files"])
        or not 1 <= len(decoded["files"]) <= max_entries
    ):
        raise RuntimeError("registered Qwen3 embedding venv manifest is invalid")
    expected_by_relative: dict[str, tuple[int, str]] = {}
    for raw_entry in decoded["files"]:
        if not _is_exact_object(raw_entry) or set(raw_entry) != {
            "path",
            "sha256",
            "size_bytes",
        }:
            raise RuntimeError("registered Qwen3 embedding venv manifest entry is invalid")
        relative_path = raw_entry["path"]
        size_bytes = raw_entry["size_bytes"]
        sha256 = raw_entry["sha256"]
        if (
            type(relative_path) is not str
            or not relative_path
            or "\\" in relative_path
            or relative_path.startswith("/")
            or any(part in {"", ".", ".."} for part in relative_path.split("/"))
            or relative_path in expected_by_relative
            or type(size_bytes) is not int
            or size_bytes < 0
            or type(sha256) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", sha256)
        ):
            raise RuntimeError("registered Qwen3 embedding venv manifest entry is invalid")
        expected_by_relative[relative_path] = (size_bytes, sha256)
    if list(expected_by_relative) != sorted(expected_by_relative):
        raise RuntimeError("registered Qwen3 embedding venv manifest ordering is invalid")
    actual_files: list[Path] = []
    observed_bytes = 0
    for path in sorted(venv_root.rglob("*"), key=lambda item: item.as_posix()):
        if path.is_symlink() or _is_windows_reparse_point(path):
            raise RuntimeError("registered Qwen3 embedding venv contains a link")
        if not path.is_file():
            continue
        resolved = Path(os.path.abspath(path))
        if resolved == manifest_path:
            continue
        actual_files.append(resolved)
        if len(actual_files) > max_entries:
            raise RuntimeError("registered Qwen3 embedding venv exceeds entry cap")
        observed_bytes += resolved.stat().st_size
        if observed_bytes > max_bytes:
            raise RuntimeError("registered Qwen3 embedding venv exceeds byte cap")
    actual_relative = tuple(path.relative_to(venv_root).as_posix() for path in actual_files)
    if actual_relative != tuple(expected_by_relative):
        raise RuntimeError("registered Qwen3 embedding venv file inventory is invalid")
    expected_by_path = {
        path: expected_by_relative[relative_path]
        for relative_path, path in zip(actual_relative, actual_files, strict=True)
    }
    try:
        with ThreadPoolExecutor(max_workers=8, thread_name_prefix="qwen3-venv") as executor:
            if not all(executor.map(_runtime_file_integrity_matches, expected_by_path.items())):
                raise RuntimeError("registered Qwen3 embedding venv file integrity is invalid")
    except OSError as exc:
        raise RuntimeError("registered Qwen3 embedding venv is unavailable") from exc
    return expected_by_path


def _runtime_file_integrity_matches(item: tuple[Path, tuple[int, str]]) -> bool:
    path, (expected_size, expected_sha256) = item
    return path.stat().st_size == expected_size and _sha256_file(path) == expected_sha256


def _validate_distribution_integrity(
    request: Mapping[str, object],
    *,
    venv_root: Path,
    site_packages: Path,
    venv_integrity: Mapping[Path, tuple[int, str]],
) -> tuple[dict[str, str], int, str]:
    observed_records: dict[str, str] = {}
    inventory_rows: list[tuple[str, str, str]] = []
    recorded_site_files: set[Path] = set()
    distribution_file_integrity: dict[Path, tuple[int, str]] = {}
    observed_names: set[str] = set()
    actual_site_files: set[Path] = set()
    expected_inventory = _validated_distribution_inventory(request["distribution_inventory"])
    expected_distributions = {
        name: (version, record_sha256) for name, version, record_sha256 in expected_inventory
    }
    for path in site_packages.rglob("*"):
        if path.is_symlink() or _is_windows_reparse_point(path):
            raise RuntimeError("registered Qwen3 embedding package tree contains a link")
        if not path.is_file():
            continue
        absolute_path = Path(os.path.abspath(path))
        if path.suffix.lower() in {".pyc", ".pth"} or path.name.lower() in {
            "sitecustomize.py",
            "usercustomize.py",
        }:
            raise RuntimeError(
                "registered Qwen3 embedding package tree is executable before import"
            )
        actual_site_files.add(absolute_path)
    try:
        distributions = tuple(importlib.metadata.distributions(path=[str(site_packages)]))
        if len(distributions) != request["distribution_count"]:
            raise RuntimeError("registered Qwen3 embedding distribution count is invalid")
        for distribution in distributions:
            distribution_name = _canonical_distribution_name(distribution.metadata.get("Name"))
            distribution_version = distribution.version
            if (
                distribution_name in observed_names
                or not distribution_version
                or distribution.files is None
            ):
                raise RuntimeError("registered Qwen3 embedding distribution is invalid")
            observed_names.add(distribution_name)
            record_entries = [
                entry
                for entry in distribution.files
                if entry.name == "RECORD" and ".dist-info" in entry.as_posix()
            ]
            if len(record_entries) != 1:
                raise RuntimeError("registered Qwen3 embedding distribution RECORD is invalid")
            record_path = Path(os.path.abspath(str(distribution.locate_file(record_entries[0]))))
            if (
                not record_path.is_relative_to(site_packages)
                or record_path not in actual_site_files
                or record_path.stat().st_size > 16 * 1024 * 1024
            ):
                raise RuntimeError("registered Qwen3 embedding distribution RECORD is invalid")
            record_integrity = venv_integrity.get(record_path)
            if record_integrity is None or record_integrity[0] != record_path.stat().st_size:
                raise RuntimeError("registered Qwen3 embedding distribution RECORD is invalid")
            distribution_file_integrity[record_path] = record_integrity
            record_sha256 = record_integrity[1]
            inventory_rows.append((distribution_name, distribution_version, record_sha256))
            approved_distribution = _APPROVED_DISTRIBUTIONS.get(distribution_name)
            requested_distribution = expected_distributions.get(distribution_name)
            if approved_distribution is None or requested_distribution != approved_distribution:
                raise RuntimeError("registered Qwen3 embedding distribution identity is invalid")
            expected_version, expected_record_sha256 = approved_distribution
            if distribution_name in {"sentence-transformers", "transformers", "torch"}:
                request_version_field = distribution_name.replace("-", "_") + "_version"
                request_record_field = distribution_name.replace("-", "_") + "_record_sha256"
                if (
                    request[request_version_field] != expected_version
                    or request[request_record_field] != expected_record_sha256
                    or distribution_version != expected_version
                    or record_sha256 != expected_record_sha256
                ):
                    raise RuntimeError(
                        "registered Qwen3 embedding distribution identity is invalid"
                    )
            if distribution_version != expected_version or record_sha256 != expected_record_sha256:
                raise RuntimeError("registered Qwen3 embedding distribution identity is invalid")
            observed_records[distribution_name] = record_sha256
            hashed_entries = 0
            for entry in distribution.files:
                file_hash = entry.hash
                if file_hash is None:
                    if entry != record_entries[0]:
                        raise RuntimeError(
                            "registered Qwen3 embedding distribution file hash is missing"
                        )
                    installed_record = Path(os.path.abspath(str(distribution.locate_file(entry))))
                    recorded_site_files.add(installed_record)
                    continue
                if file_hash.mode != "sha256":
                    raise RuntimeError("registered Qwen3 embedding distribution hash is invalid")
                installed_path = Path(os.path.abspath(str(distribution.locate_file(entry))))
                expected_size = entry.size
                if (
                    not installed_path.is_relative_to(venv_root)
                    or not installed_path.is_file()
                    or type(expected_size) is not int
                    or expected_size < 0
                    or installed_path.stat().st_size != expected_size
                ):
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                if not installed_path.is_relative_to(site_packages) and _path_has_link_component(
                    installed_path
                ):
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                verified_integrity = venv_integrity.get(installed_path)
                if verified_integrity is None:
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                verified_size, verified_sha256 = verified_integrity
                verified_wheel_hash = (
                    base64.urlsafe_b64encode(bytes.fromhex(verified_sha256))
                    .rstrip(b"=")
                    .decode("ascii")
                )
                if verified_size != expected_size or verified_wheel_hash != file_hash.value:
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                previous_integrity = distribution_file_integrity.setdefault(
                    installed_path,
                    verified_integrity,
                )
                if previous_integrity != verified_integrity:
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                if installed_path.is_relative_to(site_packages):
                    recorded_site_files.add(installed_path)
                hashed_entries += 1
            if hashed_entries == 0:
                raise RuntimeError("registered Qwen3 embedding distribution is empty")
    except (ImportError, importlib.metadata.PackageNotFoundError, OSError) as exc:
        raise RuntimeError("registered Qwen3 embedding distribution is unavailable") from exc
    if set(observed_records) != set(_APPROVED_DISTRIBUTIONS):
        raise RuntimeError("registered Qwen3 embedding required distributions are unavailable")
    inventory_rows.sort()
    inventory_sha256 = _sha256_text("\n".join("\0".join(row) for row in inventory_rows))
    if (
        len(inventory_rows) != _APPROVED_DISTRIBUTION_COUNT
        or tuple(inventory_rows) != expected_inventory
        or tuple(inventory_rows) != _APPROVED_DISTRIBUTION_INVENTORY
        or inventory_sha256 != request["distribution_inventory_sha256"]
        or inventory_sha256 != _APPROVED_DISTRIBUTION_INVENTORY_SHA256
    ):
        raise RuntimeError("registered Qwen3 embedding distribution inventory is invalid")
    if actual_site_files != recorded_site_files:
        raise RuntimeError("registered Qwen3 embedding package file inventory is invalid")
    try:
        with ThreadPoolExecutor(max_workers=8, thread_name_prefix="qwen3-distribution") as executor:
            if not all(
                executor.map(_runtime_file_integrity_matches, distribution_file_integrity.items())
            ):
                raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
    except OSError as exc:
        raise RuntimeError("registered Qwen3 embedding distribution is unavailable") from exc
    return observed_records, len(inventory_rows), inventory_sha256


def _activate_verified_site_packages(site_packages: Path) -> None:
    _assert_pre_site_isolation()
    sys.path.insert(0, str(site_packages))
    importlib.invalidate_caches()
    if "site" in sys.modules:
        raise RuntimeError("worker activated Python site unexpectedly")


def _run_model(
    model_root: Path,
    request: Mapping[str, object],
    *,
    distribution_record_sha256s: Mapping[str, str],
    distribution_count: int,
    distribution_inventory: Sequence[tuple[str, str, str]],
    distribution_inventory_sha256: str,
) -> dict[str, object]:
    try:
        sentence_transformers = importlib.import_module("sentence_transformers")
        torch = cast("_Torch", importlib.import_module("torch"))
        model_factory = cast(
            "_SentenceTransformerFactory",
            getattr(sentence_transformers, "SentenceTransformer"),
        )
        sentence_transformers_version = importlib.metadata.version("sentence-transformers")
        transformers_version = importlib.metadata.version("transformers")
        torch_version = importlib.metadata.version("torch")
    except (AttributeError, ImportError, importlib.metadata.PackageNotFoundError) as exc:
        raise RuntimeError("registered Qwen3 embedding runtime is unavailable") from exc
    gpu_visibility_blocked = os.environ.get("CUDA_VISIBLE_DEVICES") == ""
    cuda_available = torch.cuda.is_available()
    if not gpu_visibility_blocked or cuda_available:
        raise RuntimeError("registered Qwen3 embedding GPU isolation is invalid")
    model = model_factory(
        str(model_root),
        device="cpu",
        trust_remote_code=False,
        local_files_only=True,
    )
    model_device_before, parameter_devices_before = _observe_model_devices(model)
    items = cast("list[object]", request["items"])
    texts = [cast("str", cast("dict[str, object]", item)["text"]) for item in items]
    raw_vectors = model.encode(
        texts,
        batch_size=min(8, len(texts)),
        show_progress_bar=False,
        convert_to_numpy=True,
        normalize_embeddings=True,
    )
    model_device_after, parameter_devices_after = _observe_model_devices(model)
    if (
        model_device_before != model_device_after
        or parameter_devices_before != parameter_devices_after
    ):
        raise RuntimeError("registered Qwen3 embedding model device changed during inference")
    vectors = _normalize_vector_rows(raw_vectors, expected_count=len(texts))
    return {
        "vectors": vectors,
        "input_sha256": request["input_sha256"],
        "runtime_profile": {
            "provider_version": _PROVIDER_VERSION,
            "python_version": _python_version(),
            "runtime_python_sha256": _sha256_file(Path(sys.executable)),
            "sentence_transformers_version": sentence_transformers_version,
            "sentence_transformers_record_sha256": distribution_record_sha256s[
                "sentence-transformers"
            ],
            "transformers_version": transformers_version,
            "transformers_record_sha256": distribution_record_sha256s["transformers"],
            "torch_version": torch_version,
            "torch_record_sha256": distribution_record_sha256s["torch"],
            "base_runtime_manifest_sha256": _APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
            "base_runtime_integrity_verified": True,
            "venv_runtime_manifest_sha256": _APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
            "venv_runtime_integrity_verified": True,
            "distribution_count": distribution_count,
            "distribution_inventory": [
                {"name": name, "version": version, "record_sha256": record_sha256}
                for name, version, record_sha256 in distribution_inventory
            ],
            "distribution_inventory_sha256": distribution_inventory_sha256,
            "distribution_integrity_verified": True,
            "network_guard_installed_before_site": True,
            "python_network_guard_operational": True,
            "site_activation_disabled": True,
            "pth_files_absent": True,
            "third_party_bytecode_absent": True,
            "bytecode_writes_disabled": True,
            "execution_device": model_device_after,
            "observed_model_device": model_device_after,
            "observed_parameter_devices": list(parameter_devices_after),
            "gpu_visibility_blocked": gpu_visibility_blocked,
            "gpu_used": False,
            "cuda_available": cuda_available,
            "model_id": request["model_id"],
            "model_revision": request["model_revision"],
            "model_tree_sha256": request["model_tree_sha256"],
        },
    }


def _observe_model_devices(model: _SentenceTransformerModel) -> tuple[str, tuple[str, ...]]:
    model_device = _normalized_device_name(model.device)
    try:
        parameters = tuple(model.parameters())
    except (AttributeError, TypeError) as exc:
        raise RuntimeError("registered Qwen3 embedding model parameters are unavailable") from exc
    if not parameters:
        raise RuntimeError("registered Qwen3 embedding model parameters are unavailable")
    parameter_devices = tuple(
        sorted(
            {
                _normalized_device_name(getattr(parameter, "device", None))
                for parameter in parameters
            }
        )
    )
    if model_device != "cpu" or parameter_devices != ("cpu",):
        raise RuntimeError("registered Qwen3 embedding model is not executing on CPU")
    return model_device, parameter_devices


def _normalized_device_name(value: object) -> str:
    observed = str(value).strip().lower()
    if observed == "cpu":
        return observed
    if not observed or len(observed) > 64:
        raise RuntimeError("registered Qwen3 embedding model device is invalid")
    return observed


def _normalize_vector_rows(value: object, *, expected_count: int) -> list[dict[str, object]]:
    tolist = getattr(value, "tolist", None)
    raw_rows = cast("_ArrayResult", value).tolist() if callable(tolist) else value
    if not _is_exact_array(raw_rows) or len(raw_rows) != expected_count:
        raise RuntimeError("registered Qwen3 embedding output is invalid")
    output: list[dict[str, object]] = []
    for raw_row in raw_rows:
        if not _is_exact_array(raw_row) or len(raw_row) != _DIMENSIONS:
            raise RuntimeError("registered Qwen3 embedding vector is invalid")
        values: list[float] = []
        for raw_value in raw_row:
            if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
                raise RuntimeError("registered Qwen3 embedding vector is invalid")
            value_float = float(raw_value)
            if not math.isfinite(value_float):
                raise RuntimeError("registered Qwen3 embedding vector is invalid")
            values.append(round(value_float, 12))
        norm = math.sqrt(sum(item * item for item in values))
        if not math.isclose(norm, 1.0, rel_tol=0.0, abs_tol=1e-4):
            raise RuntimeError("registered Qwen3 embedding vector is not normalized")
        output.append(
            {
                "schema_version": 1,
                "dimensions": _DIMENSIONS,
                "values": values,
                "vector_sha256": _vector_sha256(values),
            }
        )
    return output


def _write_output(path: Path, payload: Mapping[str, object]) -> None:
    encoded = _canonical_json(payload)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    temporary.replace(path)


def _sha256_directory_tree(root: Path, *, max_entries: int, max_bytes: int) -> str:
    digest = hashlib.sha256()
    files: list[Path] = []
    observed_bytes = 0
    for path in sorted(root.rglob("*"), key=lambda item: item.as_posix()):
        if path.is_symlink() or _is_windows_reparse_point(path):
            raise RuntimeError("registered model tree contains a link")
        if not path.is_file():
            continue
        files.append(path)
        if len(files) > max_entries:
            raise RuntimeError("registered model tree exceeds entry cap")
        observed_bytes += path.stat().st_size
        if observed_bytes > max_bytes:
            raise RuntimeError("registered model tree exceeds byte cap")
    if not files:
        raise RuntimeError("registered model tree is empty")
    observed_bytes = 0
    for path in files:
        digest.update(path.relative_to(root).as_posix().encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                observed_bytes += len(chunk)
                if observed_bytes > max_bytes:
                    raise RuntimeError("registered model tree exceeds byte cap")
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def _path_has_link_component(path: Path) -> bool:
    current = path.expanduser()
    while True:
        if current.exists() and (current.is_symlink() or _is_windows_reparse_point(current)):
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _is_windows_reparse_point(path: Path) -> bool:
    if os.name != "nt":
        return False
    try:
        return bool(path.lstat().st_file_attributes & 0x400)
    except (AttributeError, OSError):
        return False


def _base_runtime_home_from_pyvenv(path: Path) -> Path:
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeError) as exc:
        raise RuntimeError("registered Qwen3 embedding pyvenv config is invalid") from exc
    home_values = [line.split("=", 1)[1].strip() for line in lines if line.startswith("home =")]
    if len(home_values) != 1:
        raise RuntimeError("registered Qwen3 embedding pyvenv config is invalid")
    home = Path(home_values[0]).expanduser()
    if not home.is_absolute() or _path_has_link_component(home):
        raise RuntimeError("registered Qwen3 embedding pyvenv config is invalid")
    resolved = home.resolve()
    if not resolved.is_dir():
        raise RuntimeError("registered Qwen3 embedding pyvenv config is invalid")
    return resolved


def _canonical_distribution_name(value: object) -> str:
    if not isinstance(value, str):
        raise RuntimeError("registered Qwen3 embedding distribution name is invalid")
    normalized = re.sub(r"[-_.]+", "-", value.strip().lower())
    if (
        not normalized
        or len(normalized) > 128
        or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", normalized)
    ):
        raise RuntimeError("registered Qwen3 embedding distribution name is invalid")
    return normalized


def _vector_sha256(values: Sequence[float]) -> str:
    return _sha256_json({"dimensions": _DIMENSIONS, "values": list(values)})


def _python_version() -> str:
    return ".".join(str(part) for part in sys.version_info[:3])


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _is_exact_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_array(value: object) -> TypeGuard[list[object]]:
    return type(value) is list


def _canonical_json(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _main() -> int:
    args = _parse_args()
    sys.addaudithook(_network_audit_hook)
    _assert_network_guard_operational()
    _assert_pre_site_isolation()
    request = _load_request(args.request_json, args.output_json)
    venv_root, site_packages = _validate_runtime_python_identity(request)
    venv_integrity = _validate_venv_runtime_integrity(request, venv_root=venv_root)
    (
        distribution_record_sha256s,
        distribution_count,
        distribution_inventory_sha256,
    ) = _validate_distribution_integrity(
        request,
        venv_root=venv_root,
        site_packages=site_packages,
        venv_integrity=venv_integrity,
    )
    _activate_verified_site_packages(site_packages)
    model_root = _validate_model_root(args.model_root, request)
    result = _run_model(
        model_root,
        request,
        distribution_record_sha256s=distribution_record_sha256s,
        distribution_count=distribution_count,
        distribution_inventory=_APPROVED_DISTRIBUTION_INVENTORY,
        distribution_inventory_sha256=distribution_inventory_sha256,
    )
    _write_output(args.output_json, result)
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())

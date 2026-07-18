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
import sys
from collections.abc import Mapping, Sequence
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
_APPROVED_DISTRIBUTIONS = {
    "sentence-transformers": (
        "5.6.0",
        "0c0d12c96d9271ecac1ac0d28575d609a0c1b79d90a81ebfbc0790869dafe914",
    ),
    "transformers": (
        "4.57.6",
        "c252b589839f27b8df5c12d7d489265fe420fcd429d00a74cc741f134f8e6e3b",
    ),
    "torch": (
        "2.13.0",
        "5bde1156b5b350b0ab3d3c5b72db4db79f96c0d93e5f513a901d2d427a188e63",
    ),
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
    def encode(
        self,
        sentences: list[str],
        *,
        batch_size: int,
        show_progress_bar: bool,
        convert_to_numpy: bool,
        normalize_embeddings: bool,
    ) -> object: ...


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


def _activate_runtime_site_after_guard() -> None:
    if (
        sys.flags.isolated != 1
        or sys.flags.no_site != 1
        or sys.flags.no_user_site != 1
        or not sys.flags.safe_path
        or "site" in sys.modules
    ):
        raise RuntimeError("worker did not start in pre-site isolated mode")
    import site

    site.main()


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
    revision = request["model_revision"]
    if (
        not isinstance(revision, str)
        or not revision
        or len(revision) > 256
        or any(character.isspace() for character in revision)
    ):
        raise RuntimeError("worker request is invalid")
    for name in ("model_tree_sha256", "input_sha256"):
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


def _validate_runtime_python_identity(request: Mapping[str, object]) -> None:
    executable = Path(sys.executable).resolve()
    if (
        _python_version() != request["python_version"]
        or _sha256_file(executable) != request["runtime_python_sha256"]
    ):
        raise RuntimeError("registered Qwen3 embedding Python runtime is invalid")


def _validate_distribution_integrity(request: Mapping[str, object]) -> dict[str, str]:
    runtime_root = Path(sys.prefix).resolve()
    observed_records: dict[str, str] = {}
    for distribution_name, (
        expected_version,
        expected_record_sha256,
    ) in _APPROVED_DISTRIBUTIONS.items():
        request_version_field = distribution_name.replace("-", "_") + "_version"
        request_record_field = distribution_name.replace("-", "_") + "_record_sha256"
        if (
            request[request_version_field] != expected_version
            or request[request_record_field] != expected_record_sha256
        ):
            raise RuntimeError("registered Qwen3 embedding distribution identity is invalid")
        try:
            distribution = importlib.metadata.distribution(distribution_name)
            if distribution.version != expected_version or distribution.files is None:
                raise RuntimeError("registered Qwen3 embedding distribution is invalid")
            record_entries = [
                entry
                for entry in distribution.files
                if entry.name == "RECORD" and ".dist-info" in entry.as_posix()
            ]
            if len(record_entries) != 1:
                raise RuntimeError("registered Qwen3 embedding distribution RECORD is invalid")
            record_path = Path(str(distribution.locate_file(record_entries[0]))).resolve()
            if (
                not record_path.is_relative_to(runtime_root)
                or _path_has_link_component(record_path)
                or not record_path.is_file()
                or _sha256_file(record_path) != expected_record_sha256
            ):
                raise RuntimeError("registered Qwen3 embedding distribution RECORD is invalid")
            hashed_entries = 0
            for entry in distribution.files:
                file_hash = entry.hash
                if file_hash is None:
                    continue
                if file_hash.mode != "sha256":
                    raise RuntimeError("registered Qwen3 embedding distribution hash is invalid")
                installed_path = Path(str(distribution.locate_file(entry))).resolve()
                if (
                    not installed_path.is_relative_to(runtime_root)
                    or _path_has_link_component(installed_path)
                    or not installed_path.is_file()
                ):
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                actual = (
                    base64.urlsafe_b64encode(bytes.fromhex(_sha256_file(installed_path)))
                    .rstrip(b"=")
                    .decode("ascii")
                )
                if actual != file_hash.value:
                    raise RuntimeError("registered Qwen3 embedding distribution file is invalid")
                hashed_entries += 1
            if hashed_entries == 0:
                raise RuntimeError("registered Qwen3 embedding distribution is empty")
        except (ImportError, importlib.metadata.PackageNotFoundError, OSError) as exc:
            raise RuntimeError("registered Qwen3 embedding distribution is unavailable") from exc
        observed_records[distribution_name] = expected_record_sha256
    return observed_records


def _run_model(
    model_root: Path,
    request: Mapping[str, object],
    *,
    distribution_record_sha256s: Mapping[str, str],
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
    cuda_available = torch.cuda.is_available()
    model = model_factory(
        str(model_root),
        device="cpu",
        trust_remote_code=False,
        local_files_only=True,
    )
    items = cast("list[object]", request["items"])
    texts = [cast("str", cast("dict[str, object]", item)["text"]) for item in items]
    raw_vectors = model.encode(
        texts,
        batch_size=min(8, len(texts)),
        show_progress_bar=False,
        convert_to_numpy=True,
        normalize_embeddings=True,
    )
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
            "distribution_integrity_verified": True,
            "network_guard_installed_before_site": True,
            "python_network_guard_operational": True,
            "execution_device": "cpu",
            "gpu_used": False,
            "cuda_available": cuda_available,
            "model_id": request["model_id"],
            "model_revision": request["model_revision"],
            "model_tree_sha256": request["model_tree_sha256"],
        },
    }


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
    request = _load_request(args.request_json, args.output_json)
    _validate_runtime_python_identity(request)
    _activate_runtime_site_after_guard()
    distribution_record_sha256s = _validate_distribution_integrity(request)
    model_root = _validate_model_root(args.model_root, request)
    result = _run_model(
        model_root,
        request,
        distribution_record_sha256s=distribution_record_sha256s,
    )
    _write_output(args.output_json, result)
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())

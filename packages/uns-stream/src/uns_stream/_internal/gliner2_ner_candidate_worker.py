"""Isolated offline worker for the P5-G06 local GLiNER2 candidate adapter."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import importlib.metadata
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, TypeGuard, cast

_PROVIDER_VERSION = "1"
_MODEL_ID = "fastino/gliner2-multi-v1"
_PROVIDER_PROFILE = "gliner2-multi-local"
_LOCAL_SOCKET_AUDIT_EVENTS = frozenset({"socket.gethostname"})
_REQUEST_FIELDS = frozenset(
    {
        "schema_version",
        "text",
        "text_sha256",
        "schema",
        "schema_sha256",
        "threshold",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "max_entities",
        "max_model_tree_entries",
        "max_model_tree_bytes",
    }
)
_ENTITY_TYPES = frozenset(
    {
        "person",
        "organization",
        "location",
        "date",
        "money",
        "invoice_number",
        "tax_id",
        "contract_party",
        "email",
        "phone",
        "address",
        "product",
        "policy_name",
        "custom_entity",
    }
)


class _Extractor(Protocol):
    def extract_entities(
        self,
        text: str,
        schema: Mapping[str, str],
        *,
        threshold: float,
        include_confidence: bool,
        include_spans: bool,
    ) -> object: ...


class _Gliner2Class(Protocol):
    @classmethod
    def from_pretrained(
        cls,
        model_root: str,
        *,
        map_location: str,
    ) -> _Extractor: ...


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
    if request["schema_version"] != 1:
        raise RuntimeError("worker request is invalid")
    text = request["text"]
    if not isinstance(text, str) or not text or len(text) > 16_384:
        raise RuntimeError("worker request is invalid")
    if len(text.encode("utf-8")) > 65_536 or request["text_sha256"] != _sha256_text(text):
        raise RuntimeError("worker request is invalid")
    if request["provider_profile"] != _PROVIDER_PROFILE or request["model_id"] != _MODEL_ID:
        raise RuntimeError("worker request is invalid")
    for name in ("text_sha256", "schema_sha256", "model_tree_sha256"):
        value = request[name]
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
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
    threshold = request["threshold"]
    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not 0 < float(threshold) <= 1
    ):
        raise RuntimeError("worker request is invalid")
    for name, upper in (
        ("max_entities", 20_000),
        ("max_model_tree_entries", 1_000_000),
        ("max_model_tree_bytes", 1024 * 1024 * 1024 * 1024),
    ):
        value = request[name]
        if type(value) is not int or not 1 <= value <= upper:
            raise RuntimeError("worker request is invalid")
    raw_schema = request["schema"]
    if not _is_exact_array(raw_schema) or not 1 <= len(raw_schema) <= 14:
        raise RuntimeError("worker request is invalid")
    observed: set[str] = set()
    normalized_schema: list[dict[str, str]] = []
    for raw_item in raw_schema:
        if not _is_exact_object(raw_item) or set(raw_item) != {"entity_type", "description"}:
            raise RuntimeError("worker request is invalid")
        entity_type = raw_item["entity_type"]
        description = raw_item["description"]
        if (
            entity_type not in _ENTITY_TYPES
            or not isinstance(description, str)
            or not description
            or len(description) > 256
            or cast("str", entity_type) in observed
        ):
            raise RuntimeError("worker request is invalid")
        observed.add(cast("str", entity_type))
        normalized_schema.append(
            {"entity_type": cast("str", entity_type), "description": description}
        )
    if request["schema_sha256"] != _sha256_json(normalized_schema):
        raise RuntimeError("worker schema hash is invalid")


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


def _run_model(model_root: Path, request: Mapping[str, object]) -> dict[str, object]:
    try:
        module = importlib.import_module("gliner2")
        gliner2_class = cast("type[_Gliner2Class]", getattr(module, "GLiNER2"))
        gliner2_version = importlib.metadata.version("gliner2")
        transformers_version = importlib.metadata.version("transformers")
        torch_version = importlib.metadata.version("torch")
    except (AttributeError, ImportError, importlib.metadata.PackageNotFoundError) as exc:
        raise RuntimeError("registered GLiNER2 runtime is unavailable") from exc
    extractor = gliner2_class.from_pretrained(str(model_root), map_location="cpu")
    raw_schema = cast("list[object]", request["schema"])
    schema = {
        cast("str", cast("dict[str, object]", item)["entity_type"]): cast(
            "str", cast("dict[str, object]", item)["description"]
        )
        for item in raw_schema
    }
    raw_result = extractor.extract_entities(
        cast("str", request["text"]),
        schema,
        threshold=float(cast("float", request["threshold"])),
        include_confidence=True,
        include_spans=True,
    )
    entities = _normalize_entities(
        raw_result,
        source_text=cast("str", request["text"]),
        allowed_types=frozenset(schema),
        max_entities=cast("int", request["max_entities"]),
    )
    raw_identity = {"entities": entities}
    return {
        "entities": entities,
        "raw_output_sha256": _sha256_json(raw_identity),
        "input_sha256": request["text_sha256"],
        "schema_sha256": request["schema_sha256"],
        "threshold": request["threshold"],
        "runtime_profile": {
            "provider_version": _PROVIDER_VERSION,
            "gliner2_version": gliner2_version,
            "transformers_version": transformers_version,
            "torch_version": torch_version,
            "network_guard_installed_before_site": True,
            "python_network_guard_operational": True,
            "cuda_runtime_operational": False,
            "model_id": request["model_id"],
            "model_revision": request["model_revision"],
            "model_tree_sha256": request["model_tree_sha256"],
        },
    }


def _normalize_entities(
    raw_result: object,
    *,
    source_text: str,
    allowed_types: frozenset[str],
    max_entities: int,
) -> list[dict[str, object]]:
    if not isinstance(raw_result, Mapping):
        raise RuntimeError("registered GLiNER2 output is invalid")
    raw_entities = cast("Mapping[object, object]", raw_result).get("entities")
    if not isinstance(raw_entities, Mapping):
        raise RuntimeError("registered GLiNER2 output is invalid")
    output: list[dict[str, object]] = []
    observed: set[tuple[int, int, str, str]] = set()
    for raw_type, raw_items in cast("Mapping[object, object]", raw_entities).items():
        if not isinstance(raw_type, str) or raw_type not in allowed_types:
            raise RuntimeError("registered GLiNER2 output entity type is invalid")
        if not isinstance(raw_items, list):
            raise RuntimeError("registered GLiNER2 output entities are invalid")
        for raw_item in cast("list[object]", raw_items):
            if not isinstance(raw_item, Mapping):
                raise RuntimeError("registered GLiNER2 output entity is invalid")
            item = cast("Mapping[object, object]", raw_item)
            if set(item) != {"text", "confidence", "start", "end"}:
                raise RuntimeError("registered GLiNER2 output entity is invalid")
            text = item["text"]
            start = item["start"]
            end = item["end"]
            confidence = item["confidence"]
            if (
                not isinstance(text, str)
                or not text
                or type(start) is not int
                or type(end) is not int
                or not 0 <= start < end <= len(source_text)
                or source_text[start:end] != text
                or isinstance(confidence, bool)
                or not isinstance(confidence, (int, float))
                or not 0 <= float(confidence) <= 1
            ):
                raise RuntimeError("registered GLiNER2 output span is invalid")
            key = (start, end, raw_type, text)
            if key in observed:
                raise RuntimeError("registered GLiNER2 output contains duplicate spans")
            observed.add(key)
            output.append(
                {
                    "entity_type": raw_type,
                    "text": text,
                    "start": start,
                    "end": end,
                    "confidence": float(confidence),
                }
            )
            if len(output) > max_entities:
                raise RuntimeError("registered GLiNER2 output exceeds entity cap")
    return sorted(
        output,
        key=lambda item: (
            cast("int", item["start"]),
            cast("int", item["end"]),
            cast("str", item["entity_type"]),
            cast("str", item["text"]),
        ),
    )


def _write_output(path: Path, payload: Mapping[str, object]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ),
        encoding="utf-8",
    )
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


def main() -> int:
    args = _parse_args()
    sys.addaudithook(_network_audit_hook)
    _assert_network_guard_operational()
    request = _load_request(args.request_json, args.output_json)
    model_root = _validate_model_root(args.model_root, request)
    _activate_runtime_site_after_guard()
    payload = _run_model(model_root, request)
    _write_output(args.output_json, payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

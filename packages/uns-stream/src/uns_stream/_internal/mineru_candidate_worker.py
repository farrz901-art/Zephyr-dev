"""Isolated stdlib entrypoint for the registered local MinerU candidate."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import importlib.metadata
import ipaddress
import json
import os
import sys
from pathlib import Path
from typing import Mapping, Protocol, cast

_REQUIRED_VERSION = "3.4.0"
_REQUIRED_LMDEPLOY_VERSION = "0.11.1"
_REQUIRED_TORCH_VERSION = "2.8.0+cu128"
_REQUIRED_TORCHVISION_VERSION = "0.23.0+cu128"
_REQUIRED_TORCH_CUDA_BUILD_VERSION = "12.8"
_REQUIRED_CUDA_TOOLKIT_VERSION = "11.8.0"
_ALLOWED_MEDIA_TYPES = {"application/pdf", "image/jpeg", "image/png"}
_START_TOKEN = b"ZEPHYR_MINERU_START_V1\n"


class _DoParse(Protocol):
    def __call__(
        self,
        *,
        output_dir: str,
        pdf_file_names: list[str],
        pdf_bytes_list: list[bytes],
        p_lang_list: list[str],
        backend: str,
        parse_method: str,
        formula_enable: bool,
        table_enable: bool,
        server_url: None,
        f_draw_layout_bbox: bool,
        f_draw_span_bbox: bool,
        f_dump_md: bool,
        f_dump_middle_json: bool,
        f_dump_model_output: bool,
        f_dump_orig_pdf: bool,
        f_dump_content_list: bool,
        start_page_id: int,
        end_page_id: int,
        image_analysis: bool,
        client_side_output_generation: bool,
    ) -> None: ...


class _TorchCuda(Protocol):
    def is_available(self) -> bool: ...

    def device_count(self) -> int: ...

    def current_device(self) -> int: ...

    def get_device_capability(self, device: int) -> tuple[int, int]: ...

    def get_device_name(self, device: int) -> str: ...

    def synchronize(self, device: int) -> None: ...


class _TorchVersion(Protocol):
    cuda: str | None


class _TorchModule(Protocol):
    cuda: _TorchCuda
    version: _TorchVersion


def _is_loopback_host(value: object) -> bool:
    if isinstance(value, bytes):
        try:
            value = value.decode("ascii")
        except UnicodeDecodeError:
            return False
    if not isinstance(value, str):
        return False
    if value.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return False


def _network_audit_hook(event: str, args: tuple[object, ...]) -> None:
    if event in {"socket.getaddrinfo", "socket.gethostbyaddr", "socket.gethostbyname"}:
        host = args[0] if args else None
        if not _is_loopback_host(host):
            raise RuntimeError("external network authority is not granted to the MinerU worker")
        return
    if event == "socket.getnameinfo":
        address = args[0] if args else None
        host = cast("tuple[object, ...]", address)[0] if isinstance(address, tuple) else None
        if not _is_loopback_host(host):
            raise RuntimeError("external network authority is not granted to the MinerU worker")
        return
    if event not in {"socket.connect", "socket.sendto"} or not args:
        return
    address = args[-1]
    if isinstance(address, tuple) and address:
        host = cast("tuple[object, ...]", address)[0]
        if _is_loopback_host(host):
            return
    elif isinstance(address, str) and (address.startswith("\\\\.\\pipe\\") or ":" not in address):
        return
    raise RuntimeError("external network authority is not granted to the MinerU worker")


def _install_network_guard() -> None:
    sys.addaudithook(_network_audit_hook)


def _activate_registered_runtime_site_packages() -> None:
    raw_runtime_root = os.environ.get("VIRTUAL_ENV")
    if not raw_runtime_root:
        raise RuntimeError("registered MinerU runtime environment is unavailable")
    runtime_root = Path(raw_runtime_root)
    if not runtime_root.is_absolute() or not runtime_root.is_dir() or runtime_root.is_symlink():
        raise RuntimeError("registered MinerU runtime environment is unavailable")
    if os.name == "nt":
        site_packages = runtime_root / "Lib" / "site-packages"
    else:
        version = f"python{sys.version_info.major}.{sys.version_info.minor}"
        site_packages = runtime_root / "lib" / version / "site-packages"
    if not site_packages.is_dir() or site_packages.is_symlink():
        raise RuntimeError("registered MinerU runtime site-packages is unavailable")
    resolved_runtime_root = runtime_root.resolve()
    resolved_site_packages = site_packages.resolve()
    if not resolved_site_packages.is_relative_to(resolved_runtime_root):
        raise RuntimeError("registered MinerU runtime site-packages is unavailable")
    sys.path.append(str(resolved_site_packages))


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--result-path", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--media-type")
    parser.add_argument("--start-page", type=int, default=0)
    parser.add_argument("--end-page-exclusive", type=int, default=1)
    parser.add_argument("--max-input-bytes", type=int, default=1)
    parser.add_argument("--max-pages", type=int, default=1)
    parser.add_argument("--max-blocks", type=int, default=1)
    parser.add_argument("--max-text-chars", type=int, default=1)
    parser.add_argument("--max-output-bytes", type=int, required=True)
    return parser.parse_args()


def _read_bounded_stdin(max_input_bytes: int) -> bytes:
    if max_input_bytes <= 0:
        raise ValueError("max_input_bytes must be positive")
    value = sys.stdin.buffer.read(max_input_bytes + 1)
    if len(value) > max_input_bytes:
        raise ValueError("input exceeds max_input_bytes")
    return value


def _write_result(path: Path, payload: Mapping[str, object], *, max_output_bytes: int) -> None:
    encoded = (json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    if len(encoded) > max_output_bytes:
        fallback = {"ok": False, "error_type": "OutputLimitExceeded"}
        encoded = (json.dumps(fallback, sort_keys=True) + "\n").encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encoded)


def _runtime_profile() -> dict[str, object]:
    observed_versions = {
        "provider_version": importlib.metadata.version("mineru"),
        "inference_engine_version": importlib.metadata.version("lmdeploy"),
        "torch_version": importlib.metadata.version("torch"),
        "torchvision_version": importlib.metadata.version("torchvision"),
    }
    expected_versions = {
        "provider_version": _REQUIRED_VERSION,
        "inference_engine_version": _REQUIRED_LMDEPLOY_VERSION,
        "torch_version": _REQUIRED_TORCH_VERSION,
        "torchvision_version": _REQUIRED_TORCHVISION_VERSION,
    }
    if observed_versions != expected_versions:
        raise RuntimeError("registered MinerU runtime versions are unavailable")

    try:
        mineru_common = importlib.import_module("mineru.cli.common")
        importlib.import_module("lmdeploy")
        importlib.import_module("lmdeploy.turbomind")
        importlib.import_module("torchvision")
        torch = cast("_TorchModule", importlib.import_module("torch"))
    except (ImportError, OSError) as exc:
        raise RuntimeError("registered MinerU runtime modules are unavailable") from exc
    if not callable(getattr(mineru_common, "do_parse", None)):
        raise RuntimeError("registered MinerU parser entrypoint is unavailable")
    torch_cuda_build_version = torch.version.cuda
    cuda_toolkit_version = _cuda_toolkit_version()
    cuda_available = torch.cuda.is_available()
    cuda_device_count = torch.cuda.device_count() if cuda_available else 0
    if (
        torch_cuda_build_version != _REQUIRED_TORCH_CUDA_BUILD_VERSION
        or not cuda_available
        or cuda_device_count < 1
    ):
        raise RuntimeError("registered MinerU CUDA runtime is unavailable")
    cuda_device_index = torch.cuda.current_device()
    if not 0 <= cuda_device_index < cuda_device_count:
        raise RuntimeError("registered MinerU CUDA device selection is invalid")
    cuda_device_name = torch.cuda.get_device_name(cuda_device_index)
    cuda_device_capability = torch.cuda.get_device_capability(cuda_device_index)
    if not 1 <= len(cuda_device_name) <= 128:
        raise RuntimeError("registered MinerU CUDA device identity is invalid")
    if len(cuda_device_capability) != 2 or any(
        type(part) is not int or not 0 <= part <= 99 for part in cuda_device_capability
    ):
        raise RuntimeError("registered MinerU CUDA device capability is invalid")
    torch.cuda.synchronize(cuda_device_index)
    return {
        **observed_versions,
        "inference_engine": "lmdeploy",
        "torch_cuda_build_version": torch_cuda_build_version,
        "cuda_toolkit_version": cuda_toolkit_version,
        "cuda_runtime_operational": True,
        "cuda_device_count": cuda_device_count,
        "cuda_device_index": cuda_device_index,
        "cuda_device_name": cuda_device_name,
        "cuda_device_capability": list(cuda_device_capability),
    }


def _cuda_toolkit_version() -> str:
    raw_root = os.environ.get("CUDA_PATH")
    if not raw_root:
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable")
    root = Path(raw_root)
    if not root.is_absolute():
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable")
    try:
        decoded: object = json.loads((root / "version.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable") from exc
    if not isinstance(decoded, dict):
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable")
    cuda = cast("dict[object, object]", decoded).get("cuda")
    if not isinstance(cuda, dict):
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable")
    version = cast("dict[object, object]", cuda).get("version")
    if version != _REQUIRED_CUDA_TOOLKIT_VERSION:
        raise RuntimeError("registered MinerU CUDA toolkit is unavailable")
    return _REQUIRED_CUDA_TOOLKIT_VERSION


def _validate_runtime_args(args: argparse.Namespace) -> None:
    if args.work_dir is None or not isinstance(args.media_type, str):
        raise ValueError("worker input arguments are incomplete")
    if args.media_type not in _ALLOWED_MEDIA_TYPES:
        raise ValueError("media type is not registered")
    for field in ("max_pages", "max_blocks", "max_text_chars", "max_output_bytes"):
        value = getattr(args, field)
        if type(value) is not int or value <= 0:
            raise ValueError(f"{field} must be positive")
    if (
        args.start_page < 0
        or args.end_page_exclusive <= args.start_page
        or args.end_page_exclusive - args.start_page > args.max_pages
    ):
        raise ValueError("page window is invalid")
    if os.environ.get("MINERU_MODEL_SOURCE") != "local":
        raise RuntimeError("MinerU model source must be local")
    config_path = os.environ.get("MINERU_TOOLS_CONFIG_JSON")
    if not config_path or not Path(config_path).is_absolute():
        raise RuntimeError("MinerU config path must be explicit and absolute")


def _run_mineru(args: argparse.Namespace, document_bytes: bytes) -> list[list[object]]:
    module = importlib.import_module("mineru.cli.common")
    do_parse = cast("_DoParse", getattr(module, "do_parse"))

    work_dir = cast("Path", args.work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    do_parse(
        output_dir=str(work_dir),
        pdf_file_names=["document"],
        pdf_bytes_list=[document_bytes],
        p_lang_list=["ch"],
        backend="vlm-engine",
        parse_method="ocr",
        formula_enable=True,
        table_enable=True,
        server_url=None,
        f_draw_layout_bbox=False,
        f_draw_span_bbox=False,
        f_dump_md=False,
        f_dump_middle_json=False,
        f_dump_model_output=False,
        f_dump_orig_pdf=False,
        f_dump_content_list=True,
        start_page_id=args.start_page,
        end_page_id=args.end_page_exclusive - 1,
        image_analysis=False,
        client_side_output_generation=False,
    )
    matches = sorted(work_dir.rglob("document_content_list_v2.json"))
    if len(matches) != 1:
        raise RuntimeError("MinerU content-list output is unavailable")
    if matches[0].stat().st_size > args.max_output_bytes:
        raise ValueError("MinerU content-list output exceeds max_output_bytes")
    decoded: object = json.loads(matches[0].read_text(encoding="utf-8"))
    if not isinstance(decoded, list):
        raise RuntimeError("MinerU content-list output is invalid")
    pages: list[list[object]] = []
    for page in cast("list[object]", decoded):
        if not isinstance(page, list):
            raise RuntimeError("MinerU content-list page is invalid")
        pages.append(cast("list[object]", page))
    return pages


def _normalize_pages(
    pages: list[list[object]],
    *,
    page_offset: int,
    max_blocks: int,
    max_text_chars: int,
) -> list[dict[str, object]]:
    blocks: list[dict[str, object]] = []
    total_text_chars = 0
    for local_page_index, page in enumerate(pages):
        for raw_item in page:
            if len(blocks) >= max_blocks:
                raise ValueError("MinerU output exceeds max_blocks")
            if not isinstance(raw_item, dict):
                raise ValueError("MinerU content item is invalid")
            item = cast("dict[object, object]", raw_item)
            block_kind = item.get("type")
            if not isinstance(block_kind, str) or not block_kind:
                raise ValueError("MinerU content type is invalid")
            normalized_kind = _normalize_kind(block_kind)
            text = _content_text(item.get("content"))
            total_text_chars += len(text)
            if total_text_chars > max_text_chars:
                raise ValueError("MinerU output exceeds max_text_chars")
            blocks.append(
                {
                    "block_index": len(blocks),
                    "page_index": page_offset + local_page_index,
                    "block_kind": normalized_kind,
                    "text": text,
                    "bbox": _normalize_bbox(item.get("bbox")),
                    "exact_content_status": "unverified_exact_content",
                }
            )
    return blocks


def _normalize_kind(value: str) -> str:
    normalized = "".join(character if character.isalnum() else "_" for character in value.lower())
    normalized = normalized.strip("_")[:64]
    return normalized or "unknown"


def _content_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _normalize_bbox(value: object) -> list[float] | None:
    if value is None:
        return None
    if not isinstance(value, list):
        raise ValueError("MinerU bbox is invalid")
    typed_value = cast("list[object]", value)
    if len(typed_value) != 4:
        raise ValueError("MinerU bbox is invalid")
    result: list[float] = []
    for coordinate in typed_value:
        if isinstance(coordinate, bool) or not isinstance(coordinate, (int, float)):
            raise ValueError("MinerU bbox coordinate is invalid")
        numeric = float(coordinate)
        if 0.0 <= numeric <= 1.0:
            numeric *= 1000.0
        if not 0.0 <= numeric <= 1000.0:
            raise ValueError("MinerU bbox coordinate is outside the accepted range")
        result.append(numeric)
    if result[2] < result[0] or result[3] < result[1]:
        raise ValueError("MinerU bbox order is invalid")
    return result


def _sha256_json(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def main() -> int:
    args = _parse_args()
    try:
        _await_parent_start()
        _install_network_guard()
        _activate_registered_runtime_site_packages()
        runtime_profile = _runtime_profile()
        if args.probe:
            payload: dict[str, object] = {
                "ok": True,
                "provider_version": runtime_profile["provider_version"],
                "runtime_profile": runtime_profile,
            }
        else:
            _validate_runtime_args(args)
            document_bytes = _read_bounded_stdin(args.max_input_bytes)
            pages = _run_mineru(args, document_bytes)
            if len(pages) > args.max_pages:
                raise ValueError("MinerU output exceeds max_pages")
            blocks = _normalize_pages(
                pages,
                page_offset=args.start_page,
                max_blocks=args.max_blocks,
                max_text_chars=args.max_text_chars,
            )
            payload = {
                "ok": True,
                "provider_version": runtime_profile["provider_version"],
                "runtime_profile": runtime_profile,
                "page_count": len(pages),
                "blocks": blocks,
                "raw_output_sha256": _sha256_json(pages),
            }
    except Exception as exc:
        payload = {"ok": False, "error_type": type(exc).__name__}
    _write_result(args.result_path, payload, max_output_bytes=args.max_output_bytes)
    return 0 if payload.get("ok") is True else 2


def _await_parent_start() -> None:
    if sys.stdin.buffer.read(len(_START_TOKEN)) != _START_TOKEN:
        raise RuntimeError("MinerU worker start authority is unavailable")


if __name__ == "__main__":
    raise SystemExit(main())

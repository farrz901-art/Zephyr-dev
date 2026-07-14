"""Isolated PP-OCRv5 worker used by the candidate adapter."""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import socket
import sys
import tempfile
from importlib import import_module
from pathlib import Path
from typing import Mapping, Protocol, Sequence, cast


class _Result(Protocol):
    @property
    def json(self) -> object: ...


class _Pipeline(Protocol):
    def predict(self, value: object, **kwargs: object) -> Sequence[_Result]: ...


class _PipelineFactory(Protocol):
    def __call__(self, **kwargs: object) -> _Pipeline: ...


def _blocked_network(*args: object, **kwargs: object) -> object:
    del args, kwargs
    raise OSError("network access is disabled for the PP-OCRv5 worker")


def _install_network_guard() -> None:
    setattr(socket, "create_connection", _blocked_network)
    setattr(socket, "getaddrinfo", _blocked_network)
    setattr(socket, "socket", _blocked_network)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--detection-model-dir", required=True)
    parser.add_argument("--recognition-model-dir", required=True)
    parser.add_argument("--temp-root", required=True)
    parser.add_argument("--result-path", required=True)
    parser.add_argument("--max-input-bytes", required=True, type=int)
    parser.add_argument("--max-blocks", required=True, type=int)
    parser.add_argument("--max-text-chars", required=True, type=int)
    parser.add_argument("--max-output-bytes", required=True, type=int)
    return parser.parse_args()


def _json_result(result: _Result) -> Mapping[str, object]:
    value = result.json
    if not isinstance(value, dict):
        raise ValueError("PaddleOCR result.json must be an object")
    payload = cast("dict[object, object]", value)
    nested = payload.get("res", payload)
    if not isinstance(nested, dict):
        raise ValueError("PaddleOCR result payload is invalid")
    mapping = cast("dict[object, object]", nested)
    return {str(key): item for key, item in mapping.items()}


def _as_list(value: object, field: str) -> list[object]:
    if isinstance(value, list):
        return cast("list[object]", value)
    tolist = getattr(value, "tolist", None)
    if callable(tolist):
        converted: object = tolist()
        if isinstance(converted, list):
            return cast("list[object]", converted)
    raise ValueError(f"PaddleOCR {field} is invalid")


def _normalize_blocks(
    payloads: Sequence[Mapping[str, object]],
    *,
    max_blocks: int,
    max_text_chars: int,
) -> list[object]:
    blocks: list[tuple[int, int, str, float, list[object]]] = []
    text_chars = 0
    for payload in payloads:
        texts = _as_list(payload.get("rec_texts"), "rec_texts")
        scores = _as_list(payload.get("rec_scores"), "rec_scores")
        polygons = _as_list(payload.get("rec_polys"), "rec_polys")
        if not (len(texts) == len(scores) == len(polygons)):
            raise ValueError("PaddleOCR block arrays have inconsistent lengths")
        for text, score, polygon in zip(texts, scores, polygons, strict=True):
            if (
                not isinstance(text, str)
                or isinstance(score, bool)
                or not isinstance(score, (int, float))
                or not math.isfinite(float(score))
                or not 0.0 <= float(score) <= 1.0
            ):
                raise ValueError("PaddleOCR block value is invalid")
            if len(blocks) >= max_blocks:
                raise ValueError("PaddleOCR output exceeds max_blocks")
            text_chars += len(text)
            if text_chars > max_text_chars:
                raise ValueError("PaddleOCR output exceeds max_text_chars")
            points = _as_list(polygon, "rec_polys item")
            normalized_points: list[object] = []
            for point in points:
                coordinates = _as_list(point, "rec_polys point")
                if len(coordinates) != 2:
                    raise ValueError("PaddleOCR polygon point is invalid")
                x, y = coordinates
                if isinstance(x, bool) or not isinstance(x, (int, float)):
                    raise ValueError("PaddleOCR polygon x is invalid")
                if isinstance(y, bool) or not isinstance(y, (int, float)):
                    raise ValueError("PaddleOCR polygon y is invalid")
                if not math.isfinite(float(x)) or not math.isfinite(float(y)):
                    raise ValueError("PaddleOCR polygon coordinate is invalid")
                normalized_points.append([int(round(x)), int(round(y))])
            if len(normalized_points) != 4:
                raise ValueError("PaddleOCR polygon must contain four points")
            xs = [cast("list[int]", point)[0] for point in normalized_points]
            ys = [cast("list[int]", point)[1] for point in normalized_points]
            blocks.append((min(ys), min(xs), text, round(float(score), 6), normalized_points))
    blocks.sort(
        key=lambda item: (
            item[0],
            item[1],
            item[2],
            item[3],
            json.dumps(item[4], separators=(",", ":")),
        )
    )
    return [
        {"text": text, "confidence": score, "polygon": polygon}
        for _, _, text, score, polygon in blocks
    ]


def _image_suffix(image_bytes: bytes) -> str:
    if image_bytes.startswith(b"\xff\xd8"):
        return ".jpg"
    return ".png"


def _write_result(path: Path, payload: Mapping[str, object], *, max_output_bytes: int) -> None:
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")
    if len(encoded) > max_output_bytes:
        encoded = b'{"ok":false,"error_type":"WorkerOutputLimitError"}'
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_bytes(encoded)
    tmp_path.replace(path)


def main() -> int:
    args = _parse_args()
    max_input_bytes = cast("int", args.max_input_bytes)
    max_blocks = cast("int", args.max_blocks)
    max_text_chars = cast("int", args.max_text_chars)
    max_output_bytes = cast("int", args.max_output_bytes)
    if min(max_input_bytes, max_blocks, max_text_chars, max_output_bytes) <= 0:
        return 2
    result_path = Path(cast("str", args.result_path)).expanduser().resolve()
    image_bytes = sys.stdin.buffer.read(max_input_bytes + 1)
    if len(image_bytes) > max_input_bytes:
        _write_result(
            result_path,
            {"ok": False, "error_type": "WorkerInputLimitError"},
            max_output_bytes=max_output_bytes,
        )
        return 2
    temp_root = Path(cast("str", args.temp_root)).expanduser().resolve()
    temp_root.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=temp_root,
        prefix="p5-g02-input-",
        suffix=_image_suffix(image_bytes),
        delete=False,
    ) as handle:
        handle.write(image_bytes)
        input_path = Path(handle.name)
    try:
        _install_network_guard()
        with contextlib.redirect_stdout(sys.stderr):
            module = import_module("paddleocr")
            factory_value = getattr(module, "PaddleOCR", None)
            if not callable(factory_value):
                raise RuntimeError("PaddleOCR factory is unavailable")
            factory = cast("_PipelineFactory", factory_value)
            pipeline = factory(
                text_detection_model_name="PP-OCRv5_server_det",
                text_detection_model_dir=cast("str", args.detection_model_dir),
                text_recognition_model_name="PP-OCRv5_server_rec",
                text_recognition_model_dir=cast("str", args.recognition_model_dir),
                use_doc_orientation_classify=False,
                use_doc_unwarping=False,
                use_textline_orientation=False,
                device="cpu",
                enable_hpi=False,
                enable_mkldnn=False,
            )
            results = pipeline.predict(
                str(input_path),
                use_doc_orientation_classify=False,
                use_doc_unwarping=False,
                use_textline_orientation=False,
            )
            payloads = [_json_result(result) for result in results]
            blocks = _normalize_blocks(
                payloads,
                max_blocks=max_blocks,
                max_text_chars=max_text_chars,
            )
        _write_result(
            result_path,
            {"ok": True, "blocks": blocks},
            max_output_bytes=max_output_bytes,
        )
        return 0
    except Exception as exc:
        failure = {"ok": False, "error_type": type(exc).__name__}
        _write_result(result_path, failure, max_output_bytes=max_output_bytes)
        return 2
    finally:
        input_path.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import argparse
import io
import json
import random
import shutil
from pathlib import Path
from typing import Final

from PIL import Image, ImageDraw, ImageEnhance, ImageFilter, ImageFont

from zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus import (
    ChineseSyntheticCorpusValidationError,
    ChineseSyntheticRenderRequest,
    build_chinese_synthetic_public_receipt_v1,
    compare_chinese_synthetic_corpus_runs_v1,
    construct_chinese_synthetic_corpus_v1,
    expected_chinese_synthetic_corpus_path_v1,
    load_chinese_synthetic_public_receipt_v1,
    resolve_chinese_synthetic_corpus_root_v1,
    verify_chinese_synthetic_corpus_v1,
)

_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
_DEFAULT_RECEIPT_PATH: Final[Path] = (
    _REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_synthetic_corpus_receipt.json"
)
_WORK_DIRECTORY_NAME: Final[str] = ".chinese-synthetic-construction-v1"


def _render_png(request: ChineseSyntheticRenderRequest) -> bytes:
    font_size = 45 + request.render_seed % 4
    font = ImageFont.truetype(str(request.font_path), font_size)
    image = Image.new("L", (request.width, request.height), color=248)
    draw = ImageDraw.Draw(image)
    render_rng = random.Random(request.render_seed)
    x = 90 + render_rng.randrange(0, 16)
    y = 80 + render_rng.randrange(0, 16)
    line_gap = font_size + 22
    for line in request.ground_truth.splitlines():
        draw.text((x, y), line, fill=16, font=font, stroke_width=0)
        y += line_gap
    if request.degradation_profile == "degraded_v1":
        degradation_rng = random.Random(request.degradation_seed)
        image = ImageEnhance.Contrast(image).enhance(0.68)
        image = image.filter(ImageFilter.GaussianBlur(radius=0.75))
        pixels = ImageDraw.Draw(image)
        for _ in range(900):
            px = degradation_rng.randrange(0, request.width)
            py = degradation_rng.randrange(0, request.height)
            shade = degradation_rng.randrange(205, 246)
            pixels.point((px, py), fill=shade)
        angle = (-0.65, 0.65)[request.degradation_seed % 2]
        image = image.rotate(
            angle,
            resample=Image.Resampling.BICUBIC,
            expand=False,
            fillcolor=248,
        )
    output = io.BytesIO()
    image.save(output, format="PNG", optimize=False, compress_level=9)
    return output.getvalue()


def _write_public_receipt(path: Path, payload: object) -> None:
    resolved_parent = path.parent.resolve(strict=True)
    if resolved_parent != _DEFAULT_RECEIPT_PATH.parent.resolve(strict=True):
        raise ChineseSyntheticCorpusValidationError("public receipt destination is not authorized")
    raw = json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    temporary = path.with_suffix(".json.tmp")
    temporary.write_bytes(raw)
    temporary.replace(path)


def _construct() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    if destination.exists():
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus already exists; verify it instead of overwriting it"
        )
    work = root / _WORK_DIRECTORY_NAME
    if work.exists():
        raise ChineseSyntheticCorpusValidationError(
            "synthetic construction workspace already exists and requires operator inspection"
        )
    work.mkdir()
    first = work / "proof-a"
    second = work / "proof-b"
    try:
        construct_chinese_synthetic_corpus_v1(root=root, destination=first, renderer=_render_png)
        construct_chinese_synthetic_corpus_v1(root=root, destination=second, renderer=_render_png)
        repeated_hash = compare_chinese_synthetic_corpus_runs_v1(
            root=root,
            first=first,
            second=second,
        )
        manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
        public_receipt = build_chinese_synthetic_public_receipt_v1(
            manifest,
            repeated_run_manifest_sha256=repeated_hash,
        )
        destination.parent.mkdir(parents=True)
        first.replace(destination)
        verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
        _write_public_receipt(_DEFAULT_RECEIPT_PATH, public_receipt)
        load_chinese_synthetic_public_receipt_v1(manifest=manifest)
    finally:
        if second.exists():
            shutil.rmtree(second)
        if first.exists():
            shutil.rmtree(first)
        if work.exists() and not any(work.iterdir()):
            work.rmdir()
    return {
        "case_count": manifest["case_count"],
        "constructed": True,
        "dataset_id": manifest["dataset_id"],
        "document_group_count": manifest["document_group_count"],
        "manifest_sha256": manifest["manifest_sha256"],
        "repeated_run_manifest_sha256": repeated_hash,
    }


def _verify() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    manifest = verify_chinese_synthetic_corpus_v1(
        root=root,
        destination=expected_chinese_synthetic_corpus_path_v1(root),
    )
    load_chinese_synthetic_public_receipt_v1(manifest=manifest)
    return {
        "case_count": manifest["case_count"],
        "dataset_id": manifest["dataset_id"],
        "document_group_count": manifest["document_group_count"],
        "manifest_sha256": manifest["manifest_sha256"],
        "verified": True,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Construct or verify the controlled synthetic Chinese OCR corpus."
    )
    parser.add_argument("action", choices=("construct", "verify"))
    return parser


def main() -> int:
    args = _parser().parse_args()
    result = _construct() if args.action == "construct" else _verify()
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

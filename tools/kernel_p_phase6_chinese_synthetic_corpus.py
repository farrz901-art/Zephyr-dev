from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus import (
    ChineseSyntheticCorpusValidationError,
    build_chinese_synthetic_public_receipt_v1,
    construct_chinese_synthetic_corpus_v1,
    expected_chinese_synthetic_corpus_path_v1,
    load_chinese_synthetic_public_receipt_v1,
    resolve_chinese_synthetic_corpus_root_v1,
    validate_chinese_synthetic_public_receipt_v1,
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
        construct_chinese_synthetic_corpus_v1(root=root, destination=first)
        construct_chinese_synthetic_corpus_v1(root=root, destination=second)
        public_receipt = build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=first,
            second=second,
        )
        manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
        destination.parent.mkdir(parents=True, exist_ok=True)
        first.replace(destination)
        verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
        validate_chinese_synthetic_public_receipt_v1(public_receipt, manifest=manifest)
        _write_public_receipt(_DEFAULT_RECEIPT_PATH, public_receipt)
    finally:
        if second.exists():
            shutil.rmtree(second)
        if first.exists():
            shutil.rmtree(first)
        if work.exists() and not any(work.iterdir()):
            work.rmdir()
    determinism = public_receipt.get("determinism")
    if not isinstance(determinism, dict):
        raise ChineseSyntheticCorpusValidationError("public receipt determinism is invalid")
    return {
        "case_count": manifest["case_count"],
        "constructed": True,
        "dataset_id": manifest["dataset_id"],
        "document_group_count": manifest["document_group_count"],
        "manifest_sha256": manifest["manifest_sha256"],
        "determinism_proof_sha256": determinism["proof_sha256"],
    }


def _reconstruct() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    backup = destination.with_name(f"{destination.name}.pre-hf01-backup")
    receipt_backup = _DEFAULT_RECEIPT_PATH.with_name(
        f"{_DEFAULT_RECEIPT_PATH.name}.pre-hf02-backup"
    )
    if (
        not destination.is_dir()
        or not _DEFAULT_RECEIPT_PATH.is_file()
        or backup.exists()
        or receipt_backup.exists()
    ):
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus reconstruction requires corpus/receipt inputs and no backup"
        )
    destination.replace(backup)
    try:
        _DEFAULT_RECEIPT_PATH.replace(receipt_backup)
    except Exception:
        backup.replace(destination)
        raise
    try:
        result = _construct()
        verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
    except Exception:
        if destination.exists():
            shutil.rmtree(destination)
        backup.replace(destination)
        if _DEFAULT_RECEIPT_PATH.exists():
            _DEFAULT_RECEIPT_PATH.unlink()
        receipt_backup.replace(_DEFAULT_RECEIPT_PATH)
        raise
    shutil.rmtree(backup)
    receipt_backup.unlink()
    result["reconstructed"] = True
    return result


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
    parser.add_argument("action", choices=("construct", "reconstruct", "verify"))
    return parser


def main() -> int:
    args = _parser().parse_args()
    if args.action == "construct":
        result = _construct()
    elif args.action == "reconstruct":
        result = _reconstruct()
    else:
        result = _verify()
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

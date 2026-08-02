from __future__ import annotations

import argparse
import json
import os
import shutil
from pathlib import Path
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus import (
    ChineseSyntheticCorpusValidationError,
    build_chinese_synthetic_public_receipt_v1,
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
_RECONSTRUCTION_JOURNAL_NAME: Final[str] = ".chinese-synthetic-reconstruction-v1.json"
_RECONSTRUCTION_JOURNAL_SCHEMA: Final[str] = "chinese_synthetic_reconstruction_journal_v1"
_RECONSTRUCTION_PHASES: Final[frozenset[str]] = frozenset(
    {
        "prepared",
        "corpus_backed_up",
        "receipt_backed_up",
        "replacement_verified",
    }
)


def _write_public_receipt(path: Path, payload: object) -> None:
    resolved_parent = path.parent.resolve(strict=True)
    if resolved_parent != _DEFAULT_RECEIPT_PATH.parent.resolve(strict=True):
        raise ChineseSyntheticCorpusValidationError("public receipt destination is not authorized")
    raw = json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    temporary = path.with_suffix(".json.tmp")
    temporary.write_bytes(raw)
    temporary.replace(path)


def _replace_path(source: Path, destination: Path) -> None:
    source.replace(destination)


def _remove_path(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def _reconstruction_paths(
    *,
    root: Path,
    destination: Path,
) -> tuple[Path, Path, Path, Path, Path]:
    return (
        root / _RECONSTRUCTION_JOURNAL_NAME,
        destination.with_name(f"{destination.name}.pre-hf03-backup"),
        _DEFAULT_RECEIPT_PATH.with_name(f"{_DEFAULT_RECEIPT_PATH.name}.pre-hf03-backup"),
        destination.with_name(f"{destination.name}.failed-hf03"),
        _DEFAULT_RECEIPT_PATH.with_name(f"{_DEFAULT_RECEIPT_PATH.name}.failed-hf03"),
    )


def _write_reconstruction_journal(path: Path, *, phase: str) -> None:
    if phase not in _RECONSTRUCTION_PHASES:
        raise ChineseSyntheticCorpusValidationError("reconstruction journal phase is invalid")
    payload = {
        "phase": phase,
        "schema_version": _RECONSTRUCTION_JOURNAL_SCHEMA,
    }
    raw = (
        json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        + b"\n"
    )
    temporary = path.with_suffix(".json.tmp")
    with temporary.open("wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def _load_reconstruction_phase(path: Path) -> str:
    try:
        value = json.loads(path.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal is invalid") from None
    if (
        type(value) is not dict
        or set(value) != {"phase", "schema_version"}
        or value.get("schema_version") != _RECONSTRUCTION_JOURNAL_SCHEMA
        or value.get("phase") not in _RECONSTRUCTION_PHASES
    ):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal fields drifted")
    phase = value["phase"]
    if not isinstance(phase, str):
        raise ChineseSyntheticCorpusValidationError("reconstruction journal phase is invalid")
    return phase


def _validate_current_pair(*, root: Path, destination: Path) -> None:
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
    load_chinese_synthetic_public_receipt_v1(manifest=manifest)


def _rollback_reconstruction(*, root: Path, destination: Path) -> None:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    if corpus_backup.exists():
        if destination.exists():
            if failed_corpus.exists():
                raise ChineseSyntheticCorpusValidationError(
                    "reconstruction failed corpus requires operator inspection"
                )
            _replace_path(destination, failed_corpus)
        _replace_path(corpus_backup, destination)
    if receipt_backup.exists():
        if _DEFAULT_RECEIPT_PATH.exists():
            if failed_receipt.exists():
                raise ChineseSyntheticCorpusValidationError(
                    "reconstruction failed receipt requires operator inspection"
                )
            _replace_path(_DEFAULT_RECEIPT_PATH, failed_receipt)
        _replace_path(receipt_backup, _DEFAULT_RECEIPT_PATH)
    _validate_current_pair(root=root, destination=destination)
    _remove_path(failed_corpus)
    _remove_path(failed_receipt)
    _remove_path(journal.with_suffix(".json.tmp"))
    journal.unlink()


def _finalize_reconstruction(*, root: Path, destination: Path) -> None:
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    _validate_current_pair(root=root, destination=destination)
    _remove_path(corpus_backup)
    _remove_path(receipt_backup)
    _remove_path(failed_corpus)
    _remove_path(failed_receipt)
    _remove_path(journal.with_suffix(".json.tmp"))
    journal.unlink()


def _recover_reconstruction() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    journal, _, _, _, _ = _reconstruction_paths(root=root, destination=destination)
    if not journal.is_file():
        raise ChineseSyntheticCorpusValidationError("no reconstruction journal requires recovery")
    phase = _load_reconstruction_phase(journal)
    if phase == "replacement_verified":
        _finalize_reconstruction(root=root, destination=destination)
        outcome = "replacement_finalized"
    else:
        _rollback_reconstruction(root=root, destination=destination)
        outcome = "previous_pair_restored"
    return {"recovered": True, "recovery_outcome": outcome}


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
    journal, corpus_backup, receipt_backup, failed_corpus, failed_receipt = _reconstruction_paths(
        root=root, destination=destination
    )
    if (
        not destination.is_dir()
        or not _DEFAULT_RECEIPT_PATH.is_file()
        or journal.exists()
        or corpus_backup.exists()
        or receipt_backup.exists()
        or failed_corpus.exists()
        or failed_receipt.exists()
    ):
        raise ChineseSyntheticCorpusValidationError(
            "synthetic corpus reconstruction requires a clean recoverable transaction boundary"
        )
    _write_reconstruction_journal(journal, phase="prepared")
    try:
        _replace_path(destination, corpus_backup)
        _write_reconstruction_journal(journal, phase="corpus_backed_up")
        _replace_path(_DEFAULT_RECEIPT_PATH, receipt_backup)
        _write_reconstruction_journal(journal, phase="receipt_backed_up")
        result = _construct()
        _validate_current_pair(root=root, destination=destination)
        _write_reconstruction_journal(journal, phase="replacement_verified")
    except Exception:
        try:
            _rollback_reconstruction(root=root, destination=destination)
        except Exception as recovery_error:
            raise ChineseSyntheticCorpusValidationError(
                "reconstruction recovery is incomplete; journal and evidence were retained"
            ) from recovery_error
        raise
    try:
        _finalize_reconstruction(root=root, destination=destination)
    except Exception as recovery_error:
        raise ChineseSyntheticCorpusValidationError(
            "verified reconstruction requires journal recovery finalization"
        ) from recovery_error
    result["reconstructed"] = True
    return result


def _verify() -> dict[str, object]:
    root = resolve_chinese_synthetic_corpus_root_v1()
    destination = expected_chinese_synthetic_corpus_path_v1(root)
    journal, _, _, _, _ = _reconstruction_paths(root=root, destination=destination)
    if journal.exists():
        raise ChineseSyntheticCorpusValidationError(
            "reconstruction journal requires recovery before verification"
        )
    manifest = verify_chinese_synthetic_corpus_v1(
        root=root,
        destination=destination,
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
    parser.add_argument("action", choices=("construct", "reconstruct", "recover", "verify"))
    return parser


def main() -> int:
    args = _parser().parse_args()
    if args.action == "construct":
        result = _construct()
    elif args.action == "reconstruct":
        result = _reconstruct()
    elif args.action == "recover":
        result = _recover_reconstruction()
    else:
        result = _verify()
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

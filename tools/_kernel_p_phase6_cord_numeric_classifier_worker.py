from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import sys
import unicodedata
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType
from typing import Final, cast

_ADAPTER_WORKER_NAME: Final[str] = "_kernel_p_phase6_cord_v2_parquet_worker.py"
_ADAPTER_WORKER_SHA256: Final[str] = (
    "7fa3585f1b7defeddab90561388a667fbab3af2e22b5e68699fa8c1452bfec0c"
)
_REQUEST_SCHEMA: Final[str] = "kernel_p_phase6_cord_numeric_classifier_request_v1"
_RESULT_SCHEMA: Final[str] = "kernel_p_phase6_cord_numeric_classifier_worker_result_v1"
_POLICY_ID: Final[str] = "cord_numeric_dense_gt_unicode_v1"
_DATASET_ID: Final[str] = "cord-v2"
_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
_MAX_REQUEST_BYTES: Final[int] = 64_000
_MAX_ROWS: Final[int] = 100_000
_MAX_FILES: Final[int] = 8
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_CORD_FILE_RE: Final[re.Pattern[str]] = re.compile(
    r"data/(train|validation)-[a-zA-Z0-9-]+\.parquet"
)


class _WorkerValidationError(ValueError):
    pass


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _load_adapter_worker() -> ModuleType:
    worker_path = Path(__file__).resolve(strict=True).with_name(_ADAPTER_WORKER_NAME)
    if _sha256_file(worker_path) != _ADAPTER_WORKER_SHA256:
        raise _WorkerValidationError("accepted CORD adapter worker identity drifted")
    spec = importlib.util.spec_from_file_location("_zephyr_pinned_cord_adapter_worker", worker_path)
    if spec is None or spec.loader is None:
        raise _WorkerValidationError("accepted CORD adapter worker cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_ADAPTER = _load_adapter_worker()
_PQ = _ADAPTER.pq


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise _WorkerValidationError(f"{label} must be an exact object")


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise _WorkerValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise _WorkerValidationError(f"{label} must be a non-empty string")
    return value


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise _WorkerValidationError(f"{label} is outside its integer bounds")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise _WorkerValidationError(f"{label} must be lowercase SHA256")
    return text


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _ratio_basis_points(numerator: int, denominator: int) -> int:
    return 0 if denominator == 0 else numerator * 10_000 // denominator


def _numeric_statistics(text: str) -> dict[str, int | bool]:
    normalized = unicodedata.normalize("NFKC", text)
    tokens = tuple(token for token in normalized.split() if token)
    numeric_token_count = sum(any(character.isdecimal() for character in token) for token in tokens)
    numeric_character_count = sum(character.isdecimal() for character in normalized)
    alphanumeric_character_count = sum(character.isalnum() for character in normalized)
    token_ratio = _ratio_basis_points(numeric_token_count, len(tokens))
    character_ratio = _ratio_basis_points(
        numeric_character_count,
        alphanumeric_character_count,
    )
    classified = (
        alphanumeric_character_count >= 32
        and len(tokens) >= 12
        and numeric_token_count >= 12
        and numeric_character_count >= 24
        and token_ratio >= 3_000
        and character_ratio >= 2_000
    )
    return {
        "alphanumeric_character_count": alphanumeric_character_count,
        "classified_numeric_dense": classified,
        "numeric_character_count": numeric_character_count,
        "numeric_character_ratio_basis_points": character_ratio,
        "numeric_token_count": numeric_token_count,
        "numeric_token_ratio_basis_points": token_ratio,
        "token_count": len(tokens),
    }


def _file_entry(value: object, *, index: int) -> tuple[str, str, int, str]:
    payload = _object(value, label=f"files[{index}]")
    _exact_keys(
        payload,
        frozenset({"path", "sha256", "size_bytes", "source_split"}),
        label=f"files[{index}]",
    )
    relative_path = _string(payload["path"], label=f"files[{index}].path")
    match = _CORD_FILE_RE.fullmatch(relative_path)
    if match is None:
        raise _WorkerValidationError("CORD classifier file path is not authorized")
    source_split = _string(payload["source_split"], label=f"files[{index}].source_split")
    if source_split != match.group(1):
        raise _WorkerValidationError("CORD classifier file split drifted")
    return (
        relative_path,
        _sha256(payload["sha256"], label=f"files[{index}].sha256"),
        _integer(
            payload["size_bytes"],
            label=f"files[{index}].size_bytes",
            minimum=1,
            maximum=2_000_000_000,
        ),
        source_split,
    )


def _parse_policy(value: object) -> dict[str, int]:
    policy = _object(value, label="policy")
    _exact_keys(
        policy,
        frozenset(
            {
                "classifier_policy_id",
                "minimum_alphanumeric_characters",
                "minimum_numeric_character_ratio_basis_points",
                "minimum_numeric_characters",
                "minimum_numeric_token_ratio_basis_points",
                "minimum_numeric_tokens",
                "minimum_tokens",
                "normalization",
                "numeric_character_definition",
                "ratio_rounding",
                "tokenization",
            }
        ),
        label="policy",
    )
    expected_text = (
        policy["classifier_policy_id"],
        policy["normalization"],
        policy["numeric_character_definition"],
        policy["ratio_rounding"],
        policy["tokenization"],
    )
    if expected_text != (
        _POLICY_ID,
        "unicode_nfkc",
        "unicode_decimal_character",
        "floor_integer_basis_points",
        "unicode_whitespace_nonempty_tokens",
    ):
        raise _WorkerValidationError("CORD numeric classifier policy identity drifted")
    thresholds = {
        "minimum_alphanumeric_characters": 32,
        "minimum_numeric_character_ratio_basis_points": 2_000,
        "minimum_numeric_characters": 24,
        "minimum_numeric_token_ratio_basis_points": 3_000,
        "minimum_numeric_tokens": 12,
        "minimum_tokens": 12,
    }
    for field, expected in thresholds.items():
        if _integer(policy[field], label=f"policy.{field}", minimum=0, maximum=10_000) != expected:
            raise _WorkerValidationError("CORD numeric classifier threshold drifted")
    return thresholds


def _parse_request(raw: bytes) -> dict[str, object]:
    if not raw or len(raw) > _MAX_REQUEST_BYTES:
        raise _WorkerValidationError("CORD classifier request size is invalid")
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise _WorkerValidationError("CORD classifier request is invalid JSON") from exc
    payload = _object(value, label="request")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_candidate_set_sha256",
                "corpus_root",
                "dataset_id",
                "files",
                "holdout_authorization_sha256",
                "operation",
                "policy",
                "revision_or_release",
                "schema_version",
            }
        ),
        label="request",
    )
    if (
        payload["schema_version"] != _REQUEST_SCHEMA
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
        or payload["operation"] != "development_inventory"
        or payload["holdout_authorization_sha256"] is not None
    ):
        raise _WorkerValidationError("CORD classifier request identity drifted")
    corpus_root = Path(_string(payload["corpus_root"], label="corpus_root"))
    if (
        not corpus_root.is_absolute()
        or _ADAPTER._is_forbidden_network_or_device_path(corpus_root)
        or _ADAPTER._path_has_link_component(corpus_root)
        or not corpus_root.resolve(strict=True).is_dir()
    ):
        raise _WorkerValidationError("CORD classifier corpus root is invalid")
    files_value = payload["files"]
    if type(files_value) is not list or not 1 <= len(files_value) <= _MAX_FILES:
        raise _WorkerValidationError("CORD classifier file inventory is invalid")
    entries = tuple(_file_entry(item, index=index) for index, item in enumerate(files_value))
    if tuple(item[0] for item in entries) != tuple(sorted(item[0] for item in entries)):
        raise _WorkerValidationError("CORD classifier file inventory is not ordered")
    if {item[3] for item in entries} != {"train", "validation"}:
        raise _WorkerValidationError("CORD classifier cannot access holdout")
    _parse_policy(payload["policy"])
    return {
        "adapter_candidate_set_sha256": _sha256(
            payload["adapter_candidate_set_sha256"],
            label="adapter_candidate_set_sha256",
        ),
        "corpus_root": corpus_root.resolve(strict=True),
        "entries": entries,
    }


def _classify(request: Mapping[str, object]) -> dict[str, object]:
    corpus_root = cast("Path", request["corpus_root"])
    entries = cast("tuple[tuple[str, str, int, str], ...]", request["entries"])
    cases: list[dict[str, object]] = []
    for relative_path, expected_sha256, expected_size, source_split in entries:
        path = corpus_root / relative_path
        if _ADAPTER._path_has_link_component(path):
            raise _WorkerValidationError("CORD classifier source traverses a link")
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(corpus_root) or not resolved.is_file():
            raise _WorkerValidationError("CORD classifier source escapes corpus root")
        stat_before = resolved.stat()
        if stat_before.st_size != expected_size:
            raise _WorkerValidationError("CORD classifier source size drifted")
        with resolved.open("rb") as stream:
            if _ADAPTER._sha256_file(stream) != expected_sha256:
                raise _WorkerValidationError("CORD classifier source hash drifted")
            stream.seek(0)
            parquet = _PQ.ParquetFile(stream)
            _ADAPTER._validate_schema(parquet.schema_arrow)
            row_count = parquet.metadata.num_rows
            if row_count <= 0 or len(cases) + row_count > _MAX_ROWS:
                raise _WorkerValidationError("CORD classifier row inventory exceeds bounds")
            row_index = 0
            for batch in parquet.iter_batches(
                batch_size=8,
                columns=["image", "ground_truth"],
                use_threads=False,
            ):
                for row in batch.to_pylist():
                    if type(row) is not dict or frozenset(row) != {"image", "ground_truth"}:
                        raise _WorkerValidationError("CORD classifier row shape drifted")
                    image = _object(row["image"], label="image")
                    _exact_keys(image, frozenset({"bytes", "path"}), label="image")
                    image_bytes = image["bytes"]
                    if type(image_bytes) is not bytes or not image_bytes:
                        raise _WorkerValidationError("CORD classifier image bytes are invalid")
                    ground_truth = _ADAPTER._ground_truth_text(row["ground_truth"])
                    statistics = _numeric_statistics(ground_truth)
                    cases.append(
                        {
                            "dataset_id": _DATASET_ID,
                            "ground_truth_sha256": hashlib.sha256(
                                ground_truth.encode("utf-8")
                            ).hexdigest(),
                            "input_sha256": hashlib.sha256(image_bytes).hexdigest(),
                            "numeric_statistics": statistics,
                            "revision_or_release": _REVISION,
                            "source_case_ref": f"{relative_path}#row={row_index}",
                            "source_split": source_split,
                        }
                    )
                    row_index += 1
            if row_index != row_count:
                raise _WorkerValidationError("CORD classifier decoded row count drifted")
        stat_after = resolved.stat()
        if (
            stat_after.st_size != stat_before.st_size
            or stat_after.st_mtime_ns != stat_before.st_mtime_ns
            or stat_after.st_ctime_ns != stat_before.st_ctime_ns
        ):
            raise _WorkerValidationError("CORD classifier source changed during classification")
    source_refs = [cast("str", item["source_case_ref"]) for item in cases]
    if len(source_refs) != len(set(source_refs)):
        raise _WorkerValidationError("CORD classifier produced duplicate case refs")
    role_counts = {
        split: {
            "positive_count": sum(
                item["source_split"] == split
                and cast("dict[str, object]", item["numeric_statistics"])[
                    "classified_numeric_dense"
                ]
                is True
                for item in cases
            ),
            "total_count": sum(item["source_split"] == split for item in cases),
        }
        for split in ("train", "validation")
    }
    return {
        "adapter_candidate_set_sha256": request["adapter_candidate_set_sha256"],
        "case_count": len(cases),
        "case_set_sha256": hashlib.sha256(_canonical_json_bytes(cases)).hexdigest(),
        "cases": cases,
        "dataset_id": _DATASET_ID,
        "ground_truth_persisted": False,
        "holdout_accessed": False,
        "operation": "development_inventory",
        "policy_id": _POLICY_ID,
        "provider_executed": False,
        "revision_or_release": _REVISION,
        "role_counts": role_counts,
        "schema_version": _RESULT_SCHEMA,
    }


def main() -> int:
    try:
        request = _parse_request(sys.stdin.buffer.read(_MAX_REQUEST_BYTES + 1))
        result = _classify(request)
        sys.stdout.buffer.write(_canonical_json_bytes(result))
    except (OSError, TypeError, ValueError, _ADAPTER.pa.ArrowException):
        sys.stderr.write("cord_numeric_classifier_worker_rejected\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

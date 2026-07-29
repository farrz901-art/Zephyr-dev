from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import stat
import sys
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from types import ModuleType
from typing import Final, cast


def _load_adapter_worker() -> ModuleType:
    worker_path = Path(__file__).with_name("_kernel_p_phase6_cord_v2_parquet_worker.py")
    spec = importlib.util.spec_from_file_location(
        "_kernel_p_phase6_cord_v2_parquet_worker",
        worker_path,
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("CORD adapter worker loader is unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


adapter_worker = _load_adapter_worker()

_REQUEST_SCHEMA: Final[str] = "kernel_p_phase6_q01_provider_materialize_request_v1"
_RESULT_SCHEMA: Final[str] = "kernel_p_phase6_q01_provider_materialize_result_v1"
_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-PROVIDER01"
_DATASET_ID: Final[str] = "cord-v2"
_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
_PROFILE_ID: Final[str] = "p6-q01-cord-v2-pyarrow25-py312-v3"
_MAX_REQUEST_BYTES: Final[int] = 64_000
_MAX_CASES: Final[int] = 8
_MAX_FILES: Final[int] = 5
_MAX_IMAGE_BYTES: Final[int] = 64 * 1024 * 1024
_MAX_GROUND_TRUTH_BYTES: Final[int] = 4 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_CASE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^cord-v2-[0-9a-f]{24}$")
_CASE_REF_RE: Final[re.Pattern[str]] = re.compile(
    r"^(data/(train|validation)-[A-Za-z0-9-]+\.parquet)#row=([0-9]+)$"
)


class _MaterializerValidationError(ValueError):
    pass


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise _MaterializerValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or value == "" or "\x00" in value:
        raise _MaterializerValidationError(f"{label} is invalid")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise _MaterializerValidationError(f"{label} is invalid")
    return text


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise _MaterializerValidationError(f"{label} is invalid")
    return value


def _fixed_local_directory(path: Path, *, label: str) -> Path:
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise _MaterializerValidationError(f"{label} cannot be resolved") from exc
    if (
        not path.is_absolute()
        or path.is_symlink()
        or path.is_junction()
        or not stat.S_ISDIR(path_stat.st_mode)
        or adapter_worker._is_forbidden_network_or_device_path(resolved)
        or adapter_worker._path_has_link_component(resolved)
    ):
        raise _MaterializerValidationError(f"{label} is invalid")
    return resolved


def _relative_path(value: object, *, label: str) -> str:
    raw = _string(value, label=label)
    pure = PurePosixPath(raw)
    if (
        "\\" in raw
        or ":" in raw
        or pure.is_absolute()
        or any(part in {"", ".", ".."} for part in pure.parts)
        or pure.as_posix() != raw
    ):
        raise _MaterializerValidationError(f"{label} is invalid")
    return raw


def _parse_file(value: object, *, index: int) -> dict[str, object]:
    if type(value) is not dict:
        raise _MaterializerValidationError(f"files[{index}] must be an exact object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset({"path", "sha256", "size_bytes", "source_split"}),
        label=f"files[{index}]",
    )
    relative_path = _relative_path(payload["path"], label=f"files[{index}].path")
    match = _CASE_REF_RE.fullmatch(f"{relative_path}#row=0")
    source_split = _string(payload["source_split"], label=f"files[{index}].source_split")
    if match is None or match.group(2) != source_split:
        raise _MaterializerValidationError(f"files[{index}] identity drifted")
    return {
        "path": relative_path,
        "sha256": _sha256(payload["sha256"], label=f"files[{index}].sha256"),
        "size_bytes": _integer(
            payload["size_bytes"],
            label=f"files[{index}].size_bytes",
            minimum=1,
            maximum=1_000_000_000,
        ),
        "source_split": source_split,
    }


def _parse_case(value: object, *, index: int) -> dict[str, object]:
    if type(value) is not dict:
        raise _MaterializerValidationError(f"cases[{index}] must be an exact object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset(
            {
                "case_id",
                "ground_truth_sha256",
                "input_sha256",
                "source_case_ref",
                "source_split",
            }
        ),
        label=f"cases[{index}]",
    )
    case_id = _string(payload["case_id"], label=f"cases[{index}].case_id")
    if _CASE_ID_RE.fullmatch(case_id) is None:
        raise _MaterializerValidationError(f"cases[{index}].case_id is invalid")
    source_ref = _string(payload["source_case_ref"], label=f"cases[{index}].source_case_ref")
    match = _CASE_REF_RE.fullmatch(source_ref)
    source_split = _string(payload["source_split"], label=f"cases[{index}].source_split")
    if match is None or match.group(2) != source_split:
        raise _MaterializerValidationError(f"cases[{index}] source identity drifted")
    return {
        "case_id": case_id,
        "file_path": match.group(1),
        "row_index": _integer(
            int(match.group(3)),
            label=f"cases[{index}].row_index",
            minimum=0,
            maximum=100_000,
        ),
        "source_case_ref": source_ref,
        "source_split": source_split,
        "input_sha256": _sha256(
            payload["input_sha256"],
            label=f"cases[{index}].input_sha256",
        ),
        "ground_truth_sha256": _sha256(
            payload["ground_truth_sha256"],
            label=f"cases[{index}].ground_truth_sha256",
        ),
    }


def _parse_request(raw: bytes) -> dict[str, object]:
    if not raw or len(raw) > _MAX_REQUEST_BYTES:
        raise _MaterializerValidationError("materializer request size is invalid")
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _MaterializerValidationError("materializer request is invalid JSON") from exc
    if type(value) is not dict:
        raise _MaterializerValidationError("materializer request must be an exact object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset(
            {
                "cases",
                "corpus_root",
                "dataset_id",
                "files",
                "gate_id",
                "output_root",
                "profile_id",
                "revision_or_release",
                "schema_version",
                "work_root",
            }
        ),
        label="materializer request",
    )
    if (
        payload["schema_version"] != _REQUEST_SCHEMA
        or payload["gate_id"] != _GATE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
        or payload["profile_id"] != _PROFILE_ID
    ):
        raise _MaterializerValidationError("materializer request identity drifted")
    corpus_root = _fixed_local_directory(
        Path(_string(payload["corpus_root"], label="corpus_root")),
        label="corpus root",
    )
    work_root = _fixed_local_directory(
        Path(_string(payload["work_root"], label="work_root")),
        label="work root",
    )
    output_root = _fixed_local_directory(
        Path(_string(payload["output_root"], label="output_root")),
        label="output root",
    )
    if (
        output_root in (work_root, corpus_root)
        or not output_root.is_relative_to(work_root)
        or output_root.is_relative_to(corpus_root)
        or any(output_root.iterdir())
    ):
        raise _MaterializerValidationError("materializer output boundary is invalid")
    files_value = payload["files"]
    cases_value = payload["cases"]
    if type(files_value) is not list or not 1 <= len(files_value) <= _MAX_FILES:
        raise _MaterializerValidationError("materializer files are invalid")
    if type(cases_value) is not list or not 1 <= len(cases_value) <= _MAX_CASES:
        raise _MaterializerValidationError("materializer cases are invalid")
    files = tuple(_parse_file(item, index=index) for index, item in enumerate(files_value))
    cases = tuple(_parse_case(item, index=index) for index, item in enumerate(cases_value))
    file_paths = tuple(cast("str", item["path"]) for item in files)
    case_ids = tuple(cast("str", item["case_id"]) for item in cases)
    if file_paths != tuple(sorted(file_paths)) or len(file_paths) != len(set(file_paths)):
        raise _MaterializerValidationError("materializer file inventory is not canonical")
    if case_ids != tuple(sorted(case_ids)) or len(case_ids) != len(set(case_ids)):
        raise _MaterializerValidationError("materializer case inventory is not canonical")
    known_files = set(file_paths)
    if any(cast("str", item["file_path"]) not in known_files for item in cases):
        raise _MaterializerValidationError("materializer case references an unknown file")
    return {
        "cases": cases,
        "corpus_root": corpus_root,
        "files": files,
        "output_root": output_root,
    }


def _write_private_case(
    *,
    output_root: Path,
    case: Mapping[str, object],
    image_bytes: bytes,
    ground_truth: str,
) -> dict[str, object]:
    if not image_bytes or len(image_bytes) > _MAX_IMAGE_BYTES:
        raise _MaterializerValidationError("materialized image exceeds its bounds")
    truth_bytes = ground_truth.encode("utf-8")
    if not truth_bytes or len(truth_bytes) > _MAX_GROUND_TRUTH_BYTES:
        raise _MaterializerValidationError("materialized ground truth exceeds its bounds")
    if _sha256_bytes(image_bytes) != case["input_sha256"]:
        raise _MaterializerValidationError("materialized image hash drifted")
    if _sha256_bytes(truth_bytes) != case["ground_truth_sha256"]:
        raise _MaterializerValidationError("materialized ground-truth hash drifted")
    case_id = cast("str", case["case_id"])
    case_dir = output_root / case_id
    case_dir.mkdir()
    image_ref = f"{case_id}/input.bin"
    truth_ref = f"{case_id}/ground_truth.txt"
    (output_root / image_ref).write_bytes(image_bytes)
    (output_root / truth_ref).write_bytes(truth_bytes)
    return {
        "case_id": case_id,
        "ground_truth_ref": truth_ref,
        "ground_truth_sha256": case["ground_truth_sha256"],
        "ground_truth_size_bytes": len(truth_bytes),
        "input_ref": image_ref,
        "input_sha256": case["input_sha256"],
        "input_size_bytes": len(image_bytes),
        "source_case_ref": case["source_case_ref"],
        "source_split": case["source_split"],
    }


def _materialize(request: Mapping[str, object]) -> dict[str, object]:
    corpus_root = cast("Path", request["corpus_root"])
    output_root = cast("Path", request["output_root"])
    files = cast("tuple[dict[str, object], ...]", request["files"])
    cases = cast("tuple[dict[str, object], ...]", request["cases"])
    cases_by_file: dict[str, list[dict[str, object]]] = {}
    for case in cases:
        cases_by_file.setdefault(cast("str", case["file_path"]), []).append(case)
    observations: list[dict[str, object]] = []
    for file_entry in files:
        relative_path = cast("str", file_entry["path"])
        selected_cases = cases_by_file.get(relative_path)
        if not selected_cases:
            continue
        path = corpus_root.joinpath(*PurePosixPath(relative_path).parts)
        if adapter_worker._path_has_link_component(path):
            raise _MaterializerValidationError("CORD source file traverses a link")
        resolved = path.resolve(strict=True)
        before = resolved.stat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_size != file_entry["size_bytes"]
            or _sha256_file(resolved) != file_entry["sha256"]
        ):
            raise _MaterializerValidationError("CORD source file identity drifted")
        targets = {cast("int", item["row_index"]): item for item in selected_cases}
        found: set[int] = set()
        with resolved.open("rb") as stream:
            parquet = adapter_worker.pq.ParquetFile(stream)
            adapter_worker._validate_schema(parquet.schema_arrow)
            row_index = 0
            for batch in parquet.iter_batches(
                batch_size=8,
                columns=["image", "ground_truth"],
                use_threads=False,
            ):
                for row in batch.to_pylist():
                    target = targets.get(row_index)
                    if target is not None:
                        if type(row) is not dict or frozenset(row) != {"image", "ground_truth"}:
                            raise _MaterializerValidationError("CORD row shape drifted")
                        image = cast("dict[str, object]", row["image"])
                        image_bytes = image.get("bytes")
                        if type(image_bytes) is not bytes:
                            raise _MaterializerValidationError("CORD image bytes are invalid")
                        ground_truth = adapter_worker._ground_truth_text(row["ground_truth"])
                        observations.append(
                            _write_private_case(
                                output_root=output_root,
                                case=target,
                                image_bytes=image_bytes,
                                ground_truth=ground_truth,
                            )
                        )
                        found.add(row_index)
                    row_index += 1
                    if found == set(targets):
                        break
                if found == set(targets):
                    break
        if found != set(targets):
            raise _MaterializerValidationError("CORD selected row is unavailable")
        after = resolved.stat()
        if (
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
            before.st_nlink,
        ) != (
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
            after.st_nlink,
        ):
            raise _MaterializerValidationError("CORD source file changed during materialization")
    observations.sort(key=lambda item: cast("str", item["case_id"]))
    if len(observations) != len(cases):
        raise _MaterializerValidationError("materializer output count drifted")
    return {
        "case_count": len(observations),
        "cases": observations,
        "dataset_id": _DATASET_ID,
        "gate_id": _GATE_ID,
        "network_accessed": False,
        "profile_id": _PROFILE_ID,
        "revision_or_release": _REVISION,
        "schema_version": _RESULT_SCHEMA,
        "test_holdout_accessed": False,
    }


def main() -> int:
    try:
        request = _parse_request(sys.stdin.buffer.read(_MAX_REQUEST_BYTES + 1))
        result = _materialize(request)
        sys.stdout.buffer.write(_canonical_json_bytes(result))
    except _MaterializerValidationError as exc:
        sys.stderr.write(f"cord_v2_provider_materializer_rejected:{exc}\n")
        return 2
    except adapter_worker._WorkerValidationError:
        sys.stderr.write("cord_v2_provider_materializer_rejected:adapter_validation\n")
        return 2
    except adapter_worker.pa.ArrowException:
        sys.stderr.write("cord_v2_provider_materializer_rejected:arrow\n")
        return 2
    except OSError:
        sys.stderr.write("cord_v2_provider_materializer_rejected:os\n")
        return 2
    except (TypeError, ValueError):
        sys.stderr.write("cord_v2_provider_materializer_rejected:type_or_value\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

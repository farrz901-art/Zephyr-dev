from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import platform
import re
import stat
import sys
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import Final, cast

_REQUEST_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_linux_materialize_request_v1"
_RESULT_SCHEMA: Final[str] = "kernel_p_phase6_q01_cloud_linux_materialize_result_v1"
_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-CLOUD-LINUX-RUNTIME01"
_PROFILE_ID: Final[str] = "p6-q01-cloud-linux-cord-ppocrv5-v1"
_DATASET_ID: Final[str] = "cord-v2"
_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
_PYARROW_VERSION: Final[str] = "25.0.0"
_MAX_REQUEST_BYTES: Final[int] = 128_000
_MAX_IMAGE_BYTES: Final[int] = 64 * 1024 * 1024
_MAX_GROUND_TRUTH_BYTES: Final[int] = 4 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_CASE_ID_RE: Final[re.Pattern[str]] = re.compile(r"cord-v2-[0-9a-f]{24}")
_CASE_REF_RE: Final[re.Pattern[str]] = re.compile(
    r"(data/(train|validation)-[A-Za-z0-9-]+\.parquet)#row=([0-9]{1,6})"
)


class _WorkerValidationError(ValueError):
    pass


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _WorkerValidationError("duplicate JSON key")
        result[key] = value
    return result


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise _WorkerValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _list(value: object, *, label: str, maximum: int) -> list[object]:
    if type(value) is not list or not 1 <= len(value) <= maximum:
        raise _WorkerValidationError(f"{label} is outside its bounds")
    return cast("list[object]", value)


def _exact(value: Mapping[str, object], keys: frozenset[str], *, label: str) -> None:
    if frozenset(value) != keys:
        raise _WorkerValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or "\x00" in value:
        raise _WorkerValidationError(f"{label} is invalid")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise _WorkerValidationError(f"{label} is not lowercase SHA-256")
    return text


def _safe_ref(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    parsed = PurePosixPath(text)
    if (
        len(text) > 512
        or "\\" in text
        or ":" in text
        or parsed.is_absolute()
        or any(part in {"", ".", ".."} for part in parsed.parts)
    ):
        raise _WorkerValidationError(f"{label} is not a safe relative reference")
    return text


def _has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _directory(value: object, *, label: str) -> Path:
    path = Path(_string(value, label=label))
    if not path.is_absolute() or _has_link_component(path):
        raise _WorkerValidationError(f"{label} is not a closed absolute directory")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise _WorkerValidationError(f"{label} is unavailable") from exc
    if not resolved.is_dir():
        raise _WorkerValidationError(f"{label} is not a directory")
    return resolved


def _hash_file(path: Path, *, maximum: int) -> tuple[int, str]:
    try:
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or not 1 <= info.st_size <= maximum:
            raise _WorkerValidationError("source file is outside its bounds")
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
    except OSError as exc:
        raise _WorkerValidationError("source file cannot be hashed") from exc
    return info.st_size, digest.hexdigest()


def _ground_truth_text(raw: object) -> str:
    encoded = _string(raw, label="ground_truth").encode()
    if len(encoded) > _MAX_GROUND_TRUTH_BYTES:
        raise _WorkerValidationError("ground_truth exceeds its byte limit")
    try:
        value = json.loads(encoded, object_pairs_hook=_reject_duplicate_keys)
    except json.JSONDecodeError as exc:
        raise _WorkerValidationError("ground_truth is invalid JSON") from exc
    payload = _object(value, label="ground_truth")
    _exact(
        payload,
        frozenset({"dontcare", "gt_parse", "meta", "repeating_symbol", "roi", "valid_line"}),
        label="ground_truth",
    )
    lines = _list(payload["valid_line"], label="ground_truth.valid_line", maximum=20_000)
    canonical: list[str] = []
    nonempty = 0
    for line_index, raw_line in enumerate(lines):
        line = _object(raw_line, label=f"ground_truth.valid_line[{line_index}]")
        _exact(
            line,
            frozenset({"category", "group_id", "sub_group_id", "words"}),
            label=f"ground_truth.valid_line[{line_index}]",
        )
        words = _list(
            line["words"],
            label=f"ground_truth.valid_line[{line_index}].words",
            maximum=20_000,
        )
        texts: list[str] = []
        for word_index, raw_word in enumerate(words):
            word = _object(raw_word, label=f"ground_truth word {word_index}")
            _exact(
                word,
                frozenset({"is_key", "quad", "row_id", "text"}),
                label=f"ground_truth word {word_index}",
            )
            text = word["text"]
            if type(text) is not str or any(char in text for char in ("\x00", "\r", "\n")):
                raise _WorkerValidationError("ground_truth word text is invalid")
            texts.append(text)
            nonempty += int(bool(text))
        canonical.append(" ".join(texts))
    if nonempty == 0:
        raise _WorkerValidationError("ground_truth contains no OCR text")
    return "\n".join(canonical)


def _deny_network(event: str, _arguments: tuple[object, ...]) -> None:
    if event.startswith("socket."):
        raise PermissionError("network access is forbidden during Q01 benchmark execution")


def _install_network_guard() -> None:
    sys.addaudithook(_deny_network)
    import socket

    candidate: socket.socket | None = None
    try:
        candidate = socket.socket()
    except PermissionError:
        return
    finally:
        if candidate is not None:
            candidate.close()
    raise _WorkerValidationError("network audit hook is ineffective")


def _parse_request(raw: bytes) -> dict[str, object]:
    if not raw or len(raw) > _MAX_REQUEST_BYTES:
        raise _WorkerValidationError("request size is invalid")
    try:
        value = json.loads(raw.decode(), object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _WorkerValidationError("request is invalid JSON") from exc
    payload = _object(value, label="request")
    _exact(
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
        label="request",
    )
    if (
        payload["schema_version"] != _REQUEST_SCHEMA
        or payload["gate_id"] != _GATE_ID
        or payload["profile_id"] != _PROFILE_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
    ):
        raise _WorkerValidationError("request identity drifted")
    corpus_root = _directory(payload["corpus_root"], label="corpus_root")
    work_root = _directory(payload["work_root"], label="work_root")
    output_root = _directory(payload["output_root"], label="output_root")
    if (
        output_root == work_root
        or not output_root.is_relative_to(work_root)
        or any(output_root.iterdir())
    ):
        raise _WorkerValidationError("output_root must be an empty child of work_root")
    files: dict[str, dict[str, object]] = {}
    for index, raw_file in enumerate(_list(payload["files"], label="files", maximum=6)):
        item = _object(raw_file, label=f"files[{index}]")
        _exact(item, frozenset({"path", "sha256", "size_bytes"}), label=f"files[{index}]")
        ref = _safe_ref(item["path"], label=f"files[{index}].path")
        if _CASE_REF_RE.fullmatch(f"{ref}#row=0") is None or ref in files:
            raise _WorkerValidationError("file reference is invalid")
        size = item["size_bytes"]
        if type(size) is not int or not 1 <= size <= 4_000_000_000:
            raise _WorkerValidationError("file size is invalid")
        files[ref] = {
            "path": ref,
            "sha256": _sha256(item["sha256"], label="file hash"),
            "size_bytes": size,
        }
    cases: list[dict[str, object]] = []
    for index, raw_case in enumerate(_list(payload["cases"], label="cases", maximum=4)):
        item = _object(raw_case, label=f"cases[{index}]")
        _exact(
            item,
            frozenset(
                {
                    "case_id",
                    "evaluation_role",
                    "ground_truth_sha256",
                    "input_sha256",
                    "slice_ids",
                    "source_case_ref",
                    "source_split",
                }
            ),
            label=f"cases[{index}]",
        )
        case_id = _string(item["case_id"], label="case_id")
        source_ref = _safe_ref(item["source_case_ref"], label="source_case_ref")
        match = _CASE_REF_RE.fullmatch(source_ref)
        role = _string(item["evaluation_role"], label="evaluation_role")
        split = _string(item["source_split"], label="source_split")
        if (
            _CASE_ID_RE.fullmatch(case_id) is None
            or role not in {"calibration", "candidate"}
            or match is None
            or match.group(2) != split
            or split != {"calibration": "train", "candidate": "validation"}[role]
            or match.group(1) not in files
            or item["slice_ids"] != ["receipt"]
        ):
            raise _WorkerValidationError("case identity drifted")
        cases.append(
            {
                **item,
                "ground_truth_sha256": _sha256(
                    item["ground_truth_sha256"], label="ground truth hash"
                ),
                "input_sha256": _sha256(item["input_sha256"], label="input hash"),
                "row_index": int(match.group(3)),
                "source_file": match.group(1),
            }
        )
    if [item["case_id"] for item in cases] != sorted(
        cast("str", item["case_id"]) for item in cases
    ):
        raise _WorkerValidationError("cases are not canonically ordered")
    if {item["evaluation_role"] for item in cases} != {"calibration", "candidate"}:
        raise _WorkerValidationError("development roles are incomplete")
    return {
        "cases": cases,
        "corpus_root": corpus_root,
        "files": files,
        "output_root": output_root,
    }


def _write_case(
    *, output_root: Path, case: Mapping[str, object], image_bytes: bytes, ground_truth: str
) -> dict[str, object]:
    truth_bytes = ground_truth.encode()
    if not image_bytes or len(image_bytes) > _MAX_IMAGE_BYTES:
        raise _WorkerValidationError("image bytes are outside bounds")
    if hashlib.sha256(image_bytes).hexdigest() != case["input_sha256"]:
        raise _WorkerValidationError("selected image hash drifted")
    if hashlib.sha256(truth_bytes).hexdigest() != case["ground_truth_sha256"]:
        raise _WorkerValidationError("selected ground truth hash drifted")
    case_id = cast("str", case["case_id"])
    case_dir = output_root / case_id
    case_dir.mkdir()
    input_ref = f"{case_id}/input.bin"
    truth_ref = f"{case_id}/ground_truth.txt"
    (output_root / input_ref).write_bytes(image_bytes)
    (output_root / truth_ref).write_bytes(truth_bytes)
    return {
        "case_id": case_id,
        "ground_truth_ref": truth_ref,
        "ground_truth_sha256": case["ground_truth_sha256"],
        "ground_truth_size_bytes": len(truth_bytes),
        "input_ref": input_ref,
        "input_sha256": case["input_sha256"],
        "input_size_bytes": len(image_bytes),
        "source_case_ref": case["source_case_ref"],
        "source_split": case["source_split"],
    }


def _materialize(request: Mapping[str, object], *, pq: object, pa: object) -> dict[str, object]:
    corpus_root = cast("Path", request["corpus_root"])
    output_root = cast("Path", request["output_root"])
    files = cast("dict[str, dict[str, object]]", request["files"])
    cases = cast("list[dict[str, object]]", request["cases"])
    observations: list[dict[str, object]] = []
    for relative_ref, file_entry in sorted(files.items()):
        selected = [item for item in cases if item["source_file"] == relative_ref]
        if not selected:
            continue
        path = corpus_root.joinpath(*PurePosixPath(relative_ref).parts)
        if _has_link_component(path):
            raise _WorkerValidationError("source file traverses a symlink")
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(corpus_root):
            raise _WorkerValidationError("source file escapes corpus root")
        before = resolved.stat()
        size, digest = _hash_file(resolved, maximum=4_000_000_000)
        if size != file_entry["size_bytes"] or digest != file_entry["sha256"]:
            raise _WorkerValidationError("source file identity drifted")
        with resolved.open("rb") as stream:
            parquet = pq.ParquetFile(stream)
            schema = parquet.schema_arrow
            if schema.names != ["image", "ground_truth"]:
                raise _WorkerValidationError("CORD schema drifted")
            if str(
                schema.field("image").type
            ) != "struct<bytes: binary, path: string>" or not pa.types.is_string(
                schema.field("ground_truth").type
            ):
                raise _WorkerValidationError("CORD field types drifted")
            targets = {cast("int", item["row_index"]): item for item in selected}
            found: set[int] = set()
            row_index = 0
            for batch in parquet.iter_batches(
                batch_size=8, columns=["image", "ground_truth"], use_threads=False
            ):
                for row in batch.to_pylist():
                    target = targets.get(row_index)
                    if target is not None:
                        payload = _object(row, label="CORD row")
                        image = _object(payload.get("image"), label="CORD image")
                        image_bytes = image.get("bytes")
                        if type(image_bytes) is not bytes:
                            raise _WorkerValidationError("CORD image bytes are invalid")
                        observations.append(
                            _write_case(
                                output_root=output_root,
                                case=target,
                                image_bytes=image_bytes,
                                ground_truth=_ground_truth_text(payload.get("ground_truth")),
                            )
                        )
                        found.add(row_index)
                    row_index += 1
                    if found == set(targets):
                        break
                if found == set(targets):
                    break
            if found != set(targets):
                raise _WorkerValidationError("selected CORD row is unavailable")
        after = resolved.stat()
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
        ):
            raise _WorkerValidationError("source file changed during materialization")
    observations.sort(key=lambda item: cast("str", item["case_id"]))
    if len(observations) != len(cases):
        raise _WorkerValidationError("materialized case count drifted")
    runtime = {
        "implementation": platform.python_implementation(),
        "machine": platform.machine().lower(),
        "network_audit_hook_installed": True,
        "network_accessed": False,
        "platform": sys.platform,
        "pyarrow_version": getattr(pa, "__version__", ""),
        "python_version": platform.python_version(),
    }
    if (
        runtime["implementation"] != "CPython"
        or runtime["platform"] != "linux"
        or runtime["machine"] not in {"amd64", "x86_64"}
        or not cast("str", runtime["python_version"]).startswith("3.12.")
        or runtime["pyarrow_version"] != _PYARROW_VERSION
    ):
        raise _WorkerValidationError("Linux adapter runtime identity drifted")
    return {
        "case_count": len(observations),
        "cases": observations,
        "dataset_id": _DATASET_ID,
        "gate_id": _GATE_ID,
        "network_accessed": False,
        "profile_id": _PROFILE_ID,
        "revision_or_release": _REVISION,
        "runtime": runtime,
        "schema_version": _RESULT_SCHEMA,
        "test_holdout_accessed": False,
    }


def main() -> int:
    try:
        if os.environ.get("ZEPHYR_CLOUD_BENCHMARK_NETWORK") != "disabled":
            raise _WorkerValidationError("benchmark network policy is not disabled")
        _install_network_guard()
        request = _parse_request(sys.stdin.buffer.read(_MAX_REQUEST_BYTES + 1))
        import pyarrow as pa
        import pyarrow.parquet as pq
    except (OSError, TypeError, ValueError, importlib.metadata.PackageNotFoundError):
        sys.stderr.write("p6_q01_cloud_linux_cord_worker_rejected\n")
        return 2
    try:
        result = _materialize(request, pq=pq, pa=pa)
        sys.stdout.buffer.write(_canonical_json_bytes(result))
    except (OSError, TypeError, ValueError, pa.ArrowException):
        sys.stderr.write("p6_q01_cloud_linux_cord_worker_rejected\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

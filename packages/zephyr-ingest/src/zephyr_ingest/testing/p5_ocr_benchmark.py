from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import re
import unicodedata
import zlib
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Final, cast

from uns_stream.paddleocr_candidate import PADDLEOCR_V5_PROFILE
from zephyr_ingest._internal.p5_paddleocr_candidate import (
    P5_PADDLEOCR_PROVIDER_ID,
    P5_PADDLEOCR_SCHEMA_VERSION,
    P5PaddleOcrGateConfig,
    P5PaddleOcrRequest,
    run_p5_paddleocr_candidate_v1,
    validate_p5_paddleocr_result_binding_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateResult,
    P5ProviderGateValidationError,
    to_json_safe_p5_provider_payload_v1,
)

P5_Q01_GATE_ID: Final[str] = "Kernel-P-Phase5-P5-Q01"
P5_Q01_BENCHMARK_ID: Final[str] = "p5-q01-ocr-min-v1"
P5_Q01_REPORT_SCHEMA_VERSION: Final[int] = 1
P5_Q01_NORMALIZATION_POLICY: Final[str] = "unicode_nfkc_whitespace_collapse_case_sensitive_v1"
P5_Q01_CORPUS_VERSION: Final[str] = "1.0.0"
P5_Q01_CORPUS_SHA256: Final[str] = (
    "a0537cb2027c8836e8e76e7cc7449fea78b89a48577193ce606d2d72adf67cae"
)
P5_Q01_DEFAULT_CORPUS_ROOT: Final[Path] = (
    Path(__file__).resolve().parents[5] / "benchmarks" / "ocr" / "p5-q01-v1"
)

_CORPUS_FILE_NAME: Final[str] = "corpus.json"
_MAX_JSON_BYTES: Final[int] = 1_000_000
_MAX_ASSET_BYTES: Final[int] = 2_000_000
_MAX_TEXT_CHARS: Final[int] = 100_000
_MAX_IMAGE_DIMENSION: Final[int] = 4096
_MAX_DECOMPRESSED_IMAGE_BYTES: Final[int] = 64 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")
_SECRET_LIKE_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:^|[._-])(?:api[_-]?key|authorization|cookie|password|private[_-]?key|secret|token)(?:$|[._-])",
    re.IGNORECASE,
)
_NUMERIC_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<![A-Za-z0-9])(?:\d{4}[-/]\d{1,2}[-/]\d{1,2}|[-+]?\d[\d,]*(?:\.\d+)?)(?![A-Za-z0-9])"
)
_PNG_SIGNATURE: Final[bytes] = b"\x89PNG\r\n\x1a\n"
_METRIC_FIXTURE_SOURCE_KIND: Final[str] = "metric_fixture"
_G02_PREDICTION_SOURCE_KIND: Final[str] = "p5_g02_candidate"
_G02_VALIDATED_OBSERVATION_SOURCE_KIND: Final[str] = "p5_g02_validated_observation"
_Q01_RUNTIME_OWNERSHIP_TOKEN: Final[object] = object()
_REPORT_NONCLAIMS: Final[tuple[str, ...]] = (
    "ocr_quality_authority_not_claimed",
    "production_ocr_not_claimed",
    "default_ocr_provider_not_claimed",
    "all_document_types_quality_not_claimed",
    "threshold_gate_not_defined",
)


class P5OcrBenchmarkValidationError(ValueError):
    """Raised when a P5-Q01 corpus, prediction set, or report input is invalid."""


@dataclass(frozen=True, slots=True)
class P5OcrGroundTruth:
    case_id: str
    language: str
    document_family: str
    degradation_profile: str
    text: str
    numeric_tokens: tuple[str, ...]
    sha256: str


@dataclass(frozen=True, slots=True)
class P5OcrBenchmarkCase:
    case_id: str
    asset_path: str
    ground_truth_path: str
    input_sha256: str
    asset_bytes: bytes
    ground_truth: P5OcrGroundTruth


@dataclass(frozen=True, slots=True)
class P5OcrBenchmarkCorpus:
    benchmark_id: str
    corpus_version: str
    cases: tuple[P5OcrBenchmarkCase, ...]
    corpus_sha256: str


@dataclass(frozen=True, slots=True)
class P5OcrPrediction:
    case_id: str
    input_sha256: str
    text: str


@dataclass(frozen=True, slots=True)
class P5OcrPredictionSet:
    benchmark_id: str
    prediction_set_id: str
    prediction_source_kind: str
    provider_id: str
    provider_profile: str
    observed_runtime: bool
    predictions: tuple[P5OcrPrediction, ...]
    prediction_set_sha256: str
    runtime_ownership_evidence: object | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class _Q01RuntimeOwnershipEvidence:
    token: object
    prediction_set_sha256: str


@dataclass(frozen=True, slots=True)
class P5OcrG02Observation:
    """One complete G02 request/result pair bound to a benchmark case."""

    request: P5PaddleOcrRequest
    result: P5ProviderGateResult


@dataclass(frozen=True, slots=True)
class _PngFacts:
    bit_depth: int
    color_type: int
    min_luma: int | None
    max_luma: int | None
    distinct_luma_count: int | None


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise P5OcrBenchmarkValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _load_json_object(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise P5OcrBenchmarkValidationError(f"{label} cannot be read: {path.name}") from exc
    if len(raw) > _MAX_JSON_BYTES:
        raise P5OcrBenchmarkValidationError(f"{label} exceeds the JSON size limit")
    try:
        decoded = raw.decode("utf-8")
        value = cast(
            "object",
            json.loads(decoded, object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P5OcrBenchmarkValidationError(f"{label} is not strict UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise P5OcrBenchmarkValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", value), raw


def _require_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        raise P5OcrBenchmarkValidationError(
            f"{label} keys are invalid; missing={missing}, extra={extra}"
        )


def _require_string(
    value: Mapping[str, object],
    key: str,
    *,
    label: str,
    max_chars: int = 256,
) -> str:
    raw = value.get(key)
    if not isinstance(raw, str) or raw == "" or len(raw) > max_chars:
        raise P5OcrBenchmarkValidationError(f"{label}.{key} must be a non-empty string")
    return raw


def _require_identifier(value: Mapping[str, object], key: str, *, label: str) -> str:
    result = _require_string(value, key, label=label, max_chars=128)
    if _IDENTIFIER_RE.fullmatch(result) is None:
        raise P5OcrBenchmarkValidationError(f"{label}.{key} is not a safe identifier")
    return result


def _require_sha256(value: Mapping[str, object], key: str, *, label: str) -> str:
    result = _require_string(value, key, label=label, max_chars=64)
    if _SHA256_RE.fullmatch(result) is None:
        raise P5OcrBenchmarkValidationError(f"{label}.{key} is not a lowercase SHA-256")
    return result


def _require_int(value: Mapping[str, object], key: str, *, label: str) -> int:
    raw = value.get(key)
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise P5OcrBenchmarkValidationError(f"{label}.{key} must be an integer")
    return raw


def _require_bool(value: Mapping[str, object], key: str, *, label: str) -> bool:
    raw = value.get(key)
    if not isinstance(raw, bool):
        raise P5OcrBenchmarkValidationError(f"{label}.{key} must be a boolean")
    return raw


def _require_list(value: Mapping[str, object], key: str, *, label: str) -> list[object]:
    raw = value.get(key)
    if not isinstance(raw, list):
        raise P5OcrBenchmarkValidationError(f"{label}.{key} must be a list")
    return cast("list[object]", raw)


def _safe_relative_path(root: Path, raw_path: str, *, label: str) -> Path:
    _validate_relative_path_value(raw_path, label=label)
    pure = PurePosixPath(raw_path)
    candidate = root.joinpath(*pure.parts)
    try:
        candidate.resolve(strict=False).relative_to(root.resolve(strict=True))
    except (OSError, ValueError) as exc:
        raise P5OcrBenchmarkValidationError(f"{label} escapes the corpus root") from exc
    return candidate


def _validate_relative_path_value(raw_path: object, *, label: str) -> str:
    if (
        not isinstance(raw_path, str)
        or raw_path == ""
        or len(raw_path) > 512
        or "\\" in raw_path
        or ":" in raw_path
        or "\x00" in raw_path
    ):
        raise P5OcrBenchmarkValidationError(f"{label} must be a normalized relative path")
    pure = PurePosixPath(raw_path)
    if (
        pure.is_absolute()
        or ".." in pure.parts
        or "." in pure.parts
        or not pure.parts
        or str(pure) != raw_path
    ):
        raise P5OcrBenchmarkValidationError(f"{label} must be a normalized relative path")
    return raw_path


def normalize_ocr_text_v1(value: str) -> str:
    """Apply the closed P5-Q01 text normalization policy."""
    return " ".join(unicodedata.normalize("NFKC", value).split())


def extract_numeric_tokens_v1(value: str) -> tuple[str, ...]:
    """Extract ordered numeric tokens after P5-Q01 normalization."""
    return tuple(_NUMERIC_TOKEN_RE.findall(normalize_ocr_text_v1(value)))


def levenshtein_distance_v1(reference: Sequence[object], prediction: Sequence[object]) -> int:
    """Return deterministic edit distance with O(min(n, m)) memory."""
    if len(reference) < len(prediction):
        shorter = reference
        longer = prediction
    else:
        shorter = prediction
        longer = reference
    previous = list(range(len(shorter) + 1))
    for longer_index, longer_item in enumerate(longer, start=1):
        current = [longer_index]
        for shorter_index, shorter_item in enumerate(shorter, start=1):
            insertion = current[shorter_index - 1] + 1
            deletion = previous[shorter_index] + 1
            substitution = previous[shorter_index - 1] + (longer_item != shorter_item)
            current.append(min(insertion, deletion, substitution))
        previous = current
    return previous[-1]


def compute_ocr_text_metrics_v1(reference: str, prediction: str) -> dict[str, object]:
    """Compute closed CER/WER and numeric exact-match metrics for one case."""
    normalized_reference = normalize_ocr_text_v1(reference)
    normalized_prediction = normalize_ocr_text_v1(prediction)
    if normalized_reference == "":
        raise P5OcrBenchmarkValidationError("normalized ground truth must not be empty")

    reference_words = normalized_reference.split(" ")
    prediction_words = normalized_prediction.split(" ") if normalized_prediction else []
    character_errors = levenshtein_distance_v1(
        tuple(normalized_reference), tuple(normalized_prediction)
    )
    word_errors = levenshtein_distance_v1(reference_words, prediction_words)
    reference_numbers = extract_numeric_tokens_v1(normalized_reference)
    prediction_numbers = extract_numeric_tokens_v1(normalized_prediction)
    numeric_matches = sum((Counter(reference_numbers) & Counter(prediction_numbers)).values())
    numeric_denominator = max(len(reference_numbers), len(prediction_numbers))
    numeric_rate: float | None = None
    if numeric_denominator > 0:
        numeric_rate = round(numeric_matches / numeric_denominator, 12)

    return {
        "reference_character_count": len(normalized_reference),
        "prediction_character_count": len(normalized_prediction),
        "character_error_count": character_errors,
        "cer": round(character_errors / len(normalized_reference), 12),
        "reference_word_count": len(reference_words),
        "prediction_word_count": len(prediction_words),
        "word_error_count": word_errors,
        "wer": round(word_errors / len(reference_words), 12),
        "reference_numeric_token_count": len(reference_numbers),
        "prediction_numeric_token_count": len(prediction_numbers),
        "numeric_exact_token_match_count": numeric_matches,
        "numeric_exact_token_rate": numeric_rate,
        "numeric_sequence_exact_match": reference_numbers == prediction_numbers,
    }


def _load_asset(path: Path, *, expected_sha256: str, label: str) -> tuple[bytes, _PngFacts]:
    try:
        encoded = path.read_bytes()
    except OSError as exc:
        raise P5OcrBenchmarkValidationError(f"{label} cannot be read") from exc
    if len(encoded) > _MAX_ASSET_BYTES * 2:
        raise P5OcrBenchmarkValidationError(f"{label} encoded asset exceeds the size limit")
    try:
        decoded = base64.b64decode(encoded.strip(), validate=True)
    except (binascii.Error, ValueError) as exc:
        raise P5OcrBenchmarkValidationError(f"{label} is not strict base64") from exc
    if not decoded or len(decoded) > _MAX_ASSET_BYTES:
        raise P5OcrBenchmarkValidationError(f"{label} decoded asset size is invalid")
    if _sha256_bytes(decoded) != expected_sha256:
        raise P5OcrBenchmarkValidationError(f"{label} SHA-256 does not match corpus.json")
    return decoded, _validate_png_bytes(decoded, label=label)


def _paeth_predictor(left: int, above: int, upper_left: int) -> int:
    prediction = left + above - upper_left
    left_distance = abs(prediction - left)
    above_distance = abs(prediction - above)
    upper_left_distance = abs(prediction - upper_left)
    if left_distance <= above_distance and left_distance <= upper_left_distance:
        return left
    if above_distance <= upper_left_distance:
        return above
    return upper_left


def _decode_png_scanlines(
    value: bytes,
    *,
    height: int,
    row_bytes: int,
    bytes_per_pixel: int,
    label: str,
) -> tuple[bytes, ...]:
    rows: list[bytes] = []
    previous = bytes(row_bytes)
    offset = 0
    for _ in range(height):
        filter_type = value[offset]
        if filter_type > 4:
            raise P5OcrBenchmarkValidationError(f"{label} PNG row filter is invalid")
        encoded = value[offset + 1 : offset + 1 + row_bytes]
        decoded = bytearray(row_bytes)
        for index, raw_byte in enumerate(encoded):
            left = decoded[index - bytes_per_pixel] if index >= bytes_per_pixel else 0
            above = previous[index]
            upper_left = previous[index - bytes_per_pixel] if index >= bytes_per_pixel else 0
            if filter_type == 0:
                predictor = 0
            elif filter_type == 1:
                predictor = left
            elif filter_type == 2:
                predictor = above
            elif filter_type == 3:
                predictor = (left + above) // 2
            else:
                predictor = _paeth_predictor(left, above, upper_left)
            decoded[index] = (raw_byte + predictor) & 0xFF
        row = bytes(decoded)
        rows.append(row)
        previous = row
        offset += row_bytes + 1
    return tuple(rows)


def _validate_png_bytes(value: bytes, *, label: str) -> _PngFacts:
    if not value.startswith(_PNG_SIGNATURE):
        raise P5OcrBenchmarkValidationError(f"{label} is not a PNG image")
    offset = len(_PNG_SIGNATURE)
    chunk_index = 0
    saw_ihdr = False
    saw_iend = False
    saw_plte = False
    saw_non_idat_after_idat = False
    idat_parts: list[bytes] = []
    width = 0
    height = 0
    bit_depth = 0
    color_type = 0
    while offset < len(value):
        if offset + 12 > len(value):
            raise P5OcrBenchmarkValidationError(f"{label} has a truncated PNG chunk")
        chunk_length = int.from_bytes(value[offset : offset + 4], byteorder="big")
        chunk_type = value[offset + 4 : offset + 8]
        chunk_end = offset + 12 + chunk_length
        if chunk_length > _MAX_ASSET_BYTES or chunk_end > len(value):
            raise P5OcrBenchmarkValidationError(f"{label} has an invalid PNG chunk length")
        chunk_data = value[offset + 8 : offset + 8 + chunk_length]
        expected_crc = int.from_bytes(value[offset + 8 + chunk_length : chunk_end], byteorder="big")
        actual_crc = zlib.crc32(chunk_data, zlib.crc32(chunk_type)) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            raise P5OcrBenchmarkValidationError(f"{label} has an invalid PNG chunk checksum")
        if chunk_index == 0 and chunk_type != b"IHDR":
            raise P5OcrBenchmarkValidationError(f"{label} PNG must start with IHDR")
        if (
            len(chunk_type) != 4
            or any(not (65 <= value <= 90 or 97 <= value <= 122) for value in chunk_type)
            or not 65 <= chunk_type[2] <= 90
        ):
            raise P5OcrBenchmarkValidationError(f"{label} PNG chunk type is invalid")
        if chunk_type == b"IHDR":
            if saw_ihdr or chunk_length != 13:
                raise P5OcrBenchmarkValidationError(f"{label} PNG IHDR is invalid")
            saw_ihdr = True
            width = int.from_bytes(chunk_data[0:4], byteorder="big")
            height = int.from_bytes(chunk_data[4:8], byteorder="big")
            if not (1 <= width <= _MAX_IMAGE_DIMENSION and 1 <= height <= _MAX_IMAGE_DIMENSION):
                raise P5OcrBenchmarkValidationError(f"{label} PNG dimensions are outside limits")
            bit_depth = chunk_data[8]
            color_type = chunk_data[9]
            allowed_bit_depths = {
                0: frozenset({1, 2, 4, 8, 16}),
                2: frozenset({8, 16}),
                4: frozenset({8, 16}),
                6: frozenset({8, 16}),
            }
            if (
                color_type not in allowed_bit_depths
                or bit_depth not in allowed_bit_depths[color_type]
            ):
                raise P5OcrBenchmarkValidationError(f"{label} PNG color mode is unsupported")
            if chunk_data[10] != 0 or chunk_data[11] != 0 or chunk_data[12] != 0:
                raise P5OcrBenchmarkValidationError(
                    f"{label} PNG compression, filter, or interlace mode is unsupported"
                )
        elif chunk_type == b"IDAT":
            if not saw_ihdr or saw_non_idat_after_idat:
                raise P5OcrBenchmarkValidationError(f"{label} PNG IDAT ordering is invalid")
            idat_parts.append(chunk_data)
        elif chunk_type == b"PLTE":
            if (
                not saw_ihdr
                or saw_plte
                or idat_parts
                or color_type in {0, 4}
                or not 3 <= chunk_length <= 768
                or chunk_length % 3 != 0
            ):
                raise P5OcrBenchmarkValidationError(f"{label} PNG PLTE is invalid")
            saw_plte = True
        elif chunk_type == b"IEND":
            if chunk_length != 0 or chunk_end != len(value):
                raise P5OcrBenchmarkValidationError(f"{label} PNG IEND is invalid")
            saw_iend = True
            offset = chunk_end
            break
        elif 65 <= chunk_type[0] <= 90:
            raise P5OcrBenchmarkValidationError(
                f"{label} PNG contains an unsupported critical chunk"
            )
        elif idat_parts:
            saw_non_idat_after_idat = True
        offset = chunk_end
        chunk_index += 1
    if not saw_ihdr or not idat_parts or not saw_iend or offset != len(value):
        raise P5OcrBenchmarkValidationError(f"{label} PNG structure is incomplete")
    samples_per_pixel = {0: 1, 2: 3, 4: 2, 6: 4}[color_type]
    bits_per_pixel = samples_per_pixel * bit_depth
    row_bytes = (width * bits_per_pixel + 7) // 8
    expected_decompressed_bytes = height * (row_bytes + 1)
    if expected_decompressed_bytes > _MAX_DECOMPRESSED_IMAGE_BYTES:
        raise P5OcrBenchmarkValidationError(f"{label} PNG decoded image exceeds the size limit")
    decompressor = zlib.decompressobj()
    try:
        decompressed = decompressor.decompress(
            b"".join(idat_parts), expected_decompressed_bytes + 1
        )
    except zlib.error as exc:
        raise P5OcrBenchmarkValidationError(f"{label} PNG image data is invalid") from exc
    if (
        len(decompressed) != expected_decompressed_bytes
        or decompressor.unconsumed_tail
        or not decompressor.eof
        or decompressor.unused_data
    ):
        raise P5OcrBenchmarkValidationError(f"{label} PNG scanline data is invalid")
    bytes_per_pixel = max(1, (bits_per_pixel + 7) // 8)
    rows = _decode_png_scanlines(
        decompressed,
        height=height,
        row_bytes=row_bytes,
        bytes_per_pixel=bytes_per_pixel,
        label=label,
    )
    if color_type == 0 and bit_depth == 8:
        luma_values = {value for row in rows for value in row}
        return _PngFacts(
            bit_depth=bit_depth,
            color_type=color_type,
            min_luma=min(luma_values),
            max_luma=max(luma_values),
            distinct_luma_count=len(luma_values),
        )
    return _PngFacts(
        bit_depth=bit_depth,
        color_type=color_type,
        min_luma=None,
        max_luma=None,
        distinct_luma_count=None,
    )


def _validate_degradation_profile(
    *,
    case_id: str,
    degradation_profile: str,
    png_facts: _PngFacts,
) -> None:
    if degradation_profile != "mild_blur_low_contrast":
        return
    if (
        png_facts.bit_depth != 8
        or png_facts.color_type != 0
        or png_facts.min_luma is None
        or png_facts.max_luma is None
        or png_facts.distinct_luma_count is None
        or png_facts.min_luma <= 0
        or png_facts.max_luma >= 255
        or not 20 <= png_facts.max_luma - png_facts.min_luma <= 180
        or png_facts.distinct_luma_count < 16
    ):
        raise P5OcrBenchmarkValidationError(
            f"corpus asset {case_id} does not match mild_blur_low_contrast image facts"
        )


def _load_ground_truth(
    path: Path,
    *,
    case_id: str,
    expected_sha256: str,
) -> P5OcrGroundTruth:
    value, raw = _load_json_object(path, label=f"ground truth {case_id}")
    _require_exact_keys(
        value,
        expected=frozenset(
            {
                "schema_version",
                "case_id",
                "language",
                "document_family",
                "degradation_profile",
                "text",
                "numeric_tokens",
                "annotation_status",
            }
        ),
        label=f"ground truth {case_id}",
    )
    if _require_int(value, "schema_version", label=f"ground truth {case_id}") != 1:
        raise P5OcrBenchmarkValidationError("ground truth schema_version must be 1")
    if _require_identifier(value, "case_id", label="ground truth") != case_id:
        raise P5OcrBenchmarkValidationError(f"ground truth case_id mismatch for {case_id}")
    annotation_status = _require_string(value, "annotation_status", label="ground truth")
    if annotation_status != "project_generated_exact_text_v1":
        raise P5OcrBenchmarkValidationError("ground truth annotation_status is invalid")
    text = _require_string(
        value,
        "text",
        label=f"ground truth {case_id}",
        max_chars=_MAX_TEXT_CHARS,
    )
    if normalize_ocr_text_v1(text) == "":
        raise P5OcrBenchmarkValidationError(f"ground truth {case_id} normalizes to empty text")
    raw_numeric_tokens = _require_list(value, "numeric_tokens", label="ground truth")
    numeric_tokens: list[str] = []
    for item in raw_numeric_tokens:
        if not isinstance(item, str) or item == "":
            raise P5OcrBenchmarkValidationError("ground truth numeric_tokens are invalid")
        numeric_tokens.append(item)
    if tuple(numeric_tokens) != extract_numeric_tokens_v1(text):
        raise P5OcrBenchmarkValidationError(
            f"ground truth {case_id} numeric_tokens do not match the closed extractor"
        )
    actual_sha256 = _sha256_bytes(raw)
    if actual_sha256 != expected_sha256:
        raise P5OcrBenchmarkValidationError(
            f"ground truth {case_id} SHA-256 does not match corpus.json"
        )
    return P5OcrGroundTruth(
        case_id=case_id,
        language=_require_identifier(value, "language", label="ground truth"),
        document_family=_require_identifier(value, "document_family", label="ground truth"),
        degradation_profile=_require_identifier(value, "degradation_profile", label="ground truth"),
        text=text,
        numeric_tokens=tuple(numeric_tokens),
        sha256=actual_sha256,
    )


def _corpus_identity(corpus: P5OcrBenchmarkCorpus) -> dict[str, object]:
    return {
        "benchmark_id": corpus.benchmark_id,
        "corpus_version": corpus.corpus_version,
        "normalization_policy": P5_Q01_NORMALIZATION_POLICY,
        "cases": [
            {
                "case_id": case.case_id,
                "asset_path": case.asset_path,
                "ground_truth_path": case.ground_truth_path,
                "input_sha256": case.input_sha256,
                "ground_truth_sha256": case.ground_truth.sha256,
                "ground_truth_semantics": {
                    "language": case.ground_truth.language,
                    "document_family": case.ground_truth.document_family,
                    "degradation_profile": case.ground_truth.degradation_profile,
                    "text_sha256": _sha256_bytes(case.ground_truth.text.encode("utf-8")),
                    "numeric_tokens": list(case.ground_truth.numeric_tokens),
                },
            }
            for case in corpus.cases
        ],
    }


def _validate_corpus(corpus: P5OcrBenchmarkCorpus) -> None:
    raw_corpus = cast("object", corpus)
    if not isinstance(raw_corpus, P5OcrBenchmarkCorpus):
        raise P5OcrBenchmarkValidationError("corpus has an invalid type")
    validated_corpus = raw_corpus
    if validated_corpus.benchmark_id != P5_Q01_BENCHMARK_ID:
        raise P5OcrBenchmarkValidationError("corpus benchmark_id is invalid")
    raw_corpus_version = cast("object", validated_corpus.corpus_version)
    if (
        not isinstance(raw_corpus_version, str)
        or _IDENTIFIER_RE.fullmatch(raw_corpus_version) is None
        or _SECRET_LIKE_IDENTIFIER_RE.search(raw_corpus_version)
    ):
        raise P5OcrBenchmarkValidationError("corpus_version is not a safe identifier")
    if raw_corpus_version != P5_Q01_CORPUS_VERSION:
        raise P5OcrBenchmarkValidationError("corpus_version is not the pinned Q01 version")
    raw_cases = cast("object", validated_corpus.cases)
    if not isinstance(raw_cases, tuple):
        raise P5OcrBenchmarkValidationError("corpus cases are invalid")
    case_values = cast("tuple[object, ...]", raw_cases)
    if not 1 <= len(case_values) <= 100:
        raise P5OcrBenchmarkValidationError("corpus cases are invalid")

    seen_ids: set[str] = set()
    seen_paths: set[str] = set()
    validated_cases: list[P5OcrBenchmarkCase] = []
    for raw_case in case_values:
        if not isinstance(raw_case, P5OcrBenchmarkCase):
            raise P5OcrBenchmarkValidationError("corpus case has an invalid type")
        case = raw_case
        raw_ground_truth = cast("object", case.ground_truth)
        if not isinstance(raw_ground_truth, P5OcrGroundTruth):
            raise P5OcrBenchmarkValidationError("ground truth has an invalid type")
        ground_truth = raw_ground_truth
        for label, value in (
            ("case_id", case.case_id),
            ("ground_truth.case_id", ground_truth.case_id),
            ("ground_truth.language", ground_truth.language),
            ("ground_truth.document_family", ground_truth.document_family),
            ("ground_truth.degradation_profile", ground_truth.degradation_profile),
        ):
            raw_value = cast("object", value)
            if (
                not isinstance(raw_value, str)
                or _IDENTIFIER_RE.fullmatch(raw_value) is None
                or _SECRET_LIKE_IDENTIFIER_RE.search(raw_value)
            ):
                raise P5OcrBenchmarkValidationError(f"{label} is not a safe identifier")
        if ground_truth.case_id != case.case_id:
            raise P5OcrBenchmarkValidationError("ground truth case_id does not match its case")
        if case.case_id in seen_ids:
            raise P5OcrBenchmarkValidationError("corpus case_ids must be unique")
        seen_ids.add(case.case_id)

        asset_path = _validate_relative_path_value(case.asset_path, label="case.asset_path")
        truth_path = _validate_relative_path_value(
            case.ground_truth_path,
            label="case.ground_truth_path",
        )
        if not asset_path.endswith(".png.base64") or not truth_path.endswith(".json"):
            raise P5OcrBenchmarkValidationError("corpus case paths have invalid file types")
        if asset_path in seen_paths or truth_path in seen_paths:
            raise P5OcrBenchmarkValidationError("corpus paths must be unique")
        seen_paths.update((asset_path, truth_path))

        raw_input_sha256 = cast("object", case.input_sha256)
        if not isinstance(raw_input_sha256, str) or _SHA256_RE.fullmatch(raw_input_sha256) is None:
            raise P5OcrBenchmarkValidationError("case input_sha256 is invalid")
        raw_asset_bytes = cast("object", case.asset_bytes)
        if (
            not isinstance(raw_asset_bytes, bytes)
            or not 1 <= len(raw_asset_bytes) <= _MAX_ASSET_BYTES
        ):
            raise P5OcrBenchmarkValidationError("case asset_bytes are invalid")
        if _sha256_bytes(raw_asset_bytes) != raw_input_sha256:
            raise P5OcrBenchmarkValidationError("case input_sha256 does not match asset_bytes")
        png_facts = _validate_png_bytes(raw_asset_bytes, label=f"corpus asset {case.case_id}")
        _validate_degradation_profile(
            case_id=case.case_id,
            degradation_profile=ground_truth.degradation_profile,
            png_facts=png_facts,
        )

        raw_ground_truth_sha256 = cast("object", ground_truth.sha256)
        if (
            not isinstance(raw_ground_truth_sha256, str)
            or _SHA256_RE.fullmatch(raw_ground_truth_sha256) is None
        ):
            raise P5OcrBenchmarkValidationError("ground truth sha256 is invalid")
        raw_ground_truth_text = cast("object", ground_truth.text)
        if (
            not isinstance(raw_ground_truth_text, str)
            or not 1 <= len(raw_ground_truth_text) <= _MAX_TEXT_CHARS
            or normalize_ocr_text_v1(raw_ground_truth_text) == ""
        ):
            raise P5OcrBenchmarkValidationError("ground truth text is invalid")
        raw_numeric_tokens = cast("object", ground_truth.numeric_tokens)
        if not isinstance(raw_numeric_tokens, tuple):
            raise P5OcrBenchmarkValidationError("ground truth numeric_tokens are invalid")
        numeric_token_values = cast("tuple[object, ...]", raw_numeric_tokens)
        if any(not isinstance(item, str) or item == "" for item in numeric_token_values):
            raise P5OcrBenchmarkValidationError("ground truth numeric_tokens are invalid")
        numeric_tokens = cast("tuple[str, ...]", numeric_token_values)
        if numeric_tokens != extract_numeric_tokens_v1(raw_ground_truth_text):
            raise P5OcrBenchmarkValidationError(
                "ground truth numeric_tokens do not match the closed extractor"
            )
        validated_cases.append(case)

    ordered_ids = tuple(sorted(seen_ids))
    actual_ids = tuple(case.case_id for case in validated_cases)
    if actual_ids != ordered_ids:
        raise P5OcrBenchmarkValidationError("corpus cases must be sorted by case_id")
    raw_corpus_sha256 = cast("object", validated_corpus.corpus_sha256)
    if not isinstance(raw_corpus_sha256, str) or _SHA256_RE.fullmatch(raw_corpus_sha256) is None:
        raise P5OcrBenchmarkValidationError("corpus_sha256 is invalid")
    expected_sha256 = _sha256_bytes(_canonical_json_bytes(_corpus_identity(validated_corpus)))
    if raw_corpus_sha256 != expected_sha256:
        raise P5OcrBenchmarkValidationError("corpus_sha256 does not match corpus content")
    if raw_corpus_sha256 != P5_Q01_CORPUS_SHA256:
        raise P5OcrBenchmarkValidationError("corpus_sha256 is not the pinned Q01 corpus identity")


def load_p5_ocr_benchmark_corpus_v1(root: Path) -> P5OcrBenchmarkCorpus:
    """Load and validate the complete versioned P5-Q01 corpus."""
    corpus_root = root.resolve(strict=True)
    value, _ = _load_json_object(corpus_root / _CORPUS_FILE_NAME, label="corpus manifest")
    _require_exact_keys(
        value,
        expected=frozenset(
            {
                "schema_version",
                "benchmark_id",
                "corpus_version",
                "scope",
                "normalization_policy",
                "asset_encoding",
                "cases",
                "nonclaims",
            }
        ),
        label="corpus manifest",
    )
    if _require_int(value, "schema_version", label="corpus manifest") != 1:
        raise P5OcrBenchmarkValidationError("corpus schema_version must be 1")
    benchmark_id = _require_identifier(value, "benchmark_id", label="corpus manifest")
    if benchmark_id != P5_Q01_BENCHMARK_ID:
        raise P5OcrBenchmarkValidationError("corpus benchmark_id is invalid")
    if _require_string(value, "normalization_policy", label="corpus manifest") != (
        P5_Q01_NORMALIZATION_POLICY
    ):
        raise P5OcrBenchmarkValidationError("corpus normalization_policy is invalid")
    if _require_string(value, "asset_encoding", label="corpus manifest") != "png_base64_v1":
        raise P5OcrBenchmarkValidationError("corpus asset_encoding is invalid")
    _require_string(value, "scope", label="corpus manifest", max_chars=512)
    _require_list(value, "nonclaims", label="corpus manifest")
    raw_cases = _require_list(value, "cases", label="corpus manifest")
    if not 1 <= len(raw_cases) <= 100:
        raise P5OcrBenchmarkValidationError("corpus must contain between 1 and 100 cases")

    cases: list[P5OcrBenchmarkCase] = []
    seen_case_ids: set[str] = set()
    seen_paths: set[str] = set()
    for index, raw_case in enumerate(raw_cases):
        if not isinstance(raw_case, dict):
            raise P5OcrBenchmarkValidationError(f"corpus case {index} must be an object")
        case = cast("dict[str, object]", raw_case)
        _require_exact_keys(
            case,
            expected=frozenset(
                {
                    "case_id",
                    "asset_path",
                    "ground_truth_path",
                    "input_sha256",
                    "ground_truth_sha256",
                }
            ),
            label=f"corpus case {index}",
        )
        case_id = _require_identifier(case, "case_id", label=f"corpus case {index}")
        if case_id in seen_case_ids:
            raise P5OcrBenchmarkValidationError(f"duplicate corpus case_id: {case_id}")
        seen_case_ids.add(case_id)
        asset_relative = _require_string(case, "asset_path", label=f"corpus case {case_id}")
        truth_relative = _require_string(case, "ground_truth_path", label=f"corpus case {case_id}")
        if asset_relative in seen_paths or truth_relative in seen_paths:
            raise P5OcrBenchmarkValidationError("corpus paths must be unique")
        seen_paths.update((asset_relative, truth_relative))
        input_sha256 = _require_sha256(case, "input_sha256", label=f"corpus case {case_id}")
        truth_sha256 = _require_sha256(case, "ground_truth_sha256", label=f"corpus case {case_id}")
        asset_path = _safe_relative_path(
            corpus_root, asset_relative, label=f"corpus case {case_id}.asset_path"
        )
        truth_path = _safe_relative_path(
            corpus_root, truth_relative, label=f"corpus case {case_id}.ground_truth_path"
        )
        ground_truth = _load_ground_truth(
            truth_path,
            case_id=case_id,
            expected_sha256=truth_sha256,
        )
        asset_bytes, png_facts = _load_asset(
            asset_path, expected_sha256=input_sha256, label=f"corpus asset {case_id}"
        )
        _validate_degradation_profile(
            case_id=case_id,
            degradation_profile=ground_truth.degradation_profile,
            png_facts=png_facts,
        )
        cases.append(
            P5OcrBenchmarkCase(
                case_id=case_id,
                asset_path=asset_relative,
                ground_truth_path=truth_relative,
                input_sha256=input_sha256,
                asset_bytes=asset_bytes,
                ground_truth=ground_truth,
            )
        )
    ordered_cases = tuple(sorted(cases, key=lambda item: item.case_id))
    if tuple(case.case_id for case in cases) != tuple(case.case_id for case in ordered_cases):
        raise P5OcrBenchmarkValidationError("corpus cases must be sorted by case_id")
    corpus_version = _require_string(value, "corpus_version", label="corpus manifest")
    provisional = P5OcrBenchmarkCorpus(
        benchmark_id=benchmark_id,
        corpus_version=corpus_version,
        cases=ordered_cases,
        corpus_sha256="0" * 64,
    )
    corpus = P5OcrBenchmarkCorpus(
        benchmark_id=benchmark_id,
        corpus_version=corpus_version,
        cases=ordered_cases,
        corpus_sha256=_sha256_bytes(_canonical_json_bytes(_corpus_identity(provisional))),
    )
    _validate_corpus(corpus)
    return corpus


def _prediction_set_identity(
    *,
    benchmark_id: str,
    prediction_set_id: str,
    prediction_source_kind: str,
    provider_id: str,
    provider_profile: str,
    observed_runtime: bool,
    predictions: Sequence[P5OcrPrediction],
) -> dict[str, object]:
    return {
        "benchmark_id": benchmark_id,
        "prediction_set_id": prediction_set_id,
        "prediction_source_kind": prediction_source_kind,
        "provider_id": provider_id,
        "provider_profile": provider_profile,
        "observed_runtime": observed_runtime,
        "cases": [
            {
                "case_id": prediction.case_id,
                "input_sha256": prediction.input_sha256,
                "text_sha256": _sha256_bytes(prediction.text.encode("utf-8")),
            }
            for prediction in predictions
        ],
    }


def _validate_prediction_source_fields(
    *,
    prediction_source_kind: str,
    provider_id: str,
    provider_profile: str,
    observed_runtime: bool,
) -> None:
    if prediction_source_kind == _METRIC_FIXTURE_SOURCE_KIND:
        if observed_runtime or provider_id != "fixture-non-provider":
            raise P5OcrBenchmarkValidationError(
                "metric fixtures cannot claim observed provider runtime"
            )
        return
    if prediction_source_kind == _G02_PREDICTION_SOURCE_KIND:
        if (
            not observed_runtime
            or provider_id != P5_PADDLEOCR_PROVIDER_ID
            or provider_profile != PADDLEOCR_V5_PROFILE
        ):
            raise P5OcrBenchmarkValidationError(
                "G02 predictions require the accepted provider profile and observed runtime"
            )
        return
    if prediction_source_kind == _G02_VALIDATED_OBSERVATION_SOURCE_KIND:
        if (
            observed_runtime
            or provider_id != P5_PADDLEOCR_PROVIDER_ID
            or provider_profile != PADDLEOCR_V5_PROFILE
        ):
            raise P5OcrBenchmarkValidationError(
                "caller-supplied G02 observations must not claim observed runtime"
            )
        return
    raise P5OcrBenchmarkValidationError("prediction_source_kind is outside the closed Q01 set")


def _validate_prediction_set(
    *,
    corpus: P5OcrBenchmarkCorpus,
    prediction_set: P5OcrPredictionSet,
) -> None:
    _validate_corpus(corpus)
    if prediction_set.benchmark_id != corpus.benchmark_id:
        raise P5OcrBenchmarkValidationError("prediction set does not target this corpus")
    for label, value in (
        ("prediction_set_id", prediction_set.prediction_set_id),
        ("prediction_source_kind", prediction_set.prediction_source_kind),
        ("provider_id", prediction_set.provider_id),
        ("provider_profile", prediction_set.provider_profile),
    ):
        raw_value = cast("object", value)
        if not isinstance(raw_value, str) or _IDENTIFIER_RE.fullmatch(raw_value) is None:
            raise P5OcrBenchmarkValidationError(f"{label} is not a safe identifier")
    if type(prediction_set.observed_runtime) is not bool:
        raise P5OcrBenchmarkValidationError("observed_runtime must be a boolean")
    _validate_prediction_source_fields(
        prediction_source_kind=prediction_set.prediction_source_kind,
        provider_id=prediction_set.provider_id,
        provider_profile=prediction_set.provider_profile,
        observed_runtime=prediction_set.observed_runtime,
    )
    if prediction_set.observed_runtime:
        runtime_evidence = prediction_set.runtime_ownership_evidence
        if (
            not isinstance(runtime_evidence, _Q01RuntimeOwnershipEvidence)
            or runtime_evidence.token is not _Q01_RUNTIME_OWNERSHIP_TOKEN
            or runtime_evidence.prediction_set_sha256 != prediction_set.prediction_set_sha256
        ):
            raise P5OcrBenchmarkValidationError(
                "observed runtime requires content-bound Q01-owned execution evidence"
            )
    if (
        not prediction_set.observed_runtime
        and prediction_set.runtime_ownership_evidence is not None
    ):
        raise P5OcrBenchmarkValidationError(
            "non-runtime predictions must not carry runtime ownership evidence"
        )
    expected_ids = tuple(case.case_id for case in corpus.cases)
    actual_ids = tuple(prediction.case_id for prediction in prediction_set.predictions)
    if actual_ids != expected_ids:
        raise P5OcrBenchmarkValidationError(
            "prediction cases must exactly match corpus cases; "
            f"expected={expected_ids}, actual={actual_ids}"
        )
    corpus_by_id = {case.case_id: case for case in corpus.cases}
    for prediction in prediction_set.predictions:
        raw_text = cast("object", prediction.text)
        if not isinstance(raw_text, str) or len(raw_text) > _MAX_TEXT_CHARS:
            raise P5OcrBenchmarkValidationError(f"prediction {prediction.case_id} text is invalid")
        if prediction.input_sha256 != corpus_by_id[prediction.case_id].input_sha256:
            raise P5OcrBenchmarkValidationError(
                f"prediction {prediction.case_id} input_sha256 does not match the corpus"
            )
    identity = _prediction_set_identity(
        benchmark_id=prediction_set.benchmark_id,
        prediction_set_id=prediction_set.prediction_set_id,
        prediction_source_kind=prediction_set.prediction_source_kind,
        provider_id=prediction_set.provider_id,
        provider_profile=prediction_set.provider_profile,
        observed_runtime=prediction_set.observed_runtime,
        predictions=prediction_set.predictions,
    )
    expected_sha256 = _sha256_bytes(_canonical_json_bytes(identity))
    if prediction_set.prediction_set_sha256 != expected_sha256:
        raise P5OcrBenchmarkValidationError("prediction_set_sha256 does not match its content")


def _build_prediction_set(
    *,
    corpus: P5OcrBenchmarkCorpus,
    prediction_set_id: str,
    prediction_source_kind: str,
    provider_id: str,
    provider_profile: str,
    observed_runtime: bool,
    predictions: Sequence[P5OcrPrediction],
    runtime_owned: bool = False,
) -> P5OcrPredictionSet:
    _validate_corpus(corpus)
    for label, value in (
        ("prediction_set_id", prediction_set_id),
        ("prediction_source_kind", prediction_source_kind),
        ("provider_id", provider_id),
        ("provider_profile", provider_profile),
    ):
        if _IDENTIFIER_RE.fullmatch(value) is None:
            raise P5OcrBenchmarkValidationError(f"{label} is not a safe identifier")
    if type(observed_runtime) is not bool:
        raise P5OcrBenchmarkValidationError("observed_runtime must be a boolean")
    if type(runtime_owned) is not bool or runtime_owned != observed_runtime:
        raise P5OcrBenchmarkValidationError("runtime ownership must exactly match observed_runtime")
    _validate_prediction_source_fields(
        prediction_source_kind=prediction_source_kind,
        provider_id=provider_id,
        provider_profile=provider_profile,
        observed_runtime=observed_runtime,
    )
    ordered = tuple(sorted(predictions, key=lambda item: item.case_id))
    expected_ids = tuple(case.case_id for case in corpus.cases)
    actual_ids = tuple(prediction.case_id for prediction in ordered)
    if actual_ids != expected_ids:
        raise P5OcrBenchmarkValidationError(
            "prediction cases must exactly match corpus cases; "
            f"expected={expected_ids}, actual={actual_ids}"
        )
    corpus_by_id = {case.case_id: case for case in corpus.cases}
    for prediction in ordered:
        if len(prediction.text) > _MAX_TEXT_CHARS:
            raise P5OcrBenchmarkValidationError(
                f"prediction {prediction.case_id} exceeds the text limit"
            )
        if prediction.input_sha256 != corpus_by_id[prediction.case_id].input_sha256:
            raise P5OcrBenchmarkValidationError(
                f"prediction {prediction.case_id} input_sha256 does not match the corpus"
            )
    identity = _prediction_set_identity(
        benchmark_id=corpus.benchmark_id,
        prediction_set_id=prediction_set_id,
        prediction_source_kind=prediction_source_kind,
        provider_id=provider_id,
        provider_profile=provider_profile,
        observed_runtime=observed_runtime,
        predictions=ordered,
    )
    prediction_set_sha256 = _sha256_bytes(_canonical_json_bytes(identity))
    runtime_evidence = (
        _Q01RuntimeOwnershipEvidence(
            token=_Q01_RUNTIME_OWNERSHIP_TOKEN,
            prediction_set_sha256=prediction_set_sha256,
        )
        if runtime_owned
        else None
    )
    result = P5OcrPredictionSet(
        benchmark_id=corpus.benchmark_id,
        prediction_set_id=prediction_set_id,
        prediction_source_kind=prediction_source_kind,
        provider_id=provider_id,
        provider_profile=provider_profile,
        observed_runtime=observed_runtime,
        predictions=ordered,
        prediction_set_sha256=prediction_set_sha256,
        runtime_ownership_evidence=runtime_evidence,
    )
    _validate_prediction_set(corpus=corpus, prediction_set=result)
    return result


def load_p5_ocr_prediction_set_v1(
    path: Path,
    *,
    corpus: P5OcrBenchmarkCorpus,
) -> P5OcrPredictionSet:
    """Load a portable prediction fixture with exact corpus binding."""
    value, _ = _load_json_object(path, label="prediction set")
    _require_exact_keys(
        value,
        expected=frozenset(
            {
                "schema_version",
                "benchmark_id",
                "prediction_set_id",
                "prediction_source_kind",
                "provider_id",
                "provider_profile",
                "observed_runtime",
                "cases",
                "nonclaims",
            }
        ),
        label="prediction set",
    )
    if _require_int(value, "schema_version", label="prediction set") != 1:
        raise P5OcrBenchmarkValidationError("prediction schema_version must be 1")
    benchmark_id = _require_identifier(value, "benchmark_id", label="prediction set")
    if benchmark_id != corpus.benchmark_id:
        raise P5OcrBenchmarkValidationError("prediction benchmark_id does not match corpus")
    _require_list(value, "nonclaims", label="prediction set")
    predictions: list[P5OcrPrediction] = []
    seen: set[str] = set()
    for index, raw_case in enumerate(_require_list(value, "cases", label="prediction set")):
        if not isinstance(raw_case, dict):
            raise P5OcrBenchmarkValidationError(f"prediction case {index} must be an object")
        case = cast("dict[str, object]", raw_case)
        _require_exact_keys(
            case,
            expected=frozenset({"case_id", "input_sha256", "text"}),
            label=f"prediction case {index}",
        )
        case_id = _require_identifier(case, "case_id", label=f"prediction case {index}")
        if case_id in seen:
            raise P5OcrBenchmarkValidationError(f"duplicate prediction case_id: {case_id}")
        seen.add(case_id)
        raw_text = case.get("text")
        if not isinstance(raw_text, str):
            raise P5OcrBenchmarkValidationError(f"prediction {case_id}.text must be a string")
        predictions.append(
            P5OcrPrediction(
                case_id=case_id,
                input_sha256=_require_sha256(case, "input_sha256", label="prediction case"),
                text=raw_text,
            )
        )
    return _build_prediction_set(
        corpus=corpus,
        prediction_set_id=_require_identifier(value, "prediction_set_id", label="prediction set"),
        prediction_source_kind=_require_identifier(
            value, "prediction_source_kind", label="prediction set"
        ),
        provider_id=_require_identifier(value, "provider_id", label="prediction set"),
        provider_profile=_require_identifier(value, "provider_profile", label="prediction set"),
        observed_runtime=_require_bool(value, "observed_runtime", label="prediction set"),
        predictions=predictions,
    )


def build_p5_ocr_prediction_set_from_g02_observations_v1(
    *,
    corpus: P5OcrBenchmarkCorpus,
    observations: Mapping[str, P5OcrG02Observation],
    prediction_set_id: str,
) -> P5OcrPredictionSet:
    """Convert caller-supplied G02 observations without claiming runtime ownership."""
    return _build_p5_ocr_prediction_set_from_g02_observations(
        corpus=corpus,
        observations=observations,
        prediction_set_id=prediction_set_id,
        prediction_source_kind=_G02_VALIDATED_OBSERVATION_SOURCE_KIND,
        observed_runtime=False,
    )


def run_p5_ocr_prediction_set_with_g02_v1(
    *,
    corpus: P5OcrBenchmarkCorpus,
    config: P5PaddleOcrGateConfig,
    prediction_set_id: str,
) -> P5OcrPredictionSet:
    """Execute G02 inside Q01 and return one runtime-owned prediction set."""
    _validate_corpus(corpus)
    if _IDENTIFIER_RE.fullmatch(prediction_set_id) is None:
        raise P5OcrBenchmarkValidationError("prediction_set_id is not a safe identifier")
    observations: dict[str, P5OcrG02Observation] = {}
    for case in corpus.cases:
        ref_suffix = case.case_id.replace("_", "-")
        request = P5PaddleOcrRequest(
            request_id=f"req-q01-{ref_suffix}",
            image_bytes=case.asset_bytes,
            source_ref=f"source:q01-{ref_suffix}",
            artifact_ref=f"artifact:q01-{ref_suffix}",
            task_ref=f"task:q01-{ref_suffix}",
            page_index=0,
        )
        observations[case.case_id] = P5OcrG02Observation(
            request=request,
            result=run_p5_paddleocr_candidate_v1(config=config, request=request),
        )
    return _build_p5_ocr_prediction_set_from_g02_observations(
        corpus=corpus,
        observations=observations,
        prediction_set_id=prediction_set_id,
        prediction_source_kind=_G02_PREDICTION_SOURCE_KIND,
        observed_runtime=True,
    )


def _build_p5_ocr_prediction_set_from_g02_observations(
    *,
    corpus: P5OcrBenchmarkCorpus,
    observations: Mapping[str, P5OcrG02Observation],
    prediction_set_id: str,
    prediction_source_kind: str,
    observed_runtime: bool,
) -> P5OcrPredictionSet:
    _validate_corpus(corpus)
    if _IDENTIFIER_RE.fullmatch(prediction_set_id) is None:
        raise P5OcrBenchmarkValidationError("prediction_set_id is not a safe identifier")
    predictions: list[P5OcrPrediction] = []
    provider_profiles: set[str] = set()
    for case in corpus.cases:
        observation = observations.get(case.case_id)
        if observation is None:
            raise P5OcrBenchmarkValidationError(f"missing G02 observation for {case.case_id}")
        if observation.request.image_bytes != case.asset_bytes:
            raise P5OcrBenchmarkValidationError(
                f"G02 observation {case.case_id} does not contain the corpus image bytes"
            )
        try:
            validate_p5_paddleocr_result_binding_v1(
                request=observation.request,
                result=observation.result,
            )
            candidate = to_json_safe_p5_provider_payload_v1(observation.result.candidate_payload)
        except P5ProviderGateValidationError as exc:
            raise P5OcrBenchmarkValidationError(
                f"G02 observation {case.case_id} failed accepted result binding"
            ) from exc
        if candidate.get("schema_version") != P5_PADDLEOCR_SCHEMA_VERSION:
            raise P5OcrBenchmarkValidationError(
                f"G02 observation {case.case_id} does not use content-bound schema v2"
            )
        provider_profile = cast("str", candidate["provider_profile"])
        provider_profiles.add(provider_profile)
        raw_blocks = cast("list[object]", candidate["blocks"])
        block_texts: list[str] = []
        for raw_block in raw_blocks:
            block = cast("dict[str, object]", raw_block)
            block_texts.append(cast("str", block["text"]))
        predictions.append(
            P5OcrPrediction(
                case_id=case.case_id,
                input_sha256=case.input_sha256,
                text="\n".join(block_texts),
            )
        )
    extra_ids = sorted(set(observations) - {case.case_id for case in corpus.cases})
    if extra_ids:
        raise P5OcrBenchmarkValidationError(f"unexpected G02 observation cases: {extra_ids}")
    if len(provider_profiles) != 1:
        raise P5OcrBenchmarkValidationError("G02 candidates must use one provider_profile")
    return _build_prediction_set(
        corpus=corpus,
        prediction_set_id=prediction_set_id,
        prediction_source_kind=prediction_source_kind,
        provider_id=P5_PADDLEOCR_PROVIDER_ID,
        provider_profile=next(iter(provider_profiles)),
        observed_runtime=observed_runtime,
        predictions=predictions,
        runtime_owned=observed_runtime,
    )


def build_p5_ocr_benchmark_report_v1(
    *,
    corpus: P5OcrBenchmarkCorpus,
    prediction_set: P5OcrPredictionSet,
) -> dict[str, object]:
    """Build a text-free, path-free, deterministic OCR quality report."""
    _validate_prediction_set(corpus=corpus, prediction_set=prediction_set)
    prediction_by_id = {prediction.case_id: prediction for prediction in prediction_set.predictions}
    case_reports: list[dict[str, object]] = []
    total_character_errors = 0
    total_reference_characters = 0
    total_word_errors = 0
    total_reference_words = 0
    total_numeric_matches = 0
    total_reference_numbers = 0
    total_prediction_numbers = 0
    numeric_applicable_cases = 0
    numeric_exact_cases = 0
    for case in corpus.cases:
        prediction = prediction_by_id.get(case.case_id)
        if prediction is None:
            raise P5OcrBenchmarkValidationError(f"missing prediction for {case.case_id}")
        metrics = compute_ocr_text_metrics_v1(case.ground_truth.text, prediction.text)
        expected_numbers = case.ground_truth.numeric_tokens
        if metrics["reference_numeric_token_count"] != len(expected_numbers):
            raise P5OcrBenchmarkValidationError("ground-truth numeric annotation drift detected")
        total_character_errors += cast("int", metrics["character_error_count"])
        total_reference_characters += cast("int", metrics["reference_character_count"])
        total_word_errors += cast("int", metrics["word_error_count"])
        total_reference_words += cast("int", metrics["reference_word_count"])
        numeric_matches = cast("int", metrics["numeric_exact_token_match_count"])
        reference_numbers = cast("int", metrics["reference_numeric_token_count"])
        prediction_numbers = cast("int", metrics["prediction_numeric_token_count"])
        total_numeric_matches += numeric_matches
        total_reference_numbers += reference_numbers
        total_prediction_numbers += prediction_numbers
        if reference_numbers > 0 or prediction_numbers > 0:
            numeric_applicable_cases += 1
            if cast("bool", metrics["numeric_sequence_exact_match"]):
                numeric_exact_cases += 1
        case_reports.append(
            {
                "case_id": case.case_id,
                "language": case.ground_truth.language,
                "document_family": case.ground_truth.document_family,
                "degradation_profile": case.ground_truth.degradation_profile,
                "input_sha256": case.input_sha256,
                "ground_truth_sha256": case.ground_truth.sha256,
                "prediction_text_sha256": _sha256_bytes(prediction.text.encode("utf-8")),
                "metrics": metrics,
            }
        )
    numeric_denominator = max(total_reference_numbers, total_prediction_numbers)
    aggregate_numeric_rate: float | None = None
    if numeric_denominator > 0:
        aggregate_numeric_rate = round(total_numeric_matches / numeric_denominator, 12)
    numeric_case_rate: float | None = None
    if numeric_applicable_cases > 0:
        numeric_case_rate = round(numeric_exact_cases / numeric_applicable_cases, 12)
    return {
        "schema_version": P5_Q01_REPORT_SCHEMA_VERSION,
        "gate_id": P5_Q01_GATE_ID,
        "benchmark_id": corpus.benchmark_id,
        "corpus_version": corpus.corpus_version,
        "corpus_sha256": corpus.corpus_sha256,
        "prediction_set_id": prediction_set.prediction_set_id,
        "prediction_set_sha256": prediction_set.prediction_set_sha256,
        "prediction_source": {
            "kind": prediction_set.prediction_source_kind,
            "provider_id": prediction_set.provider_id,
            "provider_profile": prediction_set.provider_profile,
            "observed_runtime": prediction_set.observed_runtime,
        },
        "metric_contract": {
            "normalization_policy": P5_Q01_NORMALIZATION_POLICY,
            "cer": "levenshtein_char_errors_divided_by_reference_characters",
            "wer": "levenshtein_word_errors_divided_by_reference_words",
            "numeric_exact_token_rate": (
                "multiset_exact_matches_divided_by_max_reference_or_prediction_numeric_tokens"
            ),
            "numeric_sequence_exact_case_rate": (
                "exact_ordered_numeric_sequence_cases_divided_by_numeric_applicable_cases"
            ),
            "rate_rounding_decimal_places": 12,
        },
        "case_count": len(case_reports),
        "cases": case_reports,
        "aggregate": {
            "reference_character_count": total_reference_characters,
            "character_error_count": total_character_errors,
            "cer": round(total_character_errors / total_reference_characters, 12),
            "reference_word_count": total_reference_words,
            "word_error_count": total_word_errors,
            "wer": round(total_word_errors / total_reference_words, 12),
            "reference_numeric_token_count": total_reference_numbers,
            "prediction_numeric_token_count": total_prediction_numbers,
            "numeric_exact_token_match_count": total_numeric_matches,
            "numeric_exact_token_rate": aggregate_numeric_rate,
            "numeric_applicable_case_count": numeric_applicable_cases,
            "numeric_sequence_exact_case_count": numeric_exact_cases,
            "numeric_sequence_exact_case_rate": numeric_case_rate,
        },
        "thresholds_defined": False,
        "quality_gate_status": "metrics_only_no_acceptance_threshold",
        "nonclaims": list(_REPORT_NONCLAIMS),
    }


def write_p5_ocr_benchmark_report_v1(
    *,
    output_path: Path,
    corpus: P5OcrBenchmarkCorpus,
    prediction_set: P5OcrPredictionSet,
) -> Path:
    """Build and persist one canonical report from validated source objects."""
    report = build_p5_ocr_benchmark_report_v1(
        corpus=corpus,
        prediction_set=prediction_set,
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(_canonical_json_bytes(report))
    return output_path


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Build the deterministic P5-Q01 OCR report")
    parser.add_argument("--corpus-root", type=Path, default=P5_Q01_DEFAULT_CORPUS_ROOT)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_cli_parser().parse_args(argv)
    corpus = load_p5_ocr_benchmark_corpus_v1(cast("Path", args.corpus_root))
    predictions = load_p5_ocr_prediction_set_v1(cast("Path", args.predictions), corpus=corpus)
    write_p5_ocr_benchmark_report_v1(
        output_path=cast("Path", args.output),
        corpus=corpus,
        prediction_set=predictions,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "P5OcrBenchmarkCase",
    "P5OcrBenchmarkCorpus",
    "P5OcrBenchmarkValidationError",
    "P5OcrG02Observation",
    "P5OcrGroundTruth",
    "P5OcrPrediction",
    "P5OcrPredictionSet",
    "P5_Q01_BENCHMARK_ID",
    "P5_Q01_CORPUS_SHA256",
    "P5_Q01_CORPUS_VERSION",
    "P5_Q01_DEFAULT_CORPUS_ROOT",
    "P5_Q01_GATE_ID",
    "build_p5_ocr_benchmark_report_v1",
    "build_p5_ocr_prediction_set_from_g02_observations_v1",
    "compute_ocr_text_metrics_v1",
    "extract_numeric_tokens_v1",
    "levenshtein_distance_v1",
    "load_p5_ocr_benchmark_corpus_v1",
    "load_p5_ocr_prediction_set_v1",
    "normalize_ocr_text_v1",
    "run_p5_ocr_prediction_set_with_g02_v1",
    "write_p5_ocr_benchmark_report_v1",
]

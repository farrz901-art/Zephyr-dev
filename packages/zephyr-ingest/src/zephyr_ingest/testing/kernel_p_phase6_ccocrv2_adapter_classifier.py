from __future__ import annotations

import hashlib
import io
import json
import os
import stat
import tempfile
import unicodedata
import warnings
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Mapping, Sequence, cast

from PIL import Image, UnidentifiedImageError

from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition import (
    P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH,
    P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256,
    P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT,
    P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES,
    Ccocrv2AcquisitionVerification,
    Ccocrv2QuarantineAcquisitionError,
    default_ccocrv2_acquisition_layout_v1,
    verify_ccocrv2_quarantine_acquisition_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_terms_selector import (
    P6_Q01_CCOCRV2_HF_REVISION,
)
from zephyr_ingest.testing.kernel_p_phase6_data01 import DATA01_REPOSITORY_ROOT

P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER01"
)
P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_ccocrv2_adapter_classifier_policy_v1"
)
P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_ccocrv2_adapter_classifier_manifest_v1"
)
P6_Q01_CCOCRV2_ADAPTER_ID: Final[str] = "p6-q01-ccocrv2-recognition-triplet-v1"
P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID: Final[str] = "ccocrv2-recognition-ground-truth-unicode-v1"
P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH: Final[Path] = (
    DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ccocrv2_adapter_classifier_policy.json"
)
P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256: Final[str] = (
    "5f48a58fbef0c5abaf8d3c0b6c93801b92bba013f57d3dce7be99f9c764a3eec"
)
P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256: Final[str] = (
    "9b62adf2e5bd38ec36b7abd2d5d6313c73b14e713622994aa10831800bab34b4"
)

_DATASET_ID: Final[str] = "cc-ocr-v2"
_REPOSITORY_ID: Final[str] = "Eioss/CC-OCR-V2"
_EXPECTED_TASK_ROOTS: Final[frozenset[str]] = frozenset(
    {"extraction", "grounding", "parsing", "qa", "recognition"}
)
_EXCLUDED_CONTROL_FILES: Final[tuple[tuple[str, int, str], ...]] = (
    (
        ".DS_Store",
        14_340,
        "4e4c2ca8e71ff12656f46022af83cc5764a0e7b3a85e07ce6cd28f54ed463730",
    ),
    (
        ".gitattributes",
        58_893,
        "62e288838b8dba703b9bad87d3ebcfdedfc2e4362e1c32aaea29885814231623",
    ),
    (
        "README.md",
        2_718,
        "19025dd18dc1bb0f52808215b965c8d860ce292bc2b4364adba881f2cf553e1e",
    ),
)
_EXCLUDED_TASK_ROOTS: Final[tuple[str, ...]] = (
    "extraction",
    "grounding",
    "parsing",
    "qa",
)
_REQUIRED_PLANES: Final[tuple[str, ...]] = ("answer", "images", "question")
_MAX_POLICY_BYTES: Final[int] = 64 * 1024
_MAX_MANIFEST_BYTES: Final[int] = 16 * 1024 * 1024
_MAX_ANSWER_BYTES: Final[int] = 16 * 1024
_MAX_QUESTION_BYTES: Final[int] = 1024
_MAX_IMAGE_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_IMAGE_PIXELS: Final[int] = 100_000_000
_WINDOWS_REPARSE_POINT: Final[int] = 0x400
_SHA256_LENGTH: Final[int] = 64

_SCENARIO_COUNTS: Final[tuple[tuple[str, str, int], ...]] = (
    ("multi_lingual_recognition", "multi_lan_ocr_Arabic_Arabic_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Cebuano_Cebuano_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Chinese_Chinese_20", 20),
    (
        "multi_lingual_recognition",
        "multi_lan_ocr_Chinese_Traditional_Chinese_Traditional_20",
        20,
    ),
    ("multi_lingual_recognition", "multi_lan_ocr_Czech_Czech_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Danish_Danish_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Dutch_Dutch_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_English_English_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Filipino_Filipino_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Finnish_Finnish_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_French_French_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_German_German_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Indonesian_Indonesian_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Irish_Irish_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Italian_Italian_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Japanese_Japanese_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Korean_Korean_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Latin_Latin_20", 20),
    (
        "multi_lingual_recognition",
        "multi_lan_ocr_Luxembourgish_Luxembourgish_20",
        20,
    ),
    ("multi_lingual_recognition", "multi_lan_ocr_Malagasy_Malagasy_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Malay_Malay_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Norwegian_Norwegian_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Portuguese_Portuguese_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Russian_Russian_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Slovak_Slovak_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Slovenian_Slovenian_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Somali_Somali_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Spanish_Spanish_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Sundanese_Sundanese_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Swahili_Swahili_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Swedish_Swedish_20", 20),
    ("multi_lingual_recognition", "multi_lan_ocr_Vietnamese_Vietnamese_20", 20),
    ("natural_scene_recognition", "multi_scene_ocr_document_text_CORD_100", 100),
    (
        "natural_scene_recognition",
        "multi_scene_ocr_document_text_Contract_Signature_100",
        100,
    ),
    ("natural_scene_recognition", "multi_scene_ocr_document_text_FUNSD_50", 50),
    ("natural_scene_recognition", "multi_scene_ocr_document_text_IAM_50", 50),
    (
        "natural_scene_recognition",
        "multi_scene_ocr_document_text_Receipt_Sign_350",
        350,
    ),
    (
        "natural_scene_recognition",
        "multi_scene_ocr_document_text_Utility_Bill_150",
        150,
    ),
    ("natural_scene_recognition", "multi_scene_ocr_document_text_seal_200", 200),
    ("natural_scene_recognition", "multi_scene_ocr_document_text_zh_doc_100", 100),
    (
        "natural_scene_recognition",
        "multi_scene_ocr_document_text_zh_handwriting_50",
        50,
    ),
)
_CHINESE_SCENARIOS: Final[tuple[str, ...]] = (
    "multi_lan_ocr_Chinese_Chinese_20",
    "multi_lan_ocr_Chinese_Traditional_Chinese_Traditional_20",
    "multi_scene_ocr_document_text_zh_doc_100",
    "multi_scene_ocr_document_text_zh_handwriting_50",
)
_ENGLISH_SCENARIOS: Final[tuple[str, ...]] = ("multi_lan_ocr_English_English_20",)
_HAN_RANGES_TEXT: Final[tuple[str, ...]] = (
    "3400-4DBF",
    "4E00-9FFF",
    "F900-FAFF",
    "20000-2A6DF",
    "2A700-2B73F",
    "2B740-2B81F",
    "2B820-2CEAF",
    "2CEB0-2EBEF",
    "30000-3134F",
    "31350-323AF",
)
_HAN_RANGES: Final[tuple[tuple[int, int], ...]] = tuple(
    (int(value.split("-")[0], 16), int(value.split("-")[1], 16)) for value in _HAN_RANGES_TEXT
)
_IMAGE_EXTENSION_COUNTS: Final[dict[str, int]] = {
    ".JPG": 186,
    ".jpeg": 34,
    ".jpg": 1370,
    ".png": 200,
}
_DETECTED_IMAGE_FORMAT_COUNTS: Final[dict[str, int]] = {
    "JPEG": 1770,
    "PNG": 20,
}
_SOURCE_EXTENSION_FORMAT_COUNTS: Final[dict[str, int]] = {
    ".JPG|JPEG": 186,
    ".jpeg|JPEG": 34,
    ".jpg|JPEG": 1350,
    ".jpg|PNG": 20,
    ".png|JPEG": 200,
}
_PROMPT_VARIANT_COUNTS: Final[dict[str, int]] = {
    "34741b22f65bbbaf9d2e5f38a03e03f19ea1c52981f08fd4229ffd43c573db8d": 200,
    "d233c642a829efc98a07a680100aca6e9594264d2d9005854220d43aa61f3ada": 990,
    "df70da29b018dca947d859c4272338eb21094d59824513cfe48306a2a95c9094": 600,
}
_EXPECTED_CLASSIFICATION_COUNTS: Final[dict[str, int]] = {
    "chinese_candidate": 187,
    "english_candidate": 20,
    "han_dominant": 1009,
    "latin_dominant": 742,
    "mixed_language_candidate": 27,
    "numeric_dense_candidate": 491,
}
_CANDIDATE_LABEL_ORDER: Final[tuple[str, ...]] = (
    "chinese_candidate",
    "english_candidate",
    "mixed_language_candidate",
    "numeric_dense_candidate",
)
_RAW_RULE_ORDER: Final[tuple[str, ...]] = (
    "han_dominant",
    "latin_dominant",
    "mixed_han_latin",
    "numeric_dense",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "per_asset_rights_not_resolved",
    "source_document_grouping_not_resolved",
    "language_slice_authority_not_claimed",
    "numeric_dense_slice_authority_not_claimed",
    "mixed_language_slice_authority_not_claimed",
    "calibration_candidate_holdout_roles_not_assigned",
    "benchmark_authority_not_granted",
    "release_authority_not_granted",
    "provider_execution_not_run",
    "OCR_quality_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "production_readiness_not_claimed",
    "Kernel-P-Phase6_complete_not_claimed",
)


class Ccocrv2AdapterClassifierValidationError(ValueError):
    """Raised when CC-OCR-V2 adapter inputs or evidence violate the frozen gate."""


@dataclass(frozen=True, slots=True)
class Ccocrv2AdapterClassifierPolicyV1:
    policy_sha256: str
    scenario_counts: tuple[tuple[str, str, int], ...]
    nonclaims: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _FileSnapshot:
    data: bytes
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class _Classification:
    all_letter_count: int
    decimal_digit_count: int
    han_count: int
    latin_letter_count: int
    candidate_labels: tuple[str, ...]
    raw_rules: tuple[str, ...]


def _canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _persisted_json_bytes(value: object) -> bytes:
    return _canonical_json_bytes(value) + b"\n"


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Ccocrv2AdapterClassifierValidationError(f"JSON contains duplicate key: {key}")
        result[key] = value
    return result


def _decode_json(snapshot: _FileSnapshot, *, label: str) -> dict[str, object]:
    try:
        value = json.loads(snapshot.data, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} is not strict JSON") from exc
    if type(value) is not dict:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _is_reparse(stat_result: os.stat_result) -> bool:
    return bool(getattr(stat_result, "st_file_attributes", 0) & _WINDOWS_REPARSE_POINT)


def _identity(stat_result: os.stat_result) -> tuple[int, int, int, int]:
    return (
        stat_result.st_dev,
        stat_result.st_ino,
        stat_result.st_size,
        stat_result.st_mtime_ns,
    )


def _read_file_snapshot(
    path: Path,
    *,
    maximum: int,
    source_root: Path | None = None,
) -> _FileSnapshot:
    try:
        before_path = path.lstat()
        if not stat.S_ISREG(before_path.st_mode) or _is_reparse(before_path):
            raise Ccocrv2AdapterClassifierValidationError(
                f"adapter/classifier rejected non-regular input: {path.name}"
            )
        if before_path.st_size <= 0 or before_path.st_size > maximum:
            raise Ccocrv2AdapterClassifierValidationError(
                f"adapter/classifier input size is outside policy: {path.name}"
            )
        if source_root is not None:
            resolved_root = source_root.resolve(strict=True)
            resolved_path = path.resolve(strict=True)
            if resolved_path == resolved_root or resolved_root not in resolved_path.parents:
                raise Ccocrv2AdapterClassifierValidationError(
                    f"adapter/classifier input escaped source root: {path.name}"
                )
        with path.open("rb") as stream:
            before_open = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(before_open.st_mode)
                or _is_reparse(before_open)
                or _identity(before_open) != _identity(before_path)
            ):
                raise Ccocrv2AdapterClassifierValidationError(
                    f"adapter/classifier input identity changed before read: {path.name}"
                )
            data = stream.read(maximum + 1)
            after_open = os.fstat(stream.fileno())
    except Ccocrv2AdapterClassifierValidationError:
        raise
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            f"adapter/classifier input is unavailable: {path.name}"
        ) from exc
    if len(data) > maximum or len(data) != before_open.st_size:
        raise Ccocrv2AdapterClassifierValidationError(
            f"adapter/classifier input read exceeded or truncated policy: {path.name}"
        )
    if _identity(before_open) != _identity(after_open):
        raise Ccocrv2AdapterClassifierValidationError(
            f"adapter/classifier input changed while reading: {path.name}"
        )
    return _FileSnapshot(data=data, size=len(data), sha256=_sha256_bytes(data))


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise Ccocrv2AdapterClassifierValidationError(
            f"{label} keys drifted; "
            f"missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _array(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be an array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if len(text) != _SHA256_LENGTH or any(
        character not in "0123456789abcdef" for character in text
    ):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be lowercase SHA256")
    return text


def _nonnegative_int(value: object, *, label: str) -> int:
    if type(value) is not int or value < 0:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be a non-negative integer")
    return value


def _string_tuple(value: object, *, label: str) -> tuple[str, ...]:
    values = _array(value, label=label)
    result = tuple(_string(item, label=f"{label}[{index}]") for index, item in enumerate(values))
    if len(result) != len(set(result)):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} values must be unique")
    return result


def _scenarios_by_subtask() -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for subtask, scenario, count in _SCENARIO_COUNTS:
        result.setdefault(subtask, {})[scenario] = count
    return result


def _expected_policy_payload() -> dict[str, object]:
    return {
        "adapter": {
            "answer_extension": ".txt",
            "case_policy_binding": (
                "classifier_policy_id_and_policy_sha256_in_case_rank_identity_v1"
            ),
            "case_stem_policy": "12_lowercase_hex",
            "detected_image_formats_allowed": ["JPEG", "PNG"],
            "dispatch_extensions_casefolded": [".jpeg", ".jpg", ".png"],
            "eligible_task_root": "recognition",
            "excluded_control_files": [
                {
                    "relative_path": path,
                    "sha256": sha256,
                    "size_bytes": size,
                }
                for path, size, sha256 in _EXCLUDED_CONTROL_FILES
            ],
            "excluded_task_roots": list(_EXCLUDED_TASK_ROOTS),
            "ground_truth_content_persisted": False,
            "input_bytes_persisted": False,
            "image_format_detection": ("pillow_full_decode_source_extension_not_authoritative"),
            "public_artifact_allowed": False,
            "question_extension": ".txt",
            "required_planes": list(_REQUIRED_PLANES),
            "source_case_ref_policy": "revision_subtask_scenario_stem_sha256_v1",
        },
        "adapter_id": P6_Q01_CCOCRV2_ADAPTER_ID,
        "classifier": {
            "all_letter_rule": "unicode_general_category_starts_with_L",
            "chinese": {
                "han_count_min": 4,
                "han_share_basis_points_min": 6000,
                "scenario_allowlist": list(_CHINESE_SCENARIOS),
            },
            "decimal_digit_rule": "unicode_general_category_equals_Nd",
            "english": {
                "latin_letter_count_min": 12,
                "latin_share_basis_points_min": 9000,
                "scenario_allowlist": list(_ENGLISH_SCENARIOS),
            },
            "forbidden_inputs": [
                "provider_output",
                "provider_error",
                "provider_language_detection",
                "model_output",
                "holdout_membership",
            ],
            "han_codepoint_ranges_inclusive": list(_HAN_RANGES_TEXT),
            "language_denominator": "han_plus_latin_letters",
            "latin_letter_rule": ("unicode_general_category_starts_with_L_and_name_contains_LATIN"),
            "mixed_language": {
                "han_count_min": 4,
                "han_share_basis_points_min": 1500,
                "latin_letter_count_min": 4,
                "latin_share_basis_points_min": 1500,
            },
            "normalization": ("NFKC_for_selection_only_original_ground_truth_retained_for_scoring"),
            "numeric_dense": {
                "alphanumeric_denominator": "unicode_letters_plus_decimal_digits",
                "decimal_digit_count_min": 8,
                "decimal_digit_share_basis_points_min": 2500,
            },
            "provider_output_allowed": False,
            "python_minor": "3.12",
            "unicode_database_version": "15.0.0",
        },
        "classifier_policy_id": P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID,
        "dataset": {
            "corpus_file_count": P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT,
            "corpus_size_bytes": P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES,
            "dataset_id": _DATASET_ID,
            "inventory_sha256": P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256,
            "repository_id": _REPOSITORY_ID,
            "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        },
        "expected_classification_counts": dict(_EXPECTED_CLASSIFICATION_COUNTS),
        "gate_id": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_GATE_ID,
        "detected_image_format_counts": dict(_DETECTED_IMAGE_FORMAT_COUNTS),
        "image_extension_counts": dict(_IMAGE_EXTENSION_COUNTS),
        "nonclaims": list(_NONCLAIMS),
        "prompt_variant_sha256_counts": dict(_PROMPT_VARIANT_COUNTS),
        "source_extension_detected_format_counts": dict(_SOURCE_EXTENSION_FORMAT_COUNTS),
        "role_isolation": {
            "assignment_status": "blocked_unresolved_rights_and_source_document_grouping",
            "case_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "trusted_source_document_group_field": None,
        },
        "scenario_inventory": {
            "case_count": 1790,
            "scenario_count": 41,
            "scenario_inventory_sha256": P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256,
            "sort_policy": "ascending_unicode_codepoint_ordinal_tuple_subtask_scenario",
            "subtasks": _scenarios_by_subtask(),
        },
        "schema_version": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SCHEMA,
    }


def load_ccocrv2_adapter_classifier_policy_v1(
    path: Path = P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH,
) -> Ccocrv2AdapterClassifierPolicyV1:
    snapshot = _read_file_snapshot(path, maximum=_MAX_POLICY_BYTES)
    if path == P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH and (
        snapshot.sha256 != P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256
    ):
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 adapter/classifier policy file drifted"
        )
    payload = _decode_json(snapshot, label="CC-OCR-V2 adapter/classifier policy")
    if payload != _expected_policy_payload():
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 adapter/classifier policy contract drifted"
        )
    return Ccocrv2AdapterClassifierPolicyV1(
        policy_sha256=snapshot.sha256,
        scenario_counts=_SCENARIO_COUNTS,
        nonclaims=_NONCLAIMS,
    )


def _is_han(character: str) -> bool:
    codepoint = ord(character)
    return any(lower <= codepoint <= upper for lower, upper in _HAN_RANGES)


def _is_latin_letter(character: str) -> bool:
    return unicodedata.category(character).startswith("L") and "LATIN" in unicodedata.name(
        character, ""
    )


def _share_at_least(numerator: int, denominator: int, minimum_basis_points: int) -> bool:
    return denominator > 0 and numerator * 10_000 >= denominator * minimum_basis_points


def _classify_ground_truth(text: str, *, scenario: str) -> _Classification:
    if unicodedata.unidata_version != "15.0.0":
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 classifier requires Unicode database 15.0.0"
        )
    normalized = unicodedata.normalize("NFKC", text)
    han_count = sum(_is_han(character) for character in normalized)
    latin_count = sum(_is_latin_letter(character) for character in normalized)
    all_letter_count = sum(
        unicodedata.category(character).startswith("L") for character in normalized
    )
    digit_count = sum(unicodedata.category(character) == "Nd" for character in normalized)
    language_denominator = han_count + latin_count
    alphanumeric_denominator = all_letter_count + digit_count
    han_rule = han_count >= 4 and _share_at_least(han_count, language_denominator, 6000)
    latin_rule = latin_count >= 12 and _share_at_least(latin_count, language_denominator, 9000)
    mixed_rule = (
        han_count >= 4
        and latin_count >= 4
        and _share_at_least(han_count, language_denominator, 1500)
        and _share_at_least(latin_count, language_denominator, 1500)
    )
    numeric_rule = digit_count >= 8 and _share_at_least(digit_count, alphanumeric_denominator, 2500)
    raw_flags = {
        "han_dominant": han_rule,
        "latin_dominant": latin_rule,
        "mixed_han_latin": mixed_rule,
        "numeric_dense": numeric_rule,
    }
    candidate_flags = {
        "chinese_candidate": scenario in _CHINESE_SCENARIOS and han_rule,
        "english_candidate": scenario in _ENGLISH_SCENARIOS and latin_rule,
        "mixed_language_candidate": mixed_rule,
        "numeric_dense_candidate": numeric_rule,
    }
    return _Classification(
        all_letter_count=all_letter_count,
        decimal_digit_count=digit_count,
        han_count=han_count,
        latin_letter_count=latin_count,
        candidate_labels=tuple(label for label in _CANDIDATE_LABEL_ORDER if candidate_flags[label]),
        raw_rules=tuple(label for label in _RAW_RULE_ORDER if raw_flags[label]),
    )


def classify_ccocrv2_ground_truth_test_seam_v1(
    text: str,
    *,
    scenario: str,
) -> Mapping[str, object]:
    """Expose the provider-free classifier for focused policy tests only."""
    if scenario not in {item[1] for item in _SCENARIO_COUNTS}:
        raise Ccocrv2AdapterClassifierValidationError("unknown CC-OCR-V2 recognition scenario")
    result = _classify_ground_truth(text, scenario=scenario)
    return {
        "all_letter_count": result.all_letter_count,
        "candidate_labels": list(result.candidate_labels),
        "decimal_digit_count": result.decimal_digit_count,
        "han_count": result.han_count,
        "latin_letter_count": result.latin_letter_count,
        "raw_rules": list(result.raw_rules),
    }


def _assert_plain_directory(path: Path, *, label: str) -> None:
    try:
        observed = path.lstat()
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} is unavailable") from exc
    if not stat.S_ISDIR(observed.st_mode) or _is_reparse(observed):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be a plain directory")


def _directory_names(path: Path, *, label: str) -> frozenset[str]:
    _assert_plain_directory(path, label=label)
    names: set[str] = set()
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                observed = entry.stat(follow_symlinks=False)
                if not stat.S_ISDIR(observed.st_mode) or _is_reparse(observed):
                    raise Ccocrv2AdapterClassifierValidationError(
                        f"{label} contains an unexpected non-directory entry: {entry.name}"
                    )
                names.add(entry.name)
    except Ccocrv2AdapterClassifierValidationError:
        raise
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} cannot be enumerated") from exc
    return frozenset(names)


def _require_directory_names(path: Path, expected: frozenset[str], *, label: str) -> None:
    actual = _directory_names(path, label=label)
    if actual != expected:
        raise Ccocrv2AdapterClassifierValidationError(
            f"{label} topology drifted; "
            f"missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )


def _validate_corpus_root(path: Path) -> None:
    _assert_plain_directory(path, label="CC-OCR-V2 corpus root")
    directories: set[str] = set()
    files: set[str] = set()
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                observed = entry.stat(follow_symlinks=False)
                if _is_reparse(observed):
                    raise Ccocrv2AdapterClassifierValidationError(
                        f"CC-OCR-V2 corpus root contains a reparse entry: {entry.name}"
                    )
                if stat.S_ISDIR(observed.st_mode):
                    directories.add(entry.name)
                elif stat.S_ISREG(observed.st_mode):
                    files.add(entry.name)
                else:
                    raise Ccocrv2AdapterClassifierValidationError(
                        f"CC-OCR-V2 corpus root contains an unsupported entry: {entry.name}"
                    )
    except Ccocrv2AdapterClassifierValidationError:
        raise
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 corpus root cannot be enumerated"
        ) from exc
    expected_files = {item[0] for item in _EXCLUDED_CONTROL_FILES}
    if directories != set(_EXPECTED_TASK_ROOTS) or files != expected_files:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 corpus root topology drifted")
    for relative_path, expected_size, expected_sha256 in _EXCLUDED_CONTROL_FILES:
        snapshot = _read_file_snapshot(
            path / relative_path,
            maximum=64 * 1024,
            source_root=path,
        )
        if snapshot.size != expected_size or snapshot.sha256 != expected_sha256:
            raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 excluded control file drifted")


def _plain_files(path: Path, *, label: str) -> dict[str, Path]:
    _assert_plain_directory(path, label=label)
    files: dict[str, Path] = {}
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                observed = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(observed.st_mode) or _is_reparse(observed):
                    raise Ccocrv2AdapterClassifierValidationError(
                        f"{label} contains a non-regular entry: {entry.name}"
                    )
                stem = Path(entry.name).stem
                if stem in files:
                    raise Ccocrv2AdapterClassifierValidationError(
                        f"{label} contains a duplicate stem: {stem}"
                    )
                files[stem] = Path(entry.path)
    except Ccocrv2AdapterClassifierValidationError:
        raise
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} cannot be enumerated") from exc
    return files


def _valid_case_stem(value: str) -> bool:
    return len(value) == 12 and all(character in "0123456789abcdef" for character in value)


def _decode_utf8(snapshot: _FileSnapshot, *, label: str) -> str:
    try:
        return snapshot.data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} is not strict UTF-8") from exc


def _verify_image(snapshot: _FileSnapshot) -> str:
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(io.BytesIO(snapshot.data)) as image:
                detected_format = image.format
                if detected_format not in _DETECTED_IMAGE_FORMAT_COUNTS:
                    raise Ccocrv2AdapterClassifierValidationError(
                        "CC-OCR-V2 image encoding is outside policy"
                    )
                width, height = image.size
                if width <= 0 or height <= 0 or width * height > _MAX_IMAGE_PIXELS:
                    raise Ccocrv2AdapterClassifierValidationError(
                        "CC-OCR-V2 image dimensions are outside policy"
                    )
                image.load()
                return detected_format
    except Ccocrv2AdapterClassifierValidationError:
        raise
    except (OSError, UnidentifiedImageError, Image.DecompressionBombError, Warning) as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 image failed bounded decoding"
        ) from exc


def _relative_source_path(path: Path, *, corpus_root: Path) -> str:
    try:
        relative = path.relative_to(corpus_root).as_posix()
    except ValueError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 source path escaped corpus root"
        ) from exc
    pure = PurePosixPath(relative)
    if pure.is_absolute() or ".." in pure.parts or "\\" in relative:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 source path is unsafe")
    return relative


def _case_source_ref(*, subtask: str, scenario: str, stem: str) -> str:
    identity = {
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "scenario": scenario,
        "stem": stem,
        "subtask": subtask,
    }
    return f"ccocrv2:{_sha256_bytes(_canonical_json_bytes(identity))[:24]}"


def _selection_policy_binding() -> dict[str, str]:
    return {
        "classifier_policy_id": P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID,
        "policy_sha256": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256,
    }


def _build_case(
    *,
    corpus_root: Path,
    subtask: str,
    scenario: str,
    stem: str,
    answer_path: Path,
    image_path: Path,
    question_path: Path,
) -> dict[str, object]:
    if not _valid_case_stem(stem):
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 case stem is outside policy")
    if answer_path.suffix != ".txt" or question_path.suffix != ".txt":
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 answer/question extension drifted")
    extension = image_path.suffix
    if extension not in _IMAGE_EXTENSION_COUNTS or extension.casefold() not in {
        ".jpg",
        ".jpeg",
        ".png",
    }:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 image extension drifted")
    answer = _read_file_snapshot(
        answer_path,
        maximum=_MAX_ANSWER_BYTES,
        source_root=corpus_root,
    )
    question = _read_file_snapshot(
        question_path,
        maximum=_MAX_QUESTION_BYTES,
        source_root=corpus_root,
    )
    image = _read_file_snapshot(
        image_path,
        maximum=_MAX_IMAGE_BYTES,
        source_root=corpus_root,
    )
    ground_truth = _decode_utf8(answer, label="CC-OCR-V2 ground truth")
    _decode_utf8(question, label="CC-OCR-V2 question")
    detected_format = _verify_image(image)
    classification = _classify_ground_truth(ground_truth, scenario=scenario)
    answer_ref = _relative_source_path(answer_path, corpus_root=corpus_root)
    image_ref = _relative_source_path(image_path, corpus_root=corpus_root)
    question_ref = _relative_source_path(question_path, corpus_root=corpus_root)
    source_case_ref = _case_source_ref(subtask=subtask, scenario=scenario, stem=stem)
    selection_policy = _selection_policy_binding()
    identity = {
        "answer_sha256": answer.sha256,
        "image_sha256": image.sha256,
        "question_sha256": question.sha256,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "scenario": scenario,
        "selection_policy": selection_policy,
        "source_case_ref": source_case_ref,
        "subtask": subtask,
    }
    case_rank_sha256 = _sha256_bytes(_canonical_json_bytes(identity))
    return {
        "answer": {"relative_path": answer_ref, "sha256": answer.sha256},
        "case_id": f"ccocrv2-{case_rank_sha256[:24]}",
        "case_rank_sha256": case_rank_sha256,
        "candidate_labels": list(classification.candidate_labels),
        "dataset_id": _DATASET_ID,
        "evaluation_role": None,
        "image": {
            "detected_format": detected_format,
            "extension": extension,
            "relative_path": image_ref,
            "sha256": image.sha256,
        },
        "internal_evaluation_only": True,
        "question": {"relative_path": question_ref, "sha256": question.sha256},
        "raw_rules": list(classification.raw_rules),
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "role_eligible": False,
        "scenario": scenario,
        "selection_policy": selection_policy,
        "selection_statistics": {
            "all_letter_count": classification.all_letter_count,
            "decimal_digit_count": classification.decimal_digit_count,
            "han_count": classification.han_count,
            "latin_letter_count": classification.latin_letter_count,
        },
        "source_case_ref": source_case_ref,
        "subtask": subtask,
    }


def inspect_ccocrv2_triplet_test_seam_v1(
    *,
    corpus_root: Path,
    subtask: str,
    scenario: str,
    stem: str,
) -> Mapping[str, object]:
    """Inspect one fixture triplet without granting full-corpus validity."""
    expected = {(item[0], item[1]) for item in _SCENARIO_COUNTS}
    if (subtask, scenario) not in expected:
        raise Ccocrv2AdapterClassifierValidationError("unknown CC-OCR-V2 recognition scenario")
    image_dir = corpus_root / "recognition" / subtask / "images" / scenario
    image_candidates = sorted(
        (path for path in image_dir.glob(f"{stem}.*") if path.is_file()),
        key=lambda path: path.name,
    )
    if len(image_candidates) != 1:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 test triplet image is missing or ambiguous"
        )
    return _build_case(
        corpus_root=corpus_root,
        subtask=subtask,
        scenario=scenario,
        stem=stem,
        answer_path=corpus_root / "recognition" / subtask / "answer" / scenario / f"{stem}.txt",
        image_path=image_candidates[0],
        question_path=(
            corpus_root / "recognition" / subtask / "question" / scenario / f"{stem}.txt"
        ),
    )


def _validate_acquisition_verification(value: Ccocrv2AcquisitionVerification) -> None:
    if value != Ccocrv2AcquisitionVerification(
        corpus_file_count=P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT,
        corpus_size_bytes=P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES,
        inventory_sha256=P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256,
        revision_sha=P6_Q01_CCOCRV2_HF_REVISION,
    ):
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 acquisition verification does not match the accepted snapshot"
        )


def _scenario_inventory_sha256(rows: Sequence[Mapping[str, object]]) -> str:
    canonical_rows = sorted(
        (
            {
                "case_count": row["case_count"],
                "scenario": row["scenario"],
                "subtask": row["subtask"],
            }
            for row in rows
        ),
        key=lambda row: (cast("str", row["subtask"]), cast("str", row["scenario"])),
    )
    return _sha256_bytes(_canonical_json_bytes(canonical_rows))


def _collect_cases(*, corpus_root: Path) -> list[dict[str, object]]:
    _validate_corpus_root(corpus_root)
    recognition_root = corpus_root / "recognition"
    scenarios_by_subtask = _scenarios_by_subtask()
    _require_directory_names(
        recognition_root,
        frozenset(scenarios_by_subtask),
        label="CC-OCR-V2 recognition root",
    )
    cases: list[dict[str, object]] = []
    scenario_rows: list[dict[str, object]] = []
    seen_stems: set[str] = set()
    for subtask in sorted(scenarios_by_subtask):
        subtask_root = recognition_root / subtask
        _require_directory_names(
            subtask_root,
            frozenset(_REQUIRED_PLANES),
            label=f"CC-OCR-V2 subtask {subtask}",
        )
        expected_scenarios = scenarios_by_subtask[subtask]
        for plane in _REQUIRED_PLANES:
            _require_directory_names(
                subtask_root / plane,
                frozenset(expected_scenarios),
                label=f"CC-OCR-V2 {subtask}/{plane}",
            )
        for scenario in sorted(expected_scenarios):
            expected_count = expected_scenarios[scenario]
            answer_files = _plain_files(
                subtask_root / "answer" / scenario,
                label=f"CC-OCR-V2 {subtask}/{scenario}/answer",
            )
            image_files = _plain_files(
                subtask_root / "images" / scenario,
                label=f"CC-OCR-V2 {subtask}/{scenario}/images",
            )
            question_files = _plain_files(
                subtask_root / "question" / scenario,
                label=f"CC-OCR-V2 {subtask}/{scenario}/question",
            )
            stems = frozenset(answer_files)
            if (
                len(stems) != expected_count
                or stems != frozenset(image_files)
                or stems != frozenset(question_files)
            ):
                raise Ccocrv2AdapterClassifierValidationError(
                    f"CC-OCR-V2 triplet pairing drifted for {subtask}/{scenario}"
                )
            if seen_stems.intersection(stems):
                raise Ccocrv2AdapterClassifierValidationError(
                    "CC-OCR-V2 contains a duplicate stem across scenarios"
                )
            seen_stems.update(stems)
            scenario_rows.append(
                {"case_count": len(stems), "scenario": scenario, "subtask": subtask}
            )
            for stem in sorted(stems):
                cases.append(
                    _build_case(
                        corpus_root=corpus_root,
                        subtask=subtask,
                        scenario=scenario,
                        stem=stem,
                        answer_path=answer_files[stem],
                        image_path=image_files[stem],
                        question_path=question_files[stem],
                    )
                )
    if _scenario_inventory_sha256(scenario_rows) != P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 scenario inventory seal drifted")
    return sorted(cases, key=lambda item: cast("str", item["case_rank_sha256"]))


def _classification_summary(cases: Sequence[Mapping[str, object]]) -> dict[str, object]:
    raw_counts: Counter[str] = Counter()
    candidate_counts: Counter[str] = Counter()
    for case in cases:
        raw_counts.update(_string_tuple(case["raw_rules"], label="case.raw_rules"))
        candidate_counts.update(
            _string_tuple(case["candidate_labels"], label="case.candidate_labels")
        )
    summary: dict[str, object] = {
        "authority_status": "not_granted",
        "candidate_counts": {label: candidate_counts[label] for label in _CANDIDATE_LABEL_ORDER},
        "guardrail": "exact_scenario_allowlist_and_ground_truth_unicode_rules",
        "raw_rule_counts": {label: raw_counts[label] for label in _RAW_RULE_ORDER},
    }
    observed = {
        "chinese_candidate": candidate_counts["chinese_candidate"],
        "english_candidate": candidate_counts["english_candidate"],
        "han_dominant": raw_counts["han_dominant"],
        "latin_dominant": raw_counts["latin_dominant"],
        "mixed_language_candidate": candidate_counts["mixed_language_candidate"],
        "numeric_dense_candidate": candidate_counts["numeric_dense_candidate"],
    }
    if observed != _EXPECTED_CLASSIFICATION_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 classifier aggregate counts drifted"
        )
    return summary


def _expected_source_binding() -> dict[str, object]:
    return {
        "corpus_file_count": P6_Q01_CCOCRV2_EXPECTED_FILE_COUNT,
        "corpus_size_bytes": P6_Q01_CCOCRV2_EXPECTED_SIZE_BYTES,
        "inventory_sha256": P6_Q01_CCOCRV2_EXPECTED_CANONICAL_INVENTORY_SHA256,
        "repository_id": _REPOSITORY_ID,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
    }


def _build_manifest(
    *,
    corpus_root: Path,
    verification: Ccocrv2AcquisitionVerification,
) -> dict[str, object]:
    policy = load_ccocrv2_adapter_classifier_policy_v1()
    _validate_acquisition_verification(verification)
    cases = _collect_cases(corpus_root=corpus_root)
    if len(cases) != 1790:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 case count drifted")
    extension_counts: Counter[str] = Counter()
    detected_format_counts: Counter[str] = Counter()
    extension_format_counts: Counter[str] = Counter()
    prompt_counts: Counter[str] = Counter()
    for case in cases:
        image = _object(case["image"], label="case.image")
        question = _object(case["question"], label="case.question")
        extension_counts[_string(image["extension"], label="case.image.extension")] += 1
        detected_format = _string(image["detected_format"], label="case.image.detected_format")
        detected_format_counts[detected_format] += 1
        extension_format_counts[
            f"{_string(image['extension'], label='case.image.extension')}|{detected_format}"
        ] += 1
        prompt_counts[_sha256(question["sha256"], label="case.question.sha256")] += 1
    if dict(extension_counts) != _IMAGE_EXTENSION_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 image extension counts drifted")
    if dict(detected_format_counts) != _DETECTED_IMAGE_FORMAT_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 detected image format counts drifted"
        )
    if dict(extension_format_counts) != _SOURCE_EXTENSION_FORMAT_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 source extension/image encoding matrix drifted"
        )
    if dict(prompt_counts) != _PROMPT_VARIANT_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 prompt variants drifted")
    manifest: dict[str, object] = {
        "adapter_id": P6_Q01_CCOCRV2_ADAPTER_ID,
        "authorization_scope": "internal_quarantine_evaluation_only",
        "case_count": len(cases),
        "case_set_sha256": _sha256_bytes(_canonical_json_bytes(cases)),
        "cases": cases,
        "classifications": _classification_summary(cases),
        "classifier_policy_id": P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID,
        "dataset_id": _DATASET_ID,
        "detected_image_format_counts": dict(sorted(detected_format_counts.items())),
        "excluded_source_controls": [
            {"relative_path": path, "sha256": sha256, "size_bytes": size}
            for path, size, sha256 in _EXCLUDED_CONTROL_FILES
        ],
        "gate_id": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_GATE_ID,
        "ground_truth_content_persisted": False,
        "image_extension_counts": dict(sorted(extension_counts.items())),
        "input_bytes_persisted": False,
        "nonclaims": list(policy.nonclaims),
        "policy_sha256": policy.policy_sha256,
        "prompt_variant_sha256_counts": dict(sorted(prompt_counts.items())),
        "provider_executed": False,
        "public_artifact_allowed": False,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "blocked_unresolved_rights_and_source_document_grouping",
            "case_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "unassigned_case_count": len(cases),
        },
        "scenario_inventory_sha256": P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256,
        "schema_version": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA,
        "source_binding": _expected_source_binding(),
        "source_extension_detected_format_counts": dict(sorted(extension_format_counts.items())),
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _sha256_bytes(_canonical_json_bytes(manifest))
    return validate_ccocrv2_adapter_classifier_manifest_v1(manifest)


def _safe_relative_manifest_path(value: object, *, label: str) -> PurePosixPath:
    text = _string(value, label=label)
    path = PurePosixPath(text)
    if path.is_absolute() or ".." in path.parts or "\\" in text:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} must be a safe relative path")
    return path


def _validate_case(
    value: Mapping[str, object],
    *,
    index: int,
) -> tuple[dict[str, object], str, str, str, str]:
    case = dict(value)
    label = f"cases[{index}]"
    _exact_keys(
        case,
        frozenset(
            {
                "answer",
                "case_id",
                "case_rank_sha256",
                "candidate_labels",
                "dataset_id",
                "evaluation_role",
                "image",
                "internal_evaluation_only",
                "question",
                "raw_rules",
                "revision_sha",
                "role_eligible",
                "scenario",
                "selection_policy",
                "selection_statistics",
                "source_case_ref",
                "subtask",
            }
        ),
        label=label,
    )
    subtask = _string(case["subtask"], label=f"{label}.subtask")
    scenario = _string(case["scenario"], label=f"{label}.scenario")
    expected_pairs = {(item[0], item[1]) for item in _SCENARIO_COUNTS}
    if (subtask, scenario) not in expected_pairs:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} scenario is outside policy")
    answer = _object(case["answer"], label=f"{label}.answer")
    image = _object(case["image"], label=f"{label}.image")
    question = _object(case["question"], label=f"{label}.question")
    _exact_keys(answer, frozenset({"relative_path", "sha256"}), label=f"{label}.answer")
    _exact_keys(
        image,
        frozenset({"detected_format", "extension", "relative_path", "sha256"}),
        label=f"{label}.image",
    )
    _exact_keys(
        question,
        frozenset({"relative_path", "sha256"}),
        label=f"{label}.question",
    )
    answer_ref = _safe_relative_manifest_path(
        answer["relative_path"], label=f"{label}.answer.relative_path"
    )
    image_ref = _safe_relative_manifest_path(
        image["relative_path"], label=f"{label}.image.relative_path"
    )
    question_ref = _safe_relative_manifest_path(
        question["relative_path"], label=f"{label}.question.relative_path"
    )
    expected_prefix = ("recognition", subtask)
    if (
        answer_ref.parts[:2] != expected_prefix
        or image_ref.parts[:2] != expected_prefix
        or question_ref.parts[:2] != expected_prefix
        or answer_ref.parts[2:4] != ("answer", scenario)
        or image_ref.parts[2:4] != ("images", scenario)
        or question_ref.parts[2:4] != ("question", scenario)
        or answer_ref.suffix != ".txt"
        or question_ref.suffix != ".txt"
        or answer_ref.stem != image_ref.stem
        or answer_ref.stem != question_ref.stem
        or not _valid_case_stem(answer_ref.stem)
        or len(answer_ref.parts) != 5
        or len(image_ref.parts) != 5
        or len(question_ref.parts) != 5
    ):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} triplet path binding drifted")
    extension = _string(image["extension"], label=f"{label}.image.extension")
    if image_ref.suffix != extension or extension not in _IMAGE_EXTENSION_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} image extension drifted")
    detected_format = _string(image["detected_format"], label=f"{label}.image.detected_format")
    if detected_format not in _DETECTED_IMAGE_FORMAT_COUNTS:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} detected image format drifted")
    answer_sha = _sha256(answer["sha256"], label=f"{label}.answer.sha256")
    image_sha = _sha256(image["sha256"], label=f"{label}.image.sha256")
    question_sha = _sha256(question["sha256"], label=f"{label}.question.sha256")
    selection_policy = _object(case["selection_policy"], label=f"{label}.selection_policy")
    _exact_keys(
        selection_policy,
        frozenset({"classifier_policy_id", "policy_sha256"}),
        label=f"{label}.selection_policy",
    )
    if selection_policy != _selection_policy_binding():
        raise Ccocrv2AdapterClassifierValidationError(f"{label} selection policy binding drifted")
    statistics = _object(case["selection_statistics"], label=f"{label}.selection_statistics")
    _exact_keys(
        statistics,
        frozenset({"all_letter_count", "decimal_digit_count", "han_count", "latin_letter_count"}),
        label=f"{label}.selection_statistics",
    )
    all_letters = _nonnegative_int(
        statistics["all_letter_count"], label=f"{label}.all_letter_count"
    )
    digits = _nonnegative_int(
        statistics["decimal_digit_count"], label=f"{label}.decimal_digit_count"
    )
    han = _nonnegative_int(statistics["han_count"], label=f"{label}.han_count")
    latin = _nonnegative_int(statistics["latin_letter_count"], label=f"{label}.latin_letter_count")
    if han > all_letters or latin > all_letters:
        raise Ccocrv2AdapterClassifierValidationError(f"{label} classifier statistics drifted")
    language_denominator = han + latin
    raw_flags = {
        "han_dominant": han >= 4 and _share_at_least(han, language_denominator, 6000),
        "latin_dominant": latin >= 12 and _share_at_least(latin, language_denominator, 9000),
        "mixed_han_latin": (
            han >= 4
            and latin >= 4
            and _share_at_least(han, language_denominator, 1500)
            and _share_at_least(latin, language_denominator, 1500)
        ),
        "numeric_dense": digits >= 8 and _share_at_least(digits, all_letters + digits, 2500),
    }
    expected_raw = tuple(item for item in _RAW_RULE_ORDER if raw_flags[item])
    candidate_flags = {
        "chinese_candidate": scenario in _CHINESE_SCENARIOS and raw_flags["han_dominant"],
        "english_candidate": scenario in _ENGLISH_SCENARIOS and raw_flags["latin_dominant"],
        "mixed_language_candidate": raw_flags["mixed_han_latin"],
        "numeric_dense_candidate": raw_flags["numeric_dense"],
    }
    expected_candidates = tuple(item for item in _CANDIDATE_LABEL_ORDER if candidate_flags[item])
    if (
        _string_tuple(case["raw_rules"], label=f"{label}.raw_rules") != expected_raw
        or _string_tuple(case["candidate_labels"], label=f"{label}.candidate_labels")
        != expected_candidates
    ):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} classifier labels drifted")
    stem = answer_ref.stem
    source_case_ref = _string(case["source_case_ref"], label=f"{label}.source_case_ref")
    if source_case_ref != _case_source_ref(subtask=subtask, scenario=scenario, stem=stem):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} source case ref drifted")
    identity = {
        "answer_sha256": answer_sha,
        "image_sha256": image_sha,
        "question_sha256": question_sha,
        "revision_sha": P6_Q01_CCOCRV2_HF_REVISION,
        "scenario": scenario,
        "selection_policy": selection_policy,
        "source_case_ref": source_case_ref,
        "subtask": subtask,
    }
    case_rank = _sha256(case["case_rank_sha256"], label=f"{label}.case_rank_sha256")
    if (
        case_rank != _sha256_bytes(_canonical_json_bytes(identity))
        or case["case_id"] != f"ccocrv2-{case_rank[:24]}"
        or case["dataset_id"] != _DATASET_ID
        or case["revision_sha"] != P6_Q01_CCOCRV2_HF_REVISION
        or case["evaluation_role"] is not None
        or case["role_eligible"] is not False
        or case["internal_evaluation_only"] is not True
    ):
        raise Ccocrv2AdapterClassifierValidationError(f"{label} identity or role boundary drifted")
    return case, extension, detected_format, question_sha, stem


def validate_ccocrv2_adapter_classifier_manifest_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_id",
                "authorization_scope",
                "case_count",
                "case_set_sha256",
                "cases",
                "classifications",
                "classifier_policy_id",
                "dataset_id",
                "detected_image_format_counts",
                "excluded_source_controls",
                "gate_id",
                "ground_truth_content_persisted",
                "image_extension_counts",
                "input_bytes_persisted",
                "manifest_sha256",
                "nonclaims",
                "policy_sha256",
                "prompt_variant_sha256_counts",
                "provider_executed",
                "public_artifact_allowed",
                "revision_sha",
                "role_assignment",
                "scenario_inventory_sha256",
                "schema_version",
                "source_binding",
                "source_extension_detected_format_counts",
                "source_verified",
            }
        ),
        label="CC-OCR-V2 adapter/classifier manifest",
    )
    policy = load_ccocrv2_adapter_classifier_policy_v1()
    cases_raw = _array(payload["cases"], label="cases")
    if payload["case_count"] != 1790 or len(cases_raw) != 1790:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 manifest case count drifted")
    cases: list[dict[str, object]] = []
    extensions: Counter[str] = Counter()
    detected_formats: Counter[str] = Counter()
    extension_formats: Counter[str] = Counter()
    prompts: Counter[str] = Counter()
    scenario_counts: Counter[tuple[str, str]] = Counter()
    stems: set[str] = set()
    case_ids: set[str] = set()
    for index, raw_case in enumerate(cases_raw):
        case, extension, detected_format, prompt_sha, stem = _validate_case(
            _object(raw_case, label=f"cases[{index}]"),
            index=index,
        )
        case_id = _string(case["case_id"], label=f"cases[{index}].case_id")
        if case_id in case_ids or stem in stems:
            raise Ccocrv2AdapterClassifierValidationError(
                "CC-OCR-V2 manifest contains duplicate case identity"
            )
        case_ids.add(case_id)
        stems.add(stem)
        cases.append(case)
        extensions[extension] += 1
        detected_formats[detected_format] += 1
        extension_formats[f"{extension}|{detected_format}"] += 1
        prompts[prompt_sha] += 1
        scenario_counts[
            (
                _string(case["subtask"], label="case.subtask"),
                _string(case["scenario"], label="case.scenario"),
            )
        ] += 1
    if cases != sorted(cases, key=lambda item: cast("str", item["case_rank_sha256"])):
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest cases are not in deterministic rank order"
        )
    expected_scenarios = Counter(
        {(subtask, scenario): count for subtask, scenario, count in _SCENARIO_COUNTS}
    )
    if scenario_counts != expected_scenarios:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 manifest scenario counts drifted")
    if (
        payload["case_set_sha256"] != _sha256_bytes(_canonical_json_bytes(cases))
        or payload["classifications"] != _classification_summary(cases)
        or payload["image_extension_counts"] != dict(sorted(_IMAGE_EXTENSION_COUNTS.items()))
        or extensions != Counter(_IMAGE_EXTENSION_COUNTS)
        or payload["detected_image_format_counts"]
        != dict(sorted(_DETECTED_IMAGE_FORMAT_COUNTS.items()))
        or detected_formats != Counter(_DETECTED_IMAGE_FORMAT_COUNTS)
        or payload["source_extension_detected_format_counts"]
        != dict(sorted(_SOURCE_EXTENSION_FORMAT_COUNTS.items()))
        or extension_formats != Counter(_SOURCE_EXTENSION_FORMAT_COUNTS)
        or payload["prompt_variant_sha256_counts"] != dict(sorted(_PROMPT_VARIANT_COUNTS.items()))
        or prompts != Counter(_PROMPT_VARIANT_COUNTS)
    ):
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest aggregate evidence drifted"
        )
    role = _object(payload["role_assignment"], label="role_assignment")
    if role != {
        "assigned_case_count": 0,
        "assignment_status": "blocked_unresolved_rights_and_source_document_grouping",
        "case_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "unassigned_case_count": 1790,
    }:
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 manifest role isolation drifted")
    if (
        payload["schema_version"] != P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA
        or payload["gate_id"] != P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_GATE_ID
        or payload["adapter_id"] != P6_Q01_CCOCRV2_ADAPTER_ID
        or payload["classifier_policy_id"] != P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_sha"] != P6_Q01_CCOCRV2_HF_REVISION
        or payload["authorization_scope"] != "internal_quarantine_evaluation_only"
        or payload["excluded_source_controls"]
        != [
            {"relative_path": path, "sha256": sha256, "size_bytes": size}
            for path, size, sha256 in _EXCLUDED_CONTROL_FILES
        ]
        or payload["source_binding"] != _expected_source_binding()
        or payload["source_verified"] is not True
        or payload["ground_truth_content_persisted"] is not False
        or payload["input_bytes_persisted"] is not False
        or payload["provider_executed"] is not False
        or payload["public_artifact_allowed"] is not False
        or payload["scenario_inventory_sha256"] != P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256
        or payload["policy_sha256"] != policy.policy_sha256
        or _string_tuple(payload["nonclaims"], label="nonclaims") != _NONCLAIMS
    ):
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest policy or nonclaim boundary drifted"
        )
    manifest_sha = _sha256(payload["manifest_sha256"], label="manifest_sha256")
    unsigned = dict(payload)
    del unsigned["manifest_sha256"]
    if manifest_sha != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise Ccocrv2AdapterClassifierValidationError("CC-OCR-V2 manifest seal drifted")
    return payload


def run_ccocrv2_adapter_classifier_v1() -> dict[str, object]:
    """Build deterministic internal-only evidence from the accepted pinned snapshot."""
    try:
        verification = verify_ccocrv2_quarantine_acquisition_v1()
    except Ccocrv2QuarantineAcquisitionError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 source acquisition verification failed"
        ) from exc
    layout = default_ccocrv2_acquisition_layout_v1()
    return _build_manifest(corpus_root=layout.corpus_root, verification=verification)


def run_ccocrv2_adapter_classifier_test_seam_v1(
    *,
    corpus_root: Path,
    verification: Ccocrv2AcquisitionVerification,
) -> dict[str, object]:
    return _build_manifest(corpus_root=corpus_root, verification=verification)


def _read_manifest(path: Path) -> dict[str, object]:
    snapshot = _read_file_snapshot(path, maximum=_MAX_MANIFEST_BYTES)
    return _decode_json(snapshot, label="CC-OCR-V2 adapter/classifier manifest")


def verify_ccocrv2_adapter_classifier_manifest_v1(
    *,
    manifest_path: Path,
) -> dict[str, object]:
    persisted = validate_ccocrv2_adapter_classifier_manifest_v1(_read_manifest(manifest_path))
    rebuilt = run_ccocrv2_adapter_classifier_v1()
    if persisted != rebuilt:
        raise Ccocrv2AdapterClassifierValidationError(
            "persisted CC-OCR-V2 manifest does not match source reconstruction"
        )
    return persisted


def _validated_output_path(output_path: Path) -> Path:
    layout = default_ccocrv2_acquisition_layout_v1()
    try:
        output = output_path.resolve(strict=False)
        quarantine_root = layout.root.resolve(strict=False)
        protected_files = {
            P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH.resolve(strict=False),
            P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH.resolve(strict=False),
        }
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest output path is unavailable"
        ) from exc
    if output == quarantine_root or quarantine_root in output.parents or output in protected_files:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 evidence output overlaps a protected trust root"
        )
    return output


def _validate_existing_output_target(output: Path) -> None:
    try:
        exists = output.exists()
    except OSError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest output path is unavailable"
        ) from exc
    if not exists:
        return
    try:
        validate_ccocrv2_adapter_classifier_manifest_v1(_read_manifest(output))
    except Ccocrv2AdapterClassifierValidationError as exc:
        raise Ccocrv2AdapterClassifierValidationError(
            "existing CC-OCR-V2 output is not replaceable adapter evidence"
        ) from exc


def write_ccocrv2_adapter_classifier_manifest_v1(*, output_path: Path) -> dict[str, object]:
    output = _validated_output_path(output_path)
    _validate_existing_output_target(output)
    manifest = run_ccocrv2_adapter_classifier_v1()
    rebuilt = run_ccocrv2_adapter_classifier_v1()
    if manifest != rebuilt:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 source reconstruction changed before evidence publication"
        )
    output.parent.mkdir(parents=True, exist_ok=True)
    if _validated_output_path(output_path) != output:
        raise Ccocrv2AdapterClassifierValidationError(
            "CC-OCR-V2 manifest output path changed before publication"
        )
    _validate_existing_output_target(output)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.",
        suffix=".tmp",
        dir=output.parent,
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(_persisted_json_bytes(manifest))
            stream.flush()
            os.fsync(stream.fileno())
        persisted = validate_ccocrv2_adapter_classifier_manifest_v1(_read_manifest(temporary))
        if persisted != manifest:
            raise Ccocrv2AdapterClassifierValidationError(
                "staged CC-OCR-V2 manifest does not match source reconstruction"
            )
        if _validated_output_path(output_path) != output:
            raise Ccocrv2AdapterClassifierValidationError(
                "CC-OCR-V2 manifest output path changed before atomic replace"
            )
        _validate_existing_output_target(output)
        temporary.replace(output)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return persisted


__all__ = [
    "P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_GATE_ID",
    "P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA",
    "P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH",
    "P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SCHEMA",
    "P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256",
    "Ccocrv2AdapterClassifierPolicyV1",
    "Ccocrv2AdapterClassifierValidationError",
    "classify_ccocrv2_ground_truth_test_seam_v1",
    "inspect_ccocrv2_triplet_test_seam_v1",
    "load_ccocrv2_adapter_classifier_policy_v1",
    "run_ccocrv2_adapter_classifier_test_seam_v1",
    "run_ccocrv2_adapter_classifier_v1",
    "validate_ccocrv2_adapter_classifier_manifest_v1",
    "verify_ccocrv2_adapter_classifier_manifest_v1",
    "write_ccocrv2_adapter_classifier_manifest_v1",
]

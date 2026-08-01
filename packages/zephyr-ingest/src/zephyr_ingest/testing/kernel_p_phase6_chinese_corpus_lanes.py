from __future__ import annotations

import hashlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Mapping, cast

from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA,
    load_chinese_authority_source_policy_v1,
)

P6_Q01_CHINESE_CORPUS_LANE_SCHEMA: Final[str] = "kernel_p_phase6_chinese_corpus_lane_contract_v1"
P6_Q01_CHINESE_CORPUS_LANE_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01-CONTRACT-AMENDMENT01"
)
P6_Q01_CHINESE_CORPUS_LANE_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_corpus_lane_contract.json"
)
P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256: Final[str] = (
    "7eda393e9a01f0d4cf454f66dae58138ae6457722598d1d09536e77a5a994a94"
)
P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256: Final[str] = (
    "d45dfa86e3372da89b15cee653f714f73876912732ac5510a465fcb4648a06de"
)

_MAX_CONTRACT_BYTES: Final[int] = 64_000
_POLICY_ID: Final[str] = "zephyr-private-chinese-ocr-authority-source-v1"


class ChineseCorpusLaneValidationError(ValueError):
    """Raised when the Chinese corpus lane contract is invalid."""


@dataclass(frozen=True)
class ChineseCorpusLane:
    lane_id: str
    status: str
    ground_truth_source: str
    minimum_independent_transcribers: int
    adjudication_required: bool
    provider_output_allowed_in_ground_truth: bool
    allowed_claims: tuple[str, ...]
    blocked_claims: tuple[str, ...]
    blind_previous_pass_required: bool | None
    minimum_pass_separation_seconds: int | None
    minimum_reviewers: int | None
    minimum_transcription_passes: int | None
    pass_content_sha256_required: bool | None
    pass_timestamp_evidence_required: bool | None


@dataclass(frozen=True)
class ChineseCorpusLaneContract:
    schema_version: str
    gate_id: str
    status: str
    contract_sha256: str
    lanes: tuple[ChineseCorpusLane, ...]
    nonclaims: tuple[str, ...]

    def lane(self, lane_id: str) -> ChineseCorpusLane:
        for lane in self.lanes:
            if lane.lane_id == lane_id:
                return lane
        raise ChineseCorpusLaneValidationError(f"unknown Chinese corpus lane: {lane_id}")


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ChineseCorpusLaneValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _stable_open_file_identity(before: os.stat_result, after: os.stat_result) -> bool:
    return (
        os.path.samestat(before, after)
        and before.st_mode == after.st_mode
        and before.st_nlink == after.st_nlink
        and before.st_size == after.st_size
        and before.st_mtime_ns == after.st_mtime_ns
        and before.st_ctime_ns == after.st_ctime_ns
    )


def _same_path_file_identity(opened: os.stat_result, observed: os.stat_result) -> bool:
    return (
        os.path.samestat(opened, observed)
        and opened.st_mode == observed.st_mode
        and opened.st_nlink == observed.st_nlink
        and opened.st_size == observed.st_size
    )


def _bounded_contract_file_opener(path: str, flags: int) -> int:
    for flag_name in (
        "O_BINARY",
        "O_CLOEXEC",
        "O_NOINHERIT",
        "O_NOCTTY",
        "O_NOFOLLOW",
        "O_NONBLOCK",
    ):
        flag = getattr(os, flag_name, None)
        if type(flag) is int:
            flags |= flag
    return os.open(path, flags)


def _read_contract(path: Path) -> tuple[dict[str, object], bytes]:
    if ".." in path.parts:
        raise ChineseCorpusLaneValidationError("lane contract path boundary is invalid")
    try:
        unresolved = path.absolute()
    except OSError as exc:
        raise ChineseCorpusLaneValidationError("lane contract path cannot be resolved") from exc
    if _path_has_link_component(unresolved):
        raise ChineseCorpusLaneValidationError("lane contract path traverses a link")
    try:
        observed_before = unresolved.lstat()
    except OSError as exc:
        raise ChineseCorpusLaneValidationError(f"cannot stat lane contract: {exc}") from exc
    if (
        not stat.S_ISREG(observed_before.st_mode)
        or observed_before.st_nlink != 1
        or observed_before.st_size <= 0
        or observed_before.st_size > _MAX_CONTRACT_BYTES
    ):
        raise ChineseCorpusLaneValidationError(
            "lane contract must be a bounded single-link regular file"
        )

    try:
        descriptor = _bounded_contract_file_opener(str(unresolved), os.O_RDONLY)
    except OSError as exc:
        raise ChineseCorpusLaneValidationError(f"cannot open lane contract: {exc}") from exc
    try:
        opened_before = os.fstat(descriptor)
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            raw = stream.read(_MAX_CONTRACT_BYTES + 1)
        opened_after = os.fstat(descriptor)
    finally:
        os.close(descriptor)
    try:
        observed_after = unresolved.lstat()
    except OSError as exc:
        raise ChineseCorpusLaneValidationError(
            f"lane contract changed while reading: {exc}"
        ) from exc
    if (
        _path_has_link_component(unresolved)
        or not _stable_open_file_identity(opened_before, opened_after)
        or not _same_path_file_identity(opened_after, observed_after)
        or not _same_path_file_identity(observed_before, observed_after)
        or len(raw) != opened_after.st_size
    ):
        raise ChineseCorpusLaneValidationError("lane contract changed while reading")
    if len(raw) > _MAX_CONTRACT_BYTES:
        raise ChineseCorpusLaneValidationError("lane contract size is invalid")
    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ChineseCorpusLaneValidationError(f"lane contract JSON is invalid: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ChineseCorpusLaneValidationError("lane contract must be a JSON object")
    return cast("dict[str, object]", parsed), raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ChineseCorpusLaneValidationError(f"{label} must be an object")
    candidate = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in candidate):
        raise ChineseCorpusLaneValidationError(f"{label} keys must be strings")
    return cast("dict[str, object]", value)


def _string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise ChineseCorpusLaneValidationError(f"{label} must be a non-empty string")
    return value


def _strings(value: object, *, label: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ChineseCorpusLaneValidationError(f"{label} must be a non-empty string list")
    items = cast("list[object]", value)
    strings = tuple(_string(item, label=f"{label}[]") for item in items)
    if len(strings) != len(set(strings)):
        raise ChineseCorpusLaneValidationError(f"{label} contains duplicates")
    return strings


def _boolean(value: object, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise ChineseCorpusLaneValidationError(f"{label} must be boolean")
    return value


def _integer(value: object, *, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ChineseCorpusLaneValidationError(f"{label} must be a non-negative integer")
    return value


def _validate_source_policy_binding(payload: Mapping[str, object]) -> None:
    expected = {
        "policy_file_sha256": P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
        "policy_gate_id": P6_Q01_CHINESE_AUTHORITY_SOURCE_GATE_ID,
        "policy_id": _POLICY_ID,
        "policy_schema_version": P6_Q01_CHINESE_AUTHORITY_SOURCE_SCHEMA,
        "policy_sha256": P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
        "strict_independent_human_policy_preserved": True,
    }
    if dict(payload) != expected:
        raise ChineseCorpusLaneValidationError("source policy binding drifted")
    load_chinese_authority_source_policy_v1()


def _expected_lane_payloads() -> tuple[dict[str, object], ...]:
    return (
        {
            "adjudication_required": True,
            "allowed_claims": [
                "real_world_chinese_release_authority_candidate_after_future_verification"
            ],
            "blocked_claims": [
                "real_world_chinese_release_authority_currently_proven",
                "mandatory_chinese_slice_complete",
            ],
            "ground_truth_source": "independent_human_transcription",
            "lane_id": "independent_human_real_world_authority",
            "minimum_independent_transcribers": 2,
            "provider_output_allowed_in_ground_truth": False,
            "status": "deferred_external_annotation_resources_required",
        },
        {
            "adjudication_required": False,
            "allowed_claims": [
                "controlled_synthetic_chinese_ocr_regression",
                "deterministic_render_and_degradation_evidence",
            ],
            "blocked_claims": [
                "real_world_chinese_release_authority",
                "natural_document_distribution_quality",
                "mandatory_chinese_slice_complete",
                "independent_holdout_custody",
            ],
            "ground_truth_source": "pre_render_programmatic_source_text",
            "lane_id": "synthetic_controlled_regression",
            "minimum_independent_transcribers": 0,
            "provider_output_allowed_in_ground_truth": False,
            "status": "authorized_for_construction",
        },
        {
            "adjudication_required": False,
            "allowed_claims": [
                "single_reviewer_chinese_ocr_pilot_evidence",
                "development_error_discovery",
            ],
            "blocked_claims": [
                "independent_human_transcription",
                "real_world_chinese_release_authority",
                "mandatory_chinese_slice_complete",
                "independent_holdout_custody",
            ],
            "blind_previous_pass_required": True,
            "ground_truth_source": "single_reviewer_time_separated_double_pass",
            "lane_id": "single_reviewer_pilot",
            "minimum_independent_transcribers": 0,
            "minimum_pass_separation_seconds": 86_400,
            "minimum_reviewers": 1,
            "minimum_transcription_passes": 2,
            "pass_content_sha256_required": True,
            "pass_timestamp_evidence_required": True,
            "provider_output_allowed_in_ground_truth": False,
            "status": "authorized_for_internal_pilot",
        },
    )


def _parse_lane(value: object) -> ChineseCorpusLane:
    payload = _object(value, label="lane")
    required = {
        "adjudication_required",
        "allowed_claims",
        "blocked_claims",
        "ground_truth_source",
        "lane_id",
        "minimum_independent_transcribers",
        "provider_output_allowed_in_ground_truth",
        "status",
    }
    optional = {
        "blind_previous_pass_required",
        "minimum_pass_separation_seconds",
        "minimum_reviewers",
        "minimum_transcription_passes",
        "pass_content_sha256_required",
        "pass_timestamp_evidence_required",
    }
    if not required.issubset(payload):
        raise ChineseCorpusLaneValidationError("lane fields drifted")
    lane_id = _string(payload["lane_id"], label="lane.lane_id")
    if lane_id == "single_reviewer_pilot":
        if set(payload) != required | optional:
            raise ChineseCorpusLaneValidationError("single-reviewer pilot fields drifted")
        if (
            _boolean(
                payload["blind_previous_pass_required"],
                label="lane.blind_previous_pass_required",
            )
            is not True
            or _integer(
                payload["minimum_transcription_passes"],
                label="lane.minimum_transcription_passes",
            )
            != 2
            or _integer(
                payload["minimum_pass_separation_seconds"],
                label="lane.minimum_pass_separation_seconds",
            )
            != 86_400
            or _integer(payload["minimum_reviewers"], label="lane.minimum_reviewers") != 1
            or _boolean(
                payload["pass_content_sha256_required"],
                label="lane.pass_content_sha256_required",
            )
            is not True
            or _boolean(
                payload["pass_timestamp_evidence_required"],
                label="lane.pass_timestamp_evidence_required",
            )
            is not True
        ):
            raise ChineseCorpusLaneValidationError("single-reviewer double-pass boundary drifted")
    elif set(payload) != required:
        raise ChineseCorpusLaneValidationError("lane fields drifted")
    return ChineseCorpusLane(
        lane_id=lane_id,
        status=_string(payload["status"], label="lane.status"),
        ground_truth_source=_string(
            payload["ground_truth_source"], label="lane.ground_truth_source"
        ),
        minimum_independent_transcribers=_integer(
            payload["minimum_independent_transcribers"],
            label="lane.minimum_independent_transcribers",
        ),
        adjudication_required=_boolean(
            payload["adjudication_required"], label="lane.adjudication_required"
        ),
        provider_output_allowed_in_ground_truth=_boolean(
            payload["provider_output_allowed_in_ground_truth"],
            label="lane.provider_output_allowed_in_ground_truth",
        ),
        allowed_claims=_strings(payload["allowed_claims"], label="lane.allowed_claims"),
        blocked_claims=_strings(payload["blocked_claims"], label="lane.blocked_claims"),
        blind_previous_pass_required=(
            _boolean(
                payload["blind_previous_pass_required"],
                label="lane.blind_previous_pass_required",
            )
            if lane_id == "single_reviewer_pilot"
            else None
        ),
        minimum_pass_separation_seconds=(
            _integer(
                payload["minimum_pass_separation_seconds"],
                label="lane.minimum_pass_separation_seconds",
            )
            if lane_id == "single_reviewer_pilot"
            else None
        ),
        minimum_reviewers=(
            _integer(payload["minimum_reviewers"], label="lane.minimum_reviewers")
            if lane_id == "single_reviewer_pilot"
            else None
        ),
        minimum_transcription_passes=(
            _integer(
                payload["minimum_transcription_passes"],
                label="lane.minimum_transcription_passes",
            )
            if lane_id == "single_reviewer_pilot"
            else None
        ),
        pass_content_sha256_required=(
            _boolean(
                payload["pass_content_sha256_required"],
                label="lane.pass_content_sha256_required",
            )
            if lane_id == "single_reviewer_pilot"
            else None
        ),
        pass_timestamp_evidence_required=(
            _boolean(
                payload["pass_timestamp_evidence_required"],
                label="lane.pass_timestamp_evidence_required",
            )
            if lane_id == "single_reviewer_pilot"
            else None
        ),
    )


def validate_chinese_corpus_lane_contract_v1(
    value: Mapping[str, object],
) -> ChineseCorpusLaneContract:
    payload = dict(value)
    required = {
        "authority_reconciliation",
        "contract_sha256",
        "gate_id",
        "holdout_policy",
        "lanes",
        "next_gates",
        "nonclaims",
        "schema_version",
        "source_policy_binding",
        "status",
        "storage_policy",
        "synthetic_construction_requirements",
    }
    if set(payload) != required:
        raise ChineseCorpusLaneValidationError("lane contract fields drifted")
    unsigned = dict(payload)
    observed_contract_sha256 = _string(
        unsigned.pop("contract_sha256"), label="contract.contract_sha256"
    )
    calculated_contract_sha256 = _sha256_bytes(_canonical_json_bytes(unsigned))
    if (
        observed_contract_sha256 != calculated_contract_sha256
        or observed_contract_sha256 != P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256
    ):
        raise ChineseCorpusLaneValidationError("lane contract seal drifted")

    if payload["schema_version"] != P6_Q01_CHINESE_CORPUS_LANE_SCHEMA:
        raise ChineseCorpusLaneValidationError("lane contract schema drifted")
    if payload["gate_id"] != P6_Q01_CHINESE_CORPUS_LANE_GATE_ID:
        raise ChineseCorpusLaneValidationError("lane contract gate binding drifted")
    if payload["status"] != "lane_contract_defined_corpora_not_constructed":
        raise ChineseCorpusLaneValidationError("lane contract status drifted")
    _validate_source_policy_binding(
        _object(payload["source_policy_binding"], label="source_policy_binding")
    )

    lanes_value = payload["lanes"]
    if not isinstance(lanes_value, list):
        raise ChineseCorpusLaneValidationError("lanes must be a list")
    lane_items = cast("list[object]", lanes_value)
    lane_payloads = tuple(_object(item, label="lane") for item in lane_items)
    if lane_payloads != _expected_lane_payloads():
        raise ChineseCorpusLaneValidationError("lane content drifted")
    lanes = tuple(_parse_lane(item) for item in lane_items)
    if tuple(lane.lane_id for lane in lanes) != (
        "independent_human_real_world_authority",
        "synthetic_controlled_regression",
        "single_reviewer_pilot",
    ):
        raise ChineseCorpusLaneValidationError("lane order or membership drifted")

    strict, synthetic, pilot = lanes
    if not (
        strict.minimum_independent_transcribers == 2
        and strict.adjudication_required
        and strict.ground_truth_source == "independent_human_transcription"
        and strict.status == "deferred_external_annotation_resources_required"
    ):
        raise ChineseCorpusLaneValidationError("strict human authority lane weakened")
    if any(lane.provider_output_allowed_in_ground_truth for lane in lanes):
        raise ChineseCorpusLaneValidationError("provider output cannot enter ground truth")
    if "real_world_chinese_release_authority" not in synthetic.blocked_claims:
        raise ChineseCorpusLaneValidationError("synthetic authority boundary weakened")
    if "independent_human_transcription" not in pilot.blocked_claims:
        raise ChineseCorpusLaneValidationError("single-reviewer independence overclaim")
    if not (
        pilot.minimum_independent_transcribers == 0
        and pilot.minimum_reviewers == 1
        and pilot.minimum_transcription_passes == 2
        and pilot.minimum_pass_separation_seconds == 86_400
        and pilot.blind_previous_pass_required is True
        and pilot.pass_content_sha256_required is True
        and pilot.pass_timestamp_evidence_required is True
    ):
        raise ChineseCorpusLaneValidationError("single-reviewer pilot evidence boundary drifted")
    if any(set(lane.allowed_claims) & set(lane.blocked_claims) for lane in lanes):
        raise ChineseCorpusLaneValidationError("lane allowed and blocked claims overlap")

    reconciliation = _object(payload["authority_reconciliation"], label="authority_reconciliation")
    if reconciliation != {
        "chinese_slice_current_status": "blocked_pending_real_world_authority_data",
        "independent_human_lane_required_for_real_world_authority": True,
        "single_reviewer_pilot_satisfies_real_world_authority": False,
        "synthetic_lane_satisfies_real_world_authority": False,
    }:
        raise ChineseCorpusLaneValidationError("authority reconciliation boundary drifted")

    holdout = _object(payload["holdout_policy"], label="holdout_policy")
    if holdout != {
        "document_group_role_isolation_required": True,
        "independent_custody_claimed_for_single_reviewer_pilot": False,
        "independent_custody_claimed_for_synthetic_lane": False,
        "page_level_random_split_allowed": False,
        "provider_and_threshold_tuning_access_to_holdout_truth_allowed": False,
    }:
        raise ChineseCorpusLaneValidationError("holdout boundary drifted")

    storage = _object(payload["storage_policy"], label="storage_policy")
    if storage != {
        "allowed_repository_artifacts": [
            "aggregate_role_counts",
            "hash_only_receipt_manifest",
            "policy_registry",
        ],
        "authority_source_storage_policy_inherited": True,
        "encryption_at_rest_required": True,
        "external_root_environment_variable": "ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT",
        "private_content_in_repository_allowed": False,
        "private_image_or_ground_truth_in_repository_allowed": False,
        "raw_absolute_path_in_control_plane_allowed": False,
        "raw_locator_in_registry_allowed": False,
        "runtime_root_authorized_by_operator_required": True,
    }:
        raise ChineseCorpusLaneValidationError("storage boundary drifted")

    synthetic_requirements = _object(
        payload["synthetic_construction_requirements"],
        label="synthetic_construction_requirements",
    )
    if synthetic_requirements != {
        "content_and_font_rights_evidence_required": True,
        "deterministic_degradation_seed_required": True,
        "deterministic_render_seed_required": True,
        "document_group_split_required": True,
        "ground_truth_must_preexist_render": True,
        "input_and_ground_truth_hashes_required": True,
        "mixed_language_and_numeric_dense_coverage_required": True,
        "provider_generated_text_allowed": False,
        "simplified_and_traditional_coverage_required": True,
    }:
        raise ChineseCorpusLaneValidationError("synthetic construction requirements weakened")
    if _object(payload["next_gates"], label="next_gates") != {
        "external_real_world_authority": (
            "deferred_until_qualified_dataset_or_independent_annotation_resources"
        ),
        "single_reviewer_pilot": ("Kernel-P-Phase6-P6-Q01-CHINESE-SINGLE-REVIEWER-PILOT01"),
        "synthetic_corpus": "Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01",
    }:
        raise ChineseCorpusLaneValidationError("next-gate routing drifted")

    nonclaims = _strings(payload["nonclaims"], label="nonclaims")
    if nonclaims != (
        "chinese_corpus_constructed_not_claimed",
        "synthetic_chinese_corpus_constructed_not_claimed",
        "single_reviewer_pilot_constructed_not_claimed",
        "real_world_chinese_release_authority_not_claimed",
        "mandatory_chinese_slice_complete_not_claimed",
        "independent_holdout_custody_not_claimed",
        "ocr_provider_quality_not_claimed",
        "production_readiness_not_claimed",
        "phase6_complete_not_claimed",
    ):
        raise ChineseCorpusLaneValidationError("lane contract nonclaims drifted")

    return ChineseCorpusLaneContract(
        schema_version=cast("str", payload["schema_version"]),
        gate_id=cast("str", payload["gate_id"]),
        status=cast("str", payload["status"]),
        contract_sha256=observed_contract_sha256,
        lanes=lanes,
        nonclaims=nonclaims,
    )


def load_chinese_corpus_lane_contract_v1(
    path: Path = P6_Q01_CHINESE_CORPUS_LANE_PATH,
) -> ChineseCorpusLaneContract:
    payload, raw = _read_contract(path)
    if path == P6_Q01_CHINESE_CORPUS_LANE_PATH:
        observed_file_sha256 = _sha256_bytes(raw)
        if observed_file_sha256 != P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256:
            raise ChineseCorpusLaneValidationError("checked-in lane contract file drifted")
    return validate_chinese_corpus_lane_contract_v1(payload)


__all__ = [
    "ChineseCorpusLane",
    "ChineseCorpusLaneContract",
    "ChineseCorpusLaneValidationError",
    "P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256",
    "P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256",
    "P6_Q01_CHINESE_CORPUS_LANE_GATE_ID",
    "P6_Q01_CHINESE_CORPUS_LANE_PATH",
    "P6_Q01_CHINESE_CORPUS_LANE_SCHEMA",
    "load_chinese_corpus_lane_contract_v1",
    "validate_chinese_corpus_lane_contract_v1",
]

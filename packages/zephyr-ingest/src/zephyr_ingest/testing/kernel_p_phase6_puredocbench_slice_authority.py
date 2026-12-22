from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from collections import Counter
from collections.abc import Mapping
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    P6_Q01_SLICE01_GATE_ID,
    P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
    validate_ocr_slice_role_count_manifest_shape_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_holdout_custody import (
    P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256,
    P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_role_authority import (
    P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
    verify_puredocbench_role_authority_manifest_v1,
)

P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-SLICE-AUTHORITY01"
)
P6_Q01_PUREDOCBENCH_SELECTION_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_slice_selection_manifest_v1"
)
P6_Q01_PUREDOCBENCH_LABEL_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_slice_label_manifest_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_SELECTION_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_slice_holdout_selection_commitment_v1"
)
P6_Q01_PUREDOCBENCH_HOLDOUT_LABEL_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_slice_holdout_label_commitment_v1"
)
P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_RECEIPT_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_slice_authority_receipt_v1"
)
P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_PATH: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\role-authority-hf01\manifest.json"
)
P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_PATH: Final[Path] = Path(
    r"D:\Zephyr_Runtime-P\benchmarks\custody\puredocbench\1.0\custody01-proven\public\custody_receipt.json"
)
P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_OUTPUT_ROOT: Final[Path] = Path(
    r"D:\Zephyr_Runtime-P\benchmarks\authority\puredocbench\1.0\slice-authority01"
)

_DATASET_ID: Final[str] = "puredocbench-v1.0"
_HF_REVISION: Final[str] = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
_DEVELOPMENT_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate")
_ROLES: Final[tuple[str, ...]] = (*_DEVELOPMENT_ROLES, "holdout")
_AUTHORIZED_SLICES: Final[tuple[str, ...]] = ("clean", "degraded")
_CLASSIFIER_POLICY_ID: Final[str] = "puredocbench-publisher-track-and-real-chain-v1"
_PRE_RECONCILIATION_CORPUS_AUTHORITY_SHA256: Final[str] = (
    "265212fbde2732305aa8e27184864c17f3f66dee053e1ef8064c4285943362fe"
)
_PRE_RECONCILIATION_SLICE_AUTHORITY_SHA256: Final[str] = (
    "ff7bd848f4b584106dc4861532d74067474c852780c32e501bc8ce3c82751b56"
)
_PRE_RECONCILIATION_SLICE_POLICY_SHA256: Final[str] = (
    "0d23b4f213377248613fac443f4eee83a8868bae5cde00d264e375cf4bb7f9fd"
)
_MAX_CASES: Final[int] = 10_000
_MAX_RECEIPT_BYTES: Final[int] = 64 * 1024
_MAX_AUTHORITY_ARTIFACT_BYTES: Final[int] = 16 * 1024 * 1024
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_NONCLAIMS: Final[tuple[str, ...]] = (
    "canonical_slice_registry_promotion_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_membership_public_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "holdout_evaluated_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "thresholds_frozen_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_FORBIDDEN_PUBLIC_KEYS: Final[frozenset[str]] = frozenset(
    {
        "absolute_path",
        "api_key",
        "authorization",
        "cookie",
        "ground_truth",
        "input_path",
        "password",
        "private_key",
        "release_key",
        "secret",
        "token",
    }
)


class PureDocBenchSliceAuthorityValidationError(ValueError):
    """Raised when PureDocBench slice-authority evidence fails closed."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _semantic_sha256(value: object) -> str:
    return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()


def _mapping(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise PureDocBenchSliceAuthorityValidationError(f"{label} must be a plain object")
    payload = cast("dict[object, object]", value)
    if any(type(key) is not str for key in payload):
        raise PureDocBenchSliceAuthorityValidationError(f"{label} keys must be strings")
    return cast("dict[str, object]", payload)


def _array(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise PureDocBenchSliceAuthorityValidationError(f"{label} must be a plain array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or len(value) > 2048:
        raise PureDocBenchSliceAuthorityValidationError(f"{label} must be a bounded string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise PureDocBenchSliceAuthorityValidationError(f"{label} must be lowercase SHA256")
    return text


def _integer(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= _MAX_CASES:
        raise PureDocBenchSliceAuthorityValidationError(
            f"{label} must be an integer between {minimum} and {_MAX_CASES}"
        )
    return value


def _reject_public_secrets(value: object) -> None:
    if type(value) is dict:
        for key, nested in _mapping(cast("object", value), label="public evidence").items():
            if key.lower() in _FORBIDDEN_PUBLIC_KEYS:
                raise PureDocBenchSliceAuthorityValidationError(
                    f"public evidence contains forbidden field: {key}"
                )
            _reject_public_secrets(nested)
    elif type(value) is list:
        for nested in _array(cast("object", value), label="public evidence array"):
            _reject_public_secrets(nested)
    elif isinstance(value, str) and (
        PurePosixPath(value).is_absolute() or PureWindowsPath(value).is_absolute()
    ):
        raise PureDocBenchSliceAuthorityValidationError("public evidence contains an absolute path")


def _authority_bindings() -> dict[str, object]:
    # Reconstruct accepted evidence without circularly trusting its current registry consumer.
    return {
        "corpus_authority_registry_sha256": _PRE_RECONCILIATION_CORPUS_AUTHORITY_SHA256,
        "required_slices": [
            "clean",
            "degraded",
            "scan",
            "receipt",
            "chinese",
            "english",
            "numeric_dense",
            "mixed_language",
        ],
        "slice_authority_registry_sha256": _PRE_RECONCILIATION_SLICE_AUTHORITY_SHA256,
        "slice_policy_sha256": _PRE_RECONCILIATION_SLICE_POLICY_SHA256,
    }


def _validate_custody_receipt(
    value: Mapping[str, object],
    *,
    role_manifest: Mapping[str, object],
    require_accepted_hash: bool,
) -> dict[str, object]:
    payload = dict(value)
    unsigned = dict(payload)
    receipt_sha256 = _sha256(unsigned.pop("receipt_sha256", None), label="custody receipt sha")
    if receipt_sha256 != _semantic_sha256(unsigned):
        raise PureDocBenchSliceAuthorityValidationError("custody receipt is not self-sealed")
    if require_accepted_hash and receipt_sha256 != P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256:
        raise PureDocBenchSliceAuthorityValidationError("custody receipt is not accepted")
    holdout = _mapping(role_manifest.get("holdout_commitment"), label="holdout commitment")
    assignment = _mapping(role_manifest.get("assignment"), label="role assignment")
    role_counts = _mapping(assignment.get("role_case_counts"), label="role case counts")
    holdout_counts = _mapping(role_counts.get("holdout"), label="holdout role counts")
    if (
        payload.get("schema_version") != P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA
        or payload.get("dataset_id") != _DATASET_ID
        or payload.get("provider_executed") is not False
        or payload.get("holdout_membership_public") is not False
        or payload.get("holdout_provider_access_authorized") is not False
        or payload.get("release_grant_issued") is not False
        or payload.get("holdout_case_count") != holdout.get("case_count")
        or payload.get("holdout_case_count") != holdout_counts.get("total")
        or payload.get("holdout_selection_commitment_sha256")
        != holdout.get("selection_commitment_sha256")
        or payload.get("holdout_label_commitment_sha256") != holdout.get("label_commitment_sha256")
    ):
        raise PureDocBenchSliceAuthorityValidationError(
            "custody receipt does not bind the role-authority holdout"
        )
    _reject_public_secrets(payload)
    return payload


def _role_cases(
    role_manifest: Mapping[str, object], *, evaluation_role: str
) -> list[dict[str, object]]:
    if evaluation_role not in _DEVELOPMENT_ROLES:
        raise PureDocBenchSliceAuthorityValidationError(
            "case membership is available only for development roles"
        )
    development = _mapping(
        role_manifest.get("development_membership"), label="development membership"
    )
    cases = [
        _mapping(item, label=f"development case {index}")
        for index, item in enumerate(_array(development.get("cases"), label="development cases"))
    ]
    selected = [case for case in cases if case.get("evaluation_role") == evaluation_role]
    assignment = _mapping(role_manifest.get("assignment"), label="role assignment")
    counts = _mapping(assignment.get("role_case_counts"), label="role case counts")
    role_counts = _mapping(counts.get(evaluation_role), label=f"{evaluation_role} counts")
    if len(selected) != _integer(
        role_counts.get("total"), label=f"{evaluation_role}.total", minimum=1
    ):
        raise PureDocBenchSliceAuthorityValidationError(
            f"{evaluation_role} membership count drifted"
        )
    return selected


def _selection_case(case: Mapping[str, object], *, evaluation_role: str) -> dict[str, object]:
    slices = _array(case.get("slice_candidates"), label="case slice candidates")
    if (
        case.get("evaluation_role") != evaluation_role
        or len(slices) != 1
        or slices[0] not in _AUTHORIZED_SLICES
    ):
        raise PureDocBenchSliceAuthorityValidationError("case role or slice assignment drifted")
    return {
        "case_id": _sha256(case.get("case_id"), label="case id"),
        "evaluation_role": evaluation_role,
        "ground_truth_sha256": _sha256(
            case.get("ground_truth_sha256"), label="ground truth sha256"
        ),
        "input_sha256": _sha256(case.get("input_sha256"), label="input sha256"),
        "input_track": _string(case.get("input_track"), label="input track"),
        "role_group_ref": _sha256(case.get("role_group_ref"), label="role group ref"),
        "slice_ids": [cast("str", slices[0])],
        "source_case_ref": _sha256(case.get("source_case_ref"), label="source case ref"),
        "source_group_ref": _sha256(case.get("source_group_ref"), label="source group ref"),
    }


def _build_selection_manifest(
    role_manifest: Mapping[str, object],
    *,
    evaluation_role: str,
    bindings: Mapping[str, object],
) -> dict[str, object]:
    cases = sorted(
        (
            _selection_case(case, evaluation_role=evaluation_role)
            for case in _role_cases(role_manifest, evaluation_role=evaluation_role)
        ),
        key=lambda case: cast("str", case["case_id"]),
    )
    counts = Counter(cast("str", _array(case["slice_ids"], label="slice ids")[0]) for case in cases)
    if any(counts[slice_id] < 1 for slice_id in _AUTHORIZED_SLICES):
        raise PureDocBenchSliceAuthorityValidationError(
            f"{evaluation_role} must contain clean and degraded cases"
        )
    adapter = _mapping(role_manifest.get("adapter_binding"), label="adapter binding")
    development = _mapping(
        role_manifest.get("development_membership"), label="development membership"
    )
    payload: dict[str, object] = {
        "adapter_manifest_sha256": _sha256(
            adapter.get("adapter_manifest_sha256"), label="adapter manifest sha256"
        ),
        "artifact_visibility": "internal",
        "case_count": len(cases),
        "case_counts_by_slice": dict(sorted(counts.items())),
        "case_set_sha256": _semantic_sha256(cases),
        "cases": cases,
        "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
        "dataset_id": _DATASET_ID,
        "development_case_set_sha256": _sha256(
            development.get("case_set_sha256"), label="development case set sha256"
        ),
        "evaluation_role": evaluation_role,
        "gate_id": P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID,
        "ground_truth_content_persisted": False,
        "hf_revision": _HF_REVISION,
        "nonclaims": list(_NONCLAIMS),
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_authority_manifest_sha256": _sha256(
            role_manifest.get("manifest_sha256"), label="role manifest sha256"
        ),
        "role_policy_sha256": P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
        "schema_version": P6_Q01_PUREDOCBENCH_SELECTION_MANIFEST_SCHEMA,
        "selection_status": "development_membership_projected",
        "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
        "slice_policy_sha256": bindings["slice_policy_sha256"],
    }
    payload["selection_manifest_sha256"] = _semantic_sha256(payload)
    return payload


def _label_case(
    selection_case: Mapping[str, object],
    *,
    role_case: Mapping[str, object],
    role_manifest_sha256: str,
) -> dict[str, object]:
    if selection_case.get("case_id") != role_case.get("case_id"):
        raise PureDocBenchSliceAuthorityValidationError("label case identity drifted")
    slice_id = cast("str", _array(selection_case["slice_ids"], label="slice ids")[0])
    private_evidence = {
        "case_id": selection_case["case_id"],
        "classifier_evidence_kind": _string(
            role_case.get("classifier_evidence_kind"), label="classifier evidence kind"
        ),
        "classifier_evidence_sha256": _sha256(
            role_case.get("classifier_evidence_sha256"), label="classifier evidence sha256"
        ),
        "classifier_policy_id": _CLASSIFIER_POLICY_ID,
        "classifier_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "dataset_id": _DATASET_ID,
        "evaluation_role": selection_case["evaluation_role"],
        "ground_truth_sha256": selection_case["ground_truth_sha256"],
        "input_sha256": selection_case["input_sha256"],
        "role_authority_manifest_sha256": role_manifest_sha256,
        "slice_id": slice_id,
        "source_case_ref": selection_case["source_case_ref"],
        "source_group_ref": selection_case["source_group_ref"],
    }
    return {
        "case_id": selection_case["case_id"],
        "ground_truth_sha256": selection_case["ground_truth_sha256"],
        "input_sha256": selection_case["input_sha256"],
        "slice_labels": [
            {
                "classifier_policy_id": _CLASSIFIER_POLICY_ID,
                "classifier_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
                "evidence_kind": private_evidence["classifier_evidence_kind"],
                "evidence_ref_sha256": _semantic_sha256(private_evidence),
                "slice_id": slice_id,
            }
        ],
    }


def _build_label_manifest(
    selection_manifest: Mapping[str, object],
    *,
    role_manifest: Mapping[str, object],
) -> dict[str, object]:
    role = _string(selection_manifest.get("evaluation_role"), label="evaluation role")
    role_cases = {
        _sha256(case.get("case_id"), label="role case id"): case
        for case in _role_cases(role_manifest, evaluation_role=role)
    }
    role_sha = _sha256(role_manifest.get("manifest_sha256"), label="role manifest sha256")
    cases = [
        _label_case(
            _mapping(item, label=f"selection case {index}"),
            role_case=role_cases[
                _sha256(
                    _mapping(item, label=f"selection case {index}").get("case_id"),
                    label="selection case id",
                )
            ],
            role_manifest_sha256=role_sha,
        )
        for index, item in enumerate(
            _array(selection_manifest.get("cases"), label="selection cases")
        )
    ]
    payload: dict[str, object] = {
        "artifact_visibility": "evidence",
        "case_count": len(cases),
        "case_counts_by_slice": _mapping(
            selection_manifest["case_counts_by_slice"], label="selection slice counts"
        ),
        "case_set_sha256": _semantic_sha256(cases),
        "cases": cases,
        "corpus_authority_registry_sha256": selection_manifest["corpus_authority_registry_sha256"],
        "dataset_id": _DATASET_ID,
        "evaluation_role": role,
        "gate_id": P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID,
        "ground_truth_content_persisted": False,
        "hf_revision": _HF_REVISION,
        "nonclaims": list(_NONCLAIMS),
        "provider_executed": False,
        "public_safe": True,
        "role_authority_manifest_sha256": role_sha,
        "schema_version": P6_Q01_PUREDOCBENCH_LABEL_MANIFEST_SCHEMA,
        "selection_manifest_sha256": selection_manifest["selection_manifest_sha256"],
        "slice_authority_registry_sha256": selection_manifest["slice_authority_registry_sha256"],
    }
    payload["label_manifest_sha256"] = _semantic_sha256(payload)
    return payload


def _build_holdout_commitments(
    role_manifest: Mapping[str, object],
    *,
    custody_receipt: Mapping[str, object],
    bindings: Mapping[str, object],
) -> tuple[dict[str, object], dict[str, object]]:
    holdout = _mapping(role_manifest.get("holdout_commitment"), label="holdout commitment")
    raw_counts = _mapping(holdout.get("case_counts"), label="holdout case counts")
    counts = {
        slice_id: _integer(raw_counts.get(slice_id), label=f"holdout.{slice_id}", minimum=1)
        for slice_id in _AUTHORIZED_SLICES
    }
    total = _integer(holdout.get("case_count"), label="holdout total", minimum=1)
    if sum(counts.values()) != total:
        raise PureDocBenchSliceAuthorityValidationError("holdout slice counts do not total")
    source_selection_sha = _sha256(
        holdout.get("selection_commitment_sha256"), label="holdout selection commitment"
    )
    selection: dict[str, object] = {
        "artifact_visibility": "internal",
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_count": total,
        "case_counts_by_slice": counts,
        "case_set_sha256": _sha256(holdout.get("case_set_sha256"), label="holdout case set"),
        "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
        "custody_manifest_sha256": _sha256(
            custody_receipt.get("custody_manifest_sha256"), label="custody manifest sha256"
        ),
        "custody_receipt_sha256": _sha256(
            custody_receipt.get("receipt_sha256"), label="custody receipt sha256"
        ),
        "dataset_id": _DATASET_ID,
        "evaluation_role": "holdout",
        "gate_id": P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID,
        "hf_revision": _HF_REVISION,
        "membership_persisted": False,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_authority_manifest_sha256": _sha256(
            role_manifest.get("manifest_sha256"), label="role manifest sha256"
        ),
        "role_policy_sha256": P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_SELECTION_SCHEMA,
        "selection_status": "sealed_commitment_no_case_membership",
        "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
        "slice_policy_sha256": bindings["slice_policy_sha256"],
        "source_selection_commitment_sha256": source_selection_sha,
    }
    selection["selection_manifest_sha256"] = _semantic_sha256(selection)
    label: dict[str, object] = {
        "artifact_visibility": "evidence",
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_count": total,
        "case_counts_by_slice": counts,
        "classifier_policy_id": _CLASSIFIER_POLICY_ID,
        "classifier_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
        "custody_receipt_sha256": custody_receipt["receipt_sha256"],
        "dataset_id": _DATASET_ID,
        "evaluation_role": "holdout",
        "ground_truth_content_persisted": False,
        "label_status": "precomputed_clean_degraded_labels_sealed_without_membership",
        "membership_persisted": False,
        "provider_executed": False,
        "public_safe": True,
        "role_authority_manifest_sha256": selection["role_authority_manifest_sha256"],
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_LABEL_SCHEMA,
        "selection_manifest_sha256": selection["selection_manifest_sha256"],
        "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
        "slice_policy_sha256": bindings["slice_policy_sha256"],
        "source_label_commitment_sha256": _sha256(
            holdout.get("label_commitment_sha256"), label="holdout label commitment"
        ),
        "source_selection_commitment_sha256": source_selection_sha,
    }
    label["label_manifest_sha256"] = _semantic_sha256(label)
    return selection, label


def _build_role_count_manifest(
    *,
    evaluation_role: str,
    counts: Mapping[str, int],
    selection_manifest_sha256: str,
    label_manifest_sha256: str,
    bindings: Mapping[str, object],
) -> dict[str, object]:
    required_slices = [
        _string(item, label="required slice")
        for item in _array(bindings["required_slices"], label="required slices")
    ]
    rows = [
        {
            "case_count": counts.get(slice_id, 0),
            "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
            "dataset_id": _DATASET_ID,
            "evaluation_role": evaluation_role,
            "label_manifest_sha256": label_manifest_sha256,
            "selection_manifest_sha256": selection_manifest_sha256,
            "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
            "slice_id": slice_id,
            "slice_policy_sha256": bindings["slice_policy_sha256"],
        }
        for slice_id in required_slices
    ]
    payload: dict[str, object] = {
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
        "count_set_sha256": _semantic_sha256(rows),
        "counts": rows,
        "dataset_id": _DATASET_ID,
        "evaluation_role": evaluation_role,
        "label_manifest_sha256": label_manifest_sha256,
        "schema_version": P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
        "selection_manifest_sha256": selection_manifest_sha256,
        "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
        "slice_policy_sha256": bindings["slice_policy_sha256"],
    }
    payload["role_count_manifest_sha256"] = _semantic_sha256(payload)
    return validate_ocr_slice_role_count_manifest_shape_v1(payload)


def _build_bundle(
    *,
    role_manifest: Mapping[str, object],
    custody_receipt: Mapping[str, object],
    bindings: Mapping[str, object],
    require_accepted_receipt: bool,
) -> dict[str, object]:
    receipt = _validate_custody_receipt(
        custody_receipt,
        role_manifest=role_manifest,
        require_accepted_hash=require_accepted_receipt,
    )
    selections = [
        _build_selection_manifest(role_manifest, evaluation_role=role, bindings=bindings)
        for role in _DEVELOPMENT_ROLES
    ]
    labels = [
        _build_label_manifest(selection, role_manifest=role_manifest) for selection in selections
    ]
    holdout_selection, holdout_label = _build_holdout_commitments(
        role_manifest,
        custody_receipt=receipt,
        bindings=bindings,
    )
    role_counts: list[dict[str, object]] = []
    for selection, label in zip(selections, labels, strict=True):
        counts = {
            key: _integer(value, label=f"{selection['evaluation_role']}.{key}", minimum=1)
            for key, value in _mapping(
                selection["case_counts_by_slice"], label="development slice counts"
            ).items()
        }
        role_counts.append(
            _build_role_count_manifest(
                evaluation_role=cast("str", selection["evaluation_role"]),
                counts=counts,
                selection_manifest_sha256=cast("str", selection["selection_manifest_sha256"]),
                label_manifest_sha256=cast("str", label["label_manifest_sha256"]),
                bindings=bindings,
            )
        )
    holdout_counts = {
        key: _integer(value, label=f"holdout.{key}", minimum=1)
        for key, value in _mapping(
            holdout_selection["case_counts_by_slice"], label="holdout slice counts"
        ).items()
    }
    role_counts.append(
        _build_role_count_manifest(
            evaluation_role="holdout",
            counts=holdout_counts,
            selection_manifest_sha256=cast("str", holdout_selection["selection_manifest_sha256"]),
            label_manifest_sha256=cast("str", holdout_label["label_manifest_sha256"]),
            bindings=bindings,
        )
    )
    receipt_payload: dict[str, object] = {
        "artifact_visibility": "evidence",
        "canonical_slice_registry_promoted": False,
        "corpus_authority_registry_sha256": bindings["corpus_authority_registry_sha256"],
        "custody_receipt_sha256": receipt["receipt_sha256"],
        "dataset_id": _DATASET_ID,
        "development_label_manifest_sha256": [label["label_manifest_sha256"] for label in labels],
        "development_selection_manifest_sha256": [
            selection["selection_manifest_sha256"] for selection in selections
        ],
        "gate_id": P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID,
        "global_clean_degraded_status": "blocked_pending_reconciliation02",
        "ground_truth_content_persisted": False,
        "hf_revision": _HF_REVISION,
        "holdout_label_manifest_sha256": holdout_label["label_manifest_sha256"],
        "holdout_membership_persisted": False,
        "holdout_selection_manifest_sha256": holdout_selection["selection_manifest_sha256"],
        "nonclaims": list(_NONCLAIMS),
        "provider_executed": False,
        "role_authority_manifest_sha256": role_manifest["manifest_sha256"],
        "role_count_manifest_sha256": [
            manifest["role_count_manifest_sha256"] for manifest in role_counts
        ],
        "schema_version": P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_RECEIPT_SCHEMA,
        "slice_authority_registry_sha256": bindings["slice_authority_registry_sha256"],
        "slice_counts_by_role": {
            manifest["evaluation_role"]: {
                row["slice_id"]: row["case_count"]
                for row in cast("list[dict[str, object]]", manifest["counts"])
                if row["slice_id"] in _AUTHORIZED_SLICES
            }
            for manifest in role_counts
        },
        "supported_dataset_slices": list(_AUTHORIZED_SLICES),
    }
    receipt_payload["receipt_sha256"] = _semantic_sha256(receipt_payload)
    _reject_public_secrets(receipt_payload)
    return {
        "authority_receipt": receipt_payload,
        "holdout_label_commitment": holdout_label,
        "holdout_selection_commitment": holdout_selection,
        "label_manifests": labels,
        "role_count_manifests": role_counts,
        "selection_manifests": selections,
    }


def build_puredocbench_slice_authority_bundle_test_seam_v1(
    *,
    role_manifest: Mapping[str, object],
    custody_receipt: Mapping[str, object],
    bindings: Mapping[str, object],
) -> dict[str, object]:
    """Build a bounded synthetic bundle without weakening production source pins."""
    return _build_bundle(
        role_manifest=role_manifest,
        custody_receipt=custody_receipt,
        bindings=bindings,
        require_accepted_receipt=False,
    )


def validate_puredocbench_slice_authority_bundle_test_seam_v1(
    value: Mapping[str, object],
    *,
    role_manifest: Mapping[str, object],
    custody_receipt: Mapping[str, object],
    bindings: Mapping[str, object],
) -> dict[str, object]:
    expected = build_puredocbench_slice_authority_bundle_test_seam_v1(
        role_manifest=role_manifest,
        custody_receipt=custody_receipt,
        bindings=bindings,
    )
    if dict(value) != expected:
        raise PureDocBenchSliceAuthorityValidationError(
            "PureDocBench slice-authority bundle does not match its source evidence"
        )
    return dict(value)


def _read_custody_receipt(path: Path) -> dict[str, object]:
    if path.is_symlink() or not path.is_file():
        raise PureDocBenchSliceAuthorityValidationError("custody receipt is not a regular file")
    if path.stat().st_size > _MAX_RECEIPT_BYTES:
        raise PureDocBenchSliceAuthorityValidationError("custody receipt is oversized")
    try:
        value = json.loads(path.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PureDocBenchSliceAuthorityValidationError("custody receipt is unreadable") from exc
    return _mapping(value, label="custody receipt")


def run_puredocbench_slice_authority_v1() -> dict[str, object]:
    role_manifest = verify_puredocbench_role_authority_manifest_v1(
        manifest_path=P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_PATH
    )
    custody_receipt = _read_custody_receipt(P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_PATH)
    return _build_bundle(
        role_manifest=role_manifest,
        custody_receipt=custody_receipt,
        bindings=_authority_bindings(),
        require_accepted_receipt=True,
    )


def validate_puredocbench_slice_authority_bundle_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    expected = run_puredocbench_slice_authority_v1()
    if dict(value) != expected:
        raise PureDocBenchSliceAuthorityValidationError(
            "PureDocBench slice-authority bundle differs from accepted source reconstruction"
        )
    return dict(value)


def _bundle_files(bundle: Mapping[str, object]) -> dict[str, object]:
    files: dict[str, object] = {}
    for payload in cast("list[dict[str, object]]", bundle["selection_manifests"]):
        files[f"{payload['evaluation_role']}_selection_manifest.json"] = payload
    for payload in cast("list[dict[str, object]]", bundle["label_manifests"]):
        files[f"{payload['evaluation_role']}_label_manifest.json"] = payload
    for payload in cast("list[dict[str, object]]", bundle["role_count_manifests"]):
        files[f"{payload['evaluation_role']}_role_count_manifest.json"] = payload
    files.update(
        {
            "authority_receipt.json": bundle["authority_receipt"],
            "holdout_label_commitment.json": bundle["holdout_label_commitment"],
            "holdout_selection_commitment.json": bundle["holdout_selection_commitment"],
        }
    )
    return files


def _validated_output_root(output_root: Path) -> Path:
    requested = Path(os.path.abspath(output_root))
    expected = Path(os.path.abspath(P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_OUTPUT_ROOT))
    if requested != expected:
        raise PureDocBenchSliceAuthorityValidationError(
            "authority output root must match the authorized external runtime path"
        )
    return requested


def _verify_persisted_bundle(
    output_root: Path, *, expected_bundle: Mapping[str, object]
) -> dict[str, object]:
    if output_root.is_symlink() or output_root.is_junction() or not output_root.is_dir():
        raise PureDocBenchSliceAuthorityValidationError(
            "persisted authority root must be a regular directory"
        )
    expected_files = _bundle_files(expected_bundle)
    if sorted(path.name for path in output_root.iterdir()) != sorted(expected_files):
        raise PureDocBenchSliceAuthorityValidationError(
            "persisted authority artifact inventory drifted"
        )
    for name, expected_payload in expected_files.items():
        path = output_root / name
        if path.is_symlink() or not path.is_file():
            raise PureDocBenchSliceAuthorityValidationError(
                f"persisted authority artifact is not regular: {name}"
            )
        size = path.stat().st_size
        if not 1 <= size <= _MAX_AUTHORITY_ARTIFACT_BYTES:
            raise PureDocBenchSliceAuthorityValidationError(
                f"persisted authority artifact size is invalid: {name}"
            )
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise PureDocBenchSliceAuthorityValidationError(
                f"persisted authority artifact is unreadable: {name}"
            ) from exc
        if data != _canonical_json_bytes(expected_payload):
            raise PureDocBenchSliceAuthorityValidationError(
                f"persisted authority artifact differs from source reconstruction: {name}"
            )
    return dict(expected_bundle)


def verify_puredocbench_slice_authority_bundle_v1(*, output_root: Path) -> dict[str, object]:
    root = _validated_output_root(output_root)
    return _verify_persisted_bundle(root, expected_bundle=run_puredocbench_slice_authority_v1())


def write_puredocbench_slice_authority_bundle_v1(*, output_root: Path) -> dict[str, object]:
    output_root = _validated_output_root(output_root)
    if output_root.exists() or output_root.is_symlink():
        raise PureDocBenchSliceAuthorityValidationError("authority output root must be new")
    bundle = run_puredocbench_slice_authority_v1()
    staging = output_root.with_name(f".{output_root.name}.staging-{os.getpid()}")
    if staging.exists() or staging.is_symlink():
        raise PureDocBenchSliceAuthorityValidationError("authority staging root exists")
    try:
        staging.mkdir(parents=True)
        for name, payload in _bundle_files(bundle).items():
            with (staging / name).open("xb") as stream:
                stream.write(_canonical_json_bytes(payload))
        staging.replace(output_root)
        return _verify_persisted_bundle(output_root, expected_bundle=bundle)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


__all__ = [
    "P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_PATH",
    "P6_Q01_PUREDOCBENCH_HOLDOUT_LABEL_SCHEMA",
    "P6_Q01_PUREDOCBENCH_HOLDOUT_SELECTION_SCHEMA",
    "P6_Q01_PUREDOCBENCH_LABEL_MANIFEST_SCHEMA",
    "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_MANIFEST_PATH",
    "P6_Q01_PUREDOCBENCH_SELECTION_MANIFEST_SCHEMA",
    "P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_GATE_ID",
    "P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_OUTPUT_ROOT",
    "P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_RECEIPT_SCHEMA",
    "PureDocBenchSliceAuthorityValidationError",
    "build_puredocbench_slice_authority_bundle_test_seam_v1",
    "run_puredocbench_slice_authority_v1",
    "validate_puredocbench_slice_authority_bundle_test_seam_v1",
    "validate_puredocbench_slice_authority_bundle_v1",
    "verify_puredocbench_slice_authority_bundle_v1",
    "write_puredocbench_slice_authority_bundle_v1",
]

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    load_ocr_corpus_authority_registry_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    P6_Q01_SLICE01_GATE_ID,
    P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
    load_ocr_slice_authority_binding_v1,
    validate_ocr_slice_role_count_manifest_shape_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority_reconciliation import (
    P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256,
    load_ocr_slice_authority_reconciliation_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_role_authority import (
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
    validate_scan_authority_replacement_role_authority_manifest_v1,
)

P6_Q01_SCAN_SLICE_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01-HF01"
)
P6_Q01_SCAN_SELECTION_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_ocr_scan_selection_manifest_v1"
P6_Q01_SCAN_LABEL_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_ocr_scan_label_manifest_v1"
P6_Q01_SCAN_HOLDOUT_SELECTION_COMMITMENT_SCHEMA: Final[str] = (
    "kernel_p_phase6_ocr_scan_holdout_selection_commitment_v1"
)
P6_Q01_SCAN_HOLDOUT_LABEL_COMMITMENT_SCHEMA: Final[str] = (
    "kernel_p_phase6_ocr_scan_holdout_label_commitment_v1"
)

_DATASET_ID: Final[str] = "ocr-d-gt-vd-sbb"
_RELEASE_VERSION: Final[str] = "1"
_SLICE_ID: Final[str] = "scan"
_CLASSIFIER_POLICY_ID: Final[str] = "scan-authority-replacement-source-provenance-v1"
_DEVELOPMENT_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate")
_ROLES: Final[tuple[str, ...]] = (*_DEVELOPMENT_ROLES, "holdout")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_NONCLAIMS: Final[tuple[str, ...]] = (
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "holdout_case_membership_not_persisted",
    "holdout_evaluated_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "thresholds_frozen_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class OcrScanSliceAuthorityValidationError(ValueError):
    """Raised when supplemental scan authority evidence fails closed."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _canonical_json_sha256(value: object) -> str:
    return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()


def _mapping(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise OcrScanSliceAuthorityValidationError(f"{label} must be a plain object")
    mapping = cast("dict[object, object]", value)
    if any(type(key) is not str for key in mapping):
        raise OcrScanSliceAuthorityValidationError(f"{label} keys must be strings")
    return cast("dict[str, object]", mapping)


def _array(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise OcrScanSliceAuthorityValidationError(f"{label} must be a plain array")
    return cast("list[object]", value)


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or len(value) > 2048:
        raise OcrScanSliceAuthorityValidationError(f"{label} must be a bounded string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise OcrScanSliceAuthorityValidationError(f"{label} must be lowercase SHA256")
    return text


def _exact_int(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise OcrScanSliceAuthorityValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _authority_bindings() -> dict[str, str]:
    corpus = load_ocr_corpus_authority_registry_v1()
    slices, slice_registry_sha256, slice_policy_sha256 = load_ocr_slice_authority_binding_v1()
    reconciliation = load_ocr_slice_authority_reconciliation_v1()
    supplemental = corpus.supplemental_dataset(_DATASET_ID)
    scan = slices.slice(_SLICE_ID)
    decision = _mapping(reconciliation["decision"], label="reconciliation.decision")
    if (
        supplemental.dataset_id != _DATASET_ID
        or supplemental.evidence_contract_id != "ocrd_scan_authority_v1"
        or _SLICE_ID not in supplemental.authorized_slices
        or scan.coverage_status != "authorized_bounded_candidate"
        or scan.authorized_dataset_ids != (_DATASET_ID,)
        or decision.get("authorized_slices") != ["clean", "degraded", _SLICE_ID, "receipt"]
        or decision.get("mandatory_slice_coverage_complete") is not False
    ):
        raise OcrScanSliceAuthorityValidationError("supplemental scan authority is not active")
    return {
        "corpus_authority_registry_sha256": slices.corpus_authority_registry_sha256,
        "reconciliation_file_sha256": P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256,
        "slice_authority_registry_sha256": slice_registry_sha256,
        "slice_policy_sha256": slice_policy_sha256,
    }


def _validated_role_manifest(value: Mapping[str, object]) -> dict[str, object]:
    try:
        manifest = validate_scan_authority_replacement_role_authority_manifest_v1(value)
    except ValueError as exc:
        raise OcrScanSliceAuthorityValidationError(
            "scan role-authority manifest is invalid"
        ) from exc
    if (
        manifest.get("dataset_id") != _DATASET_ID
        or manifest.get("release_version") != _RELEASE_VERSION
        or manifest.get("policy_sha256") != P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256
        or manifest.get("source_verified") is not True
        or manifest.get("provider_executed") is not False
        or manifest.get("ground_truth_content_persisted") is not False
        or manifest.get("public_artifact_allowed") is not False
    ):
        raise OcrScanSliceAuthorityValidationError("scan role-authority boundary drifted")
    return manifest


def _role_cases(
    manifest: Mapping[str, object],
    *,
    evaluation_role: str,
) -> list[dict[str, object]]:
    if evaluation_role not in _DEVELOPMENT_ROLES:
        raise OcrScanSliceAuthorityValidationError(
            "scan case membership is available only for development roles"
        )
    development = _mapping(manifest["development_membership"], label="development_membership")
    cases = [
        _mapping(item, label=f"development_membership.cases[{index}]")
        for index, item in enumerate(_array(development["cases"], label="development cases"))
    ]
    selected = [case for case in cases if case.get("evaluation_role") == evaluation_role]
    assignment = _mapping(manifest["assignment"], label="assignment")
    role_counts = _mapping(assignment["role_case_counts"], label="role_case_counts")
    expected_count = _exact_int(
        role_counts.get(evaluation_role),
        label=f"role_case_counts.{evaluation_role}",
        minimum=1,
    )
    if len(selected) != expected_count:
        raise OcrScanSliceAuthorityValidationError(
            f"{evaluation_role} scan membership count drifted"
        )
    return selected


def _selection_case(case: Mapping[str, object], *, evaluation_role: str) -> dict[str, object]:
    if case.get("evaluation_role") != evaluation_role or case.get("slice_ids") != [_SLICE_ID]:
        raise OcrScanSliceAuthorityValidationError("scan case role or slice assignment drifted")
    return {
        "assignment_rank_sha256": _sha256(
            case.get("assignment_rank_sha256"), label="case.assignment_rank_sha256"
        ),
        "case_id": _string(case.get("case_id"), label="case.case_id"),
        "case_rank_sha256": _sha256(case.get("case_rank_sha256"), label="case.case_rank_sha256"),
        "evaluation_role": evaluation_role,
        "ground_truth_sha256": _sha256(
            case.get("ground_truth_sha256"), label="case.ground_truth_sha256"
        ),
        "input_sha256": _sha256(case.get("input_sha256"), label="case.input_sha256"),
        "page_xml_sha256": _sha256(case.get("page_xml_sha256"), label="case.page_xml_sha256"),
        "slice_ids": [_SLICE_ID],
        "source_case_ref": _string(case.get("source_case_ref"), label="case.source_case_ref"),
        "work_group_ref": _string(case.get("work_group_ref"), label="case.work_group_ref"),
    }


def build_ocr_scan_selection_manifest_v1(
    role_authority_manifest: Mapping[str, object],
    *,
    evaluation_role: str,
) -> dict[str, object]:
    manifest = _validated_role_manifest(role_authority_manifest)
    bindings = _authority_bindings()
    cases = [
        _selection_case(case, evaluation_role=evaluation_role)
        for case in _role_cases(manifest, evaluation_role=evaluation_role)
    ]
    adapter = _mapping(manifest["adapter_binding"], label="adapter_binding")
    development = _mapping(manifest["development_membership"], label="development_membership")
    payload: dict[str, object] = {
        **bindings,
        "adapter_manifest_sha256": _sha256(
            adapter.get("adapter_manifest_sha256"), label="adapter_manifest_sha256"
        ),
        "artifact_visibility": "internal",
        "case_count": len(cases),
        "case_set_sha256": _canonical_json_sha256(cases),
        "cases": cases,
        "dataset_id": _DATASET_ID,
        "development_case_set_sha256": _sha256(
            development.get("case_set_sha256"), label="development_case_set_sha256"
        ),
        "evaluation_role": evaluation_role,
        "gate_id": P6_Q01_SCAN_SLICE_AUTHORITY_GATE_ID,
        "ground_truth_content_accessed": False,
        "nonclaims": list(_NONCLAIMS),
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": _RELEASE_VERSION,
        "role_authority_manifest_sha256": _sha256(
            manifest.get("manifest_sha256"), label="role_authority_manifest_sha256"
        ),
        "role_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
        "schema_version": P6_Q01_SCAN_SELECTION_MANIFEST_SCHEMA,
        "selection_status": "role_authority_membership_projected",
        "slice_id": _SLICE_ID,
    }
    payload["selection_manifest_sha256"] = _canonical_json_sha256(payload)
    return payload


def validate_ocr_scan_selection_manifest_v1(
    value: Mapping[str, object],
    *,
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    role = _string(payload.get("evaluation_role"), label="selection.evaluation_role")
    expected = build_ocr_scan_selection_manifest_v1(
        role_authority_manifest,
        evaluation_role=role,
    )
    if payload != expected:
        raise OcrScanSliceAuthorityValidationError(
            "scan selection manifest does not match role authority"
        )
    return payload


def _label_case(case: Mapping[str, object], *, role_manifest_sha256: str) -> dict[str, object]:
    private_evidence = {
        "case_id": case["case_id"],
        "classifier_policy_id": _CLASSIFIER_POLICY_ID,
        "dataset_id": _DATASET_ID,
        "evaluation_role": case["evaluation_role"],
        "ground_truth_sha256": case["ground_truth_sha256"],
        "input_sha256": case["input_sha256"],
        "page_xml_sha256": case["page_xml_sha256"],
        "role_authority_manifest_sha256": role_manifest_sha256,
        "slice_id": _SLICE_ID,
        "source_case_ref": case["source_case_ref"],
        "work_group_ref": case["work_group_ref"],
    }
    return {
        "case_id": case["case_id"],
        "ground_truth_sha256": case["ground_truth_sha256"],
        "input_sha256": case["input_sha256"],
        "slice_labels": [
            {
                "classifier_policy_id": _CLASSIFIER_POLICY_ID,
                "evidence_kind": "source_acquisition_metadata",
                "evidence_ref_sha256": _canonical_json_sha256(private_evidence),
                "slice_id": _SLICE_ID,
            }
        ],
    }


def build_ocr_scan_label_manifest_v1(
    selection_manifest: Mapping[str, object],
    *,
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    selection = validate_ocr_scan_selection_manifest_v1(
        selection_manifest,
        role_authority_manifest=role_authority_manifest,
    )
    role_manifest_sha256 = _sha256(
        selection["role_authority_manifest_sha256"],
        label="role_authority_manifest_sha256",
    )
    cases = [
        _label_case(
            _mapping(item, label=f"selection.cases[{index}]"),
            role_manifest_sha256=role_manifest_sha256,
        )
        for index, item in enumerate(_array(selection["cases"], label="selection.cases"))
    ]
    payload: dict[str, object] = {
        "artifact_visibility": "evidence",
        "case_count": len(cases),
        "case_set_sha256": _canonical_json_sha256(cases),
        "cases": cases,
        "corpus_authority_registry_sha256": selection["corpus_authority_registry_sha256"],
        "dataset_id": _DATASET_ID,
        "evaluation_role": selection["evaluation_role"],
        "gate_id": P6_Q01_SCAN_SLICE_AUTHORITY_GATE_ID,
        "ground_truth_content_persisted": False,
        "nonclaims": list(_NONCLAIMS),
        "provider_executed": False,
        "public_safe": True,
        "role_authority_manifest_sha256": role_manifest_sha256,
        "schema_version": P6_Q01_SCAN_LABEL_MANIFEST_SCHEMA,
        "selection_manifest_sha256": selection["selection_manifest_sha256"],
        "slice_authority_registry_sha256": selection["slice_authority_registry_sha256"],
        "slice_id": _SLICE_ID,
    }
    payload["label_manifest_sha256"] = _canonical_json_sha256(payload)
    return payload


def validate_ocr_scan_label_manifest_v1(
    value: Mapping[str, object],
    *,
    selection_manifest: Mapping[str, object],
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    expected = build_ocr_scan_label_manifest_v1(
        selection_manifest,
        role_authority_manifest=role_authority_manifest,
    )
    if payload != expected:
        raise OcrScanSliceAuthorityValidationError(
            "scan label manifest does not match validated selection evidence"
        )
    return payload


def build_ocr_scan_holdout_selection_commitment_v1(
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    manifest = _validated_role_manifest(role_authority_manifest)
    holdout = _mapping(manifest["holdout_commitment"], label="holdout_commitment")
    bindings = _authority_bindings()
    payload: dict[str, object] = {
        **bindings,
        "artifact_visibility": "internal",
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_count": _exact_int(holdout.get("case_count"), label="holdout.case_count", minimum=1),
        "case_set_sha256": _sha256(holdout.get("case_set_sha256"), label="holdout.case_set_sha256"),
        "dataset_id": _DATASET_ID,
        "evaluation_role": "holdout",
        "group_count": _exact_int(
            holdout.get("group_count"), label="holdout.group_count", minimum=1
        ),
        "group_set_sha256": _sha256(
            holdout.get("group_set_sha256"), label="holdout.group_set_sha256"
        ),
        "membership_persisted": False,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": _RELEASE_VERSION,
        "role_authority_manifest_sha256": _sha256(
            manifest.get("manifest_sha256"), label="role_authority_manifest_sha256"
        ),
        "role_policy_sha256": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
        "schema_version": P6_Q01_SCAN_HOLDOUT_SELECTION_COMMITMENT_SCHEMA,
        "selection_status": "sealed_commitment_no_case_membership",
        "slice_id": _SLICE_ID,
    }
    payload["selection_manifest_sha256"] = _canonical_json_sha256(payload)
    return payload


def validate_ocr_scan_holdout_selection_commitment_v1(
    value: Mapping[str, object],
    *,
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    expected = build_ocr_scan_holdout_selection_commitment_v1(role_authority_manifest)
    if payload != expected:
        raise OcrScanSliceAuthorityValidationError(
            "scan holdout selection commitment does not match role authority"
        )
    return payload


def build_ocr_scan_holdout_label_commitment_v1(
    selection_commitment: Mapping[str, object],
    *,
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    selection = validate_ocr_scan_holdout_selection_commitment_v1(
        selection_commitment,
        role_authority_manifest=role_authority_manifest,
    )
    payload: dict[str, object] = {
        "artifact_visibility": "evidence",
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_count": selection["case_count"],
        "case_set_sha256": selection["case_set_sha256"],
        "classifier_policy_id": _CLASSIFIER_POLICY_ID,
        "corpus_authority_registry_sha256": selection["corpus_authority_registry_sha256"],
        "dataset_id": _DATASET_ID,
        "evaluation_role": "holdout",
        "evidence_kind": "source_acquisition_metadata",
        "ground_truth_content_persisted": False,
        "label_status": "precomputed_scan_label_sealed_without_membership",
        "provider_executed": False,
        "public_safe": True,
        "role_authority_manifest_sha256": selection["role_authority_manifest_sha256"],
        "schema_version": P6_Q01_SCAN_HOLDOUT_LABEL_COMMITMENT_SCHEMA,
        "selection_manifest_sha256": selection["selection_manifest_sha256"],
        "slice_authority_registry_sha256": selection["slice_authority_registry_sha256"],
        "slice_id": _SLICE_ID,
        "slice_policy_sha256": selection["slice_policy_sha256"],
    }
    payload["label_manifest_sha256"] = _canonical_json_sha256(payload)
    return payload


def validate_ocr_scan_holdout_label_commitment_v1(
    value: Mapping[str, object],
    *,
    selection_commitment: Mapping[str, object],
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    expected = build_ocr_scan_holdout_label_commitment_v1(
        selection_commitment,
        role_authority_manifest=role_authority_manifest,
    )
    if payload != expected:
        raise OcrScanSliceAuthorityValidationError(
            "scan holdout label commitment does not match sealed selection and policy"
        )
    return payload


def _validated_development_evidence(
    label_manifests: Sequence[Mapping[str, object]],
    *,
    selection_manifests: Sequence[Mapping[str, object]],
    role_authority_manifest: Mapping[str, object],
) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, object]]]:
    if len(label_manifests) != len(_DEVELOPMENT_ROLES) or len(selection_manifests) != len(
        _DEVELOPMENT_ROLES
    ):
        raise OcrScanSliceAuthorityValidationError(
            "scan role counts require calibration and candidate evidence"
        )
    labels_by_role: dict[str, dict[str, object]] = {}
    selections_by_role: dict[str, dict[str, object]] = {}
    for selection_value, label_value in zip(selection_manifests, label_manifests, strict=True):
        selection = validate_ocr_scan_selection_manifest_v1(
            selection_value,
            role_authority_manifest=role_authority_manifest,
        )
        label = validate_ocr_scan_label_manifest_v1(
            label_value,
            selection_manifest=selection,
            role_authority_manifest=role_authority_manifest,
        )
        role = _string(selection["evaluation_role"], label="selection.evaluation_role")
        if role in selections_by_role:
            raise OcrScanSliceAuthorityValidationError("duplicate scan development role evidence")
        selections_by_role[role] = selection
        labels_by_role[role] = label
    if tuple(sorted(selections_by_role, key=_DEVELOPMENT_ROLES.index)) != _DEVELOPMENT_ROLES:
        raise OcrScanSliceAuthorityValidationError(
            "scan role evidence must cover calibration and candidate"
        )
    return selections_by_role, labels_by_role


def _build_canonical_role_count_manifest(
    *,
    case_count: int,
    evaluation_role: str,
    label_manifest_sha256: str,
    selection_manifest_sha256: str,
) -> dict[str, object]:
    registry, slice_registry_sha256, slice_policy_sha256 = load_ocr_slice_authority_binding_v1()
    corpus_registry_sha256 = registry.corpus_authority_registry_sha256
    rows = [
        {
            "case_count": case_count if slice_id == _SLICE_ID else 0,
            "corpus_authority_registry_sha256": corpus_registry_sha256,
            "dataset_id": _DATASET_ID,
            "evaluation_role": evaluation_role,
            "label_manifest_sha256": label_manifest_sha256,
            "selection_manifest_sha256": selection_manifest_sha256,
            "slice_authority_registry_sha256": slice_registry_sha256,
            "slice_id": slice_id,
            "slice_policy_sha256": slice_policy_sha256,
        }
        for slice_id in registry.coverage_contract.required_slices
    ]
    payload: dict[str, object] = {
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "corpus_authority_registry_sha256": corpus_registry_sha256,
        "count_set_sha256": _canonical_json_sha256(rows),
        "counts": rows,
        "dataset_id": _DATASET_ID,
        "evaluation_role": evaluation_role,
        "label_manifest_sha256": label_manifest_sha256,
        "schema_version": P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
        "selection_manifest_sha256": selection_manifest_sha256,
        "slice_authority_registry_sha256": slice_registry_sha256,
        "slice_policy_sha256": slice_policy_sha256,
    }
    payload["role_count_manifest_sha256"] = _canonical_json_sha256(payload)
    return validate_ocr_slice_role_count_manifest_shape_v1(payload)


def build_ocr_scan_role_count_manifests_v1(
    label_manifests: Sequence[Mapping[str, object]],
    *,
    selection_manifests: Sequence[Mapping[str, object]],
    role_authority_manifest: Mapping[str, object],
) -> list[dict[str, object]]:
    manifest = _validated_role_manifest(role_authority_manifest)
    selections_by_role, labels_by_role = _validated_development_evidence(
        label_manifests,
        selection_manifests=selection_manifests,
        role_authority_manifest=manifest,
    )
    holdout_selection = build_ocr_scan_holdout_selection_commitment_v1(manifest)
    holdout_label = build_ocr_scan_holdout_label_commitment_v1(
        holdout_selection,
        role_authority_manifest=manifest,
    )
    role_evidence = {
        role: (
            _exact_int(
                selections_by_role[role]["case_count"],
                label=f"{role}.case_count",
                minimum=1,
            ),
            _sha256(
                selections_by_role[role]["selection_manifest_sha256"],
                label=f"{role}.selection_manifest_sha256",
            ),
            _sha256(
                labels_by_role[role]["label_manifest_sha256"],
                label=f"{role}.label_manifest_sha256",
            ),
        )
        for role in _DEVELOPMENT_ROLES
    }
    role_evidence["holdout"] = (
        _exact_int(holdout_selection["case_count"], label="holdout.case_count", minimum=1),
        _sha256(
            holdout_selection["selection_manifest_sha256"],
            label="holdout.selection_manifest_sha256",
        ),
        _sha256(
            holdout_label["label_manifest_sha256"],
            label="holdout.label_manifest_sha256",
        ),
    )
    return [
        _build_canonical_role_count_manifest(
            case_count=role_evidence[role][0],
            evaluation_role=role,
            selection_manifest_sha256=role_evidence[role][1],
            label_manifest_sha256=role_evidence[role][2],
        )
        for role in _ROLES
    ]


def validate_ocr_scan_role_count_manifests_v1(
    values: Sequence[Mapping[str, object]],
    *,
    label_manifests: Sequence[Mapping[str, object]],
    selection_manifests: Sequence[Mapping[str, object]],
    role_authority_manifest: Mapping[str, object],
) -> list[dict[str, object]]:
    payloads = [validate_ocr_slice_role_count_manifest_shape_v1(value) for value in values]
    expected = build_ocr_scan_role_count_manifests_v1(
        label_manifests,
        selection_manifests=selection_manifests,
        role_authority_manifest=role_authority_manifest,
    )
    if payloads != expected:
        raise OcrScanSliceAuthorityValidationError(
            "scan role-count manifests do not match authority evidence"
        )
    return payloads


def build_ocr_scan_slice_authority_bundle_v1(
    role_authority_manifest: Mapping[str, object],
) -> dict[str, object]:
    selections = [
        build_ocr_scan_selection_manifest_v1(
            role_authority_manifest,
            evaluation_role=role,
        )
        for role in _DEVELOPMENT_ROLES
    ]
    labels = [
        build_ocr_scan_label_manifest_v1(
            selection,
            role_authority_manifest=role_authority_manifest,
        )
        for selection in selections
    ]
    holdout_selection = build_ocr_scan_holdout_selection_commitment_v1(role_authority_manifest)
    holdout_label = build_ocr_scan_holdout_label_commitment_v1(
        holdout_selection,
        role_authority_manifest=role_authority_manifest,
    )
    counts = build_ocr_scan_role_count_manifests_v1(
        labels,
        selection_manifests=selections,
        role_authority_manifest=role_authority_manifest,
    )
    return {
        "holdout_label_commitment": holdout_label,
        "holdout_selection_commitment": holdout_selection,
        "label_manifests": labels,
        "role_count_manifests": counts,
        "selection_manifests": selections,
    }


__all__ = [
    "P6_Q01_SCAN_LABEL_MANIFEST_SCHEMA",
    "P6_Q01_SCAN_HOLDOUT_LABEL_COMMITMENT_SCHEMA",
    "P6_Q01_SCAN_HOLDOUT_SELECTION_COMMITMENT_SCHEMA",
    "P6_Q01_SCAN_SELECTION_MANIFEST_SCHEMA",
    "P6_Q01_SCAN_SLICE_AUTHORITY_GATE_ID",
    "OcrScanSliceAuthorityValidationError",
    "build_ocr_scan_holdout_label_commitment_v1",
    "build_ocr_scan_holdout_selection_commitment_v1",
    "build_ocr_scan_label_manifest_v1",
    "build_ocr_scan_role_count_manifests_v1",
    "build_ocr_scan_selection_manifest_v1",
    "build_ocr_scan_slice_authority_bundle_v1",
    "validate_ocr_scan_holdout_label_commitment_v1",
    "validate_ocr_scan_holdout_selection_commitment_v1",
    "validate_ocr_scan_label_manifest_v1",
    "validate_ocr_scan_role_count_manifests_v1",
    "validate_ocr_scan_selection_manifest_v1",
]

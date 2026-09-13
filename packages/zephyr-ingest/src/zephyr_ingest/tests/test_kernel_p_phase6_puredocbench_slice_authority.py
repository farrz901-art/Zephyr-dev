from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
    validate_ocr_slice_role_count_manifest_shape_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_holdout_custody import (
    P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_role_authority import (
    P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority import (
    PureDocBenchSliceAuthorityValidationError,
    build_puredocbench_slice_authority_bundle_test_seam_v1,
    run_puredocbench_slice_authority_v1,
    validate_puredocbench_slice_authority_bundle_test_seam_v1,
    verify_puredocbench_slice_authority_bundle_v1,
    write_puredocbench_slice_authority_bundle_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _canonical(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha(value: str | object) -> str:
    data = value.encode() if isinstance(value, str) else _canonical(value)
    return hashlib.sha256(data).hexdigest()


def _role_case(*, ordinal: int, role: str, slice_id: str) -> dict[str, object]:
    track = "clean" if slice_id == "clean" else "real_degraded"
    return {
        "case_id": _sha(f"case-{role}-{slice_id}-{ordinal}"),
        "classifier_evidence_kind": (
            "publisher_clean_track_and_pinned_release_manifest"
            if slice_id == "clean"
            else "publisher_real_capture_chain_metadata"
        ),
        "classifier_evidence_sha256": _sha(f"evidence-{role}-{slice_id}-{ordinal}"),
        "evaluation_role": role,
        "ground_truth_sha256": _sha(f"truth-{role}-{ordinal}"),
        "input_sha256": _sha(f"input-{role}-{slice_id}-{ordinal}"),
        "input_track": track,
        "role_group_ref": _sha(f"group-{role}-{ordinal}"),
        "slice_candidates": [slice_id],
        "source_case_ref": _sha(f"source-case-{role}-{ordinal}"),
        "source_group_ref": _sha(f"source-group-{role}-{ordinal}"),
    }


def _synthetic_inputs() -> tuple[dict[str, object], dict[str, object], dict[str, object]]:
    development = [
        _role_case(ordinal=0, role="calibration", slice_id="clean"),
        _role_case(ordinal=0, role="calibration", slice_id="degraded"),
        _role_case(ordinal=1, role="candidate", slice_id="clean"),
        _role_case(ordinal=1, role="candidate", slice_id="degraded"),
    ]
    role_manifest: dict[str, object] = {
        "adapter_binding": {"adapter_manifest_sha256": _sha("adapter-manifest")},
        "assignment": {
            "role_case_counts": {
                "calibration": {"clean": 1, "degraded": 1, "total": 2},
                "candidate": {"clean": 1, "degraded": 1, "total": 2},
                "holdout": {"clean": 1, "degraded": 1, "total": 2},
            }
        },
        "dataset_id": "puredocbench-v1.0",
        "development_membership": {
            "case_count": 4,
            "case_set_sha256": _sha(development),
            "cases": development,
        },
        "hf_revision": "dbc6d20b49c7feba5aa43ba7a191dd56374943b6",
        "holdout_commitment": {
            "case_count": 2,
            "case_counts": {"clean": 1, "degraded": 1},
            "case_set_sha256": _sha("holdout-case-set"),
            "label_commitment_sha256": _sha("holdout-labels"),
            "selection_commitment_sha256": _sha("holdout-selection"),
        },
        "manifest_sha256": _sha("role-manifest"),
        "policy_sha256": P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
        "provider_executed": False,
    }
    receipt: dict[str, object] = {
        "custody_manifest_sha256": _sha("custody-manifest"),
        "dataset_id": "puredocbench-v1.0",
        "holdout_case_count": 2,
        "holdout_label_commitment_sha256": _sha("holdout-labels"),
        "holdout_membership_public": False,
        "holdout_provider_access_authorized": False,
        "holdout_selection_commitment_sha256": _sha("holdout-selection"),
        "provider_executed": False,
        "release_grant_issued": False,
        "schema_version": P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_RECEIPT_SCHEMA,
    }
    receipt["receipt_sha256"] = _sha(receipt)
    bindings: dict[str, object] = {
        "corpus_authority_registry_sha256": _sha("corpus-registry"),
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
        "slice_authority_registry_sha256": _sha("slice-registry"),
        "slice_policy_sha256": _sha("slice-policy"),
    }
    return role_manifest, receipt, bindings


def _bundle() -> tuple[dict[str, object], dict[str, object], dict[str, object], dict[str, object]]:
    role, receipt, bindings = _synthetic_inputs()
    bundle = build_puredocbench_slice_authority_bundle_test_seam_v1(
        role_manifest=role,
        custody_receipt=receipt,
        bindings=bindings,
    )
    return bundle, role, receipt, bindings


def test_puredocbench_bundle_projects_clean_and_real_degraded_authority() -> None:
    bundle, role, receipt, bindings = _bundle()
    selections = cast("list[dict[str, object]]", bundle["selection_manifests"])
    labels = cast("list[dict[str, object]]", bundle["label_manifests"])
    counts = cast("list[dict[str, object]]", bundle["role_count_manifests"])
    holdout_selection = cast("dict[str, object]", bundle["holdout_selection_commitment"])
    holdout_label = cast("dict[str, object]", bundle["holdout_label_commitment"])
    authority_receipt = cast("dict[str, object]", bundle["authority_receipt"])
    holdout_source = cast("dict[str, object]", role["holdout_commitment"])

    assert [item["evaluation_role"] for item in selections] == ["calibration", "candidate"]
    assert all(item["case_counts_by_slice"] == {"clean": 1, "degraded": 1} for item in selections)
    assert all(item["case_count"] == 2 for item in labels)
    assert all(item["ground_truth_content_persisted"] is False for item in labels)
    assert [item["evaluation_role"] for item in counts] == [
        "calibration",
        "candidate",
        "holdout",
    ]
    assert holdout_selection["membership_persisted"] is False
    assert holdout_label["membership_persisted"] is False
    assert holdout_label["classifier_policy_sha256"] == (
        P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
    )
    assert (
        holdout_label["source_selection_commitment_sha256"]
        == (holdout_source["selection_commitment_sha256"])
    )
    assert (
        holdout_label["source_label_commitment_sha256"]
        == (holdout_source["label_commitment_sha256"])
    )
    assert authority_receipt["canonical_slice_registry_promoted"] is False
    assert authority_receipt["provider_executed"] is False
    assert authority_receipt["holdout_membership_persisted"] is False
    assert authority_receipt["supported_dataset_slices"] == ["clean", "degraded"]
    assert (
        validate_puredocbench_slice_authority_bundle_test_seam_v1(
            bundle,
            role_manifest=role,
            custody_receipt=receipt,
            bindings=bindings,
        )
        == bundle
    )


def test_role_counts_are_canonical_and_zero_unrelated_slices() -> None:
    bundle, _, _, _ = _bundle()
    manifests = cast("list[dict[str, object]]", bundle["role_count_manifests"])
    policy = load_ocr_slice_authority_registry_v1().label_policy

    for manifest in manifests:
        assert frozenset(manifest) == frozenset(policy.role_count_manifest_required_fields)
        assert validate_ocr_slice_role_count_manifest_shape_v1(manifest) == manifest
        rows = cast("list[dict[str, object]]", manifest["counts"])
        assert all(frozenset(row) == frozenset(policy.role_count_required_fields) for row in rows)
        assert {row["slice_id"]: row["case_count"] for row in rows} == {
            "clean": 1,
            "degraded": 1,
            "scan": 0,
            "receipt": 0,
            "chinese": 0,
            "english": 0,
            "numeric_dense": 0,
            "mixed_language": 0,
        }


def test_development_evidence_is_deterministic_and_has_no_raw_content_or_paths() -> None:
    first, role, receipt, bindings = _bundle()
    second = build_puredocbench_slice_authority_bundle_test_seam_v1(
        role_manifest=copy.deepcopy(role),
        custody_receipt=copy.deepcopy(receipt),
        bindings=copy.deepcopy(bindings),
    )

    assert first == second
    public_evidence = json.dumps(
        {
            "authority_receipt": first["authority_receipt"],
            "label_manifests": first["label_manifests"],
            "holdout_label_commitment": first["holdout_label_commitment"],
        },
        sort_keys=True,
    )
    for forbidden in (
        "ground_truth_text",
        "provider_output",
        "absolute_path",
        "input_path",
        "password",
        "authorization",
    ):
        assert forbidden not in public_evidence


def test_tampered_source_evidence_or_bundle_fails_closed() -> None:
    bundle, role, receipt, bindings = _bundle()
    tampered_receipt = copy.deepcopy(receipt)
    tampered_receipt["provider_executed"] = True
    with pytest.raises(PureDocBenchSliceAuthorityValidationError, match="self-sealed"):
        build_puredocbench_slice_authority_bundle_test_seam_v1(
            role_manifest=role,
            custody_receipt=tampered_receipt,
            bindings=bindings,
        )

    tampered_bundle = copy.deepcopy(bundle)
    cast("dict[str, object]", tampered_bundle["authority_receipt"])[
        "canonical_slice_registry_promoted"
    ] = True
    with pytest.raises(
        PureDocBenchSliceAuthorityValidationError,
        match="does not match its source evidence",
    ):
        validate_puredocbench_slice_authority_bundle_test_seam_v1(
            tampered_bundle,
            role_manifest=role,
            custody_receipt=receipt,
            bindings=bindings,
        )


def test_invalid_role_slice_or_missing_positive_role_fails_closed() -> None:
    _, role, receipt, bindings = _bundle()
    cases = cast(
        "list[dict[str, object]]",
        cast("dict[str, object]", role["development_membership"])["cases"],
    )
    cases[0]["slice_candidates"] = ["scan"]
    with pytest.raises(PureDocBenchSliceAuthorityValidationError, match="slice assignment"):
        build_puredocbench_slice_authority_bundle_test_seam_v1(
            role_manifest=role,
            custody_receipt=receipt,
            bindings=bindings,
        )


def test_writer_emits_only_accounted_authority_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bundle, _, _, _ = _bundle()
    output_root = (tmp_path / "slice-authority").resolve()
    monkeypatch.setattr(
        "zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority.run_puredocbench_slice_authority_v1",
        lambda: bundle,
    )
    monkeypatch.setattr(
        "zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority.P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_OUTPUT_ROOT",
        output_root,
    )

    written = write_puredocbench_slice_authority_bundle_v1(output_root=output_root)

    assert written == bundle
    assert sorted(path.name for path in output_root.iterdir()) == [
        "authority_receipt.json",
        "calibration_label_manifest.json",
        "calibration_role_count_manifest.json",
        "calibration_selection_manifest.json",
        "candidate_label_manifest.json",
        "candidate_role_count_manifest.json",
        "candidate_selection_manifest.json",
        "holdout_label_commitment.json",
        "holdout_role_count_manifest.json",
        "holdout_selection_commitment.json",
    ]
    receipt_payload = json.loads((output_root / "authority_receipt.json").read_bytes())
    assert receipt_payload["holdout_membership_persisted"] is False
    assert verify_puredocbench_slice_authority_bundle_v1(output_root=output_root) == bundle
    with pytest.raises(PureDocBenchSliceAuthorityValidationError, match="must be new"):
        write_puredocbench_slice_authority_bundle_v1(output_root=output_root)

    (output_root / "unexpected.json").write_text("{}", encoding="utf-8")
    with pytest.raises(PureDocBenchSliceAuthorityValidationError, match="inventory drifted"):
        verify_puredocbench_slice_authority_bundle_v1(output_root=output_root)


def test_writer_rejects_an_unapproved_output_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bundle, _, _, _ = _bundle()
    approved = (tmp_path / "approved").resolve()
    monkeypatch.setattr(
        "zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority.run_puredocbench_slice_authority_v1",
        lambda: bundle,
    )
    monkeypatch.setattr(
        "zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority.P6_Q01_PUREDOCBENCH_SLICE_AUTHORITY_OUTPUT_ROOT",
        approved,
    )

    with pytest.raises(PureDocBenchSliceAuthorityValidationError, match="authorized external"):
        write_puredocbench_slice_authority_bundle_v1(
            output_root=(tmp_path / "unapproved").resolve()
        )


@pytest.mark.auth_local_real
def test_real_puredocbench_authority_reconstructs_from_accepted_external_evidence() -> None:
    bundle = run_puredocbench_slice_authority_v1()
    receipt = cast("dict[str, object]", bundle["authority_receipt"])

    assert receipt["slice_counts_by_role"] == {
        "calibration": {"clean": 225, "degraded": 193},
        "candidate": {"clean": 1026, "degraded": 889},
        "holdout": {"clean": 224, "degraded": 193},
    }
    assert receipt["canonical_slice_registry_promoted"] is False
    assert receipt["provider_executed"] is False
    registry = load_ocr_slice_authority_registry_v1()
    assert registry.slice("clean").coverage_status == "blocked_pending_authority_data"
    assert registry.slice("degraded").coverage_status == "blocked_pending_authority_data"

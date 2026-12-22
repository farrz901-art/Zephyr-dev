from __future__ import annotations

import copy
import hashlib
import inspect
import json
import os
from pathlib import Path
from typing import Callable, cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_puredocbench_role_authority as authority
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    P6_Q01_PUREDOCBENCH_CORPUS_ROOT,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_PUREDOCBENCH_ADAPTER_ID,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_role_authority import (
    P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
    P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH,
    P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256,
    PureDocBenchRoleAuthorityCommittedCleanupError,
    PureDocBenchRoleAuthorityPolicyV1,
    PureDocBenchRoleAuthorityPublicationIndeterminateError,
    PureDocBenchRoleAuthorityValidationError,
    load_puredocbench_role_authority_policy_v1,
    run_puredocbench_role_authority_v1,
    select_balanced_puredocbench_role_groups_test_seam_v1,
    validate_puredocbench_role_authority_manifest_test_seam_v1,
    write_puredocbench_role_authority_manifest_v1,
)

_ROLES = ("calibration", "candidate", "holdout")
_NONCLAIMS = (
    "clean_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "holdout_provider_evaluation_not_claimed",
    "independent_holdout_custody_not_claimed",
    "sealed_holdout_authority_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha(value: str | object) -> str:
    data = value.encode() if isinstance(value, str) else _canonical_json_bytes(value)
    return hashlib.sha256(data).hexdigest()


def _development_case(*, ordinal: int, role: str, group: str, track: str) -> dict[str, object]:
    slice_id = "clean" if track == "clean" else "degraded"
    return {
        "case_id": _sha(f"case-{ordinal}"),
        "classifier_evidence_kind": f"publisher_{slice_id}_evidence",
        "classifier_evidence_sha256": _sha(f"evidence-{ordinal}"),
        "evaluation_role": role,
        "ground_truth_sha256": _sha(f"truth-{ordinal}"),
        "input_sha256": _sha(f"input-{ordinal}"),
        "input_track": track,
        "role_group_ref": group,
        "slice_candidates": [slice_id],
        "source_case_ref": _sha(f"source-case-{ordinal // 2}"),
        "source_group_ref": _sha(f"source-group-{ordinal // 2}"),
    }


def _synthetic_policy_and_manifest() -> tuple[PureDocBenchRoleAuthorityPolicyV1, dict[str, object]]:
    calibration_group = _sha("calibration-group")
    candidate_groups = (_sha("candidate-group-1"), _sha("candidate-group-2"))
    cases = [
        _development_case(ordinal=0, role="calibration", group=calibration_group, track="clean"),
        _development_case(
            ordinal=1,
            role="calibration",
            group=calibration_group,
            track="real_degraded",
        ),
        _development_case(ordinal=2, role="candidate", group=candidate_groups[0], track="clean"),
        _development_case(
            ordinal=3,
            role="candidate",
            group=candidate_groups[0],
            track="real_degraded",
        ),
        _development_case(ordinal=4, role="candidate", group=candidate_groups[1], track="clean"),
        _development_case(
            ordinal=5,
            role="candidate",
            group=candidate_groups[1],
            track="real_degraded",
        ),
    ]
    role_index = {role: index for index, role in enumerate(_ROLES)}
    cases.sort(key=lambda case: (role_index[cast("str", case["evaluation_role"])], case["case_id"]))
    selection_commitment = _sha("holdout-selection")
    label_commitment = _sha("holdout-label")
    policy = PureDocBenchRoleAuthorityPolicyV1(
        policy_sha256=_sha("synthetic-policy"),
        adapter_manifest_sha256=_sha("adapter-manifest"),
        adapter_case_set_sha256=_sha("adapter-case-set"),
        expected_case_count=8,
        expected_source_group_count=4,
        expected_role_group_count=4,
        assignment_set_sha256=_sha("assignment-set"),
        all_projected_case_set_sha256=_sha("projected-set"),
        development_case_set_sha256=_sha(cases),
        holdout_case_set_sha256=_sha("holdout-case-set"),
        holdout_group_set_sha256=_sha("holdout-group-set"),
        holdout_selection_commitment_sha256=selection_commitment,
        holdout_label_commitment_sha256=label_commitment,
        role_group_counts=(("calibration", 1), ("candidate", 2), ("holdout", 1)),
        role_case_counts=(
            ("calibration", (("clean", 1), ("degraded", 1), ("total", 2))),
            ("candidate", (("clean", 2), ("degraded", 2), ("total", 4))),
            ("holdout", (("clean", 1), ("degraded", 1), ("total", 2))),
        ),
        nonclaims=_NONCLAIMS,
    )
    manifest: dict[str, object] = {
        "adapter_binding": {
            "adapter_case_set_sha256": policy.adapter_case_set_sha256,
            "adapter_id": P6_Q01_PUREDOCBENCH_ADAPTER_ID,
            "adapter_manifest_sha256": policy.adapter_manifest_sha256,
            "adapter_policy_sha256": P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
            "case_count": 8,
            "role_group_count": 4,
            "source_group_count": 4,
        },
        "assignment": {
            "assigned_case_count": 8,
            "assigned_group_count": 4,
            "assignment_policy_id": P6_Q01_PUREDOCBENCH_ROLE_ASSIGNMENT_POLICY_ID,
            "assignment_set_sha256": policy.assignment_set_sha256,
            "assignment_unit": "role_group_ref",
            "page_level_random_split_allowed": False,
            "role_case_counts": {role: policy.case_counts(role) for role in _ROLES},
            "role_group_counts": dict(policy.role_group_counts),
            "track_siblings_share_role": True,
            "unassigned_case_count": 0,
            "unassigned_group_count": 0,
        },
        "dataset_id": "puredocbench-v1.0",
        "development_membership": {
            "case_count": 6,
            "case_set_sha256": policy.development_case_set_sha256,
            "cases": cases,
            "group_count": 3,
            "roles": ["calibration", "candidate"],
        },
        "gate_id": "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ROLE-AUTHORITY01",
        "ground_truth_content_persisted": False,
        "hf_revision": "dbc6d20b49c7feba5aa43ba7a191dd56374943b6",
        "holdout_commitment": {
            "case_count": 2,
            "case_counts": {"clean": 1, "degraded": 1},
            "case_set_sha256": policy.holdout_case_set_sha256,
            "count_visibility": "count_and_hash_only_before_release_authorization",
            "evaluation_role": "holdout",
            "ground_truth_access_allowed": False,
            "group_count": 1,
            "group_set_sha256": policy.holdout_group_set_sha256,
            "independent_custody_claimed": False,
            "label_commitment_sha256": label_commitment,
            "membership_persisted": False,
            "provider_evaluation_allowed": False,
            "release_authorization_required": True,
            "selection_commitment_sha256": selection_commitment,
        },
        "nonclaims": list(policy.nonclaims),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_authority_status": "development_roles_assigned_holdout_commitment_candidate",
        "schema_version": "kernel_p_phase6_puredocbench_role_authority_manifest_v1",
        "slice_authority_status": "pending_clean_degraded_reconciliation",
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _sha(manifest)
    return policy, manifest


def _reseal(manifest: dict[str, object]) -> None:
    manifest.pop("manifest_sha256", None)
    manifest["manifest_sha256"] = _sha(manifest)


def test_checked_in_policy_is_hash_pinned_and_balanced() -> None:
    policy = load_puredocbench_role_authority_policy_v1()

    assert hashlib.sha256(
        P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH.read_bytes()
    ).hexdigest() == (P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_SHA256)
    assert dict(policy.role_group_counts) == {
        "calibration": 10,
        "candidate": 46,
        "holdout": 10,
    }
    assert policy.case_counts("calibration") == {"clean": 225, "degraded": 193, "total": 418}
    assert policy.case_counts("candidate") == {"clean": 1026, "degraded": 889, "total": 1915}
    assert policy.case_counts("holdout") == {"clean": 224, "degraded": 193, "total": 417}
    assert policy.holdout_selection_commitment_sha256 != policy.holdout_label_commitment_sha256


def test_policy_rejects_binding_drift_and_duplicate_keys(tmp_path: Path) -> None:
    payload = json.loads(P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH.read_bytes())
    adapter = cast("dict[str, object]", payload["adapter_binding"])
    adapter["case_count"] = 2749
    drifted = tmp_path / "drifted.json"
    drifted.write_bytes(_canonical_json_bytes(payload))
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="binding"):
        load_puredocbench_role_authority_policy_v1(drifted)

    duplicated = tmp_path / "duplicate.json"
    duplicated.write_text('{"dataset_id":"first","dataset_id":"second"}', encoding="utf-8")
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="duplicate"):
        load_puredocbench_role_authority_policy_v1(duplicated)


def test_balanced_subset_is_deterministic_and_input_order_independent() -> None:
    counts = {_sha(f"group-{index}"): (20 + index % 4, 8 + index % 7) for index in range(12)}
    first = select_balanced_puredocbench_role_groups_test_seam_v1(
        counts,
        role="holdout",
        size=3,
        target_clean=65,
        target_degraded=32,
    )
    second = select_balanced_puredocbench_role_groups_test_seam_v1(
        dict(reversed(tuple(counts.items()))),
        role="holdout",
        size=3,
        target_clean=65,
        target_degraded=32,
    )

    assert first == second
    assert len(first) == 3


def test_manifest_validator_recomputes_development_counts_and_sibling_roles() -> None:
    policy, manifest = _synthetic_policy_and_manifest()

    assert (
        validate_puredocbench_role_authority_manifest_test_seam_v1(manifest, policy=policy)
        == manifest
    )

    tampered = copy.deepcopy(manifest)
    development = cast("dict[str, object]", tampered["development_membership"])
    cases = cast("list[dict[str, object]]", development["cases"])
    cases[0]["evaluation_role"] = "candidate"
    development["case_set_sha256"] = _sha(cases)
    _reseal(tampered)
    with pytest.raises(
        PureDocBenchRoleAuthorityValidationError, match="membership|counts|siblings"
    ):
        validate_puredocbench_role_authority_manifest_test_seam_v1(tampered, policy=policy)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("provider_executed", True),
        ("public_artifact_allowed", True),
        ("slice_authority_status", "authorized"),
        ("role_authority_status", "role_groups_assigned_holdout_committed"),
    ],
)
def test_resealed_boundary_overclaims_are_rejected(field: str, value: object) -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    manifest[field] = value
    _reseal(manifest)

    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="boundary"):
        validate_puredocbench_role_authority_manifest_test_seam_v1(manifest, policy=policy)


def test_holdout_membership_and_shared_commitment_are_rejected() -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    holdout = cast("dict[str, object]", manifest["holdout_commitment"])
    holdout["cases"] = []
    _reseal(manifest)
    with pytest.raises(PureDocBenchRoleAuthorityValidationError):
        validate_puredocbench_role_authority_manifest_test_seam_v1(manifest, policy=policy)

    _, manifest = _synthetic_policy_and_manifest()
    holdout = cast("dict[str, object]", manifest["holdout_commitment"])
    holdout["label_commitment_sha256"] = holdout["selection_commitment_sha256"]
    _reseal(manifest)
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="holdout"):
        validate_puredocbench_role_authority_manifest_test_seam_v1(manifest, policy=policy)


def test_secret_like_or_ground_truth_content_is_rejected() -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    development = cast("dict[str, object]", manifest["development_membership"])
    cases = cast("list[dict[str, object]]", development["cases"])
    cases[0]["ground_truth_text"] = "private truth"
    development["case_set_sha256"] = _sha(cases)
    _reseal(manifest)

    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="forbidden"):
        validate_puredocbench_role_authority_manifest_test_seam_v1(manifest, policy=policy)


def test_public_runtime_api_has_no_adapter_or_policy_injection() -> None:
    assert tuple(inspect.signature(run_puredocbench_role_authority_v1).parameters) == ()
    assert tuple(inspect.signature(write_puredocbench_role_authority_manifest_v1).parameters) == (
        "output_path",
    )


def test_writer_round_trip_refuses_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", lambda: manifest)
    monkeypatch.setattr(authority, "load_puredocbench_role_authority_policy_v1", lambda: policy)
    monkeypatch.setattr(authority, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    output = tmp_path / "role-authority.json"

    assert write_puredocbench_role_authority_manifest_v1(output_path=output) == manifest
    assert output.read_bytes() == _canonical_json_bytes(manifest)
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="safely creatable"):
        write_puredocbench_role_authority_manifest_v1(output_path=output)


def test_writer_rejects_corpus_contamination_before_source_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    def run() -> dict[str, object]:
        nonlocal called
        called = True
        raise AssertionError("source rebuild must not run")

    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", run)
    output = Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT) / "role-authority.json"

    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="safely creatable"):
        write_puredocbench_role_authority_manifest_v1(output_path=output)
    assert called is False


def test_writer_rejects_every_source_and_control_plane_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    roots = {
        "P6_Q01_PUREDOCBENCH_CORPUS_ROOT": tmp_path / "corpus",
        "P6_Q01_PUREDOCBENCH_PARTS_ROOT": tmp_path / "parts",
        "P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT": tmp_path / "evidence",
        "DATA01_REPOSITORY_ROOT": tmp_path / "repository",
    }
    for name, root in roots.items():
        root.mkdir()
        monkeypatch.setattr(authority, name, root)
    policy_path = tmp_path / "registry" / "policy.json"
    policy_path.parent.mkdir()
    monkeypatch.setattr(authority, "P6_Q01_PUREDOCBENCH_ROLE_AUTHORITY_POLICY_PATH", policy_path)

    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("protected roots must be rejected before source verification")

    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", unexpected_source_scan)
    protected = (*roots.values(), policy_path.parent)
    for root in protected:
        with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="safely creatable"):
            write_puredocbench_role_authority_manifest_v1(output_path=root / "manifest.json")


def test_writer_uses_directory_identity_when_lexical_boundary_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repository = tmp_path / "repository"
    repository.mkdir()
    monkeypatch.setattr(authority, "DATA01_REPOSITORY_ROOT", repository)

    def lexical_boundary_unavailable(_path: Path, _root: Path) -> bool:
        return False

    monkeypatch.setattr(authority, "_path_is_within", lexical_boundary_unavailable)
    monkeypatch.setattr(
        authority,
        "run_puredocbench_role_authority_v1",
        lambda: pytest.fail("identity protection must precede source verification"),
    )
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="safely creatable"):
        write_puredocbench_role_authority_manifest_v1(
            output_path=repository / "role-authority.json"
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows path aliases are platform-specific")
def test_writer_rejects_windows_aliases_and_ambiguous_components(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repository = authority.DATA01_REPOSITORY_ROOT.resolve()
    monkeypatch.setattr(
        authority,
        "run_puredocbench_role_authority_v1",
        lambda: pytest.fail("unsafe path must precede source verification"),
    )
    outputs = (
        Path(f"\\\\?\\{repository}\\role-authority.json"),
        Path(f"{repository} ") / "role-authority.json",
        tmp_path / "manifest.json:stream",
        tmp_path / "CON" / "manifest.json",
        Path(r"\\.\PIPE\zephyr-puredocbench-role"),
    )
    for output in outputs:
        with pytest.raises(PureDocBenchRoleAuthorityValidationError):
            write_puredocbench_role_authority_manifest_v1(output_path=output)


def test_policy_and_manifest_reads_are_bounded_and_reject_hardlinks(tmp_path: Path) -> None:
    oversized = tmp_path / "oversized-policy.json"
    oversized.write_bytes(b"x" * ((64 * 1024) + 1))
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="size is out of bounds"):
        load_puredocbench_role_authority_policy_v1(oversized)

    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}\n", encoding="utf-8")
    alias = tmp_path / "manifest-alias.json"
    try:
        alias.hardlink_to(manifest)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")
    with pytest.raises(PureDocBenchRoleAuthorityValidationError, match="single-link"):
        authority.verify_puredocbench_role_authority_manifest_v1(manifest_path=manifest)


def test_writer_rolls_back_unverified_output_when_temporary_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_unlink = cast("Callable[..., None]", getattr(authority, "_anchored_unlink"))
    anchor_closed = False
    original_close = cast(
        "Callable[[object], None]", getattr(authority, "_close_publication_anchor")
    )
    monkeypatch.setattr(authority, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", lambda: manifest)
    monkeypatch.setattr(authority, "load_puredocbench_role_authority_policy_v1", lambda: policy)

    def fail_temp_unlink(anchor: object, *, name: str, path: Path) -> None:
        if path.suffix == ".tmp":
            raise PermissionError("injected temporary cleanup failure")
        original_unlink(anchor, name=name, path=path)

    def record_close(anchor: object) -> None:
        nonlocal anchor_closed
        anchor_closed = True
        original_close(anchor)

    monkeypatch.setattr(authority, "_anchored_unlink", fail_temp_unlink)
    monkeypatch.setattr(authority, "_close_publication_anchor", record_close)
    with pytest.raises(
        PureDocBenchRoleAuthorityValidationError,
        match="publication failed and cleanup was incomplete",
    ):
        write_puredocbench_role_authority_manifest_v1(output_path=output)
    assert not output.exists()
    assert anchor_closed is True
    temporary = list(output.parent.glob(".manifest.json.*.tmp"))
    assert len(temporary) == 1
    temporary[0].unlink()


def test_writer_reports_indeterminate_state_when_unverified_output_cannot_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_unlink = cast("Callable[..., None]", getattr(authority, "_anchored_unlink"))
    monkeypatch.setattr(authority, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", lambda: manifest)
    monkeypatch.setattr(authority, "load_puredocbench_role_authority_policy_v1", lambda: policy)

    def fail_readback(*_args: object, **_kwargs: object) -> bytes:
        raise PureDocBenchRoleAuthorityValidationError("injected persisted readback failure")

    def fail_output_rollback(anchor: object, *, name: str, path: Path) -> None:
        if path == output:
            raise PermissionError("injected output rollback failure")
        original_unlink(anchor, name=name, path=path)

    monkeypatch.setattr(authority, "_read_anchored_regular_file", fail_readback)
    monkeypatch.setattr(authority, "_anchored_unlink", fail_output_rollback)
    with pytest.raises(PureDocBenchRoleAuthorityPublicationIndeterminateError) as raised:
        write_puredocbench_role_authority_manifest_v1(output_path=output)
    assert raised.value.output_path == output
    assert raised.value.cleanup_failures == ("published output",)
    assert output.exists()
    output.unlink()


def test_writer_reports_validated_output_as_committed_when_anchor_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy, manifest = _synthetic_policy_and_manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_close = cast(
        "Callable[[object], None]", getattr(authority, "_close_publication_anchor")
    )
    monkeypatch.setattr(authority, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(authority, "run_puredocbench_role_authority_v1", lambda: manifest)
    monkeypatch.setattr(authority, "load_puredocbench_role_authority_policy_v1", lambda: policy)

    def fail_after_close(anchor: object) -> None:
        original_close(anchor)
        raise PermissionError("injected post-commit cleanup failure")

    monkeypatch.setattr(authority, "_close_publication_anchor", fail_after_close)
    with pytest.raises(PureDocBenchRoleAuthorityCommittedCleanupError) as raised:
        write_puredocbench_role_authority_manifest_v1(output_path=output)
    assert raised.value.output_path == output
    assert raised.value.manifest_sha256 == manifest["manifest_sha256"]
    assert raised.value.cleanup_failures == ("publication anchor",)
    assert output.read_bytes() == _canonical_json_bytes(manifest)
    output.unlink()


@pytest.mark.auth_local_real
def test_real_puredocbench_role_authority_matches_fixed_commitments() -> None:
    manifest = run_puredocbench_role_authority_v1()
    assignment = cast("dict[str, object]", manifest["assignment"])
    development = cast("dict[str, object]", manifest["development_membership"])
    holdout = cast("dict[str, object]", manifest["holdout_commitment"])

    assert assignment["role_group_counts"] == {
        "calibration": 10,
        "candidate": 46,
        "holdout": 10,
    }
    assert development["case_count"] == 2333
    assert holdout["case_count"] == 417
    assert holdout["membership_persisted"] is False
    assert manifest["role_authority_status"] == (
        "development_roles_assigned_holdout_commitment_candidate"
    )
    nonclaims = cast("list[str]", manifest["nonclaims"])
    assert "sealed_holdout_authority_not_claimed" in nonclaims
    serialized = json.dumps(manifest, sort_keys=True)
    assert "ground_truth_text" not in serialized
    assert "provider_output" not in serialized

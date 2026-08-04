from __future__ import annotations

import copy
import hashlib
import inspect
import json
import os
import subprocess
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import (
    kernel_p_phase6_scan_authority_replacement_role_authority as role_authority,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_adapter_classifier import (
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
    run_scan_authority_replacement_adapter_classifier_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_role_authority import (
    P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID,
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH,
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
    ScanAuthorityReplacementRoleAuthorityPolicyV1,
    ScanAuthorityReplacementRoleAuthorityValidationError,
    load_scan_authority_replacement_role_authority_policy_v1,
    run_scan_authority_replacement_role_authority_v1,
    validate_scan_authority_replacement_role_authority_manifest_v1,
    verify_scan_authority_replacement_role_authority_manifest_v1,
    write_scan_authority_replacement_role_authority_manifest_v1,
)

_DATASET_ID = "ocr-d-gt-vd-sbb"
_ROLES = ("calibration", "candidate", "holdout")
_EXPECTED_FIRST_UNLINK_RETRY_DELAY_SECONDS = 0.01
_EXPECTED_UNLINK_ATTEMPTS_PER_CYCLE = 7
_NONCLAIMS = (
    "scan_slice_authority_reconciliation_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "holdout_ground_truth_access_not_claimed",
    "sealed_holdout_evaluation_not_claimed",
    "independent_holdout_custody_not_claimed",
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


def _sha(value: bytes | str | object) -> str:
    if isinstance(value, str):
        payload = value.encode()
    elif isinstance(value, bytes):
        payload = value
    else:
        payload = _canonical_json_bytes(value)
    return hashlib.sha256(payload).hexdigest()


def _assignment_rank(group_ref: str) -> str:
    return _sha(
        {
            "dataset_id": _DATASET_ID,
            "policy_id": P6_Q01_SCAN_REPLACEMENT_ROLE_ASSIGNMENT_POLICY_ID,
            "work_group_ref": group_ref,
        }
    )


def _no_sleep(_: float) -> None:
    return


def _synthetic_authority() -> tuple[
    ScanAuthorityReplacementRoleAuthorityPolicyV1,
    dict[str, object],
    tuple[str, ...],
    tuple[str, ...],
]:
    groups = tuple(f"work:{_sha(f'group-{index}')[:32]}" for index in range(5))
    cases: list[dict[str, object]] = []
    group_counts: dict[str, int] = {}
    for group_index, group_ref in enumerate(groups):
        group_counts[group_ref] = 2
        for page_index in range(2):
            ordinal = group_index * 2 + page_index
            case_id = f"ocrd-sbb-{_sha(f'case-{ordinal}')[:24]}"
            cases.append(
                {
                    "case_id": case_id,
                    "case_rank_sha256": _sha(f"case-rank-{ordinal}"),
                    "evaluation_role": None,
                    "ground_truth_sha256": _sha(f"ground-truth-{ordinal}"),
                    "input_sha256": _sha(f"input-{ordinal}"),
                    "page_xml_sha256": _sha(f"page-xml-{ordinal}"),
                    "slice_ids": ["scan"],
                    "source_case_ref": f"{group_ref}:page:{ordinal:08d}",
                    "work_group_ref": group_ref,
                }
            )

    ordered_groups = sorted(groups, key=lambda item: (_assignment_rank(item), item))
    role_by_group = dict.fromkeys(ordered_groups[1:4], "candidate")
    role_by_group[ordered_groups[0]] = "calibration"
    role_by_group[ordered_groups[4]] = "holdout"
    assignments = [
        {
            "assignment_rank_sha256": _assignment_rank(group_ref),
            "case_count": group_counts[group_ref],
            "evaluation_role": role_by_group[group_ref],
            "work_group_ref": group_ref,
        }
        for group_ref in ordered_groups
    ]
    projected = [
        {
            "assignment_rank_sha256": _assignment_rank(cast("str", case["work_group_ref"])),
            "case_id": case["case_id"],
            "case_rank_sha256": case["case_rank_sha256"],
            "evaluation_role": role_by_group[cast("str", case["work_group_ref"])],
            "ground_truth_sha256": case["ground_truth_sha256"],
            "input_sha256": case["input_sha256"],
            "page_xml_sha256": case["page_xml_sha256"],
            "slice_ids": ["scan"],
            "source_case_ref": case["source_case_ref"],
            "work_group_ref": case["work_group_ref"],
        }
        for case in cases
    ]
    role_index = {role: index for index, role in enumerate(_ROLES)}
    projected.sort(
        key=lambda case: (
            role_index[cast("str", case["evaluation_role"])],
            cast("str", case["assignment_rank_sha256"]),
            cast("str", case["case_rank_sha256"]),
        )
    )
    development = [case for case in projected if case["evaluation_role"] != "holdout"]
    holdout = [case for case in projected if case["evaluation_role"] == "holdout"]
    holdout_groups = [item for item in assignments if item["evaluation_role"] == "holdout"]
    adapter_case_set_sha256 = _sha(cases)
    adapter_manifest_sha256 = _sha("synthetic-adapter-manifest")
    policy = ScanAuthorityReplacementRoleAuthorityPolicyV1(
        policy_sha256=_sha("synthetic-role-policy"),
        adapter_case_set_sha256=adapter_case_set_sha256,
        adapter_manifest_sha256=adapter_manifest_sha256,
        expected_case_count=10,
        expected_work_group_count=5,
        role_group_counts=(("calibration", 1), ("candidate", 3), ("holdout", 1)),
        role_case_counts=(("calibration", 2), ("candidate", 6), ("holdout", 2)),
        assignment_set_sha256=_sha(assignments),
        development_case_set_sha256=_sha(development),
        holdout_case_set_sha256=_sha(holdout),
        holdout_group_set_sha256=_sha(holdout_groups),
        all_projected_case_set_sha256=_sha(projected),
        nonclaims=_NONCLAIMS,
    )
    adapter: dict[str, object] = {
        "adapter_id": P6_Q01_SCAN_REPLACEMENT_ADAPTER_ID,
        "case_count": 10,
        "case_set_sha256": adapter_case_set_sha256,
        "cases": cases,
        "dataset_id": _DATASET_ID,
        "ground_truth_content_persisted": False,
        "manifest_sha256": adapter_manifest_sha256,
        "policy_sha256": P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": "1",
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "deferred_to_role_authority_gate",
            "page_level_random_split_allowed": False,
            "required_roles": list(_ROLES),
            "trusted_document_group_field": "work_group_ref",
            "unassigned_case_count": 10,
        },
        "source_verified": True,
        "work_group_case_counts": group_counts,
        "work_group_count": 5,
    }
    holdout_case_ids = tuple(cast("str", case["case_id"]) for case in holdout)
    holdout_group_refs = tuple(cast("str", item["work_group_ref"]) for item in holdout_groups)
    return policy, adapter, holdout_case_ids, holdout_group_refs


def _install_synthetic_authority(
    monkeypatch: pytest.MonkeyPatch,
    *,
    policy: ScanAuthorityReplacementRoleAuthorityPolicyV1,
    adapter: dict[str, object],
) -> None:
    def load_policy() -> ScanAuthorityReplacementRoleAuthorityPolicyV1:
        return policy

    def run_adapter(*, acquisition_root: Path) -> dict[str, object]:
        assert acquisition_root.is_dir()
        return copy.deepcopy(adapter)

    def validate_adapter(value: object) -> dict[str, object]:
        assert isinstance(value, dict)
        return cast("dict[str, object]", value)

    monkeypatch.setattr(
        role_authority,
        "load_scan_authority_replacement_role_authority_policy_v1",
        load_policy,
    )
    monkeypatch.setattr(
        role_authority,
        "run_scan_authority_replacement_adapter_classifier_v1",
        run_adapter,
    )
    monkeypatch.setattr(
        role_authority,
        "validate_scan_authority_replacement_adapter_classifier_manifest_v1",
        validate_adapter,
    )


def _reseal(manifest: dict[str, object]) -> None:
    unsigned = dict(manifest)
    unsigned.pop("manifest_sha256", None)
    manifest["manifest_sha256"] = _sha(unsigned)


def test_checked_in_policy_fixes_group_roles_and_evidence_commitments() -> None:
    policy = load_scan_authority_replacement_role_authority_policy_v1()

    assert P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH.is_file()
    assert (
        hashlib.sha256(P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_PATH.read_bytes()).hexdigest()
        == P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256
    )
    assert dict(policy.role_group_counts) == {
        "calibration": 10,
        "candidate": 47,
        "holdout": 10,
    }
    assert dict(policy.role_case_counts) == {
        "calibration": 75,
        "candidate": 188,
        "holdout": 85,
    }
    assert policy.expected_case_count == 348
    assert policy.expected_work_group_count == 67


def test_public_runtime_api_has_no_policy_or_manifest_injection_surface() -> None:
    assert tuple(
        inspect.signature(run_scan_authority_replacement_role_authority_v1).parameters
    ) == ("acquisition_root",)
    assert tuple(
        inspect.signature(write_scan_authority_replacement_role_authority_manifest_v1).parameters
    ) == ("acquisition_root", "output_path")
    assert tuple(
        inspect.signature(verify_scan_authority_replacement_role_authority_manifest_v1).parameters
    ) == ("acquisition_root", "manifest_path")


def test_role_assignment_is_deterministic_group_atomic_and_holdout_private(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, holdout_case_ids, holdout_group_refs = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)

    first = run_scan_authority_replacement_role_authority_v1(acquisition_root=root)
    cast("list[object]", adapter["cases"]).reverse()
    second = run_scan_authority_replacement_role_authority_v1(acquisition_root=root)

    assert first == second
    assert first["gate_id"] == P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_GATE_ID
    assignment = cast("dict[str, object]", first["assignment"])
    assert assignment["assignment_unit"] == "work_group_ref"
    assert assignment["page_level_random_split_allowed"] is False
    development = cast("dict[str, object]", first["development_membership"])
    cases = cast("list[dict[str, object]]", development["cases"])
    roles_by_group: dict[str, set[str]] = {}
    for case in cases:
        roles_by_group.setdefault(cast("str", case["work_group_ref"]), set()).add(
            cast("str", case["evaluation_role"])
        )
    assert all(len(roles) == 1 for roles in roles_by_group.values())
    serialized = json.dumps(first, sort_keys=True)
    assert all(case_id not in serialized for case_id in holdout_case_ids)
    assert all(group_ref not in serialized for group_ref in holdout_group_refs)
    holdout = cast("dict[str, object]", first["holdout_commitment"])
    assert holdout["membership_persisted"] is False
    assert holdout["ground_truth_access_allowed"] is False
    assert holdout["provider_evaluation_allowed"] is False


@pytest.mark.parametrize(
    "attack",
    ["cross_group_role", "holdout_membership", "scan_authority", "provider_output"],
)
def test_resealed_manifest_tampering_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    attack: str,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    tampered = copy.deepcopy(
        run_scan_authority_replacement_role_authority_v1(acquisition_root=root)
    )
    if attack == "cross_group_role":
        development = cast("dict[str, object]", tampered["development_membership"])
        cases = cast("list[dict[str, object]]", development["cases"])
        cases[0]["evaluation_role"] = "candidate"
    elif attack == "holdout_membership":
        holdout = cast("dict[str, object]", tampered["holdout_commitment"])
        holdout["cases"] = []
    elif attack == "scan_authority":
        tampered["scan_slice_authority_status"] = "authorized"
    else:
        tampered["provider_output"] = {"text": "forbidden"}
    _reseal(tampered)

    with pytest.raises(ScanAuthorityReplacementRoleAuthorityValidationError):
        validate_scan_authority_replacement_role_authority_manifest_v1(tampered)


def test_writer_round_trip_refuses_overwrite_and_source_contamination(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"

    written = write_scan_authority_replacement_role_authority_manifest_v1(
        acquisition_root=root,
        output_path=output,
    )
    assert (
        verify_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            manifest_path=output,
        )
        == written
    )
    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="new non-linked file",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )
    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="must not contaminate",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=root / "role-authority.json",
        )


def _create_directory_link_or_skip(*, link: Path, target: Path) -> None:
    if os.name == "nt":
        completed = subprocess.run(
            ["cmd.exe", "/d", "/c", "mklink", "/J", str(link), str(target)],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if completed.returncode != 0:
            pytest.skip("Windows junction creation is unavailable")
        return
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")


def test_writer_verifies_temporary_manifest_before_promotion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"

    def reject_reconstruction(*, acquisition_root: Path, manifest_path: Path) -> dict[str, object]:
        del acquisition_root, manifest_path
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "controlled source reconstruction failure"
        )

    monkeypatch.setattr(
        role_authority,
        "verify_scan_authority_replacement_role_authority_manifest_v1",
        reject_reconstruction,
    )

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="controlled source reconstruction failure",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    assert not output.exists()
    assert list(output.parent.glob(".*.tmp")) == []


def test_writer_retries_transient_temporary_cleanup_after_promotion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    denied = False
    sleeps: list[float] = []

    def deny_temporary_once(self: Path, *, missing_ok: bool = False) -> None:
        nonlocal denied
        if self.suffix == ".tmp" and not denied:
            denied = True
            raise PermissionError("controlled transient temporary access denial")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", deny_temporary_once)
    monkeypatch.setattr(role_authority.time, "sleep", sleeps.append)

    written = write_scan_authority_replacement_role_authority_manifest_v1(
        acquisition_root=root,
        output_path=output,
    )

    assert output.exists()
    assert list(output.parent.glob(".*.tmp")) == []
    assert sleeps == [_EXPECTED_FIRST_UNLINK_RETRY_DELAY_SECONDS]
    assert written["manifest_sha256"]


def test_writer_accepts_temporary_already_removed_after_promotion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    removed = False

    def remove_temporary_before_cleanup(self: Path, *, missing_ok: bool = False) -> None:
        nonlocal removed
        if self.suffix == ".tmp" and not removed:
            removed = True
            real_unlink(self)
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", remove_temporary_before_cleanup)

    written = write_scan_authority_replacement_role_authority_manifest_v1(
        acquisition_root=root,
        output_path=output,
    )

    assert output.exists()
    assert list(output.parent.glob(".*.tmp")) == []
    assert written["manifest_sha256"]


def test_writer_rejects_replacement_when_temporary_disappears(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    replacement = b"replacement must not be accepted\n"
    replaced = False

    def replace_output_and_remove_temporary(
        self: Path,
        *,
        missing_ok: bool = False,
    ) -> None:
        nonlocal replaced
        if self.suffix == ".tmp" and not replaced:
            replaced = True
            real_unlink(output)
            real_unlink(self)
            output.write_bytes(replacement)
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", replace_output_and_remove_temporary)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="published output failed final verification",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    assert output.read_bytes() == replacement
    assert list(output.parent.glob(".*.tmp")) == []


def test_writer_rejects_semantically_equal_noncanonical_replacement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    replaced = False

    def replace_output_with_pretty_json(
        self: Path,
        *,
        missing_ok: bool = False,
    ) -> None:
        nonlocal replaced
        if self.suffix == ".tmp" and not replaced:
            replaced = True
            payload = json.loads(output.read_bytes())
            real_unlink(output)
            real_unlink(self)
            output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", replace_output_with_pretty_json)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="published output failed final verification",
    ) as exc_info:
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    cause = exc_info.value.__cause__
    assert isinstance(cause, ScanAuthorityReplacementRoleAuthorityValidationError)
    assert str(cause) == "persisted role authority manifest is not canonical JSON"
    assert output.read_bytes() != _canonical_json_bytes(json.loads(output.read_bytes()))
    assert list(output.parent.glob(".*.tmp")) == []


def test_writer_retries_transient_cleanup_after_reconstruction_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    denied = False

    def reject_reconstruction(*, acquisition_root: Path, manifest_path: Path) -> dict[str, object]:
        del acquisition_root, manifest_path
        raise ScanAuthorityReplacementRoleAuthorityValidationError(
            "controlled source reconstruction failure"
        )

    def deny_temporary_once(self: Path, *, missing_ok: bool = False) -> None:
        nonlocal denied
        if self.suffix == ".tmp" and not denied:
            denied = True
            raise PermissionError("controlled transient temporary access denial")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(
        role_authority,
        "verify_scan_authority_replacement_role_authority_manifest_v1",
        reject_reconstruction,
    )
    monkeypatch.setattr(Path, "unlink", deny_temporary_once)
    monkeypatch.setattr(role_authority.time, "sleep", _no_sleep)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="controlled source reconstruction failure",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    assert not output.exists()
    assert list(output.parent.glob(".*.tmp")) == []


def test_writer_reports_persistent_cleanup_without_rolling_back_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    temporary_denials = _EXPECTED_UNLINK_ATTEMPTS_PER_CYCLE
    output_unlink_attempts = 0

    def deny_temporary_cleanup(self: Path, *, missing_ok: bool = False) -> None:
        nonlocal output_unlink_attempts, temporary_denials
        if self.suffix == ".tmp" and temporary_denials > 0:
            temporary_denials -= 1
            raise PermissionError("controlled temporary finalization denial")
        if self == output:
            output_unlink_attempts += 1
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", deny_temporary_cleanup)
    monkeypatch.setattr(role_authority.time, "sleep", _no_sleep)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="cleanup failed after target creation; output was not rolled back",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    temporary_files = list(output.parent.glob(".*.tmp"))
    assert output.exists()
    assert output_unlink_attempts == 0
    assert len(temporary_files) == 1
    assert os.path.samefile(temporary_files[0], output)


def test_writer_preserves_replacement_after_persistent_cleanup_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    output = tmp_path / "evidence" / "role-authority.json"
    real_unlink = Path.unlink
    temporary_denials = _EXPECTED_UNLINK_ATTEMPTS_PER_CYCLE
    replacement = b"replacement must not be deleted\n"
    output_unlink_attempts = 0

    def replace_output_after_publication(self: Path, *, missing_ok: bool = False) -> None:
        nonlocal output_unlink_attempts, temporary_denials
        if self.suffix == ".tmp" and temporary_denials > 0:
            temporary_denials -= 1
            if temporary_denials == 0:
                real_unlink(output)
                output.write_bytes(replacement)
            raise PermissionError("controlled temporary finalization denial")
        if self == output:
            output_unlink_attempts += 1
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", replace_output_after_publication)
    monkeypatch.setattr(role_authority.time, "sleep", _no_sleep)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="cleanup failed after target creation; output was not rolled back",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            output_path=output,
        )

    assert output.read_bytes() == replacement
    assert output_unlink_attempts == 0
    assert len(list(output.parent.glob(".*.tmp"))) == 1


def test_writer_rejects_linked_source_root_before_derivation(tmp_path: Path) -> None:
    source = tmp_path / "acquired"
    source.mkdir()
    linked_source = tmp_path / "linked-acquired"
    _create_directory_link_or_skip(link=linked_source, target=source)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="source root traverses a linked path component",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=linked_source,
            output_path=tmp_path / "evidence" / "role-authority.json",
        )


def test_writer_rejects_linked_output_parent(tmp_path: Path) -> None:
    source = tmp_path / "acquired"
    source.mkdir()
    real_output_parent = tmp_path / "real-evidence"
    real_output_parent.mkdir()
    linked_output_parent = tmp_path / "linked-evidence"
    _create_directory_link_or_skip(link=linked_output_parent, target=real_output_parent)

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="output traverses a linked path component",
    ):
        write_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=source,
            output_path=linked_output_parent / "role-authority.json",
        )

    assert not (real_output_parent / "role-authority.json").exists()


def test_persisted_manifest_rejects_duplicate_keys(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    root.mkdir()
    policy, adapter, _, _ = _synthetic_authority()
    _install_synthetic_authority(monkeypatch, policy=policy, adapter=adapter)
    path = tmp_path / "duplicate.json"
    path.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")

    with pytest.raises(
        ScanAuthorityReplacementRoleAuthorityValidationError,
        match="duplicate key",
    ):
        verify_scan_authority_replacement_role_authority_manifest_v1(
            acquisition_root=root,
            manifest_path=path,
        )


@pytest.mark.auth_local_real
def test_real_scan_work_group_role_authority_matches_fixed_commitments() -> None:
    raw_root = os.environ.get("ZEPHYR_P6_Q01_SCAN_AUTHORITY_REPLACEMENT_ROOT")
    if raw_root is None:
        pytest.skip("scan authority replacement root is not configured")
    root = Path(raw_root)

    manifest = run_scan_authority_replacement_role_authority_v1(acquisition_root=root)
    adapter = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)
    assignment = cast("dict[str, object]", manifest["assignment"])
    development = cast("dict[str, object]", manifest["development_membership"])
    holdout = cast("dict[str, object]", manifest["holdout_commitment"])

    assert assignment["role_group_counts"] == {
        "calibration": 10,
        "candidate": 47,
        "holdout": 10,
    }
    assert assignment["role_case_counts"] == {
        "calibration": 75,
        "candidate": 188,
        "holdout": 85,
    }
    assert development["case_count"] == 263
    assert development["group_count"] == 57
    assert holdout["case_count"] == 85
    assert holdout["group_count"] == 10
    group_counts = cast("dict[str, int]", adapter["work_group_case_counts"])
    ordered_groups = sorted(group_counts, key=lambda item: (_assignment_rank(item), item))
    holdout_groups = set(ordered_groups[-10:])
    adapter_cases = cast("list[dict[str, object]]", adapter["cases"])
    private_cases = [case for case in adapter_cases if case["work_group_ref"] in holdout_groups]
    serialized = json.dumps(manifest, sort_keys=True)
    assert len(private_cases) == 85
    assert all(cast("str", case["case_id"]) not in serialized for case in private_cases)
    assert all(cast("str", case["ground_truth_sha256"]) not in serialized for case in private_cases)
    assert all(group_ref not in serialized for group_ref in holdout_groups)
    assert "ground_truth_text" not in serialized
    assert "provider_output" not in serialized

from __future__ import annotations

import copy
import hashlib
import hmac
import json
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_puredocbench_holdout_custody as custody
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_holdout_custody import (
    P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256,
    P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_MANIFEST_SHA256,
    P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_PATH,
    P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256,
    PureDocBenchCustodyArtifactsV1,
    PureDocBenchHoldoutCustodyValidationError,
    build_puredocbench_holdout_custody_artifacts_v1,
    build_puredocbench_provider_isolation_probe_v1,
    consume_puredocbench_holdout_release_grant_v1,
    issue_puredocbench_holdout_release_grant_v1,
    load_puredocbench_holdout_custody_policy_v1,
    materialize_puredocbench_provider_inputs_test_seam_v1,
    materialize_puredocbench_provider_inputs_v1,
    run_puredocbench_holdout_custody_v1,
    validate_puredocbench_holdout_custody_artifacts_v1,
    verify_puredocbench_holdout_release_grant_v1,
    write_puredocbench_holdout_custody_bundle_v1,
)


def _canonical(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha(value: str | object) -> str:
    data = value.encode() if isinstance(value, str) else _canonical(value)
    return hashlib.sha256(data).hexdigest()


def _ref(kind: str, *values: str) -> str:
    return _sha({"kind": kind, "values": list(values)})


def _synthetic_inputs() -> tuple[
    dict[str, object], dict[str, object], dict[str, object], dict[str, object]
]:
    dataset = "puredocbench-v1.0"
    revision = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
    source_groups: list[dict[str, object]] = []
    adapter_cases: list[dict[str, object]] = []
    roles = ("calibration", "holdout")
    projected: list[dict[str, object]] = []
    for index, role in enumerate(roles):
        page_id = f"category/group-{index}/page-{index}"
        source_group_ref = _ref("source_group", dataset, revision, page_id)
        case_id = _sha(f"case-{index}")
        input_sha = _sha(f"input-{index}")
        truth_sha = _sha(f"truth-{index}")
        source_case_ref = _sha(f"source-case-{index}")
        role_group_ref = _sha(f"role-group-{index}")
        evidence_sha = _sha(f"evidence-{index}")
        source_groups.append(
            {
                "files": {
                    "clean": {
                        "path": f"images/clean/page-{index}.png",
                        "sha256": input_sha,
                        "size_bytes": 7,
                    },
                    "digital_degraded": {
                        "path": f"images/digital_degraded/page-{index}.png",
                        "sha256": _sha(f"digital-{index}"),
                        "size_bytes": 7,
                    },
                    "gt": {
                        "path": f"gt/page-{index}.json",
                        "sha256": truth_sha,
                        "size_bytes": 7,
                    },
                    "html": {
                        "path": f"html/page-{index}.html",
                        "sha256": _sha(f"html-{index}"),
                        "size_bytes": 7,
                    },
                    "real_degraded": {
                        "path": f"images/real_degraded/page-{index}.png",
                        "sha256": _sha(f"real-{index}"),
                        "size_bytes": 7,
                    },
                },
                "page_id": page_id,
            }
        )
        adapter_case: dict[str, object] = {
            "case_id": case_id,
            "classifier_evidence_kind": "publisher_clean_track_and_pinned_release_manifest",
            "classifier_evidence_sha256": evidence_sha,
            "evaluation_role": None,
            "ground_truth": {
                "format": "puredocbench_layout_dets_json_v1",
                "sha256": truth_sha,
                "size_bytes": 7,
            },
            "input": {"sha256": input_sha, "size_bytes": 7, "track": "clean"},
            "role_eligible": False,
            "role_group_ref": role_group_ref,
            "slice_candidates": ["clean"],
            "source_case_ref": source_case_ref,
            "source_group_ref": source_group_ref,
        }
        adapter_cases.append(adapter_case)
        projected.append(
            {
                "case_id": case_id,
                "classifier_evidence_kind": adapter_case["classifier_evidence_kind"],
                "classifier_evidence_sha256": evidence_sha,
                "evaluation_role": role,
                "ground_truth_sha256": truth_sha,
                "input_sha256": input_sha,
                "input_track": "clean",
                "role_group_ref": role_group_ref,
                "slice_candidates": ["clean"],
                "source_case_ref": source_case_ref,
                "source_group_ref": source_group_ref,
            }
        )
    projected.sort(key=lambda row: cast("str", row["case_id"]))
    holdout = [row for row in projected if row["evaluation_role"] == "holdout"]
    development = [row for row in projected if row["evaluation_role"] != "holdout"]
    selection = [
        {
            "case_id": row["case_id"],
            "evaluation_role": "holdout",
            "input_sha256": row["input_sha256"],
            "role_group_ref": row["role_group_ref"],
            "source_case_ref": row["source_case_ref"],
            "source_group_ref": row["source_group_ref"],
        }
        for row in holdout
    ]
    selection_sha = _sha(
        {
            "adapter_case_set_sha256": _sha("adapter-case-set"),
            "assignment_policy_id": "p6-q01-puredocbench-balanced-role-group-v1",
            "commitment_domain": "puredocbench_holdout_selection_v1",
            "rows": selection,
        }
    )
    labels = [
        {
            "case_id": row["case_id"],
            "classifier_evidence_kind": row["classifier_evidence_kind"],
            "classifier_evidence_sha256": row["classifier_evidence_sha256"],
            "evaluation_role": "holdout",
            "ground_truth_sha256": row["ground_truth_sha256"],
            "slice_candidates": row["slice_candidates"],
        }
        for row in holdout
    ]
    label_sha = _sha(
        {
            "assignment_policy_id": "p6-q01-puredocbench-balanced-role-group-v1",
            "classifier_policy_sha256": (
                "b9b45ea1273818604ec01ec38bd2bd33bebd98a0367c5742120c9599c6b7c5b9"
            ),
            "commitment_domain": "puredocbench_holdout_labels_v1",
            "selection_commitment_sha256": selection_sha,
            "rows": labels,
        }
    )
    adapter_manifest: dict[str, object] = {
        "case_count": 2,
        "case_set_sha256": _sha("adapter-case-set"),
        "cases": adapter_cases,
        "manifest_sha256": _sha("adapter-manifest"),
    }
    role_manifest: dict[str, object] = {
        "development_membership": {"cases": development},
        "holdout_commitment": {
            "case_count": 1,
            "case_set_sha256": _sha(holdout),
            "label_commitment_sha256": label_sha,
            "selection_commitment_sha256": selection_sha,
        },
        "manifest_sha256": _sha("role-manifest"),
        "policy_sha256": _sha("role-policy"),
    }
    policy: dict[str, object] = {
        "adapter_binding": {
            "adapter_case_set_sha256": _sha("adapter-case-set"),
            "adapter_manifest_sha256": _sha("adapter-manifest"),
            "case_count": 2,
        },
        "custody": {"holdout_case_count": 1},
        "nonclaims": ["holdout_quality_result_not_claimed"],
        "role_authority_binding": {
            "holdout_case_set_sha256": _sha(holdout),
            "holdout_label_commitment_sha256": label_sha,
            "holdout_selection_commitment_sha256": selection_sha,
            "manifest_sha256": _sha("role-manifest"),
            "policy_sha256": _sha("role-policy"),
        },
    }
    groups: dict[str, object] = {
        "dataset_id": dataset,
        "schema_version": "kernel_p_phase6_puredocbench_source_groups_v1",
        "source_groups": source_groups,
    }
    return adapter_manifest, role_manifest, groups, policy


def _artifacts() -> PureDocBenchCustodyArtifactsV1:
    adapter, role, groups, policy = _synthetic_inputs()
    return build_puredocbench_holdout_custody_artifacts_v1(
        adapter_manifest=adapter,
        role_manifest=role,
        source_groups=groups,
        policy=policy,
        isolation_evidence=None,
    )


def _grant(*, key: bytes, now: int = 1_000) -> dict[str, object]:
    return issue_puredocbench_holdout_release_grant_v1(
        custody_manifest_sha256=_sha("custody"),
        provider_id="paddleocr-ppocrv5",
        model_revision="model-r1",
        runtime_sha256=_sha("runtime"),
        code_sha256=_sha("code"),
        metric_policy_sha256=_sha("metric"),
        threshold_policy_sha256=_sha("threshold"),
        nonce="one-time-nonce",
        expires_at_epoch_s=now + 600,
        max_case_count=10,
        key=key,
        now_epoch_s=now,
    )


def _verify(grant: dict[str, object], *, key: bytes, now: int = 1_000) -> None:
    verify_puredocbench_holdout_release_grant_v1(
        grant,
        key=key,
        expected_custody_manifest_sha256=_sha("custody"),
        expected_provider_id="paddleocr-ppocrv5",
        expected_model_revision="model-r1",
        expected_runtime_sha256=_sha("runtime"),
        expected_code_sha256=_sha("code"),
        expected_metric_policy_sha256=_sha("metric"),
        expected_threshold_policy_sha256=_sha("threshold"),
        consumed_nonces=frozenset(),
        now_epoch_s=now,
    )


def test_policy_is_hash_pinned_and_fail_closed() -> None:
    policy_file_sha = hashlib.sha256(
        P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_PATH.read_bytes()
    ).hexdigest()
    assert policy_file_sha == P6_Q01_PUREDOCBENCH_HOLDOUT_CUSTODY_POLICY_SHA256
    policy = load_puredocbench_holdout_custody_policy_v1()
    assert policy["dataset_id"] == "puredocbench-v1.0"
    assert cast("dict[str, object]", policy["custody"])["real_provider_isolation_required"] is True


def test_custody_build_separates_private_development_and_public_planes() -> None:
    artifacts = _artifacts()
    private_cases = cast("list[dict[str, object]]", artifacts.private_manifest["holdout_cases"])
    development_cases = cast(
        "list[dict[str, object]]", artifacts.development_access_manifest["cases"]
    )

    assert len(private_cases) == 1
    assert private_cases[0]["evaluation_role"] == "holdout"
    assert len(development_cases) == 1
    assert development_cases[0]["evaluation_role"] == "calibration"
    assert "ground_truth" not in development_cases[0]
    assert artifacts.public_receipt["holdout_membership_public"] is False
    assert "cases" not in artifacts.public_receipt
    assert "E:\\" not in json.dumps(artifacts.public_receipt)


def test_custody_rejects_complement_commitment_and_public_receipt_tampering() -> None:
    adapter, role, groups, policy = _synthetic_inputs()
    cast("dict[str, object]", role["holdout_commitment"])["case_set_sha256"] = _sha("tampered")
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="binding"):
        build_puredocbench_holdout_custody_artifacts_v1(
            adapter_manifest=adapter,
            role_manifest=role,
            source_groups=groups,
            policy=policy,
            isolation_evidence=None,
        )

    artifacts = _artifacts()
    receipt = copy.deepcopy(artifacts.public_receipt)
    receipt["case_id"] = _sha("leak")
    receipt.pop("receipt_sha256")
    receipt["receipt_sha256"] = _sha(receipt)
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="shape"):
        validate_puredocbench_holdout_custody_artifacts_v1(
            private_manifest=artifacts.private_manifest,
            development_access_manifest=artifacts.development_access_manifest,
            public_receipt=receipt,
        )

    receipt = copy.deepcopy(artifacts.public_receipt)
    receipt["nonclaims"] = ["D:/private/holdout.json"]
    receipt.pop("receipt_sha256")
    receipt["receipt_sha256"] = _sha(receipt)
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="absolute path"):
        validate_puredocbench_holdout_custody_artifacts_v1(
            private_manifest=artifacts.private_manifest,
            development_access_manifest=artifacts.development_access_manifest,
            public_receipt=receipt,
        )

    receipt = copy.deepcopy(artifacts.public_receipt)
    receipt["operator_note"] = "D:/private/holdout.json"
    receipt.pop("receipt_sha256")
    receipt["receipt_sha256"] = _sha(receipt)
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="shape"):
        validate_puredocbench_holdout_custody_artifacts_v1(
            private_manifest=artifacts.private_manifest,
            development_access_manifest=artifacts.development_access_manifest,
            public_receipt=receipt,
        )


def test_release_grant_is_fully_bound_authenticated_expiring_and_single_use(tmp_path: Path) -> None:
    key = b"k" * 32
    grant = _grant(key=key)
    _verify(grant, key=key)

    tampered = dict(grant)
    tampered["model_revision"] = "different"
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="authentication"):
        _verify(tampered, key=key)
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="binding"):
        _verify(grant, key=key, now=1_601)

    oversized = dict(grant)
    oversized["max_case_count"] = 418
    oversized.pop("grant_mac_sha256")
    oversized["grant_mac_sha256"] = hmac.new(key, _canonical(oversized), hashlib.sha256).hexdigest()
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="binding"):
        _verify(oversized, key=key)

    boolean_limit = dict(grant)
    boolean_limit["max_case_count"] = True
    boolean_limit.pop("grant_mac_sha256")
    boolean_limit["grant_mac_sha256"] = hmac.new(
        key, _canonical(boolean_limit), hashlib.sha256
    ).hexdigest()
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="binding"):
        _verify(boolean_limit, key=key)

    def consume() -> Path:
        return consume_puredocbench_holdout_release_grant_v1(
            grant,
            key=key,
            expected_custody_manifest_sha256=_sha("custody"),
            expected_provider_id="paddleocr-ppocrv5",
            expected_model_revision="model-r1",
            expected_runtime_sha256=_sha("runtime"),
            expected_code_sha256=_sha("code"),
            expected_metric_policy_sha256=_sha("metric"),
            expected_threshold_policy_sha256=_sha("threshold"),
            ledger_root=tmp_path / "ledger",
            now_epoch_s=1_000,
        )

    marker = consume()
    assert marker.is_file()
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="consumed"):
        consume()


def test_provider_materializer_is_input_only_and_rejects_non_development(tmp_path: Path) -> None:
    artifacts = _artifacts()
    cases = cast("list[dict[str, object]]", artifacts.development_access_manifest["cases"])
    case = cases[0]
    descriptor = cast("dict[str, object]", case["input"])
    source = tmp_path / cast("str", descriptor["relative_path"])
    source.parent.mkdir(parents=True)
    data = b"input-0"
    source.write_bytes(data)
    descriptor["sha256"] = hashlib.sha256(data).hexdigest()
    artifacts.development_access_manifest.pop("manifest_sha256")
    artifacts.development_access_manifest["manifest_sha256"] = _sha(
        artifacts.development_access_manifest
    )
    access_manifest_sha = artifacts.development_access_manifest["manifest_sha256"]
    assert isinstance(access_manifest_sha, str)

    session = materialize_puredocbench_provider_inputs_test_seam_v1(
        access_manifest=artifacts.development_access_manifest,
        case_ids=[cast("str", case["case_id"])],
        corpus_root=tmp_path,
        output_root=tmp_path / "session",
        expected_access_manifest_sha256=access_manifest_sha,
    )
    assert session["ground_truth_included"] is False
    assert sorted(path.name for path in (tmp_path / "session").iterdir()) == [
        "0000.png",
        "session.json",
    ]
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="non-development"):
        materialize_puredocbench_provider_inputs_test_seam_v1(
            access_manifest=artifacts.development_access_manifest,
            case_ids=[_sha("holdout-case")],
            corpus_root=tmp_path,
            output_root=tmp_path / "rejected",
            expected_access_manifest_sha256=access_manifest_sha,
        )

    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="authority-bound"):
        materialize_puredocbench_provider_inputs_v1(
            access_manifest=artifacts.development_access_manifest,
            case_ids=[cast("str", case["case_id"])],
            corpus_root=tmp_path,
            output_root=tmp_path / "production-rejected",
        )


def test_bundle_publication_is_no_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    artifacts = _artifacts()

    def run_stub(*, isolation_evidence_path: Path | None) -> PureDocBenchCustodyArtifactsV1:
        assert isolation_evidence_path is None
        return artifacts

    def validate_output_stub(_: Path) -> None:
        return None

    monkeypatch.setattr(custody, "run_puredocbench_holdout_custody_v1", run_stub)
    monkeypatch.setattr(custody, "_validate_custody_output_root", validate_output_stub)
    output = tmp_path / "custody"

    assert write_puredocbench_holdout_custody_bundle_v1(output_root=output) == artifacts
    assert sorted(path.relative_to(output).as_posix() for path in output.rglob("*.json")) == [
        "development/development_access_manifest.json",
        "private/holdout_custody_manifest.json",
        "public/custody_receipt.json",
    ]
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="new directory"):
        write_puredocbench_holdout_custody_bundle_v1(output_root=output)


def test_proven_isolation_requires_sealed_evidence() -> None:
    evidence = build_puredocbench_provider_isolation_probe_v1(
        image_sha256=("sha256:e1054bc5a9f2ddbdd6d0247997c45f2201a4e9b4c6f824b247064a558e877070"),
        session_manifest_sha256=(
            "77b73570b584c722702a230b7763740f7c002addcc3cda6b711a118debfa1d56"
        ),
    )
    adapter, role, groups, policy = _synthetic_inputs()
    artifacts = build_puredocbench_holdout_custody_artifacts_v1(
        adapter_manifest=adapter,
        role_manifest=role,
        source_groups=groups,
        policy=policy,
        isolation_evidence=evidence,
    )
    assert artifacts.public_receipt["isolation_status"] == "provider_os_isolation_proven"
    assert artifacts.public_receipt["isolation_evidence_sha256"] == evidence["evidence_sha256"]

    arbitrary = build_puredocbench_provider_isolation_probe_v1(
        image_sha256=f"sha256:{_sha('arbitrary-image')}",
        session_manifest_sha256=_sha("arbitrary-session"),
    )
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="accepted probe"):
        build_puredocbench_holdout_custody_artifacts_v1(
            adapter_manifest=adapter,
            role_manifest=role,
            source_groups=groups,
            policy=policy,
            isolation_evidence=arbitrary,
        )

    tampered = dict(evidence)
    tampered["network_mode"] = "bridge"
    with pytest.raises(PureDocBenchHoldoutCustodyValidationError, match="unsealed"):
        build_puredocbench_holdout_custody_artifacts_v1(
            adapter_manifest=adapter,
            role_manifest=role,
            source_groups=groups,
            policy=policy,
            isolation_evidence=tampered,
        )


@pytest.mark.auth_local_real
def test_real_puredocbench_custody_reconstructs_frozen_holdout_without_provider() -> None:
    artifacts = run_puredocbench_holdout_custody_v1(
        isolation_evidence_path=Path(
            r"D:\Zephyr_Runtime-P\benchmarks\custody\puredocbench\1.0\isolation-probe01.json"
        )
    )

    assert artifacts.private_manifest["holdout_case_count"] == 417
    assert artifacts.development_access_manifest["case_count"] == 2333
    assert artifacts.public_receipt["provider_executed"] is False
    assert artifacts.public_receipt["holdout_provider_access_authorized"] is False
    assert artifacts.development_access_manifest["manifest_sha256"] == (
        P6_Q01_PUREDOCBENCH_DEVELOPMENT_ACCESS_MANIFEST_SHA256
    )
    assert artifacts.public_receipt["receipt_sha256"] == (
        P6_Q01_PUREDOCBENCH_CUSTODY_RECEIPT_SHA256
    )
    assert artifacts.public_receipt["isolation_status"] == "provider_os_isolation_proven"

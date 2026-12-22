from __future__ import annotations

import copy
import csv
import hashlib
import inspect
import io
import json
import os
from pathlib import Path
from typing import Callable, Mapping, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier as subject
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    P6_Q01_PUREDOCBENCH_CORPUS_ROOT,
    P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT,
    PureDocBenchAcquisitionVerification,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_adapter_classifier import (
    P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256,
    PureDocBenchAdapterClassifierValidationError,
    PureDocBenchPublicationCommittedCleanupError,
    PureDocBenchPublicationIndeterminateError,
    classify_puredocbench_track_test_seam_v1,
    load_puredocbench_adapter_classifier_policy_v1,
    run_puredocbench_adapter_classifier_test_seam_v1,
    validate_puredocbench_adapter_classifier_manifest_v1,
    write_puredocbench_adapter_classifier_manifest_v1,
)

_COLUMNS = (
    "page_id",
    "category",
    "subcategory",
    "gt_rel",
    "html_rel",
    "clean_rel",
    "digital_rel",
    "real_rel",
    "real_chain_label",
    "real_chain_cn",
    "paper_condition",
    "lighting_condition",
    "capture_method",
    "page_info_image_path",
    "page_info_matches_expected",
)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _semantic_sha(value: object) -> str:
    payload = (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _descriptor(path: str, *, index: int) -> dict[str, object]:
    return {"path": path, "sha256": _sha(f"{index}:{path}"), "size_bytes": index + 1}


def _fixture_controls() -> tuple[dict[str, object], bytes]:
    groups: list[dict[str, object]] = []
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=_COLUMNS, lineterminator="\n")
    writer.writeheader()
    for index in range(1_475):
        role_group = index * 66 // 1_475
        category = f"{role_group // 7:02d}_category"
        subcategory = f"{role_group:02d}_subcategory"
        stem = f"page_{index:04d}"
        page_id = f"{category}/{subcategory}/{stem}"
        gt_rel = f"{page_id}.json"
        html_rel = f"{page_id}.html"
        clean_rel = f"{page_id}.png"
        digital_rel = clean_rel
        real_label = "screenshot_compressed" if index < 200 else "phone_flat_indoor_normal_top"
        real_rel = f"{page_id}__real_{real_label}.png"
        groups.append(
            {
                "files": {
                    "clean": _descriptor(f"images/clean/{clean_rel}", index=index),
                    "digital_degraded": _descriptor(
                        f"images/digital_degraded/{digital_rel}", index=index
                    ),
                    "gt": _descriptor(f"gt/{gt_rel}", index=index),
                    "html": _descriptor(f"html/{html_rel}", index=index),
                    "real_degraded": _descriptor(f"images/real_degraded/{real_rel}", index=index),
                },
                "page_id": page_id,
            }
        )
        writer.writerow(
            {
                "page_id": page_id,
                "category": category,
                "subcategory": subcategory,
                "gt_rel": gt_rel,
                "html_rel": html_rel,
                "clean_rel": clean_rel,
                "digital_rel": digital_rel,
                "real_rel": real_rel,
                "real_chain_label": real_label,
                "real_chain_cn": "publisher evidence",
                "paper_condition": "condition",
                "lighting_condition": "lighting",
                "capture_method": "capture",
                "page_info_image_path": clean_rel,
                "page_info_matches_expected": "true",
            }
        )
    return (
        {
            "dataset_id": "puredocbench-v1.0",
            "schema_version": "kernel_p_phase6_puredocbench_source_groups_v1",
            "source_group_count": len(groups),
            "source_groups": groups,
        },
        output.getvalue().encode(),
    )


def _verification() -> PureDocBenchAcquisitionVerification:
    return PureDocBenchAcquisitionVerification(
        corpus_file_count=7_384,
        corpus_size_bytes=37_597_189_853,
        source_group_count=1_475,
        archive_sha256="598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524",
        cleanup_complete=True,
    )


def _manifest() -> dict[str, object]:
    source_groups, release_manifest = _fixture_controls()
    return run_puredocbench_adapter_classifier_test_seam_v1(
        source_groups_payload=source_groups,
        release_manifest_bytes=release_manifest,
        acquisition=_verification(),
    )


def _objects(value: object) -> tuple[Mapping[str, object], ...]:
    assert isinstance(value, list)
    return tuple(cast("Mapping[str, object]", item) for item in cast("list[object]", value))


def test_policy_is_hash_pinned_and_preserves_authority_boundary() -> None:
    policy = load_puredocbench_adapter_classifier_policy_v1()

    assert policy.policy_sha256 == P6_Q01_PUREDOCBENCH_ADAPTER_CLASSIFIER_POLICY_SHA256
    assert (
        policy.source_case_ref_policy == "domain_separated_dataset_revision_and_page_id_sha256_v1"
    )
    assert policy.source_group_policy == "domain_separated_dataset_revision_and_page_id_sha256_v1"
    assert (
        policy.role_group_policy
        == "domain_separated_dataset_revision_category_subcategory_sha256_v1"
    )
    assert policy.expected_clean_count == 1_475
    assert policy.expected_real_degraded_count == 1_275
    assert policy.expected_screenshot_excluded_count == 200
    assert policy.expected_case_count == 2_750


def test_public_runtime_api_has_no_source_or_policy_injection() -> None:
    assert inspect.signature(subject.run_puredocbench_adapter_classifier_v1).parameters == {}
    assert set(inspect.signature(write_puredocbench_adapter_classifier_manifest_v1).parameters) == {
        "output_path"
    }


def test_track_classifier_excludes_digital_and_screenshot_inputs() -> None:
    assert classify_puredocbench_track_test_seam_v1(track="clean") == ("clean_candidate",)
    assert classify_puredocbench_track_test_seam_v1(track="digital_degraded") == (
        "digital_degraded_excluded",
    )
    assert classify_puredocbench_track_test_seam_v1(
        track="real_degraded", real_chain_label="screenshot_compressed"
    ) == ("screenshot_compressed_excluded",)
    assert classify_puredocbench_track_test_seam_v1(
        track="real_degraded", real_chain_label="phone_flat_indoor_normal_top"
    ) == ("real_degraded_candidate",)
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="unknown"):
        classify_puredocbench_track_test_seam_v1(
            track="real_degraded", real_chain_label="future_digital_only_label"
        )


def test_adapter_builds_deterministic_hash_only_clean_and_real_degraded_cases() -> None:
    first = _manifest()
    second = _manifest()
    serialized = json.dumps(first, sort_keys=True)

    assert first == second
    assert first["case_count"] == 2_750
    assert first["source_group_count"] == 1_475
    assert first["classification_counts"] == {
        "clean_candidate": 1_475,
        "digital_degraded_excluded": 1_475,
        "real_degraded_candidate": 1_275,
        "screenshot_compressed_excluded": 200,
    }
    assert first["provider_executed"] is False
    assert first["authority_granted"] is False
    assert first["ground_truth_content_persisted"] is False
    assert first["input_bytes_persisted"] is False
    assert first["public_artifact_allowed"] is False
    assert "page_0000" not in serialized
    assert "images/" not in serialized
    assert "ground_truth_text" not in serialized
    assert "provider_output" not in serialized
    cases = _objects(first["cases"])
    assert all(case["evaluation_role"] is None for case in cases)
    assert all(case["role_eligible"] is False for case in cases)


def test_track_siblings_share_source_role_and_truth_refs() -> None:
    manifest = _manifest()
    by_source: dict[str, list[Mapping[str, object]]] = {}
    for case in _objects(manifest["cases"]):
        by_source.setdefault(cast("str", case["source_group_ref"]), []).append(case)
    page_id = "01_category/08_subcategory/page_0200"
    expected_source_group_ref = _semantic_sha(
        {
            "kind": "source_group",
            "values": [
                "puredocbench-v1.0",
                "dbc6d20b49c7feba5aa43ba7a191dd56374943b6",
                page_id,
            ],
        }
    )
    paired = by_source[expected_source_group_ref]

    assert {cast("Mapping[str, object]", case["input"])["track"] for case in paired} == {
        "clean",
        "real_degraded",
    }
    assert len({case["role_group_ref"] for case in paired}) == 1
    assert len({case["source_case_ref"] for case in paired}) == 1
    assert len({case["source_group_ref"] for case in paired}) == 1
    assert paired[0]["source_case_ref"] != paired[0]["source_group_ref"]
    assert paired[0]["source_case_ref"] == _semantic_sha(
        {
            "kind": "source_case",
            "values": ["puredocbench-v1.0", "dbc6d20b49c7feba5aa43ba7a191dd56374943b6", page_id],
        }
    )
    assert paired[0]["source_group_ref"] == expected_source_group_ref
    assert (
        len({cast("Mapping[str, object]", case["ground_truth"])["sha256"] for case in paired}) == 1
    )


def test_release_path_or_group_drift_fails_closed() -> None:
    source_groups, release_manifest = _fixture_controls()
    tampered = copy.deepcopy(source_groups)
    groups = cast("list[dict[str, object]]", tampered["source_groups"])
    files = cast("dict[str, dict[str, object]]", groups[0]["files"])
    files["clean"]["path"] = "images/clean/wrong.png"

    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="path binding"):
        run_puredocbench_adapter_classifier_test_seam_v1(
            source_groups_payload=tampered,
            release_manifest_bytes=release_manifest,
            acquisition=_verification(),
        )


def test_manifest_rejects_role_authority_and_provider_overclaims() -> None:
    manifest = _manifest()
    cases = cast("list[dict[str, object]]", manifest["cases"])
    cases[0]["evaluation_role"] = "candidate"
    cases[0]["role_eligible"] = True
    manifest["authority_granted"] = True
    manifest["provider_executed"] = True

    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="overclaims"):
        validate_puredocbench_adapter_classifier_manifest_v1(manifest)


def test_manifest_rejects_resealed_summary_identity_and_sibling_drift() -> None:
    manifest = _manifest()

    summary_drift = copy.deepcopy(manifest)
    counts = cast("dict[str, object]", summary_drift["classification_counts"])
    counts["clean_candidate"] = 1_474
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="summary"):
        validate_puredocbench_adapter_classifier_manifest_v1(summary_drift)

    identity_drift = copy.deepcopy(manifest)
    cases = cast("list[dict[str, object]]", identity_drift["cases"])
    cases[0]["case_id"] = "0" * 64
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="derivation"):
        validate_puredocbench_adapter_classifier_manifest_v1(identity_drift)

    sibling_drift = copy.deepcopy(manifest)
    sibling_cases = cast("list[dict[str, object]]", sibling_drift["cases"])
    by_source: dict[str, list[dict[str, object]]] = {}
    for case in sibling_cases:
        by_source.setdefault(cast("str", case["source_group_ref"]), []).append(case)
    pair = next(items for items in by_source.values() if len(items) == 2)
    pair[0]["role_group_ref"] = "f" * 64
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="sibling"):
        validate_puredocbench_adapter_classifier_manifest_v1(sibling_drift)


def test_manifest_rejects_resealed_source_hash_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = _manifest()
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )
    cases = cast("list[dict[str, object]]", manifest["cases"])
    cases[0]["classifier_evidence_sha256"] = "0" * 64
    input_descriptor = cast("dict[str, object]", cases[0]["input"])
    input_descriptor["sha256"] = "1" * 64
    manifest["case_set_sha256"] = _semantic_sha(cases)
    unsigned = dict(manifest)
    unsigned.pop("manifest_sha256")
    manifest["manifest_sha256"] = _semantic_sha(unsigned)

    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="authoritative"):
        validate_puredocbench_adapter_classifier_manifest_v1(manifest)


def test_writer_refuses_existing_output_before_real_source_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "manifest.json"
    output.write_text("do not replace", encoding="utf-8")

    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("existing output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
    assert output.read_text(encoding="utf-8") == "do not replace"


def test_writer_refuses_source_and_control_plane_outputs_before_real_source_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("protected output roots must be rejected before source verification")

    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    protected_outputs = (
        Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT) / ".hf01-forbidden-output.json",
        Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT) / ".hf01-forbidden-output.json",
        subject.DATA01_REPOSITORY_ROOT / ".hf01-forbidden-output.json",
    )
    for output in protected_outputs:
        assert not output.exists()
        with pytest.raises(
            PureDocBenchAdapterClassifierValidationError, match="not safely creatable"
        ):
            write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
        assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows namespace aliases are platform-specific")
def test_writer_refuses_extended_path_alias_of_control_plane_before_real_source_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("extended protected output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    protected = subject.DATA01_REPOSITORY_ROOT.resolve() / ".hf03-forbidden-output.json"
    output = Path(f"\\\\?\\{protected}")

    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
    assert not protected.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows namespace aliases are platform-specific")
def test_writer_normalizes_unc_aliases_and_rejects_device_namespaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("unsafe namespace output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", Path(r"\\server\share\control"))
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(
            output_path=Path(r"\\?\UNC\server\share\control\manifest.json")
        )
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="device namespace"):
        write_puredocbench_adapter_classifier_manifest_v1(
            output_path=Path(r"\\.\PIPE\zephyr-puredocbench")
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows path aliases are platform-specific")
def test_writer_rejects_ambiguous_windows_components_before_real_source_scan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("ambiguous Windows output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    repository = subject.DATA01_REPOSITORY_ROOT.resolve()
    outputs = (
        Path(f"{repository} ") / ".hf04-forbidden-output.json",
        Path(f"{repository}...") / ".hf04-forbidden-output.json",
        tmp_path / "evidence" / "manifest.json:stream",
        tmp_path / "CON" / "manifest.json",
    )

    for output in outputs:
        with pytest.raises(PureDocBenchAdapterClassifierValidationError):
            write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
    assert not (repository / ".hf04-forbidden-output.json").exists()


def test_writer_uses_directory_identity_when_lexical_boundary_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("protected directory identity must reject before source verification")

    def lexical_boundary_unavailable(_path: Path, _root: Path) -> bool:
        return False

    monkeypatch.setattr(subject, "_path_is_within", lexical_boundary_unavailable)
    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", unexpected_source_scan)
    output = subject.DATA01_REPOSITORY_ROOT / ".hf04-identity-forbidden-output.json"

    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
    assert not output.exists()


def test_writer_publishes_without_rebuilding_or_overwriting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _manifest()
    output = tmp_path / "evidence" / "manifest.json"
    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(
        subject,
        "run_puredocbench_adapter_classifier_v1",
        lambda: manifest,
    )
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )

    assert write_puredocbench_adapter_classifier_manifest_v1(output_path=output) == manifest
    assert json.loads(output.read_text(encoding="utf-8")) == manifest
    assert list(output.parent.glob(".manifest.json.*.tmp")) == []
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)


def test_writer_cleanup_attempts_output_and_anchor_after_persistent_temp_unlink_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_unlink = cast("Callable[..., None]", getattr(subject, "_anchored_unlink"))
    original_close = cast("Callable[[object], None]", getattr(subject, "_close_publication_anchor"))
    anchor_closed = False

    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(
        subject,
        "run_puredocbench_adapter_classifier_v1",
        lambda: manifest,
    )
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )

    def fail_temp_unlink(anchor: object, *, name: str, path: Path) -> None:
        if path.suffix == ".tmp":
            raise PermissionError("injected persistent temporary unlink failure")
        original_unlink(anchor, name=name, path=path)

    def record_anchor_close(anchor: object) -> None:
        nonlocal anchor_closed
        anchor_closed = True
        original_close(anchor)

    monkeypatch.setattr(subject, "_anchored_unlink", fail_temp_unlink)
    monkeypatch.setattr(subject, "_close_publication_anchor", record_anchor_close)

    with pytest.raises(
        PureDocBenchAdapterClassifierValidationError,
        match="publication failed and cleanup was incomplete",
    ) as raised:
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)

    assert isinstance(raised.value.__cause__, PermissionError)
    assert anchor_closed is True
    assert not output.exists()
    assert list(output.parent.glob(".puredocbench-publication.*.guard")) == []
    temporary_outputs = list(output.parent.glob(".manifest.json.*.tmp"))
    assert len(temporary_outputs) == 1
    temporary_outputs[0].unlink()


def test_writer_reports_validated_output_as_committed_when_anchor_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_close = cast("Callable[[object], None]", getattr(subject, "_close_publication_anchor"))
    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", lambda: manifest)
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )

    def fail_after_anchor_close(anchor: object) -> None:
        original_close(anchor)
        raise PermissionError("injected post-commit anchor cleanup failure")

    monkeypatch.setattr(subject, "_close_publication_anchor", fail_after_anchor_close)

    with pytest.raises(PureDocBenchPublicationCommittedCleanupError) as raised:
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)

    assert raised.value.output_path == output
    assert raised.value.manifest_sha256 == manifest["manifest_sha256"]
    assert raised.value.cleanup_failures == ("publication anchor",)
    assert json.loads(output.read_text(encoding="utf-8")) == manifest
    assert (
        subject.verify_puredocbench_adapter_classifier_manifest_v1(manifest_path=output) == manifest
    )
    with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="not safely creatable"):
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
    output.unlink()


def test_writer_reports_indeterminate_state_when_failed_output_rollback_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _manifest()
    output = tmp_path / "evidence" / "manifest.json"
    original_unlink = cast("Callable[..., None]", getattr(subject, "_anchored_unlink"))
    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(subject, "run_puredocbench_adapter_classifier_v1", lambda: manifest)
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )

    def fail_persisted_readback(*_args: object, **_kwargs: object) -> bytes:
        raise PureDocBenchAdapterClassifierValidationError("injected persisted readback failure")

    def fail_output_rollback(anchor: object, *, name: str, path: Path) -> None:
        if path == output:
            raise PermissionError("injected published output rollback failure")
        original_unlink(anchor, name=name, path=path)

    monkeypatch.setattr(subject, "_read_anchored_regular_file", fail_persisted_readback)
    monkeypatch.setattr(subject, "_anchored_unlink", fail_output_rollback)

    with pytest.raises(PureDocBenchPublicationIndeterminateError) as raised:
        write_puredocbench_adapter_classifier_manifest_v1(output_path=output)

    assert raised.value.output_path == output
    assert raised.value.cleanup_failures == ("published output",)
    assert isinstance(raised.value.__cause__, PureDocBenchAdapterClassifierValidationError)
    assert output.exists()
    assert list(output.parent.glob(".puredocbench-publication.*.guard")) == []
    output.unlink()


def test_writer_prevents_or_rejects_parent_replacement_during_source_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _manifest()
    output = tmp_path / "publish" / "manifest.json"
    output.parent.mkdir()
    displaced_parent = tmp_path / "displaced-publish"
    replacement_blocked = False
    monkeypatch.setattr(subject, "DATA01_REPOSITORY_ROOT", tmp_path / "control-plane")
    monkeypatch.setattr(
        subject,
        "_EXPECTED_AUTHORITATIVE_CASE_SET_SHA256",
        manifest["case_set_sha256"],
    )

    def replace_parent_during_scan() -> dict[str, object]:
        nonlocal replacement_blocked
        try:
            output.parent.rename(displaced_parent)
        except PermissionError:
            replacement_blocked = True
        else:
            output.parent.mkdir()
        return manifest

    monkeypatch.setattr(
        subject,
        "run_puredocbench_adapter_classifier_v1",
        replace_parent_during_scan,
    )

    if os.name == "nt":
        assert write_puredocbench_adapter_classifier_manifest_v1(output_path=output) == manifest
        assert replacement_blocked is True
        assert output.exists()
        assert not displaced_parent.exists()
    else:
        with pytest.raises(PureDocBenchAdapterClassifierValidationError, match="identity changed"):
            write_puredocbench_adapter_classifier_manifest_v1(output_path=output)
        assert replacement_blocked is False
        assert not output.exists()
        assert not (displaced_parent / output.name).exists()


@pytest.mark.auth_local_real
def test_real_puredocbench_adapter_classifier_reconstructs_accepted_corpus() -> None:
    if not Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT).is_dir():
        pytest.skip("accepted PureDocBench corpus is unavailable")

    manifest = subject.run_puredocbench_adapter_classifier_v1()

    assert manifest["case_count"] == 2_750
    assert manifest["source_group_count"] == 1_475
    assert manifest["classification_counts"] == {
        "clean_candidate": 1_475,
        "digital_degraded_excluded": 1_475,
        "real_degraded_candidate": 1_275,
        "screenshot_compressed_excluded": 200,
    }
    assert manifest["provider_executed"] is False
    assert manifest["authority_granted"] is False

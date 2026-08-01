from __future__ import annotations

import hashlib
import inspect
import json
import os
import zipfile
from dataclasses import replace
from pathlib import Path
from typing import Callable, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition as acquisition
from zephyr_ingest.testing import (
    kernel_p_phase6_historical_newspapers_gt_adapter_classifier as adapter_classifier,
)
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition import (
    HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
    HistoricalNewspapersRuntimeBinding,
    HistoricalNewspapersSourceBinding,
    acquire_historical_newspapers_gt_v1,
    load_historical_newspapers_gt_source_binding_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_adapter_classifier import (
    HISTORICAL_NEWSPAPERS_GT_POLICY_PATH,
    HistoricalNewspapersAdapterClassifierPolicyV2,
    HistoricalNewspapersAdapterClassifierValidationError,
    load_historical_newspapers_gt_adapter_classifier_policy_v2,
    run_historical_newspapers_gt_adapter_classifier_v2,
    verify_historical_newspapers_gt_adapter_classifier_manifest_v2,
    write_historical_newspapers_gt_adapter_classifier_manifest_v2,
)


@pytest.fixture(autouse=True)
def external_runtime_test_boundary(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        acquisition,
        "DATA01_REPOSITORY_ROOT",
        tmp_path / "repository-root-sentinel",
    )


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )


def _page_xml(*, pair_id: str, truth: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2010-03-19">'
        "<Metadata><Creator>Independent ground-truth editor</Creator></Metadata>"
        f'<Page imageFilename="{pair_id}.tif" imageHeight="10" imageWidth="10">'
        '<ReadingOrder><OrderedGroup id="g1">'
        '<RegionRefIndexed index="0" regionRef="r1"/>'
        "</OrderedGroup></ReadingOrder>"
        '<TextRegion id="r1"><TextEquiv>'
        f"<Unicode>{truth}</Unicode>"
        "</TextEquiv></TextRegion></Page></PcGts>"
    ).encode()


def _ordered_structured_page_xml(*, pair_id: str, reverse_serialization: bool) -> bytes:
    regions = [
        '<TextRegion id="r1" type="paragraph">'
        "<TextEquiv><Unicode>First</Unicode></TextEquiv></TextRegion>",
        '<TextRegion id="r2" type="paragraph">'
        "<TextEquiv><Unicode>Second</Unicode></TextEquiv></TextRegion>",
        '<TextRegion id="r3" type="header">'
        "<TextEquiv><Unicode>Header</Unicode></TextEquiv></TextRegion>",
    ]
    if reverse_serialization:
        regions[0], regions[1] = regions[1], regions[0]
    indexed_refs = [
        '<RegionRefIndexed index="1" regionRef="r2"/>',
        '<RegionRefIndexed index="0" regionRef="r1"/>',
    ]
    if reverse_serialization:
        indexed_refs.reverse()
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2010-03-19">'
        f'<Page imageFilename="{pair_id}.tif" imageHeight="10" imageWidth="10">'
        '<ReadingOrder><OrderedGroup id="root">'
        + "".join(indexed_refs)
        + "</OrderedGroup></ReadingOrder>"
        + "".join(regions)
        + "</Page></PcGts>"
    ).encode()


def _unordered_structured_page_xml(*, pair_id: str, reverse_children: bool) -> bytes:
    children = [
        '<RegionRef regionRef="r2"/>',
        '<OrderedGroup id="nested"><RegionRefIndexed index="0" regionRef="r1"/></OrderedGroup>',
    ]
    if reverse_children:
        children.reverse()
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2010-03-19">'
        f'<Page imageFilename="{pair_id}.tif" imageHeight="10" imageWidth="10">'
        '<ReadingOrder><UnorderedGroup id="root">'
        + "".join(children)
        + "</UnorderedGroup></ReadingOrder>"
        '<TextRegion id="r2" type="paragraph">'
        "<TextEquiv><Unicode>Second</Unicode></TextEquiv></TextRegion>"
        '<TextRegion id="r1" type="paragraph">'
        "<TextEquiv><Unicode>First</Unicode></TextEquiv></TextRegion>"
        '<TextRegion id="r3" type="page-number">'
        "<TextEquiv><Unicode>1</Unicode></TextEquiv></TextRegion>"
        "</Page></PcGts>"
    ).encode()


def _write_archive(path: Path, *, members: dict[str, bytes]) -> tuple[int, str, str]:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in sorted(members.items()):
            archive.writestr(name, content)
    content = path.read_bytes()
    return (
        len(content),
        hashlib.md5(content, usedforsecurity=False).hexdigest(),
        hashlib.sha256(content).hexdigest(),
    )


def _hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _synthetic_dataset(
    tmp_path: Path,
    *,
    case_count: int = 3,
    xml_factory: Callable[[int], bytes] | None = None,
) -> tuple[
    HistoricalNewspapersSourceBinding,
    HistoricalNewspapersAdapterClassifierPolicyV2,
    Path,
]:
    quarantine = tmp_path / "quarantine"
    destination = tmp_path / "promoted"
    quarantine.mkdir(parents=True)
    image_members = {
        f"{index:08d}.tif": f"TIFF synthetic page {index}".encode()
        for index in range(1, case_count + 1)
    }
    xml_members = {
        f"pc-{index:08d}.xml": (
            xml_factory(index)
            if xml_factory is not None
            else _page_xml(
                pair_id=f"{index:08d}",
                truth=f"Ground truth page {index}",
            )
        )
        for index in range(1, case_count + 1)
    }
    image_size, image_md5, image_sha256 = _write_archive(
        quarantine / "img_full.zip",
        members=image_members,
    )
    xml_size, xml_md5, xml_sha256 = _write_archive(
        quarantine / "gt_page.zip",
        members=xml_members,
    )
    original = load_historical_newspapers_gt_source_binding_v1()
    archives = tuple(
        replace(
            archive,
            expected_size_bytes=image_size,
            expected_md5=image_md5,
            expected_sha256=image_sha256,
            expected_member_count=case_count,
            archive_limits=replace(
                archive.archive_limits,
                max_member_count=case_count,
            ),
        )
        if archive.archive_kind == "page_images"
        else replace(
            archive,
            expected_size_bytes=xml_size,
            expected_md5=xml_md5,
            expected_sha256=xml_sha256,
            expected_member_count=case_count,
            archive_limits=replace(
                archive.archive_limits,
                max_member_count=case_count,
            ),
        )
        for archive in original.archives
    )
    binding = replace(
        original,
        expected_page_count=case_count,
        runtime=HistoricalNewspapersRuntimeBinding(
            quarantine_path=str(quarantine),
            promoted_path=str(destination),
        ),
        archives=archives,
    )
    acquire_historical_newspapers_gt_v1(
        binding,
        quarantine=quarantine,
        destination=destination,
    )
    original_policy = load_historical_newspapers_gt_adapter_classifier_policy_v2()
    source_controls = {
        "acquisition_manifest_sha256": _hash(destination / "acquisition_manifest.json"),
        "file_manifest_sha256": _hash(destination / "file_manifest.json"),
        "pairing_manifest_sha256": _hash(destination / "pairing_manifest.json"),
        "source_binding_sha256": _hash(HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH),
        "source_receipt_sha256": _hash(destination / "source_receipt.json"),
    }
    policy = replace(
        original_policy,
        expected_page_count=case_count,
        source_controls=tuple(sorted(source_controls.items())),
    )
    return binding, policy, destination


def _install_synthetic_authority(
    monkeypatch: pytest.MonkeyPatch,
    *,
    binding: HistoricalNewspapersSourceBinding,
    policy: HistoricalNewspapersAdapterClassifierPolicyV2,
) -> None:
    def parse_binding(_raw: bytes) -> HistoricalNewspapersSourceBinding:
        return binding

    monkeypatch.setattr(
        adapter_classifier,
        "load_historical_newspapers_gt_adapter_classifier_policy_v2",
        lambda: policy,
    )
    monkeypatch.setattr(
        adapter_classifier,
        "parse_historical_newspapers_gt_source_binding_bytes_v1",
        parse_binding,
    )


def _reseal_manifest(payload: dict[str, object]) -> None:
    cases = cast("list[dict[str, object]]", payload["cases"])
    payload["case_set_sha256"] = hashlib.sha256(_canonical_json_bytes(cases)).hexdigest()
    payload.pop("manifest_sha256", None)
    payload["manifest_sha256"] = hashlib.sha256(_canonical_json_bytes(payload)).hexdigest()


def test_policy_freezes_provider_independent_fail_closed_boundaries() -> None:
    policy = load_historical_newspapers_gt_adapter_classifier_policy_v2()

    assert policy.expected_page_count == 50
    assert policy.policy_sha256 == (
        "98d3c676f03be33d71d49e05dd9c2bf8dab2a47ab19c35e5d53797ee88cc2ceb"
    )
    assert "degraded_slice_authority_not_claimed" in policy.nonclaims
    assert "role_membership_authority_not_claimed" in policy.nonclaims


def test_policy_rejects_page_random_split_and_provider_derived_classification(
    tmp_path: Path,
) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(HISTORICAL_NEWSPAPERS_GT_POLICY_PATH.read_bytes()),
    )
    role = cast("dict[str, object]", payload["role_isolation"])
    role["page_level_random_split_allowed"] = True
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="role isolation",
    ):
        load_historical_newspapers_gt_adapter_classifier_policy_v2(path)

    payload = cast(
        "dict[str, object]",
        json.loads(HISTORICAL_NEWSPAPERS_GT_POLICY_PATH.read_bytes()),
    )
    classifier = cast("dict[str, object]", payload["classifier"])
    classifier["forbidden_inputs"] = ["provider_output"]
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="forbidden input",
    ):
        load_historical_newspapers_gt_adapter_classifier_policy_v2(path)


def test_public_runtime_api_has_no_policy_or_binding_injection_surface() -> None:
    assert tuple(
        inspect.signature(run_historical_newspapers_gt_adapter_classifier_v2).parameters
    ) == ("source_root",)
    assert tuple(
        inspect.signature(write_historical_newspapers_gt_adapter_classifier_manifest_v2).parameters
    ) == ("source_root", "output_path")
    assert tuple(
        inspect.signature(verify_historical_newspapers_gt_adapter_classifier_manifest_v2).parameters
    ) == ("source_root", "manifest_path")


def test_ordered_page_truth_uses_indexes_and_accounts_for_unreferenced_regions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    first_binding, first_policy, first_root = _synthetic_dataset(
        tmp_path / "first",
        case_count=1,
        xml_factory=lambda index: _ordered_structured_page_xml(
            pair_id=f"{index:08d}",
            reverse_serialization=False,
        ),
    )
    _install_synthetic_authority(
        monkeypatch,
        binding=first_binding,
        policy=first_policy,
    )
    first = run_historical_newspapers_gt_adapter_classifier_v2(source_root=first_root)
    second_binding, second_policy, second_root = _synthetic_dataset(
        tmp_path / "second",
        case_count=1,
        xml_factory=lambda index: _ordered_structured_page_xml(
            pair_id=f"{index:08d}",
            reverse_serialization=True,
        ),
    )
    _install_synthetic_authority(
        monkeypatch,
        binding=second_binding,
        policy=second_policy,
    )
    second = run_historical_newspapers_gt_adapter_classifier_v2(source_root=second_root)
    first_case = cast("list[dict[str, object]]", first["cases"])[0]
    second_case = cast("list[dict[str, object]]", second["cases"])[0]

    assert first_case["ground_truth_sha256"] == second_case["ground_truth_sha256"]
    assert first_case["source_pairing_truth_sha256"] != second_case["source_pairing_truth_sha256"]
    assert first_case["reading_order_root_kind"] == "ordered"
    assert first_case["reading_order_ref_count"] == 2
    assert first_case["text_region_count"] == 3
    assert first_case["unreferenced_region_count"] == 1
    assert first_case["unreferenced_region_types"] == {"header": 1}


def test_unordered_page_truth_does_not_invent_child_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    first_binding, first_policy, first_root = _synthetic_dataset(
        tmp_path / "first",
        case_count=1,
        xml_factory=lambda index: _unordered_structured_page_xml(
            pair_id=f"{index:08d}",
            reverse_children=False,
        ),
    )
    _install_synthetic_authority(
        monkeypatch,
        binding=first_binding,
        policy=first_policy,
    )
    first = run_historical_newspapers_gt_adapter_classifier_v2(source_root=first_root)
    second_binding, second_policy, second_root = _synthetic_dataset(
        tmp_path / "second",
        case_count=1,
        xml_factory=lambda index: _unordered_structured_page_xml(
            pair_id=f"{index:08d}",
            reverse_children=True,
        ),
    )
    _install_synthetic_authority(
        monkeypatch,
        binding=second_binding,
        policy=second_policy,
    )
    second = run_historical_newspapers_gt_adapter_classifier_v2(source_root=second_root)
    first_case = cast("list[dict[str, object]]", first["cases"])[0]
    second_case = cast("list[dict[str, object]]", second["cases"])[0]

    assert first_case["ground_truth_sha256"] == second_case["ground_truth_sha256"]
    assert first_case["reading_order_root_kind"] == "unordered"
    assert first_case["unreferenced_region_types"] == {"page-number": 1}


def test_adapter_builds_deterministic_hash_only_scan_inventory(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)

    first = run_historical_newspapers_gt_adapter_classifier_v2(
        source_root=source_root,
    )
    second = run_historical_newspapers_gt_adapter_classifier_v2(
        source_root=source_root,
    )

    assert first == second
    assert first["case_count"] == 3
    assert first["classifications"] == {
        "degraded": {
            "classification_status": "blocked_missing_independent_condition_evidence",
            "positive_count": 0,
            "unclassified_count": 3,
        },
        "scan": {
            "classification_status": "positive_for_all_verified_pairs",
            "evidence_kind": "source_acquisition_metadata",
            "positive_count": 3,
            "unclassified_count": 0,
        },
    }
    assert first["role_assignment"] == {
        "assigned_case_count": 0,
        "assignment_status": "blocked_missing_document_group_identity",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "unassigned_case_count": 3,
    }
    assert first["page_truth_summary"] == {
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "ordered_root_page_count": 3,
        "reading_order_ref_count": 3,
        "text_region_count": 3,
        "unreferenced_region_count": 0,
        "unreferenced_region_types": {},
        "unordered_root_page_count": 0,
    }
    serialized = _canonical_json_bytes(first).decode("utf-8")
    assert "Ground truth page" not in serialized
    assert str(source_root) not in serialized
    assert "provider_output" not in serialized


def test_adapter_reads_each_authoritative_control_and_case_file_once(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path, case_count=2)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)
    expected_binding_bytes = HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH.read_bytes()
    parsed_binding_bytes: list[bytes] = []

    def parse_binding(raw: bytes) -> HistoricalNewspapersSourceBinding:
        parsed_binding_bytes.append(raw)
        return binding

    monkeypatch.setattr(
        adapter_classifier,
        "parse_historical_newspapers_gt_source_binding_bytes_v1",
        parse_binding,
    )
    original = cast(
        "Callable[..., object]",
        getattr(adapter_classifier, "_read_file_snapshot"),
    )
    reads: dict[Path, int] = {}

    def tracked(path: Path, *, maximum: int) -> object:
        resolved = path.resolve()
        reads[resolved] = reads.get(resolved, 0) + 1
        return original(path, maximum=maximum)

    monkeypatch.setattr(adapter_classifier, "_read_file_snapshot", tracked)

    run_historical_newspapers_gt_adapter_classifier_v2(source_root=source_root)

    expected_paths = {HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH.resolve()}
    expected_paths.update(
        (source_root / file_name).resolve()
        for file_name in (
            "acquisition_manifest.json",
            "file_manifest.json",
            "pairing_manifest.json",
            "source_receipt.json",
        )
    )
    expected_paths.update(path.resolve() for path in (source_root / "images").glob("*.tif"))
    expected_paths.update(path.resolve() for path in (source_root / "page_xml").glob("*.xml"))
    assert reads == dict.fromkeys(expected_paths, 1)
    assert parsed_binding_bytes == [expected_binding_bytes]


def test_missing_source_root_uses_adapter_validation_error(tmp_path: Path) -> None:
    missing = tmp_path / "missing-source"

    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="source root is unavailable",
    ) as raised:
        run_historical_newspapers_gt_adapter_classifier_v2(source_root=missing)

    assert str(missing) not in str(raised.value)


def test_invalid_ordered_reading_order_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(
        tmp_path,
        case_count=1,
        xml_factory=lambda index: _ordered_structured_page_xml(
            pair_id=f"{index:08d}",
            reverse_serialization=False,
        ).replace(b'index="1"', b'index="0"'),
    )
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)

    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="index is invalid or duplicated",
    ):
        run_historical_newspapers_gt_adapter_classifier_v2(source_root=source_root)


def test_cases_are_scan_only_and_reference_no_role_or_source_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)
    manifest = run_historical_newspapers_gt_adapter_classifier_v2(
        source_root=source_root,
    )
    cases = cast("list[dict[str, object]]", manifest["cases"])

    assert len({case["case_id"] for case in cases}) == 3
    assert all(case["slice_ids"] == ["scan"] for case in cases)
    assert all(case["evaluation_role"] is None for case in cases)
    assert all(case["degraded_classification"] == "unclassified" for case in cases)
    assert all(str(case["source_case_ref"]).startswith("pair:") for case in cases)
    assert all("\\" not in str(case["source_case_ref"]) for case in cases)
    assert all("/" not in str(case["source_case_ref"]) for case in cases)


def test_writer_round_trips_and_rejects_source_contamination(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)
    output = tmp_path / "evidence" / "adapter_classifier_manifest.json"

    written = write_historical_newspapers_gt_adapter_classifier_manifest_v2(
        source_root=source_root,
        output_path=output,
    )
    verified = verify_historical_newspapers_gt_adapter_classifier_manifest_v2(
        source_root=source_root,
        manifest_path=output,
    )

    assert written == verified
    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="must not contaminate",
    ):
        write_historical_newspapers_gt_adapter_classifier_manifest_v2(
            source_root=source_root,
            output_path=source_root / "adapter_classifier_manifest.json",
        )


def test_source_or_manifest_tamper_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)
    output = tmp_path / "evidence.json"
    write_historical_newspapers_gt_adapter_classifier_manifest_v2(
        source_root=source_root,
        output_path=output,
    )
    payload = cast("dict[str, object]", json.loads(output.read_bytes()))
    cases = cast("list[dict[str, object]]", payload["cases"])
    cases[0]["source_case_ref"] = "pair:forged"
    _reseal_manifest(payload)
    output.write_bytes(_canonical_json_bytes(payload))

    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="source reconstruction",
    ):
        verify_historical_newspapers_gt_adapter_classifier_manifest_v2(
            source_root=source_root,
            manifest_path=output,
        )

    image = next((source_root / "images").iterdir())
    image.write_bytes(b"tampered")
    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="failed acquisition verification",
    ):
        run_historical_newspapers_gt_adapter_classifier_v2(
            source_root=source_root,
        )


def test_source_control_reseal_cannot_override_policy_binding(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    binding, policy, source_root = _synthetic_dataset(tmp_path)
    _install_synthetic_authority(monkeypatch, binding=binding, policy=policy)
    acquisition_path = source_root / "acquisition_manifest.json"
    acquisition_payload = cast(
        "dict[str, object]",
        json.loads(acquisition_path.read_bytes()),
    )
    acquisition_payload["provider_execution"] = True
    acquisition_path.write_bytes(_canonical_json_bytes(acquisition_payload))
    file_manifest_path = source_root / "file_manifest.json"
    file_manifest = cast("dict[str, object]", json.loads(file_manifest_path.read_bytes()))
    files = cast("list[dict[str, object]]", file_manifest["files"])
    acquisition_entry = next(
        entry for entry in files if entry["path"] == "acquisition_manifest.json"
    )
    acquisition_entry["size"] = acquisition_path.stat().st_size
    acquisition_entry["sha256"] = _hash(acquisition_path)
    file_manifest_path.write_bytes(_canonical_json_bytes(file_manifest))

    with pytest.raises(
        HistoricalNewspapersAdapterClassifierValidationError,
        match="failed acquisition verification",
    ):
        run_historical_newspapers_gt_adapter_classifier_v2(
            source_root=source_root,
        )


@pytest.mark.auth_local_real
def test_real_historical_newspapers_adapter_classifier_revalidates(
    tmp_path: Path,
) -> None:
    root = os.environ.get("ZEPHYR_P6_Q01_HISTORICAL_NEWSPAPERS_GT_ROOT")
    if root is None:
        pytest.skip("real Historical Newspapers adapter proof requires explicit opt-in")
    output = tmp_path / "historical-newspapers-adapter-classifier.json"

    manifest = write_historical_newspapers_gt_adapter_classifier_manifest_v2(
        source_root=Path(root),
        output_path=output,
    )

    assert manifest["case_count"] == 50
    assert manifest["case_set_sha256"] == (
        "e5eace0986f9e85e62d4b8cf4e7f8071402ada0ebbb5078fb792876990e78150"
    )
    assert manifest["manifest_sha256"] == (
        "e1a730280bbdc7f60e9fcdec84ad89db0f82c6aac48e2844edf7518d9461f62b"
    )
    classifications = cast("dict[str, dict[str, object]]", manifest["classifications"])
    assert classifications["scan"]["positive_count"] == 50
    assert classifications["degraded"]["unclassified_count"] == 50
    role = cast("dict[str, object]", manifest["role_assignment"])
    assert role["assignment_status"] == "blocked_missing_document_group_identity"
    assert role["assigned_case_count"] == 0
    assert manifest["page_truth_summary"] == {
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "ordered_root_page_count": 5,
        "reading_order_ref_count": 2417,
        "text_region_count": 2458,
        "unreferenced_region_count": 41,
        "unreferenced_region_types": {
            "caption": 8,
            "header": 15,
            "page-number": 18,
        },
        "unordered_root_page_count": 45,
    }

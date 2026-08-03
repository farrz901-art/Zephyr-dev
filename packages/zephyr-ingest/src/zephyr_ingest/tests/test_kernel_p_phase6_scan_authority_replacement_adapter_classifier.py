from __future__ import annotations

import copy
import hashlib
import inspect
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import (
    kernel_p_phase6_scan_authority_replacement_adapter_classifier as adapter_classifier,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_acquisition import (
    ScanAuthorityReplacementAcquisitionResult,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_adapter_classifier import (
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID,
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH,
    P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256,
    ScanAuthorityReplacementAdapterClassifierPolicyV1,
    ScanAuthorityReplacementAdapterClassifierValidationError,
    load_scan_authority_replacement_adapter_classifier_policy_v1,
    run_scan_authority_replacement_adapter_classifier_v1,
    validate_scan_authority_replacement_adapter_classifier_manifest_v1,
    verify_scan_authority_replacement_adapter_classifier_manifest_v1,
    write_scan_authority_replacement_adapter_classifier_manifest_v1,
)

_NONCLAIMS = (
    "degraded_slice_authority_not_claimed",
    "clean_slice_authority_not_claimed",
    "language_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


def _json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _manifest_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )


def _write_json(path: Path, value: object) -> str:
    data = _json_bytes(value)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def _content_page_xml(
    *,
    page_id: str,
    image_ref: str | None = None,
    invalid_index: bool = False,
    forbidden_doctype: bool = False,
) -> bytes:
    first_index = "1" if invalid_index else "0"
    prefix = '<!DOCTYPE PcGts [<!ENTITY xxe "forbidden">]>' if forbidden_doctype else ""
    expected_image = image_ref or f"OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    return (
        f'''<?xml version="1.0" encoding="UTF-8"?>
{prefix}<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page imageFilename="{expected_image}" imageWidth="100" imageHeight="200" type="content">
    <ReadingOrder><OrderedGroup id="order">
      <RegionRefIndexed regionRef="r2" index="1"/>
      <RegionRefIndexed regionRef="r1" index="{first_index}"/>
      <RegionRefIndexed regionRef="r4" index="2"/>
      <RegionRefIndexed regionRef="r5" index="3"/>
    </OrderedGroup></ReadingOrder>
    <TextRegion id="r1" type="paragraph">
      <TextEquiv><Unicode>Alpha {page_id}</Unicode></TextEquiv>
    </TextRegion>
    <TextRegion id="r2" type="paragraph">
      <TextEquiv><Unicode>Beta {page_id}</Unicode></TextEquiv>
    </TextRegion>
    <TextRegion id="r3" type="header">
      <TextEquiv><Unicode>Unreferenced</Unicode></TextEquiv>
    </TextRegion>
    <TextRegion id="r4" type="catch-word">
      <TextEquiv><Unicode></Unicode></TextEquiv>
    </TextRegion>
    <TableRegion id="table1">
      <TextRegion id="r5" type="table">
        <TextEquiv><Unicode>Nested table text</Unicode></TextEquiv>
      </TextRegion>
    </TableRegion>
  </Page>
</PcGts>
'''
    ).encode()


def _utf16_entity_page_xml(*, page_id: str) -> bytes:
    return f"""<?xml version="1.0" encoding="UTF-16"?>
<!DOCTYPE PcGts [<!ENTITY injected "expanded">]>
<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page
    imageFilename="OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    imageWidth="100"
    imageHeight="200"
    type="content"
  >
    <ReadingOrder><OrderedGroup id="order">
      <RegionRefIndexed regionRef="r1" index="0"/>
    </OrderedGroup></ReadingOrder>
    <TextRegion id="r1" type="paragraph">
      <TextEquiv><Unicode>&injected;</Unicode></TextEquiv>
    </TextRegion>
  </Page>
</PcGts>
""".encode("utf-16")


def _blank_page_xml(*, page_id: str) -> bytes:
    return (
        f"""<?xml version="1.0" encoding="UTF-8"?>
<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page
    imageFilename="OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    imageWidth="80"
    imageHeight="120"
    type="blank"
  />
</PcGts>
"""
    ).encode()


def _unordered_content_page_xml(*, page_id: str) -> bytes:
    return (
        f"""<?xml version="1.0" encoding="UTF-8"?>
<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page
    imageFilename="OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    imageWidth="80"
    imageHeight="120"
    type="content"
  >
    <TextRegion id="r1" type="paragraph">
      <TextEquiv><Unicode>Structured but unordered</Unicode></TextEquiv>
    </TextRegion>
  </Page>
</PcGts>
"""
    ).encode()


def _no_text_truth_page_xml(*, page_id: str) -> bytes:
    return (
        f"""<?xml version="1.0" encoding="UTF-8"?>
<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page
    imageFilename="OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    imageWidth="80"
    imageHeight="120"
    type="table-of-contents"
  />
</PcGts>
"""
    ).encode()


def _line_level_truth_page_xml(*, page_id: str) -> bytes:
    return (
        f"""<?xml version="1.0" encoding="UTF-8"?>
<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2019-07-15">
  <Page
    imageFilename="OCR-D-IMG/OCR-D-IMG_{page_id}.tif"
    imageWidth="80"
    imageHeight="120"
    type="content"
  >
    <ReadingOrder><OrderedGroup id="order">
      <RegionRefIndexed regionRef="r1" index="0"/>
    </OrderedGroup></ReadingOrder>
    <TextRegion id="r1" type="paragraph">
      <TextLine id="line1"><TextEquiv><Unicode>Line one</Unicode></TextEquiv></TextLine>
      <TextLine id="line2"><TextEquiv><Unicode>Line two</Unicode></TextEquiv></TextLine>
    </TextRegion>
  </Page>
</PcGts>
"""
    ).encode()


def _synthetic_acquisition(
    root: Path,
    *,
    first_xml: bytes | None = None,
    mismatched_work_groups: bool = False,
) -> tuple[
    ScanAuthorityReplacementAdapterClassifierPolicyV1, ScanAuthorityReplacementAcquisitionResult
]:
    source = root.resolve()
    corpus = source / "corpus"
    evidence = source / "evidence"
    corpus.mkdir(parents=True)
    evidence.mkdir()
    pair_facts = (
        ("work-a", "00000001", first_xml or _content_page_xml(page_id="00000001")),
        ("work-a", "00000002", _content_page_xml(page_id="00000002")),
        ("work-b", "00000003", _blank_page_xml(page_id="00000003")),
    )
    corpus_rows: list[dict[str, object]] = []
    pairs: list[dict[str, object]] = []
    for work, page, xml_bytes in pair_facts:
        image_path = f"{work}/OCR-D-IMG/OCR-D-IMG_{page}.tif"
        xml_path = f"{work}/OCR-D-GT-PAGE_{page}.xml"
        image_bytes = f"TIFF-{work}-{page}".encode()
        for relative, data in ((image_path, image_bytes), (xml_path, xml_bytes)):
            path = corpus.joinpath(*relative.split("/"))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            corpus_rows.append(
                {
                    "path": relative,
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "size_bytes": len(data),
                }
            )
        pairs.append(
            {
                "image_path": image_path,
                "page_id": page,
                "page_xml_path": xml_path,
                "work_group": work,
            }
        )
    corpus_rows.sort(key=lambda item: cast("str", item["path"]))
    pairs.sort(key=lambda item: (cast("str", item["work_group"]), cast("str", item["page_id"])))
    corpus_hash = _write_json(
        evidence / "corpus_file_manifest.json",
        {
            "dataset_id": "ocr-d-gt-vd-sbb",
            "file_count": len(corpus_rows),
            "files": corpus_rows,
            "schema_version": "kernel_p_phase6_scan_authority_replacement_corpus_files_v1",
        },
    )
    pair_hash = _write_json(
        evidence / "page_pair_manifest.json",
        {
            "dataset_id": "ocr-d-gt-vd-sbb",
            "page_pair_count": len(pairs),
            "pairs": pairs,
            "schema_version": "kernel_p_phase6_scan_authority_replacement_page_pairs_v1",
        },
    )
    work_b_pages = ["00000002", "00000003"] if mismatched_work_groups else ["00000003"]
    work_groups = [
        {
            "alias_applied": False,
            "corpus_directory": "work-a",
            "page_count": 2,
            "page_ids": ["00000001", "00000002"],
            "ppn": "PPN-A",
            "source_directory": "work-a",
            "source_url": "https://example.invalid/work-a",
        },
        {
            "alias_applied": False,
            "corpus_directory": "work-b",
            "page_count": len(work_b_pages),
            "page_ids": work_b_pages,
            "ppn": "PPN-B",
            "source_directory": "work-b",
            "source_url": "https://example.invalid/work-b",
        },
    ]
    work_hash = _write_json(
        evidence / "work_group_manifest.json",
        {
            "alias_reconciliation": {
                "corpus_directory": "none",
                "source_directory": "none",
                "status": "not_required",
            },
            "dataset_id": "ocr-d-gt-vd-sbb",
            "schema_version": "kernel_p_phase6_scan_authority_replacement_work_groups_v1",
            "work_group_count": len(work_groups),
            "work_groups": work_groups,
        },
    )
    archive_hash = _write_json(evidence / "archive_inspection.json", {"fixture": True})
    receipt_hash = _write_json(evidence / "source_receipt.json", {"fixture": True})
    evidence_hashes = {
        "archive_inspection.json": archive_hash,
        "corpus_file_manifest.json": corpus_hash,
        "page_pair_manifest.json": pair_hash,
        "source_receipt.json": receipt_hash,
        "work_group_manifest.json": work_hash,
    }
    acquisition_hash = _write_json(
        source / "acquisition_manifest.json",
        {
            "archive_runtime_relative_path": "quarantine/fixture/archive.verified",
            "archive_sha256": "0" * 64,
            "archive_size_bytes": 1,
            "corpus_file_count": 6,
            "dataset_id": "ocr-d-gt-vd-sbb",
            "evidence_sha256": evidence_hashes,
            "gate_id": "fixture",
            "nonclaims": ["fixture"],
            "page_pair_count": 3,
            "record_id": 1,
            "retrieved_at": "2026-08-03T00:00:00Z",
            "schema_version": "fixture",
            "selector_file_sha256": "1" * 64,
            "selector_semantic_sha256": "2" * 64,
            "work_group_count": 2,
        },
    )
    controls = {
        "acquisition_manifest_sha256": acquisition_hash,
        "archive_inspection_sha256": archive_hash,
        "corpus_file_manifest_sha256": corpus_hash,
        "page_pair_manifest_sha256": pair_hash,
        "source_receipt_sha256": receipt_hash,
        "work_group_manifest_sha256": work_hash,
    }
    policy = ScanAuthorityReplacementAdapterClassifierPolicyV1(
        policy_sha256="3" * 64,
        expected_page_count=3,
        expected_work_group_count=2,
        source_controls=tuple(sorted(controls.items())),
        nonclaims=_NONCLAIMS,
    )
    verification = ScanAuthorityReplacementAcquisitionResult(
        destination=source,
        verified_archive_path=source.parent / "fixture.verified",
        corpus_file_count=6,
        page_pair_count=3,
        work_group_count=2,
        acquisition_manifest_sha256=acquisition_hash,
    )
    return policy, verification


def _install_synthetic_authority(
    monkeypatch: pytest.MonkeyPatch,
    *,
    policy: ScanAuthorityReplacementAdapterClassifierPolicyV1,
    verification: ScanAuthorityReplacementAcquisitionResult,
) -> None:
    def load_policy() -> ScanAuthorityReplacementAdapterClassifierPolicyV1:
        return policy

    def verify(_root: Path) -> ScanAuthorityReplacementAcquisitionResult:
        return verification

    monkeypatch.setattr(
        adapter_classifier,
        "load_scan_authority_replacement_adapter_classifier_policy_v1",
        load_policy,
    )
    monkeypatch.setattr(
        adapter_classifier,
        "verify_scan_authority_replacement_acquisition_v1",
        verify,
    )


def test_checked_in_policy_is_fixed_and_role_safe() -> None:
    policy = load_scan_authority_replacement_adapter_classifier_policy_v1()

    assert P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH.is_file()
    assert (
        hashlib.sha256(
            P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_PATH.read_bytes()
        ).hexdigest()
        == P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_POLICY_SHA256
    )
    assert policy.expected_page_count == 348
    assert policy.expected_work_group_count == 67
    assert (
        policy.expected_case_set_sha256
        == "4d9b42783bf0ccd2efdcb106c045e7a95514e64c7e68eca74a24ead4087cff99"
    )
    assert "evaluation_role_membership_not_claimed" in policy.nonclaims


def test_public_runtime_api_has_no_policy_or_binding_injection_surface() -> None:
    assert tuple(
        inspect.signature(run_scan_authority_replacement_adapter_classifier_v1).parameters
    ) == ("acquisition_root",)
    assert tuple(
        inspect.signature(
            write_scan_authority_replacement_adapter_classifier_manifest_v1
        ).parameters
    ) == (
        "acquisition_root",
        "output_path",
    )
    assert tuple(
        inspect.signature(
            verify_scan_authority_replacement_adapter_classifier_manifest_v1
        ).parameters
    ) == (
        "acquisition_root",
        "manifest_path",
    )


def test_adapter_builds_deterministic_hash_only_scan_cases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)

    first = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)
    second = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)

    assert first == second
    assert first["gate_id"] == P6_Q01_SCAN_REPLACEMENT_ADAPTER_CLASSIFIER_GATE_ID
    assert first["case_count"] == 3
    assert first["work_group_count"] == 2
    assert first["provider_executed"] is False
    assert first["role_assignment"] == {
        "assigned_case_count": 0,
        "assignment_status": "deferred_to_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "trusted_document_group_field": "work_group_ref",
        "unassigned_case_count": 3,
    }
    cases = cast("list[dict[str, object]]", first["cases"])
    assert {case["page_truth_status"] for case in cases} == {"blank", "text_ordered"}
    assert all(case["evaluation_role"] is None for case in cases)
    assert all(case["slice_ids"] == ["scan"] for case in cases)
    serialized = json.dumps(first, sort_keys=True)
    assert "Alpha" not in serialized
    assert "Unreferenced" not in serialized
    assert "work-a" not in serialized
    assert str(root) not in serialized
    assert "provider_output" not in serialized


@pytest.mark.parametrize(
    ("xml_factory", "expected_status", "expected_root_kind"),
    [
        (_unordered_content_page_xml, "structured_unordered", "none"),
        (_no_text_truth_page_xml, "no_text_truth", "none"),
        (_line_level_truth_page_xml, "structured_partial_order", "ordered"),
    ],
)
def test_adapter_preserves_missing_linear_truth_without_synthesizing_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    xml_factory: Callable[..., bytes],
    expected_status: str,
    expected_root_kind: str,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(
        root,
        first_xml=xml_factory(page_id="00000001"),
    )
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)

    manifest = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)
    cases = cast("list[dict[str, object]]", manifest["cases"])
    case = next(item for item in cases if item["page_id"] == "00000001")

    assert case["page_truth_status"] == expected_status
    assert case["reading_order_root_kind"] == expected_root_kind
    assert case["reference_text_sha256"] is None


def test_writer_round_trips_without_contaminating_acquisition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    output = tmp_path / "authority" / "adapter_classifier_manifest.json"

    written = write_scan_authority_replacement_adapter_classifier_manifest_v1(
        acquisition_root=root,
        output_path=output,
    )

    assert written == verify_scan_authority_replacement_adapter_classifier_manifest_v1(
        acquisition_root=root,
        manifest_path=output,
    )
    assert not tuple(root.rglob("*adapter_classifier*"))
    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="must not contaminate",
    ):
        write_scan_authority_replacement_adapter_classifier_manifest_v1(
            acquisition_root=root,
            output_path=root / "adapter_classifier_manifest.json",
        )


def test_source_bytes_tamper_after_acquisition_verification_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    image = root / "corpus" / "work-a" / "OCR-D-IMG" / "OCR-D-IMG_00000001.tif"
    image.write_bytes(b"tampered-image")

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="page-pair bytes drifted",
    ):
        run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)


@pytest.mark.parametrize("linked_component", ["evidence", "corpus"])
def test_source_ancestor_link_after_verification_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    linked_component: str,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    verification_complete = False

    def verify(_root: Path) -> ScanAuthorityReplacementAcquisitionResult:
        nonlocal verification_complete
        verification_complete = True
        return verification

    def is_link_like(path: Path) -> bool:
        return (
            (verification_complete and path == root / linked_component)
            or path.is_symlink()
            or path.is_junction()
        )

    monkeypatch.setattr(
        adapter_classifier,
        "verify_scan_authority_replacement_acquisition_v1",
        verify,
    )
    monkeypatch.setattr(adapter_classifier, "_is_link_like", is_link_like)

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="traverses a linked source directory",
    ):
        run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)


@pytest.mark.parametrize(
    ("xml_bytes", "message"),
    [
        (
            _content_page_xml(page_id="00000001", image_ref="wrong.tif"),
            "image binding drifted",
        ),
        (
            _content_page_xml(page_id="00000001", invalid_index=True),
            "index is invalid or duplicated",
        ),
        (
            _content_page_xml(page_id="00000001", forbidden_doctype=True),
            "forbidden DTD/entity",
        ),
        (
            _utf16_entity_page_xml(page_id="00000001"),
            "must be strict UTF-8",
        ),
    ],
)
def test_page_xml_safety_and_reading_order_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    xml_bytes: bytes,
    message: str,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root, first_xml=xml_bytes)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)

    with pytest.raises(ScanAuthorityReplacementAdapterClassifierValidationError, match=message):
        run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)


def test_work_group_manifest_must_close_over_pair_membership(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root, mismatched_work_groups=True)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="does not close over page pairs",
    ):
        run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)


def test_control_manifest_tamper_fails_before_case_adaptation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    pair_manifest = root / "evidence" / "page_pair_manifest.json"
    pair_manifest.write_bytes(pair_manifest.read_bytes() + b" ")

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="source control hash drifted",
    ):
        run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)


def test_manifest_validation_rejects_role_assignment_even_when_resealed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    manifest = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)
    tampered = copy.deepcopy(manifest)
    cases = cast("list[dict[str, object]]", tampered["cases"])
    cases[0]["evaluation_role"] = "candidate"
    unsigned = dict(tampered)
    del unsigned["manifest_sha256"]
    tampered["manifest_sha256"] = hashlib.sha256(_manifest_bytes(unsigned)).hexdigest()

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="case boundary drifted",
    ):
        validate_scan_authority_replacement_adapter_classifier_manifest_v1(tampered)


def test_persisted_manifest_tamper_does_not_match_source_reconstruction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "acquired"
    policy, verification = _synthetic_acquisition(root)
    _install_synthetic_authority(monkeypatch, policy=policy, verification=verification)
    output = tmp_path / "manifest.json"
    manifest = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=root)
    tampered = copy.deepcopy(manifest)
    tampered["policy_sha256"] = "f" * 64
    unsigned = dict(tampered)
    del unsigned["manifest_sha256"]
    tampered["manifest_sha256"] = hashlib.sha256(_manifest_bytes(unsigned)).hexdigest()
    output.write_bytes(_manifest_bytes(tampered))

    with pytest.raises(
        ScanAuthorityReplacementAdapterClassifierValidationError,
        match="does not match source reconstruction",
    ):
        verify_scan_authority_replacement_adapter_classifier_manifest_v1(
            acquisition_root=root,
            manifest_path=output,
        )


@pytest.mark.auth_local_real
def test_authorized_real_scan_replacement_adapter_classifier_runs() -> None:
    root = os.environ.get("ZEPHYR_P6_Q01_SCAN_AUTHORITY_REPLACEMENT_ROOT")
    if root is None:
        pytest.skip("authorized scan replacement acquisition root is not configured")

    manifest = run_scan_authority_replacement_adapter_classifier_v1(acquisition_root=Path(root))

    assert manifest["case_count"] == 348
    assert (
        manifest["case_set_sha256"]
        == "4d9b42783bf0ccd2efdcb106c045e7a95514e64c7e68eca74a24ead4087cff99"
    )
    assert manifest["work_group_count"] == 67
    assert manifest["page_truth_summary"] == {
        "blank_page_count": 6,
        "empty_text_region_count": 153,
        "ground_truth_model": "page_xml_region_truth_reading_order_structure_v1",
        "line_fallback_region_count": 7,
        "no_text_truth_page_count": 6,
        "ordered_root_page_count": 331,
        "reading_order_ref_count": 2475,
        "reference_text_available_count": 330,
        "source_page_type_counts": {
            "blank": 6,
            "content": 330,
            "other": 1,
            "table-of-contents": 2,
            "title": 4,
            "unspecified": 5,
        },
        "structured_partial_order_page_count": 7,
        "structured_unordered_page_count": 5,
        "text_page_count": 336,
        "text_region_count": 2659,
        "unreferenced_region_count": 184,
        "unreferenced_region_types": {
            "catch-word": 4,
            "drop-capital": 134,
            "header": 1,
            "heading": 7,
            "marginalia": 4,
            "page-number": 5,
            "paragraph": 18,
            "signature-mark": 4,
            "unspecified": 7,
        },
    }
    assert manifest["provider_executed"] is False
    assert manifest["role_assignment"] == {
        "assigned_case_count": 0,
        "assignment_status": "deferred_to_role_authority_gate",
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "trusted_document_group_field": "work_group_ref",
        "unassigned_case_count": 348,
    }
    serialized = json.dumps(manifest, sort_keys=True)
    assert str(Path(root)) not in serialized
    assert "provider_output" not in serialized

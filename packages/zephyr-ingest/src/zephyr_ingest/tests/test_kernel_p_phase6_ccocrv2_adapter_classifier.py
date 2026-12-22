from __future__ import annotations

import hashlib
import inspect
import json
from pathlib import Path
from typing import Mapping, cast

import pytest
from PIL import Image

import zephyr_ingest.testing.kernel_p_phase6_ccocrv2_adapter_classifier as subject
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_adapter_classifier import (
    P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256,
    P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256,
    Ccocrv2AdapterClassifierValidationError,
    classify_ccocrv2_ground_truth_test_seam_v1,
    inspect_ccocrv2_triplet_test_seam_v1,
    load_ccocrv2_adapter_classifier_policy_v1,
    run_ccocrv2_adapter_classifier_test_seam_v1,
    run_ccocrv2_adapter_classifier_v1,
    validate_ccocrv2_adapter_classifier_manifest_v1,
    write_ccocrv2_adapter_classifier_manifest_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_quarantine_acquisition import (
    P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH,
    Ccocrv2AcquisitionVerification,
    default_ccocrv2_acquisition_layout_v1,
)

_SUBTASK = "multi_lingual_recognition"
_CHINESE_SCENARIO = "multi_lan_ocr_Chinese_Chinese_20"
_JAPANESE_SCENARIO = "multi_lan_ocr_Japanese_Japanese_20"
_ENGLISH_SCENARIO = "multi_lan_ocr_English_English_20"
_FRENCH_SCENARIO = "multi_lan_ocr_French_French_20"
_STEM = "0123456789ab"


def _write_triplet(
    root: Path,
    *,
    answer: bytes = "中文识别文本".encode(),
    image_extension: str = ".png",
    image_format: str = "PNG",
    question: bytes = b"Return only the recognized text.",
    scenario: str = _CHINESE_SCENARIO,
    stem: str = _STEM,
) -> None:
    answer_dir = root / "recognition" / _SUBTASK / "answer" / scenario
    image_dir = root / "recognition" / _SUBTASK / "images" / scenario
    question_dir = root / "recognition" / _SUBTASK / "question" / scenario
    answer_dir.mkdir(parents=True)
    image_dir.mkdir(parents=True)
    question_dir.mkdir(parents=True)
    (answer_dir / f"{stem}.txt").write_bytes(answer)
    (question_dir / f"{stem}.txt").write_bytes(question)
    Image.new("RGB", (8, 8), color="white").save(
        image_dir / f"{stem}{image_extension}",
        format=image_format,
    )


def _inspect(root: Path, *, scenario: str = _CHINESE_SCENARIO) -> Mapping[str, object]:
    return inspect_ccocrv2_triplet_test_seam_v1(
        corpus_root=root,
        subtask=_SUBTASK,
        scenario=scenario,
        stem=_STEM,
    )


def _object(value: object) -> Mapping[str, object]:
    assert isinstance(value, dict)
    return cast("dict[str, object]", value)


def _strings(value: object) -> tuple[str, ...]:
    assert isinstance(value, list)
    return tuple(cast("str", item) for item in cast("list[object]", value))


def _objects(value: object) -> tuple[Mapping[str, object], ...]:
    assert isinstance(value, list)
    return tuple(_object(item) for item in cast("list[object]", value))


def _canonical_sha256(value: object) -> str:
    payload = json.dumps(
        value,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def test_policy_is_hash_pinned_and_freezes_hf02_scenario_contract() -> None:
    policy = load_ccocrv2_adapter_classifier_policy_v1()

    assert policy.policy_sha256 == P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256
    assert len(policy.scenario_counts) == 41
    assert sum(item[2] for item in policy.scenario_counts) == 1790
    assert P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256 == (
        "9b62adf2e5bd38ec36b7abd2d5d6313c73b14e713622994aa10831800bab34b4"
    )


def test_public_runtime_api_has_no_source_policy_or_verification_injection() -> None:
    assert inspect.signature(run_ccocrv2_adapter_classifier_v1).parameters == {}
    assert set(inspect.signature(write_ccocrv2_adapter_classifier_manifest_v1).parameters) == {
        "output_path"
    }


@pytest.mark.parametrize(
    ("scenario", "text", "candidate", "raw"),
    [
        (_CHINESE_SCENARIO, "中文文字样本", "chinese_candidate", "han_dominant"),
        (_JAPANESE_SCENARIO, "中文文字样本", None, "han_dominant"),
        (_ENGLISH_SCENARIO, "This is clearly English text", "english_candidate", "latin_dominant"),
        (_FRENCH_SCENARIO, "This is clearly French text", None, "latin_dominant"),
    ],
)
def test_language_candidates_require_scenario_allowlist_and_unicode_rule(
    scenario: str,
    text: str,
    candidate: str | None,
    raw: str,
) -> None:
    result = classify_ccocrv2_ground_truth_test_seam_v1(text, scenario=scenario)

    raw_rules = _strings(result["raw_rules"])
    candidate_labels = _strings(result["candidate_labels"])
    assert raw in raw_rules
    if candidate is None:
        assert not any(
            label in candidate_labels for label in ("chinese_candidate", "english_candidate")
        )
    else:
        assert candidate in candidate_labels


def test_mixed_and_numeric_rules_are_provider_free_multilabel() -> None:
    result = classify_ccocrv2_ground_truth_test_seam_v1(
        "中文文字ABCD12345678",
        scenario=_CHINESE_SCENARIO,
    )

    assert "mixed_han_latin" in _strings(result["raw_rules"])
    assert "numeric_dense" in _strings(result["raw_rules"])
    assert "mixed_language_candidate" in _strings(result["candidate_labels"])
    assert "numeric_dense_candidate" in _strings(result["candidate_labels"])


def test_unknown_scenario_fails_closed() -> None:
    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="unknown"):
        classify_ccocrv2_ground_truth_test_seam_v1("text", scenario="renamed_scenario")


def test_triplet_inspection_is_hash_only_internal_and_deterministic(tmp_path: Path) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root)

    first = dict(_inspect(root))
    second = dict(_inspect(root))
    serialized = json.dumps(first, sort_keys=True)

    assert first == second
    assert first["candidate_labels"] == ["chinese_candidate"]
    assert first["evaluation_role"] is None
    assert first["role_eligible"] is False
    assert first["internal_evaluation_only"] is True
    assert _object(first["image"])["detected_format"] == "PNG"
    selection_policy = _object(first["selection_policy"])
    assert selection_policy == {
        "classifier_policy_id": subject.P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID,
        "policy_sha256": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256,
    }
    answer = _object(first["answer"])
    image = _object(first["image"])
    question = _object(first["question"])
    expected_rank_identity = {
        "answer_sha256": answer["sha256"],
        "image_sha256": image["sha256"],
        "question_sha256": question["sha256"],
        "revision_sha": first["revision_sha"],
        "scenario": first["scenario"],
        "selection_policy": dict(selection_policy),
        "source_case_ref": first["source_case_ref"],
        "subtask": first["subtask"],
    }
    assert first["case_rank_sha256"] == _canonical_sha256(expected_rank_identity)
    assert "中文识别文本" not in serialized
    assert str(root.resolve()) not in serialized
    assert "ground_truth" not in first
    answer_path = _object(first["answer"])["relative_path"]
    assert isinstance(answer_path, str)
    assert answer_path.endswith(f"/{_STEM}.txt")


def test_malformed_utf8_ground_truth_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root, answer=b"\xff\xfe")

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="strict UTF-8"):
        _inspect(root)


def test_corrupted_image_fails_closed_but_source_extension_is_not_encoding_truth(
    tmp_path: Path,
) -> None:
    corrupt = tmp_path / "corrupt"
    _write_triplet(corrupt)
    image = next((corrupt / "recognition" / _SUBTASK / "images" / _CHINESE_SCENARIO).iterdir())
    image.write_bytes(b"not-an-image")
    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="decoding"):
        _inspect(corrupt)

    mismatch = tmp_path / "mismatch"
    _write_triplet(mismatch, image_extension=".jpg", image_format="PNG")
    inspected = _inspect(mismatch)
    image_evidence = _object(inspected["image"])
    assert image_evidence["extension"] == ".jpg"
    assert image_evidence["detected_format"] == "PNG"


def test_missing_or_ambiguous_image_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root)
    image_dir = root / "recognition" / _SUBTASK / "images" / _CHINESE_SCENARIO
    Image.new("RGB", (8, 8), color="white").save(image_dir / f"{_STEM}.jpg", format="JPEG")

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="ambiguous"):
        _inspect(root)


@pytest.mark.parametrize("missing_plane", ["answer", "question"])
def test_missing_triplet_plane_fails_closed(tmp_path: Path, missing_plane: str) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root)
    missing = root / "recognition" / _SUBTASK / missing_plane / _CHINESE_SCENARIO / f"{_STEM}.txt"
    missing.unlink()
    missing.parent.rmdir()
    missing.parent.parent.rmdir()

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="unavailable"):
        _inspect(root)


def test_unsupported_image_extension_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root, image_extension=".gif", image_format="PNG")

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="extension drifted"):
        _inspect(root)


def test_symlinked_triplet_input_is_rejected_when_supported(tmp_path: Path) -> None:
    root = tmp_path / "corpus"
    _write_triplet(root)
    answer = root / "recognition" / _SUBTASK / "answer" / _CHINESE_SCENARIO / f"{_STEM}.txt"
    target = answer.with_name("target.txt")
    answer.replace(target)
    try:
        answer.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="non-regular"):
        _inspect(root)


def test_policy_tamper_and_duplicate_keys_fail_closed(tmp_path: Path) -> None:
    original = subject.P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH.read_text(encoding="utf-8")
    tampered = tmp_path / "tampered.json"
    tampered.write_text(
        original.replace('"provider_output_allowed": false', '"provider_output_allowed": true'),
        encoding="utf-8",
    )
    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="contract drifted"):
        load_ccocrv2_adapter_classifier_policy_v1(tampered)

    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"one","schema_version":"two"}\n', encoding="utf-8")
    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="duplicate key"):
        load_ccocrv2_adapter_classifier_policy_v1(duplicate)


def test_unicode_database_identity_drift_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(subject.unicodedata, "unidata_version", "14.0.0")

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="Unicode database 15.0.0"):
        classify_ccocrv2_ground_truth_test_seam_v1(
            "中文文字样本",
            scenario=_CHINESE_SCENARIO,
        )


def test_unaccepted_acquisition_verification_stops_before_source_scan(tmp_path: Path) -> None:
    verification = Ccocrv2AcquisitionVerification(
        corpus_file_count=21_307,
        corpus_size_bytes=5_189_952_242,
        inventory_sha256="0" * 64,
        revision_sha="f80226d958d748daa0bf805ed6f69c2d41823e80",
    )

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="accepted snapshot"):
        run_ccocrv2_adapter_classifier_test_seam_v1(
            corpus_root=tmp_path / "missing",
            verification=verification,
        )


def test_manifest_validator_rejects_noncanonical_empty_claim() -> None:
    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="keys drifted"):
        validate_ccocrv2_adapter_classifier_manifest_v1(
            {
                "schema_version": subject.P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_MANIFEST_SCHEMA,
                "provider_executed": False,
            }
        )


@pytest.mark.parametrize(
    "protected_output",
    [
        default_ccocrv2_acquisition_layout_v1().evidence_root / "source_inventory.jsonl",
        P6_Q01_CCOCRV2_ACQUISITION_RECEIPT_PATH,
        subject.P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_PATH,
    ],
)
def test_writer_rejects_protected_trust_root_before_source_scan(
    protected_output: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("protected output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_ccocrv2_adapter_classifier_v1", unexpected_source_scan)

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="protected trust root"):
        write_ccocrv2_adapter_classifier_manifest_v1(output_path=protected_output)


def test_writer_source_drift_does_not_publish_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "manifest.json"
    manifests = iter(({"revision": "first"}, {"revision": "second"}))
    monkeypatch.setattr(
        subject,
        "run_ccocrv2_adapter_classifier_v1",
        lambda: next(manifests),
    )

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="changed before"):
        write_ccocrv2_adapter_classifier_manifest_v1(output_path=output)

    assert not output.exists()
    assert list(tmp_path.glob(".manifest.json.*.tmp")) == []


def test_writer_staged_validation_failure_does_not_publish_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "manifest.json"
    manifest: dict[str, object] = {"revision": "stable"}
    monkeypatch.setattr(
        subject,
        "run_ccocrv2_adapter_classifier_v1",
        lambda: dict(manifest),
    )

    def reject_staged(_value: Mapping[str, object]) -> dict[str, object]:
        raise Ccocrv2AdapterClassifierValidationError("staged validation failed")

    monkeypatch.setattr(
        subject,
        "validate_ccocrv2_adapter_classifier_manifest_v1",
        reject_staged,
    )

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="staged validation"):
        write_ccocrv2_adapter_classifier_manifest_v1(output_path=output)

    assert not output.exists()
    assert list(tmp_path.glob(".manifest.json.*.tmp")) == []


def test_writer_rejects_unrelated_existing_target_before_source_scan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "unrelated.json"
    output.write_text('{"not":"adapter-evidence"}\n', encoding="utf-8")

    def unexpected_source_scan() -> dict[str, object]:
        pytest.fail("unrelated existing output must be rejected before source verification")

    monkeypatch.setattr(subject, "run_ccocrv2_adapter_classifier_v1", unexpected_source_scan)

    with pytest.raises(Ccocrv2AdapterClassifierValidationError, match="not replaceable"):
        write_ccocrv2_adapter_classifier_manifest_v1(output_path=output)

    assert output.read_text(encoding="utf-8") == '{"not":"adapter-evidence"}\n'


@pytest.mark.auth_local_real
def test_real_ccocrv2_writer_rebuilds_deterministic_hash_only_manifest(tmp_path: Path) -> None:
    layout = default_ccocrv2_acquisition_layout_v1()
    if not layout.corpus_root.is_dir():
        pytest.skip("accepted CC-OCR-V2 quarantine snapshot is unavailable")
    output = tmp_path / "ccocrv2_adapter_classifier_manifest.json"

    manifest = write_ccocrv2_adapter_classifier_manifest_v1(output_path=output)
    persisted = json.loads(output.read_text(encoding="utf-8"))

    assert persisted == manifest
    assert manifest["case_count"] == 1790
    assert manifest["source_verified"] is True
    assert manifest["provider_executed"] is False
    assert manifest["public_artifact_allowed"] is False
    assert manifest["ground_truth_content_persisted"] is False
    assert manifest["input_bytes_persisted"] is False
    assert manifest["detected_image_format_counts"] == {"JPEG": 1770, "PNG": 20}
    assert manifest["source_extension_detected_format_counts"] == {
        ".JPG|JPEG": 186,
        ".jpeg|JPEG": 34,
        ".jpg|JPEG": 1350,
        ".jpg|PNG": 20,
        ".png|JPEG": 200,
    }
    assert manifest["scenario_inventory_sha256"] == P6_Q01_CCOCRV2_SCENARIO_INVENTORY_SHA256
    assert _object(manifest["role_assignment"])["assigned_case_count"] == 0
    cases = _objects(manifest["cases"])
    assert all(case["evaluation_role"] is None for case in cases)
    assert all(case["role_eligible"] is False for case in cases)
    assert all(
        case["selection_policy"]
        == {
            "classifier_policy_id": subject.P6_Q01_CCOCRV2_CLASSIFIER_POLICY_ID,
            "policy_sha256": P6_Q01_CCOCRV2_ADAPTER_CLASSIFIER_POLICY_SHA256,
        }
        for case in cases
    )
    serialized = output.read_text(encoding="utf-8")
    assert str(layout.corpus_root.resolve()) not in serialized
    assert "provider_output" not in serialized

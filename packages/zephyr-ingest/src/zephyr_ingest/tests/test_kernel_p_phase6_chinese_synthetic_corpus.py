from __future__ import annotations

import hashlib
import inspect
import io
import json
import shutil
import subprocess
import sys
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import replace
from pathlib import Path
from typing import BinaryIO, cast

import pytest
from PIL import Image
from tools import kernel_p_phase6_chinese_synthetic_corpus as synthetic_tool

import zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus as synthetic
from zephyr_ingest.testing.kernel_p_phase6_chinese_synthetic_corpus import (
    P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH,
    P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV,
    ChineseSyntheticCorpusValidationError,
    ChineseSyntheticFontAsset,
    ChineseSyntheticRenderRequest,
    build_chinese_synthetic_case_specs_v1,
    build_chinese_synthetic_public_receipt_v1,
    construct_chinese_synthetic_corpus_v1,
    load_chinese_synthetic_public_receipt_v1,
    resolve_chinese_synthetic_corpus_root_v1,
    validate_chinese_synthetic_case_specs_v1,
    verify_chinese_synthetic_corpus_v1,
)


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _json_escaped_text(value: str) -> str:
    return json.dumps(value, ensure_ascii=True)[1:-1]


def _fake_png(request: ChineseSyntheticRenderRequest) -> bytes:
    payload = json.dumps(
        {
            "case_id": request.case_id,
            "degradation_profile": request.degradation_profile,
            "degradation_seed": request.degradation_seed,
            "font_name": request.font_path.name,
            "ground_truth": request.ground_truth,
            "render_seed": request.render_seed,
        },
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    marker = hashlib.sha256(payload).digest()
    image = Image.new("L", (request.width, request.height), color=248)
    image.putpixel((marker[0] + 1, marker[1] + 1), 16)
    output = io.BytesIO()
    image.save(output, format="PNG", optimize=False, compress_level=9)
    return output.getvalue()


def _always_encrypted(_path: Path) -> bool:
    return True


def _never_encrypted(_path: Path) -> bool:
    return False


def _configure_fake_assets(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
) -> None:
    assets = root / "assets" / "fonts" / "noto-cjk" / "Sans2.004"
    assets.mkdir(parents=True)
    license_raw = b"SIL OPEN FONT LICENSE Version 1.1\n"
    simplified_raw = b"fake simplified Chinese font"
    traditional_raw = b"fake traditional Chinese font"
    (assets / "LICENSE.OFL-1.1.txt").write_bytes(license_raw)
    (assets / "NotoSansCJKsc-Regular.otf").write_bytes(simplified_raw)
    (assets / "NotoSansCJKtc-Regular.otf").write_bytes(traditional_raw)
    original_assets = cast(
        "tuple[ChineseSyntheticFontAsset, ...]",
        getattr(synthetic, "_FONT_ASSETS"),
    )
    monkeypatch.setattr(synthetic, "_LICENSE_BYTE_SIZE", len(license_raw))
    monkeypatch.setattr(synthetic, "_LICENSE_SHA256", _sha256(license_raw))
    monkeypatch.setattr(
        synthetic,
        "_FONT_ASSETS",
        (
            replace(
                original_assets[0],
                byte_size=len(simplified_raw),
                sha256=_sha256(simplified_raw),
            ),
            replace(
                original_assets[1],
                byte_size=len(traditional_raw),
                sha256=_sha256(traditional_raw),
            ),
        ),
    )
    monkeypatch.setattr(synthetic, "_is_encrypted_at_rest", _always_encrypted)
    monkeypatch.setattr(synthetic, "_render_png_v1", _fake_png)


def _construct_two(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Path, Path, Path, dict[str, object]]:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)
    first = root / "first"
    second = root / "second"
    construct_chinese_synthetic_corpus_v1(root=root, destination=first)
    construct_chinese_synthetic_corpus_v1(root=root, destination=second)
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
    return root, first, second, manifest


def _construct_receipt_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Path, Path, Path, dict[str, object], dict[str, object]]:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)
    first = root / "first"
    second = root / "second"
    receipt = build_chinese_synthetic_public_receipt_v1(
        root=root,
        first=first,
        second=second,
    )
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
    return root, first, second, manifest, receipt


def test_case_inventory_is_group_isolated_and_covers_required_profiles() -> None:
    cases = build_chinese_synthetic_case_specs_v1()

    assert len(cases) == 24
    assert len({case.document_group_id for case in cases}) == 12
    assert {case.evaluation_role for case in cases} == {
        "calibration",
        "candidate",
        "synthetic_holdback",
    }
    assert {case.content_profile for case in cases} == {
        "simplified_chinese",
        "traditional_chinese",
        "numeric_dense",
        "mixed_language",
    }
    assert all(
        len({case.evaluation_role for case in cases if case.document_group_id == group_id}) == 1
        for group_id in {case.document_group_id for case in cases}
    )
    assert all(case.ground_truth and case.render_seed and case.degradation_seed for case in cases)


def test_public_constructor_does_not_accept_renderer_injection() -> None:
    assert "renderer" not in inspect.signature(construct_chinese_synthetic_corpus_v1).parameters


def test_strict_png_validation_rejects_signature_only_and_flat_images(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)

    def invalid_renderer(_request: ChineseSyntheticRenderRequest) -> bytes:
        return b"\x89PNG\r\n\x1a\n" + b"not-a-png"

    monkeypatch.setattr(synthetic, "_render_png_v1", invalid_renderer)
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="fully decoded"):
        construct_chinese_synthetic_corpus_v1(root=root, destination=root / "invalid")

    flat = Image.new("L", (1400, 900), color=248)
    output = io.BytesIO()
    flat.save(output, format="PNG", optimize=False, compress_level=9)
    flat_raw = output.getvalue()

    def flat_renderer(_request: ChineseSyntheticRenderRequest) -> bytes:
        return flat_raw

    monkeypatch.setattr(synthetic, "_render_png_v1", flat_renderer)
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="no rendered signal"):
        construct_chinese_synthetic_corpus_v1(root=root, destination=root / "flat")


def test_constructs_encrypted_deterministic_registered_corpus(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)
    observed_gt_preexisting: list[str] = []

    def renderer(request: ChineseSyntheticRenderRequest) -> bytes:
        matches = list(root.rglob(f"{request.case_id}.txt"))
        assert len(matches) == 1
        assert matches[0].read_text(encoding="utf-8") == request.ground_truth + "\n"
        observed_gt_preexisting.append(request.case_id)
        return _fake_png(request)

    monkeypatch.setattr(synthetic, "_render_png_v1", renderer)

    destination = root / "corpus-a"
    result = construct_chinese_synthetic_corpus_v1(root=root, destination=destination)
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=destination)

    assert result.case_count == 24
    assert result.document_group_count == 12
    assert len(observed_gt_preexisting) == 24
    assert manifest["role_counts"] == {
        "calibration": 8,
        "candidate": 8,
        "synthetic_holdback": 8,
    }
    assert manifest["content_profile_counts"] == {
        "mixed_language": 6,
        "numeric_dense": 6,
        "simplified_chinese": 6,
        "traditional_chinese": 6,
    }
    assert manifest["provider_output_allowed_in_ground_truth"] is False
    assert manifest["independent_holdout_custody"] is False
    assert manifest["release_holdout_present"] is False
    assert manifest["synthetic_holdback_semantics"] == "source_reconstructable_regression_only"
    assert len(list((destination / "ground_truth" / "synthetic_holdback").glob("*.txt"))) == 8


def test_repeated_runs_are_byte_deterministic_and_receipt_is_hash_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, _, _, receipt = _construct_receipt_runs(tmp_path, monkeypatch)
    serialized = json.dumps(receipt, ensure_ascii=True, sort_keys=True)

    assert receipt["status"] == "constructed_controlled_regression_only"
    assert receipt["provider_generated_text"] is False
    assert cast("dict[str, object]", receipt["determinism"])["run_count"] == 2
    first_truth = build_chinese_synthetic_case_specs_v1()[0].ground_truth
    assert _json_escaped_text(first_truth) not in serialized
    assert "ground_truth_relative_path" not in serialized
    assert str(tmp_path) not in serialized
    assert "real_world_chinese_release_authority" in cast("list[str]", receipt["blocked_claims"])


def test_public_receipt_owns_two_fresh_constructions_and_rejects_copied_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)
    first = root / "first"
    second = root / "second"
    assert set(inspect.signature(build_chinese_synthetic_public_receipt_v1).parameters) == {
        "first",
        "root",
        "second",
    }
    constructor_calls: list[Path] = []

    def tracked_constructor(
        *,
        root: Path,
        destination: Path,
    ) -> synthetic.ChineseSyntheticCorpusResult:
        constructor_calls.append(destination)
        return construct_chinese_synthetic_corpus_v1(root=root, destination=destination)

    monkeypatch.setattr(
        synthetic,
        "construct_chinese_synthetic_corpus_v1",
        tracked_constructor,
    )
    build_chinese_synthetic_public_receipt_v1(root=root, first=first, second=second)
    assert constructor_calls == [first, second]

    copied = root / "copied"
    shutil.copytree(first, copied)
    replacement = root / "replacement"
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="fresh run directories"):
        build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=replacement,
            second=copied,
        )
    assert not replacement.exists()


def test_public_receipt_cleanup_does_not_delete_an_incomplete_unowned_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    first = root / "first"
    second = root / "second"

    def fail_after_unowned_directory_appears(*, root: Path, destination: Path) -> None:
        del root
        destination.mkdir()
        (destination / "operator-evidence.txt").write_text("retain", encoding="utf-8")
        raise ChineseSyntheticCorpusValidationError("construction did not complete")

    monkeypatch.setattr(
        synthetic,
        "construct_chinese_synthetic_corpus_v1",
        fail_after_unowned_directory_appears,
    )
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="did not complete"):
        build_chinese_synthetic_public_receipt_v1(root=root, first=first, second=second)

    assert (first / "operator-evidence.txt").read_text(encoding="utf-8") == "retain"
    assert not second.exists()


def test_archival_verification_does_not_require_the_construction_runtime(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, first, _, manifest, receipt = _construct_receipt_runs(tmp_path, monkeypatch)
    monkeypatch.setattr(synthetic.PIL, "__version__", "future-security-update")

    assert verify_chinese_synthetic_corpus_v1(root=root, destination=first) == manifest
    synthetic.validate_chinese_synthetic_public_receipt_v1(receipt, manifest=manifest)
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="runtime drifted"):
        construct_chinese_synthetic_corpus_v1(root=root, destination=root / "third")


@pytest.mark.parametrize("tamper_kind", ["image", "font", "unexpected"])
def test_verifier_rejects_tamper_and_unregistered_outputs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tamper_kind: str,
) -> None:
    root, first, _, _ = _construct_two(tmp_path, monkeypatch)
    if tamper_kind == "image":
        image = next((first / "images").rglob("*.png"))
        image.write_bytes(image.read_bytes() + b"tampered")
        match = "artifact content drifted"
    elif tamper_kind == "font":
        font = root / "assets" / "fonts" / "noto-cjk" / "Sans2.004"
        (font / "NotoSansCJKsc-Regular.otf").write_bytes(b"tampered")
        match = "font asset pin drifted"
    else:
        (first / "unexpected.bin").write_bytes(b"unexpected")
        match = "unregistered output detector"

    with pytest.raises(ChineseSyntheticCorpusValidationError, match=match):
        verify_chinese_synthetic_corpus_v1(root=root, destination=first)


def test_resealed_case_manifest_cannot_change_role_semantics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, first, _, _ = _construct_two(tmp_path, monkeypatch)
    case_manifest_path = first / "cases.jsonl"
    rows = [json.loads(line) for line in case_manifest_path.read_text().splitlines()]
    rows[0]["evaluation_role"] = "candidate"
    case_raw = b"".join(_canonical_json_bytes(row) for row in rows)
    case_manifest_path.write_bytes(case_raw)
    manifest_path = first / "artifact_manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    for artifact in manifest["artifacts"]:
        if artifact["relative_path"] == "cases.jsonl":
            artifact["byte_size"] = len(case_raw)
            artifact["sha256"] = _sha256(case_raw)
    manifest["case_set_sha256"] = _sha256(case_raw)
    manifest["artifact_set_sha256"] = _sha256(_canonical_json_bytes(manifest["artifacts"]))
    del manifest["manifest_sha256"]
    manifest["manifest_sha256"] = _sha256(_canonical_json_bytes(manifest))
    manifest_path.write_bytes(_canonical_json_bytes(manifest))

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="semantic binding drifted"):
        verify_chinese_synthetic_corpus_v1(root=root, destination=first)


def test_resealed_manifest_cannot_promote_a_flat_png(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, first, _, _ = _construct_two(tmp_path, monkeypatch)
    image_path = next((first / "images").rglob("*.png"))
    image_relative = image_path.relative_to(first).as_posix()
    flat = Image.new("L", (1400, 900), color=248)
    output = io.BytesIO()
    flat.save(output, format="PNG", optimize=False, compress_level=9)
    image_raw = output.getvalue()
    image_path.write_bytes(image_raw)

    case_manifest_path = first / "cases.jsonl"
    rows = [json.loads(line) for line in case_manifest_path.read_text().splitlines()]
    for row in rows:
        if row["input_relative_path"] == image_relative:
            row["input_sha256"] = _sha256(image_raw)
    case_raw = b"".join(_canonical_json_bytes(row) for row in rows)
    case_manifest_path.write_bytes(case_raw)

    manifest_path = first / "artifact_manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    for artifact in manifest["artifacts"]:
        if artifact["relative_path"] == image_relative:
            artifact["byte_size"] = len(image_raw)
            artifact["sha256"] = _sha256(image_raw)
        elif artifact["relative_path"] == "cases.jsonl":
            artifact["byte_size"] = len(case_raw)
            artifact["sha256"] = _sha256(case_raw)
    manifest["case_set_sha256"] = _sha256(case_raw)
    manifest["artifact_set_sha256"] = _sha256(_canonical_json_bytes(manifest["artifacts"]))
    del manifest["manifest_sha256"]
    manifest["manifest_sha256"] = _sha256(_canonical_json_bytes(manifest))
    manifest_path.write_bytes(_canonical_json_bytes(manifest))

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="no rendered signal"):
        verify_chinese_synthetic_corpus_v1(root=root, destination=first)


def test_root_resolution_requires_external_encrypted_non_link_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    monkeypatch.setattr(synthetic, "_REPOSITORY_ROOT", tmp_path / "repo-sentinel")
    monkeypatch.setattr(synthetic, "_is_encrypted_at_rest", _always_encrypted)

    assert (
        resolve_chinese_synthetic_corpus_root_v1({P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV: str(root)})
        == root.resolve()
    )
    monkeypatch.setattr(synthetic, "_is_encrypted_at_rest", _never_encrypted)
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="encryption at rest"):
        resolve_chinese_synthetic_corpus_root_v1({P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV: str(root)})
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="not configured"):
        resolve_chinese_synthetic_corpus_root_v1({})


def test_case_validation_rejects_document_group_role_leakage() -> None:
    cases = list(build_chinese_synthetic_case_specs_v1())
    cases[1] = replace(cases[1], evaluation_role="candidate")

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="crosses evaluation roles"):
        validate_chinese_synthetic_case_specs_v1(cases)


def test_checked_in_public_receipt_is_pinned_hash_only_and_preserves_nonclaims() -> None:
    receipt = load_chinese_synthetic_public_receipt_v1()
    raw = P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH.read_text(encoding="utf-8")

    assert receipt["status"] == "constructed_controlled_regression_only"
    assert receipt["aggregate_counts"] == {
        "case_count": 24,
        "content_profile_counts": {
            "mixed_language": 6,
            "numeric_dense": 6,
            "simplified_chinese": 6,
            "traditional_chinese": 6,
        },
        "document_group_count": 12,
        "role_counts": {"calibration": 8, "candidate": 8, "synthetic_holdback": 8},
    }
    first_truth = build_chinese_synthetic_case_specs_v1()[0].ground_truth
    assert _json_escaped_text(first_truth) not in raw
    assert "Zephyr_Runtime" not in raw
    assert "mandatory_chinese_slice_complete" in cast("list[str]", receipt["blocked_claims"])


def test_public_receipt_rejects_resealed_claim_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, _, _, receipt = _construct_receipt_runs(tmp_path, monkeypatch)
    receipt["status"] = "real_world_authority"
    del receipt["receipt_sha256"]
    receipt["receipt_sha256"] = _sha256(_canonical_json_bytes(receipt))
    path = tmp_path / "receipt.json"
    path.write_bytes(_canonical_json_bytes(receipt))

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="status drifted"):
        load_chinese_synthetic_public_receipt_v1(path)


def _configure_reconstruction_test(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Path, Path, Path]:
    root = tmp_path / "external"
    destination = root / "corpus"
    destination.mkdir(parents=True)
    (destination / "state.txt").write_text("old corpus", encoding="utf-8")
    receipt = tmp_path / "receipt.json"
    receipt.write_text("old receipt", encoding="utf-8")
    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)
    monkeypatch.setattr(
        synthetic_tool,
        "resolve_chinese_synthetic_corpus_root_v1",
        lambda: root,
    )

    def expected_path(_root: Path) -> Path:
        return destination

    monkeypatch.setattr(
        synthetic_tool,
        "expected_chinese_synthetic_corpus_path_v1",
        expected_path,
    )
    return root, destination, receipt


def test_reconstruct_failure_restores_corpus_and_public_receipt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)

    def construct_replacement(*, root: Path, destination: Path) -> dict[str, object]:
        del root
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        receipt.write_text("new receipt", encoding="utf-8")
        return {"constructed": True}

    validation_count = 0

    def validate_pair(*, root: Path, destination: Path) -> None:
        nonlocal validation_count
        del root, destination
        validation_count += 1
        if validation_count == 2:
            raise ChineseSyntheticCorpusValidationError("post-construction verification failed")

    monkeypatch.setattr(
        synthetic_tool,
        "_publish_constructed_pair_under_lock",
        construct_replacement,
    )
    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", validate_pair)
    reconstruct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_reconstruct"),
    )

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="post-construction"):
        reconstruct()
    assert (destination / "state.txt").read_text(encoding="utf-8") == "old corpus"
    assert receipt.read_text(encoding="utf-8") == "old receipt"
    assert not (root / ".chinese-synthetic-reconstruction-v1.json").exists()
    assert not destination.with_name(f"{destination.name}.pre-hf03-backup").exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf03-backup").exists()


def test_reconstruction_journal_recovers_after_recovery_io_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)

    def construct_replacement(*, root: Path, destination: Path) -> dict[str, object]:
        del root
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        receipt.write_text("new receipt", encoding="utf-8")
        return {"constructed": True}

    validation_count = 0

    def validate_pair(*, root: Path, destination: Path) -> None:
        nonlocal validation_count
        del root, destination
        validation_count += 1
        if validation_count == 2:
            raise ChineseSyntheticCorpusValidationError("post-construction verification failed")

    original_replace = cast(
        "Callable[[Path, Path], None]",
        getattr(synthetic_tool, "_replace_path"),
    )
    failed_receipt = receipt.with_name(f"{receipt.name}.failed-hf03")
    failure_injected = False

    def fail_once_while_preserving_new_receipt(source: Path, target: Path) -> None:
        nonlocal failure_injected
        if target == failed_receipt and not failure_injected:
            failure_injected = True
            raise OSError("simulated Windows receipt access race")
        original_replace(source, target)

    monkeypatch.setattr(
        synthetic_tool,
        "_publish_constructed_pair_under_lock",
        construct_replacement,
    )
    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", validate_pair)
    monkeypatch.setattr(
        synthetic_tool,
        "_replace_path",
        fail_once_while_preserving_new_receipt,
    )
    reconstruct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_reconstruct"),
    )
    verify = cast("Callable[[], dict[str, object]]", getattr(synthetic_tool, "_verify"))
    recover = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_recover_reconstruction"),
    )

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="recovery is incomplete"):
        reconstruct()
    journal = root / ".chinese-synthetic-reconstruction-v1.json"
    assert journal.is_file()
    assert (destination / "state.txt").read_text(encoding="utf-8") == "old corpus"
    assert receipt.read_text(encoding="utf-8") == "new receipt"
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="requires recovery"):
        verify()

    monkeypatch.setattr(synthetic_tool, "_replace_path", original_replace)
    assert recover() == {
        "recovered": True,
        "recovery_outcome": "previous_pair_restored",
    }
    assert (destination / "state.txt").read_text(encoding="utf-8") == "old corpus"
    assert receipt.read_text(encoding="utf-8") == "old receipt"
    assert not journal.exists()
    assert not destination.with_name(f"{destination.name}.failed-hf03").exists()
    assert not failed_receipt.exists()


def test_reconstruction_journal_finalizes_verified_replacement_after_io_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)

    def construct_replacement(*, root: Path, destination: Path) -> dict[str, object]:
        del root
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        receipt.write_text("new receipt", encoding="utf-8")
        return {"constructed": True}

    original_remove = cast(
        "Callable[[Path], None]",
        getattr(synthetic_tool, "_remove_path"),
    )
    corpus_backup = destination.with_name(f"{destination.name}.pre-hf03-backup")
    failure_injected = False

    def fail_once_during_finalization(path: Path) -> None:
        nonlocal failure_injected
        if path == corpus_backup and not failure_injected:
            failure_injected = True
            raise OSError("simulated backup cleanup access race")
        original_remove(path)

    def validate_pair(*, root: Path, destination: Path) -> None:
        del root, destination

    monkeypatch.setattr(
        synthetic_tool,
        "_publish_constructed_pair_under_lock",
        construct_replacement,
    )
    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", validate_pair)
    monkeypatch.setattr(synthetic_tool, "_remove_path", fail_once_during_finalization)
    reconstruct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_reconstruct"),
    )
    recover = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_recover_reconstruction"),
    )

    with pytest.raises(
        ChineseSyntheticCorpusValidationError,
        match="requires journal recovery finalization",
    ):
        reconstruct()
    journal = root / ".chinese-synthetic-reconstruction-v1.json"
    assert json.loads(journal.read_bytes())["phase"] == "replacement_verified"
    assert (destination / "state.txt").read_text(encoding="utf-8") == "new corpus"
    assert receipt.read_text(encoding="utf-8") == "new receipt"

    monkeypatch.setattr(synthetic_tool, "_remove_path", original_remove)
    assert recover() == {
        "recovered": True,
        "recovery_outcome": "replacement_finalized",
    }
    assert (destination / "state.txt").read_text(encoding="utf-8") == "new corpus"
    assert receipt.read_text(encoding="utf-8") == "new receipt"
    assert not journal.exists()
    assert not corpus_backup.exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf03-backup").exists()


def test_invalid_verified_replacement_restores_complete_validated_prior_pair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)
    corpus_backup = destination.with_name(f"{destination.name}.pre-hf03-backup")
    receipt_backup = receipt.with_name(f"{receipt.name}.pre-hf03-backup")
    destination.replace(corpus_backup)
    receipt.replace(receipt_backup)
    destination.mkdir()
    (destination / "state.txt").write_text("invalid new corpus", encoding="utf-8")
    receipt.write_text("invalid new receipt", encoding="utf-8")
    journal = root / ".chinese-synthetic-reconstruction-v1.json"
    journal.write_text(
        '{"phase":"replacement_verified",'
        '"schema_version":"chinese_synthetic_reconstruction_journal_v1"}\n',
        encoding="utf-8",
    )

    def validate_pair(*, root: Path, destination: Path) -> None:
        del root
        if (destination / "state.txt").read_text(encoding="utf-8") != "old corpus":
            raise ChineseSyntheticCorpusValidationError("replacement pair is invalid")
        if receipt.read_text(encoding="utf-8") != "old receipt":
            raise ChineseSyntheticCorpusValidationError("prior receipt is invalid")

    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", validate_pair)
    recover = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_recover_reconstruction"),
    )

    assert recover() == {
        "recovered": True,
        "recovery_outcome": "previous_pair_restored_after_invalid_replacement",
    }
    assert (destination / "state.txt").read_text(encoding="utf-8") == "old corpus"
    assert receipt.read_text(encoding="utf-8") == "old receipt"
    assert not journal.exists()


def test_invalid_verified_replacement_retains_evidence_without_complete_backups(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)
    corpus_backup = destination.with_name(f"{destination.name}.pre-hf03-backup")
    destination.replace(corpus_backup)
    destination.mkdir()
    (destination / "state.txt").write_text("invalid new corpus", encoding="utf-8")
    journal = root / ".chinese-synthetic-reconstruction-v1.json"
    journal.write_text(
        '{"phase":"replacement_verified",'
        '"schema_version":"chinese_synthetic_reconstruction_journal_v1"}\n',
        encoding="utf-8",
    )

    def reject_pair(*, root: Path, destination: Path) -> None:
        del root, destination
        raise ChineseSyntheticCorpusValidationError("replacement pair is invalid")

    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", reject_pair)
    recover = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_recover_reconstruction"),
    )

    with pytest.raises(
        ChineseSyntheticCorpusValidationError,
        match="complete prior backups are unavailable",
    ):
        recover()
    assert journal.is_file()
    assert corpus_backup.is_dir()
    assert receipt.read_text(encoding="utf-8") == "old receipt"


def test_mutation_lock_rejects_a_second_local_owner(tmp_path: Path) -> None:
    root = tmp_path / "external"
    root.mkdir()
    exclusive_mutation = cast(
        "Callable[[Path], AbstractContextManager[None]]",
        getattr(synthetic_tool, "_exclusive_mutation"),
    )

    with exclusive_mutation(root):
        with pytest.raises(
            ChineseSyntheticCorpusValidationError,
            match="mutation is already active",
        ):
            with exclusive_mutation(root):
                pytest.fail("a second mutation owner was admitted")


def test_platform_lock_rejects_a_second_file_handle(tmp_path: Path) -> None:
    lock_path = tmp_path / "mutation.lock"
    lock_path.write_bytes(b"0")
    acquire = cast(
        "Callable[[BinaryIO], None]",
        getattr(synthetic_tool, "_acquire_platform_lock"),
    )
    release = cast(
        "Callable[[BinaryIO], None]",
        getattr(synthetic_tool, "_release_platform_lock"),
    )

    with lock_path.open("r+b") as first, lock_path.open("r+b") as second:
        acquire(first)
        try:
            with pytest.raises(OSError):
                acquire(second)
        finally:
            release(first)
        acquire(second)
        release(second)


def test_sidecar_writers_reject_linked_paths_without_modifying_targets(tmp_path: Path) -> None:
    target = tmp_path / "unrelated.txt"
    target.write_bytes(b"retain")
    journal = tmp_path / ".chinese-synthetic-reconstruction-v1.json"
    temporary = journal.with_suffix(".json.tmp")
    try:
        temporary.hardlink_to(target)
    except OSError as exc:
        pytest.skip(f"hard-link creation is unavailable in this environment: {exc}")

    write_journal = cast(
        "Callable[..., None]",
        getattr(synthetic_tool, "_write_reconstruction_journal"),
    )
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="temporary file requires"):
        write_journal(journal, phase="prepared")
    assert target.read_bytes() == b"retain"

    lock_path = tmp_path / ".chinese-synthetic-mutation-v1.lock"
    lock_path.hardlink_to(target)
    exclusive_mutation = cast(
        "Callable[[Path], AbstractContextManager[None]]",
        getattr(synthetic_tool, "_exclusive_mutation"),
    )
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="single-link regular file"):
        with exclusive_mutation(tmp_path):
            pytest.fail("a linked lock path was admitted")
    assert target.read_bytes() == b"retain"


def test_publish_path_preserves_incomplete_constructor_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    destination = root / "corpus"

    def fail_with_evidence(*, root: Path, first: Path, second: Path) -> None:
        del root, second
        first.mkdir(parents=True)
        (first / "operator-evidence.txt").write_text("retain", encoding="utf-8")
        raise ChineseSyntheticCorpusValidationError("construction did not complete")

    monkeypatch.setattr(
        synthetic_tool,
        "build_chinese_synthetic_public_receipt_v1",
        fail_with_evidence,
    )
    publish = cast(
        "Callable[..., dict[str, object]]",
        getattr(synthetic_tool, "_publish_constructed_pair_under_lock"),
    )
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="did not complete"):
        publish(root=root, destination=destination)

    evidence = root / ".chinese-synthetic-construction-v1" / "proof-a"
    assert (evidence / "operator-evidence.txt").read_text(encoding="utf-8") == "retain"


def _run_cross_process_lock_probe(root: Path) -> subprocess.CompletedProcess[str]:
    script = """
import sys
from pathlib import Path
from tools import kernel_p_phase6_chinese_synthetic_corpus as tool
try:
    with tool._exclusive_mutation(Path(sys.argv[1])):
        pass
except tool.ChineseSyntheticCorpusValidationError:
    raise SystemExit(23)
"""
    return subprocess.run(
        [sys.executable, "-c", script, str(root)],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_platform_lock_is_cross_process_and_released_after_hard_termination(
    tmp_path: Path,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    holder_script = """
import sys
import time
from pathlib import Path
from tools import kernel_p_phase6_chinese_synthetic_corpus as tool
with tool._exclusive_mutation(Path(sys.argv[1])):
    print("locked", flush=True)
    time.sleep(120)
"""
    holder = subprocess.Popen(
        [sys.executable, "-c", holder_script, str(root)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        assert holder.stdout.readline().strip() == "locked"
        assert _run_cross_process_lock_probe(root).returncode == 23
        holder.kill()
        assert holder.wait(timeout=30) != 0
        assert _run_cross_process_lock_probe(root).returncode == 0
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait(timeout=30)
        if holder.stdout is not None:
            holder.stdout.close()
        if holder.stderr is not None:
            holder.stderr.close()


@pytest.mark.parametrize(
    ("crash_stage", "expected_outcome", "pair_remains", "work_remains"),
    [
        ("during_build", "incomplete_construction_rolled_back", False, True),
        ("after_corpus", "incomplete_construction_rolled_back", False, False),
        ("after_receipt", "incomplete_construction_rolled_back", False, False),
        ("after_verified", "construction_finalized", True, False),
    ],
)
def test_construction_journal_recovers_after_process_hard_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    crash_stage: str,
    expected_outcome: str,
    pair_remains: bool,
    work_remains: bool,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    destination = root / "corpus"
    receipt = tmp_path / "receipt.json"
    receipt.write_text("old receipt", encoding="utf-8")
    script = """
import os
import sys
from pathlib import Path
from tools import kernel_p_phase6_chinese_synthetic_corpus as tool
root = Path(sys.argv[1])
destination = Path(sys.argv[2])
receipt = Path(sys.argv[3])
stage = sys.argv[4]
tool._DEFAULT_RECEIPT_PATH = receipt
def publish(*, root, destination, corpus_published=None, receipt_published=None):
    if stage == "during_build":
        evidence = root / ".chinese-synthetic-construction-v1" / "proof-a"
        evidence.mkdir(parents=True)
        (evidence / "operator-evidence.txt").write_text("retain", encoding="utf-8")
        os._exit(91)
    destination.mkdir()
    (destination / "state.txt").write_text("new corpus", encoding="utf-8")
    if corpus_published is not None:
        corpus_published()
    if stage == "after_corpus":
        os._exit(91)
    receipt.write_text("new receipt", encoding="utf-8")
    if receipt_published is not None:
        receipt_published()
    if stage == "after_receipt":
        os._exit(91)
    return {"constructed": True}
tool._publish_constructed_pair_under_lock = publish
tool._validate_current_pair = lambda **kwargs: None
if stage == "after_verified":
    tool._finalize_construction = lambda **kwargs: os._exit(91)
tool._construct_under_lock(root=root, destination=destination)
"""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(root),
            str(destination),
            str(receipt),
            crash_stage,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 91

    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)

    def accept_pair(*, root: Path, destination: Path) -> None:
        del root, destination

    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", accept_pair)
    recover = cast(
        "Callable[..., dict[str, object]]",
        getattr(synthetic_tool, "_recover_construction_under_lock"),
    )
    assert recover(root=root, destination=destination) == {
        "recovered": True,
        "recovery_outcome": expected_outcome,
    }
    assert destination.exists() is pair_remains
    assert (root / ".chinese-synthetic-construction-v1").exists() is work_remains
    assert receipt.read_text(encoding="utf-8") == ("new receipt" if pair_remains else "old receipt")
    assert not (root / ".chinese-synthetic-construction-transaction-v1.json").exists()


def test_cli_construct_runs_real_receipt_bound_transaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    _configure_fake_assets(monkeypatch, root)
    destination = root / "corpus"
    receipt = tmp_path / "receipt.json"
    prior_receipt = b"prior receipt\n"
    receipt.write_bytes(prior_receipt)
    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)
    monkeypatch.setattr(
        synthetic_tool,
        "resolve_chinese_synthetic_corpus_root_v1",
        lambda: root,
    )

    def expected_path(_root: Path) -> Path:
        return destination

    monkeypatch.setattr(
        synthetic_tool,
        "expected_chinese_synthetic_corpus_path_v1",
        expected_path,
    )

    def load_receipt(*, manifest: object) -> dict[str, object]:
        return load_chinese_synthetic_public_receipt_v1(
            receipt,
            manifest=cast("dict[str, object]", manifest),
        )

    monkeypatch.setattr(
        synthetic_tool,
        "load_chinese_synthetic_public_receipt_v1",
        load_receipt,
    )
    original_writer = cast(
        "Callable[..., None]",
        getattr(synthetic_tool, "_write_construction_journal"),
    )
    journal_states: list[tuple[str, bool, str | None, int | None]] = []

    def record_journal(
        path: Path,
        *,
        phase: str,
        prior_receipt_present: bool,
        prior_receipt_sha256: str | None,
        prior_receipt_size: int | None,
    ) -> None:
        journal_states.append(
            (
                phase,
                prior_receipt_present,
                prior_receipt_sha256,
                prior_receipt_size,
            )
        )
        original_writer(
            path,
            phase=phase,
            prior_receipt_present=prior_receipt_present,
            prior_receipt_sha256=prior_receipt_sha256,
            prior_receipt_size=prior_receipt_size,
        )

    monkeypatch.setattr(synthetic_tool, "_write_construction_journal", record_journal)
    construct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_construct"),
    )

    result = construct()

    assert result["constructed"] is True
    manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
    load_chinese_synthetic_public_receipt_v1(receipt, manifest=manifest)
    assert [state[0] for state in journal_states] == [
        "prepared",
        "receipt_backed_up",
        "corpus_published",
        "receipt_published",
        "pair_verified",
    ]
    assert all(state[1] is True for state in journal_states)
    assert {state[2] for state in journal_states} == {_sha256(prior_receipt)}
    assert {state[3] for state in journal_states} == {len(prior_receipt)}
    assert not (root / ".chinese-synthetic-construction-transaction-v1.json").exists()
    assert not (root / ".chinese-synthetic-construction-v1").exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf05-construction-backup").exists()
    assert not receipt.with_suffix(".json.tmp").exists()


def test_invalid_committed_construction_preserves_evidence_when_prior_receipt_identity_is_lost(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    destination = root / "corpus"
    destination.mkdir()
    (destination / "state.txt").write_text("invalid new corpus", encoding="utf-8")
    receipt = tmp_path / "receipt.json"
    receipt.write_text("wrong current receipt", encoding="utf-8")
    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)
    journal = root / ".chinese-synthetic-construction-transaction-v1.json"
    write_journal = cast(
        "Callable[..., None]",
        getattr(synthetic_tool, "_write_construction_journal"),
    )
    prior_receipt = b"prior receipt\n"
    write_journal(
        journal,
        phase="pair_verified",
        prior_receipt_present=True,
        prior_receipt_sha256=_sha256(prior_receipt),
        prior_receipt_size=len(prior_receipt),
    )

    def reject_pair(*, root: Path, destination: Path) -> None:
        del root, destination
        raise ChineseSyntheticCorpusValidationError("replacement pair is invalid")

    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", reject_pair)
    recover = cast(
        "Callable[..., dict[str, object]]",
        getattr(synthetic_tool, "_recover_construction_under_lock"),
    )

    with pytest.raises(
        ChineseSyntheticCorpusValidationError,
        match="prior public receipt identity drifted",
    ):
        recover(root=root, destination=destination)
    assert (destination / "state.txt").read_text(encoding="utf-8") == "invalid new corpus"
    assert receipt.read_text(encoding="utf-8") == "wrong current receipt"
    assert journal.is_file()


@pytest.mark.parametrize("backup_present", [False, True])
def test_legacy_construction_journal_without_identity_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    backup_present: bool,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    destination = root / "corpus"
    destination.mkdir()
    (destination / "state.txt").write_text("invalid new corpus", encoding="utf-8")
    receipt = tmp_path / "receipt.json"
    receipt.write_text("unbound receipt", encoding="utf-8")
    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)
    journal = root / ".chinese-synthetic-construction-transaction-v1.json"
    journal.write_text(
        '{"phase":"pair_verified","prior_receipt_present":true,'
        '"schema_version":"chinese_synthetic_construction_journal_v1"}\n',
        encoding="utf-8",
    )
    receipt_backup = receipt.with_name(f"{receipt.name}.pre-hf05-construction-backup")
    if backup_present:
        receipt_backup.write_text("unbound backup", encoding="utf-8")

    def reject_pair(*, root: Path, destination: Path) -> None:
        del root, destination
        raise ChineseSyntheticCorpusValidationError("replacement pair is invalid")

    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", reject_pair)
    recover = cast(
        "Callable[..., dict[str, object]]",
        getattr(synthetic_tool, "_recover_construction_under_lock"),
    )

    with pytest.raises(
        ChineseSyntheticCorpusValidationError,
        match="legacy construction journal cannot prove prior receipt identity",
    ):
        recover(root=root, destination=destination)
    assert destination.is_dir()
    assert receipt.read_text(encoding="utf-8") == "unbound receipt"
    assert journal.is_file()
    assert receipt_backup.exists() is backup_present


def test_persisted_construction_commit_marker_uses_restart_recovery_decision(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "external"
    root.mkdir()
    destination = root / "corpus"
    receipt = tmp_path / "receipt.json"
    receipt.write_text("old receipt", encoding="utf-8")
    monkeypatch.setattr(synthetic_tool, "_DEFAULT_RECEIPT_PATH", receipt)

    def publish(
        *,
        root: Path,
        destination: Path,
        corpus_published: Callable[[], None] | None = None,
        receipt_published: Callable[[], None] | None = None,
    ) -> dict[str, object]:
        del root
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        if corpus_published is not None:
            corpus_published()
        receipt.write_text("new receipt", encoding="utf-8")
        if receipt_published is not None:
            receipt_published()
        return {"constructed": True}

    def accept_pair(*, root: Path, destination: Path) -> None:
        del root, destination

    original_writer = cast(
        "Callable[..., None]",
        getattr(synthetic_tool, "_write_construction_journal"),
    )

    def persist_commit_then_fail(path: Path, **fields: object) -> None:
        original_writer(path, **fields)
        if fields["phase"] == "pair_verified":
            raise OSError("forced post-replace construction journal failure")

    monkeypatch.setattr(synthetic_tool, "_publish_constructed_pair_under_lock", publish)
    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", accept_pair)
    monkeypatch.setattr(
        synthetic_tool,
        "_write_construction_journal",
        persist_commit_then_fail,
    )
    construct = cast(
        "Callable[..., dict[str, object]]",
        getattr(synthetic_tool, "_construct_under_lock"),
    )

    assert construct(root=root, destination=destination) == {"constructed": True}
    assert (destination / "state.txt").read_text(encoding="utf-8") == "new corpus"
    assert receipt.read_text(encoding="utf-8") == "new receipt"
    assert not (root / ".chinese-synthetic-construction-transaction-v1.json").exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf05-construction-backup").exists()


def test_persisted_reconstruction_commit_marker_uses_restart_recovery_decision(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, destination, receipt = _configure_reconstruction_test(tmp_path, monkeypatch)

    def publish(*, root: Path, destination: Path) -> dict[str, object]:
        del root
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        receipt.write_text("new receipt", encoding="utf-8")
        return {"constructed": True}

    def accept_pair(*, root: Path, destination: Path) -> None:
        del root, destination

    original_writer = cast(
        "Callable[..., None]",
        getattr(synthetic_tool, "_write_reconstruction_journal"),
    )

    def persist_commit_then_fail(path: Path, *, phase: str) -> None:
        original_writer(path, phase=phase)
        if phase == "replacement_verified":
            raise OSError("forced post-replace reconstruction journal failure")

    monkeypatch.setattr(synthetic_tool, "_publish_constructed_pair_under_lock", publish)
    monkeypatch.setattr(synthetic_tool, "_validate_current_pair", accept_pair)
    monkeypatch.setattr(
        synthetic_tool,
        "_write_reconstruction_journal",
        persist_commit_then_fail,
    )
    reconstruct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_reconstruct"),
    )

    assert reconstruct() == {"constructed": True, "reconstructed": True}
    assert (destination / "state.txt").read_text(encoding="utf-8") == "new corpus"
    assert receipt.read_text(encoding="utf-8") == "new receipt"
    assert not (root / ".chinese-synthetic-reconstruction-v1.json").exists()
    assert not destination.with_name(f"{destination.name}.pre-hf03-backup").exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf03-backup").exists()

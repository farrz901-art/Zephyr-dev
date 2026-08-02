from __future__ import annotations

import hashlib
import inspect
import io
import json
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import cast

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
    root, first, second, _ = _construct_two(tmp_path, monkeypatch)

    receipt = build_chinese_synthetic_public_receipt_v1(
        root=root,
        first=first,
        second=second,
    )
    serialized = json.dumps(receipt, ensure_ascii=True, sort_keys=True)

    assert receipt["status"] == "constructed_controlled_regression_only"
    assert receipt["provider_generated_text"] is False
    assert cast("dict[str, object]", receipt["determinism"])["run_count"] == 2
    first_truth = build_chinese_synthetic_case_specs_v1()[0].ground_truth
    assert _json_escaped_text(first_truth) not in serialized
    assert "ground_truth_relative_path" not in serialized
    assert str(tmp_path) not in serialized
    assert "real_world_chinese_release_authority" in cast("list[str]", receipt["blocked_claims"])


def test_public_receipt_requires_two_distinct_verified_run_directories(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, first, second, _ = _construct_two(tmp_path, monkeypatch)

    assert set(inspect.signature(build_chinese_synthetic_public_receipt_v1).parameters) == {
        "first",
        "root",
        "second",
    }
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="two distinct"):
        build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=first,
            second=first,
        )
    next((second / "images").rglob("*.png")).write_bytes(b"not the registered image")
    with pytest.raises(ChineseSyntheticCorpusValidationError, match="artifact content drifted"):
        build_chinese_synthetic_public_receipt_v1(
            root=root,
            first=first,
            second=second,
        )


def test_archival_verification_does_not_require_the_construction_runtime(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, first, second, manifest = _construct_two(tmp_path, monkeypatch)
    receipt = build_chinese_synthetic_public_receipt_v1(
        root=root,
        first=first,
        second=second,
    )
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
    root, first, second, _ = _construct_two(tmp_path, monkeypatch)
    receipt = build_chinese_synthetic_public_receipt_v1(
        root=root,
        first=first,
        second=second,
    )
    receipt["status"] = "real_world_authority"
    del receipt["receipt_sha256"]
    receipt["receipt_sha256"] = _sha256(_canonical_json_bytes(receipt))
    path = tmp_path / "receipt.json"
    path.write_bytes(_canonical_json_bytes(receipt))

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="status drifted"):
        load_chinese_synthetic_public_receipt_v1(path)


def test_reconstruct_failure_restores_corpus_and_public_receipt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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

    def construct_replacement() -> dict[str, object]:
        destination.mkdir()
        (destination / "state.txt").write_text("new corpus", encoding="utf-8")
        receipt.write_text("new receipt", encoding="utf-8")
        return {"constructed": True}

    def reject_replacement(*, root: Path, destination: Path) -> dict[str, object]:
        del root, destination
        raise ChineseSyntheticCorpusValidationError("post-construction verification failed")

    monkeypatch.setattr(synthetic_tool, "_construct", construct_replacement)
    monkeypatch.setattr(
        synthetic_tool,
        "verify_chinese_synthetic_corpus_v1",
        reject_replacement,
    )
    reconstruct = cast(
        "Callable[[], dict[str, object]]",
        getattr(synthetic_tool, "_reconstruct"),
    )

    with pytest.raises(ChineseSyntheticCorpusValidationError, match="post-construction"):
        reconstruct()
    assert (destination / "state.txt").read_text(encoding="utf-8") == "old corpus"
    assert receipt.read_text(encoding="utf-8") == "old receipt"
    assert not destination.with_name(f"{destination.name}.pre-hf01-backup").exists()
    assert not receipt.with_name(f"{receipt.name}.pre-hf02-backup").exists()

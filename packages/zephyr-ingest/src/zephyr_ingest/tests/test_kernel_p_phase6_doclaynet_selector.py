from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_doclaynet_selector as selector
from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    Data01ValidationError,
    assert_acquisition_authorized,
    load_data01_registry,
)
from zephyr_ingest.testing.kernel_p_phase6_doclaynet_selector import (
    DOCLAYNET_SELECTION_SCHEMA_VERSION,
    DOCLAYNET_SELECTOR_ADAPTER_VERSION,
    build_doclaynet_validation_test_selection_v1,
    load_and_validate_doclaynet_selection_manifest_v1,
    write_doclaynet_selection_manifest_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def _png(label: str) -> bytes:
    return _PNG_SIGNATURE + label.encode("ascii")


def _image(image_id: int, filename: str) -> dict[str, object]:
    return {
        "file_name": filename,
        "height": 1025,
        "id": image_id,
        "width": 1025,
    }


def _annotation(annotation_id: int, image_id: int) -> dict[str, object]:
    return {
        "bbox": [0, 0, 1, 1],
        "category_id": 1,
        "id": annotation_id,
        "image_id": image_id,
    }


def _write_coco(
    root: Path,
    *,
    filename: str,
    images: list[dict[str, object]],
    annotations: list[dict[str, object]],
) -> None:
    (root / "COCO" / filename).write_text(
        json.dumps(
            {
                "annotations": annotations,
                "categories": [{"id": 1, "name": "Text"}],
                "images": images,
            },
            ensure_ascii=True,
            sort_keys=True,
        ),
        encoding="utf-8",
    )


def _doclaynet_fixture(tmp_path: Path) -> Path:
    root = tmp_path / "doclaynet"
    (root / "COCO").mkdir(parents=True)
    (root / "PNG").mkdir()
    files = {
        "test-c.png": _png("test-c"),
        "train-only.png": _png("train-only"),
        "unreferenced.png": _png("unreferenced"),
        "val-a.png": _png("val-a"),
        "val-b.png": _png("val-b"),
    }
    for name, content in files.items():
        (root / "PNG" / name).write_bytes(content)
    _write_coco(
        root,
        filename="val.json",
        images=[_image(2, "val-b.png"), _image(1, "val-a.png")],
        annotations=[_annotation(2, 2), _annotation(1, 1)],
    )
    _write_coco(
        root,
        filename="test.json",
        images=[_image(1, "test-c.png")],
        annotations=[_annotation(1, 1)],
    )
    _write_coco(
        root,
        filename="train.json",
        images=[_image(1, "train-only.png")],
        annotations=[_annotation(1, 1)],
    )
    return root


def _tree_hashes(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(item for item in root.rglob("*") if item.is_file())
    }


def test_selector_is_read_only_split_scoped_and_deterministic(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    before = _tree_hashes(root)

    first = build_doclaynet_validation_test_selection_v1(root)
    second = build_doclaynet_validation_test_selection_v1(root)
    payload = first.to_payload()

    assert first == second
    assert _tree_hashes(root) == before
    assert payload["schema_version"] == DOCLAYNET_SELECTION_SCHEMA_VERSION
    assert payload["adapter_version"] == DOCLAYNET_SELECTOR_ADAPTER_VERSION
    assert payload["selected_splits"] == ["validation", "test"]
    assert payload["selected_image_count"] == 3
    assert [item.path for item in first.selected_images] == [
        "PNG/test-c.png",
        "PNG/val-a.png",
        "PNG/val-b.png",
    ]
    assert "PNG/train-only.png" not in {item.path for item in first.selected_images}
    assert "PNG/unreferenced.png" not in {item.path for item in first.selected_images}
    assert [item.path for item in first.annotation_files] == [
        "COCO/val.json",
        "COCO/test.json",
    ]
    assert payload["source_truth_policy"] == "read_only_source_truth_sha256_guarded"
    assert "doclaynet_archive_checksum_verified_not_claimed" in cast(
        "list[str]", payload["nonclaims"]
    )


def test_selection_manifest_round_trip_and_source_drift_fail_closed(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    target = evidence / "doclaynet_selection.json"

    assert write_doclaynet_selection_manifest_v1(root, target=target) == target
    expected = target.read_bytes()
    assert write_doclaynet_selection_manifest_v1(root, target=target) == target
    assert target.read_bytes() == expected
    assert load_and_validate_doclaynet_selection_manifest_v1(
        target, source_root=root
    ) == build_doclaynet_validation_test_selection_v1(root)

    (root / "PNG" / "val-a.png").write_bytes(_png("mutated"))
    with pytest.raises(Data01ValidationError, match="does not match current source truth"):
        load_and_validate_doclaynet_selection_manifest_v1(target, source_root=root)


def test_selection_manifest_rejects_drift_and_source_tree_writes(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    target = evidence / "doclaynet_selection.json"
    write_doclaynet_selection_manifest_v1(root, target=target)
    target.write_text("{}", encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="already exists with drift"):
        write_doclaynet_selection_manifest_v1(root, target=target)
    with pytest.raises(Data01ValidationError, match="must not be written into source truth"):
        write_doclaynet_selection_manifest_v1(
            root,
            target=root / "selection_manifest.json",
        )


def test_selection_manifest_loader_rejects_noncanonical_json(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    target = write_doclaynet_selection_manifest_v1(
        root,
        target=evidence / "doclaynet_selection.json",
    )
    payload = json.loads(target.read_text(encoding="utf-8"))
    target.write_text(json.dumps(payload, indent=7), encoding="utf-8")

    with pytest.raises(Data01ValidationError, match="not canonical JSON"):
        load_and_validate_doclaynet_selection_manifest_v1(target, source_root=root)


def test_selection_manifest_validation_failure_does_not_promote(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _doclaynet_fixture(tmp_path)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    target = evidence / "doclaynet_selection.json"

    def fail_validation(_: Path, *, source_root: Path) -> None:
        del source_root
        raise Data01ValidationError("simulated staging validation failure")

    monkeypatch.setattr(
        selector,
        "load_and_validate_doclaynet_selection_manifest_v1",
        fail_validation,
    )
    with pytest.raises(Data01ValidationError, match="staging validation failure"):
        write_doclaynet_selection_manifest_v1(root, target=target)

    assert not target.exists()
    assert not (evidence / ".doclaynet_selection.json.tmp").exists()


@pytest.mark.parametrize(
    "filename",
    [
        ("../escape.png",),
        ("nested/page.png",),
        (r"nested\page.png",),
        ("C:drive.png",),
        ("CON.png",),
        ("page.jpg",),
        (" page.png",),
        ("page.png ",),
    ],
)
def test_selector_rejects_unsafe_or_non_png_paths(
    tmp_path: Path,
    filename: str,
) -> None:
    root = _doclaynet_fixture(tmp_path)
    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, filename)],
        annotations=[_annotation(1, 1)],
    )

    with pytest.raises(Data01ValidationError):
        build_doclaynet_validation_test_selection_v1(root)


def test_selector_rejects_duplicate_and_cross_split_paths(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, "val-a.png"), _image(2, "val-a.png")],
        annotations=[_annotation(1, 1), _annotation(2, 2)],
    )
    with pytest.raises(Data01ValidationError, match="duplicate image path"):
        build_doclaynet_validation_test_selection_v1(root)

    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, "val-a.png")],
        annotations=[_annotation(1, 1)],
    )
    _write_coco(
        root,
        filename="test.json",
        images=[_image(5, "val-a.png")],
        annotations=[_annotation(1, 5)],
    )
    with pytest.raises(Data01ValidationError, match="split overlap"):
        build_doclaynet_validation_test_selection_v1(root)


def test_selector_rejects_duplicate_ids_and_dangling_annotations(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, "val-a.png"), _image(1, "val-b.png")],
        annotations=[_annotation(1, 1)],
    )
    with pytest.raises(Data01ValidationError, match="duplicate image id"):
        build_doclaynet_validation_test_selection_v1(root)

    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, "val-a.png")],
        annotations=[_annotation(1, 2)],
    )
    with pytest.raises(Data01ValidationError, match="unknown image id"):
        build_doclaynet_validation_test_selection_v1(root)

    _write_coco(
        root,
        filename="val.json",
        images=[_image(1, "val-a.png")],
        annotations=[_annotation(1, 1), _annotation(1, 1)],
    )
    with pytest.raises(Data01ValidationError, match="duplicate annotation id"):
        build_doclaynet_validation_test_selection_v1(root)


def test_selector_rejects_missing_or_spoofed_png(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    (root / "PNG" / "val-a.png").unlink()
    with pytest.raises(Data01ValidationError, match="cannot be resolved"):
        build_doclaynet_validation_test_selection_v1(root)

    (root / "PNG" / "val-a.png").write_bytes(b"not a png")
    with pytest.raises(Data01ValidationError, match="PNG signature"):
        build_doclaynet_validation_test_selection_v1(root)


def test_selector_rejects_symlinked_selected_png_when_available(tmp_path: Path) -> None:
    root = _doclaynet_fixture(tmp_path)
    selected = root / "PNG" / "val-a.png"
    target = root / "PNG" / "target.png"
    selected.unlink()
    target.write_bytes(_png("target"))
    try:
        selected.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(Data01ValidationError, match="regular PNG file"):
        build_doclaynet_validation_test_selection_v1(root)


def test_selector_rejects_malformed_duplicate_key_and_invalid_coco_shape(
    tmp_path: Path,
) -> None:
    root = _doclaynet_fixture(tmp_path)
    (root / "COCO" / "val.json").write_text(
        '{"images": [], "images": [], "annotations": []}',
        encoding="utf-8",
    )
    with pytest.raises(Data01ValidationError, match="duplicate JSON key"):
        build_doclaynet_validation_test_selection_v1(root)

    (root / "COCO" / "val.json").write_bytes(b"\xff")
    with pytest.raises(Data01ValidationError, match="strict UTF-8 JSON"):
        build_doclaynet_validation_test_selection_v1(root)

    _write_coco(root, filename="val.json", images=[], annotations=[])
    with pytest.raises(Data01ValidationError, match="images must not be empty"):
        build_doclaynet_validation_test_selection_v1(root)


def test_registry_records_selector_completion_but_keeps_checksum_gate_closed() -> None:
    doclaynet = load_data01_registry().by_id("doclaynet")

    assert doclaynet.adapter_version == DOCLAYNET_SELECTOR_ADAPTER_VERSION
    assert doclaynet.preflight_blockers == (
        "official 1.0.0 core archive SHA256 is not published in the reviewed first-party sources",
        (
            "validation/test selector is source-defined but not integrated into "
            "direct-archive extraction/acquisition closure"
        ),
    )
    assert doclaynet.acquisition_status == "blocked_missing_upstream_checksum"
    assert doclaynet.manifest_source.archive_sha256 is None
    with pytest.raises(Data01ValidationError, match="acquisition is blocked"):
        assert_acquisition_authorized(doclaynet)


def test_registry_rejects_doclaynet_adapter_or_integration_blocker_drift(
    tmp_path: Path,
) -> None:
    def fresh_payload() -> dict[str, object]:
        return cast(
            "dict[str, object]",
            json.loads(DATA01_DEFAULT_REGISTRY_PATH.read_text(encoding="utf-8")),
        )

    adapter_drift = fresh_payload()
    datasets = cast("list[dict[str, object]]", adapter_drift["datasets"])
    doclaynet = next(item for item in datasets if item["dataset_id"] == "doclaynet")
    doclaynet["adapter_version"] = "data01-doclaynet-noop-v0"
    adapter_path = tmp_path / "adapter-drift.json"
    adapter_path.write_text(json.dumps(adapter_drift), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="adapter version drifted"):
        load_data01_registry(adapter_path)

    blocker_drift = fresh_payload()
    datasets = cast("list[dict[str, object]]", blocker_drift["datasets"])
    doclaynet = next(item for item in datasets if item["dataset_id"] == "doclaynet")
    doclaynet["preflight_blockers"] = [
        "official 1.0.0 core archive SHA256 is not published in the reviewed first-party sources"
    ]
    blocker_path = tmp_path / "blocker-drift.json"
    blocker_path.write_text(json.dumps(blocker_drift), encoding="utf-8")
    with pytest.raises(Data01ValidationError, match="acquisition-integration blocker"):
        load_data01_registry(blocker_path)


def test_runtime_guard_rejects_forged_doclaynet_adapter_and_ready_state() -> None:
    doclaynet = load_data01_registry().by_id("doclaynet")
    forged = replace(
        doclaynet,
        acquisition_status="preflight_ready",
        adapter_version="data01-doclaynet-noop-v0",
        preflight_blockers=(),
        manifest_source=replace(doclaynet.manifest_source, archive_sha256="0" * 64),
    )

    with pytest.raises(Data01ValidationError, match="adapter version drifted"):
        assert_acquisition_authorized(forged)

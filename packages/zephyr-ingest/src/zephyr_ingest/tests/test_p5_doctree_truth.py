from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_doctree_truth as doctree_writer
from uns_stream.paddleocr_candidate import PaddleOcrV5Block
from uns_stream.postprocess.doctree import (
    build_doctree_text_candidate_from_paddleocr_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import validate_doc_tree_v1
from zephyr_core.contracts.v2.public_element_contracts import PublicElementV1
from zephyr_ingest._internal.artifact_manifest import (
    find_unregistered_output_paths_v1,
)
from zephyr_ingest._internal.p5_doctree_truth import (
    P5DocTreeTruthBlockedError,
    P5DocTreeTruthExecutionError,
    P5DocTreeTruthGateConfig,
    enabled_p5_doctree_truth_gate_config_v1,
    write_p5_doctree_truth_artifacts_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]


def _elements() -> list[PublicElementV1]:
    return [
        {
            "schema_version": 1,
            "type": "Title",
            "element_id": "element-title",
            "text": "DocTree title",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "NarrativeText",
            "element_id": "element-body",
            "text": "Bounded truth-layer content.",
            "metadata": {"page_number": 1},
        },
    ]


def _write(out_dir: Path):
    text_candidate = build_doctree_text_candidate_from_paddleocr_v1(
        block=PaddleOcrV5Block(
            block_index=0,
            text="DocTree title",
            confidence=0.97,
            polygon=((0, 0), (100, 0), (100, 10), (0, 10)),
        ),
        source_ref="source:doctree-fixture",
        artifact_ref="artifact:paddle-evidence",
        page_ref="page:0",
    )
    return write_p5_doctree_truth_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g09",
        task_id="task-p5-g09",
        source_ref="source:doctree-fixture",
        source_sha256="a" * 64,
        public_elements=_elements(),
        public_elements_artifact_ref="artifact:elements-jsonl",
        text_candidates=[text_candidate],
        config=enabled_p5_doctree_truth_gate_config_v1(),
    )


def _read_json(path: Path) -> dict[str, object]:
    value: object = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return cast("dict[str, object]", value)


def test_doctree_writer_persists_valid_manifest_accounted_truth_layer(
    tmp_path: Path,
) -> None:
    result = _write(tmp_path / "out")

    assert {path.name for path in result.out_dir.iterdir()} == {
        "document_tree.json",
        "doc_tree_manifest.json",
        "doc_tree_reconciliation_report.json",
        "p5_doctree_evidence.json",
        "p5_doctree_receipt.json",
        "artifact_manifest.json",
    }
    validate_doc_tree_v1(_read_json(result.document_tree_path))
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    assert result.unregistered_output_paths == ()
    assert (
        find_unregistered_output_paths_v1(
            out_dir=result.out_dir,
            manifest=manifest,
        )
        == ()
    )
    descriptors = {descriptor["artifact_kind"]: descriptor for descriptor in manifest["artifacts"]}
    assert frozenset(descriptors) == {
        "p5_document_tree",
        "p5_doc_tree_manifest",
        "p5_doc_tree_reconciliation_report",
        "p5_doc_tree_evidence",
        "p5_doc_tree_receipt",
    }
    assert all(descriptor["visibility"] != "public" for descriptor in descriptors.values())
    assert descriptors["p5_document_tree"]["visibility"] == "internal"
    doc_tree_manifest = _read_json(result.doc_tree_manifest_path)
    assert doc_tree_manifest["visibility"] == "operator"
    assert doc_tree_manifest["document_tree_visibility"] == "internal"
    assert descriptors["p5_doc_tree_reconciliation_report"]["visibility"] == "internal"
    assert descriptors["p5_doc_tree_receipt"]["visibility"] == "evidence"
    assert not (result.out_dir / "markdown.md").exists()
    assert not (result.out_dir / "embeddings.jsonl").exists()
    assert not (result.out_dir / "vectors.jsonl").exists()


def test_doctree_writer_is_deterministic_outside_absolute_manifest_paths(
    tmp_path: Path,
) -> None:
    first = _write(tmp_path / "first")
    second = _write(tmp_path / "second")

    for filename in (
        "document_tree.json",
        "doc_tree_manifest.json",
        "doc_tree_reconciliation_report.json",
        "p5_doctree_evidence.json",
        "p5_doctree_receipt.json",
    ):
        assert (first.out_dir / filename).read_bytes() == (second.out_dir / filename).read_bytes()
    first_descriptors = {
        (
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["sha256"],
            descriptor["visibility"],
        )
        for descriptor in first.artifact_manifest["artifacts"]
    }
    second_descriptors = {
        (
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["sha256"],
            descriptor["visibility"],
        )
        for descriptor in second.artifact_manifest["artifacts"]
    }
    assert first_descriptors == second_descriptors


def test_doctree_writer_is_explicit_and_rejects_contaminated_output(
    tmp_path: Path,
) -> None:
    with pytest.raises(P5DocTreeTruthBlockedError, match="disabled"):
        write_p5_doctree_truth_artifacts_v1(
            out_dir=tmp_path / "disabled",
            run_id="run-p5-g09",
            task_id="task-p5-g09",
            source_ref="source:doctree-fixture",
            source_sha256="a" * 64,
            public_elements=_elements(),
            public_elements_artifact_ref="artifact:elements-jsonl",
            config=P5DocTreeTruthGateConfig(),
        )

    contaminated = tmp_path / "contaminated"
    contaminated.mkdir()
    unexpected = contaminated / "unexpected.txt"
    unexpected.write_text("must remain untouched\n", encoding="utf-8")
    with pytest.raises(P5DocTreeTruthExecutionError, match="not empty"):
        _write(contaminated)
    assert unexpected.read_text(encoding="utf-8") == "must remain untouched\n"


def test_doctree_failure_cleanup_does_not_delete_foreign_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output_root = tmp_path / "fault"
    foreign_path = output_root / "foreign.txt"

    def inject_foreign_output(
        manifest: MinimalArtifactManifestV1,
        *,
        expected_paths: Mapping[str, Path],
    ) -> None:
        assert manifest["artifacts"]
        assert expected_paths
        foreign_path.write_text("foreign\n", encoding="utf-8")
        raise RuntimeError("fault after persistence")

    monkeypatch.setattr(
        doctree_writer,
        "_validate_manifest_hashes",
        inject_foreign_output,
    )

    with pytest.raises(P5DocTreeTruthExecutionError, match="cleanup was incomplete"):
        _write(output_root)

    assert foreign_path.read_text(encoding="utf-8") == "foreign\n"
    assert {path.name for path in output_root.iterdir()} == {"foreign.txt"}

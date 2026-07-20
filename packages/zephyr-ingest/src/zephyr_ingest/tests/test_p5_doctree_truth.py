from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_doctree_truth as doctree_writer
import zephyr_ingest._internal.p5_gliner2_ner_candidate as gliner_gate
import zephyr_ingest._internal.p5_table_layout_candidate as table_layout_gate
from uns_stream.chunking.layout_aware import LayoutAwareChunkerLimits
from uns_stream.gliner2_ner_candidate import (
    GLINER2_NER_MODEL_ID,
    DeterministicGliner2NerProvider,
    Gliner2EntitySpan,
    Gliner2NerInvocationRequest,
    Gliner2NerInvocationResult,
    Gliner2NerRuntimeProfile,
)
from uns_stream.paddleocr_candidate import PaddleOcrV5Block
from uns_stream.postprocess.doctree import (
    build_doctree_text_candidate_from_paddleocr_v1,
)
from uns_stream.table_layout_candidate import (
    MINERU_TABLE_LAYOUT_PROVIDER_ID,
    ProviderLayoutBlockV1,
    build_table_layout_candidate_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import validate_doc_tree_v1
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1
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
from zephyr_ingest._internal.p5_gliner2_ner_candidate import (
    P5Gliner2NerArtifactWriteResult,
    P5Gliner2NerGateConfig,
    P5Gliner2NerRequest,
    enabled_p5_gliner2_ner_gate_config_v1,
    run_p5_gliner2_ner_candidate_v1,
    write_p5_gliner2_ner_artifacts_v1,
)
from zephyr_ingest._internal.p5_layout_aware_chunker import (
    P5LayoutAwareChunkArtifactWriteResult,
    enabled_p5_layout_aware_chunker_gate_config_v1,
    write_p5_layout_aware_chunk_artifacts_v1,
)
from zephyr_ingest._internal.p5_provider_gate import P5ProviderGateResult
from zephyr_ingest._internal.p5_table_layout_candidate import (
    P5TableLayoutRequest,
    enabled_p5_table_layout_gate_config_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]

_MODEL_REVISION = "cc151f5b0ce4f7010c3ae8884527dd43dddf9d21"
_MODEL_TREE_SHA256 = "1" * 64
_GLINER2_VERSION = "1.3.1"
_TRANSFORMERS_VERSION = "4.57.6"
_TORCH_VERSION = "2.8.0"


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
            "text": "Alice Jones works.",
            "metadata": {"page_number": 1},
        },
    ]


@dataclass(frozen=True, slots=True)
class _ApprovedGlinerFixtureProvider:
    def invoke(self, request: Gliner2NerInvocationRequest) -> Gliner2NerInvocationResult:
        text = request.text
        value = "Alice Jones"
        result = DeterministicGliner2NerProvider(
            (
                Gliner2EntitySpan(
                    "person",
                    value,
                    text.index(value),
                    text.index(value) + len(value),
                    0.99,
                ),
            ),
            model_revision=_MODEL_REVISION,
            model_tree_sha256=_MODEL_TREE_SHA256,
        ).invoke(request)
        return replace(
            result,
            runtime_profile=Gliner2NerRuntimeProfile(
                provider_version="1",
                gliner2_version=_GLINER2_VERSION,
                transformers_version=_TRANSFORMERS_VERSION,
                torch_version=_TORCH_VERSION,
                network_guard_installed_before_site=True,
                python_network_guard_operational=True,
                cuda_runtime_operational=False,
                model_id=GLINER2_NER_MODEL_ID,
                model_revision=_MODEL_REVISION,
                model_tree_sha256=_MODEL_TREE_SHA256,
            ),
        )


def _write_g06(
    out_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> P5Gliner2NerArtifactWriteResult:
    request = P5Gliner2NerRequest(
        source_ref="source:doctree-fixture",
        public_element=_elements()[1],
        entity_types=("person",),
    )
    config = enabled_p5_gliner2_ner_gate_config_v1(
        model_revision=_MODEL_REVISION,
        expected_model_tree_sha256=_MODEL_TREE_SHA256,
        expected_gliner2_version=_GLINER2_VERSION,
        expected_transformers_version=_TRANSFORMERS_VERSION,
        expected_torch_version=_TORCH_VERSION,
    )

    def provider_factory(_config: P5Gliner2NerGateConfig) -> _ApprovedGlinerFixtureProvider:
        return _ApprovedGlinerFixtureProvider()

    monkeypatch.setattr(gliner_gate, "_local_provider_from_config", provider_factory)
    result = run_p5_gliner2_ner_candidate_v1(config=config, request=request)
    return write_p5_gliner2_ner_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g09-g06",
        task_id="task-p5-g09-g06",
        request=request,
        result=result,
    )


def _g04_pair() -> tuple[P5TableLayoutRequest, P5ProviderGateResult]:
    request = P5TableLayoutRequest(
        source_ref="source:doctree-fixture",
        artifact_ref="artifact:selected-document",
        input_sha256="a" * 64,
        provider_candidate_ref="p5g03-candidate-doctree-g09",
        task_ref="task:p5-g09",
    )
    candidate = build_table_layout_candidate_v1(
        provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
        provider_candidate_ref=request.provider_candidate_ref,
        provider_evidence_sha256="b" * 64,
        source_ref=request.source_ref,
        artifact_ref=request.artifact_ref,
        blocks=(
            ProviderLayoutBlockV1(0, 0, "title", "DocTree title", (0, 0, 100, 10)),
            ProviderLayoutBlockV1(1, 0, "paragraph", "Alice Jones works.", (0, 20, 100, 40)),
        ),
    )
    build_result = cast(
        "Callable[..., P5ProviderGateResult]",
        getattr(table_layout_gate, "_build_gate_result"),
    )
    result = build_result(
        config=enabled_p5_table_layout_gate_config_v1(),
        request=request,
        candidate=candidate,
        provider_evidence_sha256="b" * 64,
    )
    return request, result


def _write_g08(
    out_dir: Path,
    *,
    limits: LayoutAwareChunkerLimits | None = None,
) -> tuple[P5LayoutAwareChunkArtifactWriteResult, Mapping[str, object]]:
    request, result = _g04_pair()
    context: ModuleRunContextV1 = {
        "schema_version": 1,
        "run_id": "run-p5-g09-g08",
        "workflow_id": "wf-p5-g09-g08",
        "workflow_plan_id": "wfplan_v1_p5g09abcdef1234567890",
        "compile_id": "wfcompile_v1_p5g09abcdef123456",
        "lane_id": "lane-uns",
        "node_id": "layout-chunker",
        "module_id": "chunker",
        "pipeline_version": "p5-g09",
    }
    written = write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g09-g08",
        task_id="task-p5-g09-g08",
        context=context,
        table_layout_request=request,
        table_layout_result=result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(limits=limits),
    )
    return written, result.candidate_payload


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


def test_doctree_writer_binds_real_g06_and_g08_persisted_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    g06 = _write_g06(tmp_path / "g06", monkeypatch)
    g08, layout_candidate = _write_g08(tmp_path / "g08")
    result = write_p5_doctree_truth_artifacts_v1(
        out_dir=tmp_path / "g09",
        run_id="run-p5-g09",
        task_id="task-p5-g09",
        source_ref="source:doctree-fixture",
        source_sha256="a" * 64,
        public_elements=_elements(),
        public_elements_artifact_ref="artifact:elements-jsonl",
        table_layout_candidates=[layout_candidate],
        gliner2_artifacts=[g06],
        layout_chunk_artifacts=[g08],
        config=enabled_p5_doctree_truth_gate_config_v1(),
    )

    g06_ref = next(
        descriptor["artifact_id"]
        for descriptor in g06.manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_gliner2_ner_candidate"
    )
    g08_ref = next(
        descriptor["artifact_id"]
        for descriptor in g08.manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_layout_aware_chunks"
    )
    evidence_refs = result.tree["evidence_refs"]
    assert any(
        evidence["evidence_kind"] == "entity_candidate" and evidence["artifact_ref"] == g06_ref
        for evidence in evidence_refs
    )
    assert any(
        evidence["evidence_kind"] == "layout_chunk"
        and evidence["artifact_ref"] == g08_ref
        and evidence["decision"] == "supporting"
        for evidence in evidence_refs
    )
    paragraph = next(node for node in result.tree["nodes"] if node["node_type"] == "paragraph")
    assert paragraph["entities"]
    assert paragraph["chunk_refs"]


def test_doctree_writer_preserves_g08_nondefault_limit_binding(tmp_path: Path) -> None:
    limits = LayoutAwareChunkerLimits(
        max_pages=8,
        max_regions=20_000,
        max_chunks=40_000,
        max_total_text_chars=4_000_000,
    )
    g08, layout_candidate = _write_g08(tmp_path / "g08", limits=limits)

    result = write_p5_doctree_truth_artifacts_v1(
        out_dir=tmp_path / "g09",
        run_id="run-p5-g09",
        task_id="task-p5-g09",
        source_ref="source:doctree-fixture",
        source_sha256="a" * 64,
        public_elements=_elements(),
        public_elements_artifact_ref="artifact:elements-jsonl",
        table_layout_candidates=[layout_candidate],
        layout_chunk_artifacts=[g08],
        config=enabled_p5_doctree_truth_gate_config_v1(),
    )

    assert any(node["chunk_refs"] for node in result.tree["nodes"])


def test_doctree_writer_rejects_tampered_or_unbound_upstream_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    g06 = _write_g06(tmp_path / "g06", monkeypatch)
    g08, layout_candidate = _write_g08(tmp_path / "g08")
    original_chunks = g08.chunks_path.read_text(encoding="utf-8")
    g08.chunks_path.write_text(original_chunks + "\n", encoding="utf-8")

    with pytest.raises(P5DocTreeTruthExecutionError):
        write_p5_doctree_truth_artifacts_v1(
            out_dir=tmp_path / "tampered-g09",
            run_id="run-p5-g09",
            task_id="task-p5-g09",
            source_ref="source:doctree-fixture",
            source_sha256="a" * 64,
            public_elements=_elements(),
            public_elements_artifact_ref="artifact:elements-jsonl",
            table_layout_candidates=[layout_candidate],
            gliner2_artifacts=[g06],
            layout_chunk_artifacts=[g08],
            config=enabled_p5_doctree_truth_gate_config_v1(),
        )
    assert not (tmp_path / "tampered-g09").exists()

    forged = replace(g06, candidate_path=tmp_path / "artifact-does-not-exist.json")
    with pytest.raises(P5DocTreeTruthExecutionError):
        write_p5_doctree_truth_artifacts_v1(
            out_dir=tmp_path / "forged-g09",
            run_id="run-p5-g09",
            task_id="task-p5-g09",
            source_ref="source:doctree-fixture",
            source_sha256="a" * 64,
            public_elements=_elements(),
            public_elements_artifact_ref="artifact:elements-jsonl",
            gliner2_artifacts=[forged],
            config=enabled_p5_doctree_truth_gate_config_v1(),
        )
    assert not (tmp_path / "forged-g09").exists()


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

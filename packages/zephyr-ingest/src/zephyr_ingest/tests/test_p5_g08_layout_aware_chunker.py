from __future__ import annotations

import inspect
import json
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_layout_aware_chunker as layout_chunk_gate
import zephyr_ingest._internal.p5_table_layout_candidate as table_layout_gate
from uns_stream.chunking.layout_aware import default_layout_aware_chunking_config_v1
from uns_stream.table_layout_candidate import (
    MINERU_TABLE_LAYOUT_PROVIDER_ID,
    ProviderLayoutBlockV1,
    build_table_layout_candidate_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import ChunkingResultV1
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1
from zephyr_ingest._internal.p5_layout_aware_chunker import (
    P5LayoutAwareChunkArtifactWriteResult,
    P5LayoutAwareChunkerBlockedError,
    P5LayoutAwareChunkerExecutionError,
    default_p5_layout_aware_chunker_gate_config_v1,
    enabled_p5_layout_aware_chunker_gate_config_v1,
    write_p5_layout_aware_chunk_artifacts_v1,
)
from zephyr_ingest._internal.p5_provider_gate import P5ProviderGateResult
from zephyr_ingest._internal.p5_table_layout_candidate import (
    P5TableLayoutRequest,
    enabled_p5_table_layout_gate_config_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]


def test_g08_persisted_chunk_reader_uses_uns_owned_runtime_surface() -> None:
    source = inspect.getsource(layout_chunk_gate)
    owning_module = ".".join(("uns_stream", "chunking", "rule_based"))
    legacy_wrapper = ".".join(("zephyr_core", "contracts", "v2", "rule_based_chunker"))

    assert legacy_wrapper not in source
    assert layout_chunk_gate.read_chunks_jsonl_v1.__module__ == owning_module


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run-p5-g08",
        "workflow_id": "wf-p5-g08",
        "workflow_plan_id": "wfplan_v1_p5g08abcdef1234567890",
        "compile_id": "wfcompile_v1_p5g08abcdef123456",
        "lane_id": "lane-uns",
        "node_id": "layout-chunker",
        "module_id": "chunker",
        "pipeline_version": "p5-g08",
    }


def _g04_pair() -> tuple[P5TableLayoutRequest, P5ProviderGateResult]:
    request = P5TableLayoutRequest(
        source_ref="source:selected-document",
        artifact_ref="artifact:selected-document",
        input_sha256="a" * 64,
        provider_candidate_ref="p5g03-candidate-selected",
        task_ref="task:p5-g08",
    )
    candidate = build_table_layout_candidate_v1(
        provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
        provider_candidate_ref=request.provider_candidate_ref,
        provider_evidence_sha256="b" * 64,
        source_ref=request.source_ref,
        artifact_ref=request.artifact_ref,
        blocks=(
            ProviderLayoutBlockV1(0, 0, "title", "Selected title", (0, 0, 100, 10)),
            ProviderLayoutBlockV1(
                1,
                0,
                "paragraph",
                "token=operator-only-not-public",
                (0, 20, 100, 40),
            ),
            ProviderLayoutBlockV1(2, 1, "paragraph", "Second page", (0, 0, 100, 20)),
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


def _write(out_dir: Path) -> P5LayoutAwareChunkArtifactWriteResult:
    request, result = _g04_pair()
    return write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g08",
        task_id="task-p5-g08",
        context=_context(),
        table_layout_request=request,
        table_layout_result=result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(),
    )


def test_g08_writes_manifest_accounted_layout_chunk_evidence(tmp_path: Path) -> None:
    write_result = _write(tmp_path / "g08")
    output_dir = tmp_path / "g08"
    actual_files = {path.name for path in output_dir.iterdir() if path.is_file()}
    assert actual_files == {
        "artifact_manifest.json",
        "chunk_manifest.json",
        "chunks.jsonl",
        "p5_layout_chunk_evidence.json",
        "p5_layout_chunk_receipt.json",
    }
    manifest = json.loads((output_dir / "artifact_manifest.json").read_text(encoding="utf-8"))
    descriptors = cast("list[dict[str, object]]", manifest["artifacts"])
    assert {descriptor["artifact_kind"] for descriptor in descriptors} == {
        "p5_layout_aware_chunks",
        "p5_layout_aware_chunk_manifest",
        "p5_layout_aware_chunk_evidence",
        "p5_layout_aware_chunk_receipt",
    }
    assert {descriptor["visibility"] for descriptor in descriptors} == {
        "operator",
        "internal",
        "evidence",
    }
    assert all(descriptor["visibility"] != "public" for descriptor in descriptors)
    assert write_result.unregistered_output_paths == ()


def test_g08_source_node_page_and_candidate_binding_are_preserved(tmp_path: Path) -> None:
    write_result = _write(tmp_path / "binding")
    chunks = write_result.chunking_result["chunks"]
    request, g04_result = _g04_pair()
    assert all(
        chunk["source"]["source_artifact_id"] == g04_result.candidate_payload["candidate_id"]
        for chunk in chunks
    )
    assert all(
        chunk["source"].get("metadata", {}).get("source_ref") == request.source_ref
        for chunk in chunks
    )
    assert all(chunk["source"].get("source_node_ids") for chunk in chunks)
    assert all(chunk["source"].get("source_page_refs") for chunk in chunks)
    assert all(chunk["source"]["source_element_ids"] == [] for chunk in chunks)
    assert all(
        chunk.get("metadata", {}).get("config_sha256")
        == write_result.chunking_result["manifest"]["config_sha256"]
        for chunk in chunks
    )
    assert (
        write_result.chunking_result["manifest"].get("metadata", {}).get("chunking_config")
        == enabled_p5_layout_aware_chunker_gate_config_v1().chunking_config
    )

    evidence = json.loads(write_result.evidence_path.read_text(encoding="utf-8"))
    assert evidence["source_element_ref_status"] == "not_available"
    assert evidence["candidate_truth_status"] == "candidate_not_truth"
    assert evidence["model_execution_performed"] is False
    assert evidence["embedding_execution_performed"] is False
    assert "DocTree_truth_not_claimed" in evidence["nonclaims"]


def test_g08_repeated_outputs_are_deterministic(tmp_path: Path) -> None:
    first = _write(tmp_path / "first")
    second = _write(tmp_path / "second")
    assert first.chunking_result["chunks"] == second.chunking_result["chunks"]
    first_evidence = json.loads(first.evidence_path.read_text(encoding="utf-8"))
    second_evidence = json.loads(second.evidence_path.read_text(encoding="utf-8"))
    assert first_evidence == second_evidence


def test_g08_disabled_contaminated_and_tampered_inputs_fail_closed(tmp_path: Path) -> None:
    request, result = _g04_pair()
    with pytest.raises(P5LayoutAwareChunkerBlockedError, match="disabled by default"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=tmp_path / "disabled",
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=result,
            config=default_p5_layout_aware_chunker_gate_config_v1(),
        )

    contaminated = tmp_path / "contaminated"
    contaminated.mkdir()
    (contaminated / "unexpected.txt").write_text("unexpected", encoding="utf-8")
    with pytest.raises(P5LayoutAwareChunkerExecutionError, match="not empty"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=contaminated,
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )

    candidate = cast("dict[str, object]", deepcopy(result.candidate_payload))
    orders = cast("list[dict[str, object]]", candidate["reading_order_candidates"])
    cast("list[str]", orders[0]["region_refs"]).reverse()
    tampered = P5ProviderGateResult(
        candidate_payload=candidate,
        evidence_payload=deepcopy(result.evidence_payload),
        public_projection=deepcopy(result.public_projection),
        receipt_payload=deepcopy(result.receipt_payload),
    )
    with pytest.raises(ValueError, match="candidate payload is invalid"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=tmp_path / "tampered",
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=tampered,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )


def test_g08_rejects_secret_and_path_config_metadata_before_output(tmp_path: Path) -> None:
    request, result = _g04_pair()
    config = default_layout_aware_chunking_config_v1()
    config["metadata"] = {
        "api_key": "sk-review-secret",
        "runtime_path": "C:/internal/models/private",
    }
    output_dir = tmp_path / "unsafe-config"

    with pytest.raises(ValueError, match="does not persist arbitrary config metadata"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=output_dir,
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(
                chunking_config=config,
            ),
        )

    assert not output_dir.exists()


def test_g08_rejects_cross_run_manifest_binding_before_output(tmp_path: Path) -> None:
    request, result = _g04_pair()
    output_dir = tmp_path / "cross-run"

    with pytest.raises(ValueError, match="context run_id does not match"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=output_dir,
            run_id="other-run",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )

    assert not output_dir.exists()


def test_g08_uses_immutable_g04_snapshot_across_chunk_and_evidence_planes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, table_layout_result = _g04_pair()
    original_candidate_id = table_layout_result.candidate_payload["candidate_id"]
    original_runner = cast(
        "Callable[..., ChunkingResultV1]",
        layout_chunk_gate.run_layout_aware_chunker_v1,
    )

    def mutating_runner(**kwargs: object) -> ChunkingResultV1:
        chunking_result = original_runner(**kwargs)
        execution_candidate = cast("dict[str, object]", kwargs["candidate_payload"])
        execution_candidate["candidate_id"] = "candidate-mutated-after-execution"
        return chunking_result

    monkeypatch.setattr(layout_chunk_gate, "run_layout_aware_chunker_v1", mutating_runner)
    written = write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=tmp_path / "snapshot",
        run_id="run-p5-g08",
        task_id="task-p5-g08",
        context=_context(),
        table_layout_request=request,
        table_layout_result=table_layout_result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(),
    )
    evidence = json.loads(written.evidence_path.read_text(encoding="utf-8"))
    receipt = json.loads(written.receipt_path.read_text(encoding="utf-8"))

    assert written.chunking_result["manifest"]["source_artifact_id"] == original_candidate_id
    assert evidence["candidate_id"] == original_candidate_id
    assert receipt["candidate_id"] == original_candidate_id
    assert table_layout_result.candidate_payload["candidate_id"] == original_candidate_id


def test_g08_manifest_failure_cleans_partial_output_and_allows_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, table_layout_result = _g04_pair()
    output_dir = tmp_path / "retry"
    original_writer = cast(
        "Callable[..., Path]",
        layout_chunk_gate.write_minimal_artifact_manifest_for_local_run_v1,
    )
    attempts = 0

    def fail_once(**kwargs: object) -> Path:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("simulated manifest write failure")
        return original_writer(**kwargs)

    monkeypatch.setattr(
        layout_chunk_gate,
        "write_minimal_artifact_manifest_for_local_run_v1",
        fail_once,
    )
    with pytest.raises(P5LayoutAwareChunkerExecutionError, match="artifact closure failed"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=output_dir,
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=table_layout_result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )

    assert not output_dir.exists() or not any(output_dir.iterdir())

    written = write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=output_dir,
        run_id="run-p5-g08",
        task_id="task-p5-g08",
        context=_context(),
        table_layout_request=request,
        table_layout_result=table_layout_result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(),
    )
    assert written.unregistered_output_paths == ()


@pytest.mark.parametrize(
    ("filename", "replacement"),
    [
        ("chunks.jsonl", '{"tampered":true}\n'),
        ("chunk_manifest.json", '{"tampered":true}\n'),
    ],
)
def test_g08_rejects_tampered_persisted_chunk_planes_and_allows_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    filename: str,
    replacement: str,
) -> None:
    request, table_layout_result = _g04_pair()
    output_dir = tmp_path / filename.replace(".", "-")
    original_runner = cast(
        "Callable[..., ChunkingResultV1]",
        layout_chunk_gate.run_layout_aware_chunker_v1,
    )
    attempts = 0

    def tamper_once(**kwargs: object) -> ChunkingResultV1:
        nonlocal attempts
        attempts += 1
        chunking_result = original_runner(**kwargs)
        if attempts == 1:
            output_root = Path(cast("str | Path", kwargs["output_dir"]))
            (output_root / filename).write_text(replacement, encoding="utf-8")
        return chunking_result

    monkeypatch.setattr(layout_chunk_gate, "run_layout_aware_chunker_v1", tamper_once)
    with pytest.raises(P5LayoutAwareChunkerExecutionError, match="persisted"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=output_dir,
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=table_layout_result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )

    assert not output_dir.exists() or not any(output_dir.iterdir())
    written = write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=output_dir,
        run_id="run-p5-g08",
        task_id="task-p5-g08",
        context=_context(),
        table_layout_request=request,
        table_layout_result=table_layout_result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(),
    )
    assert written.unregistered_output_paths == ()


def test_g08_revalidates_persisted_chunks_after_manifest_registration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, table_layout_result = _g04_pair()
    output_dir = tmp_path / "registration-tamper"
    original_writer = cast(
        "Callable[..., Path]",
        layout_chunk_gate.write_minimal_artifact_manifest_for_local_run_v1,
    )
    attempts = 0

    def tamper_once_after_registration(**kwargs: object) -> Path:
        nonlocal attempts
        attempts += 1
        manifest_path = original_writer(**kwargs)
        if attempts == 1:
            output_root = cast("Path", kwargs["out_dir"])
            (output_root / "chunks.jsonl").write_text('{"tampered":true}\n', encoding="utf-8")
        return manifest_path

    monkeypatch.setattr(
        layout_chunk_gate,
        "write_minimal_artifact_manifest_for_local_run_v1",
        tamper_once_after_registration,
    )
    with pytest.raises(P5LayoutAwareChunkerExecutionError, match="persisted"):
        write_p5_layout_aware_chunk_artifacts_v1(
            out_dir=output_dir,
            run_id="run-p5-g08",
            task_id="task-p5-g08",
            context=_context(),
            table_layout_request=request,
            table_layout_result=table_layout_result,
            config=enabled_p5_layout_aware_chunker_gate_config_v1(),
        )

    assert not output_dir.exists() or not any(output_dir.iterdir())
    written = write_p5_layout_aware_chunk_artifacts_v1(
        out_dir=output_dir,
        run_id="run-p5-g08",
        task_id="task-p5-g08",
        context=_context(),
        table_layout_request=request,
        table_layout_result=table_layout_result,
        config=enabled_p5_layout_aware_chunker_gate_config_v1(),
    )
    assert written.unregistered_output_paths == ()

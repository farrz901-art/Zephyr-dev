from __future__ import annotations

import base64
import hashlib
import io
import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_document_intelligence_representative_runtime as runtime
import zephyr_ingest._internal.p5_paddleocr_candidate as paddleocr_gate
from uns_stream.mineru_candidate import (
    MINERU_APPROVED_MODEL_TREE_SHA256,
    MineruCandidateBlock,
    MineruInvocationResult,
    MineruRuntimeProfile,
)
from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PaddleOcrV5Block,
    PaddleOcrV5InvocationResult,
    PaddleOcrV5ModelAssets,
)
from uns_stream.qwen_vl_candidate import (
    QwenVlInvocationRequest,
    QwenVlInvocationResult,
    QwenVlRuntimeProfile,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    compute_minimal_workflow_run_sha256_v1,
    validate_minimal_workflow_run_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_descriptor_v1,
    find_unregistered_output_paths_v1,
)
from zephyr_ingest._internal.p5_document_intelligence_representative_runtime import (
    P5RepresentativeRuntimeBlockedError,
    P5RepresentativeRuntimeError,
    P5RepresentativeRuntimeExecutionError,
    P5RepresentativeRuntimeGateConfig,
    P5RepresentativeRuntimeResultV1,
    P5RepresentativeVlmPipelineConfig,
    enabled_p5_representative_runtime_gate_config_v1,
    stable_p5_representative_artifact_fingerprint_v1,
    write_p5_document_intelligence_representative_runtime_v1,
)
from zephyr_ingest._internal.p5_mineru_candidate import (
    P5MineruRequest,
    enabled_p5_mineru_gate_config_v1,
)
from zephyr_ingest._internal.p5_paddleocr_candidate import (
    P5PaddleOcrArtifactWriteResult,
    P5PaddleOcrRequest,
    enabled_p5_paddleocr_gate_config_v1,
)
from zephyr_ingest._internal.p5_provider_gate import P5ProviderGateResult
from zephyr_ingest._internal.p5_qwen_vl_candidate import (
    P5QwenVlGateConfig,
    enabled_p5_qwen_vl_gate_config_v1,
)
from zephyr_ingest._internal.phase2_uns_representative_runtime import (
    Phase2UnsRepresentativeRuntimeResultV1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]

_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


def _read_json(path: Path) -> dict[str, object]:
    payload: object = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _write_resealed_parent_manifest(
    *,
    result: P5RepresentativeRuntimeResultV1,
    manifest: MinimalArtifactManifestV1,
) -> None:
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    result.artifact_manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


def _reseal_parent_after_workflow_change(
    *,
    result: P5RepresentativeRuntimeResultV1,
    workflow: Mapping[str, object],
) -> None:
    workflow_bytes = (
        json.dumps(workflow, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    ).encode("utf-8")
    result.workflow_run_path.write_bytes(workflow_bytes)

    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    workflow_descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_workflow_run"
    ]
    assert len(workflow_descriptors) == 1
    workflow_descriptor = workflow_descriptors[0]
    workflow_descriptor["size_bytes"] = len(workflow_bytes)
    workflow_descriptor["sha256"] = hashlib.sha256(workflow_bytes).hexdigest()
    _write_resealed_parent_manifest(result=result, manifest=manifest)


def _reseal_parent_after_artifact_change(
    *,
    result: P5RepresentativeRuntimeResultV1,
    artifact_kind: str,
) -> None:
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == artifact_kind
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    artifact_bytes = (result.out_dir / descriptor["relative_path"]).read_bytes()
    descriptor["required"] = True
    descriptor["created"] = True
    descriptor["hash_status"] = "hashed"
    descriptor["size_bytes"] = len(artifact_bytes)
    descriptor["sha256"] = hashlib.sha256(artifact_bytes).hexdigest()
    _write_resealed_parent_manifest(result=result, manifest=manifest)


def _remove_artifact_and_reseal_parent(
    *,
    result: P5RepresentativeRuntimeResultV1,
    artifact_kind: str,
) -> None:
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == artifact_kind
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    (result.out_dir / descriptor["relative_path"]).unlink()
    manifest["artifacts"] = [
        item for item in manifest["artifacts"] if item["artifact_kind"] != artifact_kind
    ]
    detector_descriptors = [
        item
        for item in manifest["artifacts"]
        if item["artifact_kind"] == "p5_r01_unregistered_output_detector"
    ]
    assert len(detector_descriptors) == 1
    detector_descriptor = detector_descriptors[0]
    detector_path = result.out_dir / detector_descriptor["relative_path"]
    detector = _read_json(detector_path)
    detector["registered_artifact_count"] = len(manifest["artifacts"])
    detector_bytes = (
        json.dumps(detector, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    ).encode("utf-8")
    detector_path.write_bytes(detector_bytes)
    detector_descriptor["size_bytes"] = len(detector_bytes)
    detector_descriptor["sha256"] = hashlib.sha256(detector_bytes).hexdigest()
    _write_resealed_parent_manifest(result=result, manifest=manifest)


def _write_selected_input(root: Path, *, image_bytes: bytes = _PNG) -> Path:
    (root / "docs" / "nested").mkdir(parents=True)
    (root / "docs" / "a.txt").write_text("Quarterly results\n", encoding="utf-8")
    (root / "docs" / "b.md").write_text("# Revenue\n\nStable growth.\n", encoding="utf-8")
    (root / "docs" / "nested" / "c.markdown").write_text(
        "## Notes\n\nBounded input.\n", encoding="utf-8"
    )
    page = root / "docs" / "page.png"
    page.write_bytes(image_bytes)
    return page


@dataclass(frozen=True, slots=True)
class _FakeAdapter:
    assets: PaddleOcrV5ModelAssets
    temp_root: Path

    def invoke(
        self,
        image_bytes: bytes,
        *,
        timeout_ms: int,
        max_input_bytes: int,
        max_blocks: int,
        max_text_chars: int,
        max_output_bytes: int,
    ) -> PaddleOcrV5InvocationResult:
        assert image_bytes == _PNG
        assert timeout_ms > 0
        assert max_input_bytes >= len(image_bytes)
        assert max_blocks >= 1
        assert max_text_chars >= len("Quarterly results")
        assert max_output_bytes >= 1024
        return PaddleOcrV5InvocationResult(
            blocks=(
                PaddleOcrV5Block(
                    block_index=0,
                    text="Quarterly results",
                    confidence=0.99,
                    polygon=((0, 0), (1, 0), (1, 1), (0, 1)),
                ),
            ),
            raw_output_sha256="a" * 64,
        )


def _install_fake_ocr_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    model_root = tmp_path / "external-runtime" / "models" / "paddleocr" / "ppocrv5"
    detection = model_root / "server-det"
    recognition = model_root / "server-rec"
    detection.mkdir(parents=True)
    recognition.mkdir(parents=True)
    assets = PaddleOcrV5ModelAssets(
        model_root=model_root,
        detection_model_dir=detection,
        recognition_model_dir=recognition,
        manifest_sha256="b" * 64,
        detection_tree_sha256=PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
        recognition_tree_sha256=PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    )
    monkeypatch.setattr(paddleocr_gate, "probe_paddleocr_v5_dependency_v1", lambda: "3.5.0")

    def _resolve_model_root(configured: Path | None) -> Path:
        return configured or model_root

    def _validate_assets(_root: Path) -> PaddleOcrV5ModelAssets:
        return assets

    def _resolve_temp_root(configured: Path | None, *, model_root: Path) -> Path:
        return configured or model_root.parent / "runtime-tmp"

    monkeypatch.setattr(paddleocr_gate, "resolve_paddleocr_v5_model_root_v1", _resolve_model_root)
    monkeypatch.setattr(paddleocr_gate, "validate_paddleocr_v5_model_assets_v1", _validate_assets)
    monkeypatch.setattr(paddleocr_gate, "resolve_paddleocr_v5_temp_root_v1", _resolve_temp_root)
    monkeypatch.setattr(paddleocr_gate, "PaddleOcrV5Adapter", _FakeAdapter)
    return model_root


def _enabled_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> P5RepresentativeRuntimeGateConfig:
    model_root = _install_fake_ocr_runtime(tmp_path, monkeypatch)
    return enabled_p5_representative_runtime_gate_config_v1(
        paddleocr=enabled_p5_paddleocr_gate_config_v1(model_root=model_root)
    )


def _mineru_runtime_profile() -> MineruRuntimeProfile:
    return MineruRuntimeProfile(
        provider_version="3.4.0",
        inference_engine="lmdeploy",
        inference_engine_version="0.11.1",
        torch_version="2.8.0+cu128",
        torchvision_version="0.23.0+cu128",
        torch_cuda_build_version="12.8",
        cuda_toolkit_version="11.8.0",
        cuda_runtime_operational=True,
        cuda_device_count=1,
        cuda_device_index=0,
        cuda_device_name="selected-device",
        cuda_device_capability=(8, 9),
    )


def _fake_mineru_result(
    *,
    config: object,
    request: P5MineruRequest,
) -> P5ProviderGateResult:
    invocation = MineruInvocationResult(
        blocks=(
            MineruCandidateBlock(0, 0, "title", "Quarterly results", (0, 0, 1, 1)),
            MineruCandidateBlock(1, 0, "table", "Item | Amount", (0, 0, 1, 1)),
        ),
        page_count=1,
        raw_output_sha256="b" * 64,
        provider_version="3.4.0",
        runtime_profile=_mineru_runtime_profile(),
    )
    builder = cast(
        "Callable[..., P5ProviderGateResult]",
        getattr(runtime.mineru_gate, "_build_result"),
    )
    return builder(
        config=config,
        request=request,
        invocation=invocation,
        config_sha256="c" * 64,
        model_tree_sha256=MINERU_APPROVED_MODEL_TREE_SHA256,
    )


@dataclass(frozen=True, slots=True)
class _FakeQwenProvider:
    def invoke(self, request: QwenVlInvocationRequest) -> QwenVlInvocationResult:
        generated_text = "The selected region contains a two-column table."
        raw_output = {
            "generated_text": generated_text,
            "finish_reason": "stop",
            "input_token_count": 16,
            "output_token_count": 10,
        }
        raw_output_sha256 = hashlib.sha256(
            json.dumps(
                raw_output,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        return QwenVlInvocationResult(
            generated_text=generated_text,
            raw_output_sha256=raw_output_sha256,
            input_sha256=request.image_sha256,
            prompt_template_sha256=request.prompt_template_sha256,
            finish_reason="stop",
            input_token_count=16,
            output_token_count=10,
            runtime_profile=QwenVlRuntimeProfile(
                provider_version="2",
                transformers_version="4.57.0",
                torch_version="2.8.0",
                network_guard_installed_before_site=True,
                python_network_guard_operational=True,
                cuda_runtime_operational=False,
                cuda_device_name=None,
                model_id="Qwen/Qwen2.5-VL-7B-Instruct",
                model_revision="revision-1",
                model_tree_sha256="d" * 64,
            ),
        )


def _enabled_vlm_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> P5RepresentativeRuntimeGateConfig:
    model_root = _install_fake_ocr_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(runtime.mineru_gate, "run_p5_mineru_candidate_v1", _fake_mineru_result)

    def _provider_from_config(_config: P5QwenVlGateConfig) -> _FakeQwenProvider:
        return _FakeQwenProvider()

    monkeypatch.setattr(
        runtime.qwen_vl_gate,
        "_local_provider_from_config",
        _provider_from_config,
    )
    qwen_config = enabled_p5_qwen_vl_gate_config_v1(
        provider_profile="qwen2.5-vl-local",
        model_revision="revision-1",
        expected_model_tree_sha256="d" * 64,
        expected_transformers_version="4.57.0",
        expected_torch_version="2.8.0",
    )
    return enabled_p5_representative_runtime_gate_config_v1(
        paddleocr=enabled_p5_paddleocr_gate_config_v1(model_root=model_root),
        vlm_pipeline=P5RepresentativeVlmPipelineConfig(
            mineru=enabled_p5_mineru_gate_config_v1(),
            qwen_vl=qwen_config,
        ),
    )


def _run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, name: str
) -> P5RepresentativeRuntimeResultV1:
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    return write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / name,
        run_id="run-p5-r01",
        task_id="task-p5-r01",
        config=_enabled_config(tmp_path, monkeypatch),
    )


def _install_phase2_manifest_tamper(
    monkeypatch: pytest.MonkeyPatch,
    mutate: Callable[[dict[str, object]], None],
) -> None:
    original_writer = runtime.write_phase2_uns_representative_runtime_flow_v1

    def _tampered_writer(
        *,
        input_root: Path,
        out_dir: Path,
        run_id: str = "p2r01-run",
        task_id: str = "p2r01-task",
        max_files: int = 20,
        repeated_run_hashes: Mapping[str, str] | None = None,
    ) -> Phase2UnsRepresentativeRuntimeResultV1:
        result = original_writer(
            input_root=input_root,
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            max_files=max_files,
            repeated_run_hashes=repeated_run_hashes,
        )
        persisted = _read_json(result.artifact_manifest_path)
        mutate(persisted)
        result.artifact_manifest_path.write_text(
            json.dumps(persisted, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        return result

    monkeypatch.setattr(
        runtime,
        "write_phase2_uns_representative_runtime_flow_v1",
        _tampered_writer,
    )


def _assert_manifest_accounted_failed_closure(out_dir: Path) -> None:
    evidence = _read_json(out_dir / runtime.P5_R01_FAILURE_EVIDENCE_FILENAME)
    workflow = validate_minimal_workflow_run_v1(_read_json(out_dir / "workflow_run.min.json"))
    manifest = validate_minimal_artifact_manifest_v1(_read_json(out_dir / "artifact_manifest.json"))
    assert evidence["status"] == "failed"
    assert workflow["status"] == "failed"
    assert find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest) == ()


def test_gate_is_disabled_by_default_without_writing_output(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"

    with pytest.raises(P5RepresentativeRuntimeBlockedError, match="disabled"):
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=tmp_path / "missing",
            page_image_path=tmp_path / "missing.png",
            out_dir=out_dir,
            run_id="run-disabled",
            task_id="task-disabled",
            config=P5RepresentativeRuntimeGateConfig(),
        )

    assert not out_dir.exists()


def test_selected_runtime_writes_manifested_doctree_derived_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="out")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    kinds = {item["artifact_kind"] for item in manifest["artifacts"]}

    assert result.phase2.public_elements
    assert result.mineru is None
    assert result.qwen_vl is None
    assert result.unregistered_output_paths == ()
    assert find_unregistered_output_paths_v1(out_dir=result.out_dir, manifest=manifest) == ()
    assert {
        "p5_r01_p2_uns_uns_elements_jsonl",
        "p5_r01_g02_p5_ocr_candidate",
        "p5_r01_g09_p5_document_tree",
        "p5_r01_g10_p5_doctree_derived_export_manifest",
        "p5_r01_workflow_run",
        "p5_r01_evidence_summary",
    } <= kinds
    assert [step["step_id"] for step in workflow["steps"]] == [
        "source",
        "route",
        "uns_public_baseline",
        "ocr_candidate",
        "vlm_candidate",
        "doctree_reconcile",
        "derived_export",
        "deliver",
    ]
    assert workflow["steps"][4]["status"] == "skipped"
    evidence = _read_json(result.evidence_summary_path)
    assert evidence["truth_layer"] == "DocTreeV1_reconciled"
    assert evidence["candidate_outputs_are_public_truth"] is False
    assert "production_readiness_not_claimed" in cast("list[str]", evidence["nonclaims"])

    source_identity_path = result.out_dir / "source" / runtime.P5_R01_SOURCE_IDENTITY_FILENAME
    source_identity = _read_json(source_identity_path)
    source_identity_sha256 = hashlib.sha256(source_identity_path.read_bytes()).hexdigest()
    route = _read_json(result.out_dir / "route" / "route_decision.min.json")
    assert (
        source_identity["parent_source_sha256"]
        == result.phase2.artifact_manifest["source_ref"]["source_sha256"]
    )
    assert source_identity_sha256 == manifest["source_ref"]["source_sha256"]
    assert source_identity_sha256 == route["source_identity_sha256"]

    child_artifacts = {
        item["artifact_id"]: item for item in result.phase2.artifact_manifest["artifacts"]
    }
    parent_child_artifacts = [
        item
        for item in manifest["artifacts"]
        if item.get("metadata", {}).get("child_stage") == "p2_uns"
        and "child_artifact_id" in item.get("metadata", {})
    ]
    assert parent_child_artifacts
    for descriptor in parent_child_artifacts:
        metadata = descriptor.get("metadata")
        assert metadata is not None
        child_descriptor = child_artifacts[metadata["child_artifact_id"]]
        assert descriptor["producer"] == child_descriptor["producer"]
        assert metadata["origin_producer"] == child_descriptor["producer"]

    public_descriptors = [
        descriptor for descriptor in manifest["artifacts"] if descriptor["visibility"] == "public"
    ]
    assert public_descriptors
    for descriptor in public_descriptors:
        assert descriptor["path"] == descriptor["relative_path"]
        public_payload = json.dumps(descriptor, ensure_ascii=False, sort_keys=True).lower()
        assert str(tmp_path.resolve()).lower() not in public_payload
        for secret_marker in ("api_key", "authorization", "password", "private_key", "token"):
            assert secret_marker not in public_payload


def test_repeated_selected_runtime_has_stable_artifact_fingerprint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    config = _enabled_config(tmp_path, monkeypatch)
    first = write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / "out-first",
        run_id="run-p5-r01",
        task_id="task-p5-r01",
        config=config,
    )
    second = write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / "out-second",
        run_id="run-p5-r01",
        task_id="task-p5-r01",
        config=config,
    )

    assert stable_p5_representative_artifact_fingerprint_v1(
        first
    ) == stable_p5_representative_artifact_fingerprint_v1(second)


def test_selected_vlm_pipeline_composes_candidate_layout_and_chunk_gates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    config = _enabled_vlm_config(tmp_path, monkeypatch)
    result = write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / "out-first",
        run_id="run-p5-r01-vlm",
        task_id="task-p5-r01-vlm",
        config=config,
    )
    repeated = write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / "out-second",
        run_id="run-p5-r01-vlm",
        task_id="task-p5-r01-vlm",
        config=config,
    )
    kinds = {item["artifact_kind"] for item in result.artifact_manifest["artifacts"]}
    step_ids = [step["step_id"] for step in result.workflow_run["steps"]]

    assert result.mineru is not None
    assert result.table_layout is not None
    assert result.qwen_vl is not None
    assert result.layout_chunks is not None
    assert {
        "p5_r01_g03_p5_mineru_candidate",
        "p5_r01_g04_p5_table_layout_candidate",
        "p5_r01_g05_p5_qwen_vl_candidate",
        "p5_r01_g08_p5_layout_aware_chunks",
        "p5_r01_g08_p5_layout_aware_chunk_manifest",
    } <= kinds
    assert step_ids == [
        "source",
        "route",
        "uns_public_baseline",
        "ocr_candidate",
        "document_parser_candidate",
        "layout_candidate",
        "vlm_candidate",
        "layout_chunk",
        "doctree_reconcile",
        "derived_export",
        "deliver",
    ]
    assert result.unregistered_output_paths == ()
    assert stable_p5_representative_artifact_fingerprint_v1(
        result
    ) == stable_p5_representative_artifact_fingerprint_v1(repeated)


def test_child_manifest_self_hash_tamper_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _tamper_self_hash(payload: dict[str, object]) -> None:
        payload["manifest_sha256"] = "0" * 64

    _install_phase2_manifest_tamper(monkeypatch, _tamper_self_hash)
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=tmp_path / "out",
            run_id="run-tampered-self-hash",
            task_id="task-tampered-self-hash",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert "self-hash" in str(exc_info.value.__cause__)


def test_child_manifest_persisted_snapshot_mismatch_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _tamper_snapshot(payload: dict[str, object]) -> None:
        persisted = validate_minimal_artifact_manifest_v1(payload)
        metadata = dict(persisted.get("metadata", {}))
        metadata["tampered_after_return"] = True
        persisted["metadata"] = metadata
        persisted["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(persisted)
        payload.clear()
        payload.update(persisted)

    _install_phase2_manifest_tamper(monkeypatch, _tamper_snapshot)
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=tmp_path / "out",
            run_id="run-tampered-snapshot",
            task_id="task-tampered-snapshot",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert "returned child snapshot" in str(exc_info.value.__cause__)


def test_source_identity_mutation_after_route_is_rejected_by_final_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_writer = runtime.write_p5_paddleocr_artifacts_v1

    def _tampering_writer(
        *,
        out_dir: Path,
        run_id: str,
        task_id: str,
        request: P5PaddleOcrRequest,
        result: P5ProviderGateResult,
    ) -> P5PaddleOcrArtifactWriteResult:
        source_identity_path = out_dir.parent / "source" / runtime.P5_R01_SOURCE_IDENTITY_FILENAME
        source_identity = _read_json(source_identity_path)
        source_identity["tampered_after_route"] = True
        source_identity_path.write_text(
            json.dumps(source_identity, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        return original_writer(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            request=request,
            result=result,
        )

    monkeypatch.setattr(runtime, "write_p5_paddleocr_artifacts_v1", _tampering_writer)
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    out_dir = tmp_path / "out"
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=out_dir,
            run_id="run-source-identity-toctou",
            task_id="task-source-identity-toctou",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert "source identity" in str(exc_info.value.__cause__)
    _assert_manifest_accounted_failed_closure(out_dir)


def test_child_artifact_mutation_after_validation_is_rejected_by_final_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_writer = cast(
        "Callable[..., Path]",
        runtime.write_minimal_workflow_run_for_local_spine_v1,
    )
    mutated = False

    def _tampering_writer(*args: object, **kwargs: object) -> Path:
        nonlocal mutated
        out_dir_value = kwargs.get("out_dir")
        assert isinstance(out_dir_value, Path)
        if not mutated:
            elements_path = out_dir_value / "p2_uns" / "elements.jsonl"
            persisted = elements_path.read_bytes()
            elements_path.write_bytes(b"[" + persisted[1:])
            mutated = True
        return original_writer(*args, **kwargs)

    monkeypatch.setattr(
        runtime,
        "write_minimal_workflow_run_for_local_spine_v1",
        _tampering_writer,
    )
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    out_dir = tmp_path / "out"
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=out_dir,
            run_id="run-child-artifact-toctou",
            task_id="task-child-artifact-toctou",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert "child artifact hash" in str(exc_info.value.__cause__)
    _assert_manifest_accounted_failed_closure(out_dir)


def test_source_identity_mutation_after_final_hash_is_rejected_by_snapshot_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_sha256_path = cast(
        "Callable[[Path], str]",
        getattr(runtime, "_sha256_path"),
    )
    source_hash_calls = 0

    def _tampering_sha256_path(path: Path) -> str:
        nonlocal source_hash_calls
        digest = original_sha256_path(path)
        if path.name == runtime.P5_R01_SOURCE_IDENTITY_FILENAME:
            source_hash_calls += 1
            if source_hash_calls == 2:
                source_identity = _read_json(path)
                source_identity["tampered_after_final_source_hash"] = True
                path.write_text(
                    json.dumps(source_identity, ensure_ascii=False, sort_keys=True, indent=2)
                    + "\n",
                    encoding="utf-8",
                )
        return digest

    monkeypatch.setattr(runtime, "_sha256_path", _tampering_sha256_path)
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    out_dir = tmp_path / "out"
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=out_dir,
            run_id="run-source-final-hash-toctou",
            task_id="task-source-final-hash-toctou",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert source_hash_calls == 2
    assert "snapshot" in str(exc_info.value.__cause__)
    _assert_manifest_accounted_failed_closure(out_dir)


def test_child_mutation_after_final_hash_is_rejected_by_snapshot_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_sha256_path = cast(
        "Callable[[Path], str]",
        getattr(runtime, "_sha256_path"),
    )
    element_hash_calls = 0

    def _tampering_sha256_path(path: Path) -> str:
        nonlocal element_hash_calls
        digest = original_sha256_path(path)
        if path.name == "elements.jsonl" and path.parent.name == "p2_uns":
            element_hash_calls += 1
            if element_hash_calls == 3:
                persisted = path.read_bytes()
                path.write_bytes(b"[" + persisted[1:])
        return digest

    monkeypatch.setattr(runtime, "_sha256_path", _tampering_sha256_path)
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    out_dir = tmp_path / "out"
    with pytest.raises(P5RepresentativeRuntimeExecutionError) as exc_info:
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=out_dir,
            run_id="run-child-final-hash-toctou",
            task_id="task-child-final-hash-toctou",
            config=_enabled_config(tmp_path, monkeypatch),
        )

    assert element_hash_calls == 3
    assert "snapshot" in str(exc_info.value.__cause__)
    _assert_manifest_accounted_failed_closure(out_dir)


def test_post_snapshot_staging_mutation_cannot_change_atomic_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_publish = cast(
        "Callable[..., None]",
        getattr(runtime, "_publish_closure_byte_snapshot"),
    )

    def _tampering_publish(
        *,
        out_dir: Path,
        snapshot: object,
    ) -> None:
        source_path = out_dir / "source" / runtime.P5_R01_SOURCE_IDENTITY_FILENAME
        source_identity = _read_json(source_path)
        source_identity["tampered_after_snapshot_capture"] = True
        source_path.write_text(
            json.dumps(source_identity, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        elements_path = out_dir / "p2_uns" / "elements.jsonl"
        persisted = elements_path.read_bytes()
        elements_path.write_bytes(b"[" + persisted[1:])
        original_publish(out_dir=out_dir, snapshot=snapshot)

    monkeypatch.setattr(runtime, "_publish_closure_byte_snapshot", _tampering_publish)
    result = _run(tmp_path, monkeypatch, name="atomic-publication")

    source_identity = _read_json(
        result.out_dir / "source" / runtime.P5_R01_SOURCE_IDENTITY_FILENAME
    )
    assert "tampered_after_snapshot_capture" not in source_identity
    assert (result.out_dir / "p2_uns" / "elements.jsonl").read_bytes().startswith(b"{")
    assert tuple(tmp_path.glob(".atomic-publication.p5-r01-*")) == ()
    assert (
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)[
            "manifest_sha256"
        ]
        == result.artifact_manifest["manifest_sha256"]
    )


def test_read_time_validator_rejects_post_publication_tamper(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="post-publication-tamper")
    source_path = result.out_dir / "source" / runtime.P5_R01_SOURCE_IDENTITY_FILENAME
    source_identity = _read_json(source_path)
    source_identity["tampered_after_publication"] = True
    source_path.write_text(
        json.dumps(source_identity, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="snapshot"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_workflow_with_stale_self_hash(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="stale-workflow-self-hash")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    workflow["metadata"] = {**workflow.get("metadata", {}), "review_probe": "changed"}
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="workflow snapshot self-hash"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize("ref_field", ["artifact_refs", "evidence_refs"])
def test_read_time_validator_rejects_resealed_unregistered_workflow_refs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ref_field: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"unregistered-{ref_field}")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    if ref_field == "artifact_refs":
        workflow["steps"][0]["artifact_refs"] = ["minart_v1_" + "0" * 64]
    else:
        workflow["steps"][0]["evidence_refs"] = ["minart_v1_" + "0" * 64]
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match=f"workflow snapshot {ref_field}"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize(
    "field_name",
    [
        "workflow_id",
        "workflow_run_id",
        "task_id",
        "profile",
        "artifact_manifest_ref",
    ],
)
def test_read_time_validator_rejects_resealed_workflow_identity_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"workflow-{field_name}")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    if field_name == "workflow_id":
        workflow["workflow_id"] = "other-workflow"
    elif field_name == "workflow_run_id":
        workflow["workflow_run_id"] = "other-run"
    elif field_name == "task_id":
        workflow["task_id"] = "other-task"
    elif field_name == "profile":
        workflow["profile"] = "debug"
    else:
        workflow["artifact_manifest_ref"] = "other-manifest.json"
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="workflow snapshot binding"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_workflow_evidence_graph_claim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-evidence-graph")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    workflow["evidence_graph_ref"] = "minart_v1_" + "0" * 64
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="must not claim an evidence graph"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_reduced_workflow_lineage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-reduced-lineage")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    workflow["steps"] = workflow["steps"][:1]
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="workflow snapshot lineage"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_registered_but_wrong_workflow_ref(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-wrong-registered-ref")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    route_ref = workflow["steps"][1]["artifact_refs"][0]
    workflow["steps"][0]["artifact_refs"] = [route_ref]
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="workflow snapshot lineage"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_workflow_gate_metadata_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-metadata-drift")
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    workflow["metadata"] = {"gate_id": "other-gate"}
    workflow["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(workflow)
    _reseal_parent_after_workflow_change(result=result, workflow=workflow)

    with pytest.raises(P5RepresentativeRuntimeError, match="workflow snapshot binding"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_missing_referenced_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-missing-referenced-evidence")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_evidence_summary"
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    (result.out_dir / descriptor["relative_path"]).unlink()
    descriptor["created"] = False
    descriptor["required"] = False
    descriptor["hash_status"] = "missing"
    descriptor["sha256"] = None
    descriptor["size_bytes"] = None
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="required, created, hashed"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_unhashed_referenced_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-unhashed-referenced-evidence")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_evidence_summary"
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    evidence_path = result.out_dir / descriptor["relative_path"]
    evidence_path.write_text('{"changed":"unvalidated evidence"}\n', encoding="utf-8")
    descriptor["hash_status"] = "not_hashed"
    descriptor["sha256"] = None
    descriptor["size_bytes"] = evidence_path.stat().st_size
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="required, created, hashed"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_forged_hashed_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="workflow-forged-hashed-evidence")
    result.evidence_summary_path.write_text(
        '{"schema_version":1,"evidence_kind":"forged_but_hashed"}\n',
        encoding="utf-8",
    )
    _reseal_parent_after_artifact_change(
        result=result,
        artifact_kind="p5_r01_evidence_summary",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="evidence summary binding"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize(
    "field_name",
    [
        "run_id",
        "source_ref",
        "candidate_stages",
        "selected_hashes",
        "quality_boundary",
        "nonclaims",
    ],
)
def test_read_time_validator_rejects_resealed_evidence_binding_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"workflow-evidence-drift-{field_name}")
    evidence = _read_json(result.evidence_summary_path)
    if field_name == "run_id":
        evidence["run_id"] = "other-run"
    elif field_name == "source_ref":
        evidence["source_ref"] = "source_v1_other"
    elif field_name == "candidate_stages":
        candidate_stages_obj = evidence["candidate_stages"]
        assert isinstance(candidate_stages_obj, dict)
        candidate_stages = cast("dict[str, object]", candidate_stages_obj)
        candidate_stages["paddleocr"] = "not_selected"
    elif field_name == "selected_hashes":
        selected_hashes_obj = evidence["selected_hashes"]
        assert isinstance(selected_hashes_obj, dict)
        selected_hashes = cast("dict[str, object]", selected_hashes_obj)
        selected_hashes["ocr_candidate_sha256"] = "0" * 64
    elif field_name == "quality_boundary":
        evidence["quality_boundary"] = "other-quality-boundary"
    else:
        nonclaims_obj = evidence["nonclaims"]
        assert isinstance(nonclaims_obj, list)
        evidence["nonclaims"] = nonclaims_obj[:-1]
    result.evidence_summary_path.write_text(
        json.dumps(evidence, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    _reseal_parent_after_artifact_change(
        result=result,
        artifact_kind="p5_r01_evidence_summary",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="evidence summary binding"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_missing_quality_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="missing-quality-boundary")
    _remove_artifact_and_reseal_parent(
        result=result,
        artifact_kind="p5_r01_quality_boundary",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="requires exactly one"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_optional_quality_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="optional-quality-boundary")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_quality_boundary"
    ]
    assert len(descriptors) == 1
    descriptors[0]["required"] = False
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="must be required, created, and hashed"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize(
    "field_name",
    ["artifact_id", "visibility", "producer", "media_type", "metadata"],
)
def test_read_time_validator_rejects_resealed_quality_descriptor_ownership_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"quality-descriptor-drift-{field_name}")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_quality_boundary"
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    if field_name == "artifact_id":
        descriptor["artifact_id"] = "minart_v1_" + "0" * 64
    elif field_name == "visibility":
        descriptor["visibility"] = "internal"
    elif field_name == "producer":
        descriptor["producer"] = "forged.quality.owner"
    elif field_name == "media_type":
        descriptor["media_type"] = "text/plain"
    else:
        descriptor["metadata"] = {"authority": "forged"}
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="descriptor ownership"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_relocated_quality_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="relocated-quality-boundary")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    original_path = result.out_dir / "quality" / runtime.P5_R01_QUALITY_BOUNDARY_FILENAME
    relocated_path = result.out_dir / "relocated-quality-boundary.json"
    original_path.replace(relocated_path)
    relocated_descriptor = build_minimal_artifact_descriptor_v1(
        out_dir=result.out_dir,
        run_id=manifest["run_id"],
        task_id=manifest["task_id"],
        spec=MinimalArtifactManifestBuildSpecV1(
            path=relocated_path,
            artifact_kind="p5_r01_quality_boundary",
            visibility="evidence",
            producer="zephyr_ingest.p5_document_intelligence_representative_runtime",
            media_type="application/json",
        ),
    )
    manifest["artifacts"] = [
        relocated_descriptor
        if descriptor["artifact_kind"] == "p5_r01_quality_boundary"
        else descriptor
        for descriptor in manifest["artifacts"]
    ]
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="descriptor ownership"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_forged_quality_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="forged-quality-boundary")
    quality_path = result.out_dir / "quality" / runtime.P5_R01_QUALITY_BOUNDARY_FILENAME
    quality = _read_json(quality_path)
    quality["status"] = "production_quality_authority"
    quality_path.write_text(
        json.dumps(quality, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    _reseal_parent_after_artifact_change(
        result=result,
        artifact_kind="p5_r01_quality_boundary",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="accepted benchmark reference"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize(
    "mutation",
    ["missing_schema_version", "missing_detector_kind", "positive_production_claim"],
)
def test_read_time_validator_rejects_resealed_detector_shape_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"detector-shape-drift-{mutation}")
    detector = _read_json(result.detector_path)
    if mutation == "missing_schema_version":
        detector.pop("schema_version")
    elif mutation == "missing_detector_kind":
        detector.pop("detector_kind")
    else:
        detector["production_readiness"] = True
    result.detector_path.write_text(
        json.dumps(detector, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    _reseal_parent_after_artifact_change(
        result=result,
        artifact_kind="p5_r01_unregistered_output_detector",
    )

    with pytest.raises(P5RepresentativeRuntimeError, match="closed evidence shape"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize("field_name", ["required", "hash_status"])
def test_read_time_validator_rejects_resealed_detector_integrity_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"detector-integrity-drift-{field_name}")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_unregistered_output_detector"
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    if field_name == "required":
        descriptor["required"] = False
    else:
        descriptor["hash_status"] = "not_hashed"
        descriptor["sha256"] = None
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="required, created, and hashed"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


@pytest.mark.parametrize(
    "field_name",
    ["artifact_id", "visibility", "producer", "media_type", "metadata"],
)
def test_read_time_validator_rejects_resealed_detector_descriptor_ownership_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
) -> None:
    result = _run(tmp_path, monkeypatch, name=f"detector-descriptor-drift-{field_name}")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    descriptors = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_r01_unregistered_output_detector"
    ]
    assert len(descriptors) == 1
    descriptor = descriptors[0]
    if field_name == "artifact_id":
        descriptor["artifact_id"] = "minart_v1_" + "0" * 64
    elif field_name == "visibility":
        descriptor["visibility"] = "internal"
        descriptor["path"] = str(result.detector_path.resolve())
    elif field_name == "producer":
        descriptor["producer"] = "forged.detector.owner"
    elif field_name == "media_type":
        descriptor["media_type"] = "text/plain"
    else:
        descriptor["metadata"] = {"authority": "forged"}
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="descriptor ownership"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_read_time_validator_rejects_resealed_relocated_detector(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run(tmp_path, monkeypatch, name="relocated-detector")
    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    relocated_path = result.out_dir / "evidence" / runtime.P5_R01_DETECTOR_FILENAME
    relocated_path.parent.mkdir()
    result.detector_path.replace(relocated_path)
    relocated_descriptor = build_minimal_artifact_descriptor_v1(
        out_dir=result.out_dir,
        run_id=manifest["run_id"],
        task_id=manifest["task_id"],
        spec=MinimalArtifactManifestBuildSpecV1(
            path=relocated_path,
            artifact_kind="p5_r01_unregistered_output_detector",
            visibility="evidence",
            producer="zephyr_ingest.p5_document_intelligence_representative_runtime",
            media_type="application/json",
        ),
    )
    manifest["artifacts"] = [
        relocated_descriptor
        if descriptor["artifact_kind"] == "p5_r01_unregistered_output_detector"
        else descriptor
        for descriptor in manifest["artifacts"]
    ]
    _write_resealed_parent_manifest(result=result, manifest=manifest)

    with pytest.raises(P5RepresentativeRuntimeError, match="descriptor ownership"):
        runtime.validate_p5_document_intelligence_representative_closure_v1(out_dir=result.out_dir)


def test_stage_failure_writes_sanitized_failed_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root)
    config = _enabled_config(tmp_path, monkeypatch)

    def _fail(**_kwargs: object):
        raise RuntimeError("api_key=super-secret C:\\private\\model")

    monkeypatch.setattr(runtime.paddleocr_gate, "run_p5_paddleocr_candidate_v1", _fail)
    out_dir = tmp_path / "out"
    with pytest.raises(P5RepresentativeRuntimeExecutionError, match="g02_ocr_candidate"):
        write_p5_document_intelligence_representative_runtime_v1(
            input_root=input_root,
            page_image_path=page,
            out_dir=out_dir,
            run_id="run-failed",
            task_id="task-failed",
            config=config,
        )

    evidence = _read_json(out_dir / runtime.P5_R01_FAILURE_EVIDENCE_FILENAME)
    workflow = validate_minimal_workflow_run_v1(_read_json(out_dir / "workflow_run.min.json"))
    serialized = json.dumps(evidence, sort_keys=True)
    assert evidence["status"] == "failed"
    assert evidence["error_code"] == "p5_r01_stage_failed"
    assert "super-secret" not in serialized
    assert "private" not in serialized
    assert workflow["status"] == "failed"
    manifest = validate_minimal_artifact_manifest_v1(_read_json(out_dir / "artifact_manifest.json"))
    assert find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest) == ()


@pytest.mark.integration
def test_real_ppocrv5_flows_through_doctree_when_external_runtime_is_enabled(
    tmp_path: Path,
) -> None:
    if os.environ.get("ZEPHYR_P5_OCR_REAL") != "1":
        pytest.skip("real P5-R01 OCR proof requires explicit runtime opt-in")
    model_root_value = os.environ.get("ZEPHYR_PADDLEOCR_MODEL_ROOT")
    if not model_root_value:
        pytest.fail("ZEPHYR_PADDLEOCR_MODEL_ROOT is required for real P5-R01 OCR proof")

    from PIL import Image, ImageDraw, ImageFont

    image = Image.new("RGB", (640, 160), "white")
    draw = ImageDraw.Draw(image)
    draw.text(
        (24, 40),
        "Zephyr OCR 2026",
        fill="black",
        font=ImageFont.load_default(size=48),
    )
    encoded = io.BytesIO()
    image.save(encoded, format="PNG")
    input_root = tmp_path / "input"
    page = _write_selected_input(input_root, image_bytes=encoded.getvalue())
    result = write_p5_document_intelligence_representative_runtime_v1(
        input_root=input_root,
        page_image_path=page,
        out_dir=tmp_path / "out",
        run_id="run-p5-r01-real",
        task_id="task-p5-r01-real",
        config=enabled_p5_representative_runtime_gate_config_v1(
            paddleocr=enabled_p5_paddleocr_gate_config_v1(
                model_root=Path(model_root_value),
                temp_root=tmp_path / "runtime-tmp",
                timeout_ms=120_000,
            )
        ),
    )

    candidate = _read_json(result.paddleocr.candidate_path)
    blocks = cast("list[dict[str, object]]", candidate["blocks"])
    assert blocks
    assert any(str(block["text"]).strip() for block in blocks)
    assert result.doctree.document_tree_path.is_file()
    assert result.derived_export.exports
    assert result.unregistered_output_paths == ()

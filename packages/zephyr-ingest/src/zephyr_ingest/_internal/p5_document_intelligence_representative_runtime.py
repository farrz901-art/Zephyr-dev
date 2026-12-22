from __future__ import annotations

import hashlib
import json
import shutil
import tempfile
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Final, cast

import zephyr_ingest._internal.p5_mineru_candidate as mineru_gate
import zephyr_ingest._internal.p5_paddleocr_candidate as paddleocr_gate
import zephyr_ingest._internal.p5_qwen_vl_candidate as qwen_vl_gate
from uns_stream.mineru_candidate import MineruCandidateBlock
from uns_stream.paddleocr_candidate import PaddleOcrV5Block
from uns_stream.postprocess.doctree import (
    DocTreeTextCandidateV1,
    build_doctree_text_candidate_from_mineru_v1,
    build_doctree_text_candidate_from_paddleocr_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactDescriptorV1,
    MinimalArtifactManifestV1,
    MinimalArtifactSourceRefV1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
    validate_minimal_artifact_source_ref_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MinimalWorkflowRunV1,
    compute_minimal_workflow_run_sha256_v1,
    validate_minimal_workflow_run_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1
from zephyr_core.contracts.v2.route_decision import (
    compute_minimal_route_decision_sha256_v1,
    validate_minimal_route_decision_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_descriptor_v1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MinimalWorkflowStepResultBuildSpecV1,
    build_minimal_workflow_step_result_v1,
    write_minimal_workflow_run_for_local_spine_v1,
)
from zephyr_ingest._internal.p5_doctree_derived_export import (
    P5DocTreeDerivedExportGateConfig,
    P5DocTreeDerivedExportWriteResult,
    enabled_p5_doctree_derived_export_gate_config_v1,
    write_p5_doctree_derived_export_artifacts_v1,
)
from zephyr_ingest._internal.p5_doctree_truth import (
    P5DocTreeArtifactWriteResult,
    enabled_p5_doctree_truth_gate_config_v1,
    write_p5_doctree_truth_artifacts_v1,
)
from zephyr_ingest._internal.p5_layout_aware_chunker import (
    P5LayoutAwareChunkArtifactWriteResult,
    P5LayoutAwareChunkerGateConfig,
    enabled_p5_layout_aware_chunker_gate_config_v1,
    write_p5_layout_aware_chunk_artifacts_v1,
)
from zephyr_ingest._internal.p5_mineru_candidate import (
    P5MineruArtifactWriteResult,
    P5MineruGateConfig,
    P5MineruRequest,
    write_p5_mineru_artifacts_v1,
)
from zephyr_ingest._internal.p5_paddleocr_candidate import (
    P5PaddleOcrArtifactWriteResult,
    P5PaddleOcrGateConfig,
    P5PaddleOcrRequest,
    default_p5_paddleocr_gate_config_v1,
    validate_p5_paddleocr_result_binding_v1,
    write_p5_paddleocr_artifacts_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateResult,
    to_json_safe_p5_provider_payload_v1,
)
from zephyr_ingest._internal.p5_qwen_vl_candidate import (
    P5QwenVlArtifactWriteResult,
    P5QwenVlGateConfig,
    P5QwenVlTargetRequest,
    write_p5_qwen_vl_artifacts_v1,
)
from zephyr_ingest._internal.p5_table_layout_candidate import (
    P5TableLayoutArtifactWriteResult,
    enabled_p5_table_layout_gate_config_v1,
    run_p5_table_layout_from_mineru_result_v1,
    table_layout_request_from_p5_mineru_result_v1,
    write_p5_table_layout_artifacts_v1,
)
from zephyr_ingest._internal.phase2_uns_representative_runtime import (
    Phase2UnsRepresentativeRuntimeResultV1,
    write_phase2_uns_representative_runtime_flow_v1,
)
from zephyr_ingest._internal.route_decision import (
    MinimalRouteDecisionBuildSpecV1,
    write_minimal_route_decision_for_local_spine_v1,
)

P5_R01_EVIDENCE_FILENAME: Final = "p5_r01_evidence_summary.json"
P5_R01_FAILURE_EVIDENCE_FILENAME: Final = "p5_r01_failure_evidence.json"
P5_R01_SOURCE_IDENTITY_FILENAME: Final = "source_identity.json"
P5_R01_DETECTOR_FILENAME: Final = "unregistered_output_detector.json"
P5_R01_QUALITY_BOUNDARY_FILENAME: Final = "p5_q01_quality_boundary.json"
P5_R01_GATE_ID: Final = "Kernel-P-Phase5-P5-R01"
P5_Q01_GATE_ID: Final = "Kernel-P-Phase5-P5-Q01"
P5_Q01_BENCHMARK_ID: Final = "p5-q01-ocr-min-v1"

_PRODUCER: Final = "zephyr_ingest.p5_document_intelligence_representative_runtime"
_DETECTOR_RELATIVE_PATH: Final = P5_R01_DETECTOR_FILENAME
_QUALITY_BOUNDARY_RELATIVE_PATH: Final = f"quality/{P5_R01_QUALITY_BOUNDARY_FILENAME}"
_NONCLAIMS: Final = (
    "process_task_auto_P5_artifact_emission_not_claimed",
    "runner_integrated_P5_callsite_not_claimed",
    "OCR_VLM_candidate_as_public_truth_not_claimed",
    "parser_or_model_quality_authority_not_claimed",
    "default_provider_selection_not_claimed",
    "embedding_vector_runtime_not_claimed",
    "public_API_not_claimed",
    "production_readiness_not_claimed",
    "Kernel_P_Phase5_complete_not_claimed",
)
_DERIVED_EXPORT_PARENT_KINDS: Final = {
    "html": "p5_r01_g10_p5_doctree_derived_html",
    "markdown": "p5_r01_g10_p5_doctree_derived_markdown",
    "text": "p5_r01_g10_p5_doctree_derived_text",
    "latex": "p5_r01_g10_p5_doctree_derived_latex",
}


class P5RepresentativeRuntimeError(ValueError):
    """Base error for the bounded P5-R01 runtime closure."""


class P5RepresentativeRuntimeBlockedError(P5RepresentativeRuntimeError):
    """Raised when the representative runtime was not explicitly enabled."""


class P5RepresentativeRuntimeExecutionError(P5RepresentativeRuntimeError):
    """Raised after a sanitized failed closure has been written."""

    def __init__(self, *, stage: str, out_dir: Path) -> None:
        super().__init__(f"P5-R01 failed during {stage}; inspect the failed closure")
        self.stage = stage
        self.out_dir = out_dir


@dataclass(frozen=True, slots=True)
class P5RepresentativeVlmPipelineConfig:
    mineru: P5MineruGateConfig
    qwen_vl: P5QwenVlGateConfig
    layout_chunker: P5LayoutAwareChunkerGateConfig = field(
        default_factory=enabled_p5_layout_aware_chunker_gate_config_v1
    )


@dataclass(frozen=True, slots=True)
class P5RepresentativeRuntimeGateConfig:
    enabled: bool = False
    paddleocr: P5PaddleOcrGateConfig = field(default_factory=default_p5_paddleocr_gate_config_v1)
    derived_export: P5DocTreeDerivedExportGateConfig = field(
        default_factory=enabled_p5_doctree_derived_export_gate_config_v1
    )
    vlm_pipeline: P5RepresentativeVlmPipelineConfig | None = None


@dataclass(frozen=True, slots=True)
class P5RepresentativeRuntimeResultV1:
    out_dir: Path
    artifact_manifest_path: Path
    workflow_run_path: Path
    evidence_summary_path: Path
    detector_path: Path
    artifact_manifest: MinimalArtifactManifestV1
    workflow_run: MinimalWorkflowRunV1
    phase2: Phase2UnsRepresentativeRuntimeResultV1
    paddleocr: P5PaddleOcrArtifactWriteResult
    doctree: P5DocTreeArtifactWriteResult
    derived_export: P5DocTreeDerivedExportWriteResult
    mineru: P5MineruArtifactWriteResult | None
    table_layout: P5TableLayoutArtifactWriteResult | None
    qwen_vl: P5QwenVlArtifactWriteResult | None
    layout_chunks: P5LayoutAwareChunkArtifactWriteResult | None
    unregistered_output_paths: tuple[Path, ...]


@dataclass(frozen=True, slots=True)
class _ChildClosure:
    stage: str
    out_dir: Path
    manifest_path: Path
    manifest: MinimalArtifactManifestV1


@dataclass(frozen=True, slots=True)
class _ClosureByteSnapshot:
    files: tuple[tuple[str, bytes], ...]


def enabled_p5_representative_runtime_gate_config_v1(
    *,
    paddleocr: P5PaddleOcrGateConfig,
    derived_export: P5DocTreeDerivedExportGateConfig | None = None,
    vlm_pipeline: P5RepresentativeVlmPipelineConfig | None = None,
) -> P5RepresentativeRuntimeGateConfig:
    return P5RepresentativeRuntimeGateConfig(
        enabled=True,
        paddleocr=paddleocr,
        derived_export=(
            derived_export
            if derived_export is not None
            else enabled_p5_doctree_derived_export_gate_config_v1()
        ),
        vlm_pipeline=vlm_pipeline,
    )


def _canonical_json(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(_canonical_json(payload, pretty=True), encoding="utf-8")
    temporary.replace(path)
    return path


def _read_json(path: Path) -> dict[str, object]:
    value: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise P5RepresentativeRuntimeError(f"expected a JSON object at {path.name}")
    return cast("dict[str, object]", value)


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_path(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _stable_token(*parts: object, length: int = 24) -> str:
    return hashlib.sha256(_canonical_json(list(parts)).encode("utf-8")).hexdigest()[:length]


def _validate_input_paths(*, input_root: Path, page_image_path: Path, out_dir: Path) -> None:
    root = input_root.resolve()
    image = page_image_path.resolve()
    output = out_dir.resolve()
    if not root.is_dir():
        raise P5RepresentativeRuntimeError("P5-R01 input_root must be a directory")
    if page_image_path.is_symlink() or not image.is_file():
        raise P5RepresentativeRuntimeError("P5-R01 page image must be a regular file")
    try:
        image.relative_to(root)
    except ValueError as exc:
        raise P5RepresentativeRuntimeError("P5-R01 page image must be under input_root") from exc
    if image.suffix.lower() != ".png":
        raise P5RepresentativeRuntimeError("P5-R01 selected page image must be PNG")
    try:
        output.relative_to(root)
    except ValueError:
        pass
    else:
        raise P5RepresentativeRuntimeError("P5-R01 out_dir must not be under input_root")
    if out_dir.is_symlink():
        raise P5RepresentativeRuntimeError("P5-R01 output directory must not be a symlink")
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise P5RepresentativeRuntimeError("P5-R01 output directory is not empty")


def _source_facts(
    *,
    phase2: Phase2UnsRepresentativeRuntimeResultV1,
    page_image_bytes: bytes,
) -> tuple[dict[str, object], str, str]:
    p2_source = phase2.artifact_manifest["source_ref"]
    p2_source_sha = p2_source["source_sha256"]
    if not isinstance(p2_source_sha, str):
        raise P5RepresentativeRuntimeError("P2 representative source hash is unavailable")
    page_sha = _sha256_bytes(page_image_bytes)
    token = _stable_token(p2_source_sha, page_sha)
    source_ref = f"source:p5r01-{token}"
    page_artifact_ref = f"artifact:p5r01-page-{page_sha[:24]}"
    source_identity: dict[str, object] = {
        "schema_version": 1,
        "identity_kind": "p5_r01_selected_local_document_with_page_image",
        "source_ref": source_ref,
        "parent_source_sha256": p2_source_sha,
        "page_artifact_ref": page_artifact_ref,
        "page_image_sha256": page_sha,
        "path_material_included": False,
        "source_runtime": "phase2_uns_representative_runtime",
    }
    return source_identity, source_ref, page_artifact_ref


def _artifact_path_for_kind(
    *,
    out_dir: Path,
    manifest: MinimalArtifactManifestV1,
    artifact_kind: str,
) -> Path:
    matches = [item for item in manifest["artifacts"] if item["artifact_kind"] == artifact_kind]
    if len(matches) != 1:
        raise P5RepresentativeRuntimeError(
            f"expected exactly one {artifact_kind!r} artifact in child manifest"
        )
    return out_dir / matches[0]["relative_path"]


def _paddle_text_candidates(
    *,
    request: P5PaddleOcrRequest,
    result: P5ProviderGateResult,
) -> tuple[DocTreeTextCandidateV1, ...]:
    validate_p5_paddleocr_result_binding_v1(request=request, result=result)
    candidate = to_json_safe_p5_provider_payload_v1(result.candidate_payload)
    raw_blocks = cast("list[object]", candidate["blocks"])
    converted: list[DocTreeTextCandidateV1] = []
    for raw in raw_blocks:
        block = cast("Mapping[str, object]", raw)
        polygon_values = cast("list[object]", block["polygon"])
        polygon = tuple(
            (
                cast("int", cast("list[object]", point)[0]),
                cast("int", cast("list[object]", point)[1]),
            )
            for point in polygon_values
        )
        converted.append(
            build_doctree_text_candidate_from_paddleocr_v1(
                block=PaddleOcrV5Block(
                    block_index=cast("int", block["block_index"]),
                    text=cast("str", block["text"]),
                    confidence=float(cast("int | float", block["confidence"])),
                    polygon=polygon,
                ),
                source_ref=request.source_ref,
                artifact_ref=request.artifact_ref,
                page_ref=f"page:{request.page_index}",
            )
        )
    return tuple(converted)


def _mineru_text_candidates(
    *,
    request: P5MineruRequest,
    result: P5ProviderGateResult,
) -> tuple[DocTreeTextCandidateV1, ...]:
    candidate = to_json_safe_p5_provider_payload_v1(result.candidate_payload)
    raw_blocks = cast("list[object]", candidate["blocks"])
    converted: list[DocTreeTextCandidateV1] = []
    for raw in raw_blocks:
        block = cast("Mapping[str, object]", raw)
        bbox_value = block["bbox"]
        bbox = None
        if bbox_value is not None:
            values = cast("list[object]", bbox_value)
            bbox = (
                float(cast("int | float", values[0])),
                float(cast("int | float", values[1])),
                float(cast("int | float", values[2])),
                float(cast("int | float", values[3])),
            )
        converted.append(
            build_doctree_text_candidate_from_mineru_v1(
                block=MineruCandidateBlock(
                    block_index=cast("int", block["block_index"]),
                    page_index=cast("int", block["page_index"]),
                    block_kind=cast("str", block["block_kind"]),
                    text=cast("str", block["text"]),
                    bbox=bbox,
                    exact_content_status=cast("str", block["exact_content_status"]),
                ),
                source_ref=request.source_ref,
                artifact_ref=request.artifact_ref,
            )
        )
    return tuple(converted)


def _first_table_target(table_result: P5ProviderGateResult) -> P5QwenVlTargetRequest:
    payload = to_json_safe_p5_provider_payload_v1(table_result.candidate_payload)
    tables = cast("list[object]", payload["table_candidates"])
    if not tables:
        raise P5RepresentativeRuntimeError(
            "P5-R01 selected VLM scenario requires a table candidate"
        )
    first = cast("Mapping[str, object]", tables[0])
    return P5QwenVlTargetRequest(
        candidate_kind="table_description",
        target_kind="table",
        target_ref=cast("str", first["table_id"]),
    )


def _module_context(*, run_id: str) -> ModuleRunContextV1:
    token = _stable_token(run_id, "p5-r01-module", length=24)
    return {
        "schema_version": 1,
        "run_id": run_id,
        "workflow_id": "p5-r01-document-intelligence",
        "workflow_plan_id": f"wfplan_v1_{token}",
        "compile_id": f"wfcompile_v1_{token}",
        "lane_id": "lane-uns",
        "node_id": "layout-chunker",
        "module_id": "chunker",
        "pipeline_version": "p5-r01",
    }


def _read_persisted_manifest(
    path: Path,
    *,
    plane_name: str,
) -> MinimalArtifactManifestV1:
    raw_manifest = _read_json(path)
    manifest = validate_minimal_artifact_manifest_v1(raw_manifest)
    if _canonical_json(raw_manifest) != _canonical_json(manifest):
        raise P5RepresentativeRuntimeError(f"{plane_name} contains unsupported fields")
    if manifest["manifest_sha256"] != compute_minimal_artifact_manifest_sha256_v1(manifest):
        raise P5RepresentativeRuntimeError(f"{plane_name} self-hash is invalid")
    return manifest


def _validate_child_closure(child: _ChildClosure) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    child_root = child.out_dir.resolve()
    manifest_path = child.manifest_path.resolve()
    expected_manifest_path = (child_root / MINIMAL_ARTIFACT_MANIFEST_FILENAME).resolve()
    if child.manifest_path.is_symlink() or manifest_path != expected_manifest_path:
        raise P5RepresentativeRuntimeError("child manifest path is not canonical")
    if not manifest_path.is_file():
        raise P5RepresentativeRuntimeError("persisted child manifest is missing")

    manifest = _read_persisted_manifest(manifest_path, plane_name="persisted child manifest")
    returned_manifest = validate_minimal_artifact_manifest_v1(
        cast("Mapping[str, object]", child.manifest)
    )
    if _canonical_json(manifest) != _canonical_json(returned_manifest):
        raise P5RepresentativeRuntimeError(
            "persisted child manifest does not match the returned child snapshot"
        )

    specs: list[MinimalArtifactManifestBuildSpecV1] = []
    for descriptor in manifest["artifacts"]:
        path = (child_root / descriptor["relative_path"]).resolve()
        try:
            path.relative_to(child_root)
        except ValueError as exc:
            raise P5RepresentativeRuntimeError(
                "child artifact escapes its stage directory"
            ) from exc
        exists = path.is_file()
        if descriptor["created"] != exists:
            raise P5RepresentativeRuntimeError(
                "child artifact creation state does not match reality"
            )
        if descriptor["required"] and not exists:
            raise P5RepresentativeRuntimeError("required child artifact is missing")
        expected_descriptor_path = (
            descriptor["relative_path"] if descriptor["visibility"] == "public" else str(path)
        )
        if descriptor["path"] != expected_descriptor_path:
            raise P5RepresentativeRuntimeError("child artifact descriptor path is inconsistent")
        if exists and descriptor["size_bytes"] != path.stat().st_size:
            raise P5RepresentativeRuntimeError("child artifact size does not match its manifest")
        if not exists and descriptor["size_bytes"] is not None:
            raise P5RepresentativeRuntimeError("missing child artifact has a recorded size")
        if descriptor["hash_status"] == "hashed":
            if not exists or descriptor["sha256"] != _sha256_path(path):
                raise P5RepresentativeRuntimeError(
                    "child artifact hash does not match its manifest"
                )
        elif descriptor["hash_status"] == "missing" and exists:
            raise P5RepresentativeRuntimeError("existing child artifact is marked missing")
        specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=path,
                artifact_kind=f"p5_r01_{child.stage}_{descriptor['artifact_kind']}",
                visibility=descriptor["visibility"],
                producer=descriptor["producer"],
                required=descriptor["required"],
                media_type=descriptor["media_type"],
                hash_status=descriptor["hash_status"],
                metadata={
                    "child_artifact_id": descriptor["artifact_id"],
                    "child_artifact_kind": descriptor["artifact_kind"],
                    "origin_producer": descriptor["producer"],
                    "child_stage": child.stage,
                },
            )
        )
    specs.append(
        MinimalArtifactManifestBuildSpecV1(
            path=manifest_path,
            artifact_kind=f"p5_r01_{child.stage}_artifact_manifest",
            visibility="evidence",
            producer=_PRODUCER,
            media_type="application/json",
            metadata={"child_stage": child.stage},
        )
    )
    return tuple(specs)


def _artifact_ids_by_kind(manifest: MinimalArtifactManifestV1) -> dict[str, tuple[str, ...]]:
    result: dict[str, list[str]] = {}
    for artifact in manifest["artifacts"]:
        result.setdefault(artifact["artifact_kind"], []).append(artifact["artifact_id"])
    return {key: tuple(value) for key, value in result.items()}


def _one_artifact_id(by_kind: Mapping[str, Sequence[str]], kind: str) -> str:
    values = by_kind.get(kind, ())
    if len(values) != 1:
        raise P5RepresentativeRuntimeError(f"P5-R01 manifest requires one {kind!r} artifact")
    return values[0]


def _workflow_steps(
    *,
    manifest: MinimalArtifactManifestV1,
    source_ref: str,
    vlm_selected: bool,
) -> tuple[MinimalWorkflowStepResultBuildSpecV1, ...]:
    by_kind = _artifact_ids_by_kind(manifest)
    doctree_dependencies: tuple[str, ...]
    steps: list[MinimalWorkflowStepResultBuildSpecV1] = [
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="source",
            step_kind="source",
            output_refs=(source_ref,),
            artifact_refs=(
                _one_artifact_id(by_kind, "p5_r01_source_identity"),
                _one_artifact_id(by_kind, "p5_r01_selected_page_image"),
            ),
            output_policy="bounded_local_folder_plus_selected_page_image",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="route",
            step_kind="route",
            depends_on=("source",),
            output_refs=("selected_flow:uns",),
            artifact_refs=(_one_artifact_id(by_kind, "p5_r01_route_decision"),),
            output_policy="local_source_contract_v1",
            metadata={
                "route_runtime_available": True,
                "route_engine_scope": "bounded_selected_p5_document_runtime",
            },
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="uns_public_baseline",
            step_kind="uns",
            flow_kind="uns",
            depends_on=("route",),
            artifact_refs=(_one_artifact_id(by_kind, "p5_r01_p2_uns_uns_elements_jsonl"),),
            output_policy="PublicElementV1_baseline_not_model_output",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="ocr_candidate",
            step_kind="uns",
            flow_kind="uns",
            depends_on=("uns_public_baseline",),
            artifact_refs=(
                _one_artifact_id(by_kind, "p5_r01_g02_p5_ocr_candidate"),
                _one_artifact_id(by_kind, "p5_r01_g02_p5_ocr_provider_receipt"),
            ),
            evidence_refs=(_one_artifact_id(by_kind, "p5_r01_g02_p5_ocr_provider_evidence"),),
            output_policy="candidate_not_truth",
        ),
    ]
    if vlm_selected:
        steps.extend(
            (
                MinimalWorkflowStepResultBuildSpecV1(
                    step_id="document_parser_candidate",
                    step_kind="uns",
                    flow_kind="uns",
                    depends_on=("ocr_candidate",),
                    artifact_refs=(_one_artifact_id(by_kind, "p5_r01_g03_p5_mineru_candidate"),),
                    evidence_refs=(
                        _one_artifact_id(by_kind, "p5_r01_g03_p5_mineru_provider_evidence"),
                    ),
                    output_policy="candidate_not_truth",
                ),
                MinimalWorkflowStepResultBuildSpecV1(
                    step_id="layout_candidate",
                    step_kind="uns",
                    flow_kind="uns",
                    depends_on=("document_parser_candidate",),
                    artifact_refs=(
                        _one_artifact_id(by_kind, "p5_r01_g04_p5_table_layout_candidate"),
                    ),
                    output_policy="candidate_not_truth",
                ),
                MinimalWorkflowStepResultBuildSpecV1(
                    step_id="vlm_candidate",
                    step_kind="uns",
                    flow_kind="uns",
                    depends_on=("layout_candidate",),
                    artifact_refs=(_one_artifact_id(by_kind, "p5_r01_g05_p5_qwen_vl_candidate"),),
                    evidence_refs=(_one_artifact_id(by_kind, "p5_r01_g05_p5_qwen_vl_evidence"),),
                    output_policy="candidate_enrichment_not_truth",
                ),
                MinimalWorkflowStepResultBuildSpecV1(
                    step_id="layout_chunk",
                    step_kind="uns",
                    flow_kind="uns",
                    depends_on=("layout_candidate",),
                    artifact_refs=(
                        _one_artifact_id(by_kind, "p5_r01_g08_p5_layout_aware_chunks"),
                        _one_artifact_id(by_kind, "p5_r01_g08_p5_layout_aware_chunk_manifest"),
                    ),
                    output_policy="layout_aware_chunks_without_vector_runtime",
                ),
            )
        )
        doctree_dependencies = ("ocr_candidate", "vlm_candidate", "layout_chunk")
    else:
        steps.append(
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="vlm_candidate",
                step_kind="uns",
                flow_kind="uns",
                status="skipped",
                depends_on=("ocr_candidate",),
                warnings=("selected_external_vlm_profile_not_configured",),
                output_policy="explicit_optional_provider_boundary",
            )
        )
        doctree_dependencies = ("ocr_candidate", "vlm_candidate")
    steps.extend(
        (
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="doctree_reconcile",
                step_kind="uns",
                flow_kind="uns",
                depends_on=doctree_dependencies,
                artifact_refs=(
                    _one_artifact_id(by_kind, "p5_r01_g09_p5_document_tree"),
                    _one_artifact_id(by_kind, "p5_r01_g09_p5_doc_tree_manifest"),
                ),
                evidence_refs=(_one_artifact_id(by_kind, "p5_r01_g09_p5_doc_tree_evidence"),),
                output_policy="DocTree_reconciled_truth_layer",
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="derived_export",
                step_kind="uns",
                flow_kind="uns",
                depends_on=("doctree_reconcile",),
                artifact_refs=(
                    _one_artifact_id(by_kind, "p5_r01_g10_p5_doctree_derived_export_manifest"),
                ),
                evidence_refs=(
                    _one_artifact_id(by_kind, "p5_r01_g10_p5_doctree_derived_export_evidence"),
                ),
                output_policy="derived_not_canonical_truth",
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="deliver",
                step_kind="deliver",
                depends_on=("derived_export",),
                evidence_refs=(_one_artifact_id(by_kind, "p5_r01_evidence_summary"),),
                output_policy="local_artifact_evidence_closure_only",
                metadata={"destination_runtime": "not_claimed_by_p5_r01"},
            ),
        )
    )
    return tuple(steps)


def _write_parent_manifest(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
    specs: Sequence[MinimalArtifactManifestBuildSpecV1],
    created_at_utc: str,
) -> MinimalArtifactManifestV1:
    path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        profile="operator",
        flow_kind="uns",
        source_ref=source_ref,
        artifacts=specs,
        created_at_utc=created_at_utc,
        metadata={
            "gate_id": P5_R01_GATE_ID,
            "candidate_outputs_are_truth": False,
            "DocTree_is_reconciled_truth_layer": True,
            "derived_exports_are_canonical": False,
        },
    )
    return _read_persisted_manifest(path, plane_name="persisted parent manifest")


def _validate_final_parent_descriptor_reality(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    specs: Sequence[MinimalArtifactManifestBuildSpecV1],
    manifest: MinimalArtifactManifestV1,
) -> None:
    expected = sorted(
        (
            build_minimal_artifact_descriptor_v1(
                out_dir=out_dir,
                run_id=run_id,
                task_id=task_id,
                spec=spec,
            )
            for spec in specs
        ),
        key=lambda descriptor: (
            descriptor["visibility"],
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["producer"],
        ),
    )
    if _canonical_json(expected) != _canonical_json(manifest["artifacts"]):
        raise P5RepresentativeRuntimeError(
            "final parent artifact descriptors do not match persisted artifact reality"
        )


def _one_parent_artifact(
    manifest: MinimalArtifactManifestV1,
    *,
    artifact_kind: str,
) -> MinimalArtifactDescriptorV1:
    matches = [
        artifact for artifact in manifest["artifacts"] if artifact["artifact_kind"] == artifact_kind
    ]
    if len(matches) != 1:
        raise P5RepresentativeRuntimeError(
            f"final parent manifest requires exactly one {artifact_kind} artifact"
        )
    return matches[0]


def _validate_final_success_bindings(
    *,
    manifest: MinimalArtifactManifestV1,
    source_ref: MinimalArtifactSourceRefV1,
    expected_source_identity: Mapping[str, object],
    source_identity_path: Path,
    selected_page_path: Path,
    route_path: Path,
    children: Sequence[_ChildClosure],
) -> None:
    persisted_source_identity = _read_json(source_identity_path)
    if _canonical_json(persisted_source_identity) != _canonical_json(expected_source_identity):
        raise P5RepresentativeRuntimeError(
            "persisted source identity does not match the runtime source snapshot"
        )
    source_identity_sha256 = _sha256_path(source_identity_path)
    page_sha256 = _sha256_path(selected_page_path)
    if (
        source_ref["source_sha256"] != source_identity_sha256
        or manifest["source_ref"] != source_ref
        or persisted_source_identity.get("page_image_sha256") != page_sha256
    ):
        raise P5RepresentativeRuntimeError("final source identity binding is inconsistent")

    raw_route = _read_json(route_path)
    route = validate_minimal_route_decision_v1(raw_route)
    if _canonical_json(raw_route) != _canonical_json(route):
        raise P5RepresentativeRuntimeError("persisted route contains unsupported fields")
    if route["route_decision_sha256"] != compute_minimal_route_decision_sha256_v1(route):
        raise P5RepresentativeRuntimeError("persisted route self-hash is invalid")
    if (
        route["source_ref"] != source_ref["source_id"]
        or route["source_identity_sha256"] != source_identity_sha256
    ):
        raise P5RepresentativeRuntimeError("final route source identity binding is inconsistent")

    source_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_source_identity",
    )
    page_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_selected_page_image",
    )
    route_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_route_decision",
    )
    if (
        source_descriptor.get("sha256") != source_identity_sha256
        or page_descriptor.get("sha256") != page_sha256
        or route_descriptor.get("sha256") != _sha256_path(route_path)
    ):
        raise P5RepresentativeRuntimeError(
            "final source evidence does not match its parent artifact descriptors"
        )

    for child in children:
        _validate_child_closure(child)


def _decode_snapshot_json_object(value: bytes, *, plane_name: str) -> dict[str, object]:
    try:
        payload: object = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P5RepresentativeRuntimeError(f"{plane_name} is not valid UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise P5RepresentativeRuntimeError(f"{plane_name} must be a JSON object")
    return cast("dict[str, object]", payload)


def _snapshot_file_mapping(snapshot: _ClosureByteSnapshot) -> dict[str, bytes]:
    return dict(snapshot.files)


def _snapshot_artifact_sha256(
    *,
    manifest: MinimalArtifactManifestV1,
    files: Mapping[str, bytes],
    artifact_kind: str,
) -> str:
    descriptor = _one_parent_artifact(manifest, artifact_kind=artifact_kind)
    payload = files.get(descriptor["relative_path"])
    if payload is None:
        raise P5RepresentativeRuntimeError(
            f"P5-R01 evidence binding requires persisted {artifact_kind!r} bytes"
        )
    return _sha256_bytes(payload)


def _derived_export_snapshot_hashes(
    *,
    manifest: MinimalArtifactManifestV1,
    files: Mapping[str, bytes],
) -> dict[str, object]:
    result: dict[str, object] = {}
    for export_format, artifact_kind in _DERIVED_EXPORT_PARENT_KINDS.items():
        matches = [
            descriptor
            for descriptor in manifest["artifacts"]
            if descriptor["artifact_kind"] == artifact_kind
        ]
        if len(matches) > 1:
            raise P5RepresentativeRuntimeError(
                "P5-R01 evidence binding has duplicate derived export artifacts"
            )
        if not matches:
            continue
        payload = files.get(matches[0]["relative_path"])
        if payload is None:
            raise P5RepresentativeRuntimeError(
                "P5-R01 evidence binding requires persisted derived export bytes"
            )
        result[export_format] = _sha256_bytes(payload)
    return result


def _validate_quality_boundary_snapshot(
    *,
    manifest: MinimalArtifactManifestV1,
    files: Mapping[str, bytes],
) -> str:
    descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_quality_boundary",
    )
    if (
        not descriptor["required"]
        or not descriptor["created"]
        or descriptor["hash_status"] != "hashed"
        or descriptor["sha256"] is None
        or descriptor["size_bytes"] is None
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 quality boundary must be required, created, and hashed"
        )
    artifact_id_body = (
        f"minimal_artifact_manifest_v1\n{manifest['run_id']}\n{manifest['task_id']}\n"
        "p5_r01_quality_boundary\n"
        f"{_QUALITY_BOUNDARY_RELATIVE_PATH}\nevidence\n{_PRODUCER}\n"
    ).encode("utf-8")
    expected_artifact_id = f"minart_v1_{_sha256_bytes(artifact_id_body)}"
    if (
        descriptor["artifact_id"] != expected_artifact_id
        or descriptor["relative_path"] != _QUALITY_BOUNDARY_RELATIVE_PATH
        or descriptor["visibility"] != "evidence"
        or descriptor["producer"] != _PRODUCER
        or descriptor["media_type"] != "application/json"
        or descriptor.get("metadata") is not None
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 quality boundary descriptor ownership is inconsistent"
        )
    payload = files.get(descriptor["relative_path"])
    if payload is None:
        raise P5RepresentativeRuntimeError("P5-R01 quality boundary snapshot is missing")
    quality_boundary = _decode_snapshot_json_object(
        payload,
        plane_name="P5-R01 quality boundary snapshot",
    )
    expected: dict[str, object] = {
        "schema_version": 1,
        "quality_boundary_kind": "p5_r01_accepted_benchmark_reference",
        "gate_id": P5_Q01_GATE_ID,
        "benchmark_id": P5_Q01_BENCHMARK_ID,
        "status": "accepted_minimal_benchmark_baseline",
        "threshold_defined": False,
        "provider_quality_authority": False,
    }
    if _canonical_json(quality_boundary) != _canonical_json(expected):
        raise P5RepresentativeRuntimeError(
            "P5-R01 quality boundary does not match the accepted benchmark reference"
        )
    return cast("str", quality_boundary["benchmark_id"])


def _validate_detector_snapshot(
    *,
    manifest: MinimalArtifactManifestV1,
    files: Mapping[str, bytes],
) -> None:
    descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_unregistered_output_detector",
    )
    if (
        not descriptor["required"]
        or not descriptor["created"]
        or descriptor["hash_status"] != "hashed"
        or descriptor["sha256"] is None
        or descriptor["size_bytes"] is None
    ):
        raise P5RepresentativeRuntimeError("P5-R01 detector must be required, created, and hashed")
    artifact_id_body = (
        f"minimal_artifact_manifest_v1\n{manifest['run_id']}\n{manifest['task_id']}\n"
        "p5_r01_unregistered_output_detector\n"
        f"{_DETECTOR_RELATIVE_PATH}\nevidence\n{_PRODUCER}\n"
    ).encode("utf-8")
    expected_artifact_id = f"minart_v1_{_sha256_bytes(artifact_id_body)}"
    if (
        descriptor["artifact_id"] != expected_artifact_id
        or descriptor["relative_path"] != _DETECTOR_RELATIVE_PATH
        or descriptor["visibility"] != "evidence"
        or descriptor["producer"] != _PRODUCER
        or descriptor["media_type"] != "application/json"
        or descriptor.get("metadata") is not None
    ):
        raise P5RepresentativeRuntimeError("P5-R01 detector descriptor ownership is inconsistent")
    payload = files.get(descriptor["relative_path"])
    if payload is None:
        raise P5RepresentativeRuntimeError("P5-R01 detector snapshot is missing")
    detector = _decode_snapshot_json_object(
        payload,
        plane_name="P5-R01 detector snapshot",
    )
    expected: dict[str, object] = {
        "schema_version": 1,
        "detector_kind": "p5_r01_unregistered_output_detector",
        "status": "clean",
        "unregistered_output_paths": [],
        "registered_artifact_count": len(manifest["artifacts"]),
    }
    if _canonical_json(detector) != _canonical_json(expected):
        raise P5RepresentativeRuntimeError(
            "P5-R01 detector snapshot does not match the closed evidence shape"
        )


def _validate_evidence_summary_snapshot(
    *,
    evidence: Mapping[str, object],
    manifest: MinimalArtifactManifestV1,
    files: Mapping[str, bytes],
    quality_boundary_id: str,
) -> None:
    source_ref = manifest["source_ref"]["source_id"]
    if source_ref is None:
        raise P5RepresentativeRuntimeError(
            "P5-R01 evidence binding requires a stable parent source identity"
        )
    artifact_kinds = {descriptor["artifact_kind"] for descriptor in manifest["artifacts"]}
    expected: dict[str, object] = {
        "schema_version": 1,
        "evidence_kind": "p5_document_intelligence_representative_runtime_v1",
        "gate_id": P5_R01_GATE_ID,
        "run_id": manifest["run_id"],
        "task_id": manifest["task_id"],
        "source_ref": source_ref,
        "selected_flow": "uns",
        "public_baseline_source": "phase2_uns_representative_runtime",
        "candidate_stages": {
            "paddleocr": "executed",
            "mineru": (
                "executed" if "p5_r01_g03_p5_mineru_candidate" in artifact_kinds else "not_selected"
            ),
            "table_layout": (
                "executed"
                if "p5_r01_g04_p5_table_layout_candidate" in artifact_kinds
                else "not_selected"
            ),
            "qwen_vl": (
                "executed"
                if "p5_r01_g05_p5_qwen_vl_candidate" in artifact_kinds
                else "not_selected"
            ),
            "layout_chunker": (
                "executed"
                if "p5_r01_g08_p5_layout_aware_chunks" in artifact_kinds
                else "not_selected"
            ),
            "gliner2": "accepted_gate_not_selected_by_p5_r01",
            "qwen3_embedding": "accepted_gate_not_selected_by_p5_r01",
        },
        "truth_layer": "DocTreeV1_reconciled",
        "candidate_outputs_are_public_truth": False,
        "derived_export_canonical": False,
        "quality_boundary": quality_boundary_id,
        "selected_hashes": {
            "page_image_sha256": _snapshot_artifact_sha256(
                manifest=manifest,
                files=files,
                artifact_kind="p5_r01_selected_page_image",
            ),
            "elements_jsonl_sha256": _snapshot_artifact_sha256(
                manifest=manifest,
                files=files,
                artifact_kind="p5_r01_p2_uns_uns_elements_jsonl",
            ),
            "ocr_candidate_sha256": _snapshot_artifact_sha256(
                manifest=manifest,
                files=files,
                artifact_kind="p5_r01_g02_p5_ocr_candidate",
            ),
            "document_tree_sha256": _snapshot_artifact_sha256(
                manifest=manifest,
                files=files,
                artifact_kind="p5_r01_g09_p5_document_tree",
            ),
            "derived_export_hashes": _derived_export_snapshot_hashes(
                manifest=manifest,
                files=files,
            ),
        },
        "runtime_observation_claim": "not_inferred_from_portable_execution",
        "nonclaims": list(_NONCLAIMS),
    }
    if _canonical_json(evidence) != _canonical_json(expected):
        raise P5RepresentativeRuntimeError(
            "P5-R01 evidence summary binding does not match the closure snapshot"
        )


def _capture_closure_byte_snapshot(out_dir: Path) -> _ClosureByteSnapshot:
    root = out_dir.resolve()
    if out_dir.is_symlink() or not root.is_dir():
        raise P5RepresentativeRuntimeError("P5-R01 closure root is not a regular directory")
    captured: dict[str, bytes] = {}
    for path in root.rglob("*"):
        if path.is_symlink():
            raise P5RepresentativeRuntimeError("P5-R01 closure contains a symlink")
        if not path.is_file():
            continue
        resolved = path.resolve()
        try:
            relative_path = resolved.relative_to(root).as_posix()
        except ValueError as exc:
            raise P5RepresentativeRuntimeError(
                "P5-R01 closure artifact escapes the output directory"
            ) from exc
        if relative_path in captured:
            raise P5RepresentativeRuntimeError("P5-R01 closure contains duplicate artifact paths")
        captured[relative_path] = path.read_bytes()
    return _ClosureByteSnapshot(files=tuple(sorted(captured.items())))


def _safe_snapshot_relative_path(value: str, *, plane_name: str) -> PurePosixPath:
    relative = PurePosixPath(value)
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise P5RepresentativeRuntimeError(f"{plane_name} has an unsafe relative path")
    return relative


def _snapshot_descriptor_bytes(
    *,
    descriptor: MinimalArtifactDescriptorV1,
    out_dir: Path,
    files: Mapping[str, bytes],
    stage_root: PurePosixPath | None = None,
    plane_name: str,
) -> bytes | None:
    local_relative = _safe_snapshot_relative_path(
        descriptor["relative_path"],
        plane_name=plane_name,
    )
    root_relative = stage_root or PurePosixPath()
    closure_relative = root_relative / local_relative
    closure_relative_path = closure_relative.as_posix()
    payload = files.get(closure_relative_path)
    exists = payload is not None
    if descriptor["created"] is not exists:
        raise P5RepresentativeRuntimeError(f"{plane_name} creation state does not match snapshot")
    if descriptor["required"] and not exists:
        raise P5RepresentativeRuntimeError(f"{plane_name} required artifact is missing")

    descriptor_root = out_dir.joinpath(*root_relative.parts)
    expected_path = (
        local_relative.as_posix()
        if descriptor["visibility"] == "public"
        else str(descriptor_root.joinpath(*local_relative.parts).resolve())
    )
    if descriptor["path"] != expected_path:
        raise P5RepresentativeRuntimeError(f"{plane_name} path does not match snapshot ownership")

    expected_size = len(payload) if payload is not None else None
    if descriptor["size_bytes"] != expected_size:
        raise P5RepresentativeRuntimeError(f"{plane_name} size does not match snapshot")
    if descriptor["hash_status"] == "hashed":
        if payload is None or descriptor["sha256"] != _sha256_bytes(payload):
            raise P5RepresentativeRuntimeError(f"{plane_name} hash does not match snapshot")
    elif descriptor["hash_status"] == "missing":
        if payload is not None or descriptor["sha256"] is not None:
            raise P5RepresentativeRuntimeError(f"{plane_name} missing state is inconsistent")
    elif descriptor["sha256"] is not None:
        raise P5RepresentativeRuntimeError(f"{plane_name} non-hashed artifact has a digest")
    return payload


def _validated_manifest_from_snapshot(
    value: bytes,
    *,
    plane_name: str,
) -> MinimalArtifactManifestV1:
    raw_manifest = _decode_snapshot_json_object(value, plane_name=plane_name)
    manifest = validate_minimal_artifact_manifest_v1(raw_manifest)
    if _canonical_json(raw_manifest) != _canonical_json(manifest):
        raise P5RepresentativeRuntimeError(f"{plane_name} contains unsupported fields")
    if manifest["manifest_sha256"] != compute_minimal_artifact_manifest_sha256_v1(manifest):
        raise P5RepresentativeRuntimeError(f"{plane_name} self-hash is invalid")
    return manifest


def _child_manifest_parent_descriptors(
    manifest: MinimalArtifactManifestV1,
) -> dict[str, MinimalArtifactDescriptorV1]:
    result: dict[str, MinimalArtifactDescriptorV1] = {}
    for descriptor in manifest["artifacts"]:
        metadata = descriptor.get("metadata")
        if not isinstance(metadata, Mapping):
            continue
        stage = metadata.get("child_stage")
        if not isinstance(stage, str):
            continue
        if descriptor["artifact_kind"] != f"p5_r01_{stage}_artifact_manifest":
            continue
        if stage in result:
            raise P5RepresentativeRuntimeError("P5-R01 snapshot has duplicate child manifests")
        result[stage] = descriptor
    return result


def _validate_child_manifest_snapshot(
    *,
    stage: str,
    parent_manifest: MinimalArtifactManifestV1,
    manifest_descriptor: MinimalArtifactDescriptorV1,
    out_dir: Path,
    files: Mapping[str, bytes],
    expected_manifest: MinimalArtifactManifestV1 | None,
) -> None:
    manifest_relative = _safe_snapshot_relative_path(
        manifest_descriptor["relative_path"],
        plane_name=f"P5-R01 {stage} child manifest",
    )
    if manifest_relative.name != MINIMAL_ARTIFACT_MANIFEST_FILENAME:
        raise P5RepresentativeRuntimeError("P5-R01 child manifest filename is not canonical")
    child_root = manifest_relative.parent
    manifest_bytes = files.get(manifest_relative.as_posix())
    if manifest_bytes is None:
        raise P5RepresentativeRuntimeError("P5-R01 child manifest snapshot is missing")
    child_manifest = _validated_manifest_from_snapshot(
        manifest_bytes,
        plane_name=f"P5-R01 {stage} child manifest snapshot",
    )
    if expected_manifest is not None and _canonical_json(child_manifest) != _canonical_json(
        validate_minimal_artifact_manifest_v1(expected_manifest)
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 child manifest snapshot does not match the returned child snapshot"
        )

    consumed_parent_ids: set[str] = set()
    for descriptor in child_manifest["artifacts"]:
        _snapshot_descriptor_bytes(
            descriptor=descriptor,
            out_dir=out_dir,
            files=files,
            stage_root=child_root,
            plane_name=f"P5-R01 {stage} child artifact",
        )
        matches: list[MinimalArtifactDescriptorV1] = []
        for parent_descriptor in parent_manifest["artifacts"]:
            metadata = parent_descriptor.get("metadata")
            if not isinstance(metadata, Mapping):
                continue
            if (
                metadata.get("child_stage") == stage
                and metadata.get("child_artifact_id") == descriptor["artifact_id"]
            ):
                matches.append(parent_descriptor)
        if len(matches) != 1:
            raise P5RepresentativeRuntimeError(
                "P5-R01 child artifact is not uniquely registered in the parent manifest"
            )
        parent_descriptor = matches[0]
        expected_parent_relative = (child_root / descriptor["relative_path"]).as_posix()
        expected_parent_kind = f"p5_r01_{stage}_{descriptor['artifact_kind']}"
        parent_metadata = parent_descriptor.get("metadata")
        if not isinstance(parent_metadata, Mapping):
            raise P5RepresentativeRuntimeError("P5-R01 parent child descriptor metadata is missing")
        if (
            parent_descriptor["relative_path"] != expected_parent_relative
            or parent_descriptor["artifact_kind"] != expected_parent_kind
            or parent_descriptor["visibility"] != descriptor["visibility"]
            or parent_descriptor["producer"] != descriptor["producer"]
            or parent_descriptor["required"] is not descriptor["required"]
            or parent_descriptor["created"] is not descriptor["created"]
            or parent_descriptor["hash_status"] != descriptor["hash_status"]
            or parent_descriptor["sha256"] != descriptor["sha256"]
            or parent_descriptor["size_bytes"] != descriptor["size_bytes"]
            or parent_metadata.get("origin_producer") != descriptor["producer"]
        ):
            raise P5RepresentativeRuntimeError(
                "P5-R01 parent descriptor does not preserve the child snapshot"
            )
        consumed_parent_ids.add(parent_descriptor["artifact_id"])

    registered_child_ids: set[str] = set()
    for descriptor in parent_manifest["artifacts"]:
        metadata = descriptor.get("metadata")
        if (
            isinstance(metadata, Mapping)
            and metadata.get("child_stage") == stage
            and metadata.get("child_artifact_id") is not None
        ):
            registered_child_ids.add(descriptor["artifact_id"])
    if registered_child_ids != consumed_parent_ids:
        raise P5RepresentativeRuntimeError(
            "P5-R01 parent manifest has stale or unexpected child registrations"
        )


def _validate_workflow_snapshot_bindings(
    *,
    workflow: MinimalWorkflowRunV1,
    manifest: MinimalArtifactManifestV1,
) -> None:
    if workflow["workflow_run_sha256"] != compute_minimal_workflow_run_sha256_v1(workflow):
        raise P5RepresentativeRuntimeError("P5-R01 workflow snapshot self-hash is invalid")
    if (
        workflow["workflow_id"] != "p5-r01-document-intelligence"
        or workflow["workflow_run_id"] != manifest["run_id"]
        or workflow["task_id"] != manifest["task_id"]
        or workflow["status"] != "succeeded"
        or workflow["profile"] != manifest["profile"]
        or workflow["artifact_manifest_ref"] != MINIMAL_ARTIFACT_MANIFEST_FILENAME
        or workflow["created_at_utc"] != manifest["created_at_utc"]
        or workflow["completed_at_utc"] != manifest["created_at_utc"]
        or workflow.get("metadata") != {"gate_id": P5_R01_GATE_ID}
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 workflow snapshot binding is inconsistent with the parent manifest"
        )
    if workflow["evidence_graph_ref"] is not None:
        raise P5RepresentativeRuntimeError(
            "P5-R01 workflow snapshot must not claim an evidence graph"
        )

    descriptors_by_id = {
        descriptor["artifact_id"]: descriptor for descriptor in manifest["artifacts"]
    }
    registered_artifact_ids = set(descriptors_by_id)
    referenced_artifact_ids: set[str] = set()
    for step in workflow["steps"]:
        if not set(step["artifact_refs"]).issubset(registered_artifact_ids):
            raise P5RepresentativeRuntimeError(
                "P5-R01 workflow snapshot artifact_refs are not registered"
            )
        if not set(step["evidence_refs"]).issubset(registered_artifact_ids):
            raise P5RepresentativeRuntimeError(
                "P5-R01 workflow snapshot evidence_refs are not registered"
            )
        referenced_artifact_ids.update(step["artifact_refs"])
        referenced_artifact_ids.update(step["evidence_refs"])
    for artifact_id in referenced_artifact_ids:
        descriptor = descriptors_by_id[artifact_id]
        if (
            not descriptor["required"]
            or not descriptor["created"]
            or descriptor["hash_status"] != "hashed"
            or descriptor["sha256"] is None
            or descriptor["size_bytes"] is None
        ):
            raise P5RepresentativeRuntimeError(
                "P5-R01 workflow snapshot refs must bind required, created, hashed artifacts"
            )

    artifact_kinds = {descriptor["artifact_kind"] for descriptor in manifest["artifacts"]}
    vlm_workflow_kinds = {
        "p5_r01_g03_p5_mineru_candidate",
        "p5_r01_g03_p5_mineru_provider_evidence",
        "p5_r01_g04_p5_table_layout_candidate",
        "p5_r01_g05_p5_qwen_vl_candidate",
        "p5_r01_g05_p5_qwen_vl_evidence",
        "p5_r01_g08_p5_layout_aware_chunks",
        "p5_r01_g08_p5_layout_aware_chunk_manifest",
    }
    present_vlm_kinds = artifact_kinds.intersection(vlm_workflow_kinds)
    if present_vlm_kinds and present_vlm_kinds != vlm_workflow_kinds:
        raise P5RepresentativeRuntimeError(
            "P5-R01 workflow snapshot has an incomplete VLM artifact lineage"
        )
    source_id = manifest["source_ref"]["source_id"]
    if source_id is None:
        raise P5RepresentativeRuntimeError(
            "P5-R01 workflow snapshot requires a stable parent source identity"
        )
    expected_steps = [
        build_minimal_workflow_step_result_v1(spec)
        for spec in _workflow_steps(
            manifest=manifest,
            source_ref=source_id,
            vlm_selected=present_vlm_kinds == vlm_workflow_kinds,
        )
    ]
    if workflow["steps"] != expected_steps:
        raise P5RepresentativeRuntimeError(
            "P5-R01 workflow snapshot lineage does not match the registered closure"
        )


def _validate_success_closure_snapshot(
    *,
    out_dir: Path,
    snapshot: _ClosureByteSnapshot,
    expected_manifest: MinimalArtifactManifestV1 | None = None,
    expected_source_identity: Mapping[str, object] | None = None,
    expected_children: Mapping[str, MinimalArtifactManifestV1] | None = None,
) -> tuple[MinimalArtifactManifestV1, MinimalWorkflowRunV1]:
    files = _snapshot_file_mapping(snapshot)
    manifest_bytes = files.get(MINIMAL_ARTIFACT_MANIFEST_FILENAME)
    if manifest_bytes is None:
        raise P5RepresentativeRuntimeError("P5-R01 snapshot has no parent artifact manifest")
    manifest = _validated_manifest_from_snapshot(
        manifest_bytes,
        plane_name="P5-R01 parent manifest snapshot",
    )
    if expected_manifest is not None and _canonical_json(manifest) != _canonical_json(
        validate_minimal_artifact_manifest_v1(expected_manifest)
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 parent manifest snapshot changed after final closure"
        )

    registered_paths: list[str] = []
    for descriptor in manifest["artifacts"]:
        _snapshot_descriptor_bytes(
            descriptor=descriptor,
            out_dir=out_dir,
            files=files,
            plane_name="P5-R01 parent artifact",
        )
        if descriptor["created"]:
            registered_paths.append(descriptor["relative_path"])
    if len(registered_paths) != len(set(registered_paths)):
        raise P5RepresentativeRuntimeError("P5-R01 parent manifest registers a path more than once")
    expected_paths = set(registered_paths) | {MINIMAL_ARTIFACT_MANIFEST_FILENAME}
    if set(files) != expected_paths:
        raise P5RepresentativeRuntimeError(
            "P5-R01 byte snapshot contains unregistered or missing output paths"
        )

    source_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_source_identity",
    )
    source_bytes = files[source_descriptor["relative_path"]]
    source_identity = _decode_snapshot_json_object(
        source_bytes,
        plane_name="P5-R01 source identity snapshot",
    )
    if expected_source_identity is not None and _canonical_json(source_identity) != _canonical_json(
        expected_source_identity
    ):
        raise P5RepresentativeRuntimeError(
            "P5-R01 source identity snapshot changed after runtime selection"
        )
    source_sha256 = _sha256_bytes(source_bytes)
    if manifest["source_ref"]["source_sha256"] != source_sha256:
        raise P5RepresentativeRuntimeError(
            "P5-R01 parent source reference does not bind the source snapshot"
        )

    page_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_selected_page_image",
    )
    page_bytes = files[page_descriptor["relative_path"]]
    if source_identity.get("page_image_sha256") != _sha256_bytes(page_bytes):
        raise P5RepresentativeRuntimeError(
            "P5-R01 source identity does not bind the selected page snapshot"
        )

    route_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_route_decision",
    )
    raw_route = _decode_snapshot_json_object(
        files[route_descriptor["relative_path"]],
        plane_name="P5-R01 route snapshot",
    )
    route = validate_minimal_route_decision_v1(raw_route)
    if _canonical_json(raw_route) != _canonical_json(route):
        raise P5RepresentativeRuntimeError("P5-R01 route snapshot contains unsupported fields")
    if route["route_decision_sha256"] != compute_minimal_route_decision_sha256_v1(route):
        raise P5RepresentativeRuntimeError("P5-R01 route snapshot self-hash is invalid")
    if (
        route["run_id"] != manifest["run_id"]
        or route["task_id"] != manifest["task_id"]
        or route["source_ref"] != manifest["source_ref"]["source_id"]
        or route["source_identity_sha256"] != source_sha256
    ):
        raise P5RepresentativeRuntimeError("P5-R01 route snapshot binding is inconsistent")

    workflow_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_workflow_run",
    )
    raw_workflow = _decode_snapshot_json_object(
        files[workflow_descriptor["relative_path"]],
        plane_name="P5-R01 workflow snapshot",
    )
    workflow = validate_minimal_workflow_run_v1(raw_workflow)
    if _canonical_json(raw_workflow) != _canonical_json(workflow):
        raise P5RepresentativeRuntimeError("P5-R01 workflow snapshot contains unsupported fields")
    _validate_workflow_snapshot_bindings(workflow=workflow, manifest=manifest)

    quality_boundary_id = _validate_quality_boundary_snapshot(
        manifest=manifest,
        files=files,
    )

    evidence_descriptor = _one_parent_artifact(
        manifest,
        artifact_kind="p5_r01_evidence_summary",
    )
    evidence = _decode_snapshot_json_object(
        files[evidence_descriptor["relative_path"]],
        plane_name="P5-R01 evidence summary snapshot",
    )
    _validate_evidence_summary_snapshot(
        evidence=evidence,
        manifest=manifest,
        files=files,
        quality_boundary_id=quality_boundary_id,
    )

    _validate_detector_snapshot(manifest=manifest, files=files)

    child_descriptors = _child_manifest_parent_descriptors(manifest)
    if expected_children is not None and set(child_descriptors) != set(expected_children):
        raise P5RepresentativeRuntimeError("P5-R01 child snapshot set is incomplete")
    for stage, descriptor in child_descriptors.items():
        _validate_child_manifest_snapshot(
            stage=stage,
            parent_manifest=manifest,
            manifest_descriptor=descriptor,
            out_dir=out_dir,
            files=files,
            expected_manifest=(
                expected_children.get(stage) if expected_children is not None else None
            ),
        )
    return manifest, workflow


def _write_closure_snapshot_tree(*, root: Path, snapshot: _ClosureByteSnapshot) -> None:
    for relative_path, payload in snapshot.files:
        relative = _safe_snapshot_relative_path(
            relative_path,
            plane_name="P5-R01 publication snapshot",
        )
        target = root.joinpath(*relative.parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as handle:
            handle.write(payload)
            handle.flush()


def _publish_closure_byte_snapshot(*, out_dir: Path, snapshot: _ClosureByteSnapshot) -> None:
    parent = out_dir.parent.resolve()
    token = uuid.uuid4().hex
    publish_dir = Path(
        tempfile.mkdtemp(
            prefix=f".{out_dir.name}.p5-r01-publish-",
            dir=parent,
        )
    )
    backup_dir = parent / f".{out_dir.name}.p5-r01-staging-{token}"
    published = False
    try:
        _write_closure_snapshot_tree(root=publish_dir, snapshot=snapshot)
        if _capture_closure_byte_snapshot(publish_dir) != snapshot:
            raise P5RepresentativeRuntimeError("P5-R01 publication copy changed during write")
        out_dir.replace(backup_dir)
        try:
            publish_dir.replace(out_dir)
            published = True
        except Exception:
            backup_dir.replace(out_dir)
            raise
        try:
            shutil.rmtree(backup_dir)
        except Exception:
            shutil.rmtree(out_dir)
            backup_dir.replace(out_dir)
            published = False
            raise
    finally:
        if publish_dir.exists():
            shutil.rmtree(publish_dir)
        if backup_dir.exists() and published:
            shutil.rmtree(backup_dir)


def validate_p5_document_intelligence_representative_closure_v1(
    *,
    out_dir: Path,
) -> MinimalArtifactManifestV1:
    """Validate one persisted P5-R01 closure from a detached byte snapshot."""
    snapshot = _capture_closure_byte_snapshot(out_dir)
    manifest, _workflow = _validate_success_closure_snapshot(
        out_dir=out_dir,
        snapshot=snapshot,
    )
    return manifest


def _finalize_parent_closure(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
    specs_without_workflow: Sequence[MinimalArtifactManifestBuildSpecV1],
    steps_builder: Callable[
        [MinimalArtifactManifestV1], tuple[MinimalWorkflowStepResultBuildSpecV1, ...]
    ],
    final_binding_validator: Callable[[MinimalArtifactManifestV1], None],
    created_at_utc: str,
) -> tuple[MinimalArtifactManifestV1, MinimalWorkflowRunV1, Path, Path, tuple[Path, ...]]:
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=specs_without_workflow,
        created_at_utc=created_at_utc,
    )
    steps = steps_builder(manifest)
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="p5-r01-document-intelligence",
        workflow_run_id=run_id,
        task_id=task_id,
        status="succeeded",
        profile="operator",
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        artifact_manifest=manifest,
        steps=steps,
        created_at_utc=created_at_utc,
        completed_at_utc=created_at_utc,
        metadata={"gate_id": P5_R01_GATE_ID},
    )
    specs = tuple(specs_without_workflow) + (
        MinimalArtifactManifestBuildSpecV1(
            path=workflow_path,
            artifact_kind="p5_r01_workflow_run",
            visibility="evidence",
            producer=_PRODUCER,
            media_type="application/json",
        ),
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=specs,
        created_at_utc=created_at_utc,
    )
    steps = steps_builder(manifest)
    write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="p5-r01-document-intelligence",
        workflow_run_id=run_id,
        task_id=task_id,
        status="succeeded",
        profile="operator",
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        artifact_manifest=manifest,
        steps=steps,
        created_at_utc=created_at_utc,
        completed_at_utc=created_at_utc,
        metadata={"gate_id": P5_R01_GATE_ID},
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=specs,
        created_at_utc=created_at_utc,
    )
    detector_path = out_dir / P5_R01_DETECTOR_FILENAME
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    _write_json(
        detector_path,
        {
            "schema_version": 1,
            "detector_kind": "p5_r01_unregistered_output_detector",
            "status": "clean" if not unregistered else "failed",
            "unregistered_output_paths": [
                path.relative_to(out_dir.resolve()).as_posix() for path in unregistered
            ],
            "registered_artifact_count": len(manifest["artifacts"]),
        },
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=specs,
        created_at_utc=created_at_utc,
    )
    final_unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if final_unregistered:
        raise P5RepresentativeRuntimeError("P5-R01 parent manifest has unregistered outputs")
    workflow = validate_minimal_workflow_run_v1(_read_json(workflow_path))
    _validate_final_parent_descriptor_reality(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        specs=specs,
        manifest=manifest,
    )
    final_binding_validator(manifest)
    return manifest, workflow, workflow_path, detector_path, final_unregistered


def _write_failure_closure(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
    stage: str,
    created_at_utc: str,
) -> None:
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    failure_path = _write_json(
        out_dir / P5_R01_FAILURE_EVIDENCE_FILENAME,
        {
            "schema_version": 1,
            "evidence_kind": "p5_r01_sanitized_failure",
            "stage": stage,
            "status": "failed",
            "error_code": "p5_r01_stage_failed",
            "raw_exception_included": False,
            "stack_trace_included": False,
            "absolute_path_included": False,
            "nonclaims": list(_NONCLAIMS),
        },
    )
    detector_path = _write_json(
        out_dir / P5_R01_DETECTOR_FILENAME,
        {
            "schema_version": 1,
            "detector_kind": "p5_r01_unregistered_output_detector",
            "status": "pending",
            "unregistered_output_paths": [],
            "registered_artifact_count": 0,
        },
    )
    specs = (
        MinimalArtifactManifestBuildSpecV1(
            path=failure_path,
            artifact_kind="p5_r01_failure_evidence",
            visibility="evidence",
            producer=_PRODUCER,
            media_type="application/json",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=detector_path,
            artifact_kind="p5_r01_unregistered_output_detector",
            visibility="evidence",
            producer=_PRODUCER,
            media_type="application/json",
        ),
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=specs,
        created_at_utc=created_at_utc,
    )
    failed_step = MinimalWorkflowStepResultBuildSpecV1(
        step_id=stage,
        step_kind="uns",
        flow_kind="uns",
        status="failed",
        evidence_refs=(
            _one_artifact_id(_artifact_ids_by_kind(manifest), "p5_r01_failure_evidence"),
        ),
        failure_policy="fail_closed_no_partial_success",
        errors=("p5_r01_stage_failed",),
    )
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="p5-r01-document-intelligence",
        workflow_run_id=run_id,
        task_id=task_id,
        status="failed",
        profile="operator",
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        artifact_manifest=manifest,
        steps=(failed_step,),
        created_at_utc=created_at_utc,
        completed_at_utc=created_at_utc,
        metadata={"gate_id": P5_R01_GATE_ID},
    )
    final_specs = specs + (
        MinimalArtifactManifestBuildSpecV1(
            path=workflow_path,
            artifact_kind="p5_r01_workflow_run",
            visibility="evidence",
            producer=_PRODUCER,
            media_type="application/json",
        ),
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=final_specs,
        created_at_utc=created_at_utc,
    )
    write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="p5-r01-document-intelligence",
        workflow_run_id=run_id,
        task_id=task_id,
        status="failed",
        profile="operator",
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        artifact_manifest=manifest,
        steps=(failed_step,),
        created_at_utc=created_at_utc,
        completed_at_utc=created_at_utc,
        metadata={"gate_id": P5_R01_GATE_ID},
    )
    _write_json(
        detector_path,
        {
            "schema_version": 1,
            "detector_kind": "p5_r01_unregistered_output_detector",
            "status": "clean",
            "unregistered_output_paths": [],
            "registered_artifact_count": len(manifest["artifacts"]),
        },
    )
    manifest = _write_parent_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        specs=final_specs,
        created_at_utc=created_at_utc,
    )
    if find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest):
        raise P5RepresentativeRuntimeError("P5-R01 failed closure is not manifest-accounted")


def stable_p5_representative_artifact_fingerprint_v1(
    result: P5RepresentativeRuntimeResultV1,
) -> tuple[tuple[str, str, str, str | None], ...]:
    stable_kinds = {
        "p5_r01_p2_uns_uns_elements_jsonl",
        "p5_r01_g02_p5_ocr_candidate",
        "p5_r01_g03_p5_mineru_candidate",
        "p5_r01_g04_p5_table_layout_candidate",
        "p5_r01_g05_p5_qwen_vl_candidate",
        "p5_r01_g08_p5_layout_aware_chunks",
        "p5_r01_g08_p5_layout_aware_chunk_manifest",
        "p5_r01_g09_p5_document_tree",
        "p5_r01_g10_p5_doctree_derived_html",
        "p5_r01_g10_p5_doctree_derived_latex",
        "p5_r01_g10_p5_doctree_derived_markdown",
        "p5_r01_g10_p5_doctree_derived_text",
    }

    def _semantic_sha256(artifact: Mapping[str, object]) -> str | None:
        sha256 = artifact.get("sha256")
        if not isinstance(sha256, str):
            return None
        if artifact.get("artifact_kind") != "p5_r01_g08_p5_layout_aware_chunk_manifest":
            return sha256
        relative_path = artifact.get("relative_path")
        if not isinstance(relative_path, str):
            raise P5RepresentativeRuntimeError("stable artifact relative path is invalid")
        payload = _read_json(result.out_dir / relative_path)
        chunks_path = payload.get("chunks_path")
        if not isinstance(chunks_path, str):
            raise P5RepresentativeRuntimeError("layout chunk manifest chunks_path is invalid")
        payload["chunks_path"] = Path(chunks_path).name
        return _sha256_bytes(_canonical_json(payload).encode("utf-8"))

    rows = [
        (
            artifact["artifact_kind"],
            artifact["relative_path"],
            artifact["visibility"],
            _semantic_sha256(artifact),
        )
        for artifact in result.artifact_manifest["artifacts"]
        if artifact["artifact_kind"] in stable_kinds
    ]
    return tuple(sorted(rows))


def write_p5_document_intelligence_representative_runtime_v1(
    *,
    input_root: Path,
    page_image_path: Path,
    out_dir: Path,
    run_id: str,
    task_id: str,
    config: P5RepresentativeRuntimeGateConfig,
    created_at_utc: str = "2026-07-21T00:00:00Z",
) -> P5RepresentativeRuntimeResultV1:
    if not config.enabled:
        raise P5RepresentativeRuntimeBlockedError("P5-R01 gate is disabled by default")
    _validate_input_paths(input_root=input_root, page_image_path=page_image_path, out_dir=out_dir)
    page_image_bytes = page_image_path.read_bytes()
    provisional_token = _stable_token(
        input_root.resolve().as_posix(), _sha256_bytes(page_image_bytes)
    )
    provisional_source = validate_minimal_artifact_source_ref_v1(
        {
            "schema_version": 1,
            "source_uri": f"p5-r01://{provisional_token}",
            "source_sha256": _sha256_bytes(page_image_bytes),
            "source_id": f"source:p5r01-{provisional_token}",
            "source_kind": "local_document_with_page_image",
            "metadata": {"path_material_included": False},
        }
    )
    manifest_source_ref = provisional_source
    stage = "phase2_public_baseline"
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        phase2 = write_phase2_uns_representative_runtime_flow_v1(
            input_root=input_root,
            out_dir=out_dir / "p2_uns",
            run_id=f"{run_id}-p2",
            task_id=f"{task_id}-p2",
        )
        source_identity, source_id, page_artifact_ref = _source_facts(
            phase2=phase2,
            page_image_bytes=page_image_bytes,
        )
        source_dir = out_dir / "source"
        source_identity_path = _write_json(
            source_dir / P5_R01_SOURCE_IDENTITY_FILENAME,
            source_identity,
        )
        source_identity_sha256 = _sha256_path(source_identity_path)
        source_ref = validate_minimal_artifact_source_ref_v1(
            {
                "schema_version": 1,
                "source_uri": f"p5-r01://{source_id.removeprefix('source:p5r01-')}",
                "source_sha256": source_identity_sha256,
                "source_id": source_id,
                "source_kind": "local_document_with_page_image",
                "metadata": {
                    "parent_source_sha256": source_identity["parent_source_sha256"],
                    "page_artifact_ref": page_artifact_ref,
                    "page_image_sha256": source_identity["page_image_sha256"],
                    "path_material_included": False,
                    "source_identity_hash_scope": "persisted_artifact_bytes",
                },
            }
        )
        manifest_source_ref = source_ref
        selected_page_path = source_dir / "selected_page.png"
        selected_page_path.write_bytes(page_image_bytes)
        route_path = write_minimal_route_decision_for_local_spine_v1(
            out_dir=out_dir / "route",
            spec=MinimalRouteDecisionBuildSpecV1(
                run_id=run_id,
                task_id=task_id,
                decision_status="selected",
                selected_flow_kind="uns",
                candidate_flow_kinds=("it", "uns"),
                decision_reason="selected local document page requires bounded P5 UNS enrichment",
                route_runtime_available=True,
                created_at_utc=created_at_utc,
                workflow_id="p5-r01-document-intelligence",
                workflow_run_id=run_id,
                source_ref=source_id,
                source_identity_ref=f"source_identity:{source_id}",
                source_identity_sha256=source_identity_sha256,
                artifact_manifest_ref=MINIMAL_ARTIFACT_MANIFEST_FILENAME,
                input_refs=(page_artifact_ref,),
                metadata={
                    "selected_step_kind": "p5_document_intelligence",
                    "candidate_output_truth": False,
                    "route_scope": "bounded_selected_local_document",
                },
            ),
        )
        elements_path = _artifact_path_for_kind(
            out_dir=phase2.out_dir,
            manifest=phase2.artifact_manifest,
            artifact_kind="uns_elements_jsonl",
        )
        elements_sha = _sha256_path(elements_path)
        public_elements_ref = f"artifact:elements-{elements_sha[:24]}"

        stage = "g02_ocr_candidate"
        task_ref = f"task:{_stable_token(task_id)}"
        paddle_request = P5PaddleOcrRequest(
            request_id=f"req-{_stable_token(run_id, task_id)}",
            image_bytes=page_image_bytes,
            source_ref=source_id,
            artifact_ref=page_artifact_ref,
            task_ref=task_ref,
            page_index=0,
        )
        paddle_result = paddleocr_gate.run_p5_paddleocr_candidate_v1(
            config=config.paddleocr,
            request=paddle_request,
        )
        paddle_written = write_p5_paddleocr_artifacts_v1(
            out_dir=out_dir / "g02_ocr",
            run_id=run_id,
            task_id=task_id,
            request=paddle_request,
            result=paddle_result,
        )
        text_candidates = list(
            _paddle_text_candidates(request=paddle_request, result=paddle_result)
        )

        mineru_written: P5MineruArtifactWriteResult | None = None
        table_written: P5TableLayoutArtifactWriteResult | None = None
        qwen_written: P5QwenVlArtifactWriteResult | None = None
        layout_written: P5LayoutAwareChunkArtifactWriteResult | None = None
        table_candidates: tuple[Mapping[str, object], ...] = ()
        qwen_candidates: tuple[Mapping[str, object], ...] = ()
        if config.vlm_pipeline is not None:
            stage = "g03_document_parser_candidate"
            mineru_request = P5MineruRequest(
                request_id=f"req-{_stable_token(run_id, 'mineru')}",
                document_bytes=page_image_bytes,
                media_type="image/png",
                source_ref=source_id,
                artifact_ref=page_artifact_ref,
                task_ref=task_ref,
                start_page=0,
                end_page_exclusive=1,
            )
            mineru_result = mineru_gate.run_p5_mineru_candidate_v1(
                config=config.vlm_pipeline.mineru,
                request=mineru_request,
            )
            mineru_written = write_p5_mineru_artifacts_v1(
                out_dir=out_dir / "g03_mineru",
                run_id=run_id,
                task_id=task_id,
                request=mineru_request,
                result=mineru_result,
            )
            text_candidates.extend(
                _mineru_text_candidates(request=mineru_request, result=mineru_result)
            )
            stage = "g04_table_layout_candidate"
            table_request = table_layout_request_from_p5_mineru_result_v1(
                mineru_request=mineru_request,
                mineru_result=mineru_result,
            )
            table_result = run_p5_table_layout_from_mineru_result_v1(
                config=enabled_p5_table_layout_gate_config_v1(),
                mineru_request=mineru_request,
                mineru_result=mineru_result,
            )
            table_written = write_p5_table_layout_artifacts_v1(
                out_dir=out_dir / "g04_table_layout",
                run_id=run_id,
                task_id=task_id,
                request=table_request,
                result=table_result,
            )
            table_candidates = (table_result.candidate_payload,)
            stage = "g05_vlm_candidate"
            target = _first_table_target(table_result)
            qwen_result = qwen_vl_gate.run_p5_qwen_vl_candidate_v1(
                config=config.vlm_pipeline.qwen_vl,
                mineru_request=mineru_request,
                mineru_result=mineru_result,
                table_layout_result=table_result,
                target=target,
            )
            qwen_written = write_p5_qwen_vl_artifacts_v1(
                out_dir=out_dir / "g05_qwen_vl",
                run_id=run_id,
                task_id=task_id,
                config=config.vlm_pipeline.qwen_vl,
                mineru_request=mineru_request,
                mineru_result=mineru_result,
                table_layout_result=table_result,
                target=target,
                result=qwen_result,
            )
            qwen_candidates = (qwen_result.candidate_payload,)
            stage = "g08_layout_chunk"
            layout_written = write_p5_layout_aware_chunk_artifacts_v1(
                out_dir=out_dir / "g08_layout_chunks",
                run_id=run_id,
                task_id=task_id,
                context=_module_context(run_id=run_id),
                table_layout_request=table_request,
                table_layout_result=table_result,
                config=config.vlm_pipeline.layout_chunker,
            )

        stage = "g09_doctree_reconcile"
        doctree = write_p5_doctree_truth_artifacts_v1(
            out_dir=out_dir / "g09_doctree",
            run_id=run_id,
            task_id=task_id,
            source_ref=source_id,
            source_sha256=cast("str", source_ref["source_sha256"]),
            public_elements=phase2.public_elements,
            public_elements_artifact_ref=public_elements_ref,
            config=enabled_p5_doctree_truth_gate_config_v1(),
            text_candidates=text_candidates,
            table_layout_candidates=table_candidates,
            qwen_vl_candidates=qwen_candidates,
            layout_chunk_artifacts=((layout_written,) if layout_written is not None else ()),
        )
        stage = "g10_derived_export"
        derived = write_p5_doctree_derived_export_artifacts_v1(
            out_dir=out_dir / "g10_derived",
            run_id=run_id,
            task_id=task_id,
            doctree_artifacts=doctree,
            config=config.derived_export,
        )

        quality_path = _write_json(
            out_dir / "quality" / P5_R01_QUALITY_BOUNDARY_FILENAME,
            {
                "schema_version": 1,
                "quality_boundary_kind": "p5_r01_accepted_benchmark_reference",
                "gate_id": P5_Q01_GATE_ID,
                "benchmark_id": P5_Q01_BENCHMARK_ID,
                "status": "accepted_minimal_benchmark_baseline",
                "threshold_defined": False,
                "provider_quality_authority": False,
            },
        )
        selected_hashes: dict[str, object] = {
            "page_image_sha256": _sha256_bytes(page_image_bytes),
            "elements_jsonl_sha256": elements_sha,
            "ocr_candidate_sha256": _sha256_path(paddle_written.candidate_path),
            "document_tree_sha256": _sha256_path(doctree.document_tree_path),
            "derived_export_hashes": {
                item.export.export_format: _sha256_path(item.path) for item in derived.exports
            },
        }
        evidence_path = _write_json(
            out_dir / P5_R01_EVIDENCE_FILENAME,
            {
                "schema_version": 1,
                "evidence_kind": "p5_document_intelligence_representative_runtime_v1",
                "gate_id": P5_R01_GATE_ID,
                "run_id": run_id,
                "task_id": task_id,
                "source_ref": source_id,
                "selected_flow": "uns",
                "public_baseline_source": "phase2_uns_representative_runtime",
                "candidate_stages": {
                    "paddleocr": "executed",
                    "mineru": "executed" if mineru_written is not None else "not_selected",
                    "table_layout": "executed" if table_written is not None else "not_selected",
                    "qwen_vl": "executed" if qwen_written is not None else "not_selected",
                    "layout_chunker": "executed" if layout_written is not None else "not_selected",
                    "gliner2": "accepted_gate_not_selected_by_p5_r01",
                    "qwen3_embedding": "accepted_gate_not_selected_by_p5_r01",
                },
                "truth_layer": "DocTreeV1_reconciled",
                "candidate_outputs_are_public_truth": False,
                "derived_export_canonical": False,
                "quality_boundary": P5_Q01_BENCHMARK_ID,
                "selected_hashes": selected_hashes,
                "runtime_observation_claim": "not_inferred_from_portable_execution",
                "nonclaims": list(_NONCLAIMS),
            },
        )
        detector_path = _write_json(
            out_dir / P5_R01_DETECTOR_FILENAME,
            {
                "schema_version": 1,
                "detector_kind": "p5_r01_unregistered_output_detector",
                "status": "pending",
                "unregistered_output_paths": [],
                "registered_artifact_count": 0,
            },
        )

        children = [
            _ChildClosure(
                "p2_uns", phase2.out_dir, phase2.artifact_manifest_path, phase2.artifact_manifest
            ),
            _ChildClosure(
                "g02", paddle_written.out_dir, paddle_written.manifest_path, paddle_written.manifest
            ),
            _ChildClosure(
                "g09", doctree.out_dir, doctree.artifact_manifest_path, doctree.artifact_manifest
            ),
            _ChildClosure(
                "g10", derived.out_dir, derived.artifact_manifest_path, derived.artifact_manifest
            ),
        ]
        if mineru_written is not None:
            children.append(
                _ChildClosure(
                    "g03",
                    mineru_written.out_dir,
                    mineru_written.manifest_path,
                    mineru_written.manifest,
                )
            )
        if table_written is not None:
            children.append(
                _ChildClosure(
                    "g04",
                    table_written.out_dir,
                    table_written.manifest_path,
                    table_written.manifest,
                )
            )
        if qwen_written is not None:
            children.append(
                _ChildClosure(
                    "g05", qwen_written.out_dir, qwen_written.manifest_path, qwen_written.manifest
                )
            )
        if layout_written is not None:
            children.append(
                _ChildClosure(
                    "g08",
                    layout_written.out_dir,
                    layout_written.manifest_path,
                    layout_written.manifest,
                )
            )
        child_specs = tuple(spec for child in children for spec in _validate_child_closure(child))
        manual_specs = (
            MinimalArtifactManifestBuildSpecV1(
                path=source_identity_path,
                artifact_kind="p5_r01_source_identity",
                visibility="internal",
                producer=_PRODUCER,
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=selected_page_path,
                artifact_kind="p5_r01_selected_page_image",
                visibility="internal",
                producer=_PRODUCER,
                media_type="image/png",
                metadata={"logical_artifact_ref": page_artifact_ref},
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=route_path,
                artifact_kind="p5_r01_route_decision",
                visibility="operator",
                producer=_PRODUCER,
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=quality_path,
                artifact_kind="p5_r01_quality_boundary",
                visibility="evidence",
                producer=_PRODUCER,
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=evidence_path,
                artifact_kind="p5_r01_evidence_summary",
                visibility="evidence",
                producer=_PRODUCER,
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=detector_path,
                artifact_kind="p5_r01_unregistered_output_detector",
                visibility="evidence",
                producer=_PRODUCER,
                media_type="application/json",
            ),
        )
        stage = "parent_artifact_workflow_closure"
        vlm_selected = config.vlm_pipeline is not None
        manifest, workflow, workflow_path, detector_path, unregistered = _finalize_parent_closure(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            source_ref=source_ref,
            specs_without_workflow=child_specs + manual_specs,
            steps_builder=lambda manifest: _workflow_steps(
                manifest=manifest,
                source_ref=source_id,
                vlm_selected=vlm_selected,
            ),
            final_binding_validator=lambda manifest: _validate_final_success_bindings(
                manifest=manifest,
                source_ref=source_ref,
                expected_source_identity=source_identity,
                source_identity_path=source_identity_path,
                selected_page_path=selected_page_path,
                route_path=route_path,
                children=children,
            ),
            created_at_utc=created_at_utc,
        )
        stage = "atomic_closure_snapshot_publish"
        closure_snapshot = _capture_closure_byte_snapshot(out_dir)
        manifest, workflow = _validate_success_closure_snapshot(
            out_dir=out_dir,
            snapshot=closure_snapshot,
            expected_manifest=manifest,
            expected_source_identity=source_identity,
            expected_children={child.stage: child.manifest for child in children},
        )
        _publish_closure_byte_snapshot(out_dir=out_dir, snapshot=closure_snapshot)
        return P5RepresentativeRuntimeResultV1(
            out_dir=out_dir,
            artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
            workflow_run_path=workflow_path,
            evidence_summary_path=evidence_path,
            detector_path=detector_path,
            artifact_manifest=manifest,
            workflow_run=workflow,
            phase2=phase2,
            paddleocr=paddle_written,
            doctree=doctree,
            derived_export=derived,
            mineru=mineru_written,
            table_layout=table_written,
            qwen_vl=qwen_written,
            layout_chunks=layout_written,
            unregistered_output_paths=unregistered,
        )
    except P5RepresentativeRuntimeBlockedError:
        raise
    except Exception as exc:
        try:
            _write_failure_closure(
                out_dir=out_dir,
                run_id=run_id,
                task_id=task_id,
                source_ref=manifest_source_ref,
                stage=stage,
                created_at_utc=created_at_utc,
            )
        except Exception as closure_exc:
            raise P5RepresentativeRuntimeError(
                "P5-R01 execution and sanitized failure closure both failed"
            ) from closure_exc
        raise P5RepresentativeRuntimeExecutionError(stage=stage, out_dir=out_dir) from exc


__all__ = [
    "P5_R01_DETECTOR_FILENAME",
    "P5_R01_EVIDENCE_FILENAME",
    "P5_R01_FAILURE_EVIDENCE_FILENAME",
    "P5_R01_GATE_ID",
    "P5_R01_QUALITY_BOUNDARY_FILENAME",
    "P5_R01_SOURCE_IDENTITY_FILENAME",
    "P5RepresentativeRuntimeBlockedError",
    "P5RepresentativeRuntimeError",
    "P5RepresentativeRuntimeExecutionError",
    "P5RepresentativeRuntimeGateConfig",
    "P5RepresentativeRuntimeResultV1",
    "P5RepresentativeVlmPipelineConfig",
    "enabled_p5_representative_runtime_gate_config_v1",
    "stable_p5_representative_artifact_fingerprint_v1",
    "validate_p5_document_intelligence_representative_closure_v1",
    "write_p5_document_intelligence_representative_runtime_v1",
]

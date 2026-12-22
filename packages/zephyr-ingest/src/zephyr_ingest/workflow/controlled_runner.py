from __future__ import annotations

import hashlib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, cast

from uns_stream import (
    default_local_file_partition_config_for_ingest,
    run_safe_local_file_partition_for_ingest,
)
from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
    ControlledWorkflowInputV1,
    ControlledWorkflowLaneSpecV1,
    ControlledWorkflowRunResultV1,
    ControlledWorkflowRunSpecV1,
    ControlledWorkflowStageKindV1,
    ControlledWorkflowStageResultV1,
    canonical_controlled_workflow_json_v1,
    sha256_controlled_workflow_text_v1,
    validate_controlled_workflow_run_manifest_v1,
    validate_controlled_workflow_run_result_v1,
    validate_controlled_workflow_run_spec_v1,
    validate_controlled_workflow_stage_result_v1,
)
from zephyr_core.contracts.v2.controlled_workflow_runner_policy import (
    ControlledWorkflowRunDecisionV1,
    evaluate_controlled_workflow_run_spec_v1,
)
from zephyr_core.contracts.v2.file_artifact_pipeline import (
    file_partition_result_to_pipeline_input_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.pipeline_bridge import bridge_static_plan_to_pipeline_spec_v1
from zephyr_core.contracts.v2.pipeline_bridge_contracts import (
    PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
    PipelineBridgeInputV1,
    PipelineBridgeSourceKindV1,
    validate_pipeline_bridge_input_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PipelineInputArtifactV1,
    PipelineRunResultV1,
    canonical_pipeline_json_v1,
    validate_pipeline_input_artifact_v1,
)
from zephyr_core.contracts.v2.source_artifact_pipeline import (
    source_artifact_read_result_to_pipeline_input_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1
from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1
from zephyr_ingest.sources.source_artifacts import (
    default_source_artifact_config_v1,
    read_source_artifact_v1,
)

_IDENTITY_PATH_FIELDS = {"bridge_id", "output_ref", "final_payload_ref", "output_artifact_id"}
_IDENTITY_ARTIFACT_FIELDS = {"artifact_id", "path", "sha256", "size_bytes"}


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _write_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _write_pipeline_spec(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_pipeline_json_v1(payload, pretty=True))


def _write_controlled_run_spec(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    metadata: Mapping[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": "application/json",
    }
    if metadata is not None:
        artifact_ref["metadata"] = dict(metadata)
    return validate_module_artifact_ref_v1(artifact_ref)


def _normalize_for_identity(payload: object) -> object:
    if isinstance(payload, Mapping):
        normalized: dict[str, object] = {}
        for key, value in cast("Mapping[str, object]", payload).items():
            if key in _IDENTITY_PATH_FIELDS or key.endswith("_path"):
                normalized[key] = None
            elif key == "artifact_descriptors":
                descriptors: list[object] = []
                for descriptor in cast("list[object]", value):
                    descriptor_mapping = cast("Mapping[str, object]", descriptor)
                    descriptors.append(
                        {
                            descriptor_key: (
                                None
                                if descriptor_key in _IDENTITY_ARTIFACT_FIELDS
                                else _normalize_for_identity(descriptor_value)
                            )
                            for descriptor_key, descriptor_value in descriptor_mapping.items()
                        }
                    )
                normalized[key] = descriptors
            else:
                normalized[key] = _normalize_for_identity(value)
        return normalized
    if isinstance(payload, list):
        return [_normalize_for_identity(item) for item in cast("list[object]", payload)]
    return payload


def _status_from_stage_results(
    stage_results: list[ControlledWorkflowStageResultV1],
) -> Literal["success", "failed", "partial"]:
    if any(stage["status"] == "failed" for stage in stage_results):
        return "failed"
    if any(stage["status"] == "skipped" for stage in stage_results):
        return "partial"
    return "success"


def _stage_result(
    *,
    stage_id: str,
    stage_kind: ControlledWorkflowStageKindV1,
    status: Literal["success", "failed", "skipped"],
    output_artifact_kind: str | None = None,
    output_artifact_id: str | None = None,
    output_ref: str | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> ControlledWorkflowStageResultV1:
    payload: ControlledWorkflowStageResultV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "stage_id": stage_id,
        "stage_kind": stage_kind,
        "status": status,
        "output_artifact_kind": output_artifact_kind,
        "output_artifact_id": output_artifact_id,
        "output_ref": output_ref,
        "error_code": error_code,
        "error_message": error_message,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_controlled_workflow_stage_result_v1(payload)


def _source_kind_for_bridge(source_kind: str) -> PipelineBridgeSourceKindV1:
    return cast(
        "PipelineBridgeSourceKindV1",
        {
            "planning_diagnostic": "workflow_plan_diagnostic",
            "compiled_workflow": "compiled_workflow_plan",
            "manual_static_lane": "manual_static_lane",
        }[source_kind],
    )


def _pipeline_input_from_direct_input(
    input_value: ControlledWorkflowInputV1,
) -> PipelineInputArtifactV1:
    payload = input_value["payload"]
    if not isinstance(payload, Mapping):
        raise TypeError("pipeline_input_artifact payload must be a PipelineInputArtifactV1 object")
    return validate_pipeline_input_artifact_v1(cast("Mapping[str, object]", payload))


def _src1_source_kind_for_input(input_kind: str) -> str:
    return {
        "src1_inline_text_documents": "inline_text_documents",
        "src1_inline_partition_elements": "inline_partition_elements",
        "src1_inline_chunks": "inline_chunks",
        "src1_existing_chunk_records": "existing_chunk_records",
    }[input_kind]


def _resolve_src1_pipeline_input(
    *,
    spec: ControlledWorkflowRunSpecV1,
    output_root: Path,
) -> tuple[PipelineInputArtifactV1, ControlledWorkflowStageResultV1, list[ModuleArtifactRefV1]]:
    input_value = spec["input"]
    config = default_source_artifact_config_v1(
        source_kind=cast("Any", _src1_source_kind_for_input(input_value["input_kind"])),
        source_id=input_value["source_id"],
        metadata=input_value.get("metadata"),
    )
    source_result = read_source_artifact_v1(
        config=config,
        inline_payload=cast("Mapping[str, Any] | list[Mapping[str, Any]]", input_value["payload"]),
        output_dir=output_root / "source",
        run_id=spec["workflow_run_id"],
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=source_result)
    if mapping["ok"] is not True or mapping["pipeline_input_artifact"] is None:
        raise ValueError(mapping["message"])
    stage_result = _stage_result(
        stage_id="source",
        stage_kind="source_artifact",
        status="success",
        output_artifact_kind=source_result["output_artifact_kind"],
        output_artifact_id=source_result["output_artifact_id"],
        output_ref=str((output_root / "source" / "source_artifact_manifest.json").resolve()),
        metadata={"source_kind": source_result["source_kind"]},
    )
    return mapping["pipeline_input_artifact"], stage_result, source_result["artifact_descriptors"]


def _resolve_src2_pipeline_input(
    *,
    spec: ControlledWorkflowRunSpecV1,
    output_root: Path,
) -> tuple[PipelineInputArtifactV1, ControlledWorkflowStageResultV1, list[ModuleArtifactRefV1]]:
    input_value = spec["input"]
    if input_value["path"] is None:
        raise ValueError("SRC2 local file input requires path")
    file_artifact = build_local_file_artifact_v1(
        path=input_value["path"],
        source_id=input_value["source_id"],
        metadata=input_value.get("metadata"),
    )
    strategy: Literal["basic_text", "markdown_blocks"] = (
        "basic_text"
        if input_value["input_kind"] == "src2_local_text_file_partition"
        else "markdown_blocks"
    )
    partition_result = run_safe_local_file_partition_for_ingest(
        input_artifact=file_artifact,
        config=default_local_file_partition_config_for_ingest(strategy=strategy),
        output_dir=output_root / "partition",
        run_id=spec["workflow_run_id"],
    )
    mapping = file_partition_result_to_pipeline_input_v1(result=partition_result)
    if mapping["ok"] is not True or mapping["pipeline_input_artifact"] is None:
        raise ValueError(mapping["message"])
    stage_result = _stage_result(
        stage_id="partition",
        stage_kind="file_partition",
        status="success",
        output_artifact_kind=partition_result["output_artifact_kind"],
        output_artifact_id=partition_result["output_artifact_id"],
        output_ref=str((output_root / "partition" / "file_partition_manifest.json").resolve()),
        metadata={"file_artifact_id": file_artifact["file_artifact_id"]},
    )
    return (
        mapping["pipeline_input_artifact"],
        stage_result,
        partition_result["artifact_descriptors"],
    )


def _resolve_pipeline_input_artifact(
    *,
    spec: ControlledWorkflowRunSpecV1,
    output_root: Path,
) -> tuple[
    PipelineInputArtifactV1,
    list[ControlledWorkflowStageResultV1],
    list[ModuleArtifactRefV1],
]:
    input_value = spec["input"]
    if input_value["input_kind"] == "pipeline_input_artifact":
        return _pipeline_input_from_direct_input(input_value), [], []
    if input_value["input_kind"].startswith("src1_"):
        pipeline_input, stage_result, artifacts = _resolve_src1_pipeline_input(
            spec=spec,
            output_root=output_root,
        )
        return pipeline_input, [stage_result], artifacts
    if input_value["input_kind"].startswith("src2_"):
        pipeline_input, stage_result, artifacts = _resolve_src2_pipeline_input(
            spec=spec,
            output_root=output_root,
        )
        return pipeline_input, [stage_result], artifacts
    raise ValueError(f"Unsupported controlled workflow input_kind '{input_value['input_kind']}'")


def _bridge_metadata(spec: ControlledWorkflowRunSpecV1) -> dict[str, Any]:
    metadata = dict(spec["lane"].get("metadata", {}))
    metadata["workflow_run_id"] = spec["workflow_run_id"]
    metadata["workflow_id"] = spec["workflow_id"]
    metadata["controlled_input_kind"] = spec["input"]["input_kind"]
    metadata["controlled_lane_source_kind"] = spec["lane"]["source_kind"]
    metadata["source_id"] = spec["input"]["source_id"]
    return metadata


def _build_bridge_input(
    *,
    spec: ControlledWorkflowRunSpecV1,
    pipeline_input: PipelineInputArtifactV1,
) -> PipelineBridgeInputV1:
    bridge_input: PipelineBridgeInputV1 = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "bridge_id": f"{spec['workflow_run_id']}_bridge",
        "source_kind": _source_kind_for_bridge(spec["lane"]["source_kind"]),
        "lane_id": spec["lane"]["lane_id"],
        "input_artifact": pipeline_input,
        "selected_modules": list(spec["lane"]["selected_modules"]),
        "destination_id": spec["lane"]["destination_id"],
        "final_output": spec["lane"]["final_output"],
        "contract_path_reachable": spec["lane"]["contract_path_reachable"],
        "module_runtime_ready": spec["lane"]["module_runtime_ready"],
        "destination_runtime_ready": spec["lane"]["destination_runtime_ready"],
        "allow_network": spec["allow_network"],
        "allow_credentials": spec["allow_credentials"],
        "allow_live_remote": spec["allow_live_remote"],
        "provider_mode": spec["lane"]["provider_mode"],
        "metadata": _bridge_metadata(spec),
    }
    return validate_pipeline_bridge_input_v1(bridge_input)


def _preflight_failure_result(
    *,
    spec: ControlledWorkflowRunSpecV1 | None,
    output_root: Path,
    error_code: str,
    error_message: str,
    metadata: Mapping[str, Any] | None = None,
) -> ControlledWorkflowRunResultV1:
    workflow_run_id = "invalid_workflow_run"
    workflow_id = "invalid_workflow"
    input_kind = "invalid"
    lane_id = "invalid_lane"
    destination_id = "local_vector"
    provider_mode = "deterministic_local"
    if spec is not None:
        workflow_run_id = spec["workflow_run_id"]
        workflow_id = spec["workflow_id"]
        input_kind = spec["input"]["input_kind"]
        lane_id = spec["lane"]["lane_id"]
        if spec["lane"]["destination_id"] in {"local_vector", "fake_remote_vector"}:
            destination_id = spec["lane"]["destination_id"]
        if spec["lane"]["provider_mode"] in {"deterministic_local", "fake_semantic"}:
            provider_mode = spec["lane"]["provider_mode"]
    stage_results: list[ControlledWorkflowStageResultV1] = []
    stage_result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(stage_results))
    )
    result_material: dict[str, object] = {
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "status": "failed",
        "final_artifact_kind": None,
        "final_payload_ref": None,
        "stage_results": stage_results,
        "error_code": error_code,
        "error_message": error_message,
    }
    result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(result_material))
    )
    manifest = validate_controlled_workflow_run_manifest_v1(
        {
            "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": workflow_run_id,
            "workflow_id": workflow_id,
            "mode": "controlled_local",
            "status": "failed",
            "input_kind": input_kind,
            "lane_id": lane_id,
            "destination_id": destination_id,
            "provider_mode": provider_mode,
            "final_artifact_kind": None,
            "stage_count": 0,
            "succeeded_stages": 0,
            "failed_stages": 0,
            "skipped_stages": 0,
            "result_sha256": result_sha256,
            "stage_result_sha256": stage_result_sha256,
            "metadata": dict(metadata) if metadata is not None else None,
        }
    )
    result = validate_controlled_workflow_run_result_v1(
        {
            "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": workflow_run_id,
            "workflow_id": workflow_id,
            "status": "failed",
            "final_artifact_kind": None,
            "final_payload_ref": None,
            "stage_results": stage_results,
            "manifest": manifest,
            "artifact_descriptors": [],
            "error_code": error_code,
            "error_message": error_message,
            "metadata": dict(metadata) if metadata is not None else None,
        }
    )
    return _write_controlled_result(output_root=output_root, result=result)


def _write_controlled_result(
    *,
    output_root: Path,
    result: ControlledWorkflowRunResultV1,
) -> ControlledWorkflowRunResultV1:
    manifest_path = output_root / "controlled_workflow_manifest.json"
    result_path = output_root / "controlled_workflow_result.json"
    _write_json(manifest_path, result["manifest"])
    _write_json(result_path, result)
    artifact_descriptors = list(result["artifact_descriptors"])
    artifact_descriptors.extend(
        [
            _artifact_ref_for_path(
                artifact_kind="controlled_workflow_manifest",
                artifact_id=f"{result['workflow_run_id']}_manifest",
                path=manifest_path,
                metadata={"role": "manifest"},
            ),
            _artifact_ref_for_path(
                artifact_kind="controlled_workflow_result",
                artifact_id=f"{result['workflow_run_id']}_result",
                path=result_path,
                metadata={"role": "result"},
            ),
        ]
    )
    finalized = dict(result)
    finalized["artifact_descriptors"] = artifact_descriptors
    _write_json(result_path, finalized)
    return validate_controlled_workflow_run_result_v1(cast("Mapping[str, object]", finalized))


def default_controlled_workflow_run_spec_v1(
    *,
    workflow_run_id: str,
    workflow_id: str,
    input: ControlledWorkflowInputV1,
    lane: ControlledWorkflowLaneSpecV1,
    output_dir: str | Path,
    fail_fast: bool = True,
) -> ControlledWorkflowRunSpecV1:
    return validate_controlled_workflow_run_spec_v1(
        {
            "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": workflow_run_id,
            "workflow_id": workflow_id,
            "mode": "controlled_local",
            "input": input,
            "lane": lane,
            "output_dir": str(Path(output_dir)),
            "fail_fast": fail_fast,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )


def run_controlled_workflow_v1(
    *,
    spec: ControlledWorkflowRunSpecV1,
) -> ControlledWorkflowRunResultV1:
    try:
        validated_spec = validate_controlled_workflow_run_spec_v1(spec)
    except Exception as exc:
        output_root = Path(str(spec.get("output_dir", "controlled_workflow_invalid")))
        return _preflight_failure_result(
            spec=None,
            output_root=output_root,
            error_code="controlled_workflow_preflight_failed",
            error_message=str(exc),
        )

    output_root = Path(validated_spec["output_dir"])
    try:
        decision: ControlledWorkflowRunDecisionV1 = evaluate_controlled_workflow_run_spec_v1(
            spec=validated_spec
        )
    except Exception as exc:
        return _preflight_failure_result(
            spec=validated_spec,
            output_root=output_root,
            error_code="controlled_workflow_policy_failed",
            error_message=str(exc),
        )
    if decision["ok"] is not True:
        return _preflight_failure_result(
            spec=validated_spec,
            output_root=output_root,
            error_code=decision["reason_code"] or "controlled_workflow_not_eligible",
            error_message=decision["message"],
            metadata={"policy_errors": decision["errors"], "policy_warnings": decision["warnings"]},
        )

    stage_results: list[ControlledWorkflowStageResultV1] = []
    artifact_descriptors: list[ModuleArtifactRefV1] = []
    pipeline_result: PipelineRunResultV1 | None = None
    final_artifact_kind: str | None = None
    final_payload_ref: str | None = None
    result_error_code: str | None = None
    result_error_message: str | None = None

    controlled_spec_path = output_root / "controlled_workflow_run_spec.json"
    _write_controlled_run_spec(controlled_spec_path, validated_spec)
    artifact_descriptors.append(
        _artifact_ref_for_path(
            artifact_kind="controlled_workflow_run_spec",
            artifact_id=f"{validated_spec['workflow_run_id']}_spec",
            path=controlled_spec_path,
            metadata={"role": "controlled_run_spec"},
        )
    )

    try:
        pipeline_input, source_stage_results, source_artifacts = _resolve_pipeline_input_artifact(
            spec=validated_spec,
            output_root=output_root,
        )
        stage_results.extend(source_stage_results)
        artifact_descriptors.extend(source_artifacts)
    except Exception as exc:
        failed_kind: ControlledWorkflowStageKindV1 = (
            "file_partition"
            if validated_spec["input"]["input_kind"].startswith("src2_")
            else "source_artifact"
        )
        failed_stage_id = "partition" if failed_kind == "file_partition" else "source"
        stage_results.append(
            _stage_result(
                stage_id=failed_stage_id,
                stage_kind=failed_kind,
                status="failed",
                error_code="input_resolution_failed",
                error_message=str(exc),
            )
        )
        stage_results.extend(
            [
                _stage_result(
                    stage_id="bridge",
                    stage_kind="pipeline_bridge",
                    status="skipped",
                    error_code="upstream_stage_failed",
                    error_message="Skipped because input resolution failed.",
                ),
                _stage_result(
                    stage_id="execute",
                    stage_kind="pipeline_execution",
                    status="skipped",
                    error_code="upstream_stage_failed",
                    error_message="Skipped because input resolution failed.",
                ),
            ]
        )
        result_error_code = "controlled_workflow_input_failed"
        result_error_message = str(exc)
    else:
        try:
            bridge_input = _build_bridge_input(spec=validated_spec, pipeline_input=pipeline_input)
            bridge_result = bridge_static_plan_to_pipeline_spec_v1(
                bridge_input=bridge_input,
                run_id=f"{validated_spec['workflow_run_id']}_pipeline",
                pipeline_id=f"{validated_spec['workflow_id']}_{validated_spec['lane']['lane_id']}",
                output_dir=output_root / "pipeline",
                fail_fast=validated_spec["fail_fast"],
            )
            if bridge_result["ok"] is not True or bridge_result["pipeline_spec"] is None:
                raise ValueError(bridge_result["decision"]["message"])
            pipeline_spec_path = output_root / "pipeline" / "pipeline_spec.json"
            _write_pipeline_spec(pipeline_spec_path, bridge_result["pipeline_spec"])
            artifact_descriptors.append(
                _artifact_ref_for_path(
                    artifact_kind="pipeline_run_spec",
                    artifact_id=bridge_result["pipeline_spec"]["run_id"],
                    path=pipeline_spec_path,
                    metadata={"role": "bridge_output"},
                )
            )
            stage_results.append(
                _stage_result(
                    stage_id="bridge",
                    stage_kind="pipeline_bridge",
                    status="success",
                    output_artifact_kind="pipeline_run_spec",
                    output_artifact_id=bridge_result["pipeline_spec"]["run_id"],
                    output_ref=str(pipeline_spec_path.resolve()),
                    metadata={"bridge_id": bridge_input["bridge_id"]},
                )
            )
        except Exception as exc:
            stage_results.append(
                _stage_result(
                    stage_id="bridge",
                    stage_kind="pipeline_bridge",
                    status="failed",
                    error_code="pipeline_bridge_failed",
                    error_message=str(exc),
                )
            )
            stage_results.append(
                _stage_result(
                    stage_id="execute",
                    stage_kind="pipeline_execution",
                    status="skipped",
                    error_code="upstream_stage_failed",
                    error_message="Skipped because pipeline bridge failed.",
                )
            )
            result_error_code = "controlled_workflow_bridge_failed"
            result_error_message = str(exc)
        else:
            pipeline_result = run_local_pipeline_v1(spec=bridge_result["pipeline_spec"])
            artifact_descriptors.extend(pipeline_result["artifact_descriptors"])
            final_step = (
                pipeline_result["step_results"][-1] if pipeline_result["step_results"] else None
            )
            pipeline_stage_status: Literal["success", "failed", "skipped"] = (
                "success" if pipeline_result["status"] == "success" else "failed"
            )
            stage_results.append(
                _stage_result(
                    stage_id="execute",
                    stage_kind="pipeline_execution",
                    status=pipeline_stage_status,
                    output_artifact_kind=pipeline_result["final_artifact_kind"],
                    output_artifact_id=(
                        None if final_step is None else final_step["output_artifact_id"]
                    ),
                    output_ref=pipeline_result["final_payload_ref"],
                    error_code=(
                        None
                        if pipeline_result["status"] == "success"
                        else pipeline_result["error_code"]
                    ),
                    error_message=(
                        None
                        if pipeline_result["status"] == "success"
                        else pipeline_result["error_message"]
                    ),
                    metadata={"pipeline_status": pipeline_result["status"]},
                )
            )
            final_artifact_kind = pipeline_result["final_artifact_kind"]
            final_payload_ref = pipeline_result["final_payload_ref"]
            if pipeline_result["status"] != "success":
                result_error_code = (
                    pipeline_result["error_code"] or "controlled_workflow_pipeline_failed"
                )
                result_error_message = (
                    pipeline_result["error_message"] or "Pipeline execution failed."
                )

    status = _status_from_stage_results(stage_results)
    stage_result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(stage_results))
    )
    result_material = {
        "workflow_id": validated_spec["workflow_id"],
        "status": status,
        "final_artifact_kind": final_artifact_kind,
        "final_payload_ref": final_payload_ref,
        "stage_results": _normalize_for_identity(stage_results),
        "error_code": result_error_code,
        "error_message": result_error_message,
    }
    result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(result_material))
    )
    manifest = validate_controlled_workflow_run_manifest_v1(
        {
            "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": validated_spec["workflow_run_id"],
            "workflow_id": validated_spec["workflow_id"],
            "mode": validated_spec["mode"],
            "status": status,
            "input_kind": validated_spec["input"]["input_kind"],
            "lane_id": validated_spec["lane"]["lane_id"],
            "destination_id": validated_spec["lane"]["destination_id"],
            "provider_mode": validated_spec["lane"]["provider_mode"],
            "final_artifact_kind": final_artifact_kind,
            "stage_count": len(stage_results),
            "succeeded_stages": sum(1 for stage in stage_results if stage["status"] == "success"),
            "failed_stages": sum(1 for stage in stage_results if stage["status"] == "failed"),
            "skipped_stages": sum(1 for stage in stage_results if stage["status"] == "skipped"),
            "result_sha256": result_sha256,
            "stage_result_sha256": stage_result_sha256,
            "metadata": {
                "allow_network": validated_spec["allow_network"],
                "allow_credentials": validated_spec["allow_credentials"],
                "allow_live_remote": validated_spec["allow_live_remote"],
                "decision": decision["message"],
            },
        }
    )
    result = validate_controlled_workflow_run_result_v1(
        {
            "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": validated_spec["workflow_run_id"],
            "workflow_id": validated_spec["workflow_id"],
            "status": status,
            "final_artifact_kind": final_artifact_kind,
            "final_payload_ref": final_payload_ref,
            "stage_results": stage_results,
            "manifest": manifest,
            "artifact_descriptors": artifact_descriptors,
            "error_code": result_error_code,
            "error_message": result_error_message,
        }
    )
    return _write_controlled_result(output_root=output_root, result=result)


__all__ = [
    "default_controlled_workflow_run_spec_v1",
    "run_controlled_workflow_v1",
]

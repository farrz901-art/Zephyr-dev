from __future__ import annotations

from collections.abc import Mapping
from os import PathLike
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.chunk_contracts import validate_chunking_config_v1
from zephyr_core.contracts.v2.embedding_provider_contracts import (
    validate_embedding_provider_config_v1,
)
from zephyr_core.contracts.v2.pipeline_bridge_contracts import (
    PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
    PipelineBridgeDecisionV1,
    PipelineBridgeInputV1,
    PipelineBridgeProviderModeV1,
    PipelineBridgeResultV1,
    validate_pipeline_bridge_input_v1,
    validate_pipeline_bridge_result_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
    PipelineInputArtifactV1,
    PipelineRunSpecV1,
    PipelineStepConfigV1,
    validate_pipeline_run_spec_v1,
)
from zephyr_core.contracts.v2.planning_contracts import (
    PlanningDiagnosticV1,
    validate_planning_diagnostic_v1,
)
from zephyr_core.contracts.v2.remote_vector_destination_contracts import (
    validate_remote_vector_destination_config_v1,
)
from zephyr_core.contracts.v2.vector_destination_contracts import (
    validate_local_vector_destination_config_v1,
)
from zephyr_core.contracts.v2.vector_payload_contracts import (
    validate_vector_payload_config_v1,
)
from zephyr_core.contracts.v2.workflow_compile_contracts import (
    CompiledWorkflowPlanV1,
    WorkflowLaneCompileResultV1,
    validate_compiled_workflow_plan_v1,
)

_ALLOWED_INPUT_ARTIFACT_KINDS = {
    "chunks",
    "partition_elements",
    "cleaned_elements",
    "text_documents",
}
_SOURCE_EXECUTION_INPUT_ARTIFACT_KINDS = {
    "raw_file",
    "downloaded_asset",
    "source_record",
    "object_reference",
    "message_event",
}
_ALLOWED_PROVIDER_MODES = {"deterministic_local", "fake_semantic"}
_ALLOWED_DESTINATION_IDS = {"local_vector", "fake_remote_vector"}
_ALLOWED_CHUNK_STRATEGIES = {"by_title", "by_character", "by_page"}
_ELIGIBLE_MODULES = {"chunker", "embedder", "vector_stager"}
_RESERVED_METADATA_KEYS = {
    "collection_name",
    "chunk_strategy",
    "vector_payload_id_namespace",
    "vector_payload_metadata_mode",
    "destination_metadata_mode",
    "allow_overwrite",
    "chunk_max_chars",
    "chunk_overlap_chars",
    "chunk_include_empty",
    "chunk_preserve_metadata",
    "chunk_title_element_types",
    "compile_id",
    "workflow_plan_id",
    "lane_kind",
    "bridge_source_kind",
}


def _normalize_modules(values: list[str]) -> list[str]:
    return sorted(set(values))


def _metadata_dict(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    return dict(metadata) if metadata is not None else {}


def _optional_metadata_str(metadata: Mapping[str, Any], key: str) -> str | None:
    value = metadata.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Pipeline bridge metadata '{key}' must be a str")
    return value


def _optional_metadata_bool(metadata: Mapping[str, Any], key: str) -> bool | None:
    value = metadata.get(key)
    if value is None:
        return None
    if not isinstance(value, bool):
        raise TypeError(f"Pipeline bridge metadata '{key}' must be a bool")
    return value


def _optional_metadata_int(metadata: Mapping[str, Any], key: str) -> int | None:
    value = metadata.get(key)
    if value is None:
        return None
    if not isinstance(value, int):
        raise TypeError(f"Pipeline bridge metadata '{key}' must be an int")
    return value


def _optional_metadata_str_list(metadata: Mapping[str, Any], key: str) -> list[str] | None:
    value = metadata.get(key)
    if value is None:
        return None
    if not isinstance(value, list):
        raise TypeError(f"Pipeline bridge metadata '{key}' must be a list")
    normalized: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Pipeline bridge metadata '{key}' entries must be strings")
        normalized.append(item)
    return normalized


def _mapping_get_str(mapping: Mapping[str, object], key: str) -> str | None:
    value = mapping.get(key)
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return None


def _non_empty_or_default(value: object, default: str) -> str:
    if isinstance(value, str) and value.strip():
        return value
    return default


def _sanitize_message(value: str) -> str:
    if "sk-" in value.lower():
        return "Pipeline bridge rejected secret-like input"
    return value


def _invalid_bridge_result(
    *,
    raw_bridge_input: Mapping[str, object],
    reason_code: str,
    message: str,
) -> PipelineBridgeResultV1:
    bridge_id = _mapping_get_str(raw_bridge_input, "bridge_id")
    destination_id = _mapping_get_str(raw_bridge_input, "destination_id")
    final_output = _mapping_get_str(raw_bridge_input, "final_output")
    input_artifact_kind = "invalid"
    raw_input_artifact = raw_bridge_input.get("input_artifact")
    if isinstance(raw_input_artifact, Mapping):
        raw_kind = _mapping_get_str(
            cast("Mapping[str, object]", raw_input_artifact),
            "artifact_kind",
        )
        if isinstance(raw_kind, str) and raw_kind.strip():
            input_artifact_kind = raw_kind
    provider_mode = _mapping_get_str(raw_bridge_input, "provider_mode")
    rejected_runtime_ids: list[str] = []
    if (
        isinstance(destination_id, str)
        and destination_id.strip()
        and destination_id not in _ALLOWED_DESTINATION_IDS
    ):
        rejected_runtime_ids.append(destination_id)
    if isinstance(provider_mode, str) and provider_mode not in _ALLOWED_PROVIDER_MODES:
        rejected_runtime_ids.append(provider_mode)
    result = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "ok": False,
        "bridge_id": _non_empty_or_default(bridge_id, "bridge_invalid"),
        "decision": {
            "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
            "ok": False,
            "bridge_id": _non_empty_or_default(bridge_id, "bridge_invalid"),
            "eligible": False,
            "reason_code": reason_code,
            "message": _sanitize_message(message),
            "required_runtime_ids": [],
            "rejected_runtime_ids": sorted(set(rejected_runtime_ids)),
            "missing_runtime_ids": [],
            "input_artifact_kind": input_artifact_kind,
            "destination_id": (
                destination_id
                if isinstance(destination_id, str) and destination_id.strip()
                else "invalid"
            ),
            "final_output": _non_empty_or_default(final_output, "invalid"),
            "warnings": [],
            "errors": [_sanitize_message(message)],
        },
        "pipeline_spec": None,
        "compile_id": None,
        "workflow_plan_id": None,
        "lane_id": None,
    }
    return validate_pipeline_bridge_result_v1(result)


def _select_lane_compile_result(
    compiled_plan: CompiledWorkflowPlanV1,
    lane_id: str | None,
) -> WorkflowLaneCompileResultV1:
    lane_results = compiled_plan["lane_compile_results"]
    if lane_id is None:
        if len(lane_results) != 1:
            raise ValueError(
                "Compiled workflow bridge requires lane_id "
                "when compiled workflow has multiple lanes"
            )
        return lane_results[0]
    for lane_result in lane_results:
        if lane_result["lane_id"] == lane_id:
            return lane_result
    raise ValueError(f"Compiled workflow bridge could not find lane_id '{lane_id}'")


def build_pipeline_bridge_input_from_planning_diagnostic_v1(
    *,
    bridge_id: str,
    input_artifact: PipelineInputArtifactV1,
    planning_diagnostic: Mapping[str, Any],
    provider_mode: Literal["deterministic_local", "fake_semantic"] = "deterministic_local",
    allow_network: bool = False,
    allow_credentials: bool = False,
    allow_live_remote: bool = False,
    metadata: Mapping[str, Any] | None = None,
) -> PipelineBridgeInputV1:
    diagnostic: PlanningDiagnosticV1 = validate_planning_diagnostic_v1(planning_diagnostic)
    final_output = diagnostic["final_output"]
    if final_output is None:
        raise ValueError("Planning diagnostic final_output must be non-null for PIPE2 bridge")
    bridge_metadata = _metadata_dict(metadata)
    bridge_metadata["bridge_source_kind"] = "workflow_plan_diagnostic"
    return validate_pipeline_bridge_input_v1(
        {
            "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
            "bridge_id": bridge_id,
            "source_kind": "workflow_plan_diagnostic",
            "lane_id": None,
            "input_artifact": input_artifact,
            "selected_modules": _normalize_modules(diagnostic["selected_modules"]),
            "destination_id": diagnostic["destination_id"],
            "final_output": final_output,
            "contract_path_reachable": diagnostic["contract_path_reachable"],
            "module_runtime_ready": diagnostic.get("module_runtime_ready", False),
            "destination_runtime_ready": diagnostic.get("destination_runtime_ready", False),
            "allow_network": allow_network,
            "allow_credentials": allow_credentials,
            "allow_live_remote": allow_live_remote,
            "provider_mode": provider_mode,
            "metadata": bridge_metadata,
        }
    )


def build_pipeline_bridge_input_from_compiled_workflow_v1(
    *,
    bridge_id: str,
    input_artifact: PipelineInputArtifactV1,
    compiled_workflow: Mapping[str, Any],
    lane_id: str | None = None,
    provider_mode: Literal["deterministic_local", "fake_semantic"] = "deterministic_local",
    allow_network: bool = False,
    allow_credentials: bool = False,
    allow_live_remote: bool = False,
    metadata: Mapping[str, Any] | None = None,
) -> PipelineBridgeInputV1:
    compiled_plan = validate_compiled_workflow_plan_v1(compiled_workflow)
    lane_result = _select_lane_compile_result(compiled_plan, lane_id)
    final_output = lane_result["final_output"]
    destination_id = lane_result["destination_id"]
    if final_output is None or destination_id is None:
        raise ValueError("Compiled workflow bridge lane must have final_output and destination_id")
    bridge_metadata = _metadata_dict(metadata)
    bridge_metadata["compile_id"] = compiled_plan["compile_id"]
    bridge_metadata["workflow_plan_id"] = compiled_plan["workflow_plan_id"]
    bridge_metadata["lane_kind"] = lane_result["lane_kind"]
    bridge_metadata["bridge_source_kind"] = "compiled_workflow_plan"
    return validate_pipeline_bridge_input_v1(
        {
            "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
            "bridge_id": bridge_id,
            "source_kind": "compiled_workflow_plan",
            "lane_id": lane_result["lane_id"],
            "input_artifact": input_artifact,
            "selected_modules": _normalize_modules(lane_result["selected_modules"]),
            "destination_id": destination_id,
            "final_output": final_output,
            "contract_path_reachable": lane_result["contract_path_reachable"],
            "module_runtime_ready": lane_result.get("module_runtime_ready", False),
            "destination_runtime_ready": lane_result.get("destination_runtime_ready", False),
            "allow_network": allow_network,
            "allow_credentials": allow_credentials,
            "allow_live_remote": allow_live_remote,
            "provider_mode": provider_mode,
            "metadata": bridge_metadata,
        }
    )


def _required_modules_for_input(input_artifact_kind: str) -> list[str]:
    if input_artifact_kind == "chunks":
        return ["embedder", "vector_stager"]
    return ["chunker", "embedder", "vector_stager"]


def _required_runtime_ids(
    input_artifact_kind: str,
    destination_id: str,
) -> list[str]:
    return _required_modules_for_input(input_artifact_kind) + [destination_id]


def _build_decision(
    *,
    bridge_input: PipelineBridgeInputV1,
    ok: bool,
    reason_code: str | None,
    message: str,
    required_runtime_ids: list[str],
    rejected_runtime_ids: list[str],
    missing_runtime_ids: list[str],
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> PipelineBridgeDecisionV1:
    payload: PipelineBridgeDecisionV1 = {
        "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "bridge_id": bridge_input["bridge_id"],
        "eligible": ok,
        "reason_code": reason_code,
        "message": message,
        "required_runtime_ids": sorted(set(required_runtime_ids)),
        "rejected_runtime_ids": sorted(set(rejected_runtime_ids)),
        "missing_runtime_ids": sorted(set(missing_runtime_ids)),
        "input_artifact_kind": bridge_input["input_artifact"]["artifact_kind"],
        "destination_id": bridge_input["destination_id"],
        "final_output": bridge_input["final_output"],
        "warnings": sorted(set(warnings or [])),
        "errors": sorted(set(errors or [])),
    }
    if "metadata" in bridge_input:
        payload["metadata"] = dict(bridge_input["metadata"])
    from zephyr_core.contracts.v2.pipeline_bridge_contracts import (
        validate_pipeline_bridge_decision_v1,
    )

    return validate_pipeline_bridge_decision_v1(payload)


def _evaluate_bridge_input(bridge_input: PipelineBridgeInputV1) -> PipelineBridgeDecisionV1:
    input_artifact_kind = bridge_input["input_artifact"]["artifact_kind"]
    destination_id = bridge_input["destination_id"]
    selected_modules = bridge_input["selected_modules"]
    required_runtime_ids = _required_runtime_ids(input_artifact_kind, destination_id)

    if (
        bridge_input["allow_network"]
        or bridge_input["allow_credentials"]
        or bridge_input["allow_live_remote"]
    ):
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="live_provider_or_destination_not_allowed",
            message=(
                "PIPE2 only generates local_deterministic pipeline specs "
                "with network and credentials disabled."
            ),
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[destination_id],
            missing_runtime_ids=[],
            errors=["allow_network, allow_credentials, and allow_live_remote must all be false"],
        )
    if (
        input_artifact_kind in _SOURCE_EXECUTION_INPUT_ARTIFACT_KINDS
        or "uns_partitioner" in selected_modules
    ):
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="source_or_partition_runtime_not_allowed",
            message=(
                "PIPE2 does not bridge source execution or "
                "uns_partitioner/OCR-style partition execution."
            ),
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=(
                ["uns_partitioner"] if "uns_partitioner" in selected_modules else []
            ),
            missing_runtime_ids=[],
            errors=["source execution inputs and uns_partitioner are not eligible for PIPE2"],
        )
    if input_artifact_kind not in _ALLOWED_INPUT_ARTIFACT_KINDS:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="input_artifact_not_allowed",
            message=f"PIPE2 does not support input artifact kind '{input_artifact_kind}'.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[],
            missing_runtime_ids=[],
            errors=[f"input_artifact_kind '{input_artifact_kind}' is not eligible for PIPE2"],
        )
    if bridge_input["provider_mode"] not in _ALLOWED_PROVIDER_MODES:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="live_provider_or_destination_not_allowed",
            message="PIPE2 only supports deterministic_local or fake_semantic provider_mode.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[bridge_input["provider_mode"]],
            missing_runtime_ids=[],
        )
    if destination_id not in _ALLOWED_DESTINATION_IDS:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="live_provider_or_destination_not_allowed",
            message=f"PIPE2 destination '{destination_id}' is not a local/test-safe destination.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[destination_id],
            missing_runtime_ids=[],
        )
    if not bridge_input["contract_path_reachable"]:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="contract_path_not_reachable",
            message="PIPE2 requires contract_path_reachable=true.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[],
            missing_runtime_ids=[],
        )
    if not bridge_input["module_runtime_ready"]:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="module_runtime_not_ready",
            message="PIPE2 requires module_runtime_ready=true.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[],
            missing_runtime_ids=[],
        )
    if not bridge_input["destination_runtime_ready"]:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="destination_runtime_not_ready",
            message="PIPE2 requires destination_runtime_ready=true.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[destination_id],
            missing_runtime_ids=[],
        )
    if bridge_input["final_output"] != "vector_payload":
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="hidden_compensation_not_allowed",
            message="PIPE2 requires final_output=vector_payload before the destination step.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[destination_id],
            missing_runtime_ids=[],
        )

    unknown_modules = sorted(
        module_id for module_id in selected_modules if module_id not in _ELIGIBLE_MODULES
    )
    if unknown_modules:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="invalid_module_chain",
            message="PIPE2 selected_modules must stay within chunker/embedder/vector_stager.",
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=unknown_modules,
            missing_runtime_ids=[],
        )

    required_modules = _required_modules_for_input(input_artifact_kind)
    missing_modules = sorted(
        module_id for module_id in required_modules if module_id not in selected_modules
    )
    if missing_modules:
        return _build_decision(
            bridge_input=bridge_input,
            ok=False,
            reason_code="invalid_module_chain",
            message=(
                "PIPE2 selected_modules are missing required local-safe "
                "modules for the input artifact chain."
            ),
            required_runtime_ids=required_runtime_ids,
            rejected_runtime_ids=[],
            missing_runtime_ids=missing_modules,
        )

    if input_artifact_kind == "chunks":
        extra_modules = sorted(
            module_id
            for module_id in selected_modules
            if module_id not in {"embedder", "vector_stager"}
        )
        if extra_modules:
            return _build_decision(
                bridge_input=bridge_input,
                ok=False,
                reason_code="invalid_module_chain",
                message=(
                    "PIPE2 chunks input may only bridge embedder and "
                    "vector_stager before the destination."
                ),
                required_runtime_ids=required_runtime_ids,
                rejected_runtime_ids=extra_modules,
                missing_runtime_ids=[],
            )
    else:
        extra_modules = sorted(
            module_id
            for module_id in selected_modules
            if module_id not in {"chunker", "embedder", "vector_stager"}
        )
        if extra_modules:
            return _build_decision(
                bridge_input=bridge_input,
                ok=False,
                reason_code="invalid_module_chain",
                message=(
                    "PIPE2 partition-like inputs may only bridge chunker, "
                    "embedder, and vector_stager."
                ),
                required_runtime_ids=required_runtime_ids,
                rejected_runtime_ids=extra_modules,
                missing_runtime_ids=[],
            )

    return _build_decision(
        bridge_input=bridge_input,
        ok=True,
        reason_code=None,
        message="PIPE2 bridge input is eligible for a local_deterministic PipelineRunSpecV1.",
        required_runtime_ids=required_runtime_ids,
        rejected_runtime_ids=[],
        missing_runtime_ids=[],
    )


def _build_chunk_step_config(metadata: Mapping[str, Any]) -> PipelineStepConfigV1:
    strategy = _optional_metadata_str(metadata, "chunk_strategy") or "by_character"
    if strategy not in _ALLOWED_CHUNK_STRATEGIES:
        raise ValueError("PIPE2 chunk_strategy override must be by_title, by_character, or by_page")
    max_chars = _optional_metadata_int(metadata, "chunk_max_chars") or 80
    overlap_chars = _optional_metadata_int(metadata, "chunk_overlap_chars") or 0
    include_empty = _optional_metadata_bool(metadata, "chunk_include_empty")
    preserve_metadata = _optional_metadata_bool(metadata, "chunk_preserve_metadata")
    title_element_types = _optional_metadata_str_list(metadata, "chunk_title_element_types")
    chunk_config = validate_chunking_config_v1(
        {
            "schema_version": 1,
            "strategy": strategy,
            "max_chars": max_chars,
            "overlap_chars": overlap_chars,
            "include_empty": False if include_empty is None else include_empty,
            "preserve_metadata": True if preserve_metadata is None else preserve_metadata,
            "title_element_types": [] if title_element_types is None else title_element_types,
        }
    )
    return {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": "chunk",
        "step_kind": "module",
        "runtime_id": "chunker",
        "input_artifact_kind": "chunks",  # placeholder overwritten by caller
        "output_artifact_kind": "chunks",
        "required": True,
        "config": dict(chunk_config),
    }


def _build_embed_step_config(provider_mode: PipelineBridgeProviderModeV1) -> PipelineStepConfigV1:
    provider_config = validate_embedding_provider_config_v1(
        {
            "schema_version": 1,
            "provider_id": provider_mode,
            "model": "deterministic-hash-v1"
            if provider_mode == "deterministic_local"
            else "fake-semantic-v1",
            "dimensions": 16,
            "batch_size": 64,
            "normalize": True,
            "timeout_seconds": None,
            "base_url": None,
            "api_key_env_var": None,
            "api_key_ref": None,
            "live_enabled": False,
            "preserve_metadata": True,
        }
    )
    return {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": "embed",
        "step_kind": "module",
        "runtime_id": "embedder",
        "input_artifact_kind": "chunks",
        "output_artifact_kind": "embedded_chunks",
        "required": True,
        "config": dict(provider_config),
    }


def _build_stage_step_config(metadata: Mapping[str, Any]) -> PipelineStepConfigV1:
    metadata_mode = _optional_metadata_str(metadata, "vector_payload_metadata_mode") or "preserve"
    id_namespace = _optional_metadata_str(metadata, "vector_payload_id_namespace") or "default"
    stage_config = validate_vector_payload_config_v1(
        {
            "schema_version": 1,
            "payload_format": "generic_vector_payload_v1",
            "id_namespace": id_namespace,
            "include_text": True,
            "include_source": True,
            "metadata_mode": metadata_mode,
        }
    )
    return {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": "stage",
        "step_kind": "module",
        "runtime_id": "vector_stager",
        "input_artifact_kind": "embedded_chunks",
        "output_artifact_kind": "vector_payload",
        "required": True,
        "config": dict(stage_config),
    }


def _build_write_step_config(
    *,
    destination_id: str,
    metadata: Mapping[str, Any],
) -> PipelineStepConfigV1:
    collection_name = _optional_metadata_str(metadata, "collection_name") or "default"
    destination_metadata_mode = (
        _optional_metadata_str(metadata, "destination_metadata_mode") or "preserve"
    )
    config: dict[str, Any]
    if destination_id == "local_vector":
        allow_overwrite = _optional_metadata_bool(metadata, "allow_overwrite")
        config = dict(
            validate_local_vector_destination_config_v1(
                {
                    "schema_version": 1,
                    "destination_kind": "local_vector",
                    "collection_name": collection_name,
                    "idempotency_mode": "upsert",
                    "index_format": "local_vector_index_jsonl_v1",
                    "metadata_mode": destination_metadata_mode,
                    "allow_overwrite": True if allow_overwrite is None else allow_overwrite,
                }
            )
        )
        output_artifact_kind = "local_vector_destination_write_result"
    else:
        config = dict(
            validate_remote_vector_destination_config_v1(
                {
                    "schema_version": 1,
                    "destination_id": "fake_remote_vector",
                    "collection_name": collection_name,
                    "endpoint_url": None,
                    "api_key_env_var": None,
                    "api_key_ref": None,
                    "live_enabled": False,
                    "batch_size": 64,
                    "timeout_seconds": None,
                    "idempotency_mode": "upsert",
                    "vector_field_name": "vector",
                    "text_field_name": "text",
                    "metadata_field_name": "metadata",
                    "source_field_name": "source",
                    "metadata_mode": destination_metadata_mode,
                    "create_collection_if_missing": False,
                    "dry_run": True,
                }
            )
        )
        output_artifact_kind = "remote_vector_destination_write_result"
    return {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "step_id": "write",
        "step_kind": "destination",
        "runtime_id": destination_id,
        "input_artifact_kind": "vector_payload",
        "output_artifact_kind": output_artifact_kind,
        "required": True,
        "config": config,
    }


def _build_pipeline_steps(bridge_input: PipelineBridgeInputV1) -> list[PipelineStepConfigV1]:
    metadata = cast("Mapping[str, Any]", bridge_input.get("metadata", {}))
    steps: list[PipelineStepConfigV1] = []
    input_artifact_kind = bridge_input["input_artifact"]["artifact_kind"]
    if input_artifact_kind != "chunks":
        chunk_step = _build_chunk_step_config(metadata)
        chunk_step["input_artifact_kind"] = input_artifact_kind
        steps.append(chunk_step)
    steps.append(_build_embed_step_config(bridge_input["provider_mode"]))
    steps.append(_build_stage_step_config(metadata))
    steps.append(
        _build_write_step_config(
            destination_id=bridge_input["destination_id"],
            metadata=metadata,
        )
    )
    return steps


def bridge_static_plan_to_pipeline_spec_v1(
    *,
    bridge_input: PipelineBridgeInputV1,
    run_id: str,
    pipeline_id: str,
    output_dir: str | PathLike[str],
    fail_fast: bool = True,
) -> PipelineBridgeResultV1:
    try:
        validated_input = validate_pipeline_bridge_input_v1(bridge_input)
    except Exception as exc:
        raw_input = cast("Mapping[str, object]", bridge_input)
        reason_code = "invalid_bridge_input"
        provider_mode = raw_input.get("provider_mode")
        destination_id = raw_input.get("destination_id")
        if provider_mode == "openai_compatible" or destination_id in {
            "weaviate",
            "weaviate_compatible",
            "qdrant",
            "pinecone",
            "milvus",
        }:
            reason_code = "live_provider_or_destination_not_allowed"
        return _invalid_bridge_result(
            raw_bridge_input=raw_input,
            reason_code=reason_code,
            message=str(exc),
        )

    decision = _evaluate_bridge_input(validated_input)
    metadata = dict(validated_input.get("metadata", {}))
    compile_id = cast("str | None", metadata.get("compile_id"))
    workflow_plan_id = cast("str | None", metadata.get("workflow_plan_id"))

    if not decision["ok"]:
        return validate_pipeline_bridge_result_v1(
            {
                "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
                "ok": False,
                "bridge_id": validated_input["bridge_id"],
                "decision": decision,
                "pipeline_spec": None,
                "compile_id": compile_id,
                "workflow_plan_id": workflow_plan_id,
                "lane_id": validated_input["lane_id"],
                "metadata": metadata or None,
            }
        )

    steps = _build_pipeline_steps(validated_input)
    spec_metadata = {
        "bridge_id": validated_input["bridge_id"],
        "source_kind": validated_input["source_kind"],
        "provider_mode": validated_input["provider_mode"],
        "destination_id": validated_input["destination_id"],
    }
    if validated_input["lane_id"] is not None:
        spec_metadata["lane_id"] = validated_input["lane_id"]
    if compile_id is not None:
        spec_metadata["compile_id"] = compile_id
    if workflow_plan_id is not None:
        spec_metadata["workflow_plan_id"] = workflow_plan_id

    pipeline_spec: PipelineRunSpecV1 = validate_pipeline_run_spec_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "run_id": run_id,
            "pipeline_id": pipeline_id,
            "mode": "local_deterministic",
            "input_artifact": validated_input["input_artifact"],
            "steps": steps,
            "output_dir": str(output_dir),
            "fail_fast": fail_fast,
            "allow_network": validated_input["allow_network"],
            "allow_credentials": validated_input["allow_credentials"],
            "allow_live_remote": validated_input["allow_live_remote"],
            "metadata": spec_metadata,
        }
    )
    return validate_pipeline_bridge_result_v1(
        {
            "schema_version": PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,
            "ok": True,
            "bridge_id": validated_input["bridge_id"],
            "decision": decision,
            "pipeline_spec": pipeline_spec,
            "compile_id": compile_id,
            "workflow_plan_id": workflow_plan_id,
            "lane_id": validated_input["lane_id"],
            "metadata": metadata or None,
        }
    )


__all__ = [
    "build_pipeline_bridge_input_from_compiled_workflow_v1",
    "build_pipeline_bridge_input_from_planning_diagnostic_v1",
    "bridge_static_plan_to_pipeline_spec_v1",
]

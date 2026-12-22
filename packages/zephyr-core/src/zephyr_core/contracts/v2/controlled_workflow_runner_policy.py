from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
    ControlledWorkflowInputV1,
    ControlledWorkflowRunSpecV1,
    validate_controlled_workflow_run_spec_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    validate_pipeline_input_artifact_v1,
)


class ControlledWorkflowRunDecisionV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    eligible: bool
    reason_code: str | None
    message: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def _decision(
    *,
    ok: bool,
    reason_code: str | None,
    message: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> ControlledWorkflowRunDecisionV1:
    payload: ControlledWorkflowRunDecisionV1 = {
        "schema_version": CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "eligible": ok,
        "reason_code": reason_code,
        "message": message,
        "warnings": sorted(set(warnings or [])),
        "errors": sorted(set(errors or [])),
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return payload


def _input_artifact_kind(input_value: ControlledWorkflowInputV1) -> str:
    if input_value["input_kind"] == "pipeline_input_artifact":
        payload = input_value["payload"]
        if not isinstance(payload, Mapping):
            raise TypeError("pipeline_input_artifact payload must be an object")
        validated = validate_pipeline_input_artifact_v1(cast("Mapping[str, object]", payload))
        return validated["artifact_kind"]
    return {
        "src1_inline_text_documents": "text_documents",
        "src1_inline_partition_elements": "partition_elements",
        "src1_inline_chunks": "chunks",
        "src1_existing_chunk_records": "chunks",
        "src2_local_text_file_partition": "partition_elements",
        "src2_local_markdown_file_partition": "partition_elements",
    }[input_value["input_kind"]]


def evaluate_controlled_workflow_run_spec_v1(
    *,
    spec: ControlledWorkflowRunSpecV1,
) -> ControlledWorkflowRunDecisionV1:
    try:
        validated_spec = validate_controlled_workflow_run_spec_v1(spec)
    except Exception as exc:
        raw_spec = cast("Mapping[str, object]", spec)
        raw_input = raw_spec.get("input")
        if isinstance(raw_input, Mapping):
            raw_payload = cast("Mapping[str, object]", raw_input).get("payload")
            if isinstance(raw_payload, Mapping):
                artifact_kind = cast("Mapping[str, object]", raw_payload).get("artifact_kind")
                if artifact_kind == "existing_vector":
                    return _decision(
                        ok=False,
                        reason_code="existing_vector_not_supported",
                        message=(
                            "Controlled workflow runner does not route existing_vector "
                            "inputs into chunk/embed pipelines."
                        ),
                        warnings=["existing_vector inputs require a future vector-source bridge"],
                    )
        message = str(exc)
        lowered = message.lower()
        reason_code = "invalid_controlled_workflow_run_spec"
        if (
            "allow_network" in lowered
            or "allow_credentials" in lowered
            or "allow_live_remote" in lowered
        ):
            reason_code = "network_credentials_live_not_allowed"
        elif "selected_modules" in lowered:
            reason_code = "invalid_selected_module_chain"
        elif "existing_vector" in lowered:
            reason_code = "existing_vector_not_supported"
        return _decision(
            ok=False,
            reason_code=reason_code,
            message=message,
            errors=[message],
        )

    lane = validated_spec["lane"]
    artifact_kind = _input_artifact_kind(validated_spec["input"])
    if not lane["contract_path_reachable"]:
        return _decision(
            ok=False,
            reason_code="contract_path_unreachable",
            message="Controlled workflow runner requires contract_path_reachable=true.",
            errors=["lane contract_path_reachable is false"],
        )
    if not lane["module_runtime_ready"]:
        return _decision(
            ok=False,
            reason_code="module_runtime_not_ready",
            message="Controlled workflow runner requires module_runtime_ready=true.",
            errors=["lane module_runtime_ready is false"],
        )
    if not lane["destination_runtime_ready"]:
        return _decision(
            ok=False,
            reason_code="destination_runtime_not_ready",
            message="Controlled workflow runner requires destination_runtime_ready=true.",
            errors=["lane destination_runtime_ready is false"],
        )
    if (
        validated_spec["allow_network"]
        or validated_spec["allow_credentials"]
        or validated_spec["allow_live_remote"]
    ):
        return _decision(
            ok=False,
            reason_code="network_credentials_live_not_allowed",
            message=(
                "Controlled workflow runner does not allow network, credentials, "
                "or live remote flags."
            ),
            errors=["allow_network/allow_credentials/allow_live_remote must all be false"],
        )
    if lane["final_output"] != "vector_payload":
        return _decision(
            ok=False,
            reason_code="unsupported_final_output",
            message="Controlled workflow runner requires final_output=vector_payload.",
            errors=["lane final_output must be vector_payload"],
        )
    if lane["destination_id"] not in {"local_vector", "fake_remote_vector"}:
        return _decision(
            ok=False,
            reason_code="live_provider_or_destination_not_allowed",
            message="Controlled workflow runner supports only local_vector and fake_remote_vector.",
            errors=[f"destination_id '{lane['destination_id']}' is unsupported"],
        )
    if lane["provider_mode"] not in {"deterministic_local", "fake_semantic"}:
        return _decision(
            ok=False,
            reason_code="live_provider_or_destination_not_allowed",
            message=(
                "Controlled workflow runner supports only deterministic_local "
                "and fake_semantic providers."
            ),
            errors=[f"provider_mode '{lane['provider_mode']}' is unsupported"],
        )
    if artifact_kind in {
        "embedded_chunks",
        "vector_payload",
        "existing_vector",
        "raw_file",
        "downloaded_asset",
    }:
        if artifact_kind == "existing_vector":
            return _decision(
                ok=False,
                reason_code="existing_vector_not_supported",
                message=(
                    "Controlled workflow runner does not route existing_vector "
                    "inputs into chunk/embed pipelines."
                ),
                warnings=["existing_vector inputs require a future vector-source bridge"],
            )
        return _decision(
            ok=False,
            reason_code="unsupported_pipeline_input_artifact_kind",
            message=(
                "Controlled workflow runner supports only chunks, partition_elements, "
                "and text_documents pipeline inputs."
            ),
            errors=[f"artifact_kind '{artifact_kind}' is unsupported"],
        )
    if validated_spec["input"]["input_kind"] not in {
        "pipeline_input_artifact",
        "src1_inline_text_documents",
        "src1_inline_partition_elements",
        "src1_inline_chunks",
        "src1_existing_chunk_records",
        "src2_local_text_file_partition",
        "src2_local_markdown_file_partition",
    }:
        return _decision(
            ok=False,
            reason_code="unsupported_input_kind",
            message="Controlled workflow runner input_kind is unsupported.",
            errors=[f"input_kind '{validated_spec['input']['input_kind']}' is unsupported"],
        )
    return _decision(
        ok=True,
        reason_code=None,
        message=(
            f"Controlled workflow runner accepted {validated_spec['input']['input_kind']} "
            f"for {artifact_kind} -> {lane['destination_id']}."
        ),
        metadata={
            "artifact_kind": artifact_kind,
            "lane_id": lane["lane_id"],
            "source_kind": lane["source_kind"],
        },
    )


__all__ = [
    "ControlledWorkflowRunDecisionV1",
    "evaluate_controlled_workflow_run_spec_v1",
]

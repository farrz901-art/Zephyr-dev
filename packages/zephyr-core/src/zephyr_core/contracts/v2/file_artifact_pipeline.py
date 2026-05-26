from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
    FilePartitionResultV1,
    FilePartitionToPipelineInputResultV1,
    validate_file_partition_result_v1,
    validate_file_partition_to_pipeline_input_result_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
    PipelineInputArtifactV1,
    validate_pipeline_input_artifact_v1,
)


def _build_result(
    *,
    result: FilePartitionResultV1,
    ok: bool,
    pipeline_input_artifact: PipelineInputArtifactV1 | None,
    reason_code: str | None,
    message: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> FilePartitionToPipelineInputResultV1:
    payload: FilePartitionToPipelineInputResultV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "output_artifact_kind": result["output_artifact_kind"],
        "pipeline_input_artifact": pipeline_input_artifact,
        "reason_code": reason_code,
        "message": message,
        "warnings": sorted(set(warnings or [])),
        "errors": sorted(set(errors or [])),
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_file_partition_to_pipeline_input_result_v1(payload)


def _normalize_partition_elements_payload(payload: object) -> dict[str, Any] | None:
    if isinstance(payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", payload)
        if "elements" in payload_mapping and isinstance(payload_mapping.get("elements"), list):
            return {"elements": cast("list[dict[str, Any]]", payload_mapping.get("elements"))}
        if "partition_elements" in payload_mapping and isinstance(
            payload_mapping.get("partition_elements"), list
        ):
            return {
                "elements": cast("list[dict[str, Any]]", payload_mapping.get("partition_elements"))
            }
    if isinstance(payload, list):
        return {"elements": cast("list[dict[str, Any]]", payload)}
    return None


def _pipeline_input(
    *,
    artifact_kind: str,
    artifact_id: str,
    payload: dict[str, Any],
    metadata: Mapping[str, Any] | None = None,
) -> PipelineInputArtifactV1:
    artifact: PipelineInputArtifactV1 = {
        "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "payload": payload,
    }
    if metadata is not None:
        artifact["metadata"] = dict(metadata)
    return validate_pipeline_input_artifact_v1(artifact)


def file_partition_result_to_pipeline_input_v1(
    *,
    result: FilePartitionResultV1,
) -> FilePartitionToPipelineInputResultV1:
    validated_result = validate_file_partition_result_v1(result)
    metadata = {
        "file_artifact_id": validated_result["input_artifact"]["file_artifact_id"],
        "output_artifact_id": validated_result["output_artifact_id"],
        "source_id": validated_result["input_artifact"]["source_id"],
    }
    if validated_result["output_artifact_kind"] == "partition_elements":
        normalized_payload = _normalize_partition_elements_payload(validated_result["payload"])
        if normalized_payload is None:
            return _build_result(
                result=validated_result,
                ok=False,
                pipeline_input_artifact=None,
                reason_code="unsupported_partition_payload_shape",
                message=(
                    "SRC2 partition_elements payload is not compatible with "
                    "PipelineInputArtifactV1."
                ),
                errors=[
                    "partition_elements payload must be a list or contain "
                    "elements/partition_elements"
                ],
                metadata=metadata,
            )
        return _build_result(
            result=validated_result,
            ok=True,
            pipeline_input_artifact=_pipeline_input(
                artifact_kind="partition_elements",
                artifact_id=validated_result["output_artifact_id"],
                payload=normalized_payload,
                metadata=metadata,
            ),
            reason_code=None,
            message=(
                "SRC2 file partition result mapped to PipelineInputArtifactV1 partition_elements."
            ),
            metadata=metadata,
        )
    return _build_result(
        result=validated_result,
        ok=False,
        pipeline_input_artifact=None,
        reason_code="unsupported_partition_output_kind",
        message=(
            "SRC2 file partition output is well-formed but not supported for pipeline input "
            "mapping."
        ),
        errors=[
            f"output_artifact_kind '{validated_result['output_artifact_kind']}' is unsupported"
        ],
        metadata=metadata,
    )


__all__ = ["file_partition_result_to_pipeline_input_v1"]

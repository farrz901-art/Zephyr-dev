from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
    PipelineInputArtifactV1,
    validate_pipeline_input_artifact_v1,
)
from zephyr_core.contracts.v2.source_artifact_runtime_contracts import (
    SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
    SourceArtifactReadResultV1,
    SourceToPipelineInputResultV1,
    validate_source_artifact_read_result_v1,
    validate_source_to_pipeline_input_result_v1,
)


def _build_result(
    *,
    result: SourceArtifactReadResultV1,
    ok: bool,
    pipeline_input_artifact: PipelineInputArtifactV1 | None,
    reason_code: str | None,
    message: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> SourceToPipelineInputResultV1:
    payload: SourceToPipelineInputResultV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "source_kind": result["source_kind"],
        "output_artifact_kind": result["output_artifact_kind"],
        "pipeline_input_artifact": pipeline_input_artifact,
        "reason_code": reason_code,
        "message": message,
        "warnings": sorted(set(warnings or [])),
        "errors": sorted(set(errors or [])),
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_source_to_pipeline_input_result_v1(payload)


def _normalize_text_documents_payload(payload: object) -> dict[str, Any] | None:
    if isinstance(payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", payload)
        if "documents" in payload_mapping and isinstance(payload_mapping.get("documents"), list):
            return {"documents": cast("list[dict[str, Any]]", payload_mapping.get("documents"))}
        if "text_documents" in payload_mapping and isinstance(
            payload_mapping.get("text_documents"),
            list,
        ):
            return {
                "documents": cast("list[dict[str, Any]]", payload_mapping.get("text_documents"))
            }
    if isinstance(payload, list):
        return {"documents": cast("list[dict[str, Any]]", payload)}
    return None


def _normalize_partition_elements_payload(payload: object) -> dict[str, Any] | None:
    if isinstance(payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", payload)
        if "elements" in payload_mapping and isinstance(payload_mapping.get("elements"), list):
            return {"elements": cast("list[dict[str, Any]]", payload_mapping.get("elements"))}
        if "partition_elements" in payload_mapping and isinstance(
            payload_mapping.get("partition_elements"),
            list,
        ):
            return {
                "elements": cast(
                    "list[dict[str, Any]]",
                    payload_mapping.get("partition_elements"),
                )
            }
    if isinstance(payload, list):
        return {"elements": cast("list[dict[str, Any]]", payload)}
    return None


def _normalize_chunks_payload(payload: object) -> dict[str, Any] | None:
    if isinstance(payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", payload)
        if "chunks" in payload_mapping and isinstance(payload_mapping.get("chunks"), list):
            return {"chunks": cast("list[dict[str, Any]]", payload_mapping.get("chunks"))}
        if "existing_chunks" in payload_mapping and isinstance(
            payload_mapping.get("existing_chunks"),
            list,
        ):
            return {"chunks": cast("list[dict[str, Any]]", payload_mapping.get("existing_chunks"))}
        if "records" in payload_mapping and isinstance(payload_mapping.get("records"), list):
            return {"chunks": cast("list[dict[str, Any]]", payload_mapping.get("records"))}
    if isinstance(payload, list):
        return {"chunks": cast("list[dict[str, Any]]", payload)}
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


def source_artifact_read_result_to_pipeline_input_v1(
    *,
    result: SourceArtifactReadResultV1,
) -> SourceToPipelineInputResultV1:
    validated_result = validate_source_artifact_read_result_v1(result)
    metadata = {
        "source_id": validated_result["source_id"],
        "output_artifact_id": validated_result["output_artifact_id"],
    }

    if validated_result["output_artifact_kind"] == "text_documents":
        normalized_payload = _normalize_text_documents_payload(validated_result["payload"])
        if normalized_payload is None:
            return _build_result(
                result=validated_result,
                ok=False,
                pipeline_input_artifact=None,
                reason_code="unsupported_source_payload_shape",
                message=(
                    "SRC1 text_documents payload is not compatible with PipelineInputArtifactV1."
                ),
                errors=[
                    "text_documents payload must be a list or contain documents/text_documents"
                ],
                metadata=metadata,
            )
        return _build_result(
            result=validated_result,
            ok=True,
            pipeline_input_artifact=_pipeline_input(
                artifact_kind="text_documents",
                artifact_id=validated_result["output_artifact_id"],
                payload=normalized_payload,
                metadata=metadata,
            ),
            reason_code=None,
            message="SRC1 source artifact mapped to PipelineInputArtifactV1 text_documents.",
            metadata=metadata,
        )

    if validated_result["output_artifact_kind"] == "partition_elements":
        normalized_payload = _normalize_partition_elements_payload(validated_result["payload"])
        if normalized_payload is None:
            return _build_result(
                result=validated_result,
                ok=False,
                pipeline_input_artifact=None,
                reason_code="unsupported_source_payload_shape",
                message=(
                    "SRC1 partition_elements payload is not compatible with "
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
            message="SRC1 source artifact mapped to PipelineInputArtifactV1 partition_elements.",
            metadata=metadata,
        )

    if validated_result["output_artifact_kind"] in {"chunks", "existing_chunk"}:
        normalized_payload = _normalize_chunks_payload(validated_result["payload"])
        if normalized_payload is None:
            return _build_result(
                result=validated_result,
                ok=False,
                pipeline_input_artifact=None,
                reason_code="unsupported_source_payload_shape",
                message="SRC1 chunks payload is not compatible with PipelineInputArtifactV1.",
                errors=["chunks payload must be a list or contain chunks/existing_chunks/records"],
                metadata=metadata,
            )
        return _build_result(
            result=validated_result,
            ok=True,
            pipeline_input_artifact=_pipeline_input(
                artifact_kind="chunks",
                artifact_id=validated_result["output_artifact_id"],
                payload=normalized_payload,
                metadata=metadata,
            ),
            reason_code=None,
            message="SRC1 source artifact mapped to PipelineInputArtifactV1 chunks.",
            metadata=metadata,
        )

    if validated_result["output_artifact_kind"] == "existing_vector":
        return _build_result(
            result=validated_result,
            ok=False,
            pipeline_input_artifact=None,
            reason_code="existing_vector_pipeline_mapping_deferred",
            message=(
                "SRC1 preserves existing_vector source artifacts but does not map them into "
                "document/chunk pipelines. A future vector-source bridge is required."
            ),
            warnings=["existing_vector source artifacts are not treated as raw documents"],
            metadata=metadata,
        )

    return _build_result(
        result=validated_result,
        ok=False,
        pipeline_input_artifact=None,
        reason_code="unsupported_source_artifact_kind",
        message=(
            "SRC1 source artifact output is well-formed but not supported for pipeline input "
            "mapping."
        ),
        errors=[
            f"output_artifact_kind '{validated_result['output_artifact_kind']}' is unsupported"
        ],
        metadata=metadata,
    )


__all__ = ["source_artifact_read_result_to_pipeline_input_v1"]

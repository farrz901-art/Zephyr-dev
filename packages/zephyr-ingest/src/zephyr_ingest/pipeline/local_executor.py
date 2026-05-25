from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal, TypedDict, cast

from uns_stream.embedding.provider_embedder import run_semantic_embedder_v1
from uns_stream.embedding.providers import default_embedding_provider_config_v1
from uns_stream.vector_staging.payload import default_vector_payload_config_v1, run_vector_stager_v1
from zephyr_core.contracts.v2.chunk_contracts import ChunkingResultV1
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    ModuleRunContextV1,
    ModuleRunReceiptV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.pipeline_execution_contracts import (
    PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
    PipelineInputArtifactV1,
    PipelineRunManifestV1,
    PipelineRunResultV1,
    PipelineRunSpecV1,
    PipelineStepConfigV1,
    PipelineStepResultV1,
    canonical_pipeline_json_v1,
    sha256_pipeline_text_v1,
    validate_pipeline_run_manifest_v1,
    validate_pipeline_run_result_v1,
    validate_pipeline_run_spec_v1,
    validate_pipeline_step_result_v1,
)
from zephyr_core.contracts.v2.remote_vector_destination_contracts import (
    validate_remote_vector_destination_write_result_v1,
)
from zephyr_core.contracts.v2.rule_based_chunker import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from zephyr_core.contracts.v2.vector_destination_contracts import (
    validate_local_vector_destination_write_result_v1,
)
from zephyr_ingest.destinations.local_vector import (
    default_local_vector_destination_config_v1,
    run_local_vector_destination_write_v1,
)
from zephyr_ingest.destinations.remote_vector import (
    default_remote_vector_destination_config_v1,
    run_remote_vector_destination_write_v1,
)


class _DispatchEntry(TypedDict):
    step_kind: Literal["module", "destination"]
    accepts: tuple[str, ...]
    produces: str
    callable: Callable[..., object]


class _StepExecutionOutcome(TypedDict):
    output_payload: object
    output_artifact_id: str | None
    artifact_descriptors: list[ModuleArtifactRefV1]
    receipt: object | None


_IDENTITY_TIMESTAMP_FIELDS = {"started_at_utc", "finished_at_utc", "duration_ms"}
_IDENTITY_PATH_FIELDS = {"path", "output_payload_ref", "final_payload_ref", "output_dir"}
_IDENTITY_NULL_FIELDS = {"input_payload_sha256", "receipt"}
_IDENTITY_ARTIFACT_FIELDS = {"path", "sha256", "size_bytes"}
_SUPPORTED_RUNTIME_IDS = (
    "chunker",
    "embedder",
    "vector_stager",
    "local_vector",
    "fake_remote_vector",
)
_DISPATCH_TABLE: dict[str, _DispatchEntry] = {
    "chunker": {
        "step_kind": "module",
        "accepts": ("partition_elements", "cleaned_elements", "text_documents"),
        "produces": "chunks",
        "callable": run_rule_based_chunker_v1,
    },
    "embedder": {
        "step_kind": "module",
        "accepts": ("chunks",),
        "produces": "embedded_chunks",
        "callable": run_semantic_embedder_v1,
    },
    "vector_stager": {
        "step_kind": "module",
        "accepts": ("embedded_chunks",),
        "produces": "vector_payload",
        "callable": run_vector_stager_v1,
    },
    "local_vector": {
        "step_kind": "destination",
        "accepts": ("vector_payload",),
        "produces": "local_vector_destination_write_result",
        "callable": run_local_vector_destination_write_v1,
    },
    "fake_remote_vector": {
        "step_kind": "destination",
        "accepts": ("vector_payload",),
        "produces": "remote_vector_destination_write_result",
        "callable": run_remote_vector_destination_write_v1,
    },
}


def _canonical_json_text(payload: object, *, pretty: bool = False) -> str:
    return canonical_pipeline_json_v1(payload, pretty=pretty)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(text, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _sanitize_segment(value: str) -> str:
    sanitized = "".join(char if char.isalnum() or char in {"-", "_"} else "_" for char in value)
    while "__" in sanitized:
        sanitized = sanitized.replace("__", "_")
    sanitized = sanitized.strip("_")
    return sanitized or "step"


def _normalize_for_identity(payload: object) -> object:
    if isinstance(payload, Mapping):
        normalized: dict[str, object] = {}
        for key, value in cast("Mapping[str, object]", payload).items():
            if (
                key in _IDENTITY_TIMESTAMP_FIELDS
                or key in _IDENTITY_NULL_FIELDS
                or key in _IDENTITY_PATH_FIELDS
                or key.endswith("_path")
            ):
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


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    media_type: str,
    metadata: dict[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": media_type,
    }
    if metadata is not None:
        artifact_ref["metadata"] = metadata
    return validate_module_artifact_ref_v1(artifact_ref)


def _input_artifact_sha256(input_artifact: PipelineInputArtifactV1) -> str:
    material = {
        "artifact_kind": input_artifact["artifact_kind"],
        "artifact_id": input_artifact["artifact_id"],
        "payload": input_artifact["payload"],
    }
    return _sha256_text(_canonical_json_text(material))


def _build_step_output_artifact_id(
    *,
    output_artifact_kind: str,
    output_payload: object,
) -> str:
    payload_sha256 = _sha256_text(_canonical_json_text(_normalize_for_identity(output_payload)))
    return f"{output_artifact_kind}_v1_{payload_sha256[:24]}"


def _build_pipeline_context(
    *,
    spec: PipelineRunSpecV1,
    step: PipelineStepConfigV1,
    step_index: int,
) -> ModuleRunContextV1:
    return {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "run_id": spec["run_id"],
        "workflow_id": spec["pipeline_id"],
        "workflow_plan_id": None,
        "compile_id": None,
        "lane_id": "lane_pipeline",
        "node_id": f"{step_index + 1:03d}_{step['step_id']}",
        "module_id": step["runtime_id"],
        "pipeline_version": spec["mode"],
        "metadata": {"pipeline_id": spec["pipeline_id"]},
    }


def _default_chunker_config(step: PipelineStepConfigV1) -> Mapping[str, Any]:
    if step["config"]:
        return step["config"]
    return default_chunking_config_v1(strategy="by_character", max_chars=80, overlap_chars=0)


def _default_embedder_config(step: PipelineStepConfigV1) -> Mapping[str, Any]:
    if step["config"]:
        return step["config"]
    return default_embedding_provider_config_v1(provider_id="deterministic_local")


def _default_vector_stager_config(step: PipelineStepConfigV1) -> Mapping[str, Any]:
    if step["config"]:
        return step["config"]
    return default_vector_payload_config_v1()


def _default_local_vector_config(step: PipelineStepConfigV1) -> Mapping[str, Any]:
    if step["config"]:
        return step["config"]
    return default_local_vector_destination_config_v1()


def _default_fake_remote_config(step: PipelineStepConfigV1) -> Mapping[str, Any]:
    if step["config"]:
        return step["config"]
    return default_remote_vector_destination_config_v1(destination_id="fake_remote_vector")


def _validate_step_against_dispatch(spec: PipelineRunSpecV1, step: PipelineStepConfigV1) -> None:
    if step["runtime_id"] in {"weaviate_compatible", "openai_compatible"}:
        raise ValueError(
            f"PIPE1 does not execute live provider/destination runtime '{step['runtime_id']}'"
        )
    dispatch = _DISPATCH_TABLE.get(step["runtime_id"])
    if dispatch is None:
        raise ValueError(f"Unsupported PIPE1 runtime_id: {step['runtime_id']}")
    if step["step_kind"] != dispatch["step_kind"]:
        raise ValueError(
            f"PIPE1 step '{step['step_id']}' step_kind must be {dispatch['step_kind']}"
        )
    if step["input_artifact_kind"] not in dispatch["accepts"]:
        raise ValueError(
            f"PIPE1 step '{step['step_id']}' runtime '{step['runtime_id']}' does not accept "
            f"{step['input_artifact_kind']}"
        )
    if step["output_artifact_kind"] != dispatch["produces"]:
        raise ValueError(
            f"PIPE1 step '{step['step_id']}' runtime '{step['runtime_id']}' must produce "
            f"{dispatch['produces']}"
        )
    if step["runtime_id"] == "embedder":
        config = _default_embedder_config(step)
        provider_id = cast("str", config.get("provider_id", ""))
        live_enabled = bool(config.get("live_enabled", False))
        if provider_id not in {"deterministic_local", "fake_semantic"}:
            raise ValueError("PIPE1 embedder only supports deterministic_local or fake_semantic")
        if live_enabled:
            raise ValueError("PIPE1 embedder does not allow live semantic providers")
        if spec["allow_network"] or spec["allow_credentials"] or spec["allow_live_remote"]:
            pass
    if step["runtime_id"] == "chunker":
        config = _default_chunker_config(step)
        strategy = config.get("strategy")
        if strategy not in {"by_title", "by_character", "by_page"}:
            raise ValueError("PIPE1 chunker only supports by_title, by_character, or by_page")
    if step["runtime_id"] == "fake_remote_vector":
        config = _default_fake_remote_config(step)
        destination_id = cast("str", config.get("destination_id", ""))
        live_enabled = bool(config.get("live_enabled", False))
        if destination_id != "fake_remote_vector":
            raise ValueError(
                "PIPE1 fake_remote_vector runtime requires destination_id=fake_remote_vector"
            )
        if live_enabled:
            raise ValueError("PIPE1 fake_remote_vector must not enable live remote writes")


def _preflight_validate_spec(spec: PipelineRunSpecV1) -> None:
    validated = validate_pipeline_run_spec_v1(spec)
    for step in validated["steps"]:
        _validate_step_against_dispatch(validated, step)


def default_pipeline_run_spec_v1(
    *,
    run_id: str,
    pipeline_id: str,
    input_artifact: PipelineInputArtifactV1,
    steps: list[PipelineStepConfigV1],
    output_dir: str | Path,
    fail_fast: bool = True,
    allow_network: bool = False,
    allow_credentials: bool = False,
    allow_live_remote: bool = False,
) -> PipelineRunSpecV1:
    return validate_pipeline_run_spec_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "run_id": run_id,
            "pipeline_id": pipeline_id,
            "mode": "local_deterministic",
            "input_artifact": input_artifact,
            "steps": steps,
            "output_dir": str(Path(output_dir)),
            "fail_fast": fail_fast,
            "allow_network": allow_network,
            "allow_credentials": allow_credentials,
            "allow_live_remote": allow_live_remote,
        }
    )


def _run_module_step(
    *,
    spec: PipelineRunSpecV1,
    step: PipelineStepConfigV1,
    step_index: int,
    current_payload: object,
    current_artifact_id: str | None,
    step_dir: Path,
) -> _StepExecutionOutcome:
    context = _build_pipeline_context(spec=spec, step=step, step_index=step_index)
    if step["runtime_id"] == "chunker":
        chunk_result: ChunkingResultV1 = run_rule_based_chunker_v1(
            input_payload=cast("Mapping[str, Any] | list[Mapping[str, Any]]", current_payload),
            input_artifact_kind=step["input_artifact_kind"],
            input_artifact_id=current_artifact_id,
            context=context,
            config=cast("Any", _default_chunker_config(step)),
            output_dir=step_dir,
        )
        output_artifact_id = _module_output_artifact_id(chunk_result["receipt"])
        return {
            "output_payload": chunk_result,
            "output_artifact_id": output_artifact_id,
            "artifact_descriptors": chunk_result["receipt"]["artifact_descriptors"],
            "receipt": cast("dict[str, Any]", chunk_result["receipt"]),
        }
    if step["runtime_id"] == "embedder":
        embedder_result = cast(
            "dict[str, Any]",
            run_semantic_embedder_v1(
                input_payload=cast("Mapping[str, Any] | list[Mapping[str, Any]]", current_payload),
                input_artifact_kind=step["input_artifact_kind"],
                input_artifact_id=current_artifact_id,
                context=context,
                config=cast("Any", _default_embedder_config(step)),
                output_dir=step_dir,
            ),
        )
        receipt = cast("ModuleRunReceiptV1", embedder_result["receipt"])
        output_artifact_id = _module_output_artifact_id(receipt)
        return {
            "output_payload": embedder_result,
            "output_artifact_id": output_artifact_id,
            "artifact_descriptors": receipt["artifact_descriptors"],
            "receipt": cast("dict[str, Any]", receipt),
        }
    stager_result = cast(
        "dict[str, Any]",
        run_vector_stager_v1(
            input_payload=cast("Mapping[str, Any] | list[Mapping[str, Any]]", current_payload),
            input_artifact_kind=step["input_artifact_kind"],
            input_artifact_id=current_artifact_id,
            context=context,
            config=cast("Any", _default_vector_stager_config(step)),
            output_dir=step_dir,
        ),
    )
    receipt = cast("ModuleRunReceiptV1", stager_result["receipt"])
    output_artifact_id = _module_output_artifact_id(receipt)
    return {
        "output_payload": stager_result,
        "output_artifact_id": output_artifact_id,
        "artifact_descriptors": receipt["artifact_descriptors"],
        "receipt": cast("dict[str, Any]", receipt),
    }


def _run_destination_step(
    *,
    spec: PipelineRunSpecV1,
    step: PipelineStepConfigV1,
    step_index: int,
    current_payload: object,
    current_artifact_id: str | None,
    step_dir: Path,
) -> _StepExecutionOutcome:
    context = _build_pipeline_context(spec=spec, step=step, step_index=step_index)
    if step["runtime_id"] == "local_vector":
        local_result = validate_local_vector_destination_write_result_v1(
            cast(
                "Any",
                run_local_vector_destination_write_v1(
                    input_payload=cast(
                        "Mapping[str, Any] | list[Mapping[str, Any]]", current_payload
                    ),
                    input_artifact_kind=step["input_artifact_kind"],
                    input_artifact_id=current_artifact_id,
                    context=context,
                    config=cast("Any", _default_local_vector_config(step)),
                    output_dir=step_dir,
                ),
            )
        )
        output_artifact_id = _build_step_output_artifact_id(
            output_artifact_kind=step["output_artifact_kind"],
            output_payload=local_result,
        )
        return {
            "output_payload": local_result,
            "output_artifact_id": output_artifact_id,
            "artifact_descriptors": local_result["artifact_descriptors"],
            "receipt": cast("dict[str, Any]", local_result),
        }
    remote_result = validate_remote_vector_destination_write_result_v1(
        cast(
            "Any",
            run_remote_vector_destination_write_v1(
                input_payload=cast("Mapping[str, Any] | list[Mapping[str, Any]]", current_payload),
                input_artifact_kind=step["input_artifact_kind"],
                input_artifact_id=current_artifact_id,
                context=context,
                config=cast("Any", _default_fake_remote_config(step)),
                output_dir=step_dir,
            ),
        )
    )
    output_artifact_id = _build_step_output_artifact_id(
        output_artifact_kind=step["output_artifact_kind"],
        output_payload=remote_result,
    )
    return {
        "output_payload": remote_result,
        "output_artifact_id": output_artifact_id,
        "artifact_descriptors": remote_result["artifact_descriptors"],
        "receipt": cast("dict[str, Any]", remote_result),
    }


def _step_result_for_skip(
    *,
    step: PipelineStepConfigV1,
    input_artifact_id: str | None,
    error_code: str,
    error_message: str,
) -> PipelineStepResultV1:
    return validate_pipeline_step_result_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "step_id": step["step_id"],
            "step_kind": step["step_kind"],
            "runtime_id": step["runtime_id"],
            "status": "skipped",
            "input_artifact_kind": step["input_artifact_kind"],
            "output_artifact_kind": None,
            "input_artifact_id": input_artifact_id,
            "output_artifact_id": None,
            "output_payload_ref": None,
            "artifact_descriptors": [],
            "receipt": None,
            "error_code": error_code,
            "error_message": error_message,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
        }
    )


def _write_step_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, _canonical_json_text(payload, pretty=True))


def _write_pipeline_files(
    *,
    output_root: Path,
    manifest: PipelineRunManifestV1,
    result: PipelineRunResultV1,
) -> list[ModuleArtifactRefV1]:
    manifest_path = output_root / "pipeline_manifest.json"
    result_path = output_root / "pipeline_result.json"
    _write_step_json(manifest_path, manifest)
    _write_step_json(result_path, result)
    manifest_ref = _artifact_ref_for_path(
        artifact_kind="pipeline_manifest",
        artifact_id=f"pipeline_manifest_v1_{manifest['pipeline_result_sha256'][:24]}",
        path=manifest_path,
        media_type="application/json",
        metadata={"pipeline_id": manifest["pipeline_id"], "status": manifest["status"]},
    )
    result_ref = _artifact_ref_for_path(
        artifact_kind="pipeline_result",
        artifact_id=f"pipeline_result_v1_{manifest['pipeline_result_sha256'][:24]}",
        path=result_path,
        media_type="application/json",
        metadata={"pipeline_id": manifest["pipeline_id"], "status": manifest["status"]},
    )
    final_result = dict(result)
    final_result["artifact_descriptors"] = [manifest_ref, result_ref]
    _write_step_json(result_path, final_result)
    return [manifest_ref, result_ref]


def _module_output_artifact_id(receipt: ModuleRunReceiptV1) -> str | None:
    output = receipt["output"]
    if output is None:
        return None
    return output["output_ref"]["artifact_id"]


def run_local_pipeline_v1(
    *,
    spec: PipelineRunSpecV1,
) -> PipelineRunResultV1:
    validated_spec = validate_pipeline_run_spec_v1(spec)
    output_root = Path(validated_spec["output_dir"]).resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    try:
        _preflight_validate_spec(validated_spec)
    except Exception as exc:
        step_result_sha256 = sha256_pipeline_text_v1(_canonical_json_text([]))
        failure_stub: dict[str, object] = {
            "run_id": validated_spec["run_id"],
            "pipeline_id": validated_spec["pipeline_id"],
            "status": "failed",
            "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
            "final_artifact_kind": None,
            "final_payload_ref": None,
            "step_results": [],
            "error_code": "pipeline_preflight_failed",
            "error_message": str(exc),
            "metadata": None,
        }
        pipeline_result_sha256 = sha256_pipeline_text_v1(
            _canonical_json_text(_normalize_for_identity(failure_stub))
        )
        manifest = validate_pipeline_run_manifest_v1(
            {
                "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
                "run_id": validated_spec["run_id"],
                "pipeline_id": validated_spec["pipeline_id"],
                "mode": validated_spec["mode"],
                "status": "failed",
                "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
                "final_artifact_kind": None,
                "step_count": 0,
                "succeeded_steps": 0,
                "failed_steps": 0,
                "skipped_steps": 0,
                "pipeline_result_sha256": pipeline_result_sha256,
                "step_result_sha256": step_result_sha256,
                "output_dir": str(output_root),
                "metadata": {"preflight_failed": True},
            }
        )
        result = validate_pipeline_run_result_v1(
            {
                "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
                "run_id": validated_spec["run_id"],
                "pipeline_id": validated_spec["pipeline_id"],
                "status": "failed",
                "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
                "final_artifact_kind": None,
                "final_payload_ref": None,
                "step_results": [],
                "manifest": manifest,
                "artifact_descriptors": [],
                "error_code": "pipeline_preflight_failed",
                "error_message": str(exc),
            }
        )
        artifact_descriptors = _write_pipeline_files(
            output_root=output_root, manifest=manifest, result=result
        )
        final_result = dict(result)
        final_result["artifact_descriptors"] = artifact_descriptors
        return validate_pipeline_run_result_v1(cast("Mapping[str, object]", final_result))

    step_results: list[PipelineStepResultV1] = []
    current_payload: object = validated_spec["input_artifact"]["payload"]
    current_artifact_kind = validated_spec["input_artifact"]["artifact_kind"]
    current_artifact_id = validated_spec["input_artifact"]["artifact_id"]
    final_payload_ref: str | None = None
    pipeline_error_code: str | None = None
    pipeline_error_message: str | None = None
    failure_stops_chain = False

    for step_index, step in enumerate(validated_spec["steps"], start=1):
        if failure_stops_chain:
            step_results.append(
                _step_result_for_skip(
                    step=step,
                    input_artifact_id=current_artifact_id,
                    error_code="upstream_step_failed",
                    error_message="Skipped because an earlier required step failed",
                )
            )
            continue
        if step["input_artifact_kind"] != current_artifact_kind:
            raise ValueError(
                "PIPE1 step chain drifted before execution: expected "
                f"{step['input_artifact_kind']} but current artifact is "
                f"{current_artifact_kind}"
            )

        step_dir = (
            output_root
            / "steps"
            / (
                f"{step_index:03d}_{_sanitize_segment(step['step_id'])}_"
                f"{_sanitize_segment(step['runtime_id'])}"
            )
        )
        started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        started_ns = time.perf_counter_ns()
        try:
            if step["step_kind"] == "module":
                outcome = _run_module_step(
                    spec=validated_spec,
                    step=step,
                    step_index=step_index - 1,
                    current_payload=current_payload,
                    current_artifact_id=current_artifact_id,
                    step_dir=step_dir,
                )
            else:
                outcome = _run_destination_step(
                    spec=validated_spec,
                    step=step,
                    step_index=step_index - 1,
                    current_payload=current_payload,
                    current_artifact_id=current_artifact_id,
                    step_dir=step_dir,
                )
            output_payload_path = step_dir / "step_output.json"
            step_result_path = step_dir / "step_result.json"
            _write_step_json(output_payload_path, outcome["output_payload"])
            finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            duration_ms = (time.perf_counter_ns() - started_ns) // 1_000_000
            step_result = validate_pipeline_step_result_v1(
                {
                    "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
                    "step_id": step["step_id"],
                    "step_kind": step["step_kind"],
                    "runtime_id": step["runtime_id"],
                    "status": "success",
                    "input_artifact_kind": step["input_artifact_kind"],
                    "output_artifact_kind": step["output_artifact_kind"],
                    "input_artifact_id": current_artifact_id,
                    "output_artifact_id": outcome["output_artifact_id"],
                    "output_payload_ref": str(output_payload_path.resolve()),
                    "artifact_descriptors": outcome["artifact_descriptors"],
                    "receipt": outcome["receipt"],
                    "error_code": None,
                    "error_message": None,
                    "started_at_utc": started_at,
                    "finished_at_utc": finished_at,
                    "duration_ms": duration_ms,
                }
            )
            _write_step_json(step_result_path, step_result)
            step_results.append(step_result)
            current_payload = outcome["output_payload"]
            current_artifact_kind = step["output_artifact_kind"]
            current_artifact_id = outcome["output_artifact_id"]
            final_payload_ref = str(output_payload_path.resolve())
        except Exception as exc:
            finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            duration_ms = (time.perf_counter_ns() - started_ns) // 1_000_000
            step_result = validate_pipeline_step_result_v1(
                {
                    "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
                    "step_id": step["step_id"],
                    "step_kind": step["step_kind"],
                    "runtime_id": step["runtime_id"],
                    "status": "failed",
                    "input_artifact_kind": step["input_artifact_kind"],
                    "output_artifact_kind": None,
                    "input_artifact_id": current_artifact_id,
                    "output_artifact_id": None,
                    "output_payload_ref": None,
                    "artifact_descriptors": [],
                    "receipt": None,
                    "error_code": "step_failed",
                    "error_message": f"PIPE1 step '{step['step_id']}' failed: {exc}",
                    "started_at_utc": started_at,
                    "finished_at_utc": finished_at,
                    "duration_ms": duration_ms,
                }
            )
            _write_step_json(step_dir / "step_result.json", step_result)
            step_results.append(step_result)
            pipeline_error_code = "pipeline_step_failed"
            pipeline_error_message = f"PIPE1 step '{step['step_id']}' failed"
            failure_stops_chain = True
            if validated_spec["fail_fast"]:
                continue

    succeeded_steps = sum(1 for step in step_results if step["status"] == "success")
    failed_steps = sum(1 for step in step_results if step["status"] == "failed")
    skipped_steps = sum(1 for step in step_results if step["status"] == "skipped")
    if failed_steps > 0:
        status: Literal["success", "failed", "partial"] = "failed"
    elif skipped_steps > 0:
        status = "partial"
    else:
        status = "success"

    step_result_sha256 = sha256_pipeline_text_v1(
        _canonical_json_text(_normalize_for_identity(step_results))
    )
    result_material = {
        "run_id": validated_spec["run_id"],
        "pipeline_id": validated_spec["pipeline_id"],
        "status": status,
        "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
        "final_artifact_kind": current_artifact_kind if succeeded_steps > 0 else None,
        "final_payload_ref": final_payload_ref,
        "step_results": _normalize_for_identity(step_results),
        "error_code": pipeline_error_code,
        "error_message": pipeline_error_message,
    }
    pipeline_result_sha256 = sha256_pipeline_text_v1(
        _canonical_json_text(_normalize_for_identity(result_material))
    )
    manifest = validate_pipeline_run_manifest_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "run_id": validated_spec["run_id"],
            "pipeline_id": validated_spec["pipeline_id"],
            "mode": validated_spec["mode"],
            "status": status,
            "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
            "final_artifact_kind": current_artifact_kind if succeeded_steps > 0 else None,
            "step_count": len(step_results),
            "succeeded_steps": succeeded_steps,
            "failed_steps": failed_steps,
            "skipped_steps": skipped_steps,
            "pipeline_result_sha256": pipeline_result_sha256,
            "step_result_sha256": step_result_sha256,
            "output_dir": str(output_root),
            "metadata": {
                "fail_fast": validated_spec["fail_fast"],
                "allow_network": validated_spec["allow_network"],
                "allow_credentials": validated_spec["allow_credentials"],
                "allow_live_remote": validated_spec["allow_live_remote"],
                "input_payload_sha256": _input_artifact_sha256(validated_spec["input_artifact"]),
            },
        }
    )
    result = validate_pipeline_run_result_v1(
        {
            "schema_version": PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,
            "run_id": validated_spec["run_id"],
            "pipeline_id": validated_spec["pipeline_id"],
            "status": status,
            "input_artifact_kind": validated_spec["input_artifact"]["artifact_kind"],
            "final_artifact_kind": current_artifact_kind if succeeded_steps > 0 else None,
            "final_payload_ref": final_payload_ref,
            "step_results": step_results,
            "manifest": manifest,
            "artifact_descriptors": [],
            "error_code": pipeline_error_code,
            "error_message": pipeline_error_message,
        }
    )
    artifact_descriptors = _write_pipeline_files(
        output_root=output_root, manifest=manifest, result=result
    )
    final_result = dict(result)
    final_result["artifact_descriptors"] = artifact_descriptors
    return validate_pipeline_run_result_v1(cast("Mapping[str, object]", final_result))


__all__ = [
    "default_pipeline_run_spec_v1",
    "run_local_pipeline_v1",
]

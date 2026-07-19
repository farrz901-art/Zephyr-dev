"""P5-G08 evidence closure for deterministic layout-aware chunking."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, cast

from uns_stream.chunking.layout_aware import (
    LayoutAwareChunkerLimits,
    default_layout_aware_chunker_limits_v1,
    default_layout_aware_chunking_config_v1,
    run_layout_aware_chunker_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import (
    ChunkingConfigV1,
    ChunkingResultV1,
    ChunkManifestV1,
    validate_chunk_manifest_v1,
    validate_chunking_config_v1,
    validate_chunking_result_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1
from zephyr_core.contracts.v2.rule_based_chunker import read_chunks_jsonl_v1
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.p5_provider_gate import P5ProviderGateResult
from zephyr_ingest._internal.p5_table_layout_candidate import (
    P5TableLayoutRequest,
    validate_p5_table_layout_result_binding_v1,
)

P5_LAYOUT_AWARE_CHUNKER_PHASE: Final[str] = "Kernel-P-Phase5-P5-G08"
P5_LAYOUT_CHUNK_EVIDENCE_FILENAME: Final[str] = "p5_layout_chunk_evidence.json"
P5_LAYOUT_CHUNK_RECEIPT_FILENAME: Final[str] = "p5_layout_chunk_receipt.json"
_IDENTITY_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_OUTPUT_FILENAMES: Final[tuple[str, ...]] = (
    "chunks.jsonl",
    "chunk_manifest.json",
    P5_LAYOUT_CHUNK_EVIDENCE_FILENAME,
    P5_LAYOUT_CHUNK_RECEIPT_FILENAME,
    "artifact_manifest.json",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "layout_candidate_truth_not_claimed",
    "reading_order_truth_not_claimed",
    "table_semantics_truth_not_claimed",
    "DocTree_truth_not_claimed",
    "embedding_provider_runtime_not_claimed",
    "vector_DB_runtime_not_claimed",
    "direct_public_output_not_claimed",
    "production_readiness_not_claimed",
)


class P5LayoutAwareChunkerError(ValueError):
    """Base failure for the G08 runtime evidence boundary."""


class P5LayoutAwareChunkerBlockedError(P5LayoutAwareChunkerError):
    """Raised when the explicit G08 gate is disabled."""


class P5LayoutAwareChunkerExecutionError(P5LayoutAwareChunkerError):
    """Raised when G08 persistence or accounting fails."""


@dataclass(frozen=True, slots=True)
class P5LayoutAwareChunkerGateConfig:
    enabled: bool = False
    chunking_config: ChunkingConfigV1 = field(
        default_factory=default_layout_aware_chunking_config_v1
    )
    limits: LayoutAwareChunkerLimits = field(default_factory=default_layout_aware_chunker_limits_v1)


@dataclass(frozen=True, slots=True)
class P5LayoutAwareChunkArtifactWriteResult:
    out_dir: Path
    chunks_path: Path
    chunk_manifest_path: Path
    evidence_path: Path
    receipt_path: Path
    manifest_path: Path
    chunking_result: ChunkingResultV1
    manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def default_p5_layout_aware_chunker_gate_config_v1() -> P5LayoutAwareChunkerGateConfig:
    return P5LayoutAwareChunkerGateConfig()


def enabled_p5_layout_aware_chunker_gate_config_v1(
    *,
    chunking_config: ChunkingConfigV1 | None = None,
    limits: LayoutAwareChunkerLimits | None = None,
) -> P5LayoutAwareChunkerGateConfig:
    return P5LayoutAwareChunkerGateConfig(
        enabled=True,
        chunking_config=chunking_config or default_layout_aware_chunking_config_v1(),
        limits=limits or default_layout_aware_chunker_limits_v1(),
    )


def _canonical_json(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_json(payload: object) -> str:
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _snapshot_json_object(payload: Mapping[str, object], *, plane_name: str) -> dict[str, object]:
    try:
        decoded: object = json.loads(_canonical_json(payload))
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise P5LayoutAwareChunkerError(f"G08 {plane_name} snapshot is invalid") from exc
    if not isinstance(decoded, dict):
        raise P5LayoutAwareChunkerError(f"G08 {plane_name} snapshot must be an object")
    return cast("dict[str, object]", decoded)


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    encoded = _canonical_json(payload, pretty=True)
    decoded: object = json.loads(encoded)
    if not isinstance(decoded, dict):
        raise P5LayoutAwareChunkerExecutionError("G08 payload is not a JSON object")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    temporary.replace(path)
    return path


def _validate_identity(field_name: str, value: str) -> None:
    if not _IDENTITY_RE.fullmatch(value):
        raise P5LayoutAwareChunkerError(f"G08 {field_name} is invalid")


def _validate_config(
    config: P5LayoutAwareChunkerGateConfig,
) -> P5LayoutAwareChunkerGateConfig:
    if type(config.enabled) is not bool:
        raise P5LayoutAwareChunkerError("G08 enabled flag is invalid")
    validated = validate_chunking_config_v1(config.chunking_config)
    if validated["strategy"] != "layout_aware":
        raise P5LayoutAwareChunkerError("G08 requires layout_aware chunking config")
    return P5LayoutAwareChunkerGateConfig(
        enabled=config.enabled,
        chunking_config=validated,
        limits=config.limits,
    )


def _ordered_unique(values: list[str]) -> list[str]:
    return list(dict.fromkeys(values))


def _cleanup_partial_output(*, out_dir: Path, remove_directory: bool) -> tuple[Path, ...]:
    for filename in _OUTPUT_FILENAMES:
        path = out_dir / filename
        temporary = path.with_suffix(path.suffix + ".tmp")
        for candidate in (path, temporary):
            if candidate.is_file() or candidate.is_symlink():
                with suppress(OSError):
                    candidate.unlink(missing_ok=True)
    if remove_directory and out_dir.exists():
        with suppress(OSError):
            out_dir.rmdir()
    return tuple(
        candidate
        for filename in _OUTPUT_FILENAMES
        for candidate in (
            out_dir / filename,
            (out_dir / filename).with_suffix((out_dir / filename).suffix + ".tmp"),
        )
        if candidate.exists() or candidate.is_symlink()
    )


def _validate_chunking_candidate_binding(
    *,
    candidate_payload: Mapping[str, object],
    chunking_result: ChunkingResultV1,
) -> None:
    candidate_id = candidate_payload.get("candidate_id")
    candidate_sha256 = _sha256_json(candidate_payload)
    source_ref = candidate_payload.get("source_ref")
    artifact_ref = candidate_payload.get("artifact_ref")
    manifest = chunking_result["manifest"]
    manifest_metadata = manifest.get("metadata", {})
    if (
        manifest["source_artifact_kind"] != "table_layout_candidate"
        or manifest["source_artifact_id"] != candidate_id
        or manifest_metadata.get("candidate_sha256") != candidate_sha256
        or manifest_metadata.get("source_ref") != source_ref
    ):
        raise P5LayoutAwareChunkerExecutionError(
            "G08 chunk manifest does not match the validated G04 snapshot"
        )
    for chunk in chunking_result["chunks"]:
        source = chunk["source"]
        source_metadata = source.get("metadata", {})
        if (
            source["source_artifact_kind"] != "table_layout_candidate"
            or source["source_artifact_id"] != candidate_id
            or source["source_sha256"] != candidate_sha256
            or source_metadata.get("source_ref") != source_ref
            or source_metadata.get("artifact_ref") != artifact_ref
        ):
            raise P5LayoutAwareChunkerExecutionError(
                "G08 chunk source does not match the validated G04 snapshot"
            )
    receipt_input_ref = chunking_result["receipt"]["input"]["input_ref"]
    if (
        receipt_input_ref["artifact_kind"] != "table_layout_candidate"
        or receipt_input_ref["artifact_id"] != candidate_id
        or receipt_input_ref["sha256"] != candidate_sha256
    ):
        raise P5LayoutAwareChunkerExecutionError(
            "G08 module receipt does not match the validated G04 snapshot"
        )


def _read_persisted_chunking_result(
    *,
    chunks_path: Path,
    chunk_manifest_path: Path,
    expected_result: ChunkingResultV1,
) -> ChunkingResultV1:
    try:
        persisted_manifest_payload = _read_json_object(
            chunk_manifest_path,
            plane_name="persisted chunk manifest",
        )
        persisted_manifest: ChunkManifestV1 = validate_chunk_manifest_v1(persisted_manifest_payload)
        if Path(persisted_manifest["chunks_path"]).resolve() != chunks_path.resolve():
            raise P5LayoutAwareChunkerExecutionError(
                "G08 persisted chunk manifest references an unexpected chunks path"
            )
        persisted_chunks = read_chunks_jsonl_v1(chunks_path, manifest=persisted_manifest)
        persisted_result = validate_chunking_result_v1(
            {
                "schema_version": expected_result["schema_version"],
                "chunks": persisted_chunks,
                "manifest": persisted_manifest,
                "receipt": expected_result["receipt"],
            }
        )
        if _canonical_json(persisted_result["chunks"]) != _canonical_json(
            expected_result["chunks"]
        ) or _canonical_json(persisted_result["manifest"]) != _canonical_json(
            expected_result["manifest"]
        ):
            raise P5LayoutAwareChunkerExecutionError(
                "G08 persisted chunk artifacts do not match the validated runtime result"
            )
        return persisted_result
    except P5LayoutAwareChunkerExecutionError:
        raise
    except (OSError, TypeError, ValueError) as exc:
        raise P5LayoutAwareChunkerExecutionError(
            "G08 persisted chunk artifacts are invalid"
        ) from exc


def _read_json_object(path: Path, *, plane_name: str) -> dict[str, object]:
    try:
        decoded: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise P5LayoutAwareChunkerExecutionError(f"G08 {plane_name} is invalid") from exc
    if type(decoded) is not dict:
        raise P5LayoutAwareChunkerExecutionError(f"G08 {plane_name} must be a JSON object")
    return cast("dict[str, object]", decoded)


def _validate_persisted_payload(
    *,
    path: Path,
    expected: Mapping[str, object],
    plane_name: str,
) -> None:
    persisted = _read_json_object(path, plane_name=plane_name)
    if _canonical_json(persisted) != _canonical_json(expected):
        raise P5LayoutAwareChunkerExecutionError(
            f"G08 persisted {plane_name} does not match the validated payload"
        )


def _validate_manifest_artifacts_against_disk(
    *,
    manifest: MinimalArtifactManifestV1,
    expected_paths: Mapping[str, Path],
) -> None:
    descriptors = {descriptor["artifact_kind"]: descriptor for descriptor in manifest["artifacts"]}
    if len(descriptors) != len(manifest["artifacts"]) or frozenset(descriptors) != frozenset(
        expected_paths
    ):
        raise P5LayoutAwareChunkerExecutionError(
            "G08 artifact manifest does not contain the expected artifact inventory"
        )
    for artifact_kind, expected_path in expected_paths.items():
        descriptor = descriptors[artifact_kind]
        resolved_path = expected_path.resolve()
        if (
            descriptor["hash_status"] != "hashed"
            or descriptor["created"] is not True
            or descriptor["sha256"] != _sha256_path(resolved_path)
            or descriptor["size_bytes"] != resolved_path.stat().st_size
            or descriptor["relative_path"] != resolved_path.name
            or Path(descriptor["path"]).resolve() != resolved_path
        ):
            raise P5LayoutAwareChunkerExecutionError(
                f"G08 artifact manifest descriptor is stale for {artifact_kind}"
            )


def _build_evidence(
    *,
    request: P5TableLayoutRequest,
    candidate_payload: Mapping[str, object],
    chunking_result: ChunkingResultV1,
) -> dict[str, object]:
    candidate = candidate_payload
    chunks = chunking_result["chunks"]
    source_node_ids = _ordered_unique(
        [node_id for chunk in chunks for node_id in chunk["source"].get("source_node_ids", [])]
    )
    source_page_refs = _ordered_unique(
        [page_ref for chunk in chunks for page_ref in chunk["source"].get("source_page_refs", [])]
    )
    return {
        "schema_version": 1,
        "phase": P5_LAYOUT_AWARE_CHUNKER_PHASE,
        "evidence_kind": "layout_aware_chunking_evidence",
        "visibility": "internal",
        "candidate_id": candidate["candidate_id"],
        "candidate_sha256": _sha256_json(candidate),
        "candidate_truth_status": "candidate_not_truth",
        "source_ref": request.source_ref,
        "artifact_ref": request.artifact_ref,
        "task_ref": request.task_ref,
        "input_sha256": request.input_sha256,
        "strategy": "layout_aware",
        "config_sha256": chunking_result["manifest"]["config_sha256"],
        "chunks_sha256": chunking_result["manifest"]["chunks_sha256"],
        "chunk_count": len(chunks),
        "source_node_ids": source_node_ids,
        "source_page_refs": source_page_refs,
        "source_element_ref_status": candidate["element_ref_status"],
        "provider_execution_performed": False,
        "model_execution_performed": False,
        "embedding_execution_performed": False,
        "network_authority_granted": False,
        "public_output_written": False,
        "nonclaims": list(_NONCLAIMS),
    }


def _build_receipt(
    *,
    candidate_id: object,
    chunking_result: ChunkingResultV1,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_LAYOUT_AWARE_CHUNKER_PHASE,
        "receipt_kind": "layout_aware_chunking_receipt",
        "visibility": "evidence",
        "candidate_id": candidate_id,
        "ok": True,
        "strategy": "layout_aware",
        "chunk_count": len(chunking_result["chunks"]),
        "module_receipt": chunking_result["receipt"],
        "candidate_only_layout_consumed": True,
        "provider_execution_performed": False,
        "model_execution_performed": False,
        "embedding_execution_performed": False,
        "vector_runtime_performed": False,
        "DocTree_reconciliation_performed": False,
        "public_output_written": False,
    }


def write_p5_layout_aware_chunk_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    context: ModuleRunContextV1,
    table_layout_request: P5TableLayoutRequest,
    table_layout_result: P5ProviderGateResult,
    config: P5LayoutAwareChunkerGateConfig,
) -> P5LayoutAwareChunkArtifactWriteResult:
    """Run G08 and persist a fully manifest-accounted operator/evidence closure."""

    validated_config = _validate_config(config)
    if not validated_config.enabled:
        raise P5LayoutAwareChunkerBlockedError("layout-aware chunker gate is disabled by default")
    _validate_identity("run_id", run_id)
    _validate_identity("task_id", task_id)
    if context.get("run_id") != run_id:
        raise P5LayoutAwareChunkerError("G08 context run_id does not match manifest run_id")
    table_layout_snapshot = validate_p5_table_layout_result_binding_v1(
        request=table_layout_request,
        result=table_layout_result,
    )
    execution_candidate = _snapshot_json_object(
        table_layout_snapshot.candidate_payload,
        plane_name="candidate execution copy",
    )
    output_root = out_dir.resolve()
    output_directory_existed = output_root.exists()
    if output_directory_existed and any(output_root.iterdir()):
        raise P5LayoutAwareChunkerExecutionError("G08 output directory is not empty")
    try:
        chunking_result = run_layout_aware_chunker_v1(
            candidate_payload=execution_candidate,
            context=context,
            config=validated_config.chunking_config,
            limits=validated_config.limits,
            output_dir=output_root,
        )
        validated_result = validate_chunking_result_v1(chunking_result)
        _validate_chunking_candidate_binding(
            candidate_payload=table_layout_snapshot.candidate_payload,
            chunking_result=validated_result,
        )
        chunks_path = output_root / "chunks.jsonl"
        chunk_manifest_path = output_root / "chunk_manifest.json"
        persisted_result = _read_persisted_chunking_result(
            chunks_path=chunks_path,
            chunk_manifest_path=chunk_manifest_path,
            expected_result=validated_result,
        )
        evidence = _build_evidence(
            request=table_layout_request,
            candidate_payload=table_layout_snapshot.candidate_payload,
            chunking_result=persisted_result,
        )
        receipt = _build_receipt(
            candidate_id=table_layout_snapshot.candidate_payload["candidate_id"],
            chunking_result=persisted_result,
        )
        evidence_path = _write_json(output_root / P5_LAYOUT_CHUNK_EVIDENCE_FILENAME, evidence)
        receipt_path = _write_json(output_root / P5_LAYOUT_CHUNK_RECEIPT_FILENAME, receipt)
        manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
            out_dir=output_root,
            run_id=run_id,
            task_id=task_id,
            profile="operator",
            flow_kind="uns",
            source_ref={
                "schema_version": 1,
                "source_uri": None,
                "source_sha256": table_layout_request.input_sha256,
                "source_id": table_layout_request.source_ref,
                "source_kind": "local_document_candidate",
                "metadata": {"path_material_included": False},
            },
            artifacts=(
                MinimalArtifactManifestBuildSpecV1(
                    path=chunks_path,
                    artifact_kind="p5_layout_aware_chunks",
                    visibility="operator",
                    producer="uns-stream",
                    media_type="application/jsonl",
                ),
                MinimalArtifactManifestBuildSpecV1(
                    path=chunk_manifest_path,
                    artifact_kind="p5_layout_aware_chunk_manifest",
                    visibility="operator",
                    producer="uns-stream",
                    media_type="application/json",
                ),
                MinimalArtifactManifestBuildSpecV1(
                    path=evidence_path,
                    artifact_kind="p5_layout_aware_chunk_evidence",
                    visibility="internal",
                    producer="zephyr-ingest",
                    media_type="application/json",
                ),
                MinimalArtifactManifestBuildSpecV1(
                    path=receipt_path,
                    artifact_kind="p5_layout_aware_chunk_receipt",
                    visibility="evidence",
                    producer="zephyr-ingest",
                    media_type="application/json",
                ),
            ),
            metadata={
                "phase": P5_LAYOUT_AWARE_CHUNKER_PHASE,
                "strategy": "layout_aware",
                "candidate_truth_status": "candidate_not_truth",
                "provider_execution_in_this_gate": False,
                "embedding_execution": False,
                "vector_runtime": False,
                "DocTree_reconciliation": False,
                "direct_public_output": False,
            },
        )
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(decoded, dict):
            raise P5LayoutAwareChunkerExecutionError("G08 artifact manifest is invalid")
        manifest = validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))
        persisted_result = _read_persisted_chunking_result(
            chunks_path=chunks_path,
            chunk_manifest_path=chunk_manifest_path,
            expected_result=persisted_result,
        )
        _validate_persisted_payload(
            path=evidence_path,
            expected=evidence,
            plane_name="chunk evidence",
        )
        _validate_persisted_payload(
            path=receipt_path,
            expected=receipt,
            plane_name="chunk receipt",
        )
        _validate_manifest_artifacts_against_disk(
            manifest=manifest,
            expected_paths={
                "p5_layout_aware_chunks": chunks_path,
                "p5_layout_aware_chunk_manifest": chunk_manifest_path,
                "p5_layout_aware_chunk_evidence": evidence_path,
                "p5_layout_aware_chunk_receipt": receipt_path,
            },
        )
        unregistered = find_unregistered_output_paths_v1(out_dir=output_root, manifest=manifest)
        if unregistered:
            raise P5LayoutAwareChunkerExecutionError("G08 output contains unregistered artifacts")
        return P5LayoutAwareChunkArtifactWriteResult(
            out_dir=out_dir,
            chunks_path=chunks_path,
            chunk_manifest_path=chunk_manifest_path,
            evidence_path=evidence_path,
            receipt_path=receipt_path,
            manifest_path=manifest_path,
            chunking_result=persisted_result,
            manifest=manifest,
            unregistered_output_paths=unregistered,
        )
    except Exception as exc:
        leftovers = _cleanup_partial_output(
            out_dir=output_root,
            remove_directory=not output_directory_existed,
        )
        if isinstance(exc, P5LayoutAwareChunkerExecutionError) and not leftovers:
            raise
        message = "G08 artifact closure failed"
        if leftovers:
            message += " and partial output cleanup was incomplete"
        raise P5LayoutAwareChunkerExecutionError(message) from exc


__all__ = [
    "P5LayoutAwareChunkArtifactWriteResult",
    "P5LayoutAwareChunkerBlockedError",
    "P5LayoutAwareChunkerError",
    "P5LayoutAwareChunkerExecutionError",
    "P5LayoutAwareChunkerGateConfig",
    "P5_LAYOUT_AWARE_CHUNKER_PHASE",
    "P5_LAYOUT_CHUNK_EVIDENCE_FILENAME",
    "P5_LAYOUT_CHUNK_RECEIPT_FILENAME",
    "default_p5_layout_aware_chunker_gate_config_v1",
    "enabled_p5_layout_aware_chunker_gate_config_v1",
    "write_p5_layout_aware_chunk_artifacts_v1",
]

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, cast

from zephyr_core.contracts.v2 import (
    ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
    ArtifactLineageEdgeV1,
    ArtifactRegistryBuildRequestV1,
    ArtifactRegistryBuildResultV1,
    ArtifactRegistryEntryV1,
    ArtifactRegistryIndexV1,
    WorkflowRunEvidenceBundleV1,
    WorkflowRunLineageV1,
    WorkflowRunReplayRequestV1,
    build_artifact_lineage_edge_id_v1,
    build_artifact_registry_sha256_v1,
    build_workflow_run_lineage_sha256_v1,
    validate_artifact_lineage_edge_v1,
    validate_artifact_registry_build_request_v1,
    validate_artifact_registry_build_result_v1,
    validate_artifact_registry_entry_v1,
    validate_artifact_registry_index_v1,
    validate_controlled_workflow_run_spec_v1,
    validate_workflow_run_evidence_bundle_v1,
    validate_workflow_run_lineage_v1,
    validate_workflow_run_replay_request_v1,
    validate_workflow_run_replay_result_v1,
)
from zephyr_core.contracts.v2.artifact_registry_contracts import (
    ArtifactLineageVerificationV1,
)
from zephyr_ingest.workflow.artifact_registry_store import (
    verify_artifact_registry_files_v1,
    write_artifact_registry_index_v1,
    write_run_lineage_index_v1,
)
from zephyr_ingest.workflow.run_manifest_store import (
    build_workflow_run_evidence_bundle_v1,
    read_controlled_workflow_manifest_v1,
    read_controlled_workflow_result_v1,
)


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact_id(
    *,
    workflow_run_id: str,
    artifact_kind: str,
    artifact_path: str,
    artifact_id_hint: str | None = None,
) -> str:
    material = {
        "workflow_run_id": workflow_run_id,
        "artifact_kind": artifact_kind,
        "artifact_path": artifact_path,
        "artifact_id_hint": artifact_id_hint,
    }
    digest = hashlib.sha256(
        json.dumps(material, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()
    return f"artifact_{digest[:24]}"


def _relative_path(run_dir: Path, target_path: str | Path) -> str:
    path = Path(target_path)
    if not path.is_absolute():
        return path.as_posix()
    try:
        return path.resolve().relative_to(run_dir.resolve()).as_posix()
    except ValueError:
        return path.name


def _build_entry(
    *,
    workflow_run_id: str,
    workflow_id: str,
    artifact_kind: str,
    artifact_role: str,
    artifact_path: str,
    content_sha256: str,
    logical_sha256: str | None = None,
    media_type: str | None = "application/json",
    size_bytes: int | None = None,
    producer_stage_id: str | None = None,
    producer_stage_kind: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    artifact_id_hint: str | None = None,
) -> ArtifactRegistryEntryV1:
    payload: dict[str, object] = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "artifact_id": _artifact_id(
            workflow_run_id=workflow_run_id,
            artifact_kind=artifact_kind,
            artifact_path=artifact_path,
            artifact_id_hint=artifact_id_hint,
        ),
        "artifact_kind": artifact_kind,
        "artifact_role": artifact_role,
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "producer_stage_id": producer_stage_id,
        "producer_stage_kind": producer_stage_kind,
        "artifact_path": artifact_path,
        "content_sha256": content_sha256,
        "logical_sha256": logical_sha256,
        "media_type": media_type,
        "size_bytes": size_bytes,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_artifact_registry_entry_v1(payload)


def _edge(
    *,
    source_artifact_id: str,
    target_artifact_id: str,
    relation_type: str,
    workflow_run_id: str,
    workflow_id: str,
    stage_id: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> ArtifactLineageEdgeV1:
    payload: dict[str, object] = {
        "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "edge_id": build_artifact_lineage_edge_id_v1(
            source_artifact_id=source_artifact_id,
            target_artifact_id=target_artifact_id,
            relation_type=relation_type,
            workflow_run_id=workflow_run_id,
            stage_id=stage_id,
        ),
        "source_artifact_id": source_artifact_id,
        "target_artifact_id": target_artifact_id,
        "relation_type": relation_type,
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "stage_id": stage_id,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_artifact_lineage_edge_v1(payload)


def _existing_optional_path(run_dir: Path, relative_path: str) -> Path | None:
    path = run_dir / relative_path
    return path if path.exists() else None


def _logical_sha_for_known_file(
    *,
    artifact_kind: str,
    payload: Mapping[str, object] | None,
    controlled_manifest_result_sha256: str | None = None,
) -> str | None:
    if artifact_kind == "controlled_workflow_manifest" and payload is not None:
        return cast("str", payload.get("result_sha256"))
    if artifact_kind == "controlled_workflow_result":
        return controlled_manifest_result_sha256
    if artifact_kind == "pipeline_manifest" and payload is not None:
        return cast("str", payload.get("pipeline_result_sha256"))
    if artifact_kind == "pipeline_result" and payload is not None:
        manifest = cast("Mapping[str, object]", payload.get("manifest", {}))
        if "pipeline_result_sha256" in manifest:
            return cast("str", manifest["pipeline_result_sha256"])
    if artifact_kind == "workflow_run_evidence_bundle" and payload is not None:
        return cast("str", payload.get("bundle_sha256"))
    if artifact_kind == "workflow_run_replay_result" and payload is not None:
        return cast("str | None", payload.get("replay_result_sha256"))
    return None


def _role_for_artifact(
    *,
    artifact_kind: str,
    artifact_path: str,
    final_artifact_kind: str | None,
) -> str:
    if artifact_kind == "controlled_workflow_run_spec":
        return "input"
    if artifact_kind.endswith("_manifest"):
        return "manifest"
    if artifact_kind == "workflow_run_evidence_bundle":
        return "evidence"
    if artifact_kind == "workflow_run_replay_request":
        return "evidence"
    if artifact_kind == "workflow_run_replay_result":
        return "result"
    if artifact_kind == "pipeline_run_spec":
        return "intermediate"
    if artifact_kind == final_artifact_kind:
        return "output"
    if artifact_kind.endswith("_result"):
        return "result"
    if artifact_path.startswith("source/") or artifact_path.startswith("partition/"):
        return "evidence"
    return "intermediate"


def _load_optional_replay_metadata(
    run_dir: Path,
) -> tuple[WorkflowRunReplayRequestV1 | None, dict[str, object] | None]:
    request_path = run_dir / "workflow_run_replay_request.json"
    result_path = run_dir / "workflow_run_replay_result.json"
    replay_request = None
    replay_result = None
    if request_path.exists():
        replay_request = validate_workflow_run_replay_request_v1(_read_json(request_path))
    if result_path.exists():
        replay_result = cast(
            "dict[str, object]",
            validate_workflow_run_replay_result_v1(_read_json(result_path)),
        )
    return replay_request, replay_result


def _load_optional_bundle(run_dir: Path) -> WorkflowRunEvidenceBundleV1 | None:
    path = run_dir / "workflow_run_evidence_bundle.json"
    if not path.exists():
        return None
    return validate_workflow_run_evidence_bundle_v1(_read_json(path))


def default_artifact_registry_build_request_v1(
    *,
    registry_id: str,
    workflow_id: str,
    run_dirs: list[str | Path],
    output_dir: str | Path,
    include_replay_links: bool = True,
    allow_missing_optional_evidence: bool = True,
) -> ArtifactRegistryBuildRequestV1:
    return validate_artifact_registry_build_request_v1(
        {
            "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "registry_id": registry_id,
            "workflow_id": workflow_id,
            "run_dirs": [str(Path(run_dir)) for run_dir in run_dirs],
            "output_dir": str(Path(output_dir)),
            "include_replay_links": include_replay_links,
            "allow_missing_optional_evidence": allow_missing_optional_evidence,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )


def build_artifact_registry_from_run_dirs_v1(
    *,
    request: ArtifactRegistryBuildRequestV1,
) -> ArtifactRegistryBuildResultV1:
    try:
        validated_request = validate_artifact_registry_build_request_v1(request)
    except Exception as exc:
        return validate_artifact_registry_build_result_v1(
            {
                "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "registry_id": str(request.get("registry_id", "invalid_registry")),
                "workflow_id": str(request.get("workflow_id", "invalid_workflow")),
                "status": "failed",
                "artifact_registry_path": None,
                "run_lineage_path": None,
                "registry_index": None,
                "artifact_count": 0,
                "edge_count": 0,
                "run_lineage_count": 0,
                "error_code": "invalid_build_request",
                "error_message": str(exc),
            }
        )

    artifacts: list[ArtifactRegistryEntryV1] = []
    edges: list[ArtifactLineageEdgeV1] = []
    run_lineages: list[WorkflowRunLineageV1] = []
    warnings: list[str] = []
    run_manifest_entry_ids: dict[str, str] = {}
    replay_sources: dict[str, str] = {}

    try:
        for run_dir_text in validated_request["run_dirs"]:
            run_dir = Path(run_dir_text)
            spec_path = run_dir / "controlled_workflow_run_spec.json"
            if not spec_path.exists():
                raise FileNotFoundError(
                    f"Missing required controlled_workflow_run_spec.json in {run_dir}"
                )
            source_spec = validate_controlled_workflow_run_spec_v1(_read_json(spec_path))
            controlled_manifest = read_controlled_workflow_manifest_v1(run_dir=run_dir)
            controlled_result = read_controlled_workflow_result_v1(run_dir=run_dir)
            pipeline_manifest = _read_json(run_dir / "pipeline" / "pipeline_manifest.json")
            pipeline_result = _read_json(run_dir / "pipeline" / "pipeline_result.json")
            evidence_bundle = build_workflow_run_evidence_bundle_v1(run_dir=run_dir)
            persisted_bundle = _load_optional_bundle(run_dir)
            replay_request, replay_result = _load_optional_replay_metadata(run_dir)
            workflow_run_id = controlled_manifest["workflow_run_id"]
            workflow_id = controlled_manifest["workflow_id"]
            run_artifact_ids: list[str] = []
            run_edge_ids: list[str] = []
            path_to_artifact_id: dict[str, str] = {}
            descriptor_identity_to_artifact_id: dict[tuple[str | None, str], str] = {}

            def register_entry(
                entry: ArtifactRegistryEntryV1,
                descriptor_id: str | None = None,
            ) -> None:
                artifacts.append(entry)
                run_artifact_ids.append(entry["artifact_id"])
                path_to_artifact_id[entry["artifact_path"]] = entry["artifact_id"]
                descriptor_identity_to_artifact_id[(descriptor_id, entry["artifact_kind"])] = entry[
                    "artifact_id"
                ]

            def add_file_entry(
                *,
                artifact_kind: str,
                relative_path: str,
                payload: Mapping[str, object] | None,
                final_artifact_kind: str | None = None,
            ) -> None:
                path = run_dir / relative_path
                if not path.exists():
                    return
                entry = _build_entry(
                    workflow_run_id=workflow_run_id,
                    workflow_id=workflow_id,
                    artifact_kind=artifact_kind,
                    artifact_role=_role_for_artifact(
                        artifact_kind=artifact_kind,
                        artifact_path=relative_path,
                        final_artifact_kind=final_artifact_kind,
                    ),
                    artifact_path=relative_path,
                    content_sha256=_sha256_path(path),
                    logical_sha256=_logical_sha_for_known_file(
                        artifact_kind=artifact_kind,
                        payload=payload,
                        controlled_manifest_result_sha256=controlled_manifest["result_sha256"],
                    ),
                    size_bytes=path.stat().st_size,
                )
                register_entry(entry)

            add_file_entry(
                artifact_kind="controlled_workflow_run_spec",
                relative_path="controlled_workflow_run_spec.json",
                payload=None,
            )
            add_file_entry(
                artifact_kind="controlled_workflow_manifest",
                relative_path="controlled_workflow_manifest.json",
                payload=controlled_manifest,
            )
            add_file_entry(
                artifact_kind="controlled_workflow_result",
                relative_path="controlled_workflow_result.json",
                payload=controlled_result,
                final_artifact_kind=controlled_result["final_artifact_kind"],
            )
            add_file_entry(
                artifact_kind="pipeline_manifest",
                relative_path="pipeline/pipeline_manifest.json",
                payload=pipeline_manifest,
            )
            add_file_entry(
                artifact_kind="pipeline_result",
                relative_path="pipeline/pipeline_result.json",
                payload=pipeline_result,
                final_artifact_kind=controlled_result["final_artifact_kind"],
            )

            input_kind = source_spec["input"]["input_kind"]
            expects_source_manifest = input_kind in {
                "src1_inline_text_documents",
                "src1_inline_partition_elements",
                "src1_inline_chunks",
                "src1_existing_chunk_records",
            }
            expects_partition_manifest = input_kind in {
                "src2_local_text_file_partition",
                "src2_local_markdown_file_partition",
            }
            optional_source_path = _existing_optional_path(
                run_dir, "source/source_artifact_manifest.json"
            )
            optional_partition_path = _existing_optional_path(
                run_dir, "partition/file_partition_manifest.json"
            )
            if (
                optional_source_path is None
                and expects_source_manifest
                and validated_request["allow_missing_optional_evidence"]
            ):
                warnings.append(f"{workflow_run_id}:missing_optional_source_manifest")
            if (
                optional_partition_path is None
                and expects_partition_manifest
                and validated_request["allow_missing_optional_evidence"]
            ):
                warnings.append(f"{workflow_run_id}:missing_optional_partition_manifest")
            if optional_source_path is not None:
                add_file_entry(
                    artifact_kind="source_artifact_manifest",
                    relative_path="source/source_artifact_manifest.json",
                    payload=_read_json(optional_source_path),
                )
            if optional_partition_path is not None:
                add_file_entry(
                    artifact_kind="file_partition_manifest",
                    relative_path="partition/file_partition_manifest.json",
                    payload=_read_json(optional_partition_path),
                )

            if replay_request is not None:
                add_file_entry(
                    artifact_kind="workflow_run_replay_request",
                    relative_path="workflow_run_replay_request.json",
                    payload=cast("Mapping[str, object]", replay_request),
                )
            if replay_result is not None:
                add_file_entry(
                    artifact_kind="workflow_run_replay_result",
                    relative_path="workflow_run_replay_result.json",
                    payload=replay_result,
                )
                replay_sources[workflow_run_id] = cast(
                    "str",
                    replay_result["source_workflow_run_id"],
                )

            bundle_entry = _build_entry(
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                artifact_kind="workflow_run_evidence_bundle",
                artifact_role="evidence",
                artifact_path="workflow_run_evidence_bundle.json",
                content_sha256=evidence_bundle["bundle_sha256"],
                logical_sha256=evidence_bundle["bundle_sha256"],
                media_type="application/json",
                size_bytes=(
                    None
                    if persisted_bundle is None
                    else (run_dir / "workflow_run_evidence_bundle.json").stat().st_size
                ),
            )
            register_entry(bundle_entry)

            for descriptor in controlled_result["artifact_descriptors"]:
                descriptor_path = descriptor["path"]
                if descriptor_path is None:
                    continue
                relative_path = _relative_path(run_dir, descriptor_path)
                if relative_path in path_to_artifact_id:
                    descriptor_identity_to_artifact_id[
                        (descriptor["artifact_id"], descriptor["artifact_kind"])
                    ] = path_to_artifact_id[relative_path]
                    continue
                descriptor_content_sha256 = descriptor["sha256"]
                descriptor_path_resolved = Path(descriptor_path)
                if descriptor_content_sha256 is None and descriptor_path_resolved.exists():
                    descriptor_content_sha256 = _sha256_path(descriptor_path_resolved)
                entry = _build_entry(
                    workflow_run_id=workflow_run_id,
                    workflow_id=workflow_id,
                    artifact_kind=descriptor["artifact_kind"],
                    artifact_role=_role_for_artifact(
                        artifact_kind=descriptor["artifact_kind"],
                        artifact_path=relative_path,
                        final_artifact_kind=controlled_result["final_artifact_kind"],
                    ),
                    artifact_path=relative_path,
                    content_sha256=descriptor_content_sha256 or "0" * 64,
                    logical_sha256=None,
                    media_type=descriptor["media_type"],
                    size_bytes=descriptor["size_bytes"],
                    metadata=descriptor.get("metadata"),
                    artifact_id_hint=descriptor["artifact_id"],
                )
                register_entry(entry, descriptor["artifact_id"])

            bundle_source_ids = [
                artifact_id
                for artifact_path, artifact_id in path_to_artifact_id.items()
                if artifact_path != "workflow_run_evidence_bundle.json"
                and artifact_path
                in {
                    evidence_ref["artifact_path"]
                    for evidence_ref in evidence_bundle["evidence_refs"]
                }
            ]
            for source_artifact_id in bundle_source_ids:
                edge = _edge(
                    source_artifact_id=source_artifact_id,
                    target_artifact_id=bundle_entry["artifact_id"],
                    relation_type="included_in_bundle",
                    workflow_run_id=workflow_run_id,
                    workflow_id=workflow_id,
                )
                edges.append(edge)
                run_edge_ids.append(edge["edge_id"])

            spec_artifact_id = path_to_artifact_id["controlled_workflow_run_spec.json"]
            previous_artifact_id = spec_artifact_id
            final_artifact_ids: list[str] = []
            for stage_result in controlled_result["stage_results"]:
                target_artifact_id = None
                if stage_result["output_ref"] is not None:
                    relative_output = _relative_path(run_dir, stage_result["output_ref"])
                    target_artifact_id = path_to_artifact_id.get(relative_output)
                if target_artifact_id is None and stage_result["output_artifact_kind"] is not None:
                    target_artifact_id = descriptor_identity_to_artifact_id.get(
                        (stage_result["output_artifact_id"], stage_result["output_artifact_kind"])
                    )
                if target_artifact_id is None:
                    continue
                edge = _edge(
                    source_artifact_id=previous_artifact_id,
                    target_artifact_id=target_artifact_id,
                    relation_type="derived_from",
                    workflow_run_id=workflow_run_id,
                    workflow_id=workflow_id,
                    stage_id=stage_result["stage_id"],
                    metadata={"stage_kind": stage_result["stage_kind"]},
                )
                edges.append(edge)
                run_edge_ids.append(edge["edge_id"])
                previous_artifact_id = target_artifact_id
                final_artifact_ids = [target_artifact_id]
                for index, artifact in enumerate(artifacts):
                    if artifact["artifact_id"] == target_artifact_id:
                        artifact["producer_stage_id"] = stage_result["stage_id"]
                        artifact["producer_stage_kind"] = stage_result["stage_kind"]
                        artifacts[index] = validate_artifact_registry_entry_v1(artifact)
                        break

            run_manifest_entry_id = path_to_artifact_id["controlled_workflow_manifest.json"]
            run_manifest_entry_ids[workflow_run_id] = run_manifest_entry_id
            lineage_kind: Literal["source_run", "replay_run"] = (
                "replay_run" if replay_result is not None else "source_run"
            )
            source_workflow_run_id: str | None = (
                None
                if replay_result is None
                else cast("str", replay_result["source_workflow_run_id"])
            )
            root_artifact_ids = [spec_artifact_id]
            if optional_source_path is not None:
                root_artifact_ids.append(
                    path_to_artifact_id["source/source_artifact_manifest.json"]
                )
            if optional_partition_path is not None:
                root_artifact_ids.append(
                    path_to_artifact_id["partition/file_partition_manifest.json"]
                )
            lineage: WorkflowRunLineageV1 = {
                "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "workflow_run_id": workflow_run_id,
                "workflow_id": workflow_id,
                "source_workflow_run_id": source_workflow_run_id,
                "lineage_kind": lineage_kind,
                "artifact_ids": sorted(set(run_artifact_ids)),
                "edge_ids": sorted(set(run_edge_ids)),
                "stage_ids": [stage["stage_id"] for stage in controlled_result["stage_results"]],
                "root_artifact_ids": sorted(set(root_artifact_ids)),
                "final_artifact_ids": sorted(set(final_artifact_ids or [run_manifest_entry_id])),
                "lineage_sha256": "0" * 64,
            }
            lineage["lineage_sha256"] = build_workflow_run_lineage_sha256_v1(lineage=lineage)
            run_lineages.append(validate_workflow_run_lineage_v1(lineage))

        if validated_request["include_replay_links"]:
            for replay_run_id, source_run_id in replay_sources.items():
                source_run_artifact_id = run_manifest_entry_ids.get(source_run_id)
                replay_run_artifact_id = run_manifest_entry_ids.get(replay_run_id)
                if source_run_artifact_id is None or replay_run_artifact_id is None:
                    continue
                edge = _edge(
                    source_artifact_id=source_run_artifact_id,
                    target_artifact_id=replay_run_artifact_id,
                    relation_type="replay_of",
                    workflow_run_id=replay_run_id,
                    workflow_id=validated_request["workflow_id"],
                    metadata={"source_workflow_run_id": source_run_id},
                )
                edges.append(edge)
                for lineage in run_lineages:
                    if lineage["workflow_run_id"] == replay_run_id:
                        lineage["edge_ids"].append(edge["edge_id"])
                        lineage["edge_ids"] = sorted(set(lineage["edge_ids"]))
                        lineage["lineage_sha256"] = build_workflow_run_lineage_sha256_v1(
                            lineage=lineage
                        )

        registry: ArtifactRegistryIndexV1 = {
            "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "registry_id": validated_request["registry_id"],
            "workflow_id": validated_request["workflow_id"],
            "workflow_run_ids": [lineage["workflow_run_id"] for lineage in run_lineages],
            "artifacts": artifacts,
            "edges": edges,
            "run_lineages": run_lineages,
            "registry_sha256": "0" * 64,
            "metadata": {
                "warnings": warnings,
                "include_replay_links": validated_request["include_replay_links"],
            },
        }
        registry["registry_sha256"] = build_artifact_registry_sha256_v1(registry=registry)
        validated_registry = validate_artifact_registry_index_v1(registry)
    except Exception as exc:
        return validate_artifact_registry_build_result_v1(
            {
                "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "registry_id": validated_request["registry_id"],
                "workflow_id": validated_request["workflow_id"],
                "status": "failed",
                "artifact_registry_path": None,
                "run_lineage_path": None,
                "registry_index": None,
                "artifact_count": 0,
                "edge_count": 0,
                "run_lineage_count": 0,
                "error_code": "artifact_registry_build_failed",
                "error_message": str(exc),
            }
        )

    output_root = Path(validated_request["output_dir"])
    write_artifact_registry_index_v1(registry=validated_registry, output_dir=output_root)
    write_run_lineage_index_v1(lineage=validated_registry["run_lineages"], output_dir=output_root)
    verification: ArtifactLineageVerificationV1 = verify_artifact_registry_files_v1(
        output_dir=output_root
    )
    status = "success"
    if verification["ok"] is not True:
        status = "failed"
    elif warnings:
        status = "partial"
    return validate_artifact_registry_build_result_v1(
        {
            "schema_version": ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "registry_id": validated_registry["registry_id"],
            "workflow_id": validated_registry["workflow_id"],
            "status": status,
            "artifact_registry_path": str((output_root / "artifact_registry.json").resolve()),
            "run_lineage_path": str((output_root / "run_lineage.json").resolve()),
            "registry_index": validated_registry,
            "artifact_count": len(validated_registry["artifacts"]),
            "edge_count": len(validated_registry["edges"]),
            "run_lineage_count": len(validated_registry["run_lineages"]),
            "error_code": None if verification["ok"] else "artifact_registry_verification_failed",
            "error_message": None
            if verification["ok"]
            else "Artifact registry verification failed.",
            "metadata": {"warnings": warnings, "verification_errors": verification["errors"]},
        }
    )


__all__ = [
    "default_artifact_registry_build_request_v1",
    "build_artifact_registry_from_run_dirs_v1",
]

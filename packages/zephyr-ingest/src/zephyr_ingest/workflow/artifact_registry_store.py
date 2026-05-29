from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    ArtifactLineageVerificationV1,
    ArtifactRegistryIndexV1,
    WorkflowRunLineageV1,
    canonical_controlled_workflow_json_v1,
    validate_artifact_lineage_verification_v1,
    validate_artifact_registry_index_v1,
    validate_module_artifact_ref_v1,
    validate_workflow_run_lineage_v1,
    verify_artifact_registry_index_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
)


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _write_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _read_json(path: Path) -> Mapping[str, object] | list[object]:
    return cast("Mapping[str, object] | list[object]", json.loads(path.read_text(encoding="utf-8")))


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


def write_artifact_registry_index_v1(
    *,
    registry: ArtifactRegistryIndexV1,
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated = validate_artifact_registry_index_v1(registry)
    path = Path(output_dir) / "artifact_registry.json"
    _write_json(path, validated)
    return _artifact_ref_for_path(
        artifact_kind="artifact_registry_index",
        artifact_id=f"{validated['registry_id']}_artifact_registry",
        path=path,
        metadata={"role": "registry"},
    )


def read_artifact_registry_index_v1(
    *,
    output_dir: str | Path,
) -> ArtifactRegistryIndexV1:
    path = Path(output_dir) / "artifact_registry.json"
    return validate_artifact_registry_index_v1(cast("Mapping[str, object]", _read_json(path)))


def write_run_lineage_index_v1(
    *,
    lineage: list[WorkflowRunLineageV1],
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated = [validate_workflow_run_lineage_v1(item) for item in lineage]
    path = Path(output_dir) / "run_lineage.json"
    _write_json(path, validated)
    registry_id = validated[0]["workflow_run_id"] if validated else "empty"
    return _artifact_ref_for_path(
        artifact_kind="workflow_run_lineage_index",
        artifact_id=f"{registry_id}_run_lineage",
        path=path,
        metadata={"role": "lineage"},
    )


def read_run_lineage_index_v1(
    *,
    output_dir: str | Path,
) -> list[WorkflowRunLineageV1]:
    path = Path(output_dir) / "run_lineage.json"
    payload = _read_json(path)
    if not isinstance(payload, list):
        raise TypeError("Run lineage index must be a list")
    return [
        validate_workflow_run_lineage_v1(cast("Mapping[str, object]", item)) for item in payload
    ]


def verify_artifact_registry_files_v1(
    *,
    output_dir: str | Path,
) -> ArtifactLineageVerificationV1:
    root = Path(output_dir)
    registry_path = root / "artifact_registry.json"
    lineage_path = root / "run_lineage.json"
    registry_present = registry_path.exists()
    lineage_present = lineage_path.exists()
    if not registry_present or not lineage_present:
        return validate_artifact_lineage_verification_v1(
            {
                "schema_version": 1,
                "registry_id": "missing_registry",
                "workflow_id": "missing_workflow",
                "ok": False,
                "registry_present": registry_present,
                "lineage_present": lineage_present,
                "artifact_hashes_ok": False,
                "edge_references_ok": False,
                "run_lineages_ok": False,
                "replay_links_ok": False,
                "warnings": [],
                "errors": ["missing_registry_or_lineage_file"],
            }
        )

    registry = read_artifact_registry_index_v1(output_dir=root)
    lineages = read_run_lineage_index_v1(output_dir=root)
    verification = verify_artifact_registry_index_v1(registry=registry)
    run_lineages_ok = (
        registry["run_lineages"] == lineages and verification["run_lineages_ok"] is True
    )
    ok = (
        verification["artifact_hashes_ok"]
        and verification["edge_references_ok"]
        and run_lineages_ok
        and verification["replay_links_ok"]
    )
    return validate_artifact_lineage_verification_v1(
        {
            "schema_version": 1,
            "registry_id": registry["registry_id"],
            "workflow_id": registry["workflow_id"],
            "ok": ok,
            "registry_present": True,
            "lineage_present": True,
            "artifact_hashes_ok": verification["artifact_hashes_ok"],
            "edge_references_ok": verification["edge_references_ok"],
            "run_lineages_ok": run_lineages_ok,
            "replay_links_ok": verification["replay_links_ok"],
            "warnings": verification["warnings"],
            "errors": verification["errors"],
        }
    )


__all__ = [
    "write_artifact_registry_index_v1",
    "read_artifact_registry_index_v1",
    "write_run_lineage_index_v1",
    "read_run_lineage_index_v1",
    "verify_artifact_registry_files_v1",
]

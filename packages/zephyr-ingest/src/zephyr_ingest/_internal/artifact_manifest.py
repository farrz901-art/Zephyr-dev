from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.artifact_manifest import (
    MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
    MINIMAL_ARTIFACT_MANIFEST_KIND,
    MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
    MinimalArtifactDescriptorV1,
    MinimalArtifactHashStatusV1,
    MinimalArtifactManifestV1,
    MinimalArtifactProfileV1,
    MinimalArtifactSourceRefV1,
    MinimalArtifactVisibilityV1,
    canonical_minimal_artifact_manifest_json_v1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
    validate_minimal_artifact_source_ref_v1,
)

MINIMAL_ARTIFACT_MANIFEST_FILENAME = "artifact_manifest.json"


@dataclass(frozen=True, slots=True)
class MinimalArtifactManifestBuildSpecV1:
    path: Path
    artifact_kind: str
    visibility: MinimalArtifactVisibilityV1
    producer: str
    required: bool = True
    media_type: str | None = None
    hash_status: MinimalArtifactHashStatusV1 | None = None
    metadata: dict[str, Any] | None = None


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_relative_path(*, out_dir: Path, path: Path) -> str:
    resolved_out_dir = out_dir.resolve()
    resolved_path = path.resolve()
    try:
        return resolved_path.relative_to(resolved_out_dir).as_posix()
    except ValueError as exc:
        raise ValueError(f"Minimal artifact path must be under out_dir: {resolved_path}") from exc


def _artifact_id(
    *,
    run_id: str,
    task_id: str,
    artifact_kind: str,
    relative_path: str,
    visibility: MinimalArtifactVisibilityV1,
    producer: str,
) -> str:
    body = (
        f"minimal_artifact_manifest_v1\n{run_id}\n{task_id}\n{artifact_kind}\n"
        f"{relative_path}\n{visibility}\n{producer}\n"
    ).encode("utf-8")
    return f"minart_v1_{hashlib.sha256(body).hexdigest()}"


def build_minimal_artifact_descriptor_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    spec: MinimalArtifactManifestBuildSpecV1,
) -> MinimalArtifactDescriptorV1:
    path = spec.path.resolve()
    relative_path = _normalize_relative_path(out_dir=out_dir, path=path)
    exists = path.exists()
    if not exists and spec.required:
        raise FileNotFoundError(f"Required minimal artifact is missing: {path}")

    hash_status: MinimalArtifactHashStatusV1
    if spec.hash_status is not None:
        hash_status = spec.hash_status
    elif exists:
        hash_status = "hashed"
    else:
        hash_status = "missing"

    sha256 = _sha256_path(path) if exists and hash_status == "hashed" else None
    size_bytes = path.stat().st_size if exists else None
    descriptor_path = relative_path if spec.visibility == "public" else str(path)
    descriptor: MinimalArtifactDescriptorV1 = {
        "schema_version": MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
        "artifact_id": _artifact_id(
            run_id=run_id,
            task_id=task_id,
            artifact_kind=spec.artifact_kind,
            relative_path=relative_path,
            visibility=spec.visibility,
            producer=spec.producer,
        ),
        "artifact_kind": spec.artifact_kind,
        "path": descriptor_path,
        "relative_path": relative_path,
        "media_type": spec.media_type,
        "visibility": spec.visibility,
        "hash_status": hash_status,
        "sha256": sha256,
        "size_bytes": size_bytes if hash_status != "missing" else None,
        "created": exists,
        "required": spec.required,
        "producer": spec.producer,
    }
    if spec.metadata is not None:
        descriptor["metadata"] = dict(spec.metadata)
    return descriptor


def build_minimal_artifact_manifest_for_local_run_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    profile: MinimalArtifactProfileV1,
    source_ref: Mapping[str, object],
    artifacts: Sequence[MinimalArtifactManifestBuildSpecV1],
    flow_kind: str | None = None,
    created_at_utc: str = "unknown",
    metadata: dict[str, Any] | None = None,
) -> MinimalArtifactManifestV1:
    validated_source_ref: MinimalArtifactSourceRefV1 = validate_minimal_artifact_source_ref_v1(
        source_ref
    )
    descriptors = [
        build_minimal_artifact_descriptor_v1(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            spec=spec,
        )
        for spec in artifacts
    ]
    ordered_descriptors = sorted(
        descriptors,
        key=lambda descriptor: (
            descriptor["visibility"],
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["producer"],
        ),
    )
    manifest: MinimalArtifactManifestV1 = {
        "schema_version": MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
        "manifest_kind": MINIMAL_ARTIFACT_MANIFEST_KIND,
        "run_id": run_id,
        "task_id": task_id,
        "flow_kind": flow_kind,
        "profile": profile,
        "source_ref": validated_source_ref,
        "artifacts": ordered_descriptors,
        "manifest_sha256": None,
        "created_at_utc": created_at_utc,
    }
    if metadata is not None:
        manifest["metadata"] = dict(metadata)
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    return validate_minimal_artifact_manifest_v1(manifest)


def write_minimal_artifact_manifest_for_local_run_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    profile: MinimalArtifactProfileV1,
    source_ref: Mapping[str, object],
    artifacts: Sequence[MinimalArtifactManifestBuildSpecV1],
    flow_kind: str | None = None,
    created_at_utc: str = "unknown",
    metadata: dict[str, Any] | None = None,
) -> Path:
    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        profile=profile,
        source_ref=source_ref,
        artifacts=artifacts,
        flow_kind=flow_kind,
        created_at_utc=created_at_utc,
        metadata=metadata,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        canonical_minimal_artifact_manifest_json_v1(
            cast("Mapping[str, object]", manifest),
            pretty=True,
        ),
        encoding="utf-8",
    )
    tmp_path.replace(path)
    return path


def find_unregistered_output_paths_v1(
    *,
    out_dir: Path,
    manifest: MinimalArtifactManifestV1,
) -> tuple[Path, ...]:
    registered = {
        (out_dir / artifact["relative_path"]).resolve()
        for artifact in manifest["artifacts"]
        if artifact["created"]
    }
    ignored = {(out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME).resolve()}
    unregistered = [
        path.resolve()
        for path in out_dir.rglob("*")
        if path.is_file() and path.resolve() not in registered and path.resolve() not in ignored
    ]
    return tuple(sorted(unregistered, key=lambda path: path.as_posix()))


__all__ = [
    "MINIMAL_ARTIFACT_MANIFEST_FILENAME",
    "MinimalArtifactManifestBuildSpecV1",
    "build_minimal_artifact_descriptor_v1",
    "build_minimal_artifact_manifest_for_local_run_v1",
    "find_unregistered_output_paths_v1",
    "write_minimal_artifact_manifest_for_local_run_v1",
]

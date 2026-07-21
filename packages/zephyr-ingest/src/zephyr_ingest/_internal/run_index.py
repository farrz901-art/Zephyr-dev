from __future__ import annotations

import json
import os
import shutil
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core import ErrorCode, ZephyrError
from zephyr_core.contracts.v1.enums import RunOutcome
from zephyr_core.contracts.v2.package_display import (
    build_display_name_v1,
    build_safe_package_name_v1,
)
from zephyr_core.contracts.v2.package_manifest import (
    ArtifactDescriptorV1,
    PackageManifestV1,
    validate_package_manifest_v1,
)
from zephyr_core.contracts.v2.run_index import (
    PACKAGE_INDEX_ENTRY_SCHEMA_VERSION,
    PACKAGE_VIEW_SCHEMA_VERSION,
    RUN_INDEX_SCHEMA_VERSION,
    PackageIndexEntryV1,
    PackageViewArtifactSummaryV1,
    PackageViewMachineIdentityV1,
    PackageViewV1,
    validate_package_index_entry_v1,
    validate_package_view_v1,
    validate_run_index_v1,
)
from zephyr_ingest._internal.package_manifest import PACKAGE_MANIFEST_FILENAME

_RUN_INDEX_WRITE_LOCK = threading.Lock()
_PACKAGE_MANIFEST_READ_RETRY_DELAYS_SECONDS = (0.01, 0.02, 0.04, 0.08, 0.16, 0.2)


def _write_json_atomic(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    tmp_path.replace(path)


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(text, encoding="utf-8")
    tmp_path.replace(path)


def _read_text_with_transient_access_retry(path: Path) -> str:
    attempt = 0
    while True:
        try:
            return path.read_text(encoding="utf-8")
        except PermissionError:
            if attempt >= len(_PACKAGE_MANIFEST_READ_RETRY_DELAYS_SECONDS):
                raise
            time.sleep(_PACKAGE_MANIFEST_READ_RETRY_DELAYS_SECONDS[attempt])
            attempt += 1


def _load_json_dict(path: Path) -> dict[str, Any] | None:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    raw_obj = json.loads(text)
    if not isinstance(raw_obj, dict):
        return None
    return cast("dict[str, Any]", raw_obj)


def _load_manifest_if_available(path: Path) -> PackageManifestV1 | None:
    try:
        text = _read_text_with_transient_access_retry(path)
    except FileNotFoundError:
        return None
    raw_obj = json.loads(text)
    if not isinstance(raw_obj, dict):
        raise _invalid_package_manifest_error(path)
    manifest_obj = cast("dict[str, Any]", raw_obj)
    return validate_package_manifest_v1(cast("Mapping[str, object]", manifest_obj))


def _invalid_package_manifest_error(path: Path) -> ZephyrError:
    return ZephyrError(
        ErrorCode.DELIVERY_INVALID_PAYLOAD,
        "Package manifest missing or invalid while building run index",
        details={"manifest_path": str(path)},
    )


def _load_manifest(path: Path) -> PackageManifestV1:
    manifest = _load_manifest_if_available(path)
    if manifest is None:
        raise _invalid_package_manifest_error(path)
    return manifest


def _manifest_source_filename(manifest: PackageManifestV1) -> str | None:
    metadata_obj = manifest.get("metadata")
    if not isinstance(metadata_obj, dict):
        return None
    filename = metadata_obj.get("document_filename")
    if not isinstance(filename, str) or filename.strip() == "":
        return None
    return filename


def _artifact_summary(
    artifact: ArtifactDescriptorV1,
) -> PackageViewArtifactSummaryV1:
    return {
        "artifact_id": artifact["artifact_id"],
        "artifact_kind": artifact["artifact_kind"],
        "role": artifact["role"],
        "relative_path": artifact["relative_path"],
        "media_type": artifact["media_type"],
        "size_bytes": artifact["size_bytes"],
        "required": artifact["required"],
        "producer": artifact["producer"],
    }


def _primary_artifact_kinds(
    manifest: PackageManifestV1,
) -> list[str]:
    preferred_roles = (
        "metadata",
        "primary_structured_output",
        "primary_text_output",
        "structured_records",
    )
    kinds: list[str] = []
    for role in preferred_roles:
        for artifact in manifest["artifacts"]:
            if artifact["role"] == role and artifact["artifact_kind"] not in kinds:
                kinds.append(artifact["artifact_kind"])
    return kinds


def _primary_outputs(
    manifest: PackageManifestV1,
) -> list[str]:
    preferred_roles = (
        "primary_structured_output",
        "primary_text_output",
        "structured_records",
    )
    outputs: list[str] = []
    for role in preferred_roles:
        for artifact in manifest["artifacts"]:
            if artifact["role"] == role:
                outputs.append(artifact["relative_path"])
    return outputs


def _package_view_payload(
    *,
    manifest: PackageManifestV1,
    display_name: str,
    safe_package_name: str,
    source_filename: str | None,
    status: str,
    manifest_path: Path,
) -> PackageViewV1:
    artifact_ids = [artifact["artifact_id"] for artifact in manifest["artifacts"]]
    machine_identity: PackageViewMachineIdentityV1 = {
        "package_id": manifest["package_id"],
        "source_sha256": manifest["source_sha256"],
        "manifest_sha256": manifest["manifest_sha256"],
        "primary_artifact_id": manifest["primary_artifact_id"],
        "artifact_ids": artifact_ids,
    }
    return validate_package_view_v1(
        {
            "schema_version": PACKAGE_VIEW_SCHEMA_VERSION,
            "package_id": manifest["package_id"],
            "display_name": display_name,
            "safe_package_name": safe_package_name,
            "source_filename": source_filename,
            "source_sha256": manifest["source_sha256"],
            "flow_kind": manifest["package_run_meta"]["flow_kind"],
            "status": status,
            "manifest_path": str(manifest_path.resolve()),
            "artifact_summary": [_artifact_summary(artifact) for artifact in manifest["artifacts"]],
            "primary_outputs": _primary_outputs(manifest),
            "machine_identity": machine_identity,
        }
    )


def _package_readme_text(
    *,
    source_filename: str | None,
    flow_kind: str | None,
    status: str,
    package_id: str,
    source_sha256: str,
    manifest_relpath: str,
    primary_outputs: list[str],
    artifact_summary: list[PackageViewArtifactSummaryV1],
) -> str:
    lines = [
        "# Zephyr Package View",
        "",
        f"- Source: {source_filename or 'document'}",
        f"- Flow: {flow_kind or 'unknown'}",
        f"- Status: {status}",
        f"- Package ID: `{package_id}`",
        f"- Source SHA256: `{source_sha256}`",
        f"- Manifest: `{manifest_relpath}`",
        "",
        "## Primary Outputs",
    ]
    if primary_outputs:
        lines.extend([f"- `{item}`" for item in primary_outputs])
    else:
        lines.append("- none")
    lines.extend(["", "## Artifact Summary"])
    if artifact_summary:
        for artifact in artifact_summary:
            kind = artifact.get("artifact_kind", "artifact")
            role = artifact.get("role", "unknown")
            relpath = artifact.get("relative_path", "")
            lines.append(f"- `{kind}` ({role}): `{relpath}`")
    else:
        lines.append("- none")
    lines.append("")
    return "\n".join(lines)


def _run_meta_counts_for_run(out_root: Path, run_id: str) -> tuple[int, int]:
    success_count = 0
    failed_count = 0
    for child in out_root.iterdir():
        if not child.is_dir() or child.name == "_runs":
            continue
        run_meta = _load_json_dict(child / "run_meta.json")
        if run_meta is None:
            continue
        if run_meta.get("run_id") != run_id:
            continue
        outcome = run_meta.get("outcome")
        if outcome == str(RunOutcome.SUCCESS) or outcome == RunOutcome.SUCCESS:
            success_count += 1
        elif outcome == str(RunOutcome.FAILED) or outcome == RunOutcome.FAILED:
            failed_count += 1
    return (success_count, failed_count)


def _manifest_paths_for_run(out_root: Path, run_id: str) -> list[Path]:
    manifest_paths: list[Path] = []
    for child in out_root.iterdir():
        if not child.is_dir() or child.name == "_runs":
            continue
        manifest_path = child / PACKAGE_MANIFEST_FILENAME
        manifest = _load_manifest_if_available(manifest_path)
        if manifest is None:
            continue
        if manifest["package_run_meta"]["run_id"] == run_id:
            manifest_paths.append(manifest_path)
    return sorted(manifest_paths, key=lambda path: path.as_posix())


def refresh_run_index_for_run(*, out_root: Path, run_id: str) -> Path | None:
    resolved_out_root = out_root.expanduser().resolve()
    if not resolved_out_root.exists():
        return None
    manifest_paths = _manifest_paths_for_run(resolved_out_root, run_id)
    if not manifest_paths:
        return None
    run_root = resolved_out_root / "_runs" / run_id
    packages_root = run_root / "packages"
    created_at_utc = ""
    entries: list[PackageIndexEntryV1] = []
    with _RUN_INDEX_WRITE_LOCK:
        current_package_names: set[str] = set()
        for manifest_path in manifest_paths:
            manifest = _load_manifest(manifest_path)
            if created_at_utc == "":
                created_at_utc = manifest["created_at_utc"]
            source_filename = _manifest_source_filename(manifest)
            status = "success"
            display_name = build_display_name_v1(
                source_filename=source_filename,
                flow_kind=manifest["package_run_meta"]["flow_kind"],
                status=status,
                package_id=manifest["package_id"],
            )
            safe_package_name = build_safe_package_name_v1(
                source_filename=source_filename,
                flow_kind=manifest["package_run_meta"]["flow_kind"],
                status=status,
                package_id=manifest["package_id"],
            )
            current_package_names.add(safe_package_name)
            package_dir = packages_root / safe_package_name
            package_view_path = package_dir / "package_view.json"
            package_view = _package_view_payload(
                manifest=manifest,
                display_name=display_name,
                safe_package_name=safe_package_name,
                source_filename=source_filename,
                status=status,
                manifest_path=manifest_path,
            )
            _write_json_atomic(package_view_path, package_view)
            manifest_relpath = os.path.relpath(
                Path(package_view["manifest_path"]).resolve(),
                start=package_dir.resolve(),
            ).replace("\\", "/")
            _write_text_atomic(
                package_dir / "README.md",
                _package_readme_text(
                    source_filename=source_filename,
                    flow_kind=package_view["flow_kind"],
                    status=status,
                    package_id=manifest["package_id"],
                    source_sha256=manifest["source_sha256"],
                    manifest_relpath=manifest_relpath,
                    primary_outputs=package_view["primary_outputs"],
                    artifact_summary=package_view["artifact_summary"],
                ),
            )
            entry = validate_package_index_entry_v1(
                {
                    "schema_version": PACKAGE_INDEX_ENTRY_SCHEMA_VERSION,
                    "run_id": run_id,
                    "package_id": manifest["package_id"],
                    "source_sha256": manifest["source_sha256"],
                    "manifest_sha256": manifest["manifest_sha256"],
                    "source_filename": source_filename,
                    "display_name": display_name,
                    "safe_package_name": safe_package_name,
                    "flow_kind": manifest["package_run_meta"]["flow_kind"],
                    "engine_name": manifest["package_run_meta"]["engine_name"],
                    "engine_backend": manifest["package_run_meta"]["engine_backend"],
                    "profile": manifest["profile"],
                    "strategy_identity": manifest["strategy_identity"],
                    "status": status,
                    "manifest_path": str(manifest_path.resolve()),
                    "human_view_path": str(package_view_path.resolve()),
                    "artifact_count": len(manifest["artifacts"]),
                    "primary_artifact_kinds": _primary_artifact_kinds(manifest),
                    "primary_outputs": _primary_outputs(manifest),
                    "created_at_utc": manifest["created_at_utc"],
                }
            )
            entries.append(entry)
        if packages_root.exists():
            for child in packages_root.iterdir():
                if not child.is_dir():
                    continue
                if child.name not in current_package_names:
                    shutil.rmtree(child, ignore_errors=True)
        ordered_entries = sorted(
            entries,
            key=lambda item: (
                item["source_filename"] or item["display_name"],
                item["package_id"],
            ),
        )
        package_index_path = run_root / "package_index.jsonl"
        lines = [json.dumps(entry, ensure_ascii=False, sort_keys=True) for entry in ordered_entries]
        _write_text_atomic(package_index_path, "\n".join(lines) + ("\n" if lines else ""))
        success_count, failed_count = _run_meta_counts_for_run(resolved_out_root, run_id)
        run_summary_path = run_root / "run_summary.md"
        summary_lines = [
            "# Zephyr Run Summary",
            "",
            f"Run ID: {run_id}",
            f"Packages: {len(ordered_entries)}",
            f"Success: {success_count}",
            f"Failed: {failed_count}",
            "",
            "| Source | Flow | Status | Package | Primary outputs |",
            "| --- | --- | --- | --- | --- |",
        ]
        for entry in ordered_entries:
            outputs = ", ".join(entry["primary_outputs"]) if entry["primary_outputs"] else "-"
            summary_lines.append(
                f"| {entry['source_filename'] or entry['display_name']} | "
                f"{entry['flow_kind'] or 'unknown'} | {entry['status']} | "
                f"{entry['package_id']} | {outputs} |"
            )
        _write_text_atomic(run_summary_path, "\n".join(summary_lines) + "\n")
        run_index = validate_run_index_v1(
            {
                "schema_version": RUN_INDEX_SCHEMA_VERSION,
                "run_id": run_id,
                "created_at_utc": created_at_utc or "",
                "package_count": len(ordered_entries),
                "success_count": success_count,
                "failed_count": failed_count,
                "entries": ordered_entries,
                "package_index_path": str(package_index_path.resolve()),
                "run_summary_path": str(run_summary_path.resolve()),
            }
        )
        run_index_path = run_root / "run_index.json"
        _write_json_atomic(run_index_path, run_index)
        return run_index_path


def load_package_summary_for_run(
    *,
    out_root: Path,
    run_id: str | None,
    package_id: str,
) -> PackageIndexEntryV1 | None:
    if run_id is None:
        return None
    package_index_path = (
        out_root.expanduser().resolve() / "_runs" / run_id / "package_index.jsonl"
    ).resolve()
    if not package_index_path.exists():
        return None
    for line in package_index_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        raw_obj = json.loads(line)
        if not isinstance(raw_obj, dict):
            continue
        entry = validate_package_index_entry_v1(cast("Mapping[str, object]", raw_obj))
        if entry["package_id"] == package_id:
            return entry
    return None

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,
    ControlledWorkflowRunManifestV1,
    ControlledWorkflowRunResultV1,
    canonical_controlled_workflow_json_v1,
    sha256_controlled_workflow_text_v1,
    validate_controlled_workflow_run_manifest_v1,
    validate_controlled_workflow_run_result_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.workflow_run_replay_contracts import (
    WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
    WorkflowRunEvidenceBundleV1,
    WorkflowRunEvidenceKindV1,
    WorkflowRunEvidenceRefV1,
    WorkflowRunManifestVerificationV1,
    validate_workflow_run_evidence_bundle_v1,
    validate_workflow_run_evidence_ref_v1,
    validate_workflow_run_manifest_verification_v1,
)

_IDENTITY_PATH_FIELDS = {"bridge_id", "output_ref", "final_payload_ref", "output_artifact_id"}
_IDENTITY_ARTIFACT_FIELDS = {"artifact_id", "path", "sha256", "size_bytes"}
_EXPECTED_EVIDENCE: tuple[tuple[WorkflowRunEvidenceKindV1, str], ...] = (
    ("controlled_workflow_run_spec", "controlled_workflow_run_spec.json"),
    ("controlled_workflow_manifest", "controlled_workflow_manifest.json"),
    ("controlled_workflow_result", "controlled_workflow_result.json"),
    ("pipeline_manifest", "pipeline/pipeline_manifest.json"),
    ("pipeline_result", "pipeline/pipeline_result.json"),
    ("source_artifact_manifest", "source/source_artifact_manifest.json"),
    ("file_partition_manifest", "partition/file_partition_manifest.json"),
)


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _write_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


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


def _normalize_for_identity(payload: object) -> object:
    if isinstance(payload, Mapping):
        normalized: dict[str, object] = {}
        for key, value in cast("Mapping[str, object]", payload).items():
            if key in _IDENTITY_PATH_FIELDS or key.endswith("_path"):
                normalized[key] = None
            elif key == "artifact_descriptors":
                normalized[key] = [
                    {
                        item_key: (
                            None
                            if item_key in _IDENTITY_ARTIFACT_FIELDS
                            else _normalize_for_identity(item_value)
                        )
                        for item_key, item_value in cast("Mapping[str, object]", item).items()
                    }
                    for item in cast("list[object]", value)
                ]
            else:
                normalized[key] = _normalize_for_identity(value)
        return normalized
    if isinstance(payload, list):
        return [_normalize_for_identity(item) for item in cast("list[object]", payload)]
    return payload


def _result_identity_hashes(
    result: ControlledWorkflowRunResultV1,
) -> tuple[str, str]:
    stage_result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(result["stage_results"]))
    )
    result_material = {
        "workflow_id": result["workflow_id"],
        "status": result["status"],
        "final_artifact_kind": result["final_artifact_kind"],
        "final_payload_ref": result["final_payload_ref"],
        "stage_results": _normalize_for_identity(result["stage_results"]),
        "error_code": result["error_code"],
        "error_message": result["error_message"],
    }
    result_sha256 = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(result_material))
    )
    return result_sha256, stage_result_sha256


def _bundle_hash(bundle: WorkflowRunEvidenceBundleV1) -> str:
    material = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": bundle["workflow_run_id"],
        "workflow_id": bundle["workflow_id"],
        "evidence_refs": bundle["evidence_refs"],
        "metadata": bundle.get("metadata"),
    }
    return sha256_controlled_workflow_text_v1(canonical_controlled_workflow_json_v1(material))


def _verification_payload(
    *,
    workflow_run_id: str,
    workflow_id: str,
    ok: bool,
    manifest_present: bool,
    result_present: bool,
    manifest_hash_ok: bool,
    result_hash_ok: bool,
    stage_result_hash_ok: bool,
    evidence_bundle_hash_ok: bool,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> WorkflowRunManifestVerificationV1:
    return validate_workflow_run_manifest_verification_v1(
        {
            "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
            "workflow_run_id": workflow_run_id,
            "workflow_id": workflow_id,
            "ok": ok,
            "manifest_present": manifest_present,
            "result_present": result_present,
            "manifest_hash_ok": manifest_hash_ok,
            "result_hash_ok": result_hash_ok,
            "stage_result_hash_ok": stage_result_hash_ok,
            "evidence_bundle_hash_ok": evidence_bundle_hash_ok,
            "warnings": list(warnings or []),
            "errors": list(errors or []),
        }
    )


def read_controlled_workflow_manifest_v1(
    *,
    run_dir: str | Path,
) -> ControlledWorkflowRunManifestV1:
    path = Path(run_dir) / "controlled_workflow_manifest.json"
    return validate_controlled_workflow_run_manifest_v1(_read_json(path))


def read_controlled_workflow_result_v1(
    *,
    run_dir: str | Path,
) -> ControlledWorkflowRunResultV1:
    path = Path(run_dir) / "controlled_workflow_result.json"
    return validate_controlled_workflow_run_result_v1(_read_json(path))


def build_workflow_run_evidence_bundle_v1(
    *,
    run_dir: str | Path,
) -> WorkflowRunEvidenceBundleV1:
    root_dir = Path(run_dir)
    manifest = read_controlled_workflow_manifest_v1(run_dir=root_dir)
    evidence_refs: list[WorkflowRunEvidenceRefV1] = []
    for evidence_kind, relative_path in _EXPECTED_EVIDENCE:
        path = root_dir / relative_path
        if not path.exists():
            continue
        evidence_refs.append(
            validate_workflow_run_evidence_ref_v1(
                {
                    "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
                    "workflow_run_id": manifest["workflow_run_id"],
                    "workflow_id": manifest["workflow_id"],
                    "evidence_kind": evidence_kind,
                    "artifact_path": relative_path.replace("\\", "/"),
                    "content_sha256": _sha256_path(path),
                }
            )
        )
    bundle: WorkflowRunEvidenceBundleV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": manifest["workflow_run_id"],
        "workflow_id": manifest["workflow_id"],
        "root_dir": str(root_dir.resolve()),
        "evidence_refs": evidence_refs,
        "bundle_sha256": "0" * 64,
    }
    bundle["bundle_sha256"] = _bundle_hash(bundle)
    return validate_workflow_run_evidence_bundle_v1(bundle)


def write_workflow_run_evidence_bundle_v1(
    *,
    bundle: WorkflowRunEvidenceBundleV1,
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated_bundle = validate_workflow_run_evidence_bundle_v1(bundle)
    output_path = Path(output_dir) / "workflow_run_evidence_bundle.json"
    _write_json(output_path, validated_bundle)
    return _artifact_ref_for_path(
        artifact_kind="workflow_run_evidence_bundle",
        artifact_id=f"{validated_bundle['workflow_run_id']}_evidence_bundle",
        path=output_path,
        metadata={"role": "workflow_run_evidence_bundle"},
    )


def verify_workflow_run_manifest_v1(
    *,
    run_dir: str | Path,
) -> WorkflowRunManifestVerificationV1:
    root_dir = Path(run_dir)
    manifest_path = root_dir / "controlled_workflow_manifest.json"
    result_path = root_dir / "controlled_workflow_result.json"
    manifest_present = manifest_path.exists()
    result_present = result_path.exists()
    warnings: list[str] = []
    errors: list[str] = []
    workflow_run_id = "unknown_workflow_run"
    workflow_id = "unknown_workflow"

    manifest: ControlledWorkflowRunManifestV1 | None = None
    result: ControlledWorkflowRunResultV1 | None = None
    if manifest_present:
        try:
            manifest = read_controlled_workflow_manifest_v1(run_dir=root_dir)
            workflow_run_id = manifest["workflow_run_id"]
            workflow_id = manifest["workflow_id"]
        except Exception:
            errors.append("invalid_manifest")
    else:
        errors.append("missing_manifest")
    if result_present:
        try:
            result = read_controlled_workflow_result_v1(run_dir=root_dir)
            workflow_run_id = result["workflow_run_id"]
            workflow_id = result["workflow_id"]
        except Exception:
            errors.append("invalid_result")
    else:
        errors.append("missing_result")
    if manifest is None or result is None:
        return _verification_payload(
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
            ok=False,
            manifest_present=manifest_present,
            result_present=result_present,
            manifest_hash_ok=False,
            result_hash_ok=False,
            stage_result_hash_ok=False,
            evidence_bundle_hash_ok=False,
            warnings=warnings,
            errors=errors,
        )

    manifest_hash_ok = (
        result["manifest"]["workflow_run_id"] == manifest["workflow_run_id"]
        and result["manifest"]["workflow_id"] == manifest["workflow_id"]
        and result["manifest"]["result_sha256"] == manifest["result_sha256"]
        and result["manifest"]["stage_result_sha256"] == manifest["stage_result_sha256"]
    )
    recomputed_result_sha256, recomputed_stage_sha256 = _result_identity_hashes(result)
    result_hash_ok = manifest["result_sha256"] == recomputed_result_sha256
    stage_result_hash_ok = manifest["stage_result_sha256"] == recomputed_stage_sha256
    try:
        bundle = build_workflow_run_evidence_bundle_v1(run_dir=root_dir)
        evidence_bundle_hash_ok = bundle["bundle_sha256"] == _bundle_hash(bundle)
    except Exception:
        evidence_bundle_hash_ok = False
        errors.append("invalid_evidence_bundle")

    ok = (
        manifest_present
        and result_present
        and manifest_hash_ok
        and result_hash_ok
        and stage_result_hash_ok
        and evidence_bundle_hash_ok
    )
    if not manifest_hash_ok:
        errors.append("manifest_hash_mismatch")
    if not result_hash_ok:
        errors.append("result_hash_mismatch")
    if not stage_result_hash_ok:
        errors.append("stage_result_hash_mismatch")
    return _verification_payload(
        workflow_run_id=workflow_run_id,
        workflow_id=workflow_id,
        ok=ok,
        manifest_present=manifest_present,
        result_present=result_present,
        manifest_hash_ok=manifest_hash_ok,
        result_hash_ok=result_hash_ok,
        stage_result_hash_ok=stage_result_hash_ok,
        evidence_bundle_hash_ok=evidence_bundle_hash_ok,
        warnings=warnings,
        errors=errors,
    )


__all__ = [
    "read_controlled_workflow_manifest_v1",
    "read_controlled_workflow_result_v1",
    "write_workflow_run_evidence_bundle_v1",
    "build_workflow_run_evidence_bundle_v1",
    "verify_workflow_run_manifest_v1",
    "CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION",
]

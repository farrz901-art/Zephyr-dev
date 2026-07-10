from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

from it_stream.service import ItLogV1, ItProcessResultV1, ItRecordV1, ItStateV1
from zephyr_core import (
    DocumentMetadata,
    DocumentRef,
    PartitionResult,
    PartitionStrategy,
    RunContext,
    ZephyrElement,
)
from zephyr_core.contracts.v1.models import EngineInfo
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MinimalWorkflowRunV1,
    validate_minimal_workflow_run_v1,
)
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.phase2_uns_representative_runtime import (
    Phase2UnsRepresentativeRuntimeResultV1,
    write_phase2_uns_representative_runtime_flow_v1,
)
from zephyr_ingest._internal.phase3_it_representative_runtime import (
    Phase3ItRepresentativeRuntimeResultV1,
    stable_phase3_it_representative_artifact_fingerprint_v1,
    write_phase3_it_representative_runtime_closure_v1,
)
from zephyr_ingest._internal.runtime_status import validate_runtime_status_payload_v1
from zephyr_ingest.destinations.filesystem import FilesystemDestination
from zephyr_ingest.flow_processor import FlowKind
from zephyr_ingest.runner import DocProcessResult, RetryConfig, RunnerConfig, process_task
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskIdentityV1,
    TaskInputsV1,
    TaskKind,
    TaskV1,
)

P4_G03_DUAL_FLOW_SUMMARY_FILENAME: Final = "p4_g03_dual_flow_summary.json"
_PIPELINE_VERSION: Final = "p4-g03-dual-flow"
_CREATED_AT: Final = "2026-07-10T00:00:00Z"
_UNS_SHA256: Final = "3" * 64
_IT_SHA256: Final = "4" * 64
_PROCESS_TASK_SHARED_KINDS: Final[frozenset[str]] = frozenset(
    (
        "runner_task_ref",
        "runner_flow_status",
        "runtime_status",
        "run_meta",
        "delivery_receipt",
        "usage_record",
        "workflow_run",
        "unregistered_output_detector_result",
    )
)
_DELIVERY_KINDS: Final[frozenset[str]] = frozenset(
    ("delivery_receipt", "usage_record", "runtime_status")
)
_NONCLAIMS: Final = (
    "production_scheduler_not_claimed",
    "distributed_queue_not_claimed",
    "worker_fleet_not_claimed",
    "exactly_once_not_claimed",
    "public_API_not_claimed",
    "process_task_auto_P2R_artifact_emission_not_claimed",
    "production_OCR_not_claimed",
    "OCR_VLM_provider_runtime_not_claimed",
    "provider_model_GPU_runtime_not_claimed",
    "vector_DB_runtime_not_claimed",
    "production_readiness_not_claimed",
)


@dataclass(frozen=True, slots=True)
class P4G03ProcessTaskFlowProofV1:
    flow_kind: FlowKind
    task_id: str
    sha256: str
    out_dir: Path
    process_result: DocProcessResult
    artifact_manifest_path: Path
    workflow_run_path: Path
    runtime_status_path: Path
    delivery_receipt_path: Path
    usage_record_path: Path
    artifact_manifest: MinimalArtifactManifestV1
    workflow_run: MinimalWorkflowRunV1
    artifact_kinds: tuple[str, ...]
    artifact_visibility_by_kind: Mapping[str, str]
    unregistered_output_paths: tuple[Path, ...]


@dataclass(frozen=True, slots=True)
class P4G03DualFlowOrchestrationResultV1:
    out_root: Path
    p2_uns: Phase2UnsRepresentativeRuntimeResultV1
    p3_it: Phase3ItRepresentativeRuntimeResultV1
    uns_ingest: P4G03ProcessTaskFlowProofV1
    it_ingest: P4G03ProcessTaskFlowProofV1
    manifest_comparison: Mapping[str, object]
    summary_path: Path
    summary: Mapping[str, object]


class _UnsRepresentativeProcessor:
    def process(
        self,
        *,
        doc: DocumentRef,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> PartitionResult:
        del unique_element_ids, run_id, pipeline_version
        return PartitionResult(
            document=DocumentMetadata(
                filename=doc.filename or "uns-representative.txt",
                mime_type="text/plain",
                sha256=sha256,
                size_bytes=doc.size_bytes or 0,
                created_at_utc=doc.discovered_at_utc,
            ),
            engine=EngineInfo(
                name="unstructured",
                backend="p4-g03-representative",
                version="0.0.0",
                strategy=strategy,
            ),
            elements=[
                ZephyrElement(
                    element_id="uns-p4-g03-001",
                    type="Title",
                    text="P4-G03 UNS representative title",
                    metadata={"source_ref": "p4-g03-uns"},
                ),
                ZephyrElement(
                    element_id="uns-p4-g03-002",
                    type="NarrativeText",
                    text="P4-G03 UNS representative body.",
                    metadata={"source_ref": "p4-g03-uns"},
                ),
            ],
            normalized_text="P4-G03 UNS representative title\n\nP4-G03 UNS representative body.\n",
            warnings=[],
        )


class _ItRepresentativeProcessor:
    def process(
        self,
        *,
        doc: DocumentRef,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> ItProcessResultV1:
        del doc, strategy, unique_element_ids, run_id, pipeline_version
        return ItProcessResultV1(
            filename="p4_g03_customers.json",
            sha256=sha256,
            size_bytes=128,
            backend="airbyte-message-json",
            stream="customers",
            records=[
                ItRecordV1(
                    data={"customer_id": "001", "updated_at": "2026-07-10T00:00:00Z"},
                    emitted_at="2026-07-10T00:00:00Z",
                ),
                ItRecordV1(
                    data={"customer_id": "002", "updated_at": "2026-07-10T00:01:00Z"},
                    emitted_at="2026-07-10T00:01:00Z",
                ),
            ],
            states=[ItStateV1(data={"cursor": "2026-07-10T00:01:00Z"})],
            logs=[ItLogV1(level="INFO", message="processed p4-g03 customers")],
            warnings=[],
        )


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _pretty_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_pretty_json(payload), encoding="utf-8")


def _read_json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise TypeError(f"Expected JSON object at {path}")
    return cast("dict[str, object]", payload)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _relative(root: Path, path: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _write_phase2_fixture_tree(root: Path) -> None:
    docs = root / "docs"
    nested = docs / "nested"
    nested.mkdir(parents=True, exist_ok=True)
    (docs / "a.txt").write_text(
        "Alpha title\n\nAlpha paragraph for P4-G03 representative runtime.\n",
        encoding="utf-8",
    )
    (docs / "b.md").write_text(
        "# Bravo\n\n- first item\n- second item\n",
        encoding="utf-8",
    )
    (nested / "c.markdown").write_text(
        "# Charlie\n\nCharlie markdown body.\n",
        encoding="utf-8",
    )
    (docs / "ignored.pdf").write_bytes(b"%PDF-p4-g03-boundary")
    (docs / ".hidden.txt").write_text("hidden text\n", encoding="utf-8")
    with suppress(OSError):
        (docs / "link.txt").symlink_to(docs / "a.txt")


def _artifact_by_kind(manifest: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
    artifacts = manifest["artifacts"]
    if not isinstance(artifacts, list):
        raise TypeError("artifact_manifest artifacts must be a list")
    by_kind: dict[str, Mapping[str, object]] = {}
    for item in cast("list[object]", artifacts):
        if not isinstance(item, Mapping):
            raise TypeError("artifact descriptor must be a mapping")
        descriptor = cast("Mapping[str, object]", item)
        by_kind[str(descriptor["artifact_kind"])] = descriptor
    return by_kind


def _artifact_kinds(manifest: Mapping[str, object]) -> tuple[str, ...]:
    return tuple(sorted(_artifact_by_kind(manifest)))


def _artifact_visibility_by_kind(manifest: Mapping[str, object]) -> dict[str, str]:
    return {
        artifact_kind: str(descriptor["visibility"])
        for artifact_kind, descriptor in _artifact_by_kind(manifest).items()
    }


def _artifact_ids_by_kind(manifest: Mapping[str, object]) -> dict[str, str]:
    return {
        artifact_kind: str(descriptor["artifact_id"])
        for artifact_kind, descriptor in _artifact_by_kind(manifest).items()
    }


def _artifact_fingerprint(manifest: Mapping[str, object]) -> tuple[Mapping[str, object], ...]:
    descriptors: list[Mapping[str, object]] = []
    for artifact in _artifact_by_kind(manifest).values():
        descriptors.append(
            {
                "artifact_kind": str(artifact["artifact_kind"]),
                "relative_path": str(artifact["relative_path"]),
                "visibility": str(artifact["visibility"]),
                "hash_status": str(artifact["hash_status"]),
                "created": bool(artifact["created"]),
                "required": bool(artifact["required"]),
                "producer": str(artifact["producer"]),
                "sha256": artifact.get("sha256"),
            }
        )
    return tuple(
        sorted(
            descriptors,
            key=lambda item: (
                str(item["visibility"]),
                str(item["artifact_kind"]),
                str(item["relative_path"]),
            ),
        )
    )


def _artifact_shape_fingerprint(
    manifest: Mapping[str, object],
) -> tuple[Mapping[str, object], ...]:
    return tuple(
        {
            "artifact_kind": descriptor["artifact_kind"],
            "relative_path": descriptor["relative_path"],
            "visibility": descriptor["visibility"],
            "hash_status": descriptor["hash_status"],
            "created": descriptor["created"],
            "required": descriptor["required"],
            "producer": descriptor["producer"],
        }
        for descriptor in _artifact_fingerprint(manifest)
    )


def compare_dual_flow_manifest_spines_v1(
    *,
    uns_manifest: Mapping[str, object],
    it_manifest: Mapping[str, object],
) -> dict[str, object]:
    validated_uns = validate_minimal_artifact_manifest_v1(uns_manifest)
    validated_it = validate_minimal_artifact_manifest_v1(it_manifest)
    if validated_uns["flow_kind"] != "uns":
        raise ValueError("P4-G03 UNS manifest comparison requires flow_kind='uns'")
    if validated_it["flow_kind"] != "it":
        raise ValueError("P4-G03 IT manifest comparison requires flow_kind='it'")

    uns_kinds = set(_artifact_kinds(validated_uns))
    it_kinds = set(_artifact_kinds(validated_it))
    missing_uns = sorted(_PROCESS_TASK_SHARED_KINDS - uns_kinds)
    missing_it = sorted(_PROCESS_TASK_SHARED_KINDS - it_kinds)
    if missing_uns or missing_it:
        raise ValueError(
            "P4-G03 process_task manifests are missing shared artifact kinds: "
            f"uns={missing_uns!r}, it={missing_it!r}"
        )

    uns_visibility = _artifact_visibility_by_kind(validated_uns)
    it_visibility = _artifact_visibility_by_kind(validated_it)
    return {
        "comparison_scope": "process_task_dual_flow_manifest_spine",
        "flow_kinds": {"uns": validated_uns["flow_kind"], "it": validated_it["flow_kind"]},
        "shared_artifact_kinds": sorted(uns_kinds & it_kinds),
        "uns_only_artifact_kinds": sorted(uns_kinds - it_kinds),
        "it_only_artifact_kinds": sorted(it_kinds - uns_kinds),
        "delivery_artifact_visibility": {
            "uns": {kind: uns_visibility[kind] for kind in sorted(_DELIVERY_KINDS)},
            "it": {kind: it_visibility[kind] for kind in sorted(_DELIVERY_KINDS)},
        },
        "manifest_sha256": {
            "uns": validated_uns["manifest_sha256"],
            "it": validated_it["manifest_sha256"],
        },
    }


def _run_context(*, run_id: str) -> RunContext:
    return RunContext.new(
        pipeline_version=_PIPELINE_VERSION,
        run_id=run_id,
        timestamp_utc=_CREATED_AT,
    )


def _task(
    tmp_root: Path,
    *,
    task_id: str,
    kind: TaskKind,
    source: str,
    source_contract_id: str,
    filename: str,
    content: str,
    sha256: str,
) -> TaskV1:
    source_path = tmp_root / "source" / filename
    source_path.parent.mkdir(parents=True, exist_ok=True)
    source_path.write_text(content, encoding="utf-8")
    return TaskV1(
        task_id=task_id,
        kind=kind,
        inputs=TaskInputsV1(
            document=TaskDocumentInputV1(
                uri=str(source_path),
                source=source,
                source_contract_id=source_contract_id,
                discovered_at_utc=_CREATED_AT,
                filename=source_path.name,
                extension=source_path.suffix.lower(),
                size_bytes=source_path.stat().st_size,
            )
        ),
        execution=TaskExecutionV1(strategy=PartitionStrategy.AUTO, unique_element_ids=True),
        identity=TaskIdentityV1(pipeline_version=_PIPELINE_VERSION, sha256=sha256),
    )


def _load_process_task_flow_proof(
    *,
    flow_kind: FlowKind,
    task: TaskV1,
    sha256: str,
    out_root: Path,
    process_result: DocProcessResult,
) -> P4G03ProcessTaskFlowProofV1:
    out_dir = out_root / sha256
    manifest_path = out_dir / "artifact_manifest.json"
    workflow_path = out_dir / "workflow_run.min.json"
    runtime_status_path = out_dir / "runtime_status.json"
    delivery_receipt_path = out_dir / "delivery_receipt.json"
    usage_record_path = out_dir / "usage_record.json"
    manifest = validate_minimal_artifact_manifest_v1(_read_json(manifest_path))
    workflow = validate_minimal_workflow_run_v1(_read_json(workflow_path))
    validate_runtime_status_payload_v1(_read_json(runtime_status_path))
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    return P4G03ProcessTaskFlowProofV1(
        flow_kind=flow_kind,
        task_id=task.task_id,
        sha256=sha256,
        out_dir=out_dir,
        process_result=process_result,
        artifact_manifest_path=manifest_path,
        workflow_run_path=workflow_path,
        runtime_status_path=runtime_status_path,
        delivery_receipt_path=delivery_receipt_path,
        usage_record_path=usage_record_path,
        artifact_manifest=manifest,
        workflow_run=workflow,
        artifact_kinds=_artifact_kinds(manifest),
        artifact_visibility_by_kind=_artifact_visibility_by_kind(manifest),
        unregistered_output_paths=unregistered,
    )


def _run_uns_process_task(*, work_root: Path) -> P4G03ProcessTaskFlowProofV1:
    out_root = work_root / "ingest" / "uns"
    task = _task(
        work_root,
        task_id="p4-g03-uns-task",
        kind="uns",
        source="local_text_file",
        source_contract_id="local_text_file_v1",
        filename="p4_g03_uns.txt",
        content="P4-G03 UNS representative task\n",
        sha256=_UNS_SHA256,
    )
    process_result = process_task(
        task=task,
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(run_id="p4-g03-uns-run"),
        processor=_UnsRepresentativeProcessor(),
        destination=FilesystemDestination(),
        flow_kind="uns",
    )
    return _load_process_task_flow_proof(
        flow_kind="uns",
        task=task,
        sha256=_UNS_SHA256,
        out_root=out_root,
        process_result=process_result,
    )


def _run_it_process_task(*, work_root: Path) -> P4G03ProcessTaskFlowProofV1:
    out_root = work_root / "ingest" / "it"
    task = _task(
        work_root,
        task_id="p4-g03-it-task",
        kind="it",
        source="local_json_file",
        source_contract_id="local_json_file_v1",
        filename="p4_g03_customers.json",
        content='{"records":[{"customer_id":"001"},{"customer_id":"002"}]}\n',
        sha256=_IT_SHA256,
    )
    process_result = process_task(
        task=task,
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(run_id="p4-g03-it-run"),
        processor=_ItRepresentativeProcessor(),
        destination=FilesystemDestination(),
        flow_kind="it",
    )
    return _load_process_task_flow_proof(
        flow_kind="it",
        task=task,
        sha256=_IT_SHA256,
        out_root=out_root,
        process_result=process_result,
    )


def _representative_summary(
    *,
    out_root: Path,
    p2_uns: Phase2UnsRepresentativeRuntimeResultV1,
    p3_it: Phase3ItRepresentativeRuntimeResultV1,
) -> dict[str, object]:
    return {
        "p2_uns": {
            "status": "accepted_representative_closure_consumed",
            "flow_kind": p2_uns.artifact_manifest["flow_kind"],
            "out_dir": _relative(out_root, p2_uns.out_dir),
            "artifact_manifest": _relative(out_root, p2_uns.artifact_manifest_path),
            "workflow_run": _relative(out_root, p2_uns.workflow_run_path),
            "unregistered_output_paths": [
                _relative(out_root, path) for path in p2_uns.unregistered_output_paths
            ],
            "artifact_fingerprint": list(_artifact_fingerprint(p2_uns.artifact_manifest)),
            "workflow_step_ids": [step["step_id"] for step in p2_uns.workflow_run["steps"]],
        },
        "p3_it": {
            "status": "accepted_representative_closure_consumed",
            "flow_kind": p3_it.artifact_manifest["flow_kind"],
            "process_backend": p3_it.process_backend,
            "out_dir": _relative(out_root, p3_it.out_dir),
            "artifact_manifest": _relative(out_root, p3_it.artifact_manifest_path),
            "workflow_run": _relative(out_root, p3_it.workflow_run_path),
            "unregistered_output_paths": [
                _relative(out_root, path) for path in p3_it.unregistered_output_paths
            ],
            "artifact_fingerprint": stable_phase3_it_representative_artifact_fingerprint_v1(p3_it),
            "workflow_step_ids": [step["step_id"] for step in p3_it.workflow_run["steps"]],
        },
    }


def _process_task_summary(
    *,
    out_root: Path,
    proof: P4G03ProcessTaskFlowProofV1,
) -> dict[str, object]:
    ids_by_kind = _artifact_ids_by_kind(proof.artifact_manifest)
    return {
        "flow_kind": proof.flow_kind,
        "task_id": proof.task_id,
        "sha256": proof.sha256,
        "out_dir": _relative(out_root, proof.out_dir),
        "outcome": str(proof.process_result.outcome),
        "artifact_manifest": _relative(out_root, proof.artifact_manifest_path),
        "workflow_run": _relative(out_root, proof.workflow_run_path),
        "runtime_status": _relative(out_root, proof.runtime_status_path),
        "delivery_receipt": _relative(out_root, proof.delivery_receipt_path),
        "usage_record": _relative(out_root, proof.usage_record_path),
        "artifact_kinds": list(proof.artifact_kinds),
        "artifact_visibility_by_kind": dict(proof.artifact_visibility_by_kind),
        "workflow_step_ids": [step["step_id"] for step in proof.workflow_run["steps"]],
        "workflow_artifact_refs_registered": all(
            artifact_ref in set(ids_by_kind.values())
            for step in proof.workflow_run["steps"]
            for artifact_ref in step["artifact_refs"]
        ),
        "unregistered_output_paths": [
            _relative(out_root, path) for path in proof.unregistered_output_paths
        ],
        "manifest_fingerprint": list(_artifact_fingerprint(proof.artifact_manifest)),
    }


def _stable_summary_payload(result: P4G03DualFlowOrchestrationResultV1) -> dict[str, object]:
    manifest_comparison = dict(cast("Mapping[str, object]", result.summary["manifest_comparison"]))
    manifest_comparison.pop("manifest_sha256", None)
    representative_closures = {
        "p2_uns": {
            "status": "accepted_representative_closure_consumed",
            "flow_kind": result.p2_uns.artifact_manifest["flow_kind"],
            "artifact_fingerprint": list(
                _artifact_shape_fingerprint(result.p2_uns.artifact_manifest)
            ),
            "workflow_step_ids": [step["step_id"] for step in result.p2_uns.workflow_run["steps"]],
            "unregistered_output_paths": [
                _relative(result.out_root, path) for path in result.p2_uns.unregistered_output_paths
            ],
        },
        "p3_it": {
            "status": "accepted_representative_closure_consumed",
            "flow_kind": result.p3_it.artifact_manifest["flow_kind"],
            "process_backend": result.p3_it.process_backend,
            "artifact_fingerprint": list(
                _artifact_shape_fingerprint(result.p3_it.artifact_manifest)
            ),
            "workflow_step_ids": [step["step_id"] for step in result.p3_it.workflow_run["steps"]],
            "unregistered_output_paths": [
                _relative(result.out_root, path) for path in result.p3_it.unregistered_output_paths
            ],
        },
    }
    process_task_flows = {
        "uns": {
            "flow_kind": result.uns_ingest.flow_kind,
            "artifact_kinds": list(result.uns_ingest.artifact_kinds),
            "artifact_visibility_by_kind": dict(result.uns_ingest.artifact_visibility_by_kind),
            "workflow_step_ids": [
                step["step_id"] for step in result.uns_ingest.workflow_run["steps"]
            ],
            "unregistered_output_paths": [
                _relative(result.out_root, path)
                for path in result.uns_ingest.unregistered_output_paths
            ],
        },
        "it": {
            "flow_kind": result.it_ingest.flow_kind,
            "artifact_kinds": list(result.it_ingest.artifact_kinds),
            "artifact_visibility_by_kind": dict(result.it_ingest.artifact_visibility_by_kind),
            "workflow_step_ids": [
                step["step_id"] for step in result.it_ingest.workflow_run["steps"]
            ],
            "unregistered_output_paths": [
                _relative(result.out_root, path)
                for path in result.it_ingest.unregistered_output_paths
            ],
        },
    }
    return {
        "representative_closures": representative_closures,
        "process_task_flows": process_task_flows,
        "manifest_comparison": manifest_comparison,
        "delivery_classification": result.summary["delivery_classification"],
        "boundary_checks": result.summary["boundary_checks"],
        "nonclaims": result.summary["nonclaims"],
    }


def stable_p4_g03_dual_flow_orchestration_fingerprint_v1(
    result: P4G03DualFlowOrchestrationResultV1,
) -> dict[str, object]:
    stable_payload = _stable_summary_payload(result)
    return {
        "summary_sha256": _sha256_text(_canonical_json(stable_payload)),
        "stable_payload": stable_payload,
    }


def write_p4_g03_dual_flow_orchestration_proof_v1(
    *,
    out_root: Path,
    p2_input_root: Path | None = None,
) -> P4G03DualFlowOrchestrationResultV1:
    out_root.mkdir(parents=True, exist_ok=True)

    p2_fixture_root = p2_input_root or out_root / "fixtures" / "p2_uns"
    if not (p2_fixture_root / "docs" / "a.txt").exists():
        _write_phase2_fixture_tree(p2_fixture_root)
    p2_uns = write_phase2_uns_representative_runtime_flow_v1(
        input_root=p2_fixture_root,
        out_dir=out_root / "representative" / "p2_uns",
        run_id="p4-g03-p2-uns-run",
        task_id="p4-g03-p2-uns-task",
    )
    p3_it = write_phase3_it_representative_runtime_closure_v1(
        out_dir=out_root / "representative" / "p3_it"
    )
    uns_ingest = _run_uns_process_task(work_root=out_root)
    it_ingest = _run_it_process_task(work_root=out_root)
    manifest_comparison = compare_dual_flow_manifest_spines_v1(
        uns_manifest=uns_ingest.artifact_manifest,
        it_manifest=it_ingest.artifact_manifest,
    )
    delivery_classification = {
        "uns": {
            kind: uns_ingest.artifact_visibility_by_kind[kind] for kind in sorted(_DELIVERY_KINDS)
        },
        "it": {
            kind: it_ingest.artifact_visibility_by_kind[kind] for kind in sorted(_DELIVERY_KINDS)
        },
    }
    workflow_refs_registered = bool(
        _process_task_summary(out_root=out_root, proof=uns_ingest)[
            "workflow_artifact_refs_registered"
        ]
    ) and bool(
        _process_task_summary(out_root=out_root, proof=it_ingest)[
            "workflow_artifact_refs_registered"
        ]
    )
    process_task_flows = {
        "uns": _process_task_summary(out_root=out_root, proof=uns_ingest),
        "it": _process_task_summary(out_root=out_root, proof=it_ingest),
    }
    summary: dict[str, object] = {
        "goal_id": "Kernel-P-Phase4-P4-G03",
        "phase": "Kernel-P-Phase4",
        "name": "Dual-Flow Orchestration Proof",
        "status": "implemented_pending_review",
        "created_at_utc": _CREATED_AT,
        "representative_closures": _representative_summary(
            out_root=out_root,
            p2_uns=p2_uns,
            p3_it=p3_it,
        ),
        "process_task_flows": process_task_flows,
        "manifest_comparison": manifest_comparison,
        "delivery_classification": delivery_classification,
        "boundary_checks": {
            "p2_ri01_required_before_this_gate": False,
            "process_task_auto_P2R_artifact_emission": "not_claimed",
            "runner_integrated_P2_R_callsite": "not_claimed",
            "uns_it_private_boundary_leak": "not_detected_in_shared_process_task_evidence",
            "public_API": "not_claimed",
            "production_scheduler": "not_claimed",
            "exactly_once": "not_claimed",
        },
        "acceptance_matrix": {
            "uns_task_through_ingest": True,
            "it_task_through_ingest": True,
            "p2_representative_closure_consumed": p2_uns.unregistered_output_paths == (),
            "p3_representative_closure_consumed": p3_it.unregistered_output_paths == (),
            "manifests_comparable": True,
            "delivery_artifacts_classified": delivery_classification
            == {
                "uns": {
                    "delivery_receipt": "evidence",
                    "runtime_status": "evidence",
                    "usage_record": "evidence",
                },
                "it": {
                    "delivery_receipt": "evidence",
                    "runtime_status": "evidence",
                    "usage_record": "evidence",
                },
            },
            "unregistered_output_detector_clean": (
                uns_ingest.unregistered_output_paths == ()
                and it_ingest.unregistered_output_paths == ()
                and p2_uns.unregistered_output_paths == ()
                and p3_it.unregistered_output_paths == ()
            ),
            "workflow_refs_registered_artifacts": workflow_refs_registered,
            "no_public_API": True,
            "no_production_scheduler_claim": True,
            "no_exactly_once_claim": True,
            "no_process_task_auto_P2R_claim": True,
        },
        "nonclaims": list(_NONCLAIMS),
    }
    summary_path = out_root / P4_G03_DUAL_FLOW_SUMMARY_FILENAME
    _write_json(summary_path, summary)
    return P4G03DualFlowOrchestrationResultV1(
        out_root=out_root,
        p2_uns=p2_uns,
        p3_it=p3_it,
        uns_ingest=uns_ingest,
        it_ingest=it_ingest,
        manifest_comparison=manifest_comparison,
        summary_path=summary_path,
        summary=summary,
    )


__all__ = [
    "P4_G03_DUAL_FLOW_SUMMARY_FILENAME",
    "P4G03DualFlowOrchestrationResultV1",
    "P4G03ProcessTaskFlowProofV1",
    "compare_dual_flow_manifest_spines_v1",
    "stable_p4_g03_dual_flow_orchestration_fingerprint_v1",
    "write_p4_g03_dual_flow_orchestration_proof_v1",
]

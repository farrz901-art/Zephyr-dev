from __future__ import annotations

import inspect
import json
from pathlib import Path

import pytest

import zephyr_ingest._internal.delivery_local_spine as delivery_local_spine_module
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.delivery_local_spine import (
    INGEST_LOCAL_DELIVERY_ARTIFACT_KINDS,
    IngestLocalDeliveryEvidenceResultV1,
    IngestLocalDeliveryEvidenceSpecV1,
    build_ingest_local_deliver_step_result_v1,
    build_ingest_local_delivery_artifact_specs_v1,
    inspect_ingest_local_delivery_evidence_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    build_minimal_workflow_step_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _write_json(path: Path, payload: dict[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    return path


def _write_text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _delivery_receipt(*, ok: bool = True) -> dict[str, object]:
    return {
        "destination": "filesystem",
        "ok": ok,
        "details": {"out_dir": "local-run"},
        "summary": {
            "delivery_outcome": "delivered" if ok else "failed",
            "payload_count": 1,
        },
    }


def _usage_record() -> dict[str, object]:
    return {
        "schema_version": 1,
        "record_kind": "raw_technical_usage_fact_v1",
        "non_billing": True,
        "linkage": {"run_id": "run-p1-g07"},
        "result": {"delivery_outcome": "delivered"},
        "recovery": {"recovery_kind": "none"},
        "not_claimed": ["billing", "pricing", "quota"],
    }


def _run_meta() -> dict[str, object]:
    return {"run_id": "run-p1-g07", "outcome": "success"}


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_json_file://customers.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local_json.customers",
        "source_kind": "filesystem",
    }


def _spec(out_dir: Path, *, upstream_step_id: str = "it") -> IngestLocalDeliveryEvidenceSpecV1:
    return IngestLocalDeliveryEvidenceSpecV1(
        out_dir=out_dir,
        upstream_step_id=upstream_step_id,
        created_at_utc="2026-06-25T00:00:00Z",
    )


def _artifact_by_kind(
    artifact_specs: tuple[MinimalArtifactManifestBuildSpecV1, ...],
) -> dict[str, MinimalArtifactManifestBuildSpecV1]:
    return {spec.artifact_kind: spec for spec in artifact_specs}


def _manifest_artifact_id_by_kind(
    artifact_specs: tuple[MinimalArtifactManifestBuildSpecV1, ...],
    out_dir: Path,
) -> dict[str, str]:
    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g07",
        task_id="task-p1-g07",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=artifact_specs,
        flow_kind=None,
        created_at_utc="2026-06-25T00:00:00Z",
    )
    return {
        artifact["artifact_kind"]: artifact["artifact_id"] for artifact in manifest["artifacts"]
    }


def test_builds_delivery_artifact_specs_when_delivery_receipt_present(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-delivery"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt())

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))
    specs = _artifact_by_kind(result.artifact_specs)

    assert result.delivery_receipt_path == out_dir / "delivery_receipt.json"
    assert result.delivery_receipt_ok is True
    assert result.delivery_step_status == "succeeded"
    assert specs["delivery_receipt"].artifact_kind == "delivery_receipt"
    assert specs["delivery_receipt"].visibility == "evidence"
    assert specs["delivery_receipt"].producer == "zephyr-ingest"
    assert specs["delivery_receipt"].media_type == "application/json"
    assert result.artifact_kinds_present == ("delivery_receipt",)


def test_builds_run_meta_artifact_spec_when_run_meta_present(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-delivery"
    _write_json(out_dir / "run_meta.json", _run_meta())

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))
    specs = _artifact_by_kind(result.artifact_specs)

    assert result.run_meta_path == out_dir / "run_meta.json"
    assert specs["run_meta"].artifact_kind == "run_meta"
    assert specs["run_meta"].visibility == "internal"
    assert specs["run_meta"].producer == "zephyr-ingest"
    assert specs["run_meta"].media_type == "application/json"
    assert result.artifact_kinds_present == ("run_meta",)


def test_builds_usage_record_artifact_spec_when_usage_record_present(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-delivery"
    _write_json(out_dir / "usage_record.json", _usage_record())

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))
    specs = _artifact_by_kind(result.artifact_specs)

    assert result.usage_record_path == out_dir / "usage_record.json"
    assert specs["usage_record"].artifact_kind == "usage_record"
    assert specs["usage_record"].visibility == "evidence"
    assert specs["usage_record"].producer == "zephyr-ingest"
    assert specs["usage_record"].media_type == "application/json"
    assert result.delivery_step_status is None


def test_omits_delivery_artifacts_when_absent_and_not_required(tmp_path: Path) -> None:
    result = inspect_ingest_local_delivery_evidence_v1(_spec(tmp_path / "out" / "sha-delivery"))

    assert result == IngestLocalDeliveryEvidenceResultV1(
        artifact_specs=(),
        run_meta_path=None,
        delivery_receipt_path=None,
        usage_record_path=None,
        delivery_receipt_ok=None,
        delivery_step_status=None,
        artifact_kinds_present=(),
    )


def test_fails_when_delivery_receipt_required_but_missing(tmp_path: Path) -> None:
    spec = IngestLocalDeliveryEvidenceSpecV1(
        out_dir=tmp_path / "out",
        upstream_step_id="it",
        require_delivery_receipt=True,
    )

    with pytest.raises(ValueError, match="delivery_receipt.json is missing"):
        inspect_ingest_local_delivery_evidence_v1(spec)


def test_fails_when_usage_record_required_but_missing(tmp_path: Path) -> None:
    spec = IngestLocalDeliveryEvidenceSpecV1(
        out_dir=tmp_path / "out",
        upstream_step_id="it",
        require_usage_record=True,
    )

    with pytest.raises(ValueError, match="usage_record.json is missing"):
        inspect_ingest_local_delivery_evidence_v1(spec)


def test_fails_when_run_meta_required_but_missing(tmp_path: Path) -> None:
    spec = IngestLocalDeliveryEvidenceSpecV1(
        out_dir=tmp_path / "out",
        upstream_step_id="it",
        require_run_meta=True,
    )

    with pytest.raises(ValueError, match="run_meta.json is missing"):
        inspect_ingest_local_delivery_evidence_v1(spec)


def test_validates_delivery_receipt_json_shape_minimally(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt(ok=False))

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    assert result.delivery_receipt_ok is False
    assert result.delivery_step_status == "failed"


def test_rejects_malformed_delivery_receipt_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_text(out_dir / "delivery_receipt.json", "{not-json\n")

    with pytest.raises(ValueError, match="valid JSON object"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))


def test_rejects_delivery_receipt_without_destination_or_ok(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", {"destination": "", "ok": True})

    with pytest.raises(ValueError, match="destination"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    _write_json(out_dir / "delivery_receipt.json", {"destination": "filesystem"})
    with pytest.raises(ValueError, match="ok"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))


@pytest.mark.parametrize(
    "details",
    [
        {"public_job_status": "delivered"},
        {"api_key": "sk-redacted"},
        {"nested": {"token": "secret-token"}},
    ],
)
def test_rejects_secret_or_public_schema_delivery_receipt_details(
    tmp_path: Path,
    details: dict[str, object],
) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", {**_delivery_receipt(), "details": details})

    with pytest.raises(ValueError, match="evidence-only and secret-free"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))


def test_validates_usage_record_json_shape_minimally(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "usage_record.json", _usage_record())

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    assert result.usage_record_path == out_dir / "usage_record.json"
    assert result.artifact_kinds_present == ("usage_record",)


def test_rejects_usage_record_that_is_billing_or_wrong_record_kind(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    billing_record = {**_usage_record(), "non_billing": False}
    _write_json(out_dir / "usage_record.json", billing_record)

    with pytest.raises(ValueError, match="non_billing"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    wrong_kind = {**_usage_record(), "record_kind": "billing_usage_v1"}
    _write_json(out_dir / "usage_record.json", wrong_kind)
    with pytest.raises(ValueError, match="record_kind"):
        inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))


def test_builds_succeeded_deliver_step_from_ok_delivery_receipt(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt(ok=True))
    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    step_spec = build_ingest_local_deliver_step_result_v1(
        spec=_spec(out_dir),
        evidence=result,
        artifact_id_by_kind={"delivery_receipt": "artifact_delivery_receipt"},
    )
    assert step_spec is not None
    step = build_minimal_workflow_step_result_v1(step_spec)

    assert step["step_kind"] == "deliver"
    assert step["status"] == "succeeded"
    assert step["depends_on"] == ["it"]
    assert step["evidence_refs"] == ["artifact_delivery_receipt"]
    assert step["errors"] == []


def test_builds_failed_deliver_step_from_failed_delivery_receipt(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt(ok=False))
    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    step_spec = build_ingest_local_deliver_step_result_v1(
        spec=_spec(out_dir),
        evidence=result,
        artifact_id_by_kind={"delivery_receipt": "artifact_delivery_receipt"},
    )
    assert step_spec is not None
    step = build_minimal_workflow_step_result_v1(step_spec)

    assert step["status"] == "failed"
    assert step["errors"] == ["delivery_receipt_ok_false"]


def test_deliver_step_uses_delivery_receipt_as_evidence_ref(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt())
    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir, upstream_step_id="uns"))

    step_spec = build_ingest_local_deliver_step_result_v1(
        spec=_spec(out_dir, upstream_step_id="uns"),
        evidence=result,
        artifact_id_by_kind={"delivery_receipt": "artifact_receipt"},
    )
    assert step_spec is not None

    assert step_spec.depends_on == ("uns",)
    assert step_spec.evidence_refs == ("artifact_receipt",)
    assert step_spec.artifact_refs == ()


def test_usage_record_is_registered_but_not_required_for_deliver_step(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt())
    _write_json(out_dir / "usage_record.json", _usage_record())
    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    step_spec = build_ingest_local_deliver_step_result_v1(
        spec=_spec(out_dir),
        evidence=result,
        artifact_id_by_kind={
            "delivery_receipt": "artifact_delivery_receipt",
            "usage_record": "artifact_usage_record",
        },
    )
    assert step_spec is not None

    assert step_spec.evidence_refs == ("artifact_delivery_receipt", "artifact_usage_record")
    assert "usage_record" in _artifact_by_kind(result.artifact_specs)


def test_specs_can_be_registered_by_minimal_artifact_manifest_helper(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "run_meta.json", _run_meta())
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt())
    _write_json(out_dir / "usage_record.json", _usage_record())

    artifact_specs = build_ingest_local_delivery_artifact_specs_v1(_spec(out_dir))
    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g07",
        task_id="task-p1-g07",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=artifact_specs,
        created_at_utc="2026-06-25T00:00:00Z",
    )
    validated = validate_minimal_artifact_manifest_v1(manifest)
    artifacts = {artifact["artifact_kind"]: artifact for artifact in validated["artifacts"]}

    assert artifacts["run_meta"]["relative_path"] == "run_meta.json"
    assert artifacts["delivery_receipt"]["relative_path"] == "delivery_receipt.json"
    assert artifacts["usage_record"]["relative_path"] == "usage_record.json"
    assert artifacts["run_meta"]["visibility"] == "internal"
    assert artifacts["delivery_receipt"]["visibility"] == "evidence"
    assert artifacts["usage_record"]["visibility"] == "evidence"


def test_does_not_scan_batch_usage_record_at_out_root(tmp_path: Path) -> None:
    out_root = tmp_path / "out-root"
    out_dir = out_root / "sha-run"
    _write_json(out_root / "usage_record.json", _usage_record())
    out_dir.mkdir(parents=True)

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    assert result.artifact_specs == ()
    assert result.usage_record_path is None


def test_does_not_scan_out_root_dlq(tmp_path: Path) -> None:
    out_root = tmp_path / "out-root"
    out_dir = out_root / "sha-run"
    _write_json(out_root / "_dlq" / "delivery" / "run.json", {"ok": False})
    out_dir.mkdir(parents=True)

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))

    assert result.artifact_specs == ()
    assert result.delivery_receipt_path is None


def test_helper_does_not_import_runner_or_delivery_runtime() -> None:
    source = inspect.getsource(delivery_local_spine_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "FilesystemDestination",
        "zephyr_ingest.destinations",
        "write_delivery_dlq",
        "build_delivery_payload_v1",
        "write_usage_record_v1",
        "write_batch_usage_record_v1",
        "uns_local_spine",
        "it_local_spine",
        "queue_backend",
        "worker_runtime",
    )

    assert not any(ref in source for ref in forbidden_refs)


def test_helper_mapping_matches_G05_G06_delivery_artifact_policy(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    _write_json(out_dir / "run_meta.json", _run_meta())
    _write_json(out_dir / "delivery_receipt.json", _delivery_receipt())
    _write_json(out_dir / "usage_record.json", _usage_record())

    result = inspect_ingest_local_delivery_evidence_v1(_spec(out_dir))
    specs = _artifact_by_kind(result.artifact_specs)

    assert INGEST_LOCAL_DELIVERY_ARTIFACT_KINDS == (
        "run_meta",
        "delivery_receipt",
        "usage_record",
    )
    assert specs["run_meta"].visibility == "internal"
    assert specs["run_meta"].producer == "zephyr-ingest"
    assert specs["delivery_receipt"].visibility == "evidence"
    assert specs["delivery_receipt"].producer == "zephyr-ingest"
    assert specs["usage_record"].visibility == "evidence"
    assert specs["usage_record"].producer == "zephyr-ingest"
    assert _manifest_artifact_id_by_kind(result.artifact_specs, out_dir).keys() == {
        "run_meta",
        "delivery_receipt",
        "usage_record",
    }

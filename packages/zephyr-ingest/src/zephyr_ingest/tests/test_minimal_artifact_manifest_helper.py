from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.artifact_manifest import (
    MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
    MinimalArtifactHashStatusV1,
    MinimalArtifactVisibilityV1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_manifest_for_local_run_v1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
        "source_uri": "file:///tmp/customer.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local.json.customer",
        "source_kind": "local_json",
        "metadata": {"selector": "single_fixture"},
    }


def test_write_minimal_artifact_manifest_registers_phase1_artifact_spine(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-local"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g01"}\n')
    task = _write(out_dir / "task.json", '{"task_id":"task-p1-g01"}\n')
    route = _write(out_dir / "route_decision.min.json", '{"flow_kind":"it"}\n')
    flow_result = _write(out_dir / "flow_result.json", '{"ok":true}\n')
    read_result = _write(out_dir / "read_result.json", '{"records":2}\n')
    checkpoint = _write(out_dir / "checkpoint.json", '{"cursor":"2026-06-02T00:00:00Z"}\n')
    receipt = _write(out_dir / "delivery_receipt.json", '{"ok":true}\n')

    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g01",
        task_id="task-p1-g01",
        flow_kind="it",
        profile="minimal",
        source_ref=_source_ref(),
        created_at_utc="2026-06-25T00:00:00Z",
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=run_meta,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=task,
                artifact_kind="task",
                visibility="internal",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=route,
                artifact_kind="route_decision",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=flow_result,
                artifact_kind="flow_result",
                visibility="operator",
                producer="it-stream",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=read_result,
                artifact_kind="it_read_result",
                visibility="operator",
                producer="it-stream",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=checkpoint,
                artifact_kind="it_checkpoint",
                visibility="internal",
                producer="it-stream",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt,
                artifact_kind="delivery_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=out_dir / "debug_trace.json",
                artifact_kind="debug_trace",
                visibility="evidence",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
            ),
        ],
    )

    assert manifest_path == out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME
    assert manifest_path.exists()
    assert not (out_dir / "package_manifest.json").exists()

    manifest = validate_minimal_artifact_manifest_v1(
        cast("dict[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    )
    by_kind = {artifact["artifact_kind"]: artifact for artifact in manifest["artifacts"]}

    assert manifest["run_id"] == "run-p1-g01"
    assert manifest["task_id"] == "task-p1-g01"
    assert manifest["profile"] == "minimal"
    assert manifest["source_ref"]["source_kind"] == "local_json"
    assert by_kind["route_decision"]["visibility"] == "operator"
    assert by_kind["delivery_receipt"]["visibility"] == "evidence"
    assert by_kind["debug_trace"]["hash_status"] == "missing"
    assert by_kind["it_read_result"]["sha256"] == _sha256_path(read_result)
    assert manifest["manifest_sha256"] == compute_minimal_artifact_manifest_sha256_v1(manifest)


def test_minimal_artifact_manifest_detects_unregistered_output_paths(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"ok":true}\n')
    _write(out_dir / "debug_trace.json", '{"debug":true}\n')

    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g01",
        task_id="task-p1-g01",
        flow_kind="uns",
        profile="minimal",
        source_ref=_source_ref(),
        created_at_utc="2026-06-25T00:00:00Z",
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=run_meta,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
            )
        ],
    )
    (out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME).write_text(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True),
        encoding="utf-8",
    )

    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)

    assert unregistered == ((out_dir / "debug_trace.json").resolve(),)


def test_minimal_artifact_manifest_order_and_hash_are_deterministic(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g01"}\n')
    route = _write(out_dir / "route_decision.min.json", '{"flow_kind":"uns"}\n')

    run_meta_spec = MinimalArtifactManifestBuildSpecV1(
        path=run_meta,
        artifact_kind="run_meta",
        visibility="internal",
        producer="zephyr-ingest",
    )
    route_spec = MinimalArtifactManifestBuildSpecV1(
        path=route,
        artifact_kind="route_decision",
        visibility="operator",
        producer="zephyr-ingest",
    )

    first = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g01",
        task_id="task-p1-g01",
        flow_kind="uns",
        profile="minimal",
        source_ref=_source_ref(),
        created_at_utc="2026-06-25T00:00:00Z",
        artifacts=[route_spec, run_meta_spec],
    )
    second = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g01",
        task_id="task-p1-g01",
        flow_kind="uns",
        profile="minimal",
        source_ref=_source_ref(),
        created_at_utc="2026-06-25T00:00:00Z",
        artifacts=[run_meta_spec, route_spec],
    )

    assert [artifact["artifact_kind"] for artifact in first["artifacts"]] == [
        "run_meta",
        "route_decision",
    ]
    assert first["artifacts"] == second["artifacts"]
    assert first["manifest_sha256"] == second["manifest_sha256"]


def test_minimal_artifact_manifest_rejects_unknown_visibility(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g01"}\n')

    with pytest.raises(ValueError, match="visibility"):
        build_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g01",
            task_id="task-p1-g01",
            flow_kind="uns",
            profile="minimal",
            source_ref=_source_ref(),
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=run_meta,
                    artifact_kind="run_meta",
                    visibility=cast("MinimalArtifactVisibilityV1", "private"),
                    producer="zephyr-ingest",
                )
            ],
        )


def test_minimal_artifact_manifest_rejects_unknown_hash_status(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g01"}\n')

    with pytest.raises(ValueError, match="hash_status"):
        build_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g01",
            task_id="task-p1-g01",
            flow_kind="uns",
            profile="minimal",
            source_ref=_source_ref(),
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=run_meta,
                    artifact_kind="run_meta",
                    visibility="internal",
                    producer="zephyr-ingest",
                    hash_status=cast("MinimalArtifactHashStatusV1", "opaque"),
                )
            ],
        )


def test_minimal_artifact_manifest_rejects_secret_like_metadata(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g01"}\n')

    with pytest.raises(ValueError, match="secret-like"):
        build_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g01",
            task_id="task-p1-g01",
            flow_kind="uns",
            profile="minimal",
            source_ref=_source_ref(),
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=run_meta,
                    artifact_kind="run_meta",
                    visibility="internal",
                    producer="zephyr-ingest",
                    metadata={"api_key": "sk-test"},
                )
            ],
        )


def test_minimal_artifact_manifest_rejects_artifacts_outside_out_dir(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    outside = _write(tmp_path / "outside" / "leaked.json", '{"leaked":true}\n')

    with pytest.raises(ValueError, match="under out_dir"):
        build_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g01",
            task_id="task-p1-g01",
            flow_kind="uns",
            profile="minimal",
            source_ref=_source_ref(),
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=outside,
                    artifact_kind="external_debug",
                    visibility="public",
                    producer="zephyr-ingest",
                )
            ],
        )


def test_required_missing_artifact_fails_before_manifest_is_written(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    with pytest.raises(FileNotFoundError, match="Required minimal artifact"):
        write_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g01",
            task_id="task-p1-g01",
            flow_kind="uns",
            profile="minimal",
            source_ref=_source_ref(),
            created_at_utc="2026-06-25T00:00:00Z",
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=out_dir / "flow_result.json",
                    artifact_kind="flow_result",
                    visibility="operator",
                    producer="zephyr-ingest",
                )
            ],
        )

    assert not (out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME).exists()


def test_helper_public_artifact_uses_non_absolute_path(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    elements = _write(out_dir / "elements.jsonl", '{"text":"hello"}\n')

    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-hf01",
        task_id="task-p1-hf01",
        flow_kind="uns",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=elements,
                artifact_kind="public_elements",
                visibility="public",
                producer="uns-stream",
            )
        ],
    )

    descriptor = manifest["artifacts"][0]
    assert descriptor["relative_path"] == "elements.jsonl"
    assert descriptor["path"] == "elements.jsonl"
    assert not Path(descriptor["path"]).is_absolute()


def test_helper_non_public_artifact_can_retain_absolute_path(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-hf01"}\n')

    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-hf01",
        task_id="task-p1-hf01",
        flow_kind="it",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=run_meta,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
            )
        ],
    )

    descriptor = manifest["artifacts"][0]
    assert descriptor["relative_path"] == "run_meta.json"
    assert descriptor["path"] == str(run_meta.resolve())
    assert Path(descriptor["path"]).is_absolute()

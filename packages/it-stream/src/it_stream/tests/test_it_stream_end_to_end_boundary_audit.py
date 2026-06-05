from __future__ import annotations

import copy
import hashlib
import io
import json
import tokenize
from pathlib import Path
from typing import TypedDict, cast

import pytest

from it_stream.projection import (
    ItProjectionArtifactResultV1,
    ItProjectionResultV1,
    build_it_projection_plan_v1,
    build_it_projection_ref_v1,
    build_it_projection_result_v1,
    write_it_projection_artifacts_v1,
)
from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.staging import ItStagingResultV1, write_it_read_result_staging_v1
from it_stream.structured_read_contracts import ItReadResultV1
from it_stream.sync_runtime import run_it_sync_from_process_result_v1
from it_stream.vector_handoff import (
    ItVectorHandoffArtifactResultV1,
    ItVectorHandoffResultV1,
    build_it_vector_handoff_plan_v1,
    build_it_vector_handoff_ref_v1,
    build_it_vector_handoff_result_v1,
    write_it_vector_handoff_artifacts_v1,
)

pytestmark = [pytest.mark.contract]


class BoundaryFinding(TypedDict):
    category: str
    path: str
    marker: str


class EndToEndChainResult(TypedDict):
    read_result: ItReadResultV1
    staging_result: ItStagingResultV1
    projection_result: ItProjectionResultV1
    projection_artifacts: ItProjectionArtifactResultV1
    handoff_result: ItVectorHandoffResultV1
    handoff_artifacts: ItVectorHandoffArtifactResultV1


_RUNTIME_FILES = (
    "service.py",
    "sync_runtime.py",
    "staging.py",
    "projection.py",
    "vector_handoff.py",
    "artifacts.py",
    "resume.py",
    "identity.py",
    "structured_sync_contracts.py",
    "structured_read_contracts.py",
    "sources/http_source.py",
)

_PARTITION_MARKERS = (
    "PartitionResult",
    "PartitionStrategy",
    "ZephyrElement",
    "partition_input_document",
)
_DESTINATION_RUNTIME_MARKERS = (
    "write_to_destination",
    "destination_client",
    "destination_write",
    "vector_destination_write",
    "hidden_destination_compensation",
)
_HIDDEN_EXECUTION_MARKERS = (
    "embedder",
    "vector_db",
    "vector_stager",
    "vector_destination",
    "upsert_vector",
    "write_vector",
    "vectorize",
)
_OCR_VLM_MODEL_PROVIDER_MARKERS = (
    "openai",
    "anthropic",
    "bedrock",
    "vertex",
    "model_provider",
    "paddleocr",
    "deepseek",
    "ocr",
    "vlm",
    "gpu",
    "cuda",
)
_FORBIDDEN_ARTIFACT_NAMES = {
    "elements.json",
    "normalized.txt",
    "embeddings.jsonl",
    "vectors.jsonl",
    "destination_write_result.json",
    "provider_response.json",
    "backend_response.json",
    "pipeline_result.json",
    "run_manifest.json",
}
_FORBIDDEN_PAYLOAD_KEYS = {
    "embeddings",
    "vectors",
    "provider_response",
    "destination_write_result",
    "backend_response",
    "pipeline_result",
    "run_manifest",
    "artifact_registry",
    "backend_request",
}
_HANDOFF_ITEM_REQUIRED_KEYS = {
    "handoff_ref",
    "item_id",
    "chunk_id",
    "text_document_id",
    "record_id",
    "text",
    "text_sha256",
}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[5]


def _it_stream_root() -> Path:
    return _repo_root() / "packages" / "it-stream" / "src" / "it_stream"


def _to_repo_path(path: Path) -> str:
    return path.relative_to(_repo_root()).as_posix()


def _iter_runtime_files() -> list[Path]:
    root = _it_stream_root()
    return [root / relative for relative in _RUNTIME_FILES]


def _source_without_comments_and_strings(source: str) -> str:
    tokens: list[str] = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in {tokenize.STRING, tokenize.COMMENT}:
            continue
        tokens.append(token.string)
    return " ".join(tokens)


def _find_forbidden_markers(
    *,
    category: str,
    markers: tuple[str, ...],
) -> list[BoundaryFinding]:
    findings: list[BoundaryFinding] = []
    for path in _iter_runtime_files():
        source = _source_without_comments_and_strings(path.read_text(encoding="utf-8")).lower()
        findings.extend(
            {
                "category": category,
                "path": _to_repo_path(path),
                "marker": marker,
            }
            for marker in markers
            if marker.lower() in source
        )
    return findings


def _build_safe_process_result() -> ItProcessResultV1:
    return ItProcessResultV1(
        filename="customers.json",
        sha256="e" * 64,
        size_bytes=256,
        backend="airbyte-message-json",
        stream="customers",
        records=[
            ItRecordV1(
                data={
                    "customer_id": "001",
                    "updated_at": "2026-06-01T00:00:00Z",
                    "name": "Ada",
                    "tier": "gold",
                },
                emitted_at="2026-06-01T00:00:00Z",
            ),
            ItRecordV1(
                data={
                    "customer_id": "002",
                    "updated_at": "2026-06-02T00:00:00Z",
                    "name": "Bob",
                    "tier": "silver",
                },
                emitted_at="2026-06-02T00:00:00Z",
            ),
        ],
        states=[],
        logs=[],
        warnings=[],
    )


def _run_end_to_end_chain(root: Path) -> EndToEndChainResult:
    read_result = run_it_sync_from_process_result_v1(
        result=_build_safe_process_result(),
        request_id="request_it_qa2_demo",
        connector_ref="connector_ref_it_qa2_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=1,
    )
    read_snapshot = copy.deepcopy(read_result)
    staging_result = write_it_read_result_staging_v1(
        read_result=read_result,
        staging_dir=root / "staging",
    )
    assert read_result == read_snapshot

    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="selected_fields_text",
        selected_fields=("customer_id", "name", "tier"),
    )
    projection_plan = build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="selected_fields_text",
        selected_fields=("customer_id", "name", "tier"),
    )
    projection_result = build_it_projection_result_v1(
        read_result=read_result,
        plan=projection_plan,
    )
    assert read_result == read_snapshot

    projection_snapshot = copy.deepcopy(projection_result)
    projection_artifacts = write_it_projection_artifacts_v1(
        projection_result=projection_result,
        projection_dir=root / "projection",
    )
    assert projection_result == projection_snapshot

    handoff_ref = build_it_vector_handoff_ref_v1(
        projection_result=projection_result,
        target_ref="target_ref_future_private_vector_runtime",
    )
    handoff_plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=projection_result["projection_ref"],
        target_ref="target_ref_future_private_vector_runtime",
    )
    handoff_result = build_it_vector_handoff_result_v1(
        projection_result=projection_result,
        plan=handoff_plan,
    )
    assert projection_result == projection_snapshot
    handoff_artifacts = write_it_vector_handoff_artifacts_v1(
        handoff_result=handoff_result,
        handoff_dir=root / "handoff",
    )

    return {
        "read_result": read_result,
        "staging_result": staging_result,
        "projection_result": projection_result,
        "projection_artifacts": projection_artifacts,
        "handoff_result": handoff_result,
        "handoff_artifacts": handoff_artifacts,
    }


def _walk_output_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_file())


def _json_file_payloads(root: Path) -> list[object]:
    payloads: list[object] = []
    for path in _walk_output_files(root):
        if path.suffix == ".json":
            payloads.append(json.loads(path.read_text(encoding="utf-8")))
            continue
        if path.suffix == ".jsonl":
            for line in path.read_text(encoding="utf-8").splitlines():
                payloads.append(json.loads(line))
    return payloads


def _assert_no_forbidden_artifacts(root: Path) -> None:
    output_names = {path.name for path in _walk_output_files(root)}
    forbidden = sorted(output_names.intersection(_FORBIDDEN_ARTIFACT_NAMES))

    assert forbidden == []


def _assert_no_forbidden_payload_keys(payload: object) -> None:
    if isinstance(payload, dict):
        for key, value in cast("dict[object, object]", payload).items():
            assert str(key) not in _FORBIDDEN_PAYLOAD_KEYS
            _assert_no_forbidden_payload_keys(value)
        return
    if isinstance(payload, list):
        for item in cast("list[object]", payload):
            _assert_no_forbidden_payload_keys(item)


def test_it_stream_end_to_end_chain_produces_expected_artifacts_without_destination_or_vector_outputs(  # noqa: E501
    tmp_path: Path,
) -> None:
    result = _run_end_to_end_chain(tmp_path)

    assert result["read_result"]["status"] == "success"
    assert result["staging_result"]["artifact_refs"]
    assert result["projection_result"]["text_documents"]
    assert result["projection_artifacts"]["artifact_refs"]
    assert result["handoff_result"]["items"]
    assert result["handoff_artifacts"]["artifact_refs"]
    assert (tmp_path / "staging" / result["staging_result"]["staging_ref"]).is_dir()
    assert (tmp_path / "projection" / result["projection_result"]["projection_ref"]).is_dir()
    assert (tmp_path / "handoff" / result["handoff_result"]["handoff_ref"]).is_dir()
    _assert_no_forbidden_artifacts(tmp_path)


def test_it_stream_end_to_end_handoff_items_are_deterministic_and_text_hash_only(
    tmp_path: Path,
) -> None:
    first = _run_end_to_end_chain(tmp_path / "first")
    second = _run_end_to_end_chain(tmp_path / "second")

    assert first["staging_result"]["staging_ref"] == second["staging_result"]["staging_ref"]
    assert (
        first["projection_result"]["projection_ref"]
        == second["projection_result"]["projection_ref"]
    )
    assert first["handoff_result"]["handoff_ref"] == second["handoff_result"]["handoff_ref"]
    assert (
        first["projection_result"]["text_documents"]
        == second["projection_result"]["text_documents"]
    )
    assert first["projection_result"]["chunks"] == second["projection_result"]["chunks"]
    assert first["handoff_result"]["items"] == second["handoff_result"]["items"]

    for item in first["handoff_result"]["items"]:
        assert _HANDOFF_ITEM_REQUIRED_KEYS.issubset(item)
        assert item["text_sha256"] == hashlib.sha256(item["text"].encode("utf-8")).hexdigest()
        assert set(item).isdisjoint(_FORBIDDEN_PAYLOAD_KEYS)


def test_it_stream_end_to_end_outputs_do_not_contain_forbidden_payload_keys(
    tmp_path: Path,
) -> None:
    _run_end_to_end_chain(tmp_path)

    for payload in _json_file_payloads(tmp_path):
        _assert_no_forbidden_payload_keys(payload)


def test_it_stream_end_to_end_runtime_does_not_mutate_prior_stage_objects(
    tmp_path: Path,
) -> None:
    read_result = run_it_sync_from_process_result_v1(
        result=_build_safe_process_result(),
        request_id="request_it_qa2_mutation_demo",
        connector_ref="connector_ref_it_qa2_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=1,
    )
    read_snapshot = copy.deepcopy(read_result)

    write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path / "staging")
    assert read_result == read_snapshot

    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="canonical_record_json",
    )
    projection_plan = build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="canonical_record_json",
    )
    projection_result = build_it_projection_result_v1(
        read_result=read_result,
        plan=projection_plan,
    )
    assert read_result == read_snapshot

    projection_snapshot = copy.deepcopy(projection_result)
    handoff_ref = build_it_vector_handoff_ref_v1(projection_result=projection_result)
    handoff_plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=projection_result["projection_ref"],
    )
    build_it_vector_handoff_result_v1(projection_result=projection_result, plan=handoff_plan)
    assert projection_result == projection_snapshot


def test_it_stream_static_boundary_has_no_partition_or_destination_runtime_markers() -> None:
    assert _find_forbidden_markers(category="partition_boundary", markers=_PARTITION_MARKERS) == []
    assert (
        _find_forbidden_markers(
            category="destination_runtime",
            markers=_DESTINATION_RUNTIME_MARKERS,
        )
        == []
    )


def test_it_stream_static_boundary_has_no_hidden_embed_or_vector_execution_markers() -> None:
    assert (
        _find_forbidden_markers(
            category="hidden_embed_vector_execution",
            markers=_HIDDEN_EXECUTION_MARKERS,
        )
        == []
    )


def test_it_stream_static_boundary_has_no_ocr_vlm_model_provider_runtime_markers() -> None:
    assert (
        _find_forbidden_markers(
            category="ocr_vlm_model_provider",
            markers=_OCR_VLM_MODEL_PROVIDER_MARKERS,
        )
        == []
    )


def test_it_stream_static_boundary_scans_required_files() -> None:
    scanned = {_to_repo_path(path) for path in _iter_runtime_files()}

    for relative_path in _RUNTIME_FILES:
        assert f"packages/it-stream/src/it_stream/{relative_path}" in scanned
    assert all(path.is_file() for path in _iter_runtime_files())

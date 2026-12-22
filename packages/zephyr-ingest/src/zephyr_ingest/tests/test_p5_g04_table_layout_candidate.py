from __future__ import annotations

import json
import os
from collections.abc import Callable, ItemsView, Mapping
from inspect import signature
from pathlib import Path
from types import MappingProxyType
from typing import cast

import pytest

import zephyr_ingest._internal.p5_mineru_candidate as mineru_gate
import zephyr_ingest._internal.p5_table_layout_candidate as table_layout_gate
from uns_stream.mineru_candidate import (
    MINERU_APPROVED_MODEL_TREE_SHA256,
    MineruCandidateBlock,
    MineruInvocationResult,
    MineruRuntimeProfile,
)
from uns_stream.table_layout_candidate import (
    MINERU_TABLE_LAYOUT_PROVIDER_ID,
    ProviderLayoutBlockV1,
    ProviderStructuredTableV1,
    ProviderTableCellV1,
    TableLayoutCandidateLimits,
    build_table_layout_candidate_v1,
)
from zephyr_ingest._internal.p5_mineru_candidate import (
    P5MineruRequest,
    enabled_p5_mineru_gate_config_v1,
    run_p5_mineru_candidate_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
    P5ProviderGateValidationError,
    to_json_safe_p5_provider_payload_v1,
)
from zephyr_ingest._internal.p5_table_layout_candidate import (
    P5TableLayoutRequest,
    default_p5_table_layout_gate_config_v1,
    enabled_p5_table_layout_gate_config_v1,
    run_p5_table_layout_from_mineru_result_v1,
    table_layout_request_from_p5_mineru_result_v1,
    validate_p5_table_layout_public_projection_v1,
    write_p5_table_layout_artifacts_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]


class _SerializationDriftDict(dict[str, object]):
    pass


def _serialization_drift_items(_value: object) -> ItemsView[str, object]:
    leaked: dict[str, object] = {"secret": "leaked"}
    return leaked.items()


setattr(_SerializationDriftDict, "items", _serialization_drift_items)


class _ListSubclass(list[object]):
    pass


def _runtime_profile() -> MineruRuntimeProfile:
    return MineruRuntimeProfile(
        provider_version="3.4.0",
        inference_engine="lmdeploy",
        inference_engine_version="0.11.1",
        torch_version="2.8.0+cu128",
        torchvision_version="0.23.0+cu128",
        torch_cuda_build_version="12.8",
        cuda_toolkit_version="11.8.0",
        cuda_runtime_operational=True,
        cuda_device_count=1,
        cuda_device_index=0,
        cuda_device_name="selected-device",
        cuda_device_capability=(8, 9),
    )


def _invocation(*, dangerous: bool = False, text_multiplier: int = 1) -> MineruInvocationResult:
    table_text = (
        '<script onload="steal()"> =SUM(A1:A2) token=private' if dangerous else "Item | Amount"
    )
    table_text *= text_multiplier
    return MineruInvocationResult(
        blocks=(
            MineruCandidateBlock(0, 0, "title", "Quarterly results", (20, 20, 980, 90)),
            MineruCandidateBlock(1, 0, "table", table_text, (20, 120, 980, 700)),
            MineruCandidateBlock(2, 1, "paragraph", "Notes", (20, 20, 980, 200)),
        ),
        page_count=2,
        raw_output_sha256="b" * 64,
        provider_version="3.4.0",
        runtime_profile=_runtime_profile(),
    )


def _mineru_request() -> P5MineruRequest:
    return P5MineruRequest(
        request_id="req-selected-document",
        document_bytes=b"%PDF-g04-fixture",
        media_type="application/pdf",
        source_ref="source:selected-document",
        artifact_ref="artifact:selected-document",
        task_ref="task:p5-g04",
        start_page=0,
        end_page_exclusive=2,
    )


def _g03_result(
    *,
    request: P5MineruRequest | None = None,
    invocation: MineruInvocationResult | None = None,
) -> P5ProviderGateResult:
    build_result = cast(
        "Callable[..., P5ProviderGateResult]",
        getattr(mineru_gate, "_build_result"),
    )
    return build_result(
        config=enabled_p5_mineru_gate_config_v1(),
        request=request or _mineru_request(),
        invocation=invocation or _invocation(),
        config_sha256="c" * 64,
        model_tree_sha256=MINERU_APPROVED_MODEL_TREE_SHA256,
    )


def _request() -> P5TableLayoutRequest:
    mineru_request = _mineru_request()
    return table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=_g03_result(request=mineru_request),
    )


def _run(
    *,
    dangerous: bool = False,
    config_max_chars: int = 8_000_000,
    text_multiplier: int = 1,
) -> P5ProviderGateResult:
    mineru_request = _mineru_request()
    return run_p5_table_layout_from_mineru_result_v1(
        config=enabled_p5_table_layout_gate_config_v1(
            max_result_payload_chars=config_max_chars,
        ),
        mineru_request=mineru_request,
        mineru_result=_g03_result(
            request=mineru_request,
            invocation=_invocation(
                dangerous=dangerous,
                text_multiplier=text_multiplier,
            ),
        ),
    )


def _detached(result: P5ProviderGateResult) -> P5ProviderGateResult:
    return P5ProviderGateResult(
        candidate_payload=to_json_safe_p5_provider_payload_v1(result.candidate_payload),
        evidence_payload=to_json_safe_p5_provider_payload_v1(result.evidence_payload),
        public_projection=to_json_safe_p5_provider_payload_v1(result.public_projection),
        receipt_payload=to_json_safe_p5_provider_payload_v1(result.receipt_payload),
    )


def _skip_result_binding(
    *,
    request: P5TableLayoutRequest,
    result: P5ProviderGateResult,
) -> None:
    del request, result


def _forged_structured_mineru_candidate() -> tuple[P5TableLayoutRequest, Mapping[str, object]]:
    request = _request()
    provider_evidence_sha256 = "b" * 64
    candidate = build_table_layout_candidate_v1(
        provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
        provider_candidate_ref=request.provider_candidate_ref,
        provider_evidence_sha256=provider_evidence_sha256,
        source_ref=request.source_ref,
        artifact_ref=request.artifact_ref,
        blocks=(
            ProviderLayoutBlockV1(
                block_index=0,
                page_index=0,
                block_kind="table",
                text="UPSTREAM TEXT",
                bbox=(0.0, 0.0, 10.0, 10.0),
            ),
        ),
        structured_tables=(
            ProviderStructuredTableV1(
                provider_id=MINERU_TABLE_LAYOUT_PROVIDER_ID,
                provider_candidate_ref=request.provider_candidate_ref,
                provider_evidence_sha256=provider_evidence_sha256,
                source_block_index=0,
                cells=(
                    ProviderTableCellV1(
                        row_index=0,
                        column_index=0,
                        row_span=1,
                        column_span=1,
                        text="FORGED STRUCTURE",
                    ),
                ),
            ),
        ),
    )
    return request, candidate


def _mutate_evidence_count_to_bool(result: P5ProviderGateResult) -> None:
    evidence = cast("dict[str, object]", result.evidence_payload)
    counts = cast("dict[str, object]", evidence["counts"])
    counts["table_count"] = True


def _mutate_public_fixed_bool_to_int(result: P5ProviderGateResult) -> None:
    public = cast("dict[str, object]", result.public_projection)
    public["private_material_omitted"] = 1


def _mutate_receipt_bool_to_int(result: P5ProviderGateResult) -> None:
    receipt = cast("dict[str, object]", result.receipt_payload)
    receipt["structured_cells_present"] = 0


def test_gate_is_disabled_by_default() -> None:
    with pytest.raises(P5ProviderGateBlockedError, match="disabled by default"):
        run_p5_table_layout_from_mineru_result_v1(
            config=default_p5_table_layout_gate_config_v1(),
            mineru_request=_mineru_request(),
            mineru_result=_g03_result(),
        )


def test_selected_mineru_evidence_builds_text_only_layout_and_table_candidates() -> None:
    result = _run()
    candidate = result.candidate_payload
    evidence = result.evidence_payload

    assert candidate["truth_status"] == "candidate_not_truth"
    assert candidate["source_ref"] == "source:selected-document"
    assert candidate["artifact_ref"] == "artifact:selected-document"
    assert candidate["provider_candidate_ref"] == _request().provider_candidate_ref
    counts = cast("dict[str, int]", candidate["counts"])
    assert counts == {
        "page_count": 2,
        "region_count": 3,
        "table_count": 1,
        "structured_table_count": 0,
        "text_only_table_count": 1,
        "cell_count": 0,
        "total_text_chars": 35,
    }
    orders = cast("list[dict[str, object]]", candidate["reading_order_candidates"])
    assert [order["page_ref"] for order in orders] == ["page:0", "page:1"]
    matrix = cast("list[dict[str, object]]", evidence["provider_matrix"])
    assert [row["status"] for row in matrix] == [
        "selected_candidate_adapter",
        "dependency_gated_not_configured",
        "dependency_gated_not_configured",
    ]


def test_public_projection_is_closed_and_excludes_malicious_candidate_content() -> None:
    result = _run(dangerous=True)
    public = result.public_projection
    serialized = json.dumps(public, sort_keys=True)

    validate_p5_table_layout_public_projection_v1(public)
    assert public["risk_markers_present"] is True
    assert public["public_output_available"] is False
    assert public["private_material_omitted"] is True
    for forbidden in (
        "script",
        "onerror",
        "=1+1",
        "token=private",
        "source:selected-document",
        "artifact:selected-document",
        "element:table-1",
        "bbox",
        "cells",
        "text",
        "html",
    ):
        assert forbidden.lower() not in serialized.lower()


def test_text_only_mineru_table_is_honest_about_missing_structure() -> None:
    result = _run()
    tables = cast("list[dict[str, object]]", result.candidate_payload["table_candidates"])
    receipt = result.receipt_payload

    assert tables[0]["structure_status"] == "text_only_unverified"
    assert tables[0]["cells"] == []
    assert receipt["structured_cell_input_allowed"] is False
    assert receipt["structured_cells_present"] is False
    assert receipt["provider_execution_performed"] is False
    assert receipt["DocTree_reconciliation_performed"] is False


def test_real_g03_result_boundary_composes_into_g04_without_invocation_bypass() -> None:
    mineru_request = _mineru_request()
    mineru_result = _g03_result()
    derived_request = table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    result = run_p5_table_layout_from_mineru_result_v1(
        config=enabled_p5_table_layout_gate_config_v1(),
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )

    assert derived_request.source_ref == mineru_request.source_ref
    assert derived_request.input_sha256 == mineru_result.candidate_payload["input_sha256"]
    assert derived_request.provider_candidate_ref == mineru_result.candidate_payload["candidate_id"]
    assert (
        result.candidate_payload["provider_candidate_ref"] == derived_request.provider_candidate_ref
    )
    assert (
        result.evidence_payload["provider_evidence_sha256"]
        == (mineru_result.evidence_payload["raw_output_sha256"])
    )
    assert result.candidate_payload["element_ref_status"] == "not_available"


def test_mineru_composition_api_has_no_unbound_structure_or_element_injection() -> None:
    parameters = signature(run_p5_table_layout_from_mineru_result_v1).parameters

    assert "structured_tables" not in parameters
    assert "element_refs_by_block" not in parameters


def test_g04_rejects_mutated_g03_planes_before_conversion() -> None:
    mineru_result = _detached(_g03_result())
    evidence = cast("dict[str, object]", mineru_result.evidence_payload)
    evidence["raw_output_sha256"] = "0" * 64

    with pytest.raises(P5ProviderGateValidationError):
        run_p5_table_layout_from_mineru_result_v1(
            config=enabled_p5_table_layout_gate_config_v1(),
            mineru_request=_mineru_request(),
            mineru_result=mineru_result,
        )


def test_writer_registers_all_planes_with_separated_visibility(tmp_path: Path) -> None:
    out_dir = tmp_path / "g04"
    written = write_p5_table_layout_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g04",
        task_id="task-p5-g04",
        request=_request(),
        result=_run(dangerous=True),
    )

    assert written.unregistered_output_paths == ()
    assert {path.name for path in out_dir.iterdir()} == {
        "artifact_manifest.json",
        "p5_table_layout_candidate.json",
        "p5_table_layout_evidence.json",
        "p5_table_layout_public_projection.json",
        "p5_table_layout_receipt.json",
    }
    descriptors = {
        item["artifact_kind"]: item
        for item in cast("list[dict[str, object]]", written.manifest["artifacts"])
    }
    assert descriptors["p5_table_layout_candidate"]["visibility"] == "evidence"
    assert descriptors["p5_table_layout_evidence"]["visibility"] == "internal"
    assert descriptors["p5_table_layout_public_safe_projection"]["visibility"] == "operator"
    assert descriptors["p5_table_layout_receipt"]["visibility"] == "evidence"
    assert written.manifest["source_ref"]["source_id"] == "source:selected-document"
    metadata_value = written.manifest.get("metadata")
    assert isinstance(metadata_value, dict)
    metadata = cast("dict[str, object]", metadata_value)
    assert metadata["candidate_only"] is True
    assert metadata["direct_public_output"] is False
    assert metadata["DocTree_reconciliation"] is False


def test_repeated_payload_and_artifact_writes_are_deterministic(tmp_path: Path) -> None:
    first = _run(dangerous=True)
    second = _run(dangerous=True)
    assert first == second

    first_write = write_p5_table_layout_artifacts_v1(
        out_dir=tmp_path / "first",
        run_id="run-p5-g04",
        task_id="task-p5-g04",
        request=_request(),
        result=first,
    )
    second_write = write_p5_table_layout_artifacts_v1(
        out_dir=tmp_path / "second",
        run_id="run-p5-g04",
        task_id="task-p5-g04",
        request=_request(),
        result=second,
    )
    first_files = {
        path.name: path.read_bytes()
        for path in first_write.out_dir.iterdir()
        if path.name != "artifact_manifest.json"
    }
    second_files = {
        path.name: path.read_bytes()
        for path in second_write.out_dir.iterdir()
        if path.name != "artifact_manifest.json"
    }
    assert first_files == second_files
    first_descriptors = [
        {key: value for key, value in descriptor.items() if key != "path"}
        for descriptor in cast("list[dict[str, object]]", first_write.manifest["artifacts"])
    ]
    second_descriptors = [
        {key: value for key, value in descriptor.items() if key != "path"}
        for descriptor in cast("list[dict[str, object]]", second_write.manifest["artifacts"])
    ]
    assert first_descriptors == second_descriptors


def test_writer_rejects_cross_plane_mutation_before_creating_output(tmp_path: Path) -> None:
    result = _detached(_run())
    evidence = cast("dict[str, object]", result.evidence_payload)
    evidence["source_ref"] = "source:other"
    out_dir = tmp_path / "must-not-exist"

    with pytest.raises(P5ProviderGateValidationError, match="evidence binding"):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=_request(),
            result=result,
        )
    assert not out_dir.exists()


def test_result_and_writer_reject_self_consistent_structured_mineru_payload(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, candidate = _forged_structured_mineru_candidate()
    build_result = cast(
        "Callable[..., P5ProviderGateResult]",
        getattr(table_layout_gate, "_build_gate_result"),
    )
    build_arguments: dict[str, object] = {
        "config": enabled_p5_table_layout_gate_config_v1(),
        "request": request,
        "candidate": candidate,
        "provider_evidence_sha256": "b" * 64,
    }

    with pytest.raises(P5ProviderGateValidationError, match="must remain text-only"):
        build_result(**build_arguments)

    with monkeypatch.context() as context:
        context.setattr(table_layout_gate, "_validate_result_binding", _skip_result_binding)
        forged_result = build_result(**build_arguments)

    out_dir = tmp_path / "forged-structured"
    with pytest.raises(P5ProviderGateValidationError, match="must remain text-only"):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=request,
            result=forged_result,
        )
    assert not out_dir.exists()


def test_writer_rejects_cross_plane_json_scalar_type_confusion(tmp_path: Path) -> None:
    cases: tuple[
        tuple[Callable[[P5ProviderGateResult], None], str],
        ...,
    ] = (
        (_mutate_evidence_count_to_bool, "evidence binding"),
        (_mutate_public_fixed_bool_to_int, "public projection"),
        (_mutate_receipt_bool_to_int, "receipt binding"),
    )
    for index, (mutator, expected_error) in enumerate(cases):
        result = _detached(_run())
        mutator(result)
        out_dir = tmp_path / f"type-confusion-{index}"

        with pytest.raises(P5ProviderGateValidationError, match=expected_error):
            write_p5_table_layout_artifacts_v1(
                out_dir=out_dir,
                run_id="run-p5-g04",
                task_id="task-p5-g04",
                request=_request(),
                result=result,
            )
        assert not out_dir.exists()


def test_writer_rejects_non_json_mapping_containers_before_output(tmp_path: Path) -> None:
    base = _detached(_run())
    evidence_with_nested_proxy = dict(base.evidence_payload)
    evidence_with_nested_proxy["counts"] = MappingProxyType(
        dict(cast("Mapping[str, object]", base.evidence_payload["counts"]))
    )
    cases = (
        P5ProviderGateResult(
            candidate_payload=MappingProxyType(dict(base.candidate_payload)),
            evidence_payload=base.evidence_payload,
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=MappingProxyType(dict(base.evidence_payload)),
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=evidence_with_nested_proxy,
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=base.evidence_payload,
            public_projection=MappingProxyType(dict(base.public_projection)),
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=base.evidence_payload,
            public_projection=base.public_projection,
            receipt_payload=MappingProxyType(dict(base.receipt_payload)),
        ),
    )
    for index, result in enumerate(cases):
        out_dir = tmp_path / f"non-json-mapping-{index}"
        with pytest.raises(P5ProviderGateValidationError):
            write_p5_table_layout_artifacts_v1(
                out_dir=out_dir,
                run_id="run-p5-g04",
                task_id="task-p5-g04",
                request=_request(),
                result=result,
            )
        assert not out_dir.exists()


def test_writer_rejects_behavior_overridable_container_subclasses_before_output(
    tmp_path: Path,
) -> None:
    base = _detached(_run())
    evidence_with_list_subclass = dict(base.evidence_payload)
    evidence_with_list_subclass["provider_matrix"] = _ListSubclass(
        cast("list[object]", base.evidence_payload["provider_matrix"])
    )
    cases = (
        P5ProviderGateResult(
            candidate_payload=_SerializationDriftDict(dict(base.candidate_payload)),
            evidence_payload=base.evidence_payload,
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=_SerializationDriftDict(dict(base.evidence_payload)),
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=evidence_with_list_subclass,
            public_projection=base.public_projection,
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=base.evidence_payload,
            public_projection=_SerializationDriftDict(dict(base.public_projection)),
            receipt_payload=base.receipt_payload,
        ),
        P5ProviderGateResult(
            candidate_payload=base.candidate_payload,
            evidence_payload=base.evidence_payload,
            public_projection=base.public_projection,
            receipt_payload=_SerializationDriftDict(dict(base.receipt_payload)),
        ),
    )
    for index, result in enumerate(cases):
        out_dir = tmp_path / f"overridable-container-{index}"
        with pytest.raises(P5ProviderGateValidationError):
            write_p5_table_layout_artifacts_v1(
                out_dir=out_dir,
                run_id="run-p5-g04",
                task_id="task-p5-g04",
                request=_request(),
                result=result,
            )
        assert not out_dir.exists()


def test_writer_preencodes_every_plane_before_creating_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    encode_json = cast("Callable[..., str]", getattr(table_layout_gate, "_encode_json"))

    with pytest.raises(P5ProviderGateValidationError, match="not JSON serializable"):
        encode_json(
            MappingProxyType(dict(_run().evidence_payload)),
            plane_name="evidence",
        )

    def _fail_receipt_encoding(
        payload: Mapping[str, object],
        *,
        plane_name: str,
    ) -> str:
        if plane_name == "receipt":
            raise P5ProviderGateValidationError("injected receipt serialization failure")
        return encode_json(payload, plane_name=plane_name)

    monkeypatch.setattr(table_layout_gate, "_encode_json", _fail_receipt_encoding)
    out_dir = tmp_path / "receipt-serialization-failure"
    with pytest.raises(P5ProviderGateValidationError, match="injected receipt"):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=_request(),
            result=_run(),
        )
    assert not out_dir.exists()


def test_writer_revalidates_encoded_snapshot_after_source_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base = _detached(_run())
    evidence = dict(base.evidence_payload)
    result = P5ProviderGateResult(
        candidate_payload=base.candidate_payload,
        evidence_payload=evidence,
        public_projection=base.public_projection,
        receipt_payload=base.receipt_payload,
    )
    encode_json = cast("Callable[..., str]", getattr(table_layout_gate, "_encode_json"))

    def _mutate_before_evidence_snapshot(
        payload: Mapping[str, object],
        *,
        plane_name: str,
    ) -> str:
        encoded = encode_json(payload, plane_name=plane_name)
        if plane_name == "candidate":
            evidence["visibility"] = "public"
        return encoded

    monkeypatch.setattr(table_layout_gate, "_encode_json", _mutate_before_evidence_snapshot)
    out_dir = tmp_path / "mutated-before-evidence-snapshot"
    with pytest.raises(P5ProviderGateValidationError, match="evidence binding"):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=_request(),
            result=result,
        )
    assert not out_dir.exists()


def test_writer_persists_validated_snapshot_instead_of_late_source_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base = _detached(_run())
    evidence = dict(base.evidence_payload)
    result = P5ProviderGateResult(
        candidate_payload=base.candidate_payload,
        evidence_payload=evidence,
        public_projection=base.public_projection,
        receipt_payload=base.receipt_payload,
    )
    encode_json = cast("Callable[..., str]", getattr(table_layout_gate, "_encode_json"))

    def _mutate_after_evidence_snapshot(
        payload: Mapping[str, object],
        *,
        plane_name: str,
    ) -> str:
        encoded = encode_json(payload, plane_name=plane_name)
        if plane_name == "evidence":
            evidence["visibility"] = "public"
        return encoded

    monkeypatch.setattr(table_layout_gate, "_encode_json", _mutate_after_evidence_snapshot)
    written = write_p5_table_layout_artifacts_v1(
        out_dir=tmp_path / "mutated-after-evidence-snapshot",
        run_id="run-p5-g04",
        task_id="task-p5-g04",
        request=_request(),
        result=result,
    )
    persisted = json.loads(written.evidence_path.read_text(encoding="utf-8"))
    assert evidence["visibility"] == "public"
    assert persisted["visibility"] == "internal"
    assert written.unregistered_output_paths == ()


@pytest.mark.parametrize(
    ("run_id", "task_id"),
    [("", "task-p5-g04"), ("run-p5-g04", ""), ("run-\ud800", "task-p5-g04")],
)
def test_writer_validates_manifest_identity_before_creating_output(
    tmp_path: Path,
    run_id: str,
    task_id: str,
) -> None:
    out_dir = tmp_path / "invalid-manifest-identity"
    with pytest.raises(P5ProviderGateValidationError):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            request=_request(),
            result=_run(),
        )
    assert not out_dir.exists()


def test_writer_rejects_existing_output_contamination(tmp_path: Path) -> None:
    out_dir = tmp_path / "contaminated"
    out_dir.mkdir()
    unexpected = out_dir / "provider_response.json"
    unexpected.write_text("{}", encoding="utf-8")

    with pytest.raises(P5ProviderGateExecutionError, match="not empty"):
        write_p5_table_layout_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=_request(),
            result=_run(),
        )
    assert {path.name for path in out_dir.iterdir()} == {"provider_response.json"}


def test_request_and_result_caps_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(P5ProviderGateValidationError, match="source_ref"):
        write_p5_table_layout_artifacts_v1(
            out_dir=tmp_path / "invalid-request",
            run_id="run-p5-g04",
            task_id="task-p5-g04",
            request=P5TableLayoutRequest(
                source_ref="C:/secret/document.pdf",
                artifact_ref="artifact:selected-document",
                input_sha256="a" * 64,
                provider_candidate_ref="p5g03-candidate-" + "1" * 32,
                task_ref="task:p5-g04",
            ),
            result=_run(),
        )

    with pytest.raises(P5ProviderGateValidationError, match="limits"):
        run_p5_table_layout_from_mineru_result_v1(
            config=enabled_p5_table_layout_gate_config_v1(
                limits=TableLayoutCandidateLimits(max_pages=0)
            ),
            mineru_request=_mineru_request(),
            mineru_result=_g03_result(),
        )

    with pytest.raises(P5ProviderGateValidationError, match="max_result_payload_chars"):
        _run(config_max_chars=4096, text_multiplier=500)


def test_no_model_network_gpu_public_or_doctree_authority_is_added() -> None:
    result = _run()
    receipt = result.receipt_payload
    candidate_blob = json.dumps(result.candidate_payload, sort_keys=True)

    assert receipt["model_download_authority_granted"] is False
    assert receipt["network_authority_granted"] is False
    assert receipt["gpu_authority_granted"] is False
    assert receipt["public_output_written"] is False
    assert receipt["DocTree_reconciliation_performed"] is False
    assert "DocTree_truth_not_claimed" in candidate_blob
    assert "PublicElementV1_replacement_not_claimed" in candidate_blob


def _minimal_table_pdf() -> bytes:
    stream = (
        b"0.5 w\n72 700 m 500 700 l S\n72 660 m 500 660 l S\n"
        b"72 620 m 500 620 l S\n72 580 m 500 580 l S\n"
        b"72 580 m 72 700 l S\n240 580 m 240 700 l S\n500 580 m 500 700 l S\n"
        b"BT /F1 14 Tf 82 680 Td (Item) Tj 180 0 Td (Amount) Tj "
        b"-180 -40 Td (A) Tj 180 0 Td (100) Tj "
        b"-180 -40 Td (B) Tj 180 0 Td (200) Tj ET"
    )
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        (
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>"
        ),
        b"<< /Length "
        + str(len(stream)).encode("ascii")
        + b" >>\nstream\n"
        + stream
        + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    document = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, value in enumerate(objects, start=1):
        offsets.append(len(document))
        document.extend(f"{index} 0 obj\n".encode("ascii"))
        document.extend(value)
        document.extend(b"\nendobj\n")
    xref = len(document)
    document.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    document.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        document.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    document.extend(
        (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n").encode(
            "ascii"
        )
    )
    return bytes(document)


def test_real_mineru_table_layout_conversion_when_external_runtime_is_enabled(
    tmp_path: Path,
) -> None:
    if os.environ.get("ZEPHYR_MINERU_REAL_TEST") != "1":
        pytest.skip("real G03->G04 fixture requires explicit external runtime opt-in")
    required = {
        "runtime_python": os.environ.get("ZEPHYR_MINERU_RUNTIME_PYTHON"),
        "cuda_toolkit_root": os.environ.get("ZEPHYR_MINERU_CUDA_TOOLKIT_ROOT"),
        "config_path": os.environ.get("ZEPHYR_MINERU_CONFIG_PATH"),
        "model_root": os.environ.get("ZEPHYR_MINERU_MODEL_ROOT"),
        "temp_root": os.environ.get("ZEPHYR_MINERU_TEMP_ROOT"),
    }
    if any(value is None for value in required.values()):
        pytest.fail("all explicit ZEPHYR_MINERU external runtime paths are required")
    mineru_request = P5MineruRequest(
        request_id="req-g04-real-table",
        document_bytes=_minimal_table_pdf(),
        media_type="application/pdf",
        source_ref="source:g04-real-table",
        artifact_ref="artifact:g04-real-table",
        task_ref="task:g04-real-table",
        start_page=0,
        end_page_exclusive=1,
    )
    mineru_result = run_p5_mineru_candidate_v1(
        config=enabled_p5_mineru_gate_config_v1(
            runtime_python=Path(cast("str", required["runtime_python"])),
            cuda_toolkit_root=Path(cast("str", required["cuda_toolkit_root"])),
            config_path=Path(cast("str", required["config_path"])),
            model_root=Path(cast("str", required["model_root"])),
            temp_root=Path(cast("str", required["temp_root"])),
            timeout_ms=900_000,
            max_pages=1,
            max_blocks=512,
            max_text_chars=100_000,
            max_result_payload_chars=1_000_000,
        ),
        request=mineru_request,
    )
    result = run_p5_table_layout_from_mineru_result_v1(
        config=enabled_p5_table_layout_gate_config_v1(),
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    counts = cast("Mapping[str, object]", result.candidate_payload["counts"])
    assert cast("int", counts["region_count"]) > 0
    assert cast("int", counts["table_count"]) > 0
    tables = cast("list[dict[str, object]]", result.candidate_payload["table_candidates"])
    assert {table["structure_status"] for table in tables} == {"text_only_unverified"}
    assert all(table["cells"] == [] for table in tables)
    assert result.candidate_payload["element_ref_status"] == "not_available"
    request = table_layout_request_from_p5_mineru_result_v1(
        mineru_request=mineru_request,
        mineru_result=mineru_result,
    )
    written = write_p5_table_layout_artifacts_v1(
        out_dir=tmp_path / "g04-real",
        run_id="run-g04-real-table",
        task_id="task-g04-real-table",
        request=request,
        result=result,
    )
    assert written.unregistered_output_paths == ()

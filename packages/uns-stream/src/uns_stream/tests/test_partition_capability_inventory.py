from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import pytest

from uns_stream.partition.api import partition_api
from uns_stream.partition.audio import partition_audio
from uns_stream.partition.auto import partition as auto_partition
from uns_stream.partition.html import partition_html
from uns_stream.partition_capability_inventory import (
    CAPABILITY_STATUS_VALUES_V1,
    P2_G01_NONCLAIMS_V1,
    PartitionCapabilityInventoryValidationError,
    partition_capability_by_kind_v1,
    partition_capability_inventory_payload_v1,
    partition_capability_inventory_v1,
    validate_partition_capability_inventory_payload_v1,
)
from zephyr_core import ErrorCode, PartitionStrategy, ZephyrElement, ZephyrError

pytestmark = [pytest.mark.contract, pytest.mark.uns]


class DummyBackend:
    name = "dummy"
    backend = "test"
    version = "0.0.0"

    def partition_elements(
        self,
        *,
        filename: str,
        kind: str,
        strategy: PartitionStrategy,
        unique_element_ids: bool = True,
        **kwargs: Any,
    ) -> list[ZephyrElement]:
        return [
            ZephyrElement(
                element_id="fixture-1",
                type="Title",
                text=f"kind={kind}|strategy={strategy}",
                metadata={"filename": filename},
            )
        ]


def _capability_status_by_kind() -> dict[str, str]:
    return {
        capability.partition_kind: capability.status
        for capability in partition_capability_inventory_v1()
    }


def test_inventory_payload_is_deterministic_json_safe_and_valid() -> None:
    payload = partition_capability_inventory_payload_v1()
    validated = validate_partition_capability_inventory_payload_v1(payload)

    assert validated == payload
    assert payload["schema_version"] == 1
    assert payload["inventory_kind"] == "uns_partition_capability_inventory"
    assert json.loads(json.dumps(payload, sort_keys=True)) == payload
    assert list(P2_G01_NONCLAIMS_V1) == payload["nonclaims"]


def test_inventory_statuses_are_closed_and_cover_required_p2g01_classes() -> None:
    statuses = _capability_status_by_kind()

    assert set(statuses.values()).issubset(CAPABILITY_STATUS_VALUES_V1)
    assert set(statuses.values()) == {
        "behavior_proven",
        "thin_wrapper",
        "dependency_gated",
        "explicit_stub",
        "unsupported",
    }
    assert statuses["text"] == "behavior_proven"
    assert statuses["markdown"] == "behavior_proven"
    assert statuses["html"] == "thin_wrapper"
    assert statuses["pdf"] == "dependency_gated"
    assert statuses["docx"] == "dependency_gated"
    assert statuses["xlsx"] == "dependency_gated"
    assert statuses["pptx"] == "dependency_gated"
    assert statuses["api"] == "explicit_stub"
    assert statuses["audio"] == "explicit_stub"
    assert statuses["unsupported_extension"] == "unsupported"


def test_text_and_markdown_behavior_proven_rows_point_to_public_element_bridge() -> None:
    for partition_kind in ("text", "markdown"):
        capability = partition_capability_by_kind_v1(partition_kind)

        assert capability.status == "behavior_proven"
        assert capability.evidence_level == "local_behavior_fixture"
        assert "FilePartitionResultV1" in capability.output_contracts
        assert "PublicElementV1_jsonl_bridge" in capability.output_contracts
        assert capability.parser_quality_claim == "not_claimed"


def test_html_selected_fixture_remains_thin_wrapper(tmp_path: Path) -> None:
    source_path = tmp_path / "selected.html"
    source_path.write_text("<h1>Title</h1><p>Body</p>", encoding="utf-8")

    result = partition_html(filename=str(source_path), backend=DummyBackend())
    capability = partition_capability_by_kind_v1("html")

    assert result.elements[0].text == "kind=html|strategy=auto"
    assert capability.status == "thin_wrapper"
    assert capability.evidence_level == "wrapper_callable_fixture"
    assert capability.parser_quality_claim == "not_claimed"
    assert capability.ocr_vlm_provider_runtime == "not_claimed"


def test_dependency_gated_rows_do_not_claim_parser_quality() -> None:
    for partition_kind, expected_extra in (
        ("pdf", "pdf"),
        ("docx", "docx"),
        ("xlsx", "xlsx"),
        ("pptx", "pptx"),
        ("image", "image"),
    ):
        capability = partition_capability_by_kind_v1(partition_kind)

        assert capability.status == "dependency_gated"
        assert expected_extra in capability.dependency_extras
        assert capability.parser_quality_claim == "not_claimed"
        assert capability.ocr_vlm_provider_runtime == "not_claimed"
        assert capability.not_supported_reason is not None


def test_explicit_stub_rows_remain_not_implemented() -> None:
    capability = partition_capability_by_kind_v1("api")
    assert capability.status == "explicit_stub"

    with pytest.raises(NotImplementedError):
        partition_api()
    with pytest.raises(NotImplementedError):
        partition_audio()


def test_unsupported_extension_remains_explicitly_unsupported(tmp_path: Path) -> None:
    source_path = tmp_path / "sample.unsupported"
    source_path.write_text("unsupported", encoding="utf-8")

    capability = partition_capability_by_kind_v1("unsupported_extension")
    with pytest.raises(ZephyrError) as exc_info:
        auto_partition(filename=str(source_path), backend=DummyBackend())

    assert exc_info.value.code == ErrorCode.UNS_UNSUPPORTED_TYPE
    assert capability.status == "unsupported"
    assert capability.evidence_level == "unsupported_extension_rejection"


def test_inventory_rejects_unknown_status_and_positive_claims() -> None:
    payload = partition_capability_inventory_payload_v1()
    mutated = dict(payload)
    raw_capabilities = payload["capabilities"]
    assert isinstance(raw_capabilities, list)
    capabilities = list(cast("list[object]", raw_capabilities))
    first_payload = capabilities[0]
    assert isinstance(first_payload, Mapping)
    first = dict(cast("Mapping[str, object]", first_payload))
    first["status"] = "full_support"
    capabilities[0] = first
    mutated["capabilities"] = capabilities

    with pytest.raises(PartitionCapabilityInventoryValidationError):
        validate_partition_capability_inventory_payload_v1(mutated)

    positive = dict(payload)
    positive["nonclaims"] = ["parser_quality_supported"]
    with pytest.raises(PartitionCapabilityInventoryValidationError):
        validate_partition_capability_inventory_payload_v1(positive)


def test_inventory_does_not_create_public_api_or_provider_runtime_claims() -> None:
    payload = partition_capability_inventory_payload_v1()
    raw_nonclaims = payload["nonclaims"]
    assert isinstance(raw_nonclaims, list)
    nonclaims = cast("list[object]", raw_nonclaims)

    assert "public_API_not_claimed" in nonclaims
    assert "OCR_VLM_provider_runtime_not_claimed" in nonclaims
    assert "production_OCR_not_claimed" in nonclaims
    for capability in partition_capability_inventory_v1():
        assert capability.public_api_claim == "not_claimed"
        assert capability.ocr_vlm_provider_runtime == "not_claimed"
        assert capability.parser_quality_claim == "not_claimed"

from __future__ import annotations

# pyright: reportUnknownArgumentType=false
# pyright: reportUnknownLambdaType=false
# pyright: reportUnknownMemberType=false
import builtins
import importlib
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from uns_stream.backends import local_unstructured
from uns_stream.partition.docx import partition_docx
from uns_stream.partition.pdf import partition_pdf
from uns_stream.partition.pptx import partition_pptx
from uns_stream.partition.xlsx import partition_xlsx
from uns_stream.partition_capability_inventory import partition_capability_by_kind_v1
from zephyr_core import ErrorCode, PartitionResult, PartitionStrategy, ZephyrElement, ZephyrError

pytestmark = [pytest.mark.contract, pytest.mark.uns]


class MalformedBackend:
    name = "malformed"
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
        raise ValueError(f"malformed fixture smoke for kind={kind}")


def _simulate_missing_partition_module(
    monkeypatch: pytest.MonkeyPatch,
    *,
    module_name: str,
) -> None:
    original_import = builtins.__import__

    def fake_import(
        name: str,
        globals_: Mapping[str, object] | None = None,
        locals_: Mapping[str, object] | None = None,
        fromlist: Sequence[str] | None = None,
        level: int = 0,
    ) -> ModuleType:
        if name == module_name:
            raise ModuleNotFoundError(f"No module named '{module_name}'")
        return original_import(name, globals_, locals_, fromlist or (), level)

    monkeypatch.setattr(local_unstructured, "__import__", fake_import, raising=False)


def _assert_partition_result_contract(result: PartitionResult, *, filename: str) -> None:
    assert result.document.filename == filename
    assert result.document.sha256
    assert result.engine.name == "unstructured"
    assert result.engine.backend == "local"
    assert result.elements
    assert result.normalized_text
    for element in result.elements:
        assert element.element_id
        assert element.type
        assert isinstance(element.text, str)
        assert isinstance(element.metadata, dict)


@pytest.mark.parametrize(
    ("kind", "module_name", "call", "expected_extra"),
    [
        (
            "pdf",
            "unstructured.partition.pdf",
            lambda path: partition_pdf(filename=str(path), strategy=PartitionStrategy.FAST),
            "pdf",
        ),
        (
            "docx",
            "unstructured.partition.docx",
            lambda path: partition_docx(filename=str(path)),
            "docx",
        ),
        (
            "pptx",
            "unstructured.partition.pptx",
            lambda path: partition_pptx(filename=str(path)),
            "pptx",
        ),
        (
            "xlsx",
            "unstructured.partition.xlsx",
            lambda path: partition_xlsx(filename=str(path)),
            "xlsx",
        ),
    ],
)
def test_pdf_office_missing_dependency_gate_is_deterministic(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    module_name: str,
    call: Any,
    expected_extra: str,
) -> None:
    _simulate_missing_partition_module(monkeypatch, module_name=module_name)
    fixture_path = tmp_path / f"missing-extra.{kind}"
    fixture_path.write_bytes(b"fake")

    with pytest.raises(ZephyrError) as exc_info:
        call(fixture_path)

    error = exc_info.value
    assert error.code == ErrorCode.UNS_EXTRA_MISSING
    assert error.details == {"extra": expected_extra}
    assert expected_extra in error.message
    assert "Traceback" not in error.message
    assert "site-packages" not in error.message


def test_pdf_office_inventory_rows_remain_dependency_gated_without_quality_claim() -> None:
    for partition_kind in ("pdf", "doc", "docx", "ppt", "pptx", "xlsx"):
        capability = partition_capability_by_kind_v1(partition_kind)

        assert capability.status == "dependency_gated"
        assert capability.evidence_level == "dependency_missing_contract"
        assert capability.parser_quality_claim == "not_claimed"
        assert capability.ocr_vlm_provider_runtime == "not_claimed"
        assert capability.public_api_claim == "not_claimed"
        assert "PartitionResult" in capability.output_contracts
        assert "PublicElementV1_jsonl_bridge" not in capability.output_contracts


def test_docx_minimal_fixture_contract_valid_when_dependency_available(tmp_path: Path) -> None:
    docx_module = pytest.importorskip("docx")
    importlib.import_module("unstructured.partition.docx")

    path = tmp_path / "minimal.docx"
    document = docx_module.Document()
    document.add_paragraph("DOCX dependency-gated smoke text")
    document.save(path)

    result = partition_docx(filename=str(path))

    _assert_partition_result_contract(result, filename=path.name)
    assert "DOCX dependency-gated smoke text" in result.normalized_text


def test_pptx_minimal_fixture_contract_valid_when_dependency_available(tmp_path: Path) -> None:
    pptx_module = pytest.importorskip("pptx")
    importlib.import_module("unstructured.partition.pptx")

    path = tmp_path / "minimal.pptx"
    presentation = pptx_module.Presentation()
    slide = presentation.slides.add_slide(presentation.slide_layouts[5])
    slide.shapes.title.text = "PPTX dependency-gated smoke title"
    presentation.save(path)

    result = partition_pptx(filename=str(path))

    _assert_partition_result_contract(result, filename=path.name)
    assert "PPTX dependency-gated smoke title" in result.normalized_text


def test_xlsx_minimal_fixture_contract_valid_when_dependency_available(tmp_path: Path) -> None:
    openpyxl_module = pytest.importorskip("openpyxl")
    importlib.import_module("unstructured.partition.xlsx")

    path = tmp_path / "minimal.xlsx"
    workbook = openpyxl_module.Workbook()
    worksheet = workbook.active
    worksheet["A1"] = "name"
    worksheet["B1"] = "value"
    worksheet["A2"] = "alpha"
    worksheet["B2"] = 1
    workbook.save(path)

    result = partition_xlsx(filename=str(path))

    _assert_partition_result_contract(result, filename=path.name)
    assert "alpha" in result.normalized_text


@pytest.mark.parametrize(
    ("kind", "suffix", "call"),
    [
        ("docx", ".docx", partition_docx),
        ("pptx", ".pptx", partition_pptx),
        ("xlsx", ".xlsx", partition_xlsx),
    ],
)
def test_malformed_pdf_office_path_is_diagnostic_without_quality_recovery_claim(
    tmp_path: Path,
    kind: str,
    suffix: str,
    call: Any,
) -> None:
    fixture_path = tmp_path / f"malformed{suffix}"
    fixture_path.write_bytes(b"malformed office bytes")

    with pytest.raises(ZephyrError) as exc_info:
        call(filename=str(fixture_path), backend=MalformedBackend())

    error = exc_info.value
    assert error.code == ErrorCode.UNS_PARTITION_FAILED
    assert error.message == "Partition failed"
    assert isinstance(error.details, dict)
    assert error.details["kind"] == kind
    assert error.details["retryable"] is False
    assert "Traceback" not in str(error.details)

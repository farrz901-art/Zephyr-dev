from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, TypeAlias, cast

PARTITION_CAPABILITY_INVENTORY_SCHEMA_VERSION: Final = 1

PartitionCapabilityStatusV1: TypeAlias = Literal[
    "behavior_proven",
    "thin_wrapper",
    "dependency_gated",
    "explicit_stub",
    "unsupported",
]
PartitionEvidenceLevelV1: TypeAlias = Literal[
    "local_behavior_fixture",
    "wrapper_callable_fixture",
    "dependency_missing_contract",
    "explicit_stub_not_implemented",
    "unsupported_extension_rejection",
]
PartitionClaimStateV1: TypeAlias = Literal["not_claimed"]

CAPABILITY_STATUS_VALUES_V1: Final[frozenset[str]] = frozenset(
    {
        "behavior_proven",
        "thin_wrapper",
        "dependency_gated",
        "explicit_stub",
        "unsupported",
    }
)
EVIDENCE_LEVEL_VALUES_V1: Final[frozenset[str]] = frozenset(
    {
        "local_behavior_fixture",
        "wrapper_callable_fixture",
        "dependency_missing_contract",
        "explicit_stub_not_implemented",
        "unsupported_extension_rejection",
    }
)

P2_G01_NONCLAIMS_V1: Final[tuple[str, ...]] = (
    "parser_quality_not_claimed",
    "OCR_VLM_provider_runtime_not_claimed",
    "production_OCR_not_claimed",
    "public_API_not_claimed",
    "hosted_document_platform_not_claimed",
    "all_document_type_quality_claim_not_claimed",
)
_FORBIDDEN_POSITIVE_CLAIMS: Final[frozenset[str]] = frozenset(
    {
        "parser_quality_supported",
        "OCR_VLM_provider_runtime_supported",
        "production_OCR_supported",
        "public_API_supported",
        "all_document_types_supported",
    }
)


class PartitionCapabilityInventoryValidationError(ValueError):
    """Raised when a partition capability inventory payload violates P2-G01."""


@dataclass(frozen=True, slots=True)
class PartitionCapabilityEvidenceV1:
    partition_kind: str
    extensions: tuple[str, ...]
    status: PartitionCapabilityStatusV1
    evidence_level: PartitionEvidenceLevelV1
    callable_paths: tuple[str, ...]
    output_contracts: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    dependency_extras: tuple[str, ...] = ()
    not_supported_reason: str | None = None
    parser_quality_claim: PartitionClaimStateV1 = "not_claimed"
    ocr_vlm_provider_runtime: PartitionClaimStateV1 = "not_claimed"
    public_api_claim: PartitionClaimStateV1 = "not_claimed"

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "partition_kind": self.partition_kind,
            "extensions": list(self.extensions),
            "status": self.status,
            "evidence_level": self.evidence_level,
            "callable_paths": list(self.callable_paths),
            "output_contracts": list(self.output_contracts),
            "evidence_refs": list(self.evidence_refs),
            "dependency_extras": list(self.dependency_extras),
            "parser_quality_claim": self.parser_quality_claim,
            "ocr_vlm_provider_runtime": self.ocr_vlm_provider_runtime,
            "public_api_claim": self.public_api_claim,
        }
        if self.not_supported_reason is not None:
            payload["not_supported_reason"] = self.not_supported_reason
        return payload


def _behavior_capability(
    *,
    partition_kind: str,
    extensions: tuple[str, ...],
    callable_paths: tuple[str, ...],
    evidence_refs: tuple[str, ...],
) -> PartitionCapabilityEvidenceV1:
    return PartitionCapabilityEvidenceV1(
        partition_kind=partition_kind,
        extensions=extensions,
        status="behavior_proven",
        evidence_level="local_behavior_fixture",
        callable_paths=callable_paths,
        output_contracts=("FilePartitionResultV1", "PublicElementV1_jsonl_bridge"),
        evidence_refs=evidence_refs,
    )


def _wrapper_capability(
    *,
    partition_kind: str,
    extensions: tuple[str, ...],
    callable_path: str,
    evidence_refs: tuple[str, ...],
) -> PartitionCapabilityEvidenceV1:
    return PartitionCapabilityEvidenceV1(
        partition_kind=partition_kind,
        extensions=extensions,
        status="thin_wrapper",
        evidence_level="wrapper_callable_fixture",
        callable_paths=(callable_path, "uns_stream.service.partition_file"),
        output_contracts=("PartitionResult",),
        evidence_refs=evidence_refs,
        not_supported_reason=(
            "Wrapper callable path is proven, but parser behavior and output quality are not "
            "claimed by P2-G01."
        ),
    )


def _dependency_gated_capability(
    *,
    partition_kind: str,
    extensions: tuple[str, ...],
    callable_path: str,
    dependency_extras: tuple[str, ...],
    evidence_refs: tuple[str, ...],
) -> PartitionCapabilityEvidenceV1:
    return PartitionCapabilityEvidenceV1(
        partition_kind=partition_kind,
        extensions=extensions,
        status="dependency_gated",
        evidence_level="dependency_missing_contract",
        callable_paths=(callable_path, "uns_stream.service.partition_file"),
        output_contracts=("PartitionResult",),
        evidence_refs=evidence_refs,
        dependency_extras=dependency_extras,
        not_supported_reason=(
            "Runtime behavior depends on optional parser dependencies; P2-G01 records the gate "
            "and does not claim parser quality."
        ),
    )


def _stub_capability(
    *,
    partition_kind: str,
    callable_path: str,
) -> PartitionCapabilityEvidenceV1:
    return PartitionCapabilityEvidenceV1(
        partition_kind=partition_kind,
        extensions=(),
        status="explicit_stub",
        evidence_level="explicit_stub_not_implemented",
        callable_paths=(callable_path,),
        output_contracts=(),
        evidence_refs=("partition module raises NotImplementedError",),
        not_supported_reason="Generated placeholder is intentionally not implemented.",
    )


_PARTITION_CAPABILITIES_V1: Final[tuple[PartitionCapabilityEvidenceV1, ...]] = (
    _behavior_capability(
        partition_kind="text",
        extensions=(".txt", ".text", ".log"),
        callable_paths=(
            "uns_stream.partitioning.local_file_partition.run_safe_local_file_partition_v1",
            "uns_stream.partition.text.partition_text",
        ),
        evidence_refs=(
            "test_local_file_partition.py::test_run_safe_local_file_partition_v1_supports_txt",
            "test_minimal_capability_slice_local_partition.py::"
            "test_txt_slice_writes_deterministic_public_elements_jsonl",
        ),
    ),
    _behavior_capability(
        partition_kind="markdown",
        extensions=(".md", ".markdown"),
        callable_paths=(
            "uns_stream.partitioning.local_file_partition.run_safe_local_file_partition_v1",
            "uns_stream.partition.md.partition_md",
        ),
        evidence_refs=(
            "test_local_file_partition.py::test_run_safe_local_file_partition_v1_supports_markdown",
            "test_minimal_capability_slice_local_partition.py::"
            "test_markdown_input_remains_input_not_canonical_markdown_output",
        ),
    ),
    PartitionCapabilityEvidenceV1(
        partition_kind="html",
        extensions=(".html", ".htm"),
        status="behavior_proven",
        evidence_level="local_behavior_fixture",
        callable_paths=(
            "uns_stream.local_partition_public_output.public_elements_from_selected_html_file_v1",
            "uns_stream.partition.html.partition_html",
        ),
        output_contracts=("PublicElementV1_jsonl_bridge",),
        evidence_refs=(
            "test_minimal_capability_slice_local_partition.py::"
            "test_html_input_writes_deterministic_public_elements_jsonl",
            "test_minimal_capability_slice_local_partition.py::"
            "test_html_script_style_content_stays_out_of_public_elements",
        ),
        not_supported_reason=(
            "Selected HTML fixture behavior is proven for PublicElementV1 output only; "
            "general HTML parser quality is not claimed."
        ),
    ),
    _wrapper_capability(
        partition_kind="json",
        extensions=(".json",),
        callable_path="uns_stream.partition.json.partition_json",
        evidence_refs=("test_partition_shims.py::test_auto_routes_json",),
    ),
    _wrapper_capability(
        partition_kind="ndjson",
        extensions=(".ndjson", ".jsonl"),
        callable_path="uns_stream.partition.ndjson.partition_ndjson",
        evidence_refs=("test_partition_shims.py::test_auto_routes_jsonl",),
    ),
    _wrapper_capability(
        partition_kind="csv",
        extensions=(".csv",),
        callable_path="uns_stream.partition.csv.partition_csv",
        evidence_refs=("test_partition_shims.py::test_auto_routes_csv",),
    ),
    _wrapper_capability(
        partition_kind="tsv",
        extensions=(".tsv",),
        callable_path="uns_stream.partition.tsv.partition_tsv",
        evidence_refs=("test_auto_routing.py::test_auto_routes_extensions[tsv]",),
    ),
    _wrapper_capability(
        partition_kind="xml",
        extensions=(".xml",),
        callable_path="uns_stream.partition.xml.partition_xml",
        evidence_refs=("test_auto_routing.py extension route substrate",),
    ),
    _wrapper_capability(
        partition_kind="email",
        extensions=(".eml",),
        callable_path="uns_stream.partition.email.partition_email",
        evidence_refs=("partition.auto extension map",),
    ),
    _wrapper_capability(
        partition_kind="msg",
        extensions=(".msg",),
        callable_path="uns_stream.partition.msg.partition_msg",
        evidence_refs=("partition.auto extension map",),
    ),
    _wrapper_capability(
        partition_kind="rtf",
        extensions=(".rtf",),
        callable_path="uns_stream.partition.rtf.partition_rtf",
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_rtf",),
    ),
    _wrapper_capability(
        partition_kind="rst",
        extensions=(".rst",),
        callable_path="uns_stream.partition.rst.partition_rst",
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_rst",),
    ),
    _wrapper_capability(
        partition_kind="epub",
        extensions=(".epub",),
        callable_path="uns_stream.partition.epub.partition_epub",
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_epub",),
    ),
    _wrapper_capability(
        partition_kind="odt",
        extensions=(".odt",),
        callable_path="uns_stream.partition.odt.partition_odt",
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_odt",),
    ),
    _wrapper_capability(
        partition_kind="org",
        extensions=(".org",),
        callable_path="uns_stream.partition.org.partition_org",
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_org",),
    ),
    _dependency_gated_capability(
        partition_kind="pdf",
        extensions=(".pdf",),
        callable_path="uns_stream.partition.pdf.partition_pdf",
        dependency_extras=("pdf",),
        evidence_refs=(
            "test_missing_extras_contract.py::test_missing_extra_raises_clear_error[pdf]",
            "test_pdf_office_dependency_gates.py::"
            "test_pdf_office_missing_dependency_gate_is_deterministic[pdf]",
        ),
    ),
    _dependency_gated_capability(
        partition_kind="doc",
        extensions=(".doc",),
        callable_path="uns_stream.partition.doc.partition_doc",
        dependency_extras=("doc",),
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_doc",),
    ),
    _dependency_gated_capability(
        partition_kind="docx",
        extensions=(".docx",),
        callable_path="uns_stream.partition.docx.partition_docx",
        dependency_extras=("docx",),
        evidence_refs=(
            "test_missing_extras_contract.py::test_missing_extra_raises_clear_error[docx]",
            "test_pdf_office_dependency_gates.py::"
            "test_pdf_office_missing_dependency_gate_is_deterministic[docx]",
            "test_pdf_office_dependency_gates.py::"
            "test_docx_minimal_fixture_contract_valid_when_dependency_available",
        ),
    ),
    _dependency_gated_capability(
        partition_kind="ppt",
        extensions=(".ppt",),
        callable_path="uns_stream.partition.ppt.partition_ppt",
        dependency_extras=("ppt",),
        evidence_refs=("test_auto_routes_office.py::test_auto_routes_ppt",),
    ),
    _dependency_gated_capability(
        partition_kind="pptx",
        extensions=(".pptx",),
        callable_path="uns_stream.partition.pptx.partition_pptx",
        dependency_extras=("pptx",),
        evidence_refs=(
            "test_missing_extras_contract.py::test_missing_extra_raises_clear_error[pptx]",
            "test_pdf_office_dependency_gates.py::"
            "test_pdf_office_missing_dependency_gate_is_deterministic[pptx]",
            "test_pdf_office_dependency_gates.py::"
            "test_pptx_minimal_fixture_contract_valid_when_dependency_available",
        ),
    ),
    _dependency_gated_capability(
        partition_kind="xlsx",
        extensions=(".xlsx", ".xls"),
        callable_path="uns_stream.partition.xlsx.partition_xlsx",
        dependency_extras=("xlsx",),
        evidence_refs=(
            "test_missing_extras_contract.py::test_missing_extra_raises_clear_error[xlsx]",
            "test_pdf_office_dependency_gates.py::"
            "test_pdf_office_missing_dependency_gate_is_deterministic[xlsx]",
            "test_pdf_office_dependency_gates.py::"
            "test_xlsx_minimal_fixture_contract_valid_when_dependency_available",
        ),
    ),
    _dependency_gated_capability(
        partition_kind="image",
        extensions=(".png", ".jpg", ".jpeg", ".tiff", ".tif", ".bmp", ".heic"),
        callable_path="uns_stream.partition.image.partition_image",
        dependency_extras=("image",),
        evidence_refs=("test_partition_shims.py::test_partition_image_passes_kind_and_strategy",),
    ),
    _stub_capability(
        partition_kind="api",
        callable_path="uns_stream.partition.api.partition_api",
    ),
    _stub_capability(
        partition_kind="audio",
        callable_path="uns_stream.partition.audio.partition_audio",
    ),
    _stub_capability(
        partition_kind="model_init",
        callable_path="uns_stream.partition.model_init.partition_model_init",
    ),
    _stub_capability(
        partition_kind="strategies",
        callable_path="uns_stream.partition.strategies.partition_strategies",
    ),
    _stub_capability(
        partition_kind="text_type",
        callable_path="uns_stream.partition.text_type.partition_text_type",
    ),
    PartitionCapabilityEvidenceV1(
        partition_kind="unsupported_extension",
        extensions=(),
        status="unsupported",
        evidence_level="unsupported_extension_rejection",
        callable_paths=("uns_stream.partition.auto.partition",),
        output_contracts=(),
        evidence_refs=(
            "test_partition_capability_inventory.py::"
            "test_unsupported_extension_remains_explicitly_unsupported",
        ),
        not_supported_reason="Unknown extensions raise ErrorCode.UNS_UNSUPPORTED_TYPE.",
    ),
)


def partition_capability_inventory_v1() -> tuple[PartitionCapabilityEvidenceV1, ...]:
    """Return deterministic P2-G01 partition capability evidence rows."""

    return _PARTITION_CAPABILITIES_V1


def partition_capability_by_kind_v1(partition_kind: str) -> PartitionCapabilityEvidenceV1:
    for capability in _PARTITION_CAPABILITIES_V1:
        if capability.partition_kind == partition_kind:
            return capability
    raise KeyError(f"Unknown partition capability kind: {partition_kind}")


def partition_capability_inventory_payload_v1() -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": PARTITION_CAPABILITY_INVENTORY_SCHEMA_VERSION,
        "inventory_kind": "uns_partition_capability_inventory",
        "phase": "Kernel-P-Phase2",
        "goal_id": "Kernel-P-Phase2-P2-G01",
        "capabilities": [capability.to_dict() for capability in _PARTITION_CAPABILITIES_V1],
        "nonclaims": list(P2_G01_NONCLAIMS_V1),
    }
    return validate_partition_capability_inventory_payload_v1(payload)


def _require_str_tuple(payload: Mapping[str, object], key: str) -> tuple[str, ...]:
    value = payload.get(key)
    if not isinstance(value, list | tuple):
        raise PartitionCapabilityInventoryValidationError(f"{key} must be a list")
    raw_items = cast("list[object] | tuple[object, ...]", value)
    output: list[str] = []
    for item in raw_items:
        if not isinstance(item, str) or not item:
            raise PartitionCapabilityInventoryValidationError(f"{key} entries must be strings")
        output.append(item)
    return tuple(output)


def _validate_capability_payload(payload: Mapping[str, object]) -> None:
    partition_kind = payload.get("partition_kind")
    if not isinstance(partition_kind, str) or not partition_kind:
        raise PartitionCapabilityInventoryValidationError("partition_kind must be non-empty")
    status = payload.get("status")
    if not isinstance(status, str) or status not in CAPABILITY_STATUS_VALUES_V1:
        raise PartitionCapabilityInventoryValidationError(f"Unknown capability status: {status}")
    evidence_level = payload.get("evidence_level")
    if not isinstance(evidence_level, str) or evidence_level not in EVIDENCE_LEVEL_VALUES_V1:
        raise PartitionCapabilityInventoryValidationError(
            f"Unknown capability evidence level: {evidence_level}"
        )
    for key in (
        "extensions",
        "callable_paths",
        "output_contracts",
        "evidence_refs",
        "dependency_extras",
    ):
        _require_str_tuple(payload, key)
    for key in ("parser_quality_claim", "ocr_vlm_provider_runtime", "public_api_claim"):
        if payload.get(key) != "not_claimed":
            raise PartitionCapabilityInventoryValidationError(f"{key} must remain not_claimed")
    not_supported_reason = payload.get("not_supported_reason")
    if not_supported_reason is not None and not isinstance(not_supported_reason, str):
        raise PartitionCapabilityInventoryValidationError(
            "not_supported_reason must be a string when present"
        )


def validate_partition_capability_inventory_payload_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    if payload.get("schema_version") != PARTITION_CAPABILITY_INVENTORY_SCHEMA_VERSION:
        raise PartitionCapabilityInventoryValidationError("Unknown inventory schema_version")
    if payload.get("inventory_kind") != "uns_partition_capability_inventory":
        raise PartitionCapabilityInventoryValidationError("Unknown inventory_kind")
    capabilities = payload.get("capabilities")
    if not isinstance(capabilities, list | tuple):
        raise PartitionCapabilityInventoryValidationError("capabilities must be a list")
    if not capabilities:
        raise PartitionCapabilityInventoryValidationError("capabilities must not be empty")
    raw_capabilities = cast("list[object] | tuple[object, ...]", capabilities)
    seen: set[str] = set()
    for item in raw_capabilities:
        if not isinstance(item, Mapping):
            raise PartitionCapabilityInventoryValidationError("capability items must be mappings")
        capability_payload = cast("Mapping[str, object]", item)
        _validate_capability_payload(capability_payload)
        partition_kind = capability_payload["partition_kind"]
        if not isinstance(partition_kind, str):
            raise PartitionCapabilityInventoryValidationError("partition_kind must be a string")
        if partition_kind in seen:
            raise PartitionCapabilityInventoryValidationError(
                f"Duplicate partition_kind: {partition_kind}"
            )
        seen.add(partition_kind)
    nonclaims = _require_str_tuple(payload, "nonclaims")
    missing = set(P2_G01_NONCLAIMS_V1).difference(nonclaims)
    if missing:
        raise PartitionCapabilityInventoryValidationError(
            f"Missing required nonclaims: {sorted(missing)}"
        )
    if _FORBIDDEN_POSITIVE_CLAIMS.intersection(nonclaims):
        raise PartitionCapabilityInventoryValidationError("Forbidden positive claim in nonclaims")
    return dict(payload)


__all__ = [
    "CAPABILITY_STATUS_VALUES_V1",
    "EVIDENCE_LEVEL_VALUES_V1",
    "P2_G01_NONCLAIMS_V1",
    "PARTITION_CAPABILITY_INVENTORY_SCHEMA_VERSION",
    "PartitionCapabilityEvidenceV1",
    "PartitionCapabilityInventoryValidationError",
    "partition_capability_by_kind_v1",
    "partition_capability_inventory_payload_v1",
    "partition_capability_inventory_v1",
    "validate_partition_capability_inventory_payload_v1",
]

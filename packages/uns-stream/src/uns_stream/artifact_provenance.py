from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, TypeAlias, cast

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FilePartitionResultV1,
    validate_file_partition_result_v1,
)

UNS_ARTIFACT_PROVENANCE_SCHEMA_VERSION: Final = 1
UNS_ARTIFACT_PROVENANCE_KIND: Final = "uns_selected_artifact_provenance"

UnsSelectedPathV1: TypeAlias = Literal["text", "markdown", "selected_html"]
UnsArtifactVisibilityV1: TypeAlias = Literal[
    "public", "operator", "internal", "evidence", "derived"
]
UnsArtifactHashStatusV1: TypeAlias = Literal["verified", "not_applicable"]
UnsArtifactRegistrationStatusV1: TypeAlias = Literal[
    "registered",
    "accounted_non_manifest",
    "absent",
]

_SELECTED_PATHS: Final = frozenset({"text", "markdown", "selected_html"})
_VISIBILITIES: Final = frozenset({"public", "operator", "internal", "evidence", "derived"})
_HASH_STATUSES: Final = frozenset({"verified", "not_applicable"})
_REGISTRATION_STATUSES: Final = frozenset({"registered", "accounted_non_manifest", "absent"})
_DERIVED_EXPORT_STATUSES: Final = frozenset({"absent", "profile_gated"})
_REQUIRED_NONCLAIMS: Final = frozenset(
    {
        "full_EvidenceGraph_not_claimed",
        "parser_quality_not_claimed",
        "OCR_VLM_provider_runtime_not_claimed",
        "production_OCR_not_claimed",
        "DocTree_truth_layer_not_claimed",
        "Markdown_canonical_output_not_claimed",
        "full_PDF_Office_support_not_claimed",
    }
)
_SECRET_MARKERS: Final = (
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "passwd",
    "authorization",
    "credential",
)
_FORBIDDEN_PUBLIC_METADATA_MARKERS: Final = (
    "absolute_path",
    "local_path",
    "source_path",
    "raw_backend",
    "raw_parser",
    "parser_payload",
    "debug_payload",
    "ocr",
    "vlm",
    "provider_model",
    "stack_trace",
)


@dataclass(frozen=True, slots=True)
class UnsArtifactProvenanceEntryV1:
    artifact_id: str
    artifact_kind: str
    visibility: UnsArtifactVisibilityV1
    producer: str
    source_ref: str
    path: str | None
    content_sha256: str | None
    hash_status: UnsArtifactHashStatusV1
    registration_status: UnsArtifactRegistrationStatusV1
    registration_reason: str
    metadata: Mapping[str, object]

    def to_payload(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "artifact_id": self.artifact_id,
            "artifact_kind": self.artifact_kind,
            "visibility": self.visibility,
            "producer": self.producer,
            "source_ref": self.source_ref,
            "hash_status": self.hash_status,
            "registration_status": self.registration_status,
            "registration_reason": self.registration_reason,
            "metadata": dict(self.metadata),
        }
        if self.path is not None:
            payload["path"] = self.path
        if self.content_sha256 is not None:
            payload["content_sha256"] = self.content_sha256
        return payload


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _is_lower_sha256(value: str) -> bool:
    return len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _require_non_empty_string(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _require_mapping(value: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping")
    return {str(key): item for key, item in cast(Mapping[object, object], value).items()}


def _require_string_list(value: object, *, field_name: str) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list of strings")
    items = cast(list[object], value)
    if not all(isinstance(item, str) for item in items):
        raise ValueError(f"{field_name} must be a list of strings")
    return list(cast(list[str], value))


def _contains_marker(value: object, markers: tuple[str, ...]) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast(Mapping[object, object], value).items():
            if any(marker in str(key).lower() for marker in markers):
                return True
            if _contains_marker(item, markers):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_marker(item, markers) for item in cast(list[object], value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in markers)
    return False


def _public_path_name(path: str | Path) -> str:
    path_obj = Path(path)
    if not path_obj.name:
        raise ValueError("artifact path must include a file name")
    return path_obj.name


def _validate_public_ref_safety(ref: Mapping[str, object]) -> None:
    path = ref.get("path")
    if not isinstance(path, str) or not path.strip():
        raise ValueError("public artifact refs must include a relative path")
    if Path(path).is_absolute() or "/" in path or "\\" in path or ":" in path:
        raise ValueError("public artifact refs must not expose absolute or nested paths")
    metadata = _require_mapping(ref.get("metadata", {}), field_name="artifact_ref.metadata")
    if _contains_marker(metadata, _SECRET_MARKERS):
        raise ValueError("public artifact metadata must not contain secret-like data")
    if _contains_marker(metadata, _FORBIDDEN_PUBLIC_METADATA_MARKERS):
        raise ValueError("public artifact metadata must not expose raw/internal evidence")


def _descriptor_sha_by_role(result: Mapping[str, object], role: str) -> str:
    descriptors = result.get("artifact_descriptors")
    if not isinstance(descriptors, list):
        raise ValueError("file partition result artifact_descriptors must be a list")
    for descriptor in cast(list[object], descriptors):
        descriptor_mapping = _require_mapping(
            descriptor,
            field_name="file partition artifact descriptor",
        )
        metadata = descriptor_mapping.get("metadata")
        if (
            isinstance(metadata, Mapping)
            and cast(Mapping[object, object], metadata).get("role") == role
        ):
            sha256 = _require_non_empty_string(
                descriptor_mapping.get("sha256"),
                field_name="artifact descriptor sha256",
            )
            if not _is_lower_sha256(sha256):
                raise ValueError("artifact descriptor sha256 must be lowercase sha256")
            return sha256
    raise ValueError(f"file partition result is missing artifact descriptor role {role!r}")


def _base_payload(
    *,
    selected_path: UnsSelectedPathV1,
    source_ref: str,
    input_content_sha256: str,
    artifact_refs: list[UnsArtifactProvenanceEntryV1],
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": UNS_ARTIFACT_PROVENANCE_SCHEMA_VERSION,
        "provenance_kind": UNS_ARTIFACT_PROVENANCE_KIND,
        "selected_path": selected_path,
        "source_ref": source_ref,
        "input_content_sha256": input_content_sha256,
        "artifact_refs": [entry.to_payload() for entry in artifact_refs],
        "derived_exports_status": "absent",
        "emitted_artifact_accounting": "registered_or_explicitly_accounted",
        "nonclaims": sorted(_REQUIRED_NONCLAIMS),
    }
    return validate_uns_artifact_provenance_payload_v1(payload)


def build_file_partition_public_output_provenance_v1(
    *,
    result: FilePartitionResultV1,
    public_elements_path: str | Path,
    public_elements_sha256: str,
    selected_path: Literal["text", "markdown"],
) -> dict[str, object]:
    """Build provenance for selected text/markdown local partition public output.

    The helper accounts for the existing partition payload/manifest and public elements bridge
    without changing runtime emission or promoting a full evidence graph.
    """

    if not _is_lower_sha256(public_elements_sha256):
        raise ValueError("public_elements_sha256 must be lowercase sha256")
    validated_result = validate_file_partition_result_v1(result)
    input_artifact = _require_mapping(
        validated_result["input_artifact"],
        field_name="file partition input_artifact",
    )
    manifest = _require_mapping(
        validated_result["manifest"],
        field_name="file partition manifest",
    )
    source_ref = _require_non_empty_string(input_artifact.get("source_id"), field_name="source_id")
    input_content_sha256 = _require_non_empty_string(
        input_artifact.get("content_sha256"),
        field_name="input content sha256",
    )
    output_artifact_id = _require_non_empty_string(
        validated_result.get("output_artifact_id"),
        field_name="output_artifact_id",
    )
    if not _is_lower_sha256(input_content_sha256):
        raise ValueError("input_content_sha256 must be lowercase sha256")

    artifact_refs = [
        UnsArtifactProvenanceEntryV1(
            artifact_id=f"{output_artifact_id}_public_elements",
            artifact_kind="public_elements_jsonl",
            visibility="public",
            producer=(
                "uns_stream.local_partition_public_output."
                "write_public_elements_jsonl_from_file_partition_result_v1"
            ),
            source_ref=source_ref,
            path=_public_path_name(public_elements_path),
            content_sha256=public_elements_sha256,
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason=(
                "P2-G04 selected public output bridge accounts for elements.jsonl; "
                "Phase1 runtime manifest registration remains external."
            ),
            metadata={
                "canonical_output": "PublicElementV1",
                "selected_path": selected_path,
            },
        ),
        UnsArtifactProvenanceEntryV1(
            artifact_id=output_artifact_id,
            artifact_kind="partition_payload",
            visibility="operator",
            producer="uns_stream.partitioning.local_file_partition.run_safe_local_file_partition_v1",
            source_ref=source_ref,
            path=_public_path_name(
                _require_non_empty_string(manifest.get("artifact_path"), field_name="artifact_path")
            ),
            content_sha256=_require_non_empty_string(
                manifest.get("partition_payload_sha256"),
                field_name="partition_payload_sha256",
            ),
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason="existing local partition payload is operator evidence.",
            metadata={
                "partition_strategy": manifest.get("strategy"),
                "config_sha256": manifest.get("config_sha256"),
            },
        ),
        UnsArtifactProvenanceEntryV1(
            artifact_id=f"{output_artifact_id}_manifest",
            artifact_kind="partition_manifest",
            visibility="operator",
            producer="uns_stream.partitioning.local_file_partition.run_safe_local_file_partition_v1",
            source_ref=source_ref,
            path=_public_path_name(
                _require_non_empty_string(manifest.get("manifest_path"), field_name="manifest_path")
            ),
            content_sha256=_descriptor_sha_by_role(validated_result, "manifest"),
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason="existing local partition manifest is operator evidence.",
            metadata={
                "partition_strategy": manifest.get("strategy"),
                "payload_artifact_id": output_artifact_id,
            },
        ),
        UnsArtifactProvenanceEntryV1(
            artifact_id=_require_non_empty_string(
                input_artifact.get("file_artifact_id"),
                field_name="file_artifact_id",
            ),
            artifact_kind="source_file_reference",
            visibility="internal",
            producer="uns_stream.partitioning.local_file_partition.run_safe_local_file_partition_v1",
            source_ref=source_ref,
            path=_require_non_empty_string(input_artifact.get("path"), field_name="input path"),
            content_sha256=input_content_sha256,
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason="local source path is retained only as internal provenance.",
            metadata={
                "filename": input_artifact.get("filename"),
                "source_path_visibility": "internal",
            },
        ),
    ]
    return _base_payload(
        selected_path=selected_path,
        source_ref=source_ref,
        input_content_sha256=input_content_sha256,
        artifact_refs=artifact_refs,
    )


def build_selected_html_public_output_provenance_v1(
    *,
    input_path: str | Path,
    public_elements_path: str | Path,
    public_elements_sha256: str,
    source_ref: str,
    file_artifact_id: str | None = None,
    input_content_sha256: str | None = None,
) -> dict[str, object]:
    """Build provenance for the selected HTML public elements bridge."""

    if not _is_lower_sha256(public_elements_sha256):
        raise ValueError("public_elements_sha256 must be lowercase sha256")
    validated_source_ref = _require_non_empty_string(source_ref, field_name="source_ref")
    path_obj = Path(input_path)
    source_sha256 = input_content_sha256 or _sha256_file(path_obj)
    if not _is_lower_sha256(source_sha256):
        raise ValueError("input_content_sha256 must be lowercase sha256")
    artifact_id = file_artifact_id or f"selected_html_{source_sha256[:24]}"
    artifact_refs = [
        UnsArtifactProvenanceEntryV1(
            artifact_id=f"{artifact_id}_public_elements",
            artifact_kind="public_elements_jsonl",
            visibility="public",
            producer=(
                "uns_stream.local_partition_public_output."
                "write_public_elements_jsonl_from_selected_html_file_v1"
            ),
            source_ref=validated_source_ref,
            path=_public_path_name(public_elements_path),
            content_sha256=public_elements_sha256,
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason=(
                "P2-G04 selected HTML bridge emits only elements.jsonl; "
                "no raw HTML, backend payload, or derived export is public."
            ),
            metadata={
                "canonical_output": "PublicElementV1",
                "selected_path": "selected_html",
            },
        ),
        UnsArtifactProvenanceEntryV1(
            artifact_id=artifact_id,
            artifact_kind="source_file_reference",
            visibility="internal",
            producer=(
                "uns_stream.local_partition_public_output."
                "write_public_elements_jsonl_from_selected_html_file_v1"
            ),
            source_ref=validated_source_ref,
            path=str(path_obj),
            content_sha256=source_sha256,
            hash_status="verified",
            registration_status="accounted_non_manifest",
            registration_reason=(
                "selected HTML source path is retained only as internal provenance."
            ),
            metadata={
                "filename": path_obj.name,
                "source_path_visibility": "internal",
            },
        ),
    ]
    return _base_payload(
        selected_path="selected_html",
        source_ref=validated_source_ref,
        input_content_sha256=source_sha256,
        artifact_refs=artifact_refs,
    )


def validate_uns_artifact_provenance_payload_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    if payload.get("schema_version") != UNS_ARTIFACT_PROVENANCE_SCHEMA_VERSION:
        raise ValueError("UNS artifact provenance schema_version must be 1")
    if payload.get("provenance_kind") != UNS_ARTIFACT_PROVENANCE_KIND:
        raise ValueError("UNS artifact provenance kind is invalid")
    selected_path = _require_non_empty_string(
        payload.get("selected_path"), field_name="selected_path"
    )
    if selected_path not in _SELECTED_PATHS:
        raise ValueError("UNS artifact provenance selected_path is invalid")
    source_ref = _require_non_empty_string(payload.get("source_ref"), field_name="source_ref")
    input_content_sha256 = _require_non_empty_string(
        payload.get("input_content_sha256"),
        field_name="input_content_sha256",
    )
    if not _is_lower_sha256(input_content_sha256):
        raise ValueError("input_content_sha256 must be lowercase sha256")
    derived_exports_status = _require_non_empty_string(
        payload.get("derived_exports_status"),
        field_name="derived_exports_status",
    )
    if derived_exports_status not in _DERIVED_EXPORT_STATUSES:
        raise ValueError("derived_exports_status is invalid")
    accounting = _require_non_empty_string(
        payload.get("emitted_artifact_accounting"),
        field_name="emitted_artifact_accounting",
    )
    if accounting != "registered_or_explicitly_accounted":
        raise ValueError("emitted artifacts must be registered or explicitly accounted")
    nonclaims = _require_string_list(payload.get("nonclaims"), field_name="nonclaims")
    if not _REQUIRED_NONCLAIMS.issubset(nonclaims):
        raise ValueError("UNS artifact provenance payload is missing required nonclaims")

    raw_refs = payload.get("artifact_refs")
    if not isinstance(raw_refs, list) or not raw_refs:
        raise ValueError("artifact_refs must be a non-empty list")
    normalized_refs: list[dict[str, object]] = []
    has_public_elements_ref = False
    for raw_ref in cast(list[object], raw_refs):
        ref = dict(_require_mapping(raw_ref, field_name="artifact_ref"))
        artifact_id = _require_non_empty_string(ref.get("artifact_id"), field_name="artifact_id")
        artifact_kind = _require_non_empty_string(
            ref.get("artifact_kind"),
            field_name="artifact_kind",
        )
        visibility = _require_non_empty_string(ref.get("visibility"), field_name="visibility")
        if visibility not in _VISIBILITIES:
            raise ValueError("artifact ref visibility is invalid")
        _require_non_empty_string(ref.get("producer"), field_name=f"{artifact_id}.producer")
        ref_source = _require_non_empty_string(ref.get("source_ref"), field_name="source_ref")
        if ref_source != source_ref:
            raise ValueError("artifact ref source_ref must match payload source_ref")
        hash_status = _require_non_empty_string(ref.get("hash_status"), field_name="hash_status")
        if hash_status not in _HASH_STATUSES:
            raise ValueError("artifact ref hash_status is invalid")
        registration_status = _require_non_empty_string(
            ref.get("registration_status"),
            field_name="registration_status",
        )
        if registration_status not in _REGISTRATION_STATUSES:
            raise ValueError("artifact ref registration_status is invalid")
        _require_non_empty_string(
            ref.get("registration_reason"),
            field_name="registration_reason",
        )
        content_sha256 = ref.get("content_sha256")
        if content_sha256 is not None:
            sha256 = _require_non_empty_string(content_sha256, field_name="content_sha256")
            if not _is_lower_sha256(sha256):
                raise ValueError("artifact ref content_sha256 must be lowercase sha256")
        _require_mapping(ref.get("metadata", {}), field_name="artifact_ref.metadata")
        if visibility == "public":
            _validate_public_ref_safety(ref)
            has_public_elements_ref = has_public_elements_ref or (
                artifact_kind == "public_elements_jsonl"
            )
        normalized_refs.append(ref)
    if not has_public_elements_ref:
        raise ValueError("UNS artifact provenance requires public elements.jsonl accounting")

    normalized = dict(payload)
    normalized["selected_path"] = selected_path
    normalized["source_ref"] = source_ref
    normalized["input_content_sha256"] = input_content_sha256
    normalized["artifact_refs"] = normalized_refs
    normalized["nonclaims"] = nonclaims
    return normalized


__all__ = [
    "UNS_ARTIFACT_PROVENANCE_KIND",
    "UNS_ARTIFACT_PROVENANCE_SCHEMA_VERSION",
    "UnsArtifactProvenanceEntryV1",
    "build_file_partition_public_output_provenance_v1",
    "build_selected_html_public_output_provenance_v1",
    "validate_uns_artifact_provenance_payload_v1",
]

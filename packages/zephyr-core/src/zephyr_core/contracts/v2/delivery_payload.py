from __future__ import annotations

from typing import Any, Literal, NotRequired, TypedDict

DELIVERY_PAYLOAD_SCHEMA_VERSION: Literal[1] = 1


class ArtifactsPathsV1(TypedDict):
    out_dir: str
    run_meta_path: str
    elements_path: str
    normalized_path: str
    package_manifest_path: NotRequired[str]
    records_path: NotRequired[str]
    state_path: NotRequired[str]
    logs_path: NotRequired[str]


class DeliveryContentEvidenceV1(TypedDict, total=False):
    evidence_kind: str
    normalized_text_preview: str
    normalized_text_len: int
    normalized_text_sha256: str
    normalized_text_truncated: bool
    normalized_text_status: str
    records_preview: list[dict[str, object]]
    records_count: int
    records_truncated: bool
    records_status: str
    elements_count: int
    structured_state_visibility: str
    structured_log_visibility: str
    package_manifest_available: bool
    artifact_count: int
    primary_artifact_kinds: list[str]
    package_id: str


class DeliveryPackageSummaryV1(TypedDict, total=False):
    package_id: str
    source_filename: str
    display_name: str
    safe_package_name: str
    source_sha256: str
    manifest_sha256: str
    package_manifest_path: str
    artifact_count: int
    primary_artifact_kinds: list[str]
    primary_outputs: list[str]
    human_view_path: str


class DeliveryPayloadV1(TypedDict):
    """
    Stable delivery payload sent to destinations (webhook/kafka/weaviate...).

    Notes:
    - run_meta is a JSON-serializable dict (from RunMetaV1.to_dict()).
    - artifacts are absolute paths for convenience in replay and indexing.
    """

    schema_version: Literal[1]
    sha256: str
    run_meta: dict[str, Any]
    artifacts: ArtifactsPathsV1
    content_evidence: NotRequired[DeliveryContentEvidenceV1]
    package: NotRequired[DeliveryPackageSummaryV1]

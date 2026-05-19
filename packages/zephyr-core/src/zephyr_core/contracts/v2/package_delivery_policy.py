from __future__ import annotations

from collections.abc import Mapping
from typing import Literal, TypedDict, cast

PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION: Literal[1] = 1
PackageDeliveryModeV1 = Literal[
    "package_event",
    "package_document",
    "package_object",
    "package_view",
    "full_artifact_bundle",
]


class PackageDeliveryPolicyV1(TypedDict):
    schema_version: Literal[1]
    destination: str
    mode: PackageDeliveryModeV1
    include_manifest: bool
    include_artifact_summary: bool
    include_content_preview: bool
    include_full_artifacts: bool
    default_policy: bool


_DEFAULT_POLICY_BY_DESTINATION: dict[str, PackageDeliveryPolicyV1] = {
    "filesystem": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "filesystem",
        "mode": "package_view",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "s3": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "s3",
        "mode": "package_object",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "kafka": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "kafka",
        "mode": "package_event",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "webhook": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "webhook",
        "mode": "package_event",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "opensearch": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "opensearch",
        "mode": "package_document",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "loki": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "loki",
        "mode": "package_event",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "sqlite": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "sqlite",
        "mode": "package_document",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "clickhouse": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "clickhouse",
        "mode": "package_document",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "mongodb": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "mongodb",
        "mode": "package_document",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
    "weaviate": {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": "weaviate",
        "mode": "package_document",
        "include_manifest": True,
        "include_artifact_summary": True,
        "include_content_preview": True,
        "include_full_artifacts": False,
        "default_policy": True,
    },
}


def validate_package_delivery_policy_v1(payload: Mapping[str, object]) -> PackageDeliveryPolicyV1:
    schema_version = payload.get("schema_version")
    if schema_version != PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION:
        raise ValueError("Package delivery policy schema_version must be 1")
    destination = payload.get("destination")
    mode = payload.get("mode")
    if not isinstance(destination, str):
        raise TypeError("Package delivery policy destination must be a string")
    if not isinstance(mode, str):
        raise TypeError("Package delivery policy mode must be a string")
    include_manifest = payload.get("include_manifest")
    include_artifact_summary = payload.get("include_artifact_summary")
    include_content_preview = payload.get("include_content_preview")
    include_full_artifacts = payload.get("include_full_artifacts")
    default_policy = payload.get("default_policy")
    for key, value in (
        ("include_manifest", include_manifest),
        ("include_artifact_summary", include_artifact_summary),
        ("include_content_preview", include_content_preview),
        ("include_full_artifacts", include_full_artifacts),
        ("default_policy", default_policy),
    ):
        if not isinstance(value, bool):
            raise TypeError(f"Package delivery policy field '{key}' must be a boolean")
    return {
        "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
        "destination": destination,
        "mode": cast("PackageDeliveryModeV1", mode),
        "include_manifest": cast(bool, include_manifest),
        "include_artifact_summary": cast(bool, include_artifact_summary),
        "include_content_preview": cast(bool, include_content_preview),
        "include_full_artifacts": cast(bool, include_full_artifacts),
        "default_policy": cast(bool, default_policy),
    }


def default_package_delivery_policy_v1(destination: str) -> PackageDeliveryPolicyV1:
    policy = _DEFAULT_POLICY_BY_DESTINATION.get(destination)
    if policy is None:
        policy = cast(
            PackageDeliveryPolicyV1,
            {
                "schema_version": PACKAGE_DELIVERY_POLICY_SCHEMA_VERSION,
                "destination": destination,
                "mode": "package_event",
                "include_manifest": True,
                "include_artifact_summary": True,
                "include_content_preview": True,
                "include_full_artifacts": False,
                "default_policy": True,
            },
        )
    return validate_package_delivery_policy_v1(policy)

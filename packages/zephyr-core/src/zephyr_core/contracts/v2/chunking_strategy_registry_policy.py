from __future__ import annotations

import hashlib
import json
from typing import cast

from zephyr_core.contracts.v2.chunking_strategy_registry_contracts import (
    CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
    ChunkingStrategyIdV1,
    ChunkingStrategyRegistryV1,
    ChunkingStrategyRegistryVerificationV1,
    ChunkingStrategyResolutionRequestV1,
    ChunkingStrategyResolutionResultV1,
    validate_chunking_strategy_registry_v1,
    validate_chunking_strategy_registry_verification_v1,
    validate_chunking_strategy_resolution_request_v1,
    validate_chunking_strategy_resolution_result_v1,
)


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def build_chunking_strategy_registry_sha256_v1(
    *,
    registry: ChunkingStrategyRegistryV1,
) -> str:
    validated_registry = validate_chunking_strategy_registry_v1(registry)
    material = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": validated_registry["registry_id"],
        "module_id": validated_registry["module_id"],
        "entries": validated_registry["entries"],
        "default_strategy_id": validated_registry["default_strategy_id"],
        "runtime_ready_strategy_ids": validated_registry["runtime_ready_strategy_ids"],
        "deferred_strategy_ids": validated_registry["deferred_strategy_ids"],
        "metadata": validated_registry.get("metadata"),
    }
    return _sha256_text(_canonical_json_text(material))


def verify_chunking_strategy_registry_v1(
    *,
    registry: ChunkingStrategyRegistryV1,
) -> ChunkingStrategyRegistryVerificationV1:
    validated_registry = validate_chunking_strategy_registry_v1(registry)
    warnings: list[str] = []
    errors: list[str] = []

    entry_ids = [entry["strategy_id"] for entry in validated_registry["entries"]]
    unique_strategy_ids = len(entry_ids) == len(set(entry_ids))
    runtime_ready_from_entries = sorted(
        entry["strategy_id"]
        for entry in validated_registry["entries"]
        if entry["capability"]["runtime_ready"] and entry["capability"]["implemented"]
    )
    deferred_from_entries = sorted(
        entry["strategy_id"]
        for entry in validated_registry["entries"]
        if entry["capability"]["implemented"] is False
        and entry["capability"]["runtime_ready"] is False
        and entry["capability"]["readiness"] in {"deferred", "contract_only", "blocked"}
    )
    runtime_ready_set_ok = (
        sorted(validated_registry["runtime_ready_strategy_ids"]) == runtime_ready_from_entries
    )
    deferred_set_ok = sorted(validated_registry["deferred_strategy_ids"]) == deferred_from_entries

    placement_rules_ok = True
    capability_flags_ok = True
    for entry in validated_registry["entries"]:
        capability = entry["capability"]
        placement = entry["placement"]
        if (
            capability["output_artifact_kind"] != "chunks"
            or placement["produces_artifact_kind"] != "chunks"
        ):
            placement_rules_ok = False
            errors.append(f"{entry['strategy_id']}:invalid_output_artifact_kind")
        if placement["module_id"] != "chunker":
            placement_rules_ok = False
            errors.append(f"{entry['strategy_id']}:invalid_module_id")
        if set(placement["allowed_after"]) & set(placement["forbidden_after"]):
            placement_rules_ok = False
            errors.append(f"{entry['strategy_id']}:after_constraints_conflict")
        if set(placement["allowed_before"]) & set(placement["forbidden_before"]):
            placement_rules_ok = False
            errors.append(f"{entry['strategy_id']}:before_constraints_conflict")
        if capability["runtime_ready"] and capability["implemented"]:
            if (
                capability["network_required"]
                or capability["model_required"]
                or capability["embedding_required"]
            ):
                capability_flags_ok = False
                errors.append(f"{entry['strategy_id']}:runtime_ready_dependency_flags_invalid")
        else:
            if capability["deferred_reason"] is None:
                capability_flags_ok = False
                errors.append(f"{entry['strategy_id']}:missing_deferred_reason")

    registry_hash_ok = validated_registry[
        "registry_sha256"
    ] == build_chunking_strategy_registry_sha256_v1(registry=validated_registry)
    if not unique_strategy_ids:
        errors.append("duplicate_strategy_ids")
    if not runtime_ready_set_ok:
        errors.append("runtime_ready_set_mismatch")
    if not deferred_set_ok:
        errors.append("deferred_set_mismatch")
    if not registry_hash_ok:
        errors.append("registry_hash_mismatch")

    return validate_chunking_strategy_registry_verification_v1(
        {
            "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "registry_id": validated_registry["registry_id"],
            "ok": (
                registry_hash_ok
                and unique_strategy_ids
                and runtime_ready_set_ok
                and deferred_set_ok
                and placement_rules_ok
                and capability_flags_ok
            ),
            "registry_hash_ok": registry_hash_ok,
            "unique_strategy_ids": unique_strategy_ids,
            "runtime_ready_set_ok": runtime_ready_set_ok,
            "deferred_set_ok": deferred_set_ok,
            "placement_rules_ok": placement_rules_ok,
            "capability_flags_ok": capability_flags_ok,
            "warnings": warnings,
            "errors": errors,
        }
    )


def resolve_chunking_strategy_v1(
    *,
    registry: ChunkingStrategyRegistryV1,
    request: ChunkingStrategyResolutionRequestV1,
) -> ChunkingStrategyResolutionResultV1:
    validated_request = validate_chunking_strategy_resolution_request_v1(request)
    try:
        validated_registry = validate_chunking_strategy_registry_v1(registry)
    except Exception as exc:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": False,
                "reason_code": "registry_invalid",
                "message": str(exc),
                "capability": None,
                "placement": None,
                "warnings": [],
                "errors": ["registry_invalid"],
            }
        )

    verification = verify_chunking_strategy_registry_v1(registry=validated_registry)
    if verification["ok"] is not True:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": False,
                "reason_code": "registry_invalid",
                "message": "Chunking strategy registry verification failed.",
                "capability": None,
                "placement": None,
                "warnings": verification["warnings"],
                "errors": verification["errors"],
            }
        )

    entries_by_id = {entry["strategy_id"]: entry for entry in validated_registry["entries"]}
    requested_strategy_id = validated_request["requested_strategy_id"]
    if requested_strategy_id not in entries_by_id:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": requested_strategy_id,
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": False,
                "reason_code": "strategy_not_found",
                "message": "Requested chunking strategy is not registered.",
                "capability": None,
                "placement": None,
                "warnings": [],
                "errors": ["strategy_not_found"],
            }
        )
    entry = entries_by_id[cast("ChunkingStrategyIdV1", requested_strategy_id)]

    capability = entry["capability"]
    placement = entry["placement"]
    if validated_request["input_artifact_kind"] not in placement["requires_input_artifact_kinds"]:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": capability["runtime_ready"],
                "reason_code": "unsupported_input_artifact_kind",
                "message": "Requested chunking strategy does not support this input artifact kind.",
                "capability": capability,
                "placement": placement,
                "warnings": [],
                "errors": ["unsupported_input_artifact_kind"],
            }
        )
    if not capability["runtime_ready"]:
        reason_code = (
            "strategy_deferred"
            if capability["readiness"] == "deferred"
            else "strategy_not_runtime_ready"
        )
        if validated_request["require_runtime_ready"]:
            return validate_chunking_strategy_resolution_result_v1(
                {
                    "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                    "request_id": validated_request["request_id"],
                    "requested_strategy_id": validated_request["requested_strategy_id"],
                    "resolved_strategy_id": None,
                    "ok": False,
                    "runtime_ready": False,
                    "reason_code": reason_code,
                    "message": capability["deferred_reason"]
                    or "Requested chunking strategy is not runtime-ready.",
                    "capability": capability,
                    "placement": placement,
                    "warnings": [],
                    "errors": [reason_code],
                }
            )
    if capability["model_required"] and not validated_request["allow_model_required"]:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": capability["runtime_ready"],
                "reason_code": "model_required_not_allowed",
                "message": "Requested chunking strategy requires model support.",
                "capability": capability,
                "placement": placement,
                "warnings": [],
                "errors": ["model_required_not_allowed"],
            }
        )
    if capability["network_required"] and not validated_request["allow_network_required"]:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": capability["runtime_ready"],
                "reason_code": "network_required_not_allowed",
                "message": "Requested chunking strategy requires network support.",
                "capability": capability,
                "placement": placement,
                "warnings": [],
                "errors": ["network_required_not_allowed"],
            }
        )
    if capability["embedding_required"] and not validated_request["allow_embedding_required"]:
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": capability["runtime_ready"],
                "reason_code": "embedding_required_not_allowed",
                "message": "Requested chunking strategy requires embedding support.",
                "capability": capability,
                "placement": placement,
                "warnings": [],
                "errors": ["embedding_required_not_allowed"],
            }
        )
    if not capability["runtime_ready"]:
        reason_code = (
            "strategy_deferred"
            if capability["readiness"] == "deferred"
            else "strategy_not_runtime_ready"
        )
        return validate_chunking_strategy_resolution_result_v1(
            {
                "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "requested_strategy_id": validated_request["requested_strategy_id"],
                "resolved_strategy_id": None,
                "ok": False,
                "runtime_ready": False,
                "reason_code": reason_code,
                "message": capability["deferred_reason"]
                or "Requested chunking strategy is not runtime-ready.",
                "capability": capability,
                "placement": placement,
                "warnings": [],
                "errors": [reason_code],
            }
        )

    return validate_chunking_strategy_resolution_result_v1(
        {
            "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "request_id": validated_request["request_id"],
            "requested_strategy_id": validated_request["requested_strategy_id"],
            "resolved_strategy_id": capability["strategy_id"],
            "ok": True,
            "runtime_ready": capability["runtime_ready"],
            "reason_code": "ok",
            "message": "Chunking strategy resolution succeeded.",
            "capability": capability,
            "placement": placement,
            "warnings": [],
            "errors": [],
        }
    )


def list_runtime_ready_chunking_strategies_v1(
    *,
    registry: ChunkingStrategyRegistryV1,
) -> list[ChunkingStrategyIdV1]:
    validated_registry = validate_chunking_strategy_registry_v1(registry)
    return list(validated_registry["runtime_ready_strategy_ids"])


def list_deferred_chunking_strategies_v1(
    *,
    registry: ChunkingStrategyRegistryV1,
) -> list[ChunkingStrategyIdV1]:
    validated_registry = validate_chunking_strategy_registry_v1(registry)
    return list(validated_registry["deferred_strategy_ids"])


__all__ = [
    "build_chunking_strategy_registry_sha256_v1",
    "verify_chunking_strategy_registry_v1",
    "resolve_chunking_strategy_v1",
    "list_runtime_ready_chunking_strategies_v1",
    "list_deferred_chunking_strategies_v1",
]

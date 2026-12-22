from __future__ import annotations

from collections.abc import Mapping

from zephyr_core.contracts.v2.remote_vector_destination_contracts import (
    REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
    RemoteVectorDestinationConfigV1,
    RemoteVectorDestinationContractV1,
    RemoteVectorDestinationReadinessV1,
    validate_remote_vector_destination_config_v1,
    validate_remote_vector_destination_contract_v1,
    validate_remote_vector_destination_readiness_v1,
)


def _destination_contract(
    *,
    destination_id: str,
    display_name: str,
    currently_implemented: bool,
    runtime_ready_by_default: bool,
    requires_network: bool,
    requires_credentials: bool,
    dependency_free: bool,
    deterministic: bool,
    live_write_supported: bool,
    default_batch_size: int,
    notes: dict[str, object] | None = None,
) -> RemoteVectorDestinationContractV1:
    contract: RemoteVectorDestinationContractV1 = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": destination_id,
        "display_name": display_name,
        "currently_implemented": currently_implemented,
        "runtime_ready_by_default": runtime_ready_by_default,
        "accepts_artifact_kinds": ["vector_payload"],
        "preferred_artifact_kind": "vector_payload",
        "requires_network": requires_network,
        "requires_credentials": requires_credentials,
        "dependency_free": dependency_free,
        "deterministic": deterministic,
        "live_write_supported": live_write_supported,
        "default_batch_size": default_batch_size,
    }
    if notes is not None:
        contract["notes"] = dict(notes)
    return validate_remote_vector_destination_contract_v1(contract)


_DEFAULT_REMOTE_VECTOR_DESTINATION_CONTRACTS_V1: dict[str, RemoteVectorDestinationContractV1] = {
    "fake_remote_vector": _destination_contract(
        destination_id="fake_remote_vector",
        display_name="Fake Remote Vector Destination Adapter",
        currently_implemented=True,
        runtime_ready_by_default=True,
        requires_network=False,
        requires_credentials=False,
        dependency_free=True,
        deterministic=True,
        live_write_supported=False,
        default_batch_size=64,
        notes={
            "status": "test_only_adapter_boundary",
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/destinations/remote_vector.py"
            ),
        },
    ),
    "weaviate_compatible": _destination_contract(
        destination_id="weaviate_compatible",
        display_name="Weaviate-Compatible Remote Vector Adapter",
        currently_implemented=True,
        runtime_ready_by_default=False,
        requires_network=True,
        requires_credentials=True,
        dependency_free=True,
        deterministic=False,
        live_write_supported=True,
        default_batch_size=64,
        notes={
            "status": "adapter_boundary_only",
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate_compatible.py"
            ),
            "sdk_dependency": "not_required",
            "live_enabled_default": False,
        },
    ),
}


def default_remote_vector_destination_contract_registry_v1() -> dict[
    str, RemoteVectorDestinationContractV1
]:
    return {
        destination_id: validate_remote_vector_destination_contract_v1(contract)
        for destination_id, contract in _DEFAULT_REMOTE_VECTOR_DESTINATION_CONTRACTS_V1.items()
    }


def _missing_readiness(
    *,
    destination_id: str,
    live_enabled: bool,
    requires_network: bool,
    requires_credentials: bool,
    credentials_ready: bool,
    dependency_ready: bool,
    endpoint_ready: bool,
    collection_ready: bool | None,
    missing_reason: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> RemoteVectorDestinationReadinessV1:
    return validate_remote_vector_destination_readiness_v1(
        {
            "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_id": destination_id,
            "contract_known": True,
            "currently_implemented": True,
            "runtime_ready": False,
            "live_enabled": live_enabled,
            "requires_network": requires_network,
            "requires_credentials": requires_credentials,
            "credentials_ready": credentials_ready,
            "dependency_ready": dependency_ready,
            "endpoint_ready": endpoint_ready,
            "collection_ready": collection_ready,
            "missing_reason": missing_reason,
            "warnings": warnings or [],
            "errors": errors or [],
        }
    )


def resolve_remote_vector_destination_readiness_v1(
    *,
    config: RemoteVectorDestinationConfigV1,
    env: Mapping[str, str] | None = None,
    registry: Mapping[str, RemoteVectorDestinationContractV1] | None = None,
) -> RemoteVectorDestinationReadinessV1:
    validated_config = validate_remote_vector_destination_config_v1(config)
    destination_registry = (
        default_remote_vector_destination_contract_registry_v1()
        if registry is None
        else {
            destination_id: validate_remote_vector_destination_contract_v1(contract)
            for destination_id, contract in registry.items()
        }
    )
    contract = destination_registry.get(validated_config["destination_id"])
    if contract is None:
        return validate_remote_vector_destination_readiness_v1(
            {
                "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                "destination_id": validated_config["destination_id"],
                "contract_known": False,
                "currently_implemented": False,
                "runtime_ready": False,
                "live_enabled": validated_config["live_enabled"],
                "requires_network": False,
                "requires_credentials": False,
                "credentials_ready": False,
                "dependency_ready": False,
                "endpoint_ready": False,
                "collection_ready": None,
                "missing_reason": "unknown remote vector destination contract",
                "warnings": [],
                "errors": ["unknown remote vector destination contract"],
            }
        )

    env_map = dict(env or {})

    if validated_config["destination_id"] == "fake_remote_vector":
        return validate_remote_vector_destination_readiness_v1(
            {
                "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                "destination_id": "fake_remote_vector",
                "contract_known": True,
                "currently_implemented": contract["currently_implemented"],
                "runtime_ready": True,
                "live_enabled": False,
                "requires_network": False,
                "requires_credentials": False,
                "credentials_ready": True,
                "dependency_ready": True,
                "endpoint_ready": True,
                "collection_ready": True,
                "missing_reason": None,
                "warnings": [],
                "errors": [],
            }
        )

    if not validated_config["live_enabled"]:
        return _missing_readiness(
            destination_id="weaviate_compatible",
            live_enabled=False,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            endpoint_ready=False,
            collection_ready=None,
            missing_reason="live destination is disabled by default",
            warnings=["live destination disabled"],
        )

    if validated_config["endpoint_url"] is None:
        return _missing_readiness(
            destination_id="weaviate_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            endpoint_ready=False,
            collection_ready=None,
            missing_reason="endpoint_url is required when live_enabled=true",
            errors=["missing endpoint_url"],
        )

    env_var_name = validated_config["api_key_env_var"]
    if env_var_name is None:
        return _missing_readiness(
            destination_id="weaviate_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            endpoint_ready=True,
            collection_ready=None,
            missing_reason="api_key_env_var is required when live_enabled=true",
            errors=["missing api_key_env_var"],
        )

    credentials_value = env_map.get(env_var_name, "")
    if not credentials_value:
        return _missing_readiness(
            destination_id="weaviate_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            endpoint_ready=True,
            collection_ready=None,
            missing_reason=f"credential env var '{env_var_name}' is not set",
            errors=["missing credential env var value"],
        )

    return validate_remote_vector_destination_readiness_v1(
        {
            "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_id": "weaviate_compatible",
            "contract_known": True,
            "currently_implemented": contract["currently_implemented"],
            "runtime_ready": True,
            "live_enabled": True,
            "requires_network": True,
            "requires_credentials": True,
            "credentials_ready": True,
            "dependency_ready": True,
            "endpoint_ready": True,
            "collection_ready": None,
            "missing_reason": None,
            "warnings": [],
            "errors": [],
        }
    )

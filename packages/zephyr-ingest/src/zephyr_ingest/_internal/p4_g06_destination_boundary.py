from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, cast
from urllib.parse import SplitResult, parse_qsl, urlencode, urlsplit, urlunsplit

P4G06DestinationName = Literal[
    "filesystem",
    "webhook",
    "sqlite",
    "kafka",
    "weaviate",
    "s3",
    "opensearch",
    "clickhouse",
    "mongodb",
    "loki",
]
P4G06DestinationLineage = Literal["baseline", "second_round"]
P4G06ProofTier = Literal["mock", "local", "live_service_gated"]
P4G06PayloadMode = Literal[
    "runner_artifact_delivery_payload_v1",
    "direct_delivery_payload_v1",
]

P4G06_BASELINE_DESTINATIONS: Final[tuple[P4G06DestinationName, ...]] = (
    "filesystem",
    "webhook",
    "sqlite",
    "kafka",
    "weaviate",
)
P4G06_SECOND_ROUND_DESTINATIONS: Final[tuple[P4G06DestinationName, ...]] = (
    "s3",
    "opensearch",
    "clickhouse",
    "mongodb",
    "loki",
)
P4G06_RETAINED_DESTINATIONS: Final[tuple[P4G06DestinationName, ...]] = (
    *P4G06_BASELINE_DESTINATIONS,
    *P4G06_SECOND_ROUND_DESTINATIONS,
)

_REDACTED: Final = "***"
_SECRET_KEY_MARKERS: Final[tuple[str, ...]] = (
    "api_key",
    "apikey",
    "access_key",
    "secret",
    "token",
    "authorization",
    "cookie",
    "password",
    "passwd",
    "private_key",
)


@dataclass(frozen=True, slots=True)
class P4G06DestinationBoundaryV1:
    name: P4G06DestinationName
    lineage: P4G06DestinationLineage
    module_path: str
    runtime_entrypoint: str
    shared_payload_mode: P4G06PayloadMode
    replay_sink_class: str
    proof_tiers: tuple[P4G06ProofTier, ...]
    spec_id: str | None
    secret_field_names: tuple[str, ...]
    evidence_test_files: tuple[str, ...]
    local_semantics: tuple[str, ...]
    not_claimed: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "lineage": self.lineage,
            "module_path": self.module_path,
            "runtime_entrypoint": self.runtime_entrypoint,
            "shared_payload_mode": self.shared_payload_mode,
            "replay_sink_class": self.replay_sink_class,
            "proof_tiers": list(self.proof_tiers),
            "spec_id": self.spec_id,
            "secret_field_names": list(self.secret_field_names),
            "evidence_test_files": list(self.evidence_test_files),
            "local_semantics": list(self.local_semantics),
            "not_claimed": list(self.not_claimed),
        }


_COMMON_NOT_CLAIMED: Final[tuple[str, ...]] = (
    "destination_owned_payload_contract",
    "backend_native_replay_bypass",
    "exactly_once_delivery",
    "transaction_semantics",
    "compensation_semantics",
    "public_api",
    "production_readiness",
)

_DESTINATION_BOUNDARIES: Final[tuple[P4G06DestinationBoundaryV1, ...]] = (
    P4G06DestinationBoundaryV1(
        name="filesystem",
        lineage="baseline",
        module_path="zephyr_ingest.destinations.filesystem",
        runtime_entrypoint="FilesystemDestination",
        shared_payload_mode="runner_artifact_delivery_payload_v1",
        replay_sink_class="FilesystemReplaySink",
        proof_tiers=("local",),
        spec_id=None,
        secret_field_names=(),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_destination_filesystem.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_delivery.py",
        ),
        local_semantics=(
            "local_artifact_copy",
            "output_root_subset",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="webhook",
        lineage="baseline",
        module_path="zephyr_ingest.destinations.webhook",
        runtime_entrypoint="WebhookDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="WebhookReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.webhook.v1",
        secret_field_names=(),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_destination_webhook.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_delivery.py",
        ),
        local_semantics=(
            "one_http_post_per_payload",
            "bounded_response_normalization",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="sqlite",
        lineage="baseline",
        module_path="zephyr_ingest.destinations.sqlite",
        runtime_entrypoint="SqliteDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="SqliteReplaySink",
        proof_tiers=("local",),
        spec_id="destination.sqlite.v1",
        secret_field_names=(),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_sqlite_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_sqlite_sink.py",
        ),
        local_semantics=(
            "bounded_row_write",
            "replace_upsert_subset",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="kafka",
        lineage="baseline",
        module_path="zephyr_ingest.destinations.kafka",
        runtime_entrypoint="KafkaDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="KafkaReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.kafka.v1",
        secret_field_names=(),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_kafka_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_kafka_sink.py",
        ),
        local_semantics=(
            "one_message_per_payload",
            "bounded_ack_normalization",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="weaviate",
        lineage="baseline",
        module_path="zephyr_ingest.destinations.weaviate",
        runtime_entrypoint="WeaviateDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="WeaviateReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.weaviate.v1",
        secret_field_names=("destinations.weaviate.api_key",),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_weaviate_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_weaviate_sink.py",
        ),
        local_semantics=(
            "one_object_per_payload",
            "deterministic_object_identity",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="s3",
        lineage="second_round",
        module_path="zephyr_ingest.destinations.s3",
        runtime_entrypoint="S3Destination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="S3ReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.s3.v1",
        secret_field_names=(
            "destinations.s3.access_key",
            "destinations.s3.secret_key",
            "destinations.s3.session_token",
        ),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_s3_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_second_round_destination_contracts.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_second_round_sinks.py",
        ),
        local_semantics=(
            "one_object_write_per_payload",
            "identity_key_object_name",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="opensearch",
        lineage="second_round",
        module_path="zephyr_ingest.destinations.opensearch",
        runtime_entrypoint="OpenSearchDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="OpenSearchReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.opensearch.v1",
        secret_field_names=("destinations.opensearch.password",),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_opensearch_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_second_round_destination_contracts.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_second_round_sinks.py",
        ),
        local_semantics=(
            "one_document_write_per_payload",
            "bounded_response_normalization",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="clickhouse",
        lineage="second_round",
        module_path="zephyr_ingest.destinations.clickhouse",
        runtime_entrypoint="ClickHouseDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="ClickHouseReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.clickhouse.v1",
        secret_field_names=("destinations.clickhouse.password",),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_clickhouse_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_second_round_destination_contracts.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_second_round_sinks.py",
        ),
        local_semantics=(
            "one_row_write_per_payload",
            "bounded_http_insert_subset",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="mongodb",
        lineage="second_round",
        module_path="zephyr_ingest.destinations.mongodb",
        runtime_entrypoint="MongoDBDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="MongoDBReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.mongodb.v1",
        secret_field_names=(
            "destinations.mongodb.uri",
            "destinations.mongodb.password",
        ),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_mongodb_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_second_round_destination_contracts.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_second_round_sinks.py",
        ),
        local_semantics=(
            "one_document_replace_upsert_per_payload",
            "identity_key_document_selection",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
    P4G06DestinationBoundaryV1(
        name="loki",
        lineage="second_round",
        module_path="zephyr_ingest.destinations.loki",
        runtime_entrypoint="LokiDestination",
        shared_payload_mode="direct_delivery_payload_v1",
        replay_sink_class="LokiReplaySink",
        proof_tiers=("mock", "live_service_gated"),
        spec_id="destination.loki.v1",
        secret_field_names=(),
        evidence_test_files=(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_loki_destination.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_second_round_destination_contracts.py",
            "packages/zephyr-ingest/src/zephyr_ingest/tests/test_replay_second_round_sinks.py",
        ),
        local_semantics=(
            "one_log_push_per_payload",
            "bounded_line_count_subset",
            "shared_receipt_summary",
            "shared_replay_sink",
        ),
        not_claimed=_COMMON_NOT_CLAIMED,
    ),
)

_BOUNDARY_BY_NAME: Final[dict[P4G06DestinationName, P4G06DestinationBoundaryV1]] = {
    boundary.name: boundary for boundary in _DESTINATION_BOUNDARIES
}


def list_p4_g06_destination_boundaries_v1() -> tuple[P4G06DestinationBoundaryV1, ...]:
    return _DESTINATION_BOUNDARIES


def require_p4_g06_destination_boundary_v1(
    name: P4G06DestinationName,
) -> P4G06DestinationBoundaryV1:
    return _BOUNDARY_BY_NAME[name]


def validate_p4_g06_destination_boundary_matrix_v1() -> tuple[str, ...]:
    issues: list[str] = []
    names = tuple(boundary.name for boundary in _DESTINATION_BOUNDARIES)
    if names != P4G06_RETAINED_DESTINATIONS:
        issues.append("retained destination order or membership drifted")
    if len(set(names)) != len(names):
        issues.append("retained destination matrix contains duplicates")
    for boundary in _DESTINATION_BOUNDARIES:
        if not boundary.module_path.startswith("zephyr_ingest.destinations."):
            issues.append(f"{boundary.name}: module_path is outside zephyr_ingest.destinations")
        if boundary.name != "filesystem" and boundary.spec_id is None:
            issues.append(f"{boundary.name}: non-filesystem destination must cite a spec id")
        if boundary.name == "filesystem" and boundary.spec_id is not None:
            issues.append("filesystem: runner-local destination must not claim spec registry entry")
        if "shared_receipt_summary" not in boundary.local_semantics:
            issues.append(f"{boundary.name}: shared receipt summary not recorded")
        if "shared_replay_sink" not in boundary.local_semantics:
            issues.append(f"{boundary.name}: shared replay sink not recorded")
        if "live_service_gated" in boundary.proof_tiers and "mock" not in boundary.proof_tiers:
            issues.append(f"{boundary.name}: live service destination needs mock proof tier")
        if "exactly_once_delivery" not in boundary.not_claimed:
            issues.append(f"{boundary.name}: exactly-once nonclaim missing")
    return tuple(issues)


def _matches_secret_field(
    *, key_path: tuple[str, ...], secret_field_names: tuple[str, ...]
) -> bool:
    dotted_key = ".".join(key_path)
    leaf_key = key_path[-1].lower()
    for field_name in secret_field_names:
        lowered = field_name.lower()
        if dotted_key.lower() == lowered or leaf_key == lowered.rsplit(".", maxsplit=1)[-1]:
            return True
    return any(marker in leaf_key for marker in _SECRET_KEY_MARKERS)


def _redact_url(value: str) -> str:
    try:
        parsed = urlsplit(value)
    except ValueError:
        return value
    if parsed.scheme == "" or parsed.netloc == "":
        return value

    query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    redacted_query_pairs = tuple(
        (key, _REDACTED if any(marker in key.lower() for marker in _SECRET_KEY_MARKERS) else val)
        for key, val in query_pairs
    )
    query = urlencode(redacted_query_pairs, doseq=True)

    if "@" not in parsed.netloc:
        return urlunsplit(
            SplitResult(
                scheme=parsed.scheme,
                netloc=parsed.netloc,
                path=parsed.path,
                query=query,
                fragment=parsed.fragment,
            )
        )

    host = parsed.hostname or ""
    port = f":{parsed.port}" if parsed.port is not None else ""
    netloc = f"{_REDACTED}@{host}{port}"
    return urlunsplit(
        SplitResult(
            scheme=parsed.scheme,
            netloc=netloc,
            path=parsed.path,
            query=query,
            fragment=parsed.fragment,
        )
    )


def _redact_config_value(
    *,
    key_path: tuple[str, ...],
    value: object,
    secret_field_names: tuple[str, ...],
) -> object:
    if _matches_secret_field(key_path=key_path, secret_field_names=secret_field_names):
        return _REDACTED
    if isinstance(value, str):
        return _redact_url(value)
    if isinstance(value, Mapping):
        nested: dict[str, object] = {}
        typed_value = cast(Mapping[object, object], value)
        for raw_key, raw_value in typed_value.items():
            if isinstance(raw_key, str):
                nested[raw_key] = raw_value
        return _redact_mapping(
            config=nested,
            secret_field_names=secret_field_names,
            key_prefix=key_path,
        )
    if isinstance(value, tuple):
        typed_tuple = cast(tuple[object, ...], value)
        return tuple(
            _redact_config_value(
                key_path=(*key_path, str(index)),
                value=item,
                secret_field_names=secret_field_names,
            )
            for index, item in enumerate(typed_tuple)
        )
    if isinstance(value, list):
        typed_list = cast(list[object], value)
        return [
            _redact_config_value(
                key_path=(*key_path, str(index)),
                value=item,
                secret_field_names=secret_field_names,
            )
            for index, item in enumerate(typed_list)
        ]
    return value


def _redact_mapping(
    *,
    config: Mapping[str, object],
    secret_field_names: tuple[str, ...],
    key_prefix: tuple[str, ...] = (),
) -> dict[str, object]:
    redacted: dict[str, object] = {}
    for key, value in config.items():
        key_path = (*key_prefix, key)
        redacted[key] = _redact_config_value(
            key_path=key_path,
            value=value,
            secret_field_names=secret_field_names,
        )
    return redacted


def redact_p4_g06_destination_config_v1(
    *,
    destination_name: P4G06DestinationName,
    config: Mapping[str, object],
) -> dict[str, object]:
    boundary = require_p4_g06_destination_boundary_v1(destination_name)
    return _redact_mapping(config=config, secret_field_names=boundary.secret_field_names)

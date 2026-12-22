from __future__ import annotations

import importlib
import inspect
import json
import re
from pathlib import Path
from typing import cast

from zephyr_ingest._internal.p4_g06_destination_boundary import (
    P4G06_BASELINE_DESTINATIONS,
    P4G06_RETAINED_DESTINATIONS,
    P4G06_SECOND_ROUND_DESTINATIONS,
    list_p4_g06_destination_boundaries_v1,
    redact_p4_g06_destination_config_v1,
    validate_p4_g06_destination_boundary_matrix_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.spec.registry import get_spec

_SHARED_SUMMARY_KEYS = {
    "delivery_outcome",
    "failure_retryability",
    "failure_kind",
    "error_code",
    "attempt_count",
    "payload_count",
}
_BACKEND_DETAIL_KEYS = {
    "bucket",
    "object_key",
    "index",
    "document_id",
    "database",
    "collection",
    "table",
    "stream",
    "tenant_id",
    "backend_error_code",
    "accepted_count",
    "rejected_count",
    "row_count",
    "line_count",
    "identity_key",
}
_BOUNDARIES = list_p4_g06_destination_boundaries_v1()
_LIVE_SECRET_PATTERNS = {
    "aws_access_key": re.compile(r"\bA(?:KI|SI)A[0-9A-Z]{16}\b"),
    "private_key_block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "github_token": re.compile(r"\bgh[pousr]_[A-Za-z0-9_]{20,}\b"),
    "slack_token": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{20,}\b"),
    "long_provider_secret": re.compile(r"\bsk-(?!fake|test|example)[A-Za-z0-9_-]{20,}\b"),
}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[5]


def test_p4_g06_retained_destination_matrix_is_exact() -> None:
    assert validate_p4_g06_destination_boundary_matrix_v1() == ()
    assert tuple(boundary.name for boundary in _BOUNDARIES) == P4G06_RETAINED_DESTINATIONS
    assert P4G06_BASELINE_DESTINATIONS == (
        "filesystem",
        "webhook",
        "sqlite",
        "kafka",
        "weaviate",
    )
    assert P4G06_SECOND_ROUND_DESTINATIONS == (
        "s3",
        "opensearch",
        "clickhouse",
        "mongodb",
        "loki",
    )
    assert {boundary.lineage for boundary in _BOUNDARIES} == {"baseline", "second_round"}


def test_p4_g06_runtime_entrypoints_and_replay_sinks_are_real() -> None:
    replay_module = importlib.import_module("zephyr_ingest.replay_delivery")

    for boundary in _BOUNDARIES:
        destination_module = importlib.import_module(boundary.module_path)
        runtime_entrypoint = getattr(destination_module, boundary.runtime_entrypoint)
        assert inspect.isclass(runtime_entrypoint)

        replay_sink_class = getattr(replay_module, boundary.replay_sink_class)
        assert inspect.isclass(replay_sink_class)
        send_method = replay_sink_class.send
        signature = inspect.signature(send_method)
        assert "payload" in signature.parameters
        assert "idempotency_key" in signature.parameters


def test_p4_g06_specs_and_secret_fields_match_boundary_matrix() -> None:
    for boundary in _BOUNDARIES:
        if boundary.name == "filesystem":
            assert boundary.spec_id is None
            continue

        assert boundary.spec_id is not None
        spec = get_spec(spec_id=boundary.spec_id)
        assert spec is not None
        assert spec["kind"] == "destination"
        fields = cast(list[dict[str, object]], spec["fields"])
        secret_fields = tuple(
            cast(str, field["name"])
            for field in fields
            if field.get("secret") is True and isinstance(field.get("name"), str)
        )
        assert secret_fields == boundary.secret_field_names


def test_p4_g06_evidence_tests_are_existing_source_files() -> None:
    root = _repo_root()
    for boundary in _BOUNDARIES:
        for relative_path in boundary.evidence_test_files:
            assert (root / relative_path).is_file(), relative_path


def test_p4_g06_receipt_summary_keeps_backend_details_out_of_shared_boundary() -> None:
    for boundary in _BOUNDARIES:
        success = DeliveryReceipt(
            destination=boundary.name,
            ok=True,
            details={"bucket": "archive", "accepted_count": 1, "identity_key": "identity"},
        )
        failure = DeliveryReceipt(
            destination=boundary.name,
            ok=False,
            details={
                "retryable": True,
                "failure_kind": "server_error",
                "error_code": "ZE-DELIVERY-FAILED",
                "backend_error_code": "SlowDown",
                "object_key": "payload.json",
                "accepted_count": 0,
                "rejected_count": 1,
            },
        )

        assert set(success.shared_summary) == _SHARED_SUMMARY_KEYS
        assert success.shared_summary == {
            "delivery_outcome": "delivered",
            "failure_retryability": "not_failed",
            "failure_kind": "not_failed",
            "error_code": "not_failed",
            "attempt_count": 1,
            "payload_count": 1,
        }
        assert failure.shared_summary == {
            "delivery_outcome": "failed",
            "failure_retryability": "retryable",
            "failure_kind": "server_error",
            "error_code": "ZE-DELIVERY-FAILED",
            "attempt_count": 1,
            "payload_count": 1,
        }
        assert set(success.shared_summary).isdisjoint(_BACKEND_DETAIL_KEYS)
        assert set(failure.shared_summary).isdisjoint(_BACKEND_DETAIL_KEYS)


def test_p4_g06_credential_redaction_covers_secret_fields_and_url_userinfo() -> None:
    forbidden_values = {
        "bearer-secret",
        "cookie-secret",
        "private-secret",
        "password123",
        "query-secret",
        "list-secret",
        "tuple-secret",
        "nested-field-secret",
    }

    for boundary in _BOUNDARIES:
        config: dict[str, object] = {
            "authorization": "bearer-secret",
            "cookie": "cookie-secret",
            "url": "https://example.test/hook?token=query-secret&keep=visible",
            "headers": [{"Authorization": "Bearer list-secret"}],
            "tuple_headers": ({"Cookie": "tuple-secret"},),
            "nested": {
                "private_key": "private-secret",
                "endpoint_url": "https://user:password123@example.test/path?api_key=query-secret",
            },
        }
        if boundary.secret_field_names:
            nested_secret: dict[str, object] = {}
            cursor = nested_secret
            parts = boundary.secret_field_names[0].split(".")
            for part in parts[:-1]:
                child: dict[str, object] = {}
                cursor[part] = child
                cursor = child
            cursor[parts[-1]] = "nested-field-secret"
            config["dotted"] = nested_secret
        for field_name in boundary.secret_field_names:
            secret_value = f"{boundary.name}-field-secret"
            forbidden_values.add(secret_value)
            config[field_name.rsplit(".", maxsplit=1)[-1]] = secret_value

        redacted = redact_p4_g06_destination_config_v1(
            destination_name=boundary.name,
            config=config,
        )
        rendered = json.dumps(redacted, ensure_ascii=False, sort_keys=True)
        for forbidden in forbidden_values:
            assert forbidden not in rendered
        assert "***" in rendered
        assert "keep=visible" in rendered


def test_p4_g06_tier_boundary_keeps_live_service_tests_gated() -> None:
    for boundary in _BOUNDARIES:
        assert "live_service_gated" not in boundary.proof_tiers or "mock" in boundary.proof_tiers
        assert boundary.proof_tiers != ("live_service_gated",)
        if boundary.name in {"filesystem", "sqlite"}:
            assert "local" in boundary.proof_tiers


def test_p4_g06_nonclaims_prevent_destination_platform_overreach() -> None:
    required_nonclaims = {
        "destination_owned_payload_contract",
        "backend_native_replay_bypass",
        "exactly_once_delivery",
        "transaction_semantics",
        "compensation_semantics",
        "public_api",
        "production_readiness",
    }
    for boundary in _BOUNDARIES:
        assert required_nonclaims.issubset(set(boundary.not_claimed))


def _p4_g06_secret_scan_files() -> list[Path]:
    root = _repo_root()
    files = {
        root / "docs/Idel_kernel/03/P4-G06.md",
        root / "packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py",
    }
    for boundary in _BOUNDARIES:
        module = importlib.import_module(boundary.module_path)
        module_file = inspect.getsourcefile(module)
        assert module_file is not None
        files.add(Path(module_file))
        for relative_path in boundary.evidence_test_files:
            files.add(root / relative_path)
    return sorted(files)


def test_p4_g06_no_live_secret_high_confidence_scan_for_destination_surface() -> None:
    findings: list[str] = []
    for path in _p4_g06_secret_scan_files():
        text = path.read_text(encoding="utf-8")
        for line_number, line in enumerate(text.splitlines(), start=1):
            for pattern_name, pattern in _LIVE_SECRET_PATTERNS.items():
                if pattern.search(line):
                    findings.append(f"{path}:{line_number}: {pattern_name}")

    assert findings == []

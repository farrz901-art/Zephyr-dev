from __future__ import annotations

from zephyr_core.contracts.v2.webhook_event_contracts import (
    WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
    PublicEventArtifactRefV1,
    PublicEventBatchV1,
    PublicEventDeliveryRefV1,
    PublicEventEnvelopeV1,
    PublicEventPayloadSummaryV1,
    PublicEventSignatureRefV1,
    PublicEventSubjectRefV1,
)


def valid_public_event_subject_ref_fixture_v1() -> PublicEventSubjectRefV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "subject_kind": "it_vector_handoff",
        "subject_ref": "it_vector_handoff_demo",
        "run_ref": "run_ref_it_demo",
        "job_ref": "job_ref_it_demo",
        "metadata": {"fixture": "public_event_subject_ref_v1"},
    }


def valid_public_event_artifact_ref_fixture_v1() -> PublicEventArtifactRefV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "it_vector_handoff_artifact_demo",
        "artifact_kind": "it_vector_handoff_artifact_ref",
        "subject_ref": "it_vector_handoff_demo",
        "sha256": "a" * 64,
        "size_bytes": 256,
        "metadata": {"fixture": "public_event_artifact_ref_v1"},
    }


def valid_public_event_payload_summary_fixture_v1() -> PublicEventPayloadSummaryV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "status": "ready",
        "severity": "info",
        "artifact_count": 1,
        "item_count": 2,
        "text_sha256_count": 2,
        "handoff_ref": "it_vector_handoff_demo",
        "message": "IT handoff is ready with two private digests",
        "metadata": {"fixture": "public_event_payload_summary_v1"},
    }


def valid_public_event_signature_ref_fixture_v1() -> PublicEventSignatureRefV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "signature_ref": "public_event_signature_ref_demo",
        "signature_kind": "signature_ref",
        "signature_profile_ref": "signature_profile_ref_demo",
        "signing_secret_ref": "secret_ref_webhook_signing_demo",
        "key_ref": "key_ref_webhook_public_demo",
        "algorithm_ref": "algorithm_ref_hmac_sha256",
        "created_at_utc": "2026-06-05T00:00:00Z",
        "metadata": {"fixture": "public_event_signature_ref_v1"},
    }


def valid_public_event_delivery_ref_fixture_v1() -> PublicEventDeliveryRefV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "delivery_ref": "public_event_delivery_ref_demo",
        "delivery_kind": "webhook_delivery_ref",
        "receiver_ref": "receiver_ref_operator_demo",
        "endpoint_ref": "endpoint_ref_operator_webhook_demo",
        "idempotency_ref": "idempotency_ref_public_event_demo",
        "retry_policy_ref": "retry_policy_ref_public_event_demo",
        "signature_ref": "public_event_signature_ref_demo",
        "status": "pending",
        "metadata": {"fixture": "public_event_delivery_ref_v1"},
    }


def valid_public_event_envelope_fixture_v1() -> PublicEventEnvelopeV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "event_id": "event_id_it_vector_handoff_ready_demo",
        "event_type": "it.vector_handoff.ready",
        "event_time_utc": "2026-06-05T00:00:00Z",
        "subject": valid_public_event_subject_ref_fixture_v1(),
        "payload_summary": valid_public_event_payload_summary_fixture_v1(),
        "event_ref": "public_event_ref_it_vector_handoff_ready_demo",
        "producer_ref": "producer_ref_zephyr_core",
        "actor_ref": "actor_ref_operator",
        "workspace_ref": "workspace_ref_local",
        "tenant_ref": "tenant_ref_local",
        "policy_context_ref": "policy_context_ref_public_event",
        "correlation_ref": "correlation_ref_it_run_demo",
        "artifact_refs": [valid_public_event_artifact_ref_fixture_v1()],
        "signature_ref": valid_public_event_signature_ref_fixture_v1(),
        "delivery_ref": valid_public_event_delivery_ref_fixture_v1(),
        "surface": "webhook",
        "metadata": {"fixture": "public_event_envelope_v1"},
    }


def valid_public_event_batch_fixture_v1() -> PublicEventBatchV1:
    return {
        "schema_version": WEBHOOK_EVENT_CONTRACT_SCHEMA_VERSION,
        "batch_ref": "public_event_batch_ref_demo",
        "events": [valid_public_event_envelope_fixture_v1()],
        "producer_ref": "producer_ref_zephyr_core",
        "created_at_utc": "2026-06-05T00:00:00Z",
        "metadata": {"fixture": "public_event_batch_v1"},
    }

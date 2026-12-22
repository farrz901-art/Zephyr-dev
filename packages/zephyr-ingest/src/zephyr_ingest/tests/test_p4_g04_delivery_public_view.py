from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest._internal.delivery_public_view import (
    PUBLIC_DELIVERY_VIEW_DRAFT_KIND,
    public_delivery_view_draft_from_receipt_payload_v1,
    validate_public_delivery_view_draft_v1,
    write_public_delivery_view_draft_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _write_json(path: Path, payload: dict[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
    )
    return path


def _read_json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _receipt_payload() -> dict[str, object]:
    return {
        "destination": "filesystem",
        "ok": False,
        "details": {
            "out_dir": "E:/private/operator/output",
            "api_key": "sk-secret-value",
            "authorization": "Bearer secret-token",
            "raw_backend_response": {"stack_trace": "private trace"},
            "response_text": "backend said no",
            "retryable": True,
            "failure_kind": "operational",
            "error_code": "ZE-DELIVERY-FAILED",
            "attempts": 3,
        },
        "summary": {
            "delivery_outcome": "failed",
            "failure_retryability": "retryable",
            "failure_kind": "operational",
            "error_code": "ZE-DELIVERY-FAILED",
            "attempt_count": 3,
            "payload_count": 1,
        },
    }


def test_public_projection_excludes_details_paths_and_secret_like_backend_data() -> None:
    view = public_delivery_view_draft_from_receipt_payload_v1(_receipt_payload())

    assert view["view_kind"] == PUBLIC_DELIVERY_VIEW_DRAFT_KIND
    assert view["destination"] == "filesystem"
    assert view["delivery_outcome"] == "failed"
    assert view["failure_retryability"] == "retryable"
    assert view["failure_kind"] == "operational"
    assert view["error_code"] == "ZE-DELIVERY-FAILED"
    assert view["attempt_count"] == 3
    assert view["payload_count"] == 1
    assert view["omitted_private_fields"] == ["details"]
    assert "details" not in view

    public_blob = json.dumps(view, ensure_ascii=False, sort_keys=True).lower()
    for forbidden in (
        "out_dir",
        "e:/private",
        "api_key",
        "sk-secret",
        "authorization",
        "bearer",
        "raw_backend",
        "stack_trace",
        "response_text",
    ):
        assert forbidden not in public_blob


def test_delivery_receipt_details_remain_operator_evidence_and_unmutated(tmp_path: Path) -> None:
    receipt_path = _write_json(tmp_path / "run" / "delivery_receipt.json", _receipt_payload())
    public_view_path = tmp_path / "run" / "public_delivery_view.draft.json"

    result = write_public_delivery_view_draft_v1(
        delivery_receipt_path=receipt_path,
        public_view_path=public_view_path,
    )

    assert result.delivery_receipt_path == receipt_path
    assert result.public_view_path == public_view_path
    validate_public_delivery_view_draft_v1(_read_json(public_view_path))
    retained_receipt = _read_json(receipt_path)
    retained_details = retained_receipt["details"]
    assert isinstance(retained_details, dict)
    assert retained_details["api_key"] == "sk-secret-value"
    assert retained_details["out_dir"] == "E:/private/operator/output"
    assert retained_details["raw_backend_response"] == {"stack_trace": "private trace"}


def test_public_projection_ignores_untrusted_receipt_summary_and_recomputes_shared_summary() -> (
    None
):
    payload = _receipt_payload()
    payload["summary"] = {
        "delivery_outcome": "delivered",
        "api_key": "sk-should-not-appear",
        "out_dir": "E:/private",
    }

    view = public_delivery_view_draft_from_receipt_payload_v1(payload)

    assert view["delivery_outcome"] == "failed"
    assert view["failure_retryability"] == "retryable"
    assert view["attempt_count"] == 3
    assert "api_key" not in json.dumps(view, sort_keys=True)


def test_secret_like_or_path_like_destination_is_redacted_without_rejecting_receipt() -> None:
    view = public_delivery_view_draft_from_receipt_payload_v1(
        {**_receipt_payload(), "destination": "webhook://internal/path?token=secret"}
    )

    assert view["destination"] == "redacted_destination"
    validate_public_delivery_view_draft_v1(view)


def test_validator_rejects_public_view_that_contains_details_or_secret_like_fields() -> None:
    receipt = DeliveryReceipt(
        destination="filesystem",
        ok=True,
        details={"out_dir": "E:/private/operator/output"},
    )
    view = public_delivery_view_draft_from_receipt_payload_v1(receipt.to_dict())

    polluted = dict(view)
    polluted["details"] = {"out_dir": "E:/private/operator/output"}
    with pytest.raises(ValueError, match="contains internal, secret, backend, or details"):
        validate_public_delivery_view_draft_v1(polluted)

    polluted = dict(view)
    polluted["public_api_key"] = "sk-secret"
    with pytest.raises(ValueError, match="contains internal, secret, backend, or details"):
        validate_public_delivery_view_draft_v1(polluted)


def test_public_view_preserves_nonclaims() -> None:
    view = public_delivery_view_draft_from_receipt_payload_v1(_receipt_payload())

    assert {
        "DeliveryReceipt.details_public_schema",
        "stable_public_receipt_schema",
        "backend_details_public_contract",
        "public_API",
        "tenant_visible_delivery_status_contract",
    }.issubset(set(view["not_claimed"]))

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, TypedDict, cast

from zephyr_ingest.destinations.base import (
    DeliveryFailureRetryability,
    DeliveryOutcomeSummary,
    DeliveryReceipt,
    DeliverySharedErrorCode,
    DeliverySharedFailureKind,
)

PUBLIC_DELIVERY_VIEW_DRAFT_SCHEMA_VERSION: Final = 1
PUBLIC_DELIVERY_VIEW_DRAFT_KIND: Final = "public_delivery_view_draft_v1"

PublicDeliveryViewDraftKindV1 = Literal["public_delivery_view_draft_v1"]

_SAFE_DESTINATION_RE: Final = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")
_OMITTED_PRIVATE_FIELDS: Final[tuple[str, ...]] = ("details",)
_NOT_CLAIMED: Final[tuple[str, ...]] = (
    "DeliveryReceipt.details_public_schema",
    "stable_public_receipt_schema",
    "backend_details_public_contract",
    "public_API",
    "tenant_visible_delivery_status_contract",
)
_FORBIDDEN_KEY_MARKERS: Final[tuple[str, ...]] = (
    "api_key",
    "apikey",
    "authorization",
    "backend",
    "cookie",
    "debug",
    "details",
    "endpoint",
    "headers",
    "internal",
    "out_dir",
    "password",
    "path",
    "private_key",
    "raw",
    "request",
    "response",
    "secret",
    "stack",
    "token",
)
_FORBIDDEN_VALUE_MARKERS: Final[tuple[str, ...]] = (
    "api_key=",
    "authorization:",
    "bearer ",
    "password=",
    "private_key",
    "secret=",
    "sk-",
    "token=",
)


class PublicDeliveryViewDraftV1(TypedDict):
    schema_version: Literal[1]
    view_kind: PublicDeliveryViewDraftKindV1
    destination: str
    delivery_outcome: DeliveryOutcomeSummary
    failure_retryability: DeliveryFailureRetryability
    failure_kind: DeliverySharedFailureKind
    error_code: DeliverySharedErrorCode
    attempt_count: int
    payload_count: Literal[1]
    omitted_private_fields: list[str]
    not_claimed: list[str]


@dataclass(frozen=True, slots=True)
class PublicDeliveryViewDraftWriteResultV1:
    delivery_receipt_path: Path
    public_view_path: Path
    public_view: PublicDeliveryViewDraftV1


def _read_json_object(path: Path) -> Mapping[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Expected valid JSON object at {path}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _pretty_json(payload: Mapping[str, object]) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _public_destination(value: str) -> str:
    if _SAFE_DESTINATION_RE.fullmatch(value) is None:
        return "redacted_destination"
    lowered = value.lower()
    if any(marker in lowered for marker in _FORBIDDEN_KEY_MARKERS):
        return "redacted_destination"
    return value


def _details_from_payload(payload: Mapping[str, object]) -> dict[str, Any] | None:
    details = payload.get("details")
    if details is None:
        return None
    if not isinstance(details, Mapping):
        raise ValueError("delivery_receipt.details must be an object or null")
    return dict(cast("Mapping[str, Any]", details))


def _receipt_from_payload(payload: Mapping[str, object]) -> DeliveryReceipt:
    destination = payload.get("destination")
    if not isinstance(destination, str) or destination.strip() == "":
        raise ValueError("delivery_receipt.destination must be a non-empty string")
    ok = payload.get("ok")
    if not isinstance(ok, bool):
        raise ValueError("delivery_receipt.ok must be a boolean")
    return DeliveryReceipt(destination=destination, ok=ok, details=_details_from_payload(payload))


def public_delivery_view_draft_from_receipt_v1(
    receipt: DeliveryReceipt,
) -> PublicDeliveryViewDraftV1:
    summary = receipt.shared_summary
    view: PublicDeliveryViewDraftV1 = {
        "schema_version": PUBLIC_DELIVERY_VIEW_DRAFT_SCHEMA_VERSION,
        "view_kind": PUBLIC_DELIVERY_VIEW_DRAFT_KIND,
        "destination": _public_destination(receipt.destination),
        "delivery_outcome": summary["delivery_outcome"],
        "failure_retryability": summary["failure_retryability"],
        "failure_kind": summary["failure_kind"],
        "error_code": summary["error_code"],
        "attempt_count": summary["attempt_count"],
        "payload_count": summary["payload_count"],
        "omitted_private_fields": list(_OMITTED_PRIVATE_FIELDS),
        "not_claimed": list(_NOT_CLAIMED),
    }
    return validate_public_delivery_view_draft_v1(view)


def public_delivery_view_draft_from_receipt_payload_v1(
    payload: Mapping[str, object],
) -> PublicDeliveryViewDraftV1:
    return public_delivery_view_draft_from_receipt_v1(_receipt_from_payload(payload))


def write_public_delivery_view_draft_v1(
    *,
    delivery_receipt_path: Path,
    public_view_path: Path,
) -> PublicDeliveryViewDraftWriteResultV1:
    receipt_payload = _read_json_object(delivery_receipt_path)
    public_view = public_delivery_view_draft_from_receipt_payload_v1(receipt_payload)
    public_view_path.parent.mkdir(parents=True, exist_ok=True)
    public_view_path.write_text(_pretty_json(public_view), encoding="utf-8")
    return PublicDeliveryViewDraftWriteResultV1(
        delivery_receipt_path=delivery_receipt_path,
        public_view_path=public_view_path,
        public_view=public_view,
    )


def _contains_forbidden_public_marker(value: object) -> bool:
    if isinstance(value, Mapping):
        mapping_value = cast("Mapping[object, object]", value)
        for key, item in mapping_value.items():
            lowered_key = str(key).lower()
            if any(marker in lowered_key for marker in _FORBIDDEN_KEY_MARKERS):
                return True
            if _contains_forbidden_public_marker(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_public_marker(item) for item in cast("list[object]", value))
    if isinstance(value, tuple):
        return any(
            _contains_forbidden_public_marker(item) for item in cast("tuple[object, ...]", value)
        )
    if isinstance(value, str):
        lowered_value = value.lower()
        return any(marker in lowered_value for marker in _FORBIDDEN_VALUE_MARKERS)
    return False


def validate_public_delivery_view_draft_v1(
    payload: Mapping[str, object],
) -> PublicDeliveryViewDraftV1:
    if payload.get("schema_version") != PUBLIC_DELIVERY_VIEW_DRAFT_SCHEMA_VERSION:
        raise ValueError("public delivery view schema_version must be 1")
    if payload.get("view_kind") != PUBLIC_DELIVERY_VIEW_DRAFT_KIND:
        raise ValueError("public delivery view view_kind is unsupported")
    destination = payload.get("destination")
    if not isinstance(destination, str) or destination.strip() == "":
        raise ValueError("public delivery view destination must be a non-empty string")
    if _contains_forbidden_public_marker(payload):
        raise ValueError("public delivery view contains internal, secret, backend, or details data")
    omitted_private_fields = payload.get("omitted_private_fields")
    if not isinstance(omitted_private_fields, list) or omitted_private_fields != ["details"]:
        raise ValueError("public delivery view must record that details were omitted")
    not_claimed = payload.get("not_claimed")
    if not isinstance(not_claimed, list):
        raise ValueError("public delivery view not_claimed must be a list")
    not_claimed_items = cast("list[object]", not_claimed)
    if not set(_NOT_CLAIMED).issubset({str(item) for item in not_claimed_items}):
        raise ValueError("public delivery view must preserve nonclaims")
    return cast("PublicDeliveryViewDraftV1", dict(payload))


__all__ = [
    "PUBLIC_DELIVERY_VIEW_DRAFT_KIND",
    "PUBLIC_DELIVERY_VIEW_DRAFT_SCHEMA_VERSION",
    "PublicDeliveryViewDraftV1",
    "PublicDeliveryViewDraftWriteResultV1",
    "public_delivery_view_draft_from_receipt_payload_v1",
    "public_delivery_view_draft_from_receipt_v1",
    "validate_public_delivery_view_draft_v1",
    "write_public_delivery_view_draft_v1",
]

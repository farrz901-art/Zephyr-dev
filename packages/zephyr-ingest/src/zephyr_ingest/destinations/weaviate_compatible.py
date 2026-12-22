from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import cast
from urllib import error as urllib_error
from urllib import request as urllib_request

from zephyr_core.contracts.v2.remote_vector_destination_contracts import (
    RemoteVectorDestinationBatchRequestV1,
    RemoteVectorDestinationConfigV1,
    RemoteVectorDestinationResponseRecordV1,
    validate_remote_vector_destination_batch_request_v1,
    validate_remote_vector_destination_config_v1,
    validate_remote_vector_destination_response_record_v1,
)

WeaviateCompatibleHttpClient = Callable[..., Mapping[str, object] | tuple[int, bytes | str]]


def _redact_error_message(value: object) -> str:
    text = str(value)
    lowered = text.lower()
    if any(marker in lowered for marker in ("api_key", "authorization", "bearer", "token", "sk-")):
        return "redacted remote destination error"
    return text


def _batch_endpoint_url(config: RemoteVectorDestinationConfigV1) -> str:
    endpoint_url = config["endpoint_url"]
    if endpoint_url is None:
        raise ValueError("weaviate_compatible endpoint_url is required")
    return endpoint_url.rstrip("/") + "/v1/batch/objects"


def build_weaviate_compatible_request_v1(
    *,
    batch_request: RemoteVectorDestinationBatchRequestV1,
    config: RemoteVectorDestinationConfigV1,
) -> dict[str, object]:
    validated_batch = validate_remote_vector_destination_batch_request_v1(batch_request)
    validated_config = validate_remote_vector_destination_config_v1(config)
    objects: list[dict[str, object]] = []
    for record in validated_batch["records"]:
        objects.append(
            {
                "class": validated_batch["collection_name"],
                "id": record["point_id"],
                "properties": record["properties"],
                validated_config["vector_field_name"]: record["vector"],
            }
        )
    return {
        "objects": objects,
        "metadata": {
            "destination_id": validated_batch["destination_id"],
            "batch_size": len(objects),
            "create_collection_if_missing": validated_config["create_collection_if_missing"],
        },
    }


def parse_weaviate_compatible_response_v1(
    *,
    response_payload: Mapping[str, object],
    batch_request: RemoteVectorDestinationBatchRequestV1,
) -> list[RemoteVectorDestinationResponseRecordV1]:
    validated_batch = validate_remote_vector_destination_batch_request_v1(batch_request)
    raw_objects = response_payload.get("objects")
    response_objects: list[Mapping[str, object]]
    if raw_objects is None:
        response_objects = []
    elif isinstance(raw_objects, list):
        response_objects = []
        for item in cast("list[object]", raw_objects):
            if not isinstance(item, Mapping):
                raise ValueError("weaviate_compatible response objects entries must be objects")
            response_objects.append(cast("Mapping[str, object]", item))
    else:
        raise ValueError("weaviate_compatible response objects must be a list when provided")

    results: list[RemoteVectorDestinationResponseRecordV1] = []
    for index, request_record in enumerate(validated_batch["records"]):
        response_object: Mapping[str, object]
        if index < len(response_objects):
            response_object = response_objects[index]
        else:
            response_object = cast("Mapping[str, object]", {})
        result_payload = response_object.get("result")
        result_mapping = (
            cast("Mapping[str, object]", result_payload)
            if isinstance(result_payload, Mapping)
            else cast("Mapping[str, object]", {})
        )
        status_value = str(result_mapping.get("status", "SUCCESS")).upper()
        remote_id = response_object.get("id")
        remote_id_text = (
            remote_id if isinstance(remote_id, str) and remote_id else request_record["point_id"]
        )
        if status_value in {"SUCCESS", "ACCEPTED"}:
            results.append(
                validate_remote_vector_destination_response_record_v1(
                    {
                        "schema_version": 1,
                        "point_id": request_record["point_id"],
                        "vector_payload_id": request_record["vector_payload_id"],
                        "status": "accepted",
                        "remote_id": remote_id_text,
                        "error_code": None,
                        "error_message": None,
                    }
                )
            )
            continue

        errors_payload = result_mapping.get("errors")
        error_code = "remote_failure"
        error_message = "remote destination rejected object"
        if isinstance(errors_payload, Mapping):
            error_mapping = cast("Mapping[str, object]", errors_payload)
            error_items = error_mapping.get("error")
            if isinstance(error_items, list) and error_items:
                error_items_list = cast("list[object]", error_items)
                first_error: object = error_items_list[0]
                if isinstance(first_error, Mapping):
                    message = cast("Mapping[str, object]", first_error).get("message")
                    if message is not None:
                        error_message = _redact_error_message(message)
        elif result_mapping.get("message") is not None:
            error_message = _redact_error_message(result_mapping["message"])
        results.append(
            validate_remote_vector_destination_response_record_v1(
                {
                    "schema_version": 1,
                    "point_id": request_record["point_id"],
                    "vector_payload_id": request_record["vector_payload_id"],
                    "status": "failed",
                    "remote_id": remote_id_text,
                    "error_code": error_code,
                    "error_message": error_message,
                }
            )
        )
    return results


def execute_weaviate_compatible_request_v1(
    *,
    batch_request: RemoteVectorDestinationBatchRequestV1,
    config: RemoteVectorDestinationConfigV1,
    api_key: str,
    http_client: WeaviateCompatibleHttpClient | None = None,
) -> Mapping[str, object]:
    validated_batch = validate_remote_vector_destination_batch_request_v1(batch_request)
    validated_config = validate_remote_vector_destination_config_v1(config)
    request_payload = build_weaviate_compatible_request_v1(
        batch_request=validated_batch,
        config=validated_config,
    )
    request_url = _batch_endpoint_url(validated_config)
    request_body = json.dumps(
        request_payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }
    if http_client is not None:
        response = http_client(
            request_url=request_url,
            request_body=request_body,
            headers=headers,
            timeout_seconds=validated_config["timeout_seconds"],
        )
        return _coerce_client_response(response)
    try:
        request_obj = urllib_request.Request(
            url=request_url,
            data=request_body,
            headers=headers,
            method="POST",
        )
        with urllib_request.urlopen(
            request_obj,
            timeout=validated_config["timeout_seconds"],
        ) as response:
            body = response.read()
    except urllib_error.HTTPError as exc:
        raise ValueError("weaviate_compatible HTTP error") from exc
    except urllib_error.URLError as exc:
        raise ValueError("weaviate_compatible network error") from exc
    except TimeoutError as exc:
        raise ValueError("weaviate_compatible timeout") from exc
    return _coerce_client_response((200, body))


def _coerce_client_response(
    response: Mapping[str, object] | tuple[int, bytes | str],
) -> Mapping[str, object]:
    if isinstance(response, Mapping):
        return response
    status_code, raw_body = response
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    try:
        payload = json.loads(body_bytes.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError("weaviate_compatible response was not valid JSON") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("weaviate_compatible response JSON must be an object")
    if status_code >= 400:
        raise ValueError("weaviate_compatible remote error response")
    return cast("Mapping[str, object]", payload)


__all__ = [
    "WeaviateCompatibleHttpClient",
    "build_weaviate_compatible_request_v1",
    "execute_weaviate_compatible_request_v1",
    "parse_weaviate_compatible_response_v1",
]

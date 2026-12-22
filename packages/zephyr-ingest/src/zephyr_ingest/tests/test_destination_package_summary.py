from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import httpx

from zephyr_core import RunContext, RunMetaV1
from zephyr_core.contracts.v1.enums import RunOutcome
from zephyr_core.contracts.v1.run_meta import EngineMetaV1
from zephyr_core.versioning import RUN_META_SCHEMA_VERSION
from zephyr_ingest._internal.package_manifest import write_package_manifest_for_run
from zephyr_ingest._internal.run_index import refresh_run_index_for_run
from zephyr_ingest.destinations.kafka import KafkaDestination
from zephyr_ingest.destinations.opensearch import OpenSearchDestination
from zephyr_ingest.destinations.s3 import S3Destination
from zephyr_ingest.destinations.webhook import WebhookDestination


def _default_calls() -> list[dict[str, Any]]:
    return []


@dataclass
class FakeProducer:
    calls: list[dict[str, Any]] = field(default_factory=_default_calls)

    def produce(
        self,
        *,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
    ) -> None:
        self.calls.append({"topic": topic, "key": key, "value": value})

    def flush(self, *, timeout: float | None = None) -> int:
        del timeout
        return 0


@dataclass
class FakeS3Client:
    calls: list[dict[str, Any]]

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
    ) -> dict[str, object]:
        self.calls.append(
            {
                "Bucket": Bucket,
                "Key": Key,
                "Body": Body,
                "ContentType": ContentType,
            }
        )
        return {
            "ETag": '"etag-1"',
            "VersionId": "v1",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }


def _build_meta(*, run_id: str) -> RunMetaV1:
    return RunMetaV1(
        run_id=run_id,
        pipeline_version="p6k-m3",
        timestamp_utc="2026-05-19T00:00:00Z",
        schema_version=RUN_META_SCHEMA_VERSION,
        outcome=RunOutcome.SUCCESS,
        engine=EngineMetaV1(
            name="unstructured",
            backend="local",
            version="0.22.28",
            strategy="hi_res",
        ),
        document=None,
        error=None,
        warnings=[],
    )


def _prepare_package_root(tmp_path: Path) -> tuple[Path, str, RunMetaV1]:
    out_root = tmp_path / "out"
    ctx = RunContext.new(
        pipeline_version="p6k-m3",
        run_id="run-m3-destinations",
        timestamp_utc="2026-05-19T00:00:00Z",
    )
    sha = "sha-m3-dest"
    meta = _build_meta(run_id=ctx.run_id)
    out_dir = out_root / sha
    out_dir.mkdir(parents=True)
    (out_dir / "run_meta.json").write_text(
        json.dumps(meta.to_dict(), ensure_ascii=False),
        encoding="utf-8",
    )
    (out_dir / "elements.json").write_text("[]\n", encoding="utf-8")
    (out_dir / "normalized.txt").write_text("hello\n", encoding="utf-8")
    manifest_run_meta = meta.to_dict()
    manifest_run_meta["document"] = {
        "filename": "jobs.pdf",
        "mime_type": "application/pdf",
        "sha256": sha,
        "size_bytes": 5,
        "created_at_utc": "2026-05-19T00:00:00Z",
    }
    write_package_manifest_for_run(
        out_dir=out_dir,
        source_sha256=sha,
        run_meta=manifest_run_meta,
        profile="invoice",
        source_id="http_document_v1",
        source_kind="http_document_v1",
    )
    refresh_run_index_for_run(out_root=out_root, run_id=ctx.run_id)
    return (out_root, sha, meta)


def test_representative_destinations_include_package_summary(tmp_path: Path) -> None:
    out_root, sha, meta = _prepare_package_root(tmp_path)

    producer = FakeProducer()
    kafka_receipt = KafkaDestination(topic="zephyr", producer=producer)(
        out_root=out_root,
        sha256=sha,
        meta=meta,
        result=None,
    )
    assert kafka_receipt.ok is True
    kafka_payload = json.loads(cast(bytes, producer.calls[0]["value"]).decode("utf-8"))
    assert kafka_payload["package"]["package_id"].startswith("pkg_v1_")
    assert kafka_payload["package"]["source_filename"] == "jobs.pdf"

    fake_s3 = FakeS3Client(calls=[])
    s3_receipt = S3Destination(
        bucket="archive",
        region="us-east-1",
        access_key="ak",
        secret_key="sk",
        client=fake_s3,
    )(out_root=out_root, sha256=sha, meta=meta, result=None)
    assert s3_receipt.ok is True
    s3_payload = json.loads(fake_s3.calls[0]["Body"].decode("utf-8"))
    assert s3_payload["package"]["artifact_count"] >= 3
    assert s3_payload["package"]["package_manifest_path"].endswith("package_manifest.json")

    webhook_body: dict[str, object] = {}

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        assert isinstance(body, dict)
        webhook_body.update(cast("dict[str, object]", body))
        return httpx.Response(200, json={"ok": True})

    webhook_receipt = WebhookDestination(
        url="https://example.test/webhook",
        transport=httpx.MockTransport(webhook_handler),
    )(out_root=out_root, sha256=sha, meta=meta, result=None)
    assert webhook_receipt.ok is True
    assert cast("dict[str, object]", webhook_body["package"])["display_name"]

    opensearch_body: dict[str, object] = {}

    def opensearch_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        assert isinstance(body, dict)
        opensearch_body.update(cast("dict[str, object]", body))
        return httpx.Response(201, json={"result": "created", "_version": 1})

    opensearch_receipt = OpenSearchDestination(
        url="https://search.example.test",
        index="docs",
        transport=httpx.MockTransport(opensearch_handler),
    )(out_root=out_root, sha256=sha, meta=meta, result=None)
    assert opensearch_receipt.ok is True
    opensearch_payload = cast("dict[str, object]", opensearch_body["payload"])
    opensearch_package = cast("dict[str, object]", opensearch_payload["package"])
    package_id = opensearch_package.get("package_id")
    assert isinstance(package_id, str)
    assert package_id.startswith("pkg_v1_")
    assert opensearch_package["primary_artifact_kinds"] == [
        "run_meta",
        "elements",
        "normalized_text",
    ]

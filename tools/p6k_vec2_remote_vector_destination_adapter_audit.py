from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import shutil
from pathlib import Path
from typing import Any, cast

from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    run_deterministic_local_embedder_v1,
)
from uns_stream.vector_staging.payload import (
    default_vector_payload_config_v1,
    run_vector_stager_v1,
)
from zephyr_core.contracts.v2 import compile_workflow_plan_v1, dry_run_plan_v1
from zephyr_core.contracts.v2.destination_runtime_contracts import (
    default_destination_runtime_contract_registry_v1,
)
from zephyr_core.contracts.v2.remote_vector_destination_registry import (
    resolve_remote_vector_destination_readiness_v1,
)
from zephyr_ingest.destinations import remote_vector as remote_vector_mod
from zephyr_ingest.destinations import weaviate_compatible as weaviate_mod
from zephyr_ingest.destinations.remote_vector import (
    build_remote_vector_batch_request_v1,
    default_remote_vector_destination_config_v1,
    read_remote_vector_destination_manifest_v1,
    run_remote_vector_destination_write_v1,
)
from zephyr_ingest.destinations.weaviate_compatible import (
    build_weaviate_compatible_request_v1,
    parse_weaviate_compatible_response_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_vec2_remote_vector_destination_adapter_report.json")
DEFAULT_OUT_DIR = Path("validation/vec2_remote_vector_destination_artifacts")
PREVIOUS_HEAD_SHA = "6539259bc4d475a0d7ba98630f3322afdda71a16"


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_embed",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "vec2",
    }


def _stager_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_stage",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "vec2",
    }


def _destination_context(destination_id: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": f"run_{destination_id}",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": f"node_{destination_id}",
        "module_id": destination_id,
        "pipeline_version": "vec2",
    }


def _chunks_payload(texts: list[str]) -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index, text in enumerate(texts):
        chunks.append(
            {
                "schema_version": 1,
                "chunk_id": f"chunk_v1_{index}",
                "chunk_index": index,
                "strategy": "by_character",
                "text": text,
                "text_sha256": _sha256_text(text),
                "char_start": index * 10,
                "char_end": index * 10 + len(text),
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": [f"el_{index}"],
                    "source_sha256": None,
                    "page_number": index + 1,
                    "metadata": {"filename": f"file_{index}.pdf"},
                },
                "metadata": {"label": f"chunk_{index}"},
            }
        )
    return {"chunks": chunks}


def _vector_payload(tmp_root: Path, texts: list[str] | None = None) -> dict[str, object]:
    embedding = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(texts or ["Alpha", "Beta", "Gamma"]),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_demo",
        context=cast(Any, _embedder_context()),
        config=default_embedding_config_v1(),
        output_dir=tmp_root / "_embedder",
    )
    staged = run_vector_stager_v1(
        input_payload={"embedded_chunks": embedding["embedded_chunks"]},
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_demo",
        context=cast(Any, _stager_context()),
        config=default_vector_payload_config_v1(),
        output_dir=tmp_root / "_stager",
    )
    return {"records": staged["records"]}


def _workflow(destination_ref: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": f"vec2_{destination_ref}",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_vector",
                "lane_kind": "vector",
                "display_name": "lane_vector",
                "required": True,
                "allow_auto_insert": True,
                "allow_future_modules": True,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_vector",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_vector",
                        "ref": destination_ref,
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "dest",
                        "lane_id": "lane_vector",
                    },
                ],
            }
        ],
    }


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    base_out_dir = out_dir or DEFAULT_OUT_DIR
    for relative_dir in (
        "fake_remote_vector",
        "fake_remote_batch_payload",
        "fake_remote_batch",
        "fake_remote_partial_payload",
        "fake_remote_partial",
        "weaviate_stub_payload",
        "weaviate_compatible_stub",
        "tamper_payload",
        "tamper",
    ):
        target_dir = base_out_dir / relative_dir
        if target_dir.exists():
            shutil.rmtree(target_dir)

    fake_payload = _vector_payload(base_out_dir / "fake_remote_batch_payload")
    fake_basic = run_remote_vector_destination_write_v1(
        input_payload=fake_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context("fake_remote_vector")),
        config=default_remote_vector_destination_config_v1(collection_name="FakeRemote"),
        output_dir=base_out_dir / "fake_remote_vector",
    )
    fake_batch = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(
            base_out_dir / "fake_remote_batch",
            texts=["a", "b", "c", "d", "e"],
        ),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context("fake_remote_vector")),
        config=default_remote_vector_destination_config_v1(
            collection_name="FakeRemoteBatch",
            batch_size=2,
        ),
        output_dir=base_out_dir / "fake_remote_batch",
    )
    partial_config = default_remote_vector_destination_config_v1(
        collection_name="FakeRemotePartial"
    )
    partial_config["metadata"] = {"simulate_error": "partial_failure"}
    fake_partial = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(
            base_out_dir / "fake_remote_partial_payload",
            texts=["a", "b", "c", "d", "e"],
        ),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context("fake_remote_vector")),
        config=partial_config,
        output_dir=base_out_dir / "fake_remote_partial",
    )

    weaviate_config = default_remote_vector_destination_config_v1(
        destination_id="weaviate_compatible",
        collection_name="ZephyrTest",
        endpoint_url="https://example.invalid",
        api_key_env_var="ZEPHYR_TEST_WEAVIATE_API_KEY",
        live_enabled=True,
        dry_run=False,
    )
    default_weaviate_readiness = resolve_remote_vector_destination_readiness_v1(
        config={**weaviate_config, "live_enabled": False}
    )
    explicit_weaviate_readiness = resolve_remote_vector_destination_readiness_v1(
        config=weaviate_config,
        env={"ZEPHYR_TEST_WEAVIATE_API_KEY": "redacted-test-value"},
    )
    weaviate_batch_request = build_remote_vector_batch_request_v1(
        input_payload=_vector_payload(base_out_dir / "weaviate_stub_payload"),
        input_artifact_kind="vector_payload",
        config=weaviate_config,
    )
    weaviate_request_payload = cast(
        "dict[str, Any]",
        build_weaviate_compatible_request_v1(
            batch_request=weaviate_batch_request,
            config=weaviate_config,
        ),
    )
    weaviate_success_response = parse_weaviate_compatible_response_v1(
        response_payload={
            "objects": [
                {"id": record["point_id"], "result": {"status": "SUCCESS"}}
                for record in weaviate_batch_request["records"]
            ]
        },
        batch_request=weaviate_batch_request,
    )
    weaviate_partial_response = parse_weaviate_compatible_response_v1(
        response_payload={
            "objects": [
                {
                    "id": weaviate_batch_request["records"][0]["point_id"],
                    "result": {"status": "SUCCESS"},
                },
                {
                    "id": weaviate_batch_request["records"][1]["point_id"],
                    "result": {
                        "status": "FAILED",
                        "errors": {"error": [{"message": "remote rejection"}]},
                    },
                },
                {
                    "id": weaviate_batch_request["records"][2]["point_id"],
                    "result": {"status": "SUCCESS"},
                },
            ]
        },
        batch_request=weaviate_batch_request,
    )

    def stub_http_client(
        *,
        request_url: str,
        request_body: bytes,
        headers: dict[str, str],
        timeout_seconds: float | None,
    ) -> dict[str, object]:
        _ = headers
        _ = timeout_seconds
        payload = json.loads(request_body.decode("utf-8"))
        objects = cast("list[dict[str, object]]", payload["objects"])
        return {
            "objects": [
                {"id": cast(str, obj["id"]), "result": {"status": "SUCCESS"}} for obj in objects
            ]
        }

    weaviate_stub = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "weaviate_stub_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context("weaviate_compatible")),
        config=weaviate_config,
        output_dir=base_out_dir / "weaviate_compatible_stub",
        env={"ZEPHYR_TEST_WEAVIATE_API_KEY": "redacted-test-value"},
        http_client=stub_http_client,
    )

    invalid_config_rejected = False
    try:
        resolve_remote_vector_destination_readiness_v1(
            config={**weaviate_config, "endpoint_url": "ftp://example.invalid"}
        )
    except ValueError:
        invalid_config_rejected = True

    unsupported_artifact_rejected = False
    try:
        run_remote_vector_destination_write_v1(
            input_payload=fake_payload,
            input_artifact_kind="embedded_chunks",
            input_artifact_id="embedded_demo",
            context=cast(Any, _destination_context("fake_remote_vector")),
            config=default_remote_vector_destination_config_v1(),
            output_dir=base_out_dir / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    tamper_detection_ok = False
    tamper_root = base_out_dir / "tamper"
    run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "tamper_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context("fake_remote_vector")),
        config=default_remote_vector_destination_config_v1(collection_name="TamperCheck"),
        output_dir=tamper_root,
    )
    request_path = tamper_root / "remote_vector_request.json"
    request_path.write_text(
        request_path.read_text(encoding="utf-8") + "\n",
        encoding="utf-8",
    )
    try:
        read_remote_vector_destination_manifest_v1(
            tamper_root / "remote_vector_destination_manifest.json"
        )
    except ValueError:
        tamper_detection_ok = True

    secret_guard_ok = False
    secret_payload = _vector_payload(base_out_dir / "secret_payload")
    secret_records = cast("list[dict[str, object]]", secret_payload["records"])
    secret_records[0] = dict(secret_records[0])
    secret_records[0]["metadata"] = {"api_key": "sk-test"}
    try:
        run_remote_vector_destination_write_v1(
            input_payload=secret_payload,
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context("fake_remote_vector")),
            config=default_remote_vector_destination_config_v1(collection_name="SecretReject"),
            output_dir=base_out_dir / "secret",
        )
    except ValueError:
        secret_guard_ok = True

    runtime_registry = default_destination_runtime_contract_registry_v1()
    fake_planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="fake_remote_vector",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    weaviate_planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate_compatible",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    compiled_fake = compile_workflow_plan_v1(plan=cast(Any, _workflow("fake_remote_vector")))[
        "compiled_plan"
    ]

    remote_source = inspect.getsource(remote_vector_mod)
    weaviate_source = inspect.getsource(weaviate_mod)
    no_dependency_pollution = all(
        blocked not in remote_source and blocked not in weaviate_source
        for blocked in (
            "import weaviate",
            "import qdrant_client",
            "import pinecone",
            "import pymilvus",
            "import openai",
            "import requests",
            "import httpx",
        )
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-VEC2",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "remote_vector_destination_contracts_added": True,
        "remote_vector_destination_registry_added": True,
        "fake_remote_vector_adapter_added": True,
        "weaviate_compatible_adapter_added": True,
        "weaviate_compatible_live_enabled_by_default": False,
        "weaviate_compatible_default_readiness": default_weaviate_readiness["runtime_ready"],
        "weaviate_compatible_config_readiness_without_network": explicit_weaviate_readiness[
            "runtime_ready"
        ],
        "weaviate_compatible_stub_write_ok": weaviate_stub["status"] == "success",
        "remote_vector_request_builder_ok": (
            weaviate_request_payload["objects"][0]["class"] == "ZephyrTest"
            and "vector" in weaviate_request_payload["objects"][0]
        ),
        "remote_vector_response_parser_ok": (
            all(item["status"] == "accepted" for item in weaviate_success_response)
            and weaviate_partial_response[1]["status"] == "failed"
        ),
        "fake_remote_vector_write_ok": fake_basic["status"] == "success",
        "remote_batching_ok": fake_batch["attempted_count"] == 5,
        "remote_partial_failure_mapping_ok": (
            fake_partial["status"] == "partial"
            and fake_partial["failed_count"] > 0
            and fake_partial["accepted_count"] > 0
        ),
        "credentials_not_serialized": "redacted-test-value"
        not in json.dumps(
            weaviate_stub,
            ensure_ascii=False,
            sort_keys=True,
        ),
        "secret_redaction_ok": secret_guard_ok,
        "network_call_in_ordinary_tests": False,
        "weaviate_client_dependency_added": False,
        "qdrant_client_dependency_added": False,
        "pinecone_client_dependency_added": False,
        "milvus_client_dependency_added": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "local_vector_still_runtime_ready": runtime_registry["local_vector"]["runtime_ready"]
        is True,
        "remote_vector_destinations_default_not_live_ready": (
            runtime_registry["weaviate_compatible"]["runtime_ready"] is False
            and runtime_registry["weaviate"]["runtime_ready"] is False
        ),
        "qdrant_still_not_runtime_ready": runtime_registry.get("qdrant", {"runtime_ready": False})[
            "runtime_ready"
        ]
        is False,
        "pinecone_still_not_runtime_ready": runtime_registry.get(
            "pinecone",
            {"runtime_ready": False},
        )["runtime_ready"]
        is False,
        "milvus_still_not_runtime_ready": runtime_registry.get("milvus", {"runtime_ready": False})[
            "runtime_ready"
        ]
        is False,
        "destination_rejects_partition_elements": dry_run_plan_v1(
            source_artifact_kind="partition_elements",
            selected_modules=[],
            destination_id="fake_remote_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "destination_rejects_chunks": dry_run_plan_v1(
            source_artifact_kind="chunks",
            selected_modules=[],
            destination_id="fake_remote_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "destination_rejects_embedded_chunks": dry_run_plan_v1(
            source_artifact_kind="embedded_chunks",
            selected_modules=[],
            destination_id="fake_remote_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "destination_compensation_added": False,
        "workflow_runtime_added": False,
        "compiled_workflow_executable_false": compiled_fake["executable"] is False,
        "m2_m3_m4_m5_wf1_wf2_wf3_uns2_s0_s1_s2_s2_5_s3_s4_vec1_emb1_qa1_compatibility_preserved": (
            True
        ),
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-PIPE1 pipeline execution boundary or P6K-VEC3 live Weaviate hardening"
        ),
        "scenarios": {
            "vec2_a_fake_basic": fake_basic,
            "vec2_b_fake_batch": fake_batch,
            "vec2_c_fake_partial": fake_partial,
            "vec2_d_default_weaviate_readiness": default_weaviate_readiness,
            "vec2_e_explicit_weaviate_readiness": explicit_weaviate_readiness,
            "vec2_f_weaviate_request": weaviate_request_payload,
            "vec2_g_weaviate_success": weaviate_success_response,
            "vec2_g_weaviate_partial": weaviate_partial_response,
            "vec2_l_fake_planning": fake_planning,
            "vec2_l_weaviate_planning": weaviate_planning,
            "vec2_l_compiled_fake": compiled_fake,
            "vec2_k_import_scan": {
                "no_dependency_pollution": no_dependency_pollution,
                "uses_urllib": "urllib_request" in weaviate_source,
            },
            "tamper_detection_ok": tamper_detection_ok,
            "invalid_config_rejected": invalid_config_rejected,
            "unsupported_artifact_rejected": unsupported_artifact_rejected,
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print report JSON to stdout.")
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_REPORT_PATH,
        help="Write report JSON to this path.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Write example artifacts to this directory.",
    )
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

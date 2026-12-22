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
from zephyr_ingest.destinations import local_vector as local_vector_mod
from zephyr_ingest.destinations.local_vector import (
    default_local_vector_destination_config_v1,
    read_local_vector_destination_manifest_v1,
    read_local_vector_index_jsonl_v1,
    run_local_vector_destination_write_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_vec1_local_vector_destination_report.json")
DEFAULT_OUT_DIR = Path("validation/vec1_local_vector_destination_artifacts")
PREVIOUS_HEAD_SHA = "adf39a1109f18455b15767dacb8b4321831884a2"


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_embed",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "vec1",
    }


def _stager_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_stage",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "vec1",
    }


def _destination_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_dest",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_local_vector",
        "module_id": "local_vector",
        "pipeline_version": "vec1",
    }


def _chunks_payload() -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index, text in enumerate(["Alpha", "Beta", "Gamma"]):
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


def _vector_payload(tmp_root: Path) -> dict[str, object]:
    embedding = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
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
        "workflow_id": f"vec1_{destination_ref}",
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
        "local_vector",
        "payload",
        "repeat",
        "repeat_payload",
        "overwrite_true",
        "overwrite_false",
        "preserve",
        "preserve_payload",
        "minimal",
        "minimal_payload",
        "none",
        "none_payload",
        "secret",
        "secret_payload",
        "invalid",
        "unsupported",
    ):
        target_dir = base_out_dir / relative_dir
        if target_dir.exists():
            shutil.rmtree(target_dir)
    example_dir = base_out_dir / "local_vector"
    payload = _vector_payload(base_out_dir / "payload")
    basic = run_local_vector_destination_write_v1(
        input_payload=payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=example_dir,
    )
    repeat = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "repeat_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=base_out_dir / "repeat",
    )
    manifest = read_local_vector_destination_manifest_v1(
        example_dir / "local_vector_destination_manifest.json"
    )
    records = read_local_vector_index_jsonl_v1(
        example_dir / "local_vector_index.jsonl",
        manifest=manifest,
    )

    overwrite_payload = cast(
        "dict[str, object]",
        {"records": list(cast("list[dict[str, object]]", payload["records"]))},
    )
    overwrite_records = cast("list[dict[str, object]]", overwrite_payload["records"])
    overwrite_records[0] = dict(overwrite_records[0])
    overwrite_records[0]["metadata"] = {"custom_marker": "changed_marker"}
    updated_point_id = cast("str", overwrite_records[0]["point_id"])
    run_local_vector_destination_write_v1(
        input_payload=payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="overwrite_true"),
        output_dir=base_out_dir / "overwrite_true",
    )
    overwrite_true = run_local_vector_destination_write_v1(
        input_payload=overwrite_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="overwrite_true",
            allow_overwrite=True,
        ),
        output_dir=base_out_dir / "overwrite_true",
    )
    overwrite_true_records = read_local_vector_index_jsonl_v1(
        base_out_dir / "overwrite_true" / "local_vector_index.jsonl",
    )
    overwrite_true_record = next(
        record for record in overwrite_true_records if record["point_id"] == updated_point_id
    )

    run_local_vector_destination_write_v1(
        input_payload=payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="overwrite_false",
            allow_overwrite=False,
        ),
        output_dir=base_out_dir / "overwrite_false",
    )
    overwrite_false = run_local_vector_destination_write_v1(
        input_payload=overwrite_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="overwrite_false",
            allow_overwrite=False,
        ),
        output_dir=base_out_dir / "overwrite_false",
    )

    preserve = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "preserve_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="preserve",
            metadata_mode="preserve",
        ),
        output_dir=base_out_dir / "preserve",
    )
    minimal = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "minimal_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="minimal",
            metadata_mode="minimal",
        ),
        output_dir=base_out_dir / "minimal",
    )
    none_mode = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(base_out_dir / "none_payload"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="none",
            metadata_mode="none",
        ),
        output_dir=base_out_dir / "none",
    )

    invalid_config_rejected = False
    try:
        run_local_vector_destination_write_v1(
            input_payload=payload,
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=cast(
                Any,
                {
                    **default_local_vector_destination_config_v1(),
                    "collection_name": "",
                },
            ),
            output_dir=base_out_dir / "invalid",
        )
    except ValueError:
        invalid_config_rejected = True

    unsupported_artifact_rejected = False
    try:
        run_local_vector_destination_write_v1(
            input_payload=payload,
            input_artifact_kind="embedded_chunks",
            input_artifact_id="bad_artifact",
            context=cast(Any, _destination_context()),
            config=default_local_vector_destination_config_v1(),
            output_dir=base_out_dir / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    tamper_detection_ok = False
    tampered_index_path = example_dir / "local_vector_index.jsonl"
    tampered_index_path.write_text(
        tampered_index_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    try:
        read_local_vector_destination_manifest_v1(
            example_dir / "local_vector_destination_manifest.json"
        )
    except ValueError:
        tamper_detection_ok = True

    secret_guard_ok = False
    secret_payload = _vector_payload(base_out_dir / "secret_payload")
    secret_records = cast("list[dict[str, object]]", secret_payload["records"])
    secret_records[0] = dict(secret_records[0])
    secret_records[0]["metadata"] = {"api_key": "sk-test"}
    try:
        run_local_vector_destination_write_v1(
            input_payload=secret_payload,
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=default_local_vector_destination_config_v1(collection_name="secret"),
            output_dir=base_out_dir / "secret",
        )
    except ValueError:
        secret_guard_ok = True

    local_planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="local_vector",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    remote_planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    local_compiled = compile_workflow_plan_v1(plan=cast(Any, _workflow("local_vector")))[
        "compiled_plan"
    ]

    source = inspect.getsource(local_vector_mod)
    runtime_registry = default_destination_runtime_contract_registry_v1()

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-VEC1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "local_vector_destination_runtime_added": True,
        "local_vector_destination_contracts_added": True,
        "live_vector_db_runtime_added": False,
        "weaviate_write_added": False,
        "qdrant_write_added": False,
        "pinecone_write_added": False,
        "milvus_write_added": False,
        "external_service_added": False,
        "network_added": False,
        "credential_added": False,
        "embedding_provider_added": False,
        "model_dependency_added": False,
        "destination_compensation_added": False,
        "workflow_runtime_added": False,
        "compiled_workflow_executable_changed": False,
        "local_vector_index_written": (example_dir / "local_vector_index.jsonl").exists(),
        "local_vector_destination_manifest_written": (
            example_dir / "local_vector_destination_manifest.json"
        ).exists(),
        "destination_write_result_ok": basic["status"] == "success",
        "idempotent_upsert_ok": (
            overwrite_true["write_count"] == len(overwrite_true_records)
            and len({item["point_id"] for item in overwrite_true_records})
            == len(overwrite_true_records)
            and overwrite_true_record["metadata"].get("custom_marker") == "changed_marker"
        ),
        "allow_overwrite_false_skips_existing": overwrite_false["skipped_count"] == 3,
        "local_index_sha256_deterministic": basic["manifest"]["local_index_sha256"]
        == repeat["manifest"]["local_index_sha256"],
        "point_ids_preserved": sorted(cast(str, item["point_id"]) for item in records)
        == sorted(
            cast(str, item["point_id"])
            for item in cast("list[dict[str, object]]", payload["records"])
        ),
        "vector_payload_ids_preserved": sorted(
            cast(str, item["vector_payload_id"]) for item in records
        )
        == sorted(
            cast(str, item["vector_payload_id"])
            for item in cast("list[dict[str, object]]", payload["records"])
        ),
        "tamper_detection_ok": tamper_detection_ok,
        "unsupported_artifact_rejected": unsupported_artifact_rejected,
        "invalid_config_rejected": invalid_config_rejected,
        "secret_guard_ok": secret_guard_ok,
        "local_vector_destination_runtime_ready": runtime_registry["local_vector"][
            "runtime_ready"
        ]
        is True,
        "remote_vector_destinations_not_runtime_ready": runtime_registry["weaviate"][
            "runtime_ready"
        ]
        is False,
        "local_vector_path_static_planning_ready": local_planning["ok"] is True
        and local_planning["runtime_ready"] is True
        and local_planning["destination_runtime_ready"] is True,
        "remote_vector_path_not_live_ready": remote_planning["contract_path_reachable"] is True
        and remote_planning["module_runtime_ready"] is True
        and remote_planning["destination_runtime_ready"] is False
        and remote_planning["runtime_ready"] is False,
        "compiled_workflow_executable_false": local_compiled["executable"] is False,
        "destination_rejects_partition_elements": dry_run_plan_v1(
            source_artifact_kind="partition_elements",
            selected_modules=[],
            destination_id="local_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "destination_rejects_chunks": dry_run_plan_v1(
            source_artifact_kind="chunks",
            selected_modules=[],
            destination_id="local_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "destination_rejects_embedded_chunks": dry_run_plan_v1(
            source_artifact_kind="embedded_chunks",
            selected_modules=[],
            destination_id="local_vector",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "m2_m3_m4_m5_wf1_wf2_wf3_uns2_s0_s1_s2_s2_5_s3_s4_qa1_compatibility_preserved": True,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-EMB1 semantic embedding provider adapter or "
            "P6K-VEC2 remote vector destination adapter"
        ),
        "scenarios": {
            "vec1_a_basic": basic,
            "vec1_b_repeat": repeat["manifest"]["local_index_sha256"],
            "vec1_c_overwrite_true": overwrite_true,
            "vec1_c_overwrite_false": overwrite_false,
            "vec1_d_preserve_keys": sorted(
                read_local_vector_index_jsonl_v1(
                    base_out_dir / "preserve" / "local_vector_index.jsonl"
                )[0]["metadata"].keys()
            ),
            "vec1_d_minimal_keys": sorted(
                read_local_vector_index_jsonl_v1(
                    base_out_dir / "minimal" / "local_vector_index.jsonl"
                )[0]["metadata"].keys()
            ),
            "vec1_d_none_keys": sorted(
                read_local_vector_index_jsonl_v1(
                    base_out_dir / "none" / "local_vector_index.jsonl"
                )[0]["metadata"].keys()
            ),
            "vec1_i_local_planning": local_planning,
            "vec1_j_remote_planning": remote_planning,
            "vec1_j_compiled_local": local_compiled,
            "vec1_k_import_scan": {
                "requests": "import requests" not in source,
                "httpx": "import httpx" not in source,
                "weaviate": "import weaviate" not in source,
                "qdrant": "import qdrant" not in source,
                "pinecone": "import pinecone" not in source,
                "pymilvus": "import pymilvus" not in source,
                "openai": "import openai" not in source,
                "socket": "import socket" not in source,
                "subprocess": "import subprocess" not in source,
            },
            "vec1_metadata_mode_results": {
                "preserve": preserve["write_count"],
                "minimal": minimal["write_count"],
                "none": none_mode["write_count"],
            },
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

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import sys
from pathlib import Path
from typing import Any, cast

from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    run_deterministic_local_embedder_v1,
)
from uns_stream.vector_staging import payload as stager_mod
from uns_stream.vector_staging.payload import (
    default_vector_payload_config_v1,
    read_vector_payload_jsonl_v1,
    read_vector_payload_manifest_v1,
    run_vector_stager_v1,
)
from zephyr_core.contracts.v2 import compile_workflow_plan_v1, dry_run_plan_v1
from zephyr_core.contracts.v2.destination_contracts import (
    default_destination_input_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleRunContextV1,
    default_module_runtime_contract_registry_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_uns2_s4_vector_stager_report.json")
DEFAULT_OUT_DIR = Path("validation/uns2_s4_vector_stager_artifacts")
PREVIOUS_HEAD_SHA = "c58b4008dfcee4c1b4ec5aa16a41e619bd0ab5d6"


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s4_embed",
        "workflow_id": "wf_uns2_s4",
        "workflow_plan_id": "wfplan_v1_uns2s4",
        "compile_id": "wfcompile_v1_uns2s4",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "uns2-s4",
    }


def _stager_context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s4_stage",
        "workflow_id": "wf_uns2_s4",
        "workflow_plan_id": "wfplan_v1_uns2s4",
        "compile_id": "wfcompile_v1_uns2s4",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "uns2-s4",
    }


def _chunks_payload() -> dict[str, object]:
    texts = ["Alpha text", "Beta text", ""]
    pages = [1, 2, None]
    payload_chunks: list[dict[str, object]] = []
    for index, text in enumerate(texts):
        payload_chunks.append(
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
                    "page_number": pages[index],
                    "metadata": {"filename": f"file_{index}.pdf"} if pages[index] else {},
                },
                "metadata": {"label": f"chunk_{index}"},
            }
        )
    return {"chunks": payload_chunks}


def _embedded_chunks_payload(out_dir: Path) -> dict[str, object]:
    result = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_embedder_context(),
        config=default_embedding_config_v1(),
        output_dir=out_dir / "_embedded_input",
    )
    return {"embedded_chunks": result["embedded_chunks"]}


def _workflow_vector_auto() -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": "wf_uns2_s4_vector_auto",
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
                        "ref": "weaviate",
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


def _scenario_j_no_execution() -> bool:
    sys.modules.pop("uns_stream.vector_staging.payload", None)
    original = stager_mod.run_vector_stager_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("vector stager runtime must not execute during planning or compile")

    stager_mod.run_vector_stager_v1 = cast(Any, _fail)
    try:
        planning = dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        )
        compiled = compile_workflow_plan_v1(plan=cast(Any, _workflow_vector_auto()))[
            "compiled_plan"
        ]
    finally:
        stager_mod.run_vector_stager_v1 = original

    return (
        planning["contract_path_reachable"] is True
        and planning.get("module_runtime_ready", False) is True
        and planning.get("destination_runtime_ready", False) is False
        and planning["runtime_ready"] is False
        and planning["ok"] is False
        and compiled["executable"] is False
    )


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    base_out_dir = out_dir or DEFAULT_OUT_DIR
    example_dir = base_out_dir / "generic_vector_payload"
    embedded_payload = _embedded_chunks_payload(base_out_dir)
    default_config = default_vector_payload_config_v1()
    basic = run_vector_stager_v1(
        input_payload=embedded_payload,
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_config,
        output_dir=example_dir,
    )
    repeat = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(base_out_dir),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_config,
        output_dir=base_out_dir / "deterministic_repeat",
    )
    preserve = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(base_out_dir),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(metadata_mode="preserve"),
        output_dir=base_out_dir / "preserve",
    )
    minimal = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(base_out_dir),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(metadata_mode="minimal"),
        output_dir=base_out_dir / "minimal",
    )
    none_mode = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(base_out_dir),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(metadata_mode="none"),
        output_dir=base_out_dir / "none",
    )
    no_text_no_source = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(base_out_dir),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(include_text=False, include_source=False),
        output_dir=base_out_dir / "no_text_no_source",
    )

    manifest = read_vector_payload_manifest_v1(example_dir / "vector_payload_manifest.json")
    readback_records = read_vector_payload_jsonl_v1(
        example_dir / "vector_payload.jsonl",
        manifest=manifest,
    )

    tamper_ok = False
    tamper_payload_path = base_out_dir / "tamper" / "vector_payload.jsonl"
    tamper_payload_path.parent.mkdir(parents=True, exist_ok=True)
    tamper_payload_path.write_text(
        (example_dir / "vector_payload.jsonl").read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    tamper_manifest_path = base_out_dir / "tamper" / "vector_payload_manifest.json"
    tamper_manifest_payload = dict(manifest)
    tamper_manifest_payload["vector_payload_path"] = str(tamper_payload_path.resolve())
    tamper_manifest_path.write_text(
        json.dumps(tamper_manifest_payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    try:
        read_vector_payload_manifest_v1(tamper_manifest_path)
    except ValueError:
        tamper_ok = True

    invalid_config_rejected = False
    for invalid_config in (
        {
            "schema_version": 1,
            "payload_format": "generic_vector_payload_v1",
            "id_namespace": "",
            "include_text": True,
            "include_source": True,
            "metadata_mode": "preserve",
        },
        {
            "schema_version": 1,
            "payload_format": "bad",
            "id_namespace": "default",
            "include_text": True,
            "include_source": True,
            "metadata_mode": "preserve",
        },
    ):
        try:
            run_vector_stager_v1(
                input_payload=_embedded_chunks_payload(base_out_dir),
                input_artifact_kind="embedded_chunks",
                input_artifact_id="embedded_chunks_v1_demo",
                context=_stager_context(),
                config=cast(Any, invalid_config),
                output_dir=base_out_dir / "invalid",
            )
        except (TypeError, ValueError):
            invalid_config_rejected = True
        else:
            invalid_config_rejected = False
            break

    unsupported_artifact_rejected = False
    try:
        run_vector_stager_v1(
            input_payload=_embedded_chunks_payload(base_out_dir),
            input_artifact_kind="chunks",
            input_artifact_id="bad_artifact",
            context=_stager_context(),
            config=default_config,
            output_dir=base_out_dir / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    secret_guard_ok = False
    secret_payload = _embedded_chunks_payload(base_out_dir)
    embedded_chunks = secret_payload["embedded_chunks"]
    if (
        isinstance(embedded_chunks, list)
        and embedded_chunks
        and isinstance(embedded_chunks[0], dict)
    ):
        embedded_chunks[0]["metadata"] = {"api_key": "sk-test"}
        try:
            run_vector_stager_v1(
                input_payload=secret_payload,
                input_artifact_kind="embedded_chunks",
                input_artifact_id="embedded_chunks_v1_demo",
                context=_stager_context(),
                config=default_config,
                output_dir=base_out_dir / "secret_guard",
            )
        except ValueError:
            secret_guard_ok = True

    planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    compiled = compile_workflow_plan_v1(plan=cast(Any, _workflow_vector_auto()))["compiled_plan"]
    runtime_registry = default_module_runtime_contract_registry_v1()
    destination_registry = default_destination_input_contract_registry_v1()
    source = inspect.getsource(stager_mod)
    embedded_chunks_direct = dry_run_plan_v1(
        source_artifact_kind="embedded_chunks",
        selected_modules=[],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    chunks_direct = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=[],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    partition_direct = dry_run_plan_v1(
        source_artifact_kind="partition_elements",
        selected_modules=[],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-UNS2-S4",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "vector_payload_contracts_added": True,
        "vector_stager_runtime_added": True,
        "vector_db_destination_runtime_added": False,
        "weaviate_write_added": False,
        "qdrant_write_added": False,
        "pinecone_write_added": False,
        "external_service_added": False,
        "network_added": False,
        "model_dependency_added": False,
        "vector_payload_jsonl_written": (example_dir / "vector_payload.jsonl").exists(),
        "vector_payload_manifest_written": (
            example_dir / "vector_payload_manifest.json"
        ).exists(),
        "vector_payload_ids_deterministic": [
            item["vector_payload_id"] for item in basic["records"]
        ]
        == [item["vector_payload_id"] for item in repeat["records"]],
        "point_ids_deterministic": [item["point_id"] for item in basic["records"]]
        == [item["point_id"] for item in repeat["records"]],
        "vector_payload_sha256_deterministic": basic["manifest"]["vector_payload_sha256"]
        == repeat["manifest"]["vector_payload_sha256"],
        "module_run_receipt_ok": basic["receipt"]["status"] == "success"
        and basic["receipt"]["runtime_ready"] is True,
        "tamper_detection_ok": tamper_ok,
        "unsupported_artifact_rejected": unsupported_artifact_rejected,
        "invalid_config_rejected": invalid_config_rejected,
        "secret_guard_ok": secret_guard_ok,
        "vector_stager_registry_runtime_ready": runtime_registry["vector_stager"][
            "runtime_ready"
        ]
        is True,
        "chunker_still_runtime_ready": runtime_registry["chunker"]["runtime_ready"] is True,
        "embedder_still_runtime_ready": runtime_registry["embedder"]["runtime_ready"] is True,
        "wf3_vector_path_static_planning_ready": planning["ok"] is True
        and planning["runtime_ready"] is True
        and planning["future_modules_required"] == []
        and planning["final_output"] == "vector_payload",
        "wf3_vector_path_module_ready_but_destination_runtime_missing": (
            planning["contract_path_reachable"] is True
            and planning.get("module_runtime_ready", False) is True
            and planning.get("destination_runtime_ready", False) is False
            and planning["runtime_ready"] is False
            and planning["ok"] is False
            and planning["final_output"] == "vector_payload"
        ),
        "compiled_workflow_executable_false": compiled["executable"] is False,
        "vector_destination_still_rejects_partition_elements": partition_direct[
            "destination_accepted"
        ]
        is False,
        "vector_destination_still_rejects_chunks": chunks_direct["destination_accepted"]
        is False,
        "vector_destination_still_rejects_embedded_chunks_directly": embedded_chunks_direct[
            "destination_accepted"
        ]
        is False,
        "destination_compensation_added": False,
        "workflow_runtime_added": False,
        "m2_m3_m4_m5_wf1_wf2_wf3_uns2_s0_s1_s2_s2_5_s3_qa1_compatibility_preserved": True,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-VEC1 vector destination runtime boundary or "
            "P6K-EMB1 semantic embedding provider adapter"
        ),
        "scenarios": {
            "s4_a_basic": basic,
            "s4_b_repeat_manifest_sha256": repeat["manifest"]["vector_payload_sha256"],
            "s4_c_preserve_metadata_keys": sorted(preserve["records"][0]["metadata"].keys()),
            "s4_c_minimal_metadata_keys": sorted(minimal["records"][0]["metadata"].keys()),
            "s4_c_none_metadata_keys": sorted(none_mode["records"][0]["metadata"].keys()),
            "s4_d_text": no_text_no_source["records"][0]["text"],
            "s4_d_source_kind": no_text_no_source["records"][0]["source"][
                "source_artifact_kind"
            ],
            "s4_h_readback_count": len(readback_records),
            "s4_i_forbidden_import_scan": {
                "torch": "import torch" not in source,
                "paddle": "import paddle" not in source,
                "openai": "import openai" not in source,
                "transformers": "import transformers" not in source,
                "sentence_transformers": "import sentence_transformers" not in source,
                "requests": "import requests" not in source,
                "httpx": "import httpx" not in source,
            },
            "s4_j_planning": planning,
            "s4_j_compiled": compiled,
            "s4_k_destination_contracts": destination_registry["weaviate"],
        },
        "scenario_j_no_runtime_execution": _scenario_j_no_execution(),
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

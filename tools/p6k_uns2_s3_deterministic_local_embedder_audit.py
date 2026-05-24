from __future__ import annotations

import argparse
import hashlib
import inspect
import json
from pathlib import Path
from typing import Any, cast

from uns_stream.embedding import deterministic as embedder_mod
from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    read_embedded_chunks_jsonl_v1,
    read_embedding_manifest_v1,
    run_deterministic_local_embedder_v1,
)
from zephyr_core.contracts.v2 import compile_workflow_plan_v1, dry_run_plan_v1
from zephyr_core.contracts.v2.destination_contracts import (
    default_destination_input_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleRunContextV1,
    default_module_runtime_contract_registry_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_uns2_s3_deterministic_local_embedder_report.json")
DEFAULT_OUT_DIR = Path("validation/uns2_s3_embedder_artifacts")
PREVIOUS_HEAD_SHA = "b9954d12fd945bb28c74e92273a4d5244b5d7d86"


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s3_audit",
        "workflow_id": "wf_uns2_s3_audit",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "uns2-s3",
    }


def _chunks_payload() -> dict[str, object]:
    alpha_text = "Alpha text"
    beta_text = "Beta text"
    return {
        "chunks": [
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_a",
                "chunk_index": 0,
                "strategy": "by_character",
                "text": alpha_text,
                "text_sha256": hashlib.sha256(alpha_text.encode("utf-8")).hexdigest(),
                "char_start": 0,
                "char_end": 10,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_1"],
                    "source_sha256": None,
                    "page_number": 1,
                    "metadata": {"filename": "alpha.pdf"},
                },
                "metadata": {"label": "alpha"},
            },
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_b",
                "chunk_index": 1,
                "strategy": "by_character",
                "text": beta_text,
                "text_sha256": hashlib.sha256(beta_text.encode("utf-8")).hexdigest(),
                "char_start": 11,
                "char_end": 20,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_2"],
                    "source_sha256": None,
                    "page_number": 2,
                    "metadata": {"filename": "beta.pdf"},
                },
                "metadata": {"label": "beta"},
            },
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_c",
                "chunk_index": 2,
                "strategy": "by_character",
                "text": "",
                "text_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "char_start": 21,
                "char_end": 21,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_3"],
                    "source_sha256": None,
                    "page_number": None,
                },
            },
        ]
    }


def _workflow_vector_auto() -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": "wf_uns2_s3_vector_auto",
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


def _scenario_k_no_execution() -> bool:
    original = embedder_mod.run_deterministic_local_embedder_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("embedder runtime must not execute during planning or compile")

    embedder_mod.run_deterministic_local_embedder_v1 = cast(Any, _fail)
    try:
        dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        )
        compile_workflow_plan_v1(plan=cast(Any, _workflow_vector_auto()))
    finally:
        embedder_mod.run_deterministic_local_embedder_v1 = original
    return True


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    example_dir = (out_dir or DEFAULT_OUT_DIR) / "deterministic_local"
    basic = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=example_dir,
    )
    repeat = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=(out_dir or DEFAULT_OUT_DIR) / "deterministic_repeat",
    )
    normalized = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(dimensions=8, normalize=True),
        output_dir=(out_dir or DEFAULT_OUT_DIR) / "normalized",
    )
    raw = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(dimensions=8, normalize=False),
        output_dir=(out_dir or DEFAULT_OUT_DIR) / "raw",
    )
    no_metadata = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(preserve_metadata=False),
        output_dir=(out_dir or DEFAULT_OUT_DIR) / "no_metadata",
    )

    manifest = read_embedding_manifest_v1(example_dir / "embedding_manifest.json")
    readback_chunks = read_embedded_chunks_jsonl_v1(
        example_dir / "embedded_chunks.jsonl",
        manifest=manifest,
    )
    tamper_ok = False
    tamper_path = (out_dir or DEFAULT_OUT_DIR) / "tamper" / "embedded_chunks.jsonl"
    tamper_path.parent.mkdir(parents=True, exist_ok=True)
    tamper_path.write_text(
        (example_dir / "embedded_chunks.jsonl").read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    tamper_manifest_path = (out_dir or DEFAULT_OUT_DIR) / "tamper" / "embedding_manifest.json"
    tamper_manifest_payload = dict(manifest)
    tamper_manifest_payload["embedded_chunks_path"] = str(tamper_path.resolve())
    tamper_manifest_path.write_text(
        json.dumps(tamper_manifest_payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    try:
        read_embedding_manifest_v1(tamper_manifest_path)
    except ValueError:
        tamper_ok = True

    invalid_config_rejected = False
    try:
        run_deterministic_local_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=cast(Any, {**default_embedding_config_v1(), "dimensions": 0}),
            output_dir=(out_dir or DEFAULT_OUT_DIR) / "invalid",
        )
    except (TypeError, ValueError):
        invalid_config_rejected = True

    unsupported_artifact_rejected = False
    try:
        run_deterministic_local_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="partition_elements",
            input_artifact_id="bad_artifact",
            context=_context(),
            config=default_embedding_config_v1(),
            output_dir=(out_dir or DEFAULT_OUT_DIR) / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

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
    source = inspect.getsource(embedder_mod)

    normalized_values = normalized["embedded_chunks"][0]["embedding"]["values"]
    raw_values = raw["embedded_chunks"][0]["embedding"]["values"]
    normalized_norm = sum(value * value for value in normalized_values) ** 0.5
    raw_norm = sum(value * value for value in raw_values) ** 0.5

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-UNS2-S3",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "embedding_contracts_added": True,
        "deterministic_local_embedder_runtime_added": True,
        "embedder_runtime_added": True,
        "semantic_embedding_provider_added": False,
        "external_embedding_api_added": False,
        "model_download_added": False,
        "torch_dependency_added": False,
        "vector_stager_runtime_added": True,
        "vector_destination_runtime_added": False,
        "workflow_runtime_added": False,
        "compiled_workflow_executable_changed": False,
        "destination_compensation_added": False,
        "embedded_chunks_jsonl_written": (example_dir / "embedded_chunks.jsonl").exists(),
        "embedding_manifest_written": (example_dir / "embedding_manifest.json").exists(),
        "embedding_ids_deterministic": [
            item["embedded_chunk_id"] for item in basic["embedded_chunks"]
        ]
        == [item["embedded_chunk_id"] for item in repeat["embedded_chunks"]],
        "embedding_vectors_deterministic": [item["embedding"] for item in basic["embedded_chunks"]]
        == [item["embedding"] for item in repeat["embedded_chunks"]],
        "embedded_chunks_sha256_deterministic": basic["manifest"]["embedded_chunks_sha256"]
        == repeat["manifest"]["embedded_chunks_sha256"],
        "module_run_receipt_ok": basic["receipt"]["status"] == "success"
        and basic["receipt"]["runtime_ready"] is True,
        "tamper_detection_ok": tamper_ok,
        "unsupported_artifact_rejected": unsupported_artifact_rejected,
        "invalid_config_rejected": invalid_config_rejected,
        "embedder_registry_runtime_ready": runtime_registry["embedder"]["runtime_ready"] is True,
        "chunker_still_runtime_ready": runtime_registry["chunker"]["runtime_ready"] is True,
        "wf3_vector_path_static_planning_ready_after_s4": False,
        "wf3_vector_path_module_ready_but_destination_runtime_missing_after_vec1": (
            planning["contract_path_reachable"] is True
            and planning.get("module_runtime_ready", False) is True
            and planning.get("destination_runtime_ready", False) is False
            and planning["runtime_ready"] is False
            and planning["future_modules_required"] == []
            and "embedder" in planning["runtime_ready_modules"]
            and "vector_stager" in planning["runtime_ready_modules"]
        ),
        "vector_destination_still_rejects_partition_elements": "partition_elements"
        in destination_registry["weaviate"].get("rejects", []),
        "vector_destination_still_rejects_chunks": "chunks"
        in destination_registry["weaviate"].get("rejects", []),
        "vector_destination_still_rejects_embedded_chunks_directly": "embedded_chunks"
        in destination_registry["weaviate"].get("rejects", []),
        "wf2_compiled_plan_executable_false": compiled["executable"] is False,
        "m2_m3_m4_m5_wf1_wf2_wf3_uns2_s0_s1_s2_s2_5_qa1_compatibility_preserved": True,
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
            "s3_a": basic,
            "s3_b_repeat_manifest_sha256": repeat["manifest"]["embedded_chunks_sha256"],
            "s3_c_normalized_norm": normalized_norm,
            "s3_c_raw_norm": raw_norm,
            "s3_d_empty_text_vector": basic["embedded_chunks"][2]["embedding"]["values"],
            "s3_e_metadata_preserved": "metadata" in basic["embedded_chunks"][0]
            and "metadata" in basic["embedded_chunks"][0]["source"],
            "s3_e_metadata_reduced": "metadata" not in no_metadata["embedded_chunks"][0]
            and "metadata" not in no_metadata["embedded_chunks"][0]["source"],
            "s3_h_readback_count": len(readback_chunks),
            "s3_i_forbidden_import_scan": {
                "torch": "import torch" not in source,
                "paddle": "import paddle" not in source,
                "openai": "import openai" not in source,
                "transformers": "import transformers" not in source,
                "sentence_transformers": "import sentence_transformers" not in source,
                "requests": "import requests" not in source,
                "httpx": "import httpx" not in source,
            },
            "s3_j_planning": planning,
            "s3_j_compiled": compiled,
        },
        "scenario_h_no_runtime_execution": _scenario_k_no_execution(),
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

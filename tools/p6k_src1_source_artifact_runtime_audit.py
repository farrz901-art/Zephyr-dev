from __future__ import annotations

import argparse
import importlib
import json
import shutil
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    canonical_pipeline_json_v1,
    dry_run_plan_v1,
    source_artifact_read_result_to_pipeline_input_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1
from zephyr_ingest.sources.source_artifacts import (
    default_source_artifact_config_v1,
    read_source_artifact_v1,
)


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


emb1_audit = _import_audit_module("p6k_emb1_semantic_embedding_provider_adapter_audit")
pipe1_audit = _import_audit_module("p6k_pipe1_local_pipeline_execution_audit")
pipe2_audit = _import_audit_module("p6k_pipe2_plan_to_pipeline_bridge_audit")
vec2_audit = _import_audit_module("p6k_vec2_remote_vector_destination_adapter_audit")

DEFAULT_REPORT_PATH = Path("validation/p6k_src1_source_artifact_runtime_report.json")
DEFAULT_OUT_DIR = Path("validation/src1_source_artifact_artifacts")
PREVIOUS_HEAD_SHA = "f97b5ae79f568d8fb64a4b14d6e57946cd4a3177"
_TEXT_SHA_ALPHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
_TEXT_SHA_BETA = "f44e64e75f3948e9f73f8dfa94721c4ce8cbb4f265c4790c702b2d41cfbf2753"
_VECTOR_SHA = "b1957c9ccff6e9ac5a5d2e1bcc260ec633e3a4030e2db8279676c1ef602110ae"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical_pipeline_json_v1(payload, pretty=True), encoding="utf-8")


def _chunk_payload() -> dict[str, object]:
    return {
        "chunks": [
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_src1_demo",
                "chunk_index": 0,
                "strategy": "by_character",
                "text": "alpha",
                "text_sha256": _TEXT_SHA_ALPHA,
                "char_start": 0,
                "char_end": 5,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "part_demo",
                    "source_element_ids": ["el_1"],
                    "source_sha256": None,
                    "page_number": 1,
                },
                "metadata": {"section": "alpha"},
            }
        ]
    }


def _existing_chunk_payload() -> dict[str, object]:
    return {
        "records": [
            {
                "id": "legacy_chunk_1",
                "text": "beta",
                "text_sha256": _TEXT_SHA_BETA,
                "metadata": {"page_number": 2},
            }
        ]
    }


def _existing_vector_payload() -> dict[str, object]:
    return {
        "existing_vectors": [
            {
                "record_id": "vec_1",
                "text": "alpha",
                "vector": [0.1, 0.2],
                "vector_sha256": _VECTOR_SHA,
                "metadata": {"collection": "demo"},
            }
        ]
    }


def _pipeline_demo(
    *,
    read_result: dict[str, Any],
    provider_mode: str,
    destination_id: str,
    output_dir: Path,
) -> dict[str, Any]:
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    if mapping["ok"] is not True or mapping["pipeline_input_artifact"] is None:
        raise ValueError("Expected source artifact to map into pipeline input")
    pipeline_input = mapping["pipeline_input_artifact"]
    selected_modules = (
        ["chunker", "embedder", "vector_stager"]
        if pipeline_input["artifact_kind"] in {"text_documents", "partition_elements"}
        else ["embedder", "vector_stager"]
    )
    planning = dry_run_plan_v1(
        source_artifact_kind=pipeline_input["artifact_kind"],
        selected_modules=selected_modules,
        destination_id=destination_id,
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id=f"bridge_{destination_id}",
        input_artifact=cast("Any", pipeline_input),
        planning_diagnostic=planning,
        provider_mode=cast("Any", provider_mode),
        metadata={"collection_name": destination_id},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id=f"run_{destination_id}",
        pipeline_id=f"pipe_{destination_id}",
        output_dir=output_dir,
    )
    if bridge_result["ok"] is not True or bridge_result["pipeline_spec"] is None:
        raise ValueError("Expected PIPE2 bridge to generate a pipeline spec")
    _write_json(output_dir / "pipeline_spec.json", bridge_result["pipeline_spec"])
    pipeline_result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    return {
        "mapping": mapping,
        "planning": planning,
        "bridge_input": bridge_input,
        "bridge_result": bridge_result,
        "pipeline_result": pipeline_result,
    }


def _scenario_a(root: Path) -> dict[str, Any]:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_text_documents",
            source_id="src_inline_text_documents",
        ),
        inline_payload={
            "text_documents": [
                {
                    "document_id": "doc_1",
                    "text": "alpha",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "metadata": {"kind": "demo"},
                    "source": None,
                }
            ]
        },
        output_dir=root / "inline_text_documents",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {"read_result": read_result, "mapping": mapping}


def _scenario_b(root: Path) -> dict[str, Any]:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_partition_elements",
            source_id="src_inline_partition_elements",
        ),
        inline_payload={
            "elements": [
                {"element_id": "el_1", "text": "alpha", "metadata": {"page_number": 1}}
            ]
        },
        output_dir=root / "inline_partition_elements",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {"read_result": read_result, "mapping": mapping}


def _scenario_c(root: Path) -> dict[str, Any]:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_chunks",
            source_id="src_inline_chunks",
        ),
        inline_payload=_chunk_payload(),
        output_dir=root / "inline_chunks",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {"read_result": read_result, "mapping": mapping}


def _scenario_d(root: Path) -> dict[str, Any]:
    source_path = root / "demo.md"
    source_path.write_text("# Demo\n\nalpha beta\n", encoding="utf-8")
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="local_text_file",
            source_id="src_local_text_file",
            path=str(source_path),
        ),
        output_dir=root / "local_text_file",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {
        "read_result": read_result,
        "mapping": mapping,
        "source_path": str(source_path),
    }


def _scenario_e(root: Path) -> dict[str, Any]:
    rejections: list[str] = []
    for filename in ("demo.pdf", "demo.png", "demo.jpg", "demo.docx"):
        source_path = root / filename
        source_path.write_bytes(b"not-a-supported-text-file")
        try:
            read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id=filename.replace(".", "_"),
                    path=str(source_path),
                ),
                output_dir=root / filename.replace(".", "_"),
            )
        except ValueError:
            rejections.append(filename)
    return {"rejections": rejections}


def _scenario_f(root: Path) -> dict[str, Any]:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_chunk_records",
            source_id="src_existing_chunk_records",
        ),
        inline_payload=_existing_chunk_payload(),
        output_dir=root / "existing_chunk_records",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {"read_result": read_result, "mapping": mapping}


def _scenario_g(root: Path) -> dict[str, Any]:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_vector_records",
            source_id="src_existing_vector_records",
        ),
        inline_payload=_existing_vector_payload(),
        output_dir=root / "existing_vector_records",
    )
    mapping = source_artifact_read_result_to_pipeline_input_v1(result=cast("Any", read_result))
    return {"read_result": read_result, "mapping": mapping}


def _scenario_h(root: Path) -> dict[str, Any]:
    local_text = _scenario_d(root)
    demo = _pipeline_demo(
        read_result=cast("dict[str, Any]", local_text["read_result"]),
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=root / "local_text_file",
    )
    return {"source": local_text, **demo}


def _scenario_i(root: Path) -> dict[str, Any]:
    inline_chunks = _scenario_c(root)
    demo = _pipeline_demo(
        read_result=cast("dict[str, Any]", inline_chunks["read_result"]),
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=root / "inline_chunks",
    )
    return {"source": inline_chunks, **demo}


def _scenario_j(root: Path) -> dict[str, Any]:
    existing_chunks = _scenario_f(root)
    demo = _pipeline_demo(
        read_result=cast("dict[str, Any]", existing_chunks["read_result"]),
        provider_mode="fake_semantic",
        destination_id="fake_remote_vector",
        output_dir=root / "existing_chunk_records",
    )
    return {"source": existing_chunks, **demo}


def _scenario_k(root: Path) -> dict[str, Any]:
    failures: list[str] = []
    directory_path = root / "dir_input"
    directory_path.mkdir(parents=True, exist_ok=True)
    binary_path = root / "binary.txt"
    binary_path.write_bytes(b"\x00\x01binary")
    large_path = root / "large.txt"
    large_path.write_text("a" * 64, encoding="utf-8")

    checks = [
        (
            "secret_metadata",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="inline_text_documents",
                    source_id="src_secret_metadata",
                    metadata={"api_key": "sk-secret"},
                ),
                inline_payload={"text_documents": [{"text": "alpha"}]},
                output_dir=root / "secret_metadata",
            ),
        ),
        (
            "url_path",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id="src_url_path",
                    path="https://example.invalid/demo.txt",
                ),
                output_dir=root / "url_path",
            ),
        ),
        (
            "directory_path",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id="src_directory_path",
                    path=str(directory_path),
                ),
                output_dir=root / "directory_path",
            ),
        ),
        (
            "path_traversal",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id="src_path_traversal",
                    path="..\\unsafe.txt",
                ),
                output_dir=root / "path_traversal",
            ),
        ),
        (
            "unsupported_binary",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id="src_binary_path",
                    path=str(binary_path),
                ),
                output_dir=root / "unsupported_binary",
            ),
        ),
        (
            "oversized_file",
            lambda: read_source_artifact_v1(
                config=default_source_artifact_config_v1(
                    source_kind="local_text_file",
                    source_id="src_large_path",
                    path=str(large_path),
                    max_bytes=8,
                ),
                output_dir=root / "oversized_file",
            ),
        ),
    ]
    for name, action in checks:
        try:
            action()
        except (TypeError, ValueError):
            failures.append(name)
    return {"rejections": failures}


def _scenario_l(root: Path) -> dict[str, Any]:
    config = default_source_artifact_config_v1(
        source_kind="inline_chunks",
        source_id="src_deterministic",
    )
    left = read_source_artifact_v1(
        config=config,
        inline_payload=_chunk_payload(),
        output_dir=root / "left",
    )
    right = read_source_artifact_v1(
        config=config,
        inline_payload=_chunk_payload(),
        output_dir=root / "right",
    )
    return {"left": left, "right": right}


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    artifact_root = DEFAULT_OUT_DIR if out_dir is None else out_dir
    if artifact_root.exists():
        shutil.rmtree(artifact_root)
    artifact_root.mkdir(parents=True, exist_ok=True)

    scenario_a = _scenario_a(artifact_root)
    scenario_b = _scenario_b(artifact_root)
    scenario_c = _scenario_c(artifact_root)
    scenario_d = _scenario_d(artifact_root)
    scenario_e = _scenario_e(artifact_root)
    scenario_f = _scenario_f(artifact_root)
    scenario_g = _scenario_g(artifact_root)
    scenario_h = _scenario_h(artifact_root)
    scenario_i = _scenario_i(artifact_root)
    scenario_j = _scenario_j(artifact_root)
    scenario_k = _scenario_k(artifact_root)
    scenario_l = _scenario_l(artifact_root / "_determinism")

    pipe1_report = pipe1_audit.build_report(out_dir=artifact_root / "_pipe1_compat")
    pipe2_report = pipe2_audit.build_report(out_dir=artifact_root / "_pipe2_compat")
    vec2_report = vec2_audit.build_report(out_dir=artifact_root / "_vec2_compat")
    emb1_report = emb1_audit.build_report(out_dir=artifact_root / "_emb1_compat")

    local_text_read = cast("dict[str, Any]", scenario_d["read_result"])
    inline_chunks_read = cast("dict[str, Any]", scenario_c["read_result"])
    existing_chunks_read = cast("dict[str, Any]", scenario_f["read_result"])
    existing_vectors_read = cast("dict[str, Any]", scenario_g["read_result"])
    local_text_mapping = cast("dict[str, Any]", scenario_d["mapping"])
    inline_text_mapping = cast("dict[str, Any]", scenario_a["mapping"])
    inline_partition_mapping = cast("dict[str, Any]", scenario_b["mapping"])
    inline_chunks_mapping = cast("dict[str, Any]", scenario_c["mapping"])
    existing_chunks_mapping = cast("dict[str, Any]", scenario_f["mapping"])
    existing_vectors_mapping = cast("dict[str, Any]", scenario_g["mapping"])
    local_text_demo = cast("dict[str, Any]", scenario_h["pipeline_result"])
    inline_chunks_demo = cast("dict[str, Any]", scenario_i["pipeline_result"])
    existing_chunks_demo = cast("dict[str, Any]", scenario_j["pipeline_result"])
    determinism_left = cast("dict[str, Any]", scenario_l["left"])
    determinism_right = cast("dict[str, Any]", scenario_l["right"])

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-SRC1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "source_artifact_contracts_added": True,
        "source_artifact_runtime_added": True,
        "source_to_pipeline_mapper_added": True,
        "workflow_runtime_added": False,
        "dag_execution_added": False,
        "source_connector_platform_added": False,
        "network_call_in_ordinary_tests": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "unstructured_partition_execution_added": False,
        "ocr_execution_added": False,
        "local_text_file_to_text_documents_ok": (
            local_text_read["output_artifact_kind"] == "text_documents"
            and local_text_mapping["ok"] is True
        ),
        "inline_text_documents_ok": (
            cast("dict[str, Any]", scenario_a["read_result"])["output_artifact_kind"]
            == "text_documents"
            and inline_text_mapping["ok"] is True
        ),
        "inline_partition_elements_ok": (
            cast("dict[str, Any]", scenario_b["read_result"])["output_artifact_kind"]
            == "partition_elements"
            and inline_partition_mapping["ok"] is True
        ),
        "inline_chunks_ok": (
            inline_chunks_read["output_artifact_kind"] == "chunks"
            and inline_chunks_mapping["ok"] is True
        ),
        "existing_chunk_records_to_chunks_ok": (
            existing_chunks_read["output_artifact_kind"] == "chunks"
            and existing_chunks_mapping["ok"] is True
        ),
        "existing_vector_records_preserved_not_partitioned": (
            existing_vectors_read["output_artifact_kind"] == "existing_vector"
            and existing_vectors_mapping["ok"] is False
        ),
        "existing_vector_pipeline_mapping_deferred": (
            existing_vectors_mapping["reason_code"] == "existing_vector_pipeline_mapping_deferred"
        ),
        "unsupported_binary_file_rejected": "unsupported_binary" in cast(
            "list[str]", scenario_k["rejections"]
        ),
        "pdf_image_docx_rejected": len(cast("list[str]", scenario_e["rejections"])) == 4,
        "path_safety_ok": all(
            key in cast("list[str]", scenario_k["rejections"])
            for key in (
                "secret_metadata",
                "url_path",
                "directory_path",
                "path_traversal",
                "unsupported_binary",
                "oversized_file",
            )
        ),
        "secret_guard_ok": "secret_metadata" in cast("list[str]", scenario_k["rejections"]),
        "source_artifact_payload_written": all(
            path.exists()
            for path in (
                artifact_root / "local_text_file" / "source_artifact_payload.json",
                artifact_root / "inline_chunks" / "source_artifact_payload.json",
                artifact_root / "existing_chunk_records" / "source_artifact_payload.json",
                artifact_root / "existing_vector_records" / "source_artifact_payload.json",
            )
        ),
        "source_artifact_manifest_written": all(
            path.exists()
            for path in (
                artifact_root / "local_text_file" / "source_artifact_manifest.json",
                artifact_root / "inline_chunks" / "source_artifact_manifest.json",
                artifact_root / "existing_chunk_records" / "source_artifact_manifest.json",
                artifact_root / "existing_vector_records" / "source_artifact_manifest.json",
            )
        ),
        "source_payload_hash_deterministic": (
            determinism_left["manifest"]["payload_sha256"]
            == determinism_right["manifest"]["payload_sha256"]
            and determinism_left["manifest"]["config_sha256"]
            == determinism_right["manifest"]["config_sha256"]
            and determinism_left["output_artifact_id"] == determinism_right["output_artifact_id"]
        ),
        "source_to_pipeline_input_mapping_ok": all(
            result["ok"] is True
            for result in (
                inline_text_mapping,
                inline_partition_mapping,
                inline_chunks_mapping,
                local_text_mapping,
                existing_chunks_mapping,
            )
        )
        and existing_vectors_mapping["ok"] is False,
        "safe_source_to_pipe2_to_pipe1_demo_ok": (
            local_text_demo["status"] == "success"
            and inline_chunks_demo["status"] == "success"
            and existing_chunks_demo["status"] == "success"
        ),
        "local_text_file_pipeline_demo_ok": local_text_demo["status"] == "success",
        "inline_chunks_pipeline_demo_ok": inline_chunks_demo["status"] == "success",
        "existing_chunk_records_pipeline_demo_ok": existing_chunks_demo["status"] == "success",
        "pipe1_compatibility": pipe1_report["pipeline_a_deterministic_local_to_local_vector_ok"]
        is True,
        "pipe2_compatibility": pipe2_report["bridge_k_generated_spec_execution_ok"] is True,
        "vec2_compatibility": vec2_report["fake_remote_vector_write_ok"] is True,
        "emb1_compatibility": emb1_report["fake_semantic_adapter_ok"] is True,
        "s2_s3_s4_vec1_compatibility": (
            pipe1_report["s2_chunker_compatibility"] is True
            and pipe1_report["s3_embedder_compatibility"] is True
            and pipe1_report["s4_vector_stager_compatibility"] is True
            and pipe1_report["vec1_local_vector_compatibility"] is True
        ),
        "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved": pipe2_report[
            "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved"
        ]
        is True,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-SRC2 local file artifact to partition boundary or "
            "P6K-PIPE3 controlled workflow runner boundary"
        ),
        "scenarios": {
            "src1_a": scenario_a,
            "src1_b": scenario_b,
            "src1_c": scenario_c,
            "src1_d": scenario_d,
            "src1_e": scenario_e,
            "src1_f": scenario_f,
            "src1_g": scenario_g,
            "src1_h": scenario_h,
            "src1_i": scenario_i,
            "src1_j": scenario_j,
            "src1_k": scenario_k,
            "src1_l": scenario_l,
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Print the JSON report to stdout")
    parser.add_argument("--out", type=Path, default=None, help="Optional path to write the report")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Optional directory to write example source and pipeline artifacts",
    )
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    report_json = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(report_json, encoding="utf-8")
    if args.json or args.out is None:
        print(report_json, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

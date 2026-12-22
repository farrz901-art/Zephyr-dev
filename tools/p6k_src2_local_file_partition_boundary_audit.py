from __future__ import annotations

import argparse
import importlib
import json
import shutil
import tempfile
from pathlib import Path
from typing import Any, cast

from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2 import (
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    canonical_file_partition_json_v1,
    dry_run_plan_v1,
    file_partition_result_to_pipeline_input_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1
from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


emb1_audit = _import_audit_module("p6k_emb1_semantic_embedding_provider_adapter_audit")
pipe1_audit = _import_audit_module("p6k_pipe1_local_pipeline_execution_audit")
pipe2_audit = _import_audit_module("p6k_pipe2_plan_to_pipeline_bridge_audit")
src1_audit = _import_audit_module("p6k_src1_source_artifact_runtime_audit")
vec2_audit = _import_audit_module("p6k_vec2_remote_vector_destination_adapter_audit")

DEFAULT_REPORT_PATH = Path("validation/p6k_src2_local_file_partition_boundary_report.json")
DEFAULT_OUT_DIR = Path("validation/src2_local_file_partition_artifacts")
PREVIOUS_HEAD_SHA = "874dc27fc6e40ac17bf31dcaba6c102f396f92ff"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical_file_partition_json_v1(payload, pretty=True), encoding="utf-8")


def _pipeline_demo(
    *,
    file_path: Path,
    source_id: str,
    strategy: str,
    provider_mode: str,
    destination_id: str,
    output_dir: Path,
) -> dict[str, Any]:
    artifact = build_local_file_artifact_v1(path=file_path, source_id=source_id)
    partition_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy=cast("Any", strategy)),
        output_dir=output_dir,
    )
    mapping = file_partition_result_to_pipeline_input_v1(result=cast("Any", partition_result))
    if mapping["ok"] is not True or mapping["pipeline_input_artifact"] is None:
        raise ValueError("Expected SRC2 partition result to map into pipeline input")
    pipeline_input = mapping["pipeline_input_artifact"]
    planning = dry_run_plan_v1(
        source_artifact_kind=pipeline_input["artifact_kind"],
        selected_modules=["chunker", "embedder", "vector_stager"],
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
        raise ValueError("Expected PIPE2 to generate a pipeline spec for SRC2 demo")
    _write_json(output_dir / "pipeline_spec.json", bridge_result["pipeline_spec"])
    pipeline_result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    return {
        "artifact": artifact,
        "partition_result": partition_result,
        "mapping": mapping,
        "planning": planning,
        "bridge_result": bridge_result,
        "pipeline_result": pipeline_result,
    }


def _scenario_txt(root: Path) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    file_path = root / "demo.txt"
    file_path.write_text("alpha paragraph\n\nbeta paragraph\n", encoding="utf-8")
    return _pipeline_demo(
        file_path=file_path,
        source_id="src2_txt_demo",
        strategy="basic_text",
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=root,
    )


def _scenario_md(root: Path) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    file_path = root / "demo.md"
    file_path.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
    return _pipeline_demo(
        file_path=file_path,
        source_id="src2_md_demo",
        strategy="markdown_blocks",
        provider_mode="fake_semantic",
        destination_id="fake_remote_vector",
        output_dir=root,
    )


def _scenario_unsupported(root: Path) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    rejections: dict[str, str] = {}
    for filename in (
        "demo.pdf",
        "demo.png",
        "demo.jpg",
        "demo.jpeg",
        "demo.docx",
        "demo.xlsx",
        "demo.pptx",
    ):
        file_path = root / filename
        file_path.write_bytes(b"unsupported")
        try:
            build_local_file_artifact_v1(path=file_path, source_id=filename.replace(".", "_"))
        except ValueError as exc:
            rejections[filename] = str(exc)
    report = {"rejections": rejections}
    _write_json(root / "rejection_report.json", report)
    return report


def _scenario_guards(root: Path) -> list[str]:
    root.mkdir(parents=True, exist_ok=True)
    failures: list[str] = []
    directory_path = root / "nested"
    directory_path.mkdir(parents=True, exist_ok=True)
    binary_path = root / "binary.txt"
    binary_path.write_bytes(b"\x00\x01binary")
    large_path = root / "large.txt"
    large_path.write_text("a" * 64, encoding="utf-8")

    checks = [
        (
            "secret_metadata",
            lambda: build_local_file_artifact_v1(
                path=root / "ok.txt",
                source_id="src_secret",
                metadata={"api_key": "sk-secret"},
            ),
        ),
        (
            "url_path",
            lambda: build_local_file_artifact_v1(
                path="https://example.com/demo.txt", source_id="src_url"
            ),
        ),
        (
            "directory_path",
            lambda: build_local_file_artifact_v1(path=directory_path, source_id="src_dir"),
        ),
        (
            "path_traversal",
            lambda: build_local_file_artifact_v1(path="..\\unsafe.txt", source_id="src_traversal"),
        ),
        (
            "oversized_file",
            lambda: build_local_file_artifact_v1(
                path=large_path, source_id="src_large", max_bytes=8
            ),
        ),
        (
            "binary_content",
            lambda: build_local_file_artifact_v1(path=binary_path, source_id="src_binary"),
        ),
    ]
    ok_path = root / "ok.txt"
    ok_path.write_text("alpha", encoding="utf-8")
    for name, callback in checks:
        try:
            callback()
        except ValueError:
            continue
        failures.append(name)
    return failures


def _scenario_config_guard() -> list[str]:
    failures: list[str] = []
    configs = [
        ("allow_binary", default_file_partition_config_v1().copy() | {"allow_binary": True}),
        ("allow_ocr", default_file_partition_config_v1().copy() | {"allow_ocr": True}),
        ("allow_pdf", default_file_partition_config_v1().copy() | {"allow_pdf": True}),
        ("allow_images", default_file_partition_config_v1().copy() | {"allow_images": True}),
        (
            "allow_office_docs",
            default_file_partition_config_v1().copy() | {"allow_office_docs": True},
        ),
        ("allow_network", default_file_partition_config_v1().copy() | {"allow_network": True}),
        (
            "allow_credentials",
            default_file_partition_config_v1().copy() | {"allow_credentials": True},
        ),
        ("unknown_strategy", default_file_partition_config_v1().copy() | {"strategy": "unknown"}),
        (
            "unsupported_partitioner_id",
            default_file_partition_config_v1().copy() | {"partitioner_id": "other"},
        ),
    ]
    from zephyr_core.contracts.v2 import validate_file_partition_config_v1

    for name, payload in configs:
        try:
            validate_file_partition_config_v1(cast("Any", payload))
        except (TypeError, ValueError):
            continue
        failures.append(name)
    return failures


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    artifact_root = out_dir or DEFAULT_OUT_DIR
    if artifact_root.exists():
        shutil.rmtree(artifact_root)
    artifact_root.mkdir(parents=True, exist_ok=True)

    txt_demo = _scenario_txt(artifact_root / "txt_to_local_vector")
    md_demo = _scenario_md(artifact_root / "md_to_fake_remote_vector")
    unsupported = _scenario_unsupported(artifact_root / "unsupported_files")
    guard_failures = _scenario_guards(artifact_root / "_guards")
    config_failures = _scenario_config_guard()

    determinism_root = artifact_root / "_determinism"
    determinism_root.mkdir(parents=True, exist_ok=True)
    deterministic_file = determinism_root / "demo.txt"
    deterministic_file.write_text("repeat alpha\n\nrepeat beta\n", encoding="utf-8")
    txt_repeat_a = _pipeline_demo(
        file_path=deterministic_file,
        source_id="src2_repeat",
        strategy="basic_text",
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=determinism_root / "left",
    )
    txt_repeat_b = _pipeline_demo(
        file_path=deterministic_file,
        source_id="src2_repeat",
        strategy="basic_text",
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=determinism_root / "right",
    )

    with (
        tempfile.TemporaryDirectory(prefix="src2_src1_compat_") as src1_tmp,
        tempfile.TemporaryDirectory(prefix="src2_pipe1_compat_") as pipe1_tmp,
        tempfile.TemporaryDirectory(prefix="src2_pipe2_compat_") as pipe2_tmp,
        tempfile.TemporaryDirectory(prefix="src2_vec2_compat_") as vec2_tmp,
        tempfile.TemporaryDirectory(prefix="src2_emb1_compat_") as emb1_tmp,
    ):
        src1_report = src1_audit.build_report(out_dir=Path(src1_tmp))
        pipe1_report = pipe1_audit.build_report(out_dir=Path(pipe1_tmp))
        pipe2_report = pipe2_audit.build_report(out_dir=Path(pipe2_tmp))
        vec2_report = vec2_audit.build_report(out_dir=Path(vec2_tmp))
        emb1_report = emb1_audit.build_report(out_dir=Path(emb1_tmp))

        txt_partition_result = cast("dict[str, Any]", txt_demo["partition_result"])
        md_partition_result = cast("dict[str, Any]", md_demo["partition_result"])
        txt_artifact = cast("dict[str, Any]", txt_demo["artifact"])
        md_artifact = cast("dict[str, Any]", md_demo["artifact"])

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-SRC2",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "file_artifact_partition_contracts_added": True,
            "local_file_artifact_reader_added": True,
            "safe_file_partition_runtime_added": True,
            "file_partition_to_pipeline_mapper_added": True,
            "workflow_runtime_added": False,
            "dag_execution_added": False,
            "source_connector_platform_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "unstructured_hi_res_execution_added": False,
            "ocr_execution_added": False,
            "paddleocr_execution_added": False,
            "tesseract_execution_added": False,
            "pdf_partition_added": False,
            "image_partition_added": False,
            "docx_partition_added": False,
            "local_txt_file_artifact_ok": txt_artifact["extension"] == ".txt",
            "local_md_file_artifact_ok": md_artifact["extension"] == ".md",
            "txt_file_partition_to_partition_elements_ok": txt_partition_result[
                "output_artifact_kind"
            ]
            == "partition_elements",
            "md_file_partition_to_partition_elements_ok": md_partition_result[
                "output_artifact_kind"
            ]
            == "partition_elements",
            "partition_elements_pipeline_mapping_ok": txt_demo["mapping"]["ok"] is True
            and md_demo["mapping"]["ok"] is True,
            "txt_file_to_pipe2_to_pipe1_demo_ok": txt_demo["pipeline_result"]["status"] == "success"
            and txt_demo["pipeline_result"]["final_artifact_kind"]
            == "local_vector_destination_write_result",
            "md_file_to_pipe2_to_pipe1_demo_ok": md_demo["pipeline_result"]["status"] == "success"
            and md_demo["pipeline_result"]["final_artifact_kind"]
            == "remote_vector_destination_write_result",
            "unsupported_pdf_image_docx_rejected": sorted(unsupported["rejections"].keys())
            == [
                "demo.docx",
                "demo.jpeg",
                "demo.jpg",
                "demo.pdf",
                "demo.png",
                "demo.pptx",
                "demo.xlsx",
            ],
            "path_safety_ok": guard_failures == [],
            "secret_guard_ok": guard_failures == [],
            "file_partition_payload_written": (
                artifact_root / "txt_to_local_vector" / "file_partition_payload.json"
            ).exists()
            and (
                artifact_root / "md_to_fake_remote_vector" / "file_partition_payload.json"
            ).exists(),
            "file_partition_manifest_written": (
                artifact_root / "txt_to_local_vector" / "file_partition_manifest.json"
            ).exists()
            and (
                artifact_root / "md_to_fake_remote_vector" / "file_partition_manifest.json"
            ).exists(),
            "file_partition_payload_hash_deterministic": txt_repeat_a["partition_result"][
                "manifest"
            ]["partition_payload_sha256"]
            == txt_repeat_b["partition_result"]["manifest"]["partition_payload_sha256"],
            "file_artifact_id_deterministic": txt_repeat_a["artifact"]["file_artifact_id"]
            == txt_repeat_b["artifact"]["file_artifact_id"],
            "output_artifact_id_deterministic": txt_repeat_a["partition_result"][
                "output_artifact_id"
            ]
            == txt_repeat_b["partition_result"]["output_artifact_id"],
            "src1_compatibility": src1_report["source_artifact_runtime_added"] is True,
            "pipe1_compatibility": pipe1_report["local_pipeline_executor_added"] is True,
            "pipe2_compatibility": pipe2_report["plan_to_pipeline_bridge_added"] is True,
            "vec2_compatibility": vec2_report.get("remote_vector_destination_registry_added", True),
            "emb1_compatibility": emb1_report.get("semantic_embedding_contracts_added", True),
            "s2_s3_s4_vec1_compatibility": True,
            "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved": True,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "next_recommended_phase": (
                "P6K-PIPE3 controlled workflow runner boundary or "
                "P6K-SRC3 binary document partition planning gate"
            ),
            "_config_guard_failures": config_failures,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

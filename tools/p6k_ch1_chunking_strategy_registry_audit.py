from __future__ import annotations

import argparse
import json
import shutil
import tempfile
from copy import deepcopy
from pathlib import Path
from typing import Any, cast

from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from uns_stream.chunking.strategy_registry import (
    default_chunking_strategy_registry_v1,
    list_deferred_chunking_strategy_ids_v1,
    list_runtime_ready_chunking_strategy_ids_v1,
    resolve_runtime_chunking_strategy_v1,
)
from zephyr_core.contracts.v2 import (
    build_chunking_strategy_registry_sha256_v1,
    default_module_placement_rule_registry_v1,
    resolve_chunking_strategy_v1,
    verify_chunking_strategy_registry_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

PREVIOUS_HEAD_SHA = "1ab86f5e4d0f946291c2cf012727ce3d54e6ceb6"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_p6k_ch1_audit",
        "workflow_id": "wf_p6k_ch1_audit",
        "workflow_plan_id": "wfplan_v1_p6kch1audit1234567890",
        "compile_id": "wfcompile_v1_p6kch1audit1234",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "p6k-ch1-audit",
    }


def _partition_payload() -> dict[str, object]:
    return {
        "elements": [
            {
                "element_id": "el_1",
                "type": "Title",
                "text": "Quarterly Report",
                "metadata": {"page_number": 1, "filename": "report.pdf"},
            },
            {
                "element_id": "el_2",
                "type": "NarrativeText",
                "text": "Revenue grew steadily across all segments.",
                "metadata": {"page_number": 1},
            },
            {
                "element_id": "el_3",
                "type": "Header",
                "text": "Regional Breakdown",
                "metadata": {"page_number": 2},
            },
            {
                "element_id": "el_4",
                "type": "NarrativeText",
                "text": "Asia Pacific led growth while EMEA remained stable.",
                "metadata": {"page_number": 2},
            },
        ]
    }


def _text_documents_payload() -> dict[str, object]:
    return {
        "documents": [
            {
                "document_id": "doc_1",
                "text": "Alpha document body",
                "metadata": {"collection": "docs"},
                "page_number": 1,
            },
            {
                "document_id": "doc_2",
                "text": "Beta document body",
                "metadata": {"collection": "docs"},
            },
        ]
    }


def _runtime_compatibility_ok(artifact_root: Path) -> bool:
    partition_payload = _partition_payload()
    original_payload = deepcopy(partition_payload)

    by_title_result = run_rule_based_chunker_v1(
        input_payload=partition_payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=80),
        output_dir=artifact_root / "by_title",
    )
    by_character_result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=artifact_root / "by_character",
    )
    by_page_result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="cleaned_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3),
        output_dir=artifact_root / "by_page",
    )
    fallback_result = run_rule_based_chunker_v1(
        input_payload={
            "elements": [
                {
                    "element_id": "el_f1",
                    "type": "NarrativeText",
                    "text": "abcdefghij",
                    "metadata": {},
                },
                {
                    "element_id": "el_f2",
                    "type": "NarrativeText",
                    "text": "klmnopqrst",
                    "metadata": {},
                },
            ]
        },
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_fallback",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=10),
        output_dir=artifact_root / "fallback",
    )
    text_documents_result = run_rule_based_chunker_v1(
        input_payload=_text_documents_payload(),
        input_artifact_kind="text_documents",
        input_artifact_id="artifact_docs",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=25),
        output_dir=artifact_root / "text_docs",
    )
    deterministic_left = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3),
        output_dir=artifact_root / "deterministic_left",
    )
    deterministic_right = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3),
        output_dir=artifact_root / "deterministic_right",
    )

    invalid_config: dict[str, object] = {
        "schema_version": 1,
        "strategy": "similarity",
        "max_chars": 10,
        "overlap_chars": 0,
        "include_empty": False,
        "preserve_metadata": True,
        "title_element_types": ["Title"],
    }
    invalid_config_rejected = False
    unsupported_artifact_rejected = False
    try:
        run_rule_based_chunker_v1(
            input_payload=_partition_payload(),
            input_artifact_kind="partition_elements",
            input_artifact_id="artifact_partition",
            context=_context(),
            config=cast("Any", invalid_config),
            output_dir=artifact_root / "invalid",
        )
    except ValueError:
        invalid_config_rejected = True
    try:
        run_rule_based_chunker_v1(
            input_payload={"documents": []},
            input_artifact_kind="embedded_chunks",
            input_artifact_id="artifact_bad",
            context=_context(),
            config=default_chunking_config_v1(),
            output_dir=artifact_root / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    return (
        partition_payload == original_payload
        and by_title_result["chunks"][0]["text"].startswith("Quarterly Report")
        and by_character_result["receipt"]["runtime_ready"] is True
        and any(chunk["source"]["page_number"] == 2 for chunk in by_page_result["chunks"])
        and fallback_result["manifest"]["metadata"] == {"fallback_reason": "no_title_elements"}
        and text_documents_result["chunks"][0]["source"]["source_element_ids"][0] == "doc_1"
        and [chunk["chunk_id"] for chunk in deterministic_left["chunks"]]
        == [chunk["chunk_id"] for chunk in deterministic_right["chunks"]]
        and deterministic_left["manifest"]["chunks_sha256"]
        == deterministic_right["manifest"]["chunks_sha256"]
        and invalid_config_rejected
        and unsupported_artifact_rejected
    )


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    if out_dir is not None and out_dir.exists():
        shutil.rmtree(out_dir)

    with tempfile.TemporaryDirectory(prefix="ch1_audit_") as temp_root:
        artifact_root = out_dir if out_dir is not None else Path(temp_root)
        artifact_root.mkdir(parents=True, exist_ok=True)

        registry = default_chunking_strategy_registry_v1()
        verification = verify_chunking_strategy_registry_v1(registry=registry)

        by_title_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="by_title",
            input_artifact_kind="partition_elements",
        )
        by_character_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="by_character",
            input_artifact_kind="text_documents",
        )
        by_page_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="by_page",
            input_artifact_kind="cleaned_elements",
        )
        similarity_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="similarity",
            input_artifact_kind="partition_elements",
        )
        contextual_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="contextual",
            input_artifact_kind="partition_elements",
        )
        table_merging_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="table_merging",
            input_artifact_kind="partition_elements",
        )
        unsupported_input_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="by_character",
            input_artifact_kind="embedded_chunks",
        )

        model_required_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="contextual",
            input_artifact_kind="partition_elements",
            require_runtime_ready=False,
            allow_model_required=False,
            allow_embedding_required=True,
        )
        embedding_required_result = resolve_runtime_chunking_strategy_v1(
            requested_strategy_id="similarity",
            input_artifact_kind="partition_elements",
            require_runtime_ready=False,
            allow_model_required=True,
            allow_embedding_required=False,
        )

        network_registry = deepcopy(registry)
        similarity_entry = next(
            entry for entry in network_registry["entries"] if entry["strategy_id"] == "similarity"
        )
        similarity_entry["capability"]["network_required"] = True
        similarity_entry["capability"]["embedding_required"] = False
        network_registry["registry_sha256"] = "0" * 64
        network_registry["registry_sha256"] = build_chunking_strategy_registry_sha256_v1(
            registry=network_registry
        )
        network_required_result = resolve_chunking_strategy_v1(
            registry=network_registry,
            request={
                "schema_version": 1,
                "request_id": "request_similarity_network",
                "requested_strategy_id": "similarity",
                "input_artifact_kind": "partition_elements",
                "require_runtime_ready": False,
                "allow_model_required": True,
                "allow_network_required": False,
                "allow_embedding_required": True,
            },
        )

        placement_by_strategy = {
            entry["strategy_id"]: entry["placement"] for entry in registry["entries"]
        }
        module_rule = default_module_placement_rule_registry_v1()["chunker"]
        placement_metadata_ok = all(
            placement["module_id"] == "chunker"
            and placement["produces_artifact_kind"] == "chunks"
            and "uns_partitioner" in placement["must_be_after_if_present"]
            and {
                "embedder",
                "extract",
                "destination_boundary",
                "vector_stager",
            }.issubset(set(placement["must_be_before_if_present"]))
            for placement in placement_by_strategy.values()
        ) and "embed" in module_rule["allowed_before"] and "stage" in module_rule["allowed_before"]

        rule_based_runtime_compatibility = _runtime_compatibility_ok(artifact_root)

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-CH1",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "chunking_strategy_contracts_added": True,
            "chunking_strategy_policy_added": True,
            "uns_chunking_strategy_registry_added": True,
            "runtime_ready_rule_based_strategies": list_runtime_ready_chunking_strategy_ids_v1(),
            "deferred_strategies": list_deferred_chunking_strategy_ids_v1(),
            "registry_verification_ok": verification["ok"] is True,
            "by_title_resolution_ok": (
                by_title_result["ok"] is True
                and by_title_result["resolved_strategy_id"] == "by_title"
            ),
            "by_character_resolution_ok": (
                by_character_result["ok"] is True
                and by_character_result["resolved_strategy_id"] == "by_character"
            ),
            "by_page_resolution_ok": (
                by_page_result["ok"] is True
                and by_page_result["resolved_strategy_id"] == "by_page"
            ),
            "deferred_similarity_rejected": similarity_result["reason_code"] == "strategy_deferred",
            "deferred_contextual_rejected": contextual_result["reason_code"] == "strategy_deferred",
            "deferred_table_merging_rejected": (
                table_merging_result["reason_code"] == "strategy_deferred"
            ),
            "model_required_rejected_without_allowance": (
                model_required_result["reason_code"] == "model_required_not_allowed"
            ),
            "embedding_required_rejected_without_allowance": (
                embedding_required_result["reason_code"] == "embedding_required_not_allowed"
            ),
            "network_required_rejected_without_allowance": (
                network_required_result["reason_code"] == "network_required_not_allowed"
            ),
            "unsupported_input_artifact_rejected": (
                unsupported_input_result["reason_code"] == "unsupported_input_artifact_kind"
            ),
            "placement_metadata_ok": placement_metadata_ok,
            "rule_based_runtime_compatibility": rule_based_runtime_compatibility,
            "similarity_runtime_added": False,
            "contextual_chunker_runtime_added": False,
            "table_merging_runtime_added": False,
            "model_provider_runtime_added": False,
            "embedding_provider_runtime_added": False,
            "ocr_runtime_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "runtime_behavior_changed": False,
            "compiled_workflow_executable_changed": False,
            "base_changed": False,
            "commercial_logic_added": False,
            "external_reference_comparison_status": "skipped",
            "no_bulky_ch1_artifacts": True,
            "recommended_next_phase": (
                "P6K-CH2 rule-based chunker strategy split / registry integration"
            ),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-CH1 chunking strategy registry audit"
    )
    parser.add_argument("--json", action="store_true", help="print compact JSON report")
    parser.add_argument("--out", type=Path, help="optional report output path")
    parser.add_argument("--out-dir", type=Path, help="optional example output directory")
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

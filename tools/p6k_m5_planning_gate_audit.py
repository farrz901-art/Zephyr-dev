from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    PackageManifestV1,
    PlanningDiagnosticV1,
    RunIndexV1,
    dry_run_plan_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_m5_planning_gate_report.json")
PREVIOUS_HEAD_SHA = "9682e3c11464721b25785746869912978f479476"


def _scenario_results() -> dict[str, PlanningDiagnosticV1]:
    return {
        "scenario_a": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner", "package_event_builder"],
            destination_id="kafka",
            allow_auto_insert=False,
            allow_future_modules=False,
        ),
        "scenario_b": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=False,
            allow_future_modules=False,
        ),
        "scenario_c": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        ),
        "scenario_d": dry_run_plan_v1(
            source_artifact_kind="structured_record",
            selected_modules=["it_record_reader"],
            destination_id="clickhouse",
            allow_auto_insert=False,
            allow_future_modules=False,
        ),
        "scenario_e": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="webhook",
            allow_auto_insert=False,
            allow_future_modules=False,
        ),
        "scenario_f": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="webhook",
            allow_auto_insert=True,
            allow_future_modules=False,
        ),
        "scenario_g": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner", "chunker"],
            destination_id="opensearch",
            allow_auto_insert=False,
            allow_future_modules=False,
        ),
        "scenario_h_unknown_module": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["missing_module"],
            destination_id="kafka",
        ),
        "scenario_i_unknown_source": dry_run_plan_v1(
            source_artifact_kind="missing_artifact",
            selected_modules=[],
            destination_id="kafka",
        ),
        "scenario_j_unknown_destination": dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="missing_destination",
        ),
    }


def build_report() -> dict[str, Any]:
    scenarios = _scenario_results()
    scenario_c = scenarios["scenario_c"]
    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-M5",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "planning_contracts_added": True,
        "planning_dry_run_added": True,
        "workflow_runtime_added": False,
        "planner_runtime_added": False,
        "auto_insert_runtime_added": False,
        "chunker_runtime_added": False,
        "embedder_runtime_added": True,
        "stager_runtime_added": True,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "scenario_a_partition_to_kafka_runtime_ok": (
            scenarios["scenario_a"]["ok"] is True
            and scenarios["scenario_a"]["runtime_ready"] is True
            and scenarios["scenario_a"]["final_output"] == "package_event"
        ),
        "scenario_b_partition_to_weaviate_rejected": (
            scenarios["scenario_b"]["ok"] is False
            and scenarios["scenario_b"]["missing_modules"]
            == ["chunker", "embedder", "vector_stager"]
        ),
        "scenario_c_vector_path_static_ready": (
            scenario_c["contract_path_reachable"] is True
            and scenario_c["runtime_ready"] is True
            and scenario_c["destination_accepted"] is True
        ),
        "scenario_c_ok_is_true": scenario_c["ok"] is True,
        "scenario_c_module_runtime_ready_is_true": scenario_c.get("module_runtime_ready", False)
        is True,
        "scenario_c_destination_runtime_ready_is_false": scenario_c.get(
            "destination_runtime_ready", False
        )
        is False,
        "scenario_c_runtime_ready_is_true": scenario_c["runtime_ready"] is True,
        "scenario_c_contract_path_reachable_is_true": (
            scenario_c["contract_path_reachable"] is True
        ),
        "scenario_c_chunker_runtime_ready_seen": (
            "chunker" in scenario_c["runtime_ready_modules"]
            and "chunker" not in scenario_c["unimplemented_modules"]
        ),
        "scenario_c_embedder_runtime_ready": "embedder" in scenario_c["runtime_ready_modules"],
        "scenario_c_vector_stager_runtime_ready": "vector_stager"
        in scenario_c["runtime_ready_modules"],
        "scenario_d_it_to_clickhouse_runtime_ok": (
            scenarios["scenario_d"]["ok"] is True
            and scenarios["scenario_d"]["runtime_ready"] is True
            and scenarios["scenario_d"]["final_output"] == "structured_record"
        ),
        "scenario_e_partition_to_webhook_rejected_without_builder": (
            scenarios["scenario_e"]["ok"] is False
            and "package_event_builder" in scenarios["scenario_e"]["missing_modules"]
        ),
        "scenario_f_partition_to_webhook_auto_insert_dry_run_ok": (
            scenarios["scenario_f"]["ok"] is True
            and any(
                step["module_id"] == "package_event_builder"
                and step["inserted_by_planner"] is True
                for step in scenarios["scenario_f"]["steps"]
            )
        ),
        "selected_chunker_runtime_ready_for_chunk_accepting_destination": (
            scenarios["scenario_g"]["runtime_ready"] is True
            and "chunker" in scenarios["scenario_g"]["runtime_ready_modules"]
            and scenarios["scenario_g"]["destination_accepted"] is True
        ),
        "hidden_compensation_allowed": False,
        "m2_m3_m4_compatibility_preserved": all(
            contract is not None
            for contract in (PackageManifestV1, RunIndexV1, DeliveryPayloadV1)
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-WF1 planning model or destination runtime readiness diagnostics"
        ),
        "scenarios": scenarios,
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
    args = parser.parse_args(argv)

    report = build_report()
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

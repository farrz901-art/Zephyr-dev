from __future__ import annotations

import argparse
import importlib
import json
import shutil
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    build_retry_plan_v1,
    canonical_controlled_workflow_json_v1,
    classify_failure_from_signals_v1,
    decide_retry_eligibility_v1,
    default_retry_policy_v1,
    verify_retry_plan_v1,
)
from zephyr_ingest.workflow import (
    build_artifact_registry_from_run_dirs_v1,
    classify_failure_retry_from_run_dir_v1,
    default_artifact_registry_build_request_v1,
    default_controlled_workflow_run_spec_v1,
    default_failure_retry_classification_request_v1,
    default_workflow_run_replay_request_v1,
    replay_controlled_workflow_run_v1,
    run_controlled_workflow_v1,
    verify_failure_retry_files_v1,
)

PREVIOUS_HEAD_SHA = "4def38c41aa96a5c580bf5985189d08c7dc2b2cf"

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


pipe5_audit = _import_audit_module("p6k_pipe5_artifact_registry_lineage_audit")


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def _chunk_source(page_number: int) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": [f"el_{page_number}"],
        "source_sha256": None,
        "page_number": page_number,
    }


def _pipeline_input_chunks() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_demo",
        "payload": {
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_alpha",
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "Alpha growth held steady.",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 25,
                    "source": _chunk_source(1),
                },
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_beta",
                    "chunk_index": 1,
                    "strategy": "by_character",
                    "text": "Beta demand remained stable.",
                    "text_sha256": _TEXT_SHA_BETA,
                    "char_start": 26,
                    "char_end": 54,
                    "source": _chunk_source(2),
                },
            ]
        },
    }


def _direct_spec(output_dir: Path, *, workflow_run_id: str, workflow_id: str) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
            input=cast(
                "Any",
                {
                    "schema_version": 1,
                    "input_kind": "pipeline_input_artifact",
                    "source_id": "src_direct",
                    "payload": _pipeline_input_chunks(),
                    "path": None,
                    "artifact_id": "chunks_v1_demo",
                },
            ),
            lane=cast(
                "Any",
                {
                    "schema_version": 1,
                    "lane_id": "lane_vector",
                    "source_kind": "manual_static_lane",
                    "selected_modules": ["embedder", "vector_stager"],
                    "destination_id": "local_vector",
                    "final_output": "vector_payload",
                    "provider_mode": "deterministic_local",
                    "contract_path_reachable": True,
                    "module_runtime_ready": True,
                    "destination_runtime_ready": True,
                },
            ),
            output_dir=output_dir,
        ),
    )


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _rewrite_json(path: Path, payload: object) -> None:
    path.write_text(
        canonical_controlled_workflow_json_v1(payload, pretty=True),
        encoding="utf-8",
        newline="\n",
    )


def _tamper_result_hash(run_dir: Path) -> None:
    result_path = run_dir / "controlled_workflow_result.json"
    result = cast("dict[str, object]", _read_json(result_path))
    result["error_message"] = "tampered result payload"
    _rewrite_json(result_path, result)


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    if out_dir is not None and out_dir.exists():
        shutil.rmtree(out_dir)

    with tempfile.TemporaryDirectory(prefix="pipe6_audit_") as temp_root:
        artifact_root = out_dir if out_dir is not None else Path(temp_root)
        artifact_root.mkdir(parents=True, exist_ok=True)

        source_run_dir = artifact_root / "source_run"
        run_controlled_workflow_v1(
            spec=cast(
                "Any",
                _direct_spec(
                    source_run_dir,
                    workflow_run_id="wf_run_pipe6_source",
                    workflow_id="wf_pipe6_source",
                ),
            )
        )
        registry_dir = artifact_root / "registry"
        build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe6_source",
                workflow_id="wf_pipe6_source",
                run_dirs=[source_run_dir],
                output_dir=registry_dir,
            )
        )

        success_output_dir = artifact_root / "classification_success"
        success_result = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_success",
                workflow_id="wf_pipe6_source",
                run_dir=source_run_dir,
                registry_dir=registry_dir,
                output_dir=success_output_dir,
            )
        )
        success_verification = verify_failure_retry_files_v1(output_dir=success_output_dir)

        policy = default_retry_policy_v1()
        contract_validation = classify_failure_from_signals_v1(
            workflow_run_id="wf_run_pipe6_contract",
            workflow_id="wf_pipe6_contract",
            run_status="failed",
            stage_statuses=[{"stage_id": "stage_contract", "status": "failed"}],
            error_codes=["contract_validation_error"],
            error_messages=["contract validation failed"],
            manifest_verification_ok=True,
            registry_verification_ok=None,
            replay_deterministic_match=None,
        )
        contract_decision = decide_retry_eligibility_v1(
            classification=contract_validation,
            policy=policy,
        )

        missing_run_dir = artifact_root / "missing_result_run"
        shutil.copytree(source_run_dir, missing_run_dir)
        (missing_run_dir / "controlled_workflow_result.json").unlink()
        missing_result = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_missing",
                workflow_id="wf_pipe6_source",
                run_dir=missing_run_dir,
                output_dir=artifact_root / "classification_missing",
            )
        )

        corrupt_run_dir = artifact_root / "corrupt_run"
        shutil.copytree(source_run_dir, corrupt_run_dir)
        _tamper_result_hash(corrupt_run_dir)
        corrupt_result = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_corrupt",
                workflow_id="wf_pipe6_source",
                run_dir=corrupt_run_dir,
                output_dir=artifact_root / "classification_corrupt",
            )
        )

        replay_run_dir = artifact_root / "replay_run"
        replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe6_source",
                source_workflow_run_id="wf_run_pipe6_source",
                workflow_id="wf_pipe6_source",
                source_run_dir=source_run_dir,
                replay_output_dir=replay_run_dir,
            )
        )
        replay_result_path = replay_run_dir / "workflow_run_replay_result.json"
        replay_result_payload = cast("dict[str, object]", _read_json(replay_result_path))
        replay_result_payload["deterministic_match"] = False
        replay_result_payload["error_code"] = "replay_mismatch"
        replay_result_payload["error_message"] = "Deterministic replay mismatch."
        _rewrite_json(replay_result_path, replay_result_payload)
        replay_mismatch_result = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_replay",
                workflow_id="wf_pipe6_source",
                run_dir=replay_run_dir,
                output_dir=artifact_root / "classification_replay",
            )
        )

        invalid_request = classify_failure_retry_from_run_dir_v1(
            request=cast(
                "Any",
                {
                    "schema_version": 1,
                    "request_id": "request_pipe6_invalid",
                    "workflow_id": "wf_pipe6_source",
                    "run_dir": str(source_run_dir),
                    "registry_dir": None,
                    "output_dir": str(artifact_root / "classification_invalid"),
                    "allow_missing_registry": True,
                    "allow_network": True,
                    "allow_credentials": False,
                    "allow_live_remote": False,
                },
            )
        )

        transient_classification = classify_failure_from_signals_v1(
            workflow_run_id="wf_run_pipe6_transient",
            workflow_id="wf_pipe6_transient",
            run_status="failed",
            stage_statuses=[{"stage_id": "stage_transient", "status": "failed"}],
            error_codes=["transient_io_error"],
            error_messages=["temporary file_busy condition"],
            manifest_verification_ok=True,
            registry_verification_ok=None,
            replay_deterministic_match=None,
        )
        transient_decision = decide_retry_eligibility_v1(
            classification=transient_classification,
            policy=policy,
        )

        provider_classification = classify_failure_from_signals_v1(
            workflow_run_id="wf_run_pipe6_provider",
            workflow_id="wf_pipe6_provider",
            run_status="failed",
            stage_statuses=[{"stage_id": "stage_provider", "status": "failed"}],
            error_codes=["provider_timeout"],
            error_messages=["provider timeout"],
            manifest_verification_ok=True,
            registry_verification_ok=None,
            replay_deterministic_match=None,
        )
        provider_decision = decide_retry_eligibility_v1(
            classification=provider_classification,
            policy=policy,
        )
        destination_classification = classify_failure_from_signals_v1(
            workflow_run_id="wf_run_pipe6_destination",
            workflow_id="wf_pipe6_destination",
            run_status="failed",
            stage_statuses=[{"stage_id": "stage_destination", "status": "failed"}],
            error_codes=["destination_partial_write"],
            error_messages=["destination partial write"],
            manifest_verification_ok=True,
            registry_verification_ok=None,
            replay_deterministic_match=None,
        )
        destination_decision = decide_retry_eligibility_v1(
            classification=destination_classification,
            policy=policy,
        )

        corrupt_registry_dir = artifact_root / "registry_corrupt"
        shutil.copytree(registry_dir, corrupt_registry_dir)
        corrupt_registry_path = corrupt_registry_dir / "artifact_registry.json"
        corrupt_registry_payload = cast("dict[str, object]", _read_json(corrupt_registry_path))
        corrupt_registry_payload["workflow_run_ids"] = ["wf_run_pipe6_tampered"]
        _write_json(corrupt_registry_path, corrupt_registry_payload)
        registry_inconsistency_result = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_registry",
                workflow_id="wf_pipe6_source",
                run_dir=source_run_dir,
                registry_dir=corrupt_registry_dir,
                output_dir=artifact_root / "classification_registry",
            )
        )

        verification_classification = classify_failure_from_signals_v1(
            workflow_run_id="wf_run_pipe6_verify",
            workflow_id="wf_pipe6_verify",
            run_status="failed",
            stage_statuses=[{"stage_id": "stage_verify", "status": "failed"}],
            error_codes=["transient_io_error"],
            error_messages=["temporary file_busy condition"],
            manifest_verification_ok=True,
            registry_verification_ok=None,
            replay_deterministic_match=None,
        )
        verification_decision = decide_retry_eligibility_v1(
            classification=verification_classification,
            policy=policy,
        )
        verification_plan = build_retry_plan_v1(
            classification=verification_classification,
            decision=verification_decision,
            policy=policy,
        )
        retry_plan_verification = verify_retry_plan_v1(
            classification=verification_classification,
            decision=verification_decision,
            policy=policy,
            plan=verification_plan,
        )

        left_repeat = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_repeat",
                workflow_id="wf_pipe6_source",
                run_dir=source_run_dir,
                registry_dir=registry_dir,
                output_dir=artifact_root / "classification_repeat_left",
            )
        )
        right_repeat = classify_failure_retry_from_run_dir_v1(
            request=default_failure_retry_classification_request_v1(
                request_id="request_pipe6_repeat",
                workflow_id="wf_pipe6_source",
                run_dir=source_run_dir,
                registry_dir=registry_dir,
                output_dir=artifact_root / "classification_repeat_right",
            )
        )
        deterministic_repeat_ok = (
            left_repeat["classification"] is not None
            and right_repeat["classification"] is not None
            and left_repeat["retry_decision"] is not None
            and right_repeat["retry_decision"] is not None
            and left_repeat["retry_plan"] is not None
            and right_repeat["retry_plan"] is not None
            and left_repeat["classification"]["classification_id"]
            == right_repeat["classification"]["classification_id"]
            and left_repeat["retry_decision"]["decision_id"]
            == right_repeat["retry_decision"]["decision_id"]
            and left_repeat["retry_plan"]["plan_sha256"]
            == right_repeat["retry_plan"]["plan_sha256"]
        )

        with tempfile.TemporaryDirectory(prefix="pipe6_pipe5_compat_") as pipe5_tmp:
            pipe5_report = pipe5_audit.build_report(out_dir=Path(pipe5_tmp))

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-PIPE6",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "failure_retry_contracts_added": True,
            "failure_retry_policy_added": True,
            "failure_retry_store_added": True,
            "failure_retry_classifier_added": True,
            "retry_executor_added": False,
            "partial_resume_executor_added": False,
            "failure_recovery_runtime_added": False,
            "destination_compensation_added": False,
            "full_workflow_runtime_added": False,
            "dag_execution_added": False,
            "multi_lane_execution_added": False,
            "cloud_runtime_added": False,
            "source_connector_platform_added": False,
            "live_provider_call_added": False,
            "live_vector_db_call_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "compiled_workflow_executable_changed": False,
            "success_run_no_retry_needed_ok": (
                success_result["classification"] is not None
                and success_result["retry_decision"] is not None
                and success_result["classification"]["failure_class"] == "none"
                and success_result["retry_decision"]["eligibility"] == "not_needed"
                and success_verification["ok"] is True
            ),
            "contract_validation_not_retryable_ok": (
                contract_validation["failure_class"] == "contract_validation_error"
                and contract_decision["eligibility"] == "not_retryable"
                and contract_decision["execution_mode"] == "none"
            ),
            "missing_required_evidence_blocked_ok": (
                missing_result["classification"] is not None
                and missing_result["retry_decision"] is not None
                and missing_result["classification"]["failure_class"] == "missing_required_evidence"
                and missing_result["retry_decision"]["eligibility"]
                in {"retry_blocked", "manual_review_required"}
            ),
            "corrupt_evidence_classified_ok": (
                corrupt_result["classification"] is not None
                and corrupt_result["classification"]["failure_class"] == "corrupt_evidence"
            ),
            "replay_mismatch_manual_review_ok": (
                replay_mismatch_result["classification"] is not None
                and replay_mismatch_result["retry_decision"] is not None
                and replay_mismatch_result["classification"]["failure_class"] == "replay_mismatch"
                and replay_mismatch_result["retry_decision"]["eligibility"]
                == "manual_review_required"
            ),
            "network_credentials_live_flags_rejected": (
                invalid_request["status"] == "failed"
                and invalid_request["error_code"] == "invalid_failure_retry_request"
            ),
            "transient_io_future_only_ok": (
                transient_classification["failure_class"] == "transient_io_error"
                and transient_decision["eligibility"] == "retry_allowed_future_only"
                and transient_decision["execution_mode"] == "future_controlled_retry"
            ),
            "provider_destination_reserved_no_live_retry_ok": (
                provider_classification["failure_class"] == "provider_timeout"
                and provider_decision["eligibility"] == "retry_allowed_future_only"
                and provider_decision["execution_mode"] == "future_manual_retry"
                and destination_classification["failure_class"] == "destination_partial_write"
                and destination_decision["eligibility"] == "manual_review_required"
                and destination_decision["execution_mode"] == "future_manual_retry"
            ),
            "registry_inconsistency_classified_ok": (
                registry_inconsistency_result["classification"] is not None
                and registry_inconsistency_result["retry_decision"] is not None
                and registry_inconsistency_result["classification"]["failure_class"]
                == "registry_inconsistency"
                and registry_inconsistency_result["retry_decision"]["eligibility"]
                == "manual_review_required"
            ),
            "retry_plan_verification_ok": (
                retry_plan_verification["ok"] is True
                and retry_plan_verification["plan_hash_ok"] is True
                and retry_plan_verification["no_execution_enabled"] is True
                and retry_plan_verification["policy_consistent"] is True
            ),
            "failure_classification_written": (
                success_output_dir / "failure_classification.json"
            ).exists(),
            "retry_decision_written": (success_output_dir / "retry_decision.json").exists(),
            "retry_plan_written": (success_output_dir / "retry_plan.json").exists(),
            "deterministic_repeat_ok": deterministic_repeat_ok,
            "pipe3_pipe4_pipe5_compatibility": pipe5_report["pipe3_pipe4_compatibility"] is True,
            "pipe1_pipe2_src1_src2_compatibility": (
                pipe5_report["pipe1_pipe2_src1_src2_compatibility"] is True
            ),
            "no_bulky_pipe6_artifacts": out_dir is None,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "recommended_next_phase": (
                "P6K-CH1 chunking strategy registry / placement / capability metadata"
            ),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-PIPE6 failure retry classification boundary audit"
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

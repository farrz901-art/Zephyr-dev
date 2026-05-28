from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    validate_workflow_run_evidence_bundle_v1,
    validate_workflow_run_replay_request_v1,
    validate_workflow_run_resume_request_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_workflow_run_replay_request_and_bundle_validate() -> None:
    request = validate_workflow_run_replay_request_v1(
        cast(
            "Any",
            {
                "schema_version": 1,
                "replay_id": "replay_pipe4_a",
                "source_workflow_run_id": "wf_run_source",
                "workflow_id": "wf_pipe4",
                "source_run_dir": "tmp/source",
                "replay_output_dir": "tmp/replay",
                "require_deterministic_provider": True,
                "require_local_safe_destination": True,
                "allow_network": False,
                "allow_credentials": False,
                "allow_live_remote": False,
            },
        )
    )
    bundle = validate_workflow_run_evidence_bundle_v1(
        cast(
            "Any",
            {
                "schema_version": 1,
                "workflow_run_id": "wf_run_source",
                "workflow_id": "wf_pipe4",
                "root_dir": "tmp/source",
                "evidence_refs": [
                    {
                        "schema_version": 1,
                        "workflow_run_id": "wf_run_source",
                        "workflow_id": "wf_pipe4",
                        "evidence_kind": "controlled_workflow_run_spec",
                        "artifact_path": "controlled_workflow_run_spec.json",
                        "content_sha256": "a" * 64,
                    }
                ],
                "bundle_sha256": "b" * 64,
            },
        )
    )

    assert request["require_deterministic_provider"] is True
    assert bundle["evidence_refs"][0]["evidence_kind"] == "controlled_workflow_run_spec"


def test_workflow_run_replay_contracts_reject_live_flags_and_bad_sha() -> None:
    with pytest.raises(ValueError):
        validate_workflow_run_replay_request_v1(
            cast(
                "Any",
                {
                    "schema_version": 1,
                    "replay_id": "replay_pipe4_bad",
                    "source_workflow_run_id": "wf_run_source",
                    "workflow_id": "wf_pipe4",
                    "source_run_dir": "tmp/source",
                    "replay_output_dir": "tmp/replay",
                    "require_deterministic_provider": True,
                    "require_local_safe_destination": True,
                    "allow_network": True,
                    "allow_credentials": False,
                    "allow_live_remote": False,
                },
            )
        )

    with pytest.raises(ValueError):
        validate_workflow_run_evidence_bundle_v1(
            cast(
                "Any",
                {
                    "schema_version": 1,
                    "workflow_run_id": "wf_run_source",
                    "workflow_id": "wf_pipe4",
                    "root_dir": "tmp/source",
                    "evidence_refs": [
                        {
                            "schema_version": 1,
                            "workflow_run_id": "wf_run_source",
                            "workflow_id": "wf_pipe4",
                            "evidence_kind": "controlled_workflow_manifest",
                            "artifact_path": "controlled_workflow_manifest.json",
                            "content_sha256": "not-a-sha",
                        }
                    ],
                    "bundle_sha256": "b" * 64,
                },
            )
        )

    with pytest.raises(ValueError):
        validate_workflow_run_resume_request_v1(
            cast(
                "Any",
                {
                    "schema_version": 1,
                    "resume_id": "resume_pipe4_bad",
                    "source_workflow_run_id": "wf_run_source",
                    "workflow_id": "wf_pipe4",
                    "source_run_dir": "tmp/source",
                    "allow_partial_resume": True,
                    "allow_network": False,
                    "allow_credentials": False,
                    "allow_live_remote": True,
                },
            )
        )

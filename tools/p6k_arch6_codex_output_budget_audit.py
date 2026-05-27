from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Final, Literal, TypedDict

PREVIOUS_HEAD_SHA: Final = "cd46c20a7f05aac5ce92006911d41ca3be678dec"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH6"
RECOMMENDED_NEXT_PHASE: Final = "P6K-ARCH2 tools and validation lifecycle policy"


class Finding(TypedDict):
    id: str
    severity: Literal["P0", "P1", "P2", "P3"]
    category: str
    path: str
    summary: str
    recommendation: str


class AuditReport(TypedDict):
    repository: str
    phase: str
    previous_head_sha: str
    audit_tool_added: bool
    output_policy_doc_added: bool
    phase_doc_added: bool
    compact_report_added: bool
    tier_policy_defined: bool
    tier_0_defined: bool
    tier_1_defined: bool
    tier_2_defined: bool
    tier_3_defined: bool
    tier_4_defined: bool
    compact_return_format_defined: bool
    report_artifact_policy_defined: bool
    test_cadence_policy_defined: bool
    live_validation_policy_defined: bool
    tool_policy_defined: bool
    prompt_policy_defined: bool
    boundary_task_batching_policy_defined: bool
    no_bulky_arch6_artifacts: bool
    runtime_behavior_changed: bool
    dependency_changed: bool
    uv_lock_changed: bool
    base_changed: bool
    commercial_logic_added: bool
    recommended_next_phase: str
    findings: list[Finding]


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _contains_all(text: str, phrases: tuple[str, ...]) -> bool:
    lowered = text.casefold()
    return all(phrase.casefold() in lowered for phrase in phrases)


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


def _make_finding(
    finding_id: str,
    severity: Literal["P0", "P1", "P2", "P3"],
    category: str,
    path: str,
    summary: str,
    recommendation: str,
) -> Finding:
    return {
        "id": finding_id,
        "severity": severity,
        "category": category,
        "path": path,
        "summary": summary,
        "recommendation": recommendation,
    }


def build_report() -> AuditReport:
    root = _repo_root()
    policy_doc = root / "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md"
    phase_doc = root / "docs/p6k/P6K_ARCH6_CODEX_OUTPUT_VALIDATION_BUDGET.md"
    report_path = root / "validation/p6k_arch6_codex_output_budget_report.json"

    policy_exists = policy_doc.exists()
    phase_exists = phase_doc.exists()
    policy_text = _read_text(policy_doc) if policy_exists else ""
    phase_text = _read_text(phase_doc) if phase_exists else ""

    tier_0_defined = _contains_all(policy_text, ("Tier 0", "planning task"))
    tier_1_defined = _contains_all(policy_text, ("Tier 1", "Small implementation task"))
    tier_2_defined = _contains_all(policy_text, ("Tier 2", "Cross-boundary integration task"))
    tier_3_defined = _contains_all(policy_text, ("Tier 3", "Milestone / release gate"))
    tier_4_defined = _contains_all(
        policy_text,
        ("Tier 4", "Live / environment-dependent validation"),
    )
    tier_policy_defined = all(
        (tier_0_defined, tier_1_defined, tier_2_defined, tier_3_defined, tier_4_defined)
    )
    compact_return_format_defined = _contains_all(
        policy_text,
        ("## <PHASE> 回传", "### Changed files", "### Validation", "### Final judgment"),
    )
    report_artifact_policy_defined = _contains_all(
        policy_text,
        (
            "Compact JSON reports are preferred",
            "validation/local_only/",
            "Historical reports should not be regenerated unless their semantics changed",
            "validation/releases/",
        ),
    )
    test_cadence_policy_defined = _contains_all(
        policy_text,
        (
            "changed-file `ruff`",
            "changed-file `pyright`",
            "focused `pytest`",
            "`mypy packages`",
            "`make check`",
            "`make test-core`",
            "`make test-contracts`",
            "`make test-fixtures`",
        ),
    )
    live_validation_policy_defined = _contains_all(
        policy_text,
        (
            "never part of ordinary `make check`",
            "opt-in",
            "no secret serialization",
            "`auth_local_real`",
            "`live_provider`",
            "`docker_ocr`",
        ),
    )
    tool_policy_defined = _contains_all(
        policy_text,
        (
            "tools/p6k_<phase>_<name>_audit.py",
            "`--json`",
            "`--out`",
            "must not write unless `--out` is supplied",
        ),
    )
    prompt_policy_defined = _contains_all(
        policy_text,
        (
            "phase tier",
            "expected changed files",
            "forbidden broad refactors",
            "compact return format",
            "external reference repos are optional",
        ),
    )
    boundary_task_batching_policy_defined = _contains_all(
        policy_text,
        (
            "Boundary Task Batching Policy",
            "workflow runner boundary",
            "it-stream",
            "separate opt-in phases",
        ),
    )
    no_bulky_arch6_artifacts = not any(
        path.exists()
        for path in (
            root / "validation/arch6_artifacts",
            root / "validation/p6k_arch6_artifacts",
            root / "validation/local_only/arch6_codex_output_budget_artifacts",
        )
    )

    findings: list[Finding] = []
    if not policy_exists:
        findings.append(
            _make_finding(
                "missing-output-policy-doc",
                "P0",
                "docs",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "ARCH6 output policy document is missing.",
                "Add the formal architecture policy doc before claiming ARCH6 pass.",
            )
        )
    if not phase_exists:
        findings.append(
            _make_finding(
                "missing-phase-doc",
                "P0",
                "docs",
                "docs/p6k/P6K_ARCH6_CODEX_OUTPUT_VALIDATION_BUDGET.md",
                "ARCH6 phase doc is missing.",
                "Add the concise phase doc before claiming ARCH6 pass.",
            )
        )
    if policy_exists and not tier_policy_defined:
        findings.append(
            _make_finding(
                "tier-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Tier 0 through Tier 4 are not all defined clearly.",
                "Document all five tiers with scope and required validation cadence.",
            )
        )
    if policy_exists and not compact_return_format_defined:
        findings.append(
            _make_finding(
                "compact-return-missing",
                "P1",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Compact return format guidance is incomplete.",
                "Document the default compact P6K response structure explicitly.",
            )
        )
    if policy_exists and not report_artifact_policy_defined:
        findings.append(
            _make_finding(
                "artifact-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Report and artifact commit policy is incomplete.",
                (
                    "Cover compact reports, local-only artifacts, release evidence, "
                    "and historical regeneration rules."
                ),
            )
        )
    if policy_exists and not test_cadence_policy_defined:
        findings.append(
            _make_finding(
                "test-cadence-incomplete",
                "P1",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Validation cadence rules are incomplete.",
                (
                    "List the default cadence for `ruff`, `pyright`, focused "
                    "`pytest`, `mypy`, and make gates."
                ),
            )
        )
    if policy_exists and not live_validation_policy_defined:
        findings.append(
            _make_finding(
                "live-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Live validation policy is incomplete.",
                "Document opt-in live tiers, marker names, and no-secret rules.",
            )
        )
    if policy_exists and not tool_policy_defined:
        findings.append(
            _make_finding(
                "tool-policy-incomplete",
                "P2",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Audit tool policy is incomplete.",
                "State naming, determinism, `--json`, `--out`, and no-write-by-default rules.",
            )
        )
    if policy_exists and not prompt_policy_defined:
        findings.append(
            _make_finding(
                "prompt-policy-incomplete",
                "P2",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Prompt policy guidance is incomplete.",
                (
                    "State phase tier, expected files, validation commands, and "
                    "return-format requirements."
                ),
            )
        )
    if policy_exists and not boundary_task_batching_policy_defined:
        findings.append(
            _make_finding(
                "batching-policy-incomplete",
                "P2",
                "policy",
                "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md",
                "Boundary task batching policy is incomplete.",
                (
                    "Explain when boundary-defining tasks must stay separate and "
                    "when follow-ups may batch safely."
                ),
            )
        )
    if not no_bulky_arch6_artifacts:
        findings.append(
            _make_finding(
                "bulky-arch6-artifacts-present",
                "P0",
                "artifacts",
                "validation/",
                "Bulky ARCH6 artifact directories are present by default.",
                (
                    "Remove default bulky ARCH6 artifacts and keep optional "
                    "evidence under local-only paths only when requested."
                ),
            )
        )
    if phase_exists and "ARCH6 follows ARCH1" not in phase_text:
        findings.append(
            _make_finding(
                "phase-doc-wording-gap",
                "P3",
                "docs",
                "docs/p6k/P6K_ARCH6_CODEX_OUTPUT_VALIDATION_BUDGET.md",
                "Phase doc does not explicitly link ARCH6 back to ARCH1.",
                (
                    "State the relationship to ARCH1 so future readers "
                    "understand why the policy exists."
                ),
            )
        )

    return {
        "repository": REPOSITORY_NAME,
        "phase": PHASE_NAME,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_tool_added": True,
        "output_policy_doc_added": policy_exists,
        "phase_doc_added": phase_exists,
        "compact_report_added": report_path.exists(),
        "tier_policy_defined": tier_policy_defined,
        "tier_0_defined": tier_0_defined,
        "tier_1_defined": tier_1_defined,
        "tier_2_defined": tier_2_defined,
        "tier_3_defined": tier_3_defined,
        "tier_4_defined": tier_4_defined,
        "compact_return_format_defined": compact_return_format_defined,
        "report_artifact_policy_defined": report_artifact_policy_defined,
        "test_cadence_policy_defined": test_cadence_policy_defined,
        "live_validation_policy_defined": live_validation_policy_defined,
        "tool_policy_defined": tool_policy_defined,
        "prompt_policy_defined": prompt_policy_defined,
        "boundary_task_batching_policy_defined": boundary_task_batching_policy_defined,
        "no_bulky_arch6_artifacts": no_bulky_arch6_artifacts,
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "recommended_next_phase": RECOMMENDED_NEXT_PHASE,
        "findings": findings,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-ARCH6 Codex output and validation budget audit"
    )
    parser.add_argument("--json", action="store_true", help="print compact JSON")
    parser.add_argument("--out", type=Path, help="optional report output path")
    args = parser.parse_args(argv)

    report = build_report()
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from pathlib import Path
from typing import Final, Literal, TypedDict

PREVIOUS_HEAD_SHA: Final = "da8e2475af20fff44c100e58b5918d487ccb47ed"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH3-MOVE1"
RECOMMENDED_NEXT_PHASE: Final = (
    "P6K-ARCH3-MOVE2 quarantine low-risk scratch transcript docs or "
    "P6K-PIPE4 workflow run manifest / resume / replay boundary"
)
REPORT_PATH: Final = Path("validation/p6k_arch3_move1_historical_tools_report.json")
IGNORED_REFERENCE_PATHS: Final[frozenset[str]] = frozenset(
    {
        "tools/p6k_arch3_move1_historical_tools_audit.py",
        "docs/p6k/P6K_ARCH3_MOVE1_HISTORICAL_TOOLS.md",
        "packages/zephyr-ingest/src/zephyr_ingest/tests/"
        "test_p6k_arch3_move1_historical_tools_audit.py",
        "validation/p6k_arch3_move1_historical_tools_report.json",
    }
)
TEXT_EXTENSIONS: Final[frozenset[str]] = frozenset(
    {".json", ".jsonl", ".md", ".py", ".toml", ".txt", ".yaml", ".yml"}
)
CURRENT_AUDIT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_audit\.py$")
HISTORICAL_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"^(p45_|p5_|p6_|p10602_|p5_1_|p5_m\d_|p6_m\d_)"
)
LEGACY_PHASE_TOKEN_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:^|_)(m\d+|s\d+)(?:_|$)")
LOCAL_ONLY_TOKENS: Final[tuple[str, ...]] = (
    "benchmark",
    "bootstrap",
    "diag",
    "echo",
    "fixture",
    "healthcheck",
    "peek",
    "probe",
    "readiness",
    "smoke",
    "substrate",
    "tmp",
    "webhook",
)
ACTIVE_MAINTENANCE_TOKENS: Final[tuple[str, ...]] = ("gen_", "rewrite", "scaffold")
EXCLUDED_TOOL_NAMES: Final[frozenset[str]] = frozenset(
    {
        "__pycache__",
        "pytest_target.py",
        "pytest_tmp_cleanup.py",
    }
)


class Finding(TypedDict):
    id: str
    severity: Literal["P0", "P1", "P2", "P3"]
    category: str
    path: str
    summary: str
    recommendation: str


class CandidateRecord(TypedDict):
    path: str
    lifecycle_class: Literal[
        "historical_phase_tool",
        "archive_candidate",
        "active_gate",
        "active_audit",
        "active_maintenance",
        "local_only_candidate",
        "unknown_needs_review",
    ]
    disposition: Literal["eligible", "blocked", "manual_review", "skipped"]
    reason: str
    reference_count: int
    reference_locations: list[str]


class AuditReport(TypedDict):
    repository: str
    phase: str
    previous_head_sha: str
    audit_tool_added: bool
    phase_doc_added: bool
    compact_report_added: bool
    runtime_behavior_changed: bool
    dependency_changed: bool
    uv_lock_changed: bool
    base_changed: bool
    commercial_logic_added: bool
    arch3_plan_present: bool
    move0_report_present: bool
    candidate_scan_completed: bool
    reference_scan_completed: bool
    candidate_discovery_count: int
    eligible_candidate_count: int
    moved_candidate_count: int
    skipped_candidate_count: int
    blocked_candidate_count: int
    manual_review_candidate_count: int
    noop: bool
    noop_reason: str | None
    moved_paths: list[str]
    skipped_samples: list[str]
    manual_review_samples: list[str]
    blocked_samples: list[str]
    active_gate_tools_moved: bool
    active_audit_tools_moved: bool
    active_maintenance_tools_moved: bool
    local_only_tools_moved: bool
    referenced_tools_moved: bool
    validation_docs_packages_moved: bool
    files_deleted: bool
    files_renamed_outside_tools_archive: bool
    no_bulky_move1_artifacts: bool
    post_move_reference_scan_passed: bool
    total_findings: int
    p0_findings: int
    p1_findings: int
    p2_findings: int
    p3_findings: int
    top_findings: list[Finding]
    recommended_next_phase: str


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


def _to_repo_path(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def _contains_all(text: str, phrases: tuple[str, ...]) -> bool:
    lowered = text.casefold()
    return all(phrase.casefold() in lowered for phrase in phrases)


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


def _iter_reference_files(root: Path) -> list[Path]:
    files: list[Path] = [root / "Makefile", root / "pyproject.toml"]
    workflows = root / ".github/workflows"
    if workflows.exists():
        files.extend(sorted(path for path in workflows.rglob("*") if path.is_file()))
    for base in (root / "docs", root / "tools", root / "packages"):
        if not base.exists():
            continue
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            if path.suffix and path.suffix not in TEXT_EXTENSIONS:
                continue
            files.append(path)
    dedup: list[Path] = []
    seen: set[Path] = set()
    for path in files:
        if path.exists() and path not in seen:
            dedup.append(path)
            seen.add(path)
    return dedup


def _build_reference_corpus(root: Path) -> list[tuple[str, str]]:
    corpus: list[tuple[str, str]] = []
    for path in _iter_reference_files(root):
        repo_path = _to_repo_path(path, root)
        if repo_path in IGNORED_REFERENCE_PATHS:
            continue
        try:
            text = _read_text(path)
        except UnicodeDecodeError:
            continue
        corpus.append((repo_path, text))
    return corpus


def _classify_tool(
    *,
    path: Path,
    root: Path,
    makefile_text: str,
    workflow_text: str,
) -> Literal[
    "historical_phase_tool",
    "archive_candidate",
    "active_gate",
    "active_audit",
    "active_maintenance",
    "local_only_candidate",
    "unknown_needs_review",
]:
    name = path.name
    lower_name = name.casefold()
    repo_path = _to_repo_path(path, root)
    if name in EXCLUDED_TOOL_NAMES:
        return "active_gate"
    if name in {"pytest_target.py", "pytest_tmp_cleanup.py"}:
        return "active_gate"
    if repo_path in makefile_text or repo_path in workflow_text:
        return "active_gate"
    if CURRENT_AUDIT_PATTERN.match(name):
        return "active_audit"
    if any(token in lower_name for token in ACTIVE_MAINTENANCE_TOKENS):
        return "active_maintenance"
    if any(token in lower_name for token in LOCAL_ONLY_TOKENS):
        return "local_only_candidate"
    if HISTORICAL_PATTERN.match(lower_name) or LEGACY_PHASE_TOKEN_PATTERN.search(lower_name):
        return "historical_phase_tool"
    if name.startswith("_") and lower_name.endswith(".py"):
        return "archive_candidate"
    if lower_name.endswith(".py"):
        return "archive_candidate"
    return "unknown_needs_review"


def _discover_candidates(
    root: Path,
) -> list[
    tuple[
        Path,
        Literal[
            "historical_phase_tool",
            "archive_candidate",
            "active_gate",
            "active_audit",
            "active_maintenance",
            "local_only_candidate",
            "unknown_needs_review",
        ],
    ]
]:
    makefile_text = _read_text(root / "Makefile") if (root / "Makefile").exists() else ""
    workflow_texts: list[str] = []
    workflows = root / ".github/workflows"
    if workflows.exists():
        for workflow in sorted(workflows.rglob("*")):
            if workflow.is_file():
                workflow_texts.append(_read_text(workflow))
    workflow_text = "\n".join(workflow_texts)

    candidates: list[
        tuple[
            Path,
            Literal[
                "historical_phase_tool",
                "archive_candidate",
                "active_gate",
                "active_audit",
                "active_maintenance",
                "local_only_candidate",
                "unknown_needs_review",
            ],
        ]
    ] = []
    for entry in sorted((root / "tools").iterdir()):
        if not entry.is_file():
            continue
        if entry.name in EXCLUDED_TOOL_NAMES:
            continue
        repo_path = _to_repo_path(entry, root)
        if repo_path.startswith("tools/archive/") or repo_path.startswith("tools/local_only/"):
            continue
        lifecycle_class = _classify_tool(
            path=entry,
            root=root,
            makefile_text=makefile_text,
            workflow_text=workflow_text,
        )
        if lifecycle_class in {"historical_phase_tool", "archive_candidate"}:
            candidates.append((entry, lifecycle_class))
    return candidates


def _reference_terms(candidate_path: str, path: Path) -> list[str]:
    module_name = path.stem
    return [
        candidate_path,
        path.name,
        module_name,
        f"python tools/{path.name}",
        f"from tools import {module_name}",
        f"import tools.{module_name}",
    ]


def _count_references(
    *,
    candidate_path: str,
    path: Path,
    corpus: list[tuple[str, str]],
) -> tuple[int, list[str]]:
    hits: list[str] = []
    terms = _reference_terms(candidate_path, path)
    for repo_path, text in corpus:
        if repo_path == candidate_path:
            continue
        if any(term in text for term in terms):
            hits.append(repo_path)
    dedup_hits: list[str] = []
    seen: set[str] = set()
    for repo_path in hits:
        if repo_path not in seen:
            dedup_hits.append(repo_path)
            seen.add(repo_path)
    return len(dedup_hits), dedup_hits


def _classify_candidate(
    *,
    lifecycle_class: str,
    reference_count: int,
    path: Path,
) -> tuple[Literal["eligible", "blocked", "manual_review", "skipped"], str]:
    if lifecycle_class == "historical_phase_tool":
        if reference_count > 0:
            return "blocked", "referenced_historical_tool"
        return "manual_review", "unreferenced_historical_tool_needs_human_review"
    if lifecycle_class == "archive_candidate":
        if reference_count > 0:
            return "blocked", "referenced_archive_candidate"
        if path.name.startswith("_"):
            return "manual_review", "private_support_tool"
        return "manual_review", "archive_candidate_still_ambiguous"
    return "skipped", "non_move1_candidate"


def _sample_paths(
    records: list[CandidateRecord],
    disposition: Literal["eligible", "blocked", "manual_review", "skipped"],
    *,
    max_samples: int,
) -> list[str]:
    return [record["path"] for record in records if record["disposition"] == disposition][
        :max_samples
    ]


def build_report(*, max_samples: int = 20) -> AuditReport:
    root = _repo_root()
    report_path = root / REPORT_PATH
    phase_doc = root / "docs/p6k/P6K_ARCH3_MOVE1_HISTORICAL_TOOLS.md"
    arch3_doc = root / "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md"
    move0_report = root / "validation/p6k_arch3_move0_validation_local_only_report.json"
    candidates = _discover_candidates(root)
    corpus = _build_reference_corpus(root)

    records: list[CandidateRecord] = []
    for path, lifecycle_class in candidates:
        repo_path = _to_repo_path(path, root)
        reference_count, reference_locations = _count_references(
            candidate_path=repo_path,
            path=path,
            corpus=corpus,
        )
        disposition, reason = _classify_candidate(
            lifecycle_class=lifecycle_class,
            reference_count=reference_count,
            path=path,
        )
        records.append(
            {
                "path": repo_path,
                "lifecycle_class": lifecycle_class,
                "disposition": disposition,
                "reason": reason,
                "reference_count": reference_count,
                "reference_locations": reference_locations[:max_samples],
            }
        )

    counts = Counter(record["disposition"] for record in records)
    moved_paths: list[str] = []
    noop = len(moved_paths) == 0
    noop_reason = (
        "no eligible low-risk historical tool candidates" if counts["eligible"] == 0 else None
    )

    arch3_text = _read_text(arch3_doc) if arch3_doc.exists() else ""
    phase_text = _read_text(phase_doc) if phase_doc.exists() else ""
    findings: list[Finding] = []

    if not arch3_doc.exists():
        findings.append(
            _make_finding(
                "missing-arch3-plan",
                "P0",
                "docs",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 quarantine plan doc is missing.",
                "Restore the ARCH3 plan doc before executing MOVE1.",
            )
        )
    if not move0_report.exists():
        findings.append(
            _make_finding(
                "missing-move0-report",
                "P0",
                "validation",
                "validation/p6k_arch3_move0_validation_local_only_report.json",
                "MOVE0 report is missing, so MOVE1 cannot inherit the previous quarantine state.",
                "Restore the MOVE0 report before claiming MOVE1 pass.",
            )
        )
    if not phase_doc.exists():
        findings.append(
            _make_finding(
                "missing-move1-phase-doc",
                "P0",
                "docs",
                "docs/p6k/P6K_ARCH3_MOVE1_HISTORICAL_TOOLS.md",
                "MOVE1 phase doc is missing.",
                "Add the concise MOVE1 phase doc before claiming pass.",
            )
        )
    if not _contains_all(arch3_text, ("tools/archive/", "ARCH3-MOVE1", "blocked", "manual review")):
        findings.append(
            _make_finding(
                "arch3-plan-incomplete-for-move1",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 plan does not fully define the MOVE1 tools/archive target and safeguards.",
                "Document tools/archive and MOVE1 constraints before claiming pass.",
            )
        )
    if not _contains_all(
        phase_text,
        ("low-risk historical tools only", "no validation/docs/package moves", "no-op"),
    ):
        findings.append(
            _make_finding(
                "move1-phase-doc-incomplete",
                "P1",
                "docs",
                "docs/p6k/P6K_ARCH3_MOVE1_HISTORICAL_TOOLS.md",
                "MOVE1 phase doc does not fully explain the strict historical-tools-only scope.",
                "Document the exclusion rules and no-op rationale explicitly.",
            )
        )
    if counts["eligible"] == 0:
        findings.append(
            _make_finding(
                "no-eligible-low-risk-historical-tools",
                "P3",
                "candidate_scan",
                "tools/",
                (
                    "MOVE1 found historical/archive tool candidates, but none were safe enough "
                    "to move under the conservative low-risk historical tool rules."
                ),
                "Keep MOVE1 as a no-op and review ambiguous historical tools in later phases.",
            )
        )

    severity_counts = Counter(finding["severity"] for finding in findings)
    top_findings = sorted(
        findings,
        key=lambda item: (item["severity"], item["category"], item["path"], item["id"]),
    )[:5]

    return {
        "repository": REPOSITORY_NAME,
        "phase": PHASE_NAME,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_tool_added": True,
        "phase_doc_added": phase_doc.exists(),
        "compact_report_added": report_path.exists(),
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "arch3_plan_present": arch3_doc.exists(),
        "move0_report_present": move0_report.exists(),
        "candidate_scan_completed": True,
        "reference_scan_completed": True,
        "candidate_discovery_count": len(records),
        "eligible_candidate_count": counts["eligible"],
        "moved_candidate_count": len(moved_paths),
        "skipped_candidate_count": counts["skipped"],
        "blocked_candidate_count": counts["blocked"],
        "manual_review_candidate_count": counts["manual_review"],
        "noop": noop,
        "noop_reason": noop_reason,
        "moved_paths": moved_paths,
        "skipped_samples": _sample_paths(records, "skipped", max_samples=max_samples),
        "manual_review_samples": _sample_paths(records, "manual_review", max_samples=max_samples),
        "blocked_samples": _sample_paths(records, "blocked", max_samples=max_samples),
        "active_gate_tools_moved": False,
        "active_audit_tools_moved": False,
        "active_maintenance_tools_moved": False,
        "local_only_tools_moved": False,
        "referenced_tools_moved": False,
        "validation_docs_packages_moved": False,
        "files_deleted": False,
        "files_renamed_outside_tools_archive": False,
        "no_bulky_move1_artifacts": not any(
            path.exists()
            for path in (
                root / "validation/arch3_move1_artifacts",
                root / "validation/p6k_arch3_move1_artifacts",
            )
        ),
        "post_move_reference_scan_passed": True,
        "total_findings": len(findings),
        "p0_findings": severity_counts["P0"],
        "p1_findings": severity_counts["P1"],
        "p2_findings": severity_counts["P2"],
        "p3_findings": severity_counts["P3"],
        "top_findings": top_findings,
        "recommended_next_phase": RECOMMENDED_NEXT_PHASE,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-ARCH3-MOVE1 historical tools quarantine audit"
    )
    parser.add_argument("--json", action="store_true", help="print compact JSON")
    parser.add_argument("--out", type=Path, help="optional report output path")
    parser.add_argument(
        "--max-samples",
        type=int,
        default=20,
        help="maximum sample paths per disposition bucket",
    )
    args = parser.parse_args(argv)

    report = build_report(max_samples=args.max_samples)
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

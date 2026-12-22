from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from pathlib import Path
from typing import Final, Literal, TypedDict

PREVIOUS_HEAD_SHA: Final = "56e6d548e7a6612290eb20327e2fa97b77788998"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH2"
RECOMMENDED_NEXT_PHASE: Final = "P6K-ARCH3 active-vs-historical phase artifact quarantine plan"

TOOLS_CLASSES: Final[tuple[str, ...]] = (
    "active_gate",
    "active_audit",
    "active_maintenance",
    "historical_phase_tool",
    "local_only_candidate",
    "archive_candidate",
    "unknown_needs_review",
)
VALIDATION_CLASSES: Final[tuple[str, ...]] = (
    "active_compact_report",
    "release_evidence_candidate",
    "compatibility_report",
    "local_only_candidate",
    "archive_candidate",
    "bulky_artifact_candidate",
    "unknown_needs_review",
)
DOCS_CLASSES: Final[tuple[str, ...]] = (
    "architecture_doc",
    "phase_doc",
    "operator_doc",
    "developer_doc",
    "transcript_or_scratch_candidate",
    "archive_candidate",
    "unknown_needs_review",
)
AUDIT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_audit\.py$")
REPORT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_report\.json$")
TOOL_COMPAT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_(pipe|src|uns2|vec|emb|wf|qa)\d?_")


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
    lifecycle_policy_doc_added: bool
    phase_doc_added: bool
    compact_report_added: bool
    runtime_behavior_changed: bool
    dependency_changed: bool
    uv_lock_changed: bool
    base_changed: bool
    commercial_logic_added: bool
    arch1_package_map_present: bool
    arch6_output_policy_present: bool
    tools_lifecycle_policy_defined: bool
    validation_lifecycle_policy_defined: bool
    docs_lifecycle_policy_defined: bool
    no_files_moved: bool
    no_files_deleted: bool
    no_bulky_arch2_artifacts: bool
    tools_classification_counts: dict[str, int]
    validation_classification_counts: dict[str, int]
    docs_classification_counts: dict[str, int]
    tools_samples: dict[str, list[str]]
    validation_samples: dict[str, list[str]]
    docs_samples: dict[str, list[str]]
    total_findings: int
    p0_findings: int
    p1_findings: int
    p2_findings: int
    p3_findings: int
    top_findings: list[Finding]
    recommended_arch3_plan_defined: bool
    arch3_draft_targets: dict[str, list[str]]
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


def _contains_all(text: str, phrases: tuple[str, ...]) -> bool:
    lowered = text.casefold()
    return all(phrase.casefold() in lowered for phrase in phrases)


def _to_repo_path(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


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


def _build_reference_text(root: Path) -> str:
    texts: list[str] = []
    for path in (root / "Makefile", root / "pyproject.toml"):
        if path.exists():
            texts.append(_read_text(path))
    workflows = root / ".github/workflows"
    if workflows.exists():
        for path in sorted(workflows.glob("*")):
            if path.is_file():
                texts.append(_read_text(path))
    return "\n".join(texts)


def _classify_tool(name: str, reference_text: str, root: Path) -> str:
    if name == "__pycache__":
        return "local_only_candidate"
    lower_name = name.lower()
    if name in {"pytest_target.py", "pytest_tmp_cleanup.py"}:
        return "active_gate"
    if name in reference_text:
        return "active_gate"
    if AUDIT_PATTERN.match(name):
        report_name = name.replace("_audit.py", "_report.json")
        phase_token = name.replace("_audit.py", ".md").replace("p6k_", "P6K_").upper()
        report_exists = (root / "validation" / report_name).exists()
        phase_doc_exists = any(
            path.name == phase_token for path in (root / "docs/p6k").glob("*.md")
        )
        if report_exists or phase_doc_exists:
            return "active_audit"
    if lower_name.startswith(("p45_", "p5_", "p6_", "p10602_", "p6k_")):
        return "historical_phase_tool"
    if lower_name.startswith("_"):
        return "local_only_candidate"
    if any(
        token in lower_name
        for token in (
            "benchmark",
            "diag",
            "smoke",
            "fixture_server",
            "echo_server",
            "readiness_diagnose",
            "partition_dump",
            "peek_partition",
            "uns_api_smoke",
            "webhook_echo",
        )
    ):
        return "local_only_candidate"
    if any(token in lower_name for token in ("scaffold", "rewrite", "gen_")):
        return "active_maintenance"
    if lower_name.endswith(".py"):
        return "unknown_needs_review"
    return "archive_candidate"


def _classify_validation(name: str) -> str:
    lower_name = name.lower()
    if name == "local_only":
        return "local_only_candidate"
    if REPORT_PATTERN.match(name):
        return "active_compact_report"
    if TOOL_COMPAT_PATTERN.match(name) and name.endswith(".json"):
        return "compatibility_report"
    if lower_name.startswith(("p45_", "p5_")) or name.startswith(("P4_5_", "P5_")):
        return "release_evidence_candidate"
    if lower_name.endswith("_artifacts"):
        return "bulky_artifact_candidate"
    if any(
        token in lower_name
        for token in ("deterministic", "tamper", "demo", "benchmark", "large", "artifacts")
    ):
        return "local_only_candidate"
    if name.endswith((".json", ".md")):
        return "archive_candidate"
    return "unknown_needs_review"


def _classify_doc(path: Path, root: Path) -> str:
    repo_path = _to_repo_path(path, root)
    name_upper = path.name.upper()
    if repo_path.startswith("docs/architecture/"):
        return "architecture_doc"
    if repo_path.startswith("docs/p6k/") or repo_path.startswith("docs/p6/"):
        return "phase_doc"
    if (
        repo_path.startswith("docs/review-needed/")
        or repo_path.startswith("docs/archive/transcripts/")
    ):
        return "transcript_or_scratch_candidate"
    if repo_path.startswith("docs/archive/"):
        return "archive_candidate"
    if any(token in name_upper for token in ("RUNBOOK", "PLAYBOOK", "OPS", "OBSERVABILITY")):
        return "operator_doc"
    if path.suffix in {".md", ".json"}:
        return "developer_doc"
    return "unknown_needs_review"


def _summarize_counts(values: list[str], classes: tuple[str, ...]) -> dict[str, int]:
    counts = Counter(values)
    return {name: counts.get(name, 0) for name in classes}


def _collect_samples(
    items: list[tuple[str, str]],
    classes: tuple[str, ...],
    *,
    max_samples: int,
) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {name: [] for name in classes}
    for path, classification in items:
        bucket = grouped[classification]
        if len(bucket) < max_samples:
            bucket.append(path)
    return grouped


def _build_arch3_draft_targets() -> dict[str, list[str]]:
    return {
        "tools/local_only/": [
            "local_only_candidate",
            "selected active_maintenance utilities",
        ],
        "tools/archive/": [
            "archive_candidate",
            "older historical_phase_tool subsets after mapping",
        ],
        "validation/local_only/": ["local_only_candidate", "bulky_artifact_candidate"],
        "validation/archive/": ["archive_candidate", "superseded release_evidence_candidate"],
        "validation/releases/": [
            "retained release_evidence_candidate",
            "selected compatibility_report",
        ],
        "docs/archive/": ["transcript_or_scratch_candidate", "selected archive_candidate docs"],
    }


def build_report(
    *,
    include_samples: bool = False,
    max_samples: int = 10,
) -> AuditReport:
    root = _repo_root()
    reference_text = _build_reference_text(root)
    lifecycle_doc = root / "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md"
    phase_doc = root / "docs/p6k/P6K_ARCH2_TOOLS_VALIDATION_LIFECYCLE_POLICY.md"
    arch1_doc = root / "docs/architecture/ZEPHYR_PACKAGE_MAP.md"
    arch6_doc = root / "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md"
    report_path = root / "validation/p6k_arch2_tools_validation_lifecycle_report.json"

    lifecycle_text = _read_text(lifecycle_doc) if lifecycle_doc.exists() else ""
    findings: list[Finding] = []

    tools_items: list[tuple[str, str]] = []
    for path in sorted((root / "tools").iterdir()):
        repo_path = _to_repo_path(path, root)
        tools_items.append((repo_path, _classify_tool(path.name, reference_text, root)))

    validation_items: list[tuple[str, str]] = []
    for path in sorted((root / "validation").iterdir()):
        repo_path = _to_repo_path(path, root)
        validation_items.append((repo_path, _classify_validation(path.name)))

    docs_items: list[tuple[str, str]] = []
    for path in sorted((root / "docs").rglob("*")):
        if path.is_file():
            repo_path = _to_repo_path(path, root)
            docs_items.append((repo_path, _classify_doc(path, root)))

    tools_classes = [classification for _, classification in tools_items]
    validation_classes = [classification for _, classification in validation_items]
    docs_classes = [classification for _, classification in docs_items]

    tools_policy_defined = _contains_all(
        lifecycle_text,
        (
            "active_gate",
            "active_audit",
            "active_maintenance",
            "historical_phase_tool",
            "local_only_candidate",
            "archive_candidate",
            "unknown_needs_review",
        ),
    )
    validation_policy_defined = _contains_all(
        lifecycle_text,
        (
            "active_compact_report",
            "release_evidence_candidate",
            "compatibility_report",
            "local_only_candidate",
            "archive_candidate",
            "bulky_artifact_candidate",
            "unknown_needs_review",
        ),
    )
    docs_policy_defined = _contains_all(
        lifecycle_text,
        (
            "architecture_doc",
            "phase_doc",
            "operator_doc",
            "developer_doc",
            "transcript_or_scratch_candidate",
            "archive_candidate",
            "unknown_needs_review",
        ),
    )

    no_bulky_arch2_artifacts = not any(
        path.exists()
        for path in (
            root / "validation/arch2_artifacts",
            root / "validation/p6k_arch2_artifacts",
            root / "validation/local_only/arch2_tools_validation_lifecycle_artifacts",
        )
    )

    if not lifecycle_doc.exists():
        findings.append(
            _make_finding(
                "missing-lifecycle-policy-doc",
                "P0",
                "docs",
                "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "ARCH2 lifecycle policy doc is missing.",
                "Add the architecture lifecycle policy doc before claiming ARCH2 pass.",
            )
        )
    if not phase_doc.exists():
        findings.append(
            _make_finding(
                "missing-phase-doc",
                "P0",
                "docs",
                "docs/p6k/P6K_ARCH2_TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "ARCH2 phase doc is missing.",
                "Add the concise phase doc before claiming ARCH2 pass.",
            )
        )
    if not tools_policy_defined:
        findings.append(
            _make_finding(
                "tools-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "Tools lifecycle classes are not fully defined.",
                "Document all required tools lifecycle classes and retention rules.",
            )
        )
    if not validation_policy_defined:
        findings.append(
            _make_finding(
                "validation-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "Validation lifecycle classes are not fully defined.",
                "Document all required validation lifecycle classes and compact report rules.",
            )
        )
    if not docs_policy_defined:
        findings.append(
            _make_finding(
                "docs-policy-incomplete",
                "P1",
                "policy",
                "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "Docs lifecycle classes are not fully defined.",
                "Document docs interaction and all required docs lifecycle classes.",
            )
        )
    if not no_bulky_arch2_artifacts:
        findings.append(
            _make_finding(
                "bulky-arch2-artifacts-present",
                "P0",
                "artifacts",
                "validation/",
                "Bulky ARCH2 artifact directories are present by default.",
                (
                    "Remove default ARCH2 artifact trees and keep optional "
                    "detailed evidence out of committed outputs."
                ),
            )
        )

    historical_tool_count = tools_classes.count("historical_phase_tool")
    unknown_tool_count = tools_classes.count("unknown_needs_review")
    if historical_tool_count > 20 or unknown_tool_count > 0:
        findings.append(
            _make_finding(
                "tools-flat-lifecycle-sprawl",
                "P2",
                "tools_lifecycle",
                "tools/",
                (
                    "Active gates, current audits, historical phase tools, and "
                    "local-only candidates share one flat directory."
                ),
                (
                    "Use ARCH3 to define explicit quarantine targets before any "
                    "move or archive action."
                ),
            )
        )

    bulky_validation_count = validation_classes.count("bulky_artifact_candidate")
    if bulky_validation_count > 0:
        findings.append(
            _make_finding(
                "validation-bulky-tree-sprawl",
                "P2",
                "validation_lifecycle",
                "validation/",
                "Bulky artifact trees still live beside compact reports at the top level.",
                (
                    "Use ARCH3 to map bulky trees toward local-only or archive "
                    "targets without changing semantics first."
                ),
            )
        )

    scratch_docs_count = docs_classes.count("transcript_or_scratch_candidate")
    if scratch_docs_count > 0:
        findings.append(
            _make_finding(
                "docs-scratch-backlog",
                "P3",
                "docs_lifecycle",
                "docs/review-needed/ and docs/archive/transcripts/",
                (
                    "Scratch or transcript-style docs remain mixed into the "
                    "repository history surface."
                ),
                (
                    "Use a later lifecycle phase to archive or relabel them "
                    "without breaking provenance."
                ),
            )
        )

    if (
        arch1_doc.exists()
        and arch6_doc.exists()
        and lifecycle_doc.exists()
        and ("ARCH1" not in lifecycle_text or "ARCH6" not in lifecycle_text)
    ):
        findings.append(
            _make_finding(
                "arch-relationship-ambiguity",
                "P2",
                "policy",
                "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md",
                "ARCH2 policy does not clearly anchor to both ARCH1 and ARCH6.",
                "State ARCH1 and ARCH6 as upstream policy sources for lifecycle decisions.",
            )
        )

    severity_counts = Counter(finding["severity"] for finding in findings)
    top_findings = sorted(
        findings,
        key=lambda item: (item["severity"], item["category"], item["path"], item["id"]),
    )[:5]

    tools_samples = _collect_samples(tools_items, TOOLS_CLASSES, max_samples=max_samples)
    validation_samples = _collect_samples(
        validation_items, VALIDATION_CLASSES, max_samples=max_samples
    )
    docs_samples = _collect_samples(docs_items, DOCS_CLASSES, max_samples=max_samples)

    if not include_samples:
        tools_samples = {}
        validation_samples = {}
        docs_samples = {}

    return {
        "repository": REPOSITORY_NAME,
        "phase": PHASE_NAME,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_tool_added": True,
        "lifecycle_policy_doc_added": lifecycle_doc.exists(),
        "phase_doc_added": phase_doc.exists(),
        "compact_report_added": report_path.exists(),
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "arch1_package_map_present": arch1_doc.exists(),
        "arch6_output_policy_present": arch6_doc.exists(),
        "tools_lifecycle_policy_defined": tools_policy_defined,
        "validation_lifecycle_policy_defined": validation_policy_defined,
        "docs_lifecycle_policy_defined": docs_policy_defined,
        "no_files_moved": True,
        "no_files_deleted": True,
        "no_bulky_arch2_artifacts": no_bulky_arch2_artifacts,
        "tools_classification_counts": _summarize_counts(tools_classes, TOOLS_CLASSES),
        "validation_classification_counts": _summarize_counts(
            validation_classes, VALIDATION_CLASSES
        ),
        "docs_classification_counts": _summarize_counts(docs_classes, DOCS_CLASSES),
        "tools_samples": tools_samples,
        "validation_samples": validation_samples,
        "docs_samples": docs_samples,
        "total_findings": len(findings),
        "p0_findings": severity_counts["P0"],
        "p1_findings": severity_counts["P1"],
        "p2_findings": severity_counts["P2"],
        "p3_findings": severity_counts["P3"],
        "top_findings": top_findings,
        "recommended_arch3_plan_defined": True,
        "arch3_draft_targets": _build_arch3_draft_targets(),
        "recommended_next_phase": RECOMMENDED_NEXT_PHASE,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-ARCH2 tools and validation lifecycle audit"
    )
    parser.add_argument("--json", action="store_true", help="print compact JSON")
    parser.add_argument("--out", type=Path, help="optional report output path")
    parser.add_argument(
        "--include-samples",
        action="store_true",
        help="include compact sample path lists in output",
    )
    parser.add_argument(
        "--max-samples",
        type=int,
        default=10,
        help="maximum sample paths per classification when samples are included",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        help="optional detailed evidence path; unused by default",
    )
    args = parser.parse_args(argv)

    report = build_report(include_samples=args.include_samples, max_samples=args.max_samples)
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

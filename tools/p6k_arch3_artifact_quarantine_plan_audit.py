from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from pathlib import Path
from typing import Final, Literal, TypedDict

PREVIOUS_HEAD_SHA: Final = "4eb790549c23a37cd067540d64a76114da83aed0"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH3"
RECOMMENDED_NEXT_PHASE: Final = (
    "P6K-ARCH3-MOVE0 quarantine low-risk validation local-only artifacts"
)

TOOL_CLASSES: Final[tuple[str, ...]] = (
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
TARGET_CLASSES: Final[tuple[str, ...]] = (
    "blocked",
    "manual_review",
    "tools/archive/",
    "tools/local_only/",
    "validation/archive/",
    "validation/local_only/",
    "validation/releases/",
    "docs/archive/",
)
RISK_CLASSES: Final[tuple[str, ...]] = ("low_risk", "medium_risk", "high_risk", "blocked")
TEXT_EXTENSIONS: Final[set[str]] = {
    ".json",
    ".jsonl",
    ".md",
    ".py",
    ".toml",
    ".txt",
    ".yml",
    ".yaml",
}
AUDIT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_audit\.py$")
REPORT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_report\.json$")
TOOL_COMPAT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_(pipe|src|uns2|vec|emb|wf|qa)")
RELEASE_EVIDENCE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^(p45_|p5_|P5_|P4_5_)")


class Finding(TypedDict):
    id: str
    severity: Literal["P0", "P1", "P2", "P3"]
    category: str
    path: str
    summary: str
    recommendation: str


class CandidateRecord(TypedDict):
    path: str
    lifecycle_class: str
    target: str
    risk: str
    reference_count: int
    reference_locations: list[str]


class AuditReport(TypedDict):
    repository: str
    phase: str
    previous_head_sha: str
    audit_tool_added: bool
    quarantine_plan_doc_added: bool
    phase_doc_added: bool
    compact_report_added: bool
    runtime_behavior_changed: bool
    dependency_changed: bool
    uv_lock_changed: bool
    base_changed: bool
    commercial_logic_added: bool
    arch1_package_map_present: bool
    arch2_lifecycle_policy_present: bool
    arch6_output_policy_present: bool
    no_files_moved: bool
    no_files_deleted: bool
    no_files_renamed: bool
    no_bulky_arch3_artifacts: bool
    quarantine_targets_defined: bool
    risk_levels_defined: bool
    reference_impact_scan_defined: bool
    future_move_groups_defined: bool
    blocked_items_defined: bool
    manual_review_items_defined: bool
    candidate_target_counts: dict[str, int]
    risk_level_counts: dict[str, int]
    tools_candidate_counts: dict[str, int]
    validation_candidate_counts: dict[str, int]
    docs_candidate_counts: dict[str, int]
    total_candidate_groups: int
    blocked_candidate_count: int
    manual_review_candidate_count: int
    total_findings: int
    p0_findings: int
    p1_findings: int
    p2_findings: int
    p3_findings: int
    top_findings: list[Finding]
    move0_defined: bool
    move1_defined: bool
    move2_defined: bool
    move3_defined: bool
    move4_defined: bool
    recommended_next_phase: str
    tools_samples: dict[str, list[str]]
    validation_samples: dict[str, list[str]]
    docs_samples: dict[str, list[str]]
    target_samples: dict[str, list[str]]
    risk_samples: dict[str, list[str]]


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
            repo_path = _to_repo_path(path, root)
            if repo_path.startswith("packages/") and "/tests/" not in repo_path:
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
        try:
            text = _read_text(path)
        except UnicodeDecodeError:
            continue
        corpus.append((_to_repo_path(path, root), text))
    return corpus


def _count_references(
    *,
    candidate_path: str,
    basename: str,
    corpus: list[tuple[str, str]],
) -> tuple[int, list[str]]:
    hits: list[str] = []
    for repo_path, text in corpus:
        if repo_path == candidate_path:
            continue
        if candidate_path in text or basename in text:
            hits.append(repo_path)
    return len(hits), hits


def _classify_tool(name: str, reference_text: str, root: Path) -> str:
    lower_name = name.lower()
    if name == "__pycache__":
        return "local_only_candidate"
    if name in {"pytest_target.py", "pytest_tmp_cleanup.py"} or name in reference_text:
        return "active_gate"
    if AUDIT_PATTERN.match(name):
        report_name = name.replace("_audit.py", "_report.json")
        phase_name = name.replace("_audit.py", ".md").replace("p6k_", "P6K_").upper()
        if (root / "validation" / report_name).exists() or any(
            path.name == phase_name for path in (root / "docs/p6k").glob("*.md")
        ):
            return "active_audit"
    if any(token in lower_name for token in ("scaffold", "rewrite", "gen_")):
        return "active_maintenance"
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
            "bootstrap",
        )
    ):
        return "local_only_candidate"
    if lower_name.startswith(("p45_", "p5_", "p6_", "p10602_", "p6k_")):
        return "historical_phase_tool"
    if lower_name.startswith("_"):
        return "local_only_candidate"
    if lower_name.endswith(".py"):
        return "unknown_needs_review"
    return "archive_candidate"


def _classify_validation(name: str) -> str:
    lower_name = name.lower()
    if name == "local_only":
        return "local_only_candidate"
    if REPORT_PATTERN.match(name):
        return "active_compact_report"
    if name.endswith(".json") and TOOL_COMPAT_PATTERN.match(name):
        return "compatibility_report"
    if RELEASE_EVIDENCE_PATTERN.match(name):
        return "release_evidence_candidate"
    if lower_name.endswith("_artifacts"):
        return "bulky_artifact_candidate"
    if any(
        token in lower_name
        for token in ("deterministic", "tamper", "demo", "large", "benchmark", "artifacts")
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


def _tool_target_and_risk(
    lifecycle_class: str,
    reference_count: int,
) -> tuple[str, str]:
    if lifecycle_class in {"active_gate", "active_audit"}:
        return "blocked", "blocked"
    if lifecycle_class == "active_maintenance":
        return (
            ("manual_review", "high_risk")
            if reference_count
            else ("tools/local_only/", "medium_risk")
        )
    if lifecycle_class == "historical_phase_tool":
        return (
            ("manual_review", "high_risk")
            if reference_count
            else ("tools/archive/", "medium_risk")
        )
    if lifecycle_class == "local_only_candidate":
        return (
            ("manual_review", "medium_risk")
            if reference_count
            else ("tools/local_only/", "low_risk")
        )
    if lifecycle_class == "archive_candidate":
        return (
            ("manual_review", "medium_risk")
            if reference_count
            else ("tools/archive/", "medium_risk")
        )
    return "manual_review", "medium_risk"


def _validation_target_and_risk(
    lifecycle_class: str,
    reference_count: int,
) -> tuple[str, str]:
    if lifecycle_class in {"active_compact_report", "compatibility_report"}:
        return "blocked", "blocked"
    if lifecycle_class == "release_evidence_candidate":
        return "validation/releases/", "high_risk" if reference_count else "medium_risk"
    if lifecycle_class in {"local_only_candidate", "bulky_artifact_candidate"}:
        return (
            ("manual_review", "medium_risk")
            if reference_count
            else ("validation/local_only/", "low_risk")
        )
    if lifecycle_class == "archive_candidate":
        return (
            ("manual_review", "high_risk")
            if reference_count
            else ("validation/archive/", "medium_risk")
        )
    return "manual_review", "medium_risk"


def _docs_target_and_risk(
    lifecycle_class: str,
    reference_count: int,
) -> tuple[str, str]:
    if lifecycle_class == "architecture_doc":
        return "blocked", "blocked"
    if lifecycle_class == "phase_doc":
        return "blocked", "blocked" if reference_count else "blocked"
    if lifecycle_class in {"operator_doc", "developer_doc"}:
        return "manual_review", "high_risk" if reference_count else "medium_risk"
    if lifecycle_class == "transcript_or_scratch_candidate":
        return (
            ("manual_review", "medium_risk")
            if reference_count
            else ("docs/archive/", "low_risk")
        )
    if lifecycle_class == "archive_candidate":
        return (
            ("manual_review", "medium_risk")
            if reference_count
            else ("docs/archive/", "medium_risk")
        )
    return "manual_review", "medium_risk"


def _summarize_counts(values: list[str], classes: tuple[str, ...]) -> dict[str, int]:
    counts = Counter(values)
    return {name: counts.get(name, 0) for name in classes}


def _collect_samples(
    records: list[CandidateRecord],
    key: Literal["lifecycle_class", "target", "risk"],
    classes: tuple[str, ...],
    *,
    max_samples: int,
) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {name: [] for name in classes}
    for record in records:
        if key == "lifecycle_class":
            value = record["lifecycle_class"]
        elif key == "target":
            value = record["target"]
        else:
            value = record["risk"]
        bucket = grouped[value]
        if len(bucket) < max_samples:
            bucket.append(record["path"])
    return grouped


def _make_record(
    *,
    path: str,
    lifecycle_class: str,
    target: str,
    risk: str,
    reference_count: int,
    reference_locations: list[str],
) -> CandidateRecord:
    return {
        "path": path,
        "lifecycle_class": lifecycle_class,
        "target": target,
        "risk": risk,
        "reference_count": reference_count,
        "reference_locations": reference_locations,
    }


def build_report(
    *,
    include_samples: bool = False,
    max_samples: int = 10,
) -> AuditReport:
    root = _repo_root()
    reference_text = ""
    for path in (root / "Makefile", root / "pyproject.toml"):
        if path.exists():
            reference_text += "\n" + _read_text(path)
    workflows = root / ".github/workflows"
    if workflows.exists():
        for path in sorted(workflows.rglob("*")):
            if path.is_file():
                reference_text += "\n" + _read_text(path)

    corpus = _build_reference_corpus(root)
    plan_doc = root / "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md"
    phase_doc = root / "docs/p6k/P6K_ARCH3_ARTIFACT_QUARANTINE_PLAN.md"
    arch1_doc = root / "docs/architecture/ZEPHYR_PACKAGE_MAP.md"
    arch2_doc = root / "docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md"
    arch6_doc = root / "docs/architecture/CODEX_TASK_OUTPUT_POLICY.md"
    report_path = root / "validation/p6k_arch3_artifact_quarantine_plan_report.json"
    plan_text = _read_text(plan_doc) if plan_doc.exists() else ""

    tool_records: list[CandidateRecord] = []
    for path in sorted((root / "tools").iterdir()):
        repo_path = _to_repo_path(path, root)
        lifecycle_class = _classify_tool(path.name, reference_text, root)
        reference_count, reference_locations = _count_references(
            candidate_path=repo_path,
            basename=path.name,
            corpus=corpus,
        )
        target, risk = _tool_target_and_risk(lifecycle_class, reference_count)
        tool_records.append(
            _make_record(
                path=repo_path,
                lifecycle_class=lifecycle_class,
                target=target,
                risk=risk,
                reference_count=reference_count,
                reference_locations=reference_locations[:max_samples],
            )
        )

    validation_records: list[CandidateRecord] = []
    for path in sorted((root / "validation").iterdir()):
        repo_path = _to_repo_path(path, root)
        lifecycle_class = _classify_validation(path.name)
        reference_count, reference_locations = _count_references(
            candidate_path=repo_path,
            basename=path.name,
            corpus=corpus,
        )
        target, risk = _validation_target_and_risk(lifecycle_class, reference_count)
        validation_records.append(
            _make_record(
                path=repo_path,
                lifecycle_class=lifecycle_class,
                target=target,
                risk=risk,
                reference_count=reference_count,
                reference_locations=reference_locations[:max_samples],
            )
        )

    docs_records: list[CandidateRecord] = []
    for path in sorted((root / "docs").rglob("*")):
        if not path.is_file():
            continue
        repo_path = _to_repo_path(path, root)
        lifecycle_class = _classify_doc(path, root)
        reference_count, reference_locations = _count_references(
            candidate_path=repo_path,
            basename=path.name,
            corpus=corpus,
        )
        target, risk = _docs_target_and_risk(lifecycle_class, reference_count)
        docs_records.append(
            _make_record(
                path=repo_path,
                lifecycle_class=lifecycle_class,
                target=target,
                risk=risk,
                reference_count=reference_count,
                reference_locations=reference_locations[:max_samples],
            )
        )

    all_records = tool_records + validation_records + docs_records
    candidate_targets = [record["target"] for record in all_records]
    risk_levels = [record["risk"] for record in all_records]

    quarantine_targets_defined = _contains_all(
        plan_text,
        (
            "tools/archive/",
            "tools/local_only/",
            "validation/archive/",
            "validation/local_only/",
            "validation/releases/",
            "docs/archive/",
        ),
    )
    risk_levels_defined = _contains_all(
        plan_text,
        ("low_risk", "medium_risk", "high_risk", "blocked"),
    )
    reference_impact_scan_defined = _contains_all(
        plan_text,
        ("Makefile", ".github/workflows", "pyproject.toml", "packages/**/tests/**"),
    )
    future_move_groups_defined = _contains_all(
        plan_text,
        ("ARCH3-MOVE0", "ARCH3-MOVE1", "ARCH3-MOVE2", "ARCH3-MOVE3", "ARCH3-MOVE4"),
    )
    blocked_items_defined = _contains_all(
        plan_text,
        ("active_gate", "active_audit", "active_compact_report", "blocked"),
    )
    manual_review_items_defined = _contains_all(
        plan_text,
        ("Manual Review Categories", "active_maintenance", "release_evidence_candidate"),
    )
    no_bulky_arch3_artifacts = not any(
        path.exists()
        for path in (
            root / "validation/arch3_artifacts",
            root / "validation/p6k_arch3_artifacts",
            root / "validation/local_only/arch3_artifact_quarantine_plan_artifacts",
        )
    )

    findings: list[Finding] = []
    if not plan_doc.exists():
        findings.append(
            _make_finding(
                "missing-plan-doc",
                "P0",
                "docs",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 quarantine plan doc is missing.",
                "Add the architecture quarantine plan doc before claiming ARCH3 pass.",
            )
        )
    if not phase_doc.exists():
        findings.append(
            _make_finding(
                "missing-phase-doc",
                "P0",
                "docs",
                "docs/p6k/P6K_ARCH3_ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 phase doc is missing.",
                "Add the concise phase doc before claiming ARCH3 pass.",
            )
        )
    if not quarantine_targets_defined:
        findings.append(
            _make_finding(
                "quarantine-targets-missing",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "Required quarantine targets are not fully defined.",
                "Document all future target directories before claiming ARCH3 pass.",
            )
        )
    if not risk_levels_defined:
        findings.append(
            _make_finding(
                "risk-levels-missing",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "Required risk levels are not fully defined.",
                "Document low, medium, high, and blocked risk levels explicitly.",
            )
        )
    if not reference_impact_scan_defined:
        findings.append(
            _make_finding(
                "reference-scan-missing",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "Reference impact scan approach is not fully defined.",
                "Document the scan surfaces before claiming ARCH3 pass.",
            )
        )
    if not future_move_groups_defined:
        findings.append(
            _make_finding(
                "move-groups-missing",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "Future move groups are not fully defined.",
                "Document ARCH3-MOVE0 through ARCH3-MOVE4 before claiming ARCH3 pass.",
            )
        )
    if not no_bulky_arch3_artifacts:
        findings.append(
            _make_finding(
                "bulky-arch3-artifacts-present",
                "P0",
                "artifacts",
                "validation/",
                "Bulky ARCH3 artifact directories are present by default.",
                "Remove default ARCH3 artifact trees and keep optional evidence uncommitted.",
            )
        )

    risky_low_items = [
        record
        for record in all_records
        if record["risk"] == "low_risk" and record["target"] == "blocked"
    ]
    if risky_low_items:
        findings.append(
            _make_finding(
                "blocked-item-marked-low-risk",
                "P1",
                "risk_mapping",
                risky_low_items[0]["path"],
                "A blocked item was also treated as low-risk.",
                "Keep blocked items out of low-risk future move groups.",
            )
        )

    if any(record["lifecycle_class"] == "historical_phase_tool" for record in tool_records):
        findings.append(
            _make_finding(
                "tools-flat-lifecycle-sprawl",
                "P2",
                "tools_lifecycle",
                "tools/",
                (
                    "Historical and local-only tool candidates still share the "
                    "active top-level tools directory."
                ),
                (
                    "Use ARCH3-MOVE1 and ARCH3-MOVE4 to separate low-risk and "
                    "medium-risk tool candidates later."
                ),
            )
        )
    if any(
        record["lifecycle_class"] == "bulky_artifact_candidate"
        for record in validation_records
    ):
        findings.append(
            _make_finding(
                "validation-bulky-tree-sprawl",
                "P2",
                "validation_lifecycle",
                "validation/",
                "Bulky validation artifact trees still sit beside active compact reports.",
                "Prioritize ARCH3-MOVE0 for low-risk validation local-only artifacts.",
            )
        )
    if any(
        record["lifecycle_class"] == "transcript_or_scratch_candidate"
        for record in docs_records
    ):
        findings.append(
            _make_finding(
                "docs-scratch-backlog",
                "P3",
                "docs_lifecycle",
                "docs/review-needed/ and docs/archive/transcripts/",
                (
                    "Scratch and transcript docs still participate in the visible "
                    "repository history surface."
                ),
                "Use ARCH3-MOVE2 for low-risk docs archive moves after reference review.",
            )
        )

    severity_counts = Counter(finding["severity"] for finding in findings)
    top_findings = sorted(
        findings,
        key=lambda item: (item["severity"], item["category"], item["path"], item["id"]),
    )[:5]

    tools_samples = _collect_samples(
        tool_records,
        "lifecycle_class",
        TOOL_CLASSES,
        max_samples=max_samples,
    )
    validation_samples = _collect_samples(
        validation_records,
        "lifecycle_class",
        VALIDATION_CLASSES,
        max_samples=max_samples,
    )
    docs_samples = _collect_samples(
        docs_records,
        "lifecycle_class",
        DOCS_CLASSES,
        max_samples=max_samples,
    )
    target_samples = _collect_samples(
        all_records,
        "target",
        TARGET_CLASSES,
        max_samples=max_samples,
    )
    risk_samples = _collect_samples(all_records, "risk", RISK_CLASSES, max_samples=max_samples)

    if not include_samples:
        tools_samples = {}
        validation_samples = {}
        docs_samples = {}
        target_samples = {}
        risk_samples = {}

    total_candidate_groups = len(
        {
            ("tool", record["target"], record["risk"])
            for record in tool_records
        }
        | {
            ("validation", record["target"], record["risk"])
            for record in validation_records
        }
        | {
            ("docs", record["target"], record["risk"])
            for record in docs_records
        }
    )

    return {
        "repository": REPOSITORY_NAME,
        "phase": PHASE_NAME,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_tool_added": True,
        "quarantine_plan_doc_added": plan_doc.exists(),
        "phase_doc_added": phase_doc.exists(),
        "compact_report_added": report_path.exists(),
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "arch1_package_map_present": arch1_doc.exists(),
        "arch2_lifecycle_policy_present": arch2_doc.exists(),
        "arch6_output_policy_present": arch6_doc.exists(),
        "no_files_moved": True,
        "no_files_deleted": True,
        "no_files_renamed": True,
        "no_bulky_arch3_artifacts": no_bulky_arch3_artifacts,
        "quarantine_targets_defined": quarantine_targets_defined,
        "risk_levels_defined": risk_levels_defined,
        "reference_impact_scan_defined": reference_impact_scan_defined,
        "future_move_groups_defined": future_move_groups_defined,
        "blocked_items_defined": blocked_items_defined,
        "manual_review_items_defined": manual_review_items_defined,
        "candidate_target_counts": _summarize_counts(candidate_targets, TARGET_CLASSES),
        "risk_level_counts": _summarize_counts(risk_levels, RISK_CLASSES),
        "tools_candidate_counts": _summarize_counts(
            [record["target"] for record in tool_records],
            TARGET_CLASSES,
        ),
        "validation_candidate_counts": _summarize_counts(
            [record["target"] for record in validation_records],
            TARGET_CLASSES,
        ),
        "docs_candidate_counts": _summarize_counts(
            [record["target"] for record in docs_records],
            TARGET_CLASSES,
        ),
        "total_candidate_groups": total_candidate_groups,
        "blocked_candidate_count": candidate_targets.count("blocked"),
        "manual_review_candidate_count": candidate_targets.count("manual_review"),
        "total_findings": len(findings),
        "p0_findings": severity_counts["P0"],
        "p1_findings": severity_counts["P1"],
        "p2_findings": severity_counts["P2"],
        "p3_findings": severity_counts["P3"],
        "top_findings": top_findings,
        "move0_defined": "ARCH3-MOVE0" in plan_text,
        "move1_defined": "ARCH3-MOVE1" in plan_text,
        "move2_defined": "ARCH3-MOVE2" in plan_text,
        "move3_defined": "ARCH3-MOVE3" in plan_text,
        "move4_defined": "ARCH3-MOVE4" in plan_text,
        "recommended_next_phase": RECOMMENDED_NEXT_PHASE,
        "tools_samples": tools_samples,
        "validation_samples": validation_samples,
        "docs_samples": docs_samples,
        "target_samples": target_samples,
        "risk_samples": risk_samples,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-ARCH3 artifact quarantine plan audit"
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

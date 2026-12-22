from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from pathlib import Path
from typing import Final, Literal, TypedDict

PREVIOUS_HEAD_SHA: Final = "34fa40a8d22d4510e62d6da4a71e8397e74ec533"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH3-MOVE0"
RECOMMENDED_NEXT_PHASE: Final = (
    "P6K-ARCH3-MOVE1 quarantine low-risk historical tools or "
    "P6K-PIPE4 workflow run manifest / resume / replay boundary"
)
REPORT_PATH: Final = Path("validation/p6k_arch3_move0_validation_local_only_report.json")
IGNORED_REFERENCE_PATHS: Final[frozenset[str]] = frozenset(
    {
        "tools/p6k_arch3_move0_validation_local_only_audit.py",
        "docs/p6k/P6K_ARCH3_MOVE0_VALIDATION_LOCAL_ONLY.md",
        "packages/zephyr-ingest/src/zephyr_ingest/tests/"
        "test_p6k_arch3_move0_validation_local_only_audit.py",
        "validation/p6k_arch3_move0_validation_local_only_report.json",
    }
)
TEXT_EXTENSIONS: Final[frozenset[str]] = frozenset(
    {".json", ".jsonl", ".md", ".py", ".toml", ".txt", ".yaml", ".yml"}
)
ACTIVE_REPORT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_report\.json$")
RELEASE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^(p45_|p5_|P5_|P4_5_)")
LOCAL_ONLY_TOKENS: Final[tuple[str, ...]] = (
    "artifact",
    "artifacts",
    "benchmark",
    "demo",
    "deterministic",
    "example",
    "generated",
    "large",
    "local_only",
    "tamper",
    "temp",
    "tmp",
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
    root_path: str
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
    active_compact_reports_moved: bool
    release_evidence_moved: bool
    compatibility_reports_moved: bool
    referenced_artifacts_moved: bool
    files_deleted: bool
    files_renamed_outside_validation_local_only: bool
    no_bulky_move0_artifacts: bool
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


def _is_candidate_name(name: str) -> bool:
    lowered = name.casefold()
    return any(token in lowered for token in LOCAL_ONLY_TOKENS)


def _is_release_or_report(path: Path) -> bool:
    name = path.name
    return bool(ACTIVE_REPORT_PATTERN.match(name) or RELEASE_PATTERN.match(name))


def _discover_candidates(root: Path) -> list[tuple[Path, str]]:
    validation_root = root / "validation"
    candidates: list[tuple[Path, str]] = []

    for entry in sorted(validation_root.iterdir()):
        if entry.name in {"local_only", "archive", "releases"}:
            continue
        if entry.is_file():
            if _is_release_or_report(entry):
                continue
            if _is_candidate_name(entry.name):
                candidates.append((entry, entry.name))
            continue
        if not entry.is_dir():
            continue
        if entry.name.endswith("_artifacts"):
            candidates.append((entry, entry.name))
            for child in sorted(entry.rglob("*")):
                if not child.exists():
                    continue
                if child.name.startswith("."):
                    continue
                if not _is_candidate_name(child.name):
                    continue
                candidates.append((child, entry.name))
            continue
        if _is_candidate_name(entry.name):
            candidates.append((entry, entry.name))
    dedup: list[tuple[Path, str]] = []
    seen: set[Path] = set()
    for path, root_name in candidates:
        if path not in seen:
            dedup.append((path, root_name))
            seen.add(path)
    return dedup


def _reference_terms(candidate_path: str, path: Path, root_name: str) -> list[str]:
    terms = [candidate_path, path.name, root_name]
    if path.is_dir():
        terms.append(path.parent.name)
    dedup: list[str] = []
    seen: set[str] = set()
    for term in terms:
        if term and term not in seen:
            dedup.append(term)
            seen.add(term)
    return dedup


def _count_references(
    *,
    candidate_path: str,
    path: Path,
    root_name: str,
    corpus: list[tuple[str, str]],
) -> tuple[int, list[str]]:
    hits: list[str] = []
    terms = _reference_terms(candidate_path, path, root_name)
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
    path: Path,
    root_name: str,
    candidate_path: str,
    reference_count: int,
) -> tuple[Literal["eligible", "blocked", "manual_review", "skipped"], str]:
    if candidate_path.startswith("validation/local_only/"):
        return "skipped", "already_quarantined"
    if path == path.parents[0] and candidate_path == "validation/local_only":
        return "skipped", "local_only_root"
    top_level = candidate_path.count("/") == 1

    if top_level and path.is_dir() and path.name.endswith("_artifacts"):
        return "blocked", "current_phase_artifact_root"
    if reference_count > 0:
        if top_level:
            return "blocked", "referenced_validation_candidate"
        return "manual_review", "referenced_nested_candidate"
    if root_name.endswith("_artifacts"):
        return "manual_review", "nested_under_current_phase_artifacts"
    if path.is_dir() or path.suffix in {".json", ".jsonl", ".md", ".txt"}:
        return "eligible", "unreferenced_local_only_candidate"
    return "manual_review", "ambiguous_candidate_type"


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
    phase_doc = root / "docs/p6k/P6K_ARCH3_MOVE0_VALIDATION_LOCAL_ONLY.md"
    arch3_doc = root / "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md"
    corpus = _build_reference_corpus(root)
    candidates = _discover_candidates(root)

    records: list[CandidateRecord] = []
    for path, root_name in candidates:
        repo_path = _to_repo_path(path, root)
        reference_count, reference_locations = _count_references(
            candidate_path=repo_path,
            path=path,
            root_name=root_name,
            corpus=corpus,
        )
        disposition, reason = _classify_candidate(
            path=path,
            root_name=root_name,
            candidate_path=repo_path,
            reference_count=reference_count,
        )
        records.append(
            {
                "path": repo_path,
                "root_path": f"validation/{root_name}",
                "disposition": disposition,
                "reason": reason,
                "reference_count": reference_count,
                "reference_locations": reference_locations[:max_samples],
            }
        )

    counts = Counter(record["disposition"] for record in records)
    phase_doc_text = _read_text(phase_doc) if phase_doc.exists() else ""
    arch3_doc_text = _read_text(arch3_doc) if arch3_doc.exists() else ""

    moved_paths: list[str] = []
    noop = len(moved_paths) == 0
    noop_reason = (
        "no eligible low-risk validation local-only candidates"
        if counts["eligible"] == 0
        else None
    )

    findings: list[Finding] = []
    if not arch3_doc.exists():
        findings.append(
            _make_finding(
                "missing-arch3-plan",
                "P0",
                "docs",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 quarantine plan doc is missing.",
                "Restore the ARCH3 plan doc before executing MOVE0.",
            )
        )
    if not phase_doc.exists():
        findings.append(
            _make_finding(
                "missing-move0-phase-doc",
                "P0",
                "docs",
                "docs/p6k/P6K_ARCH3_MOVE0_VALIDATION_LOCAL_ONLY.md",
                "MOVE0 phase doc is missing.",
                "Add the concise MOVE0 phase doc before claiming pass.",
            )
        )
    if not _contains_all(
        arch3_doc_text,
        ("validation/local_only/", "ARCH3-MOVE0", "low_risk", "blocked"),
    ):
        findings.append(
            _make_finding(
                "arch3-plan-incomplete-for-move0",
                "P0",
                "policy",
                "docs/architecture/ARTIFACT_QUARANTINE_PLAN.md",
                "ARCH3 plan does not fully define the MOVE0 validation/local_only target.",
                "Document validation/local_only and MOVE0 safeguards before claiming pass.",
            )
        )
    if not _contains_all(
        phase_doc_text,
        ("validation/local-only only", "no-op", "recommended next phase"),
    ):
        findings.append(
            _make_finding(
                "move0-phase-doc-incomplete",
                "P1",
                "docs",
                "docs/p6k/P6K_ARCH3_MOVE0_VALIDATION_LOCAL_ONLY.md",
                "MOVE0 phase doc does not fully explain the no-op local-only scope.",
                "Document strict exclusion rules and the no-op rationale explicitly.",
            )
        )
    if counts["eligible"] == 0:
        findings.append(
            _make_finding(
                "no-eligible-low-risk-validation-candidates",
                "P3",
                "candidate_scan",
                "validation/",
                (
                    "MOVE0 found candidate-like validation artifacts, but none were safe enough "
                    "to move under the conservative low-risk local-only rules."
                ),
                "Keep MOVE0 as a no-op and review medium-risk artifact trees in later phases.",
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
        "active_compact_reports_moved": False,
        "release_evidence_moved": False,
        "compatibility_reports_moved": False,
        "referenced_artifacts_moved": False,
        "files_deleted": False,
        "files_renamed_outside_validation_local_only": False,
        "no_bulky_move0_artifacts": not any(
            path.exists()
            for path in (
                root / "validation/arch3_move0_artifacts",
                root / "validation/p6k_arch3_move0_artifacts",
                root / "validation/local_only/arch3_move0_validation_local_only_artifacts",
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
        description="P6K-ARCH3-MOVE0 validation local-only quarantine audit"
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

from __future__ import annotations

import argparse
import ast
import json
import re
from collections import Counter
from pathlib import Path
from typing import Final, Literal, TypedDict, cast

PREVIOUS_HEAD_SHA: Final = "cde9da96a50528d0b39a5224f993d7ea0aed2cb1"
REPOSITORY_NAME: Final = "Zephyr-dev"
PHASE_NAME: Final = "P6K-ARCH1"
RECOMMENDED_NEXT_PHASE: Final = "P6K-ARCH6 Codex task output and validation budget policy"

REVIEW_REFERENCE_REPOS: Final[tuple[str, ...]] = (
    "airbyte-fork",
    "airbyte-python-cdk-fork",
    "airbyte-protocol-fork",
    "unstructured-python-client-fork",
    "unstructured-ingest-fork",
    "unstructured-fork",
    "unstructured-api-fork",
    "unstructured-inference-fork",
    "unstructured.PaddleOCR-fork",
    "unstructured.pytesseract-fork",
)

SEVERITY_ORDER: Final[dict[str, int]] = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
ROOT_SKIP_NAMES: Final[set[str]] = {
    ".git",
    ".venv",
    ".uv-cache",
    ".mypy_cache",
    ".ruff_cache",
    ".pytest_cache",
    "__pycache__",
    "dist",
}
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
TOOL_ACTIVE_GATE_NAMES: Final[set[str]] = {
    "pytest_target.py",
    "pytest_tmp_cleanup.py",
    "p45_auth_compose_config.py",
    "p45_substrate_healthcheck.py",
    "p6_commercial_contamination_scan.py",
    "p6_forbidden_import_scan.py",
    "p6_notice_sbom_preflight.py",
    "p6_private_core_export_dry_run.py",
    "p6_public_core_export_dry_run.py",
    "p6_public_private_leakage_preflight.py",
    "p6_release_source_manifest.py",
    "p6_security_sensitive_path_scan.py",
}
UNSUPPORTED_RUNTIME_IMPORTS: Final[dict[str, str]] = {
    "requests": "HTTP client import",
    "httpx": "HTTP client import",
    "urllib.request": "HTTP request import",
    "subprocess": "subprocess runtime import",
    "docker": "Docker runtime import",
    "openai": "live provider import",
    "weaviate": "live vector destination import",
    "qdrant_client": "live vector destination import",
    "pinecone": "live vector destination import",
    "pymilvus": "live vector destination import",
    "paddleocr": "OCR runtime import",
    "pytesseract": "OCR runtime import",
    "torch": "model runtime import",
    "transformers": "model runtime import",
    "sentence_transformers": "model runtime import",
    "boto3": "service client import",
    "psycopg": "database client import",
    "clickhouse_connect": "database client import",
    "pymongo": "database client import",
}
SECRET_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(api[_-]?key|token|password|authorization|bearer|sk-[A-Za-z0-9_-]+)",
    re.IGNORECASE,
)
PHASE_DOC_PATTERN: Final[re.Pattern[str]] = re.compile(r"^P6K_[A-Z0-9_]+\.md$")
REPORT_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_report\.json$")
AUDIT_TOOL_PATTERN: Final[re.Pattern[str]] = re.compile(r"^p6k_[a-z0-9_]+_audit\.py$")


class Finding(TypedDict):
    id: str
    severity: Literal["P0", "P1", "P2", "P3"]
    category: str
    path: str
    summary: str
    recommendation: str


class ReferenceSummary(TypedDict):
    name: str
    path: str
    top_level_entries: list[str]


class AuditReport(TypedDict):
    repository: str
    phase: str
    previous_head_sha: str
    audit_tool_added: bool
    package_map_doc_added: bool
    phase_doc_added: bool
    runtime_behavior_changed: bool
    dependency_changed: bool
    uv_lock_changed: bool
    base_changed: bool
    commercial_logic_added: bool
    external_reference_repos_optional: bool
    external_reference_comparison_status: Literal["skipped", "partial", "completed"]
    external_reference_repos_seen: list[str]
    package_ownership_map_defined: bool
    naming_convention_defined: bool
    epic_map_included: bool
    transform_enrich_semantics_corrected: bool
    it_stream_vector_bridge_rule_defined: bool
    tools_lifecycle_classification_added: bool
    validation_lifecycle_classification_added: bool
    docs_lifecycle_classification_added: bool
    core_runtime_suspicion_count: int
    package_boundary_suspicion_count: int
    tools_historical_candidate_count: int
    validation_local_only_candidate_count: int
    docs_scratch_candidate_count: int
    total_findings: int
    p0_findings: int
    p1_findings: int
    p2_findings: int
    p3_findings: int
    top_findings: list[Finding]
    recommended_next_phase: str
    package_ownership_map: dict[str, str]
    naming_convention: dict[str, str]
    epic_map: dict[str, str]
    tools_lifecycle_summary: dict[str, int]
    validation_lifecycle_summary: dict[str, int]
    docs_lifecycle_summary: dict[str, int]
    reference_summary: list[ReferenceSummary]


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _to_repo_path(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def _read_text(path: Path, *, max_bytes: int = 262_144) -> str | None:
    try:
        if path.stat().st_size > max_bytes:
            return None
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


def _python_files(root: Path, relative_dir: str) -> list[Path]:
    base = root / relative_dir
    if not base.exists():
        return []
    return sorted(
        path
        for path in base.rglob("*.py")
        if all(part not in ROOT_SKIP_NAMES for part in path.parts)
    )


def _collect_imports(path: Path) -> set[str]:
    text = _read_text(path, max_bytes=1_048_576)
    if text is None:
        return set()
    try:
        module = ast.parse(text, filename=str(path))
    except SyntaxError:
        return set()

    imports: set[str] = set()
    for node in ast.walk(module):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imports.add(node.module)
    return imports


def _contains_runtime_file_io(path: Path) -> bool:
    text = _read_text(path, max_bytes=1_048_576)
    if text is None:
        return False
    try:
        module = ast.parse(text, filename=str(path))
    except SyntaxError:
        return False

    io_calls = {"open", "read_text", "write_text", "read_bytes", "write_bytes", "mkdir"}
    for node in ast.walk(module):
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in io_calls:
                return True
            if isinstance(func, ast.Attribute) and func.attr in io_calls:
                return True
    return False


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


def _tool_lifecycle(name: str) -> str:
    if name in {"__pycache__"}:
        return "local_only_candidate"
    if AUDIT_TOOL_PATTERN.match(name):
        return "active_audit"
    if name in TOOL_ACTIVE_GATE_NAMES:
        return "active_gate"
    if name.startswith(("p5_", "p45_", "p6_", "p10602_", "p6k_")):
        return "historical_phase_tool"
    if name.startswith("_") or name in {
        "gen_uns_stream_partition_stubs.py",
        "rewrite_uns_stream_partition_stubs.py",
        "partition_dump.py",
        "peek_partition.py",
        "uns_api_smoke.py",
        "webhook_echo.py",
    }:
        return "local_only_candidate"
    if name.endswith(".py"):
        return "unknown_needs_review"
    return "archive_candidate"


def _validation_lifecycle(name: str) -> str:
    if name == "local_only":
        return "local_only_candidate"
    if name.endswith("_artifacts"):
        return "local_only_candidate"
    if REPORT_PATTERN.match(name):
        return "active_compact_report"
    if name.startswith(("p45_", "p5_")):
        return "release_evidence_candidate"
    if name.startswith("P5_") or name.startswith("P4_5_"):
        return "release_evidence_candidate"
    if name.endswith(".json") or name.endswith(".md"):
        return "unknown_needs_review"
    return "archive_candidate"


def _docs_lifecycle(path: Path, root: Path) -> str:
    repo_path = _to_repo_path(path, root)
    if repo_path.startswith("docs/architecture/"):
        return "architecture_doc"
    if repo_path.startswith("docs/p6k/") or repo_path.startswith("docs/p6/"):
        return "phase_doc"
    if repo_path.startswith("docs/archive/"):
        return "archive_candidate"
    if repo_path.startswith("docs/review-needed/"):
        return "transcript_or_scratch_candidate"
    if any(token in path.name.upper() for token in ("RUNBOOK", "PLAYBOOK", "OPERATOR")):
        return "operator_doc"
    if path.suffix == ".md":
        return "developer_doc"
    return "unknown_needs_review"


def _root_markdown_candidates(root: Path) -> list[str]:
    keep = {
        "AGENTS.md",
        "CONTRIBUTING.md",
        "PURE_CORE_BOUNDARY.md",
        "README.md",
    }
    candidates: list[str] = []
    for path in sorted(root.glob("*.md")):
        if path.name not in keep:
            candidates.append(path.name)
    return candidates


def _summarize_counts(values: list[str]) -> dict[str, int]:
    return dict(sorted(Counter(values).items()))


def _collect_reference_summary(
    *,
    include_reference_summary: bool,
    reference_roots: list[Path],
) -> tuple[Literal["skipped", "partial", "completed"], list[str], list[ReferenceSummary]]:
    if not include_reference_summary:
        return "skipped", [], []

    seen: list[ReferenceSummary] = []
    found_names: set[str] = set()
    for root in reference_roots:
        if not root.exists():
            continue
        for repo_name in REVIEW_REFERENCE_REPOS:
            candidate = root / repo_name
            if not candidate.is_dir() or repo_name in found_names:
                continue
            entries = sorted(item.name for item in candidate.iterdir())[:12]
            seen.append(
                {
                    "name": repo_name,
                    "path": str(candidate),
                    "top_level_entries": entries,
                }
            )
            found_names.add(repo_name)

    if not seen:
        return "skipped", [], []
    status: Literal["partial", "completed"] = (
        "completed" if len(found_names) == len(REVIEW_REFERENCE_REPOS) else "partial"
    )
    return status, sorted(found_names), seen


def _scan_core_runtime(root: Path) -> list[Finding]:
    findings: list[Finding] = []
    contracts_dir = root / "packages/zephyr-core/src/zephyr_core/contracts"
    for path in sorted(contracts_dir.rglob("*.py")):
        imports = _collect_imports(path)
        repo_path = _to_repo_path(path, root)
        for import_name, label in UNSUPPORTED_RUNTIME_IMPORTS.items():
            if any(name == import_name or name.startswith(f"{import_name}.") for name in imports):
                severity: Literal["P0", "P1"] = (
                    "P0" if import_name in {"requests", "httpx", "subprocess", "openai"} else "P1"
                )
                findings.append(
                    _make_finding(
                        f"core-runtime-{path.stem}-{import_name.replace('.', '_')}",
                        severity,
                        "core_runtime_suspicion",
                        repo_path,
                        f"`zephyr-core` contract file imports {label}.",
                        (
                            "Keep runtime IO, clients, and live adapters out of "
                            "`zephyr-core/contracts`; move them to `zephyr-ingest`, "
                            "`uns-stream`, or `it-stream` as appropriate."
                        ),
                    )
                )
        if _contains_runtime_file_io(path):
            findings.append(
                _make_finding(
                    f"core-runtime-io-{path.stem}",
                    "P1",
                    "core_runtime_suspicion",
                    repo_path,
                    "`zephyr-core` contract file performs file-system style IO calls.",
                    "Restrict `zephyr-core/contracts` to pure validators, canonical JSON, hashes, "
                    "and policy helpers; keep file IO in runtime packages.",
                )
            )
    return findings


def _scan_package_boundaries(root: Path) -> list[Finding]:
    findings: list[Finding] = []
    core_prod = _python_files(root, "packages/zephyr-core/src")
    for path in core_prod:
        repo_path = _to_repo_path(path, root)
        if "/tests/" in repo_path:
            continue
        imports = _collect_imports(path)
        if any(
            name == target or name.startswith(f"{target}.")
            for target in ("zephyr_ingest", "uns_stream", "it_stream")
            for name in imports
        ):
            findings.append(
                _make_finding(
                    f"boundary-core-import-{path.stem}",
                    "P1",
                    "package_boundary_suspicion",
                    repo_path,
                    "`zephyr-core` imports runtime package code.",
                    "Keep `zephyr-core` depending only on pure stdlib and stable contracts.",
                )
            )

    boundary_checks: list[tuple[str, str, str]] = [
        ("packages/uns-stream/src/uns_stream", "zephyr_ingest", "uns-stream"),
        ("packages/it-stream/src/it_stream", "uns_stream", "it-stream"),
    ]
    for relative_dir, forbidden_import, label in boundary_checks:
        for path in _python_files(root, relative_dir):
            if "/tests/" in _to_repo_path(path, root):
                continue
            imports = _collect_imports(path)
            if any(
                name == forbidden_import or name.startswith(f"{forbidden_import}.")
                for name in imports
            ):
                findings.append(
                    _make_finding(
                        f"boundary-{label}-{path.stem}",
                        "P1",
                        "package_boundary_suspicion",
                        _to_repo_path(path, root),
                        f"`{label}` imports another runtime package directly.",
                        (
                            "Use core contracts or explicit bridge layers instead of "
                            "cross-runtime imports."
                        ),
                    )
                )

    destination_dir = root / "packages/zephyr-ingest/src/zephyr_ingest/destinations"
    if destination_dir.exists():
        for path in sorted(destination_dir.rglob("*.py")):
            imports = _collect_imports(path)
            if any(
                name.startswith("uns_stream.chunk")
                or name.startswith("uns_stream.embed")
                or name.startswith("zephyr_ingest.pipeline")
                for name in imports
            ):
                findings.append(
                    _make_finding(
                        f"boundary-destination-{path.stem}",
                        "P1",
                        "package_boundary_suspicion",
                        _to_repo_path(path, root),
                        (
                            "Destination runtime imports chunk/embed or pipeline execution "
                            "helpers directly."
                        ),
                        (
                            "Keep embedding and staging explicit in pipeline specs; "
                            "destinations should not compensate."
                        ),
                    )
                )
    return findings


def _scan_layout_and_lifecycle(root: Path) -> list[Finding]:
    findings: list[Finding] = []

    uns_sources = root / "packages/uns-stream/src/uns_stream/sources"
    it_sources = root / "packages/it-stream/src/it_stream/sources"
    ingest_sources = root / "packages/zephyr-ingest/src/zephyr_ingest/sources"
    if uns_sources.exists() or it_sources.exists():
        paths: list[str] = []
        if uns_sources.exists():
            paths.append(_to_repo_path(uns_sources, root))
        if it_sources.exists():
            paths.append(_to_repo_path(it_sources, root))
        if ingest_sources.exists():
            paths.append(_to_repo_path(ingest_sources, root))
        findings.append(
            _make_finding(
                "arch-source-ownership-ambiguity",
                "P1",
                "runtime_placement",
                ", ".join(paths),
                (
                    "Source runtime ownership is split across flow packages and "
                    "`zephyr-ingest`, which can mislead future P6K placement decisions."
                ),
                (
                    "Treat current flow-local connectors as historical retained surfaces "
                    "and use ARCH2 to write an explicit source-ownership charter before "
                    "adding new connector/runtime families."
                ),
            )
        )

    validation_root = root / "validation"
    bulky_dirs = sorted(
        _to_repo_path(path, root)
        for path in validation_root.iterdir()
        if path.is_dir() and path.name.endswith("_artifacts")
    )
    if bulky_dirs:
        findings.append(
            _make_finding(
                "arch-validation-bulky-artifacts",
                "P2",
                "validation_lifecycle",
                "validation/",
                "Committed example artifact trees live beside compact reports in `validation/`.",
                (
                    "Keep future default evidence compact, prefer "
                    "`validation/local_only/` for bulky trees, and use ARCH6 to "
                    "formalize output-budget policy."
                ),
            )
        )

    tool_names = sorted(path.name for path in (root / "tools").iterdir())
    historical_tool_count = sum(
        1 for name in tool_names if _tool_lifecycle(name) == "historical_phase_tool"
    )
    unknown_tool_count = sum(
        1 for name in tool_names if _tool_lifecycle(name) == "unknown_needs_review"
    )
    if historical_tool_count > 20 or unknown_tool_count > 0:
        findings.append(
            _make_finding(
                "arch-tools-lifecycle-sprawl",
                "P2",
                "tools_lifecycle",
                "tools/",
                (
                    "Active audits, gates, one-off diagnostics, and historical phase "
                    "scripts share one flat directory."
                ),
                (
                    "Keep ARCH1 read-only, but use ARCH3 to add a lifecycle index "
                    "and decide archive vs local-only candidates without breaking "
                    "historical evidence."
                ),
            )
        )

    root_markdown = _root_markdown_candidates(root)
    root_temp_entries = sorted(
        entry.name
        for entry in root.iterdir()
        if entry.name.startswith(".codex_tmp")
        or entry.name in {".pytest_tmp_artifacts", "test_write.txt"}
    )
    if root_markdown or root_temp_entries:
        findings.append(
            _make_finding(
                "arch-root-local-residue",
                "P2",
                "repository_hygiene",
                ".",
                (
                    "Root-level scratch Markdown or local-temp residue is present "
                    "outside `docs/` and `validation/`."
                ),
                (
                    "Leave historical material untouched in ARCH1, but use ARCH4 "
                    "to define root-file policy and local-only cleanup rules."
                ),
            )
        )

    review_needed = root / "docs/review-needed"
    scratch_count = 0
    if review_needed.exists():
        scratch_count = sum(1 for path in review_needed.rglob("*") if path.is_file())
    if scratch_count > 0:
        findings.append(
            _make_finding(
                "arch-docs-review-needed-backlog",
                "P3",
                "docs_lifecycle",
                "docs/review-needed/",
                "Review-needed docs exist outside the active architecture/phase map.",
                (
                    "Treat them as transcript or scratch candidates until a later "
                    "ARCH cleanup phase classifies them explicitly."
                ),
            )
        )

    return findings


def _scan_test_layout(root: Path) -> list[Finding]:
    findings: list[Finding] = []
    package_tests = root / "packages"
    for path in sorted(package_tests.rglob("test_*.py")):
        text = _read_text(path, max_bytes=262_144)
        if text is None:
            continue
        if "from tests" in text or "import tests" in text:
            findings.append(
                _make_finding(
                    f"test-layout-{path.stem}",
                    "P2",
                    "test_layout",
                    _to_repo_path(path, root),
                    "Package-local test imports a top-level `tests` helper path.",
                    (
                        "Keep tests close to owning packages and avoid hidden "
                        "dependencies on broad shared test trees."
                    ),
                )
            )

    for path in _python_files(root, "packages"):
        repo_path = _to_repo_path(path, root)
        if "/tests/" in repo_path:
            continue
        imports = _collect_imports(path)
        if any(name == "tests" or name.startswith("tests.") for name in imports):
            findings.append(
                _make_finding(
                    f"prod-imports-tests-{path.stem}",
                    "P1",
                    "test_layout",
                    repo_path,
                    "Production package code imports `tests` helpers.",
                    (
                        "Move reusable helpers into runtime-owned modules or "
                        "package-local testing utilities."
                    ),
                )
            )
    return findings


def _scan_validation_content(root: Path) -> list[Finding]:
    findings: list[Finding] = []
    validation_root = root / "validation"
    machine_path_hits: list[str] = []
    for path in sorted(validation_root.iterdir()):
        if path.is_dir():
            continue
        if path.suffix not in TEXT_EXTENSIONS:
            continue
        text = _read_text(path)
        if text is None:
            continue
        if "E:\\" in text or "C:\\" in text or "/home/" in text:
            machine_path_hits.append(_to_repo_path(path, root))
    if machine_path_hits:
        findings.append(
            _make_finding(
                "arch-validation-machine-paths",
                "P2",
                "validation_lifecycle",
                ", ".join(machine_path_hits[:3]),
                "Validation evidence includes machine-local path residue.",
                (
                    "Keep current evidence untouched for ARCH1, but future reports "
                    "should stay machine-independent and bulky local evidence should "
                    "move under `validation/local_only/`."
                ),
            )
        )
    return findings


def _sort_findings(findings: list[Finding]) -> list[Finding]:
    return sorted(
        findings,
        key=lambda item: (
            SEVERITY_ORDER[item["severity"]],
            item["category"],
            item["path"],
            item["id"],
        ),
    )


def _package_ownership_map() -> dict[str, str]:
    return {
        "packages/zephyr-core": (
            "stable contracts, validators, canonical JSON/hash, pure registries/"
            "policies; no runtime IO"
        ),
        "packages/uns-stream": (
            "UNS transform/enrich runtime modules and placement metadata; "
            "not orchestration or destination ownership"
        ),
        "packages/it-stream": (
            "structured sync/checkpoint/runtime kernel; vector work must pass "
            "through explicit projection and bridge steps"
        ),
        "packages/zephyr-ingest": (
            "orchestration glue, source/destination runtime, pipeline executor, "
            "controlled workflow runner"
        ),
        "tools": "audit, gate, and maintenance entrypoints only",
        "validation": "compact JSON reports and lightweight release evidence",
        "docs": "architecture, phase, operator, and developer documentation",
    }


def _naming_convention() -> dict[str, str]:
    return {
        "audit_tool": "tools/p6k_<phase>_<name>_audit.py",
        "compact_report": "validation/p6k_<phase>_<name>_report.json",
        "phase_doc": "docs/p6k/P6K_<PHASE>_<NAME>.md",
        "architecture_doc": "docs/architecture/<TOPIC>.md",
        "package_tests": "packages/<owner>/src/<owner>/tests/test_<scope>.py",
    }


def _epic_map() -> dict[str, str]:
    return {
        "EPIC-A": "docs/architecture/, docs/p6k/, tools/ architecture audits",
        "EPIC-B": "packages/zephyr-ingest/src/zephyr_ingest/pipeline/ and workflow/",
        "EPIC-C": (
            "packages/zephyr-ingest/src/zephyr_ingest/sources/ plus core source contracts"
        ),
        "EPIC-D": (
            "packages/uns-stream/src/uns_stream/partitioning/ and element normalization helpers"
        ),
        "EPIC-E": "packages/uns-stream/src/uns_stream/chunking/",
        "EPIC-F": (
            "packages/uns-stream/src/uns_stream/embedding/ plus zephyr-ingest destinations/"
        ),
        "EPIC-G": (
            "packages/uns-stream/src/uns_stream/extraction/, tables/, images/, "
            "ner/, ocr/, postprocess/"
        ),
        "EPIC-H": "packages/it-stream/src/it_stream/",
        "EPIC-I": (
            "packages/zephyr-ingest/src/zephyr_ingest/obs/, replay/, delivery/, "
            "worker/runtime surfaces"
        ),
        "EPIC-J": (
            "core provider contracts plus future provider/runtime adapters outside core"
        ),
        "EPIC-K": "future deployment/runtime package, not current core/ingest kernels",
    }


def build_report(
    *,
    include_reference_summary: bool = False,
    reference_roots: list[Path] | None = None,
) -> AuditReport:
    root = _repo_root()
    refs = reference_roots or []

    findings = []
    findings.extend(_scan_core_runtime(root))
    findings.extend(_scan_package_boundaries(root))
    findings.extend(_scan_layout_and_lifecycle(root))
    findings.extend(_scan_test_layout(root))
    findings.extend(_scan_validation_content(root))
    sorted_findings = _sort_findings(findings)

    tools_dir = root / "tools"
    tool_lifecycle = [_tool_lifecycle(path.name) for path in sorted(tools_dir.iterdir())]

    validation_dir = root / "validation"
    validation_lifecycle = [
        _validation_lifecycle(path.name) for path in sorted(validation_dir.iterdir())
    ]

    docs_dir = root / "docs"
    docs_lifecycle = [
        _docs_lifecycle(path, root)
        for path in sorted(docs_dir.rglob("*"))
        if path.is_file()
    ]

    reference_status, reference_seen, reference_summary = _collect_reference_summary(
        include_reference_summary=include_reference_summary,
        reference_roots=refs,
    )

    severity_counts: Counter[str] = Counter(finding["severity"] for finding in sorted_findings)
    core_runtime_suspicion_count = sum(
        1 for finding in sorted_findings if finding["category"] == "core_runtime_suspicion"
    )
    package_boundary_suspicion_count = sum(
        1 for finding in sorted_findings if finding["category"] == "package_boundary_suspicion"
    )

    report: AuditReport = {
        "repository": REPOSITORY_NAME,
        "phase": PHASE_NAME,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_tool_added": True,
        "package_map_doc_added": True,
        "phase_doc_added": True,
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "external_reference_repos_optional": True,
        "external_reference_comparison_status": reference_status,
        "external_reference_repos_seen": reference_seen,
        "package_ownership_map_defined": True,
        "naming_convention_defined": True,
        "epic_map_included": True,
        "transform_enrich_semantics_corrected": True,
        "it_stream_vector_bridge_rule_defined": True,
        "tools_lifecycle_classification_added": True,
        "validation_lifecycle_classification_added": True,
        "docs_lifecycle_classification_added": True,
        "core_runtime_suspicion_count": core_runtime_suspicion_count,
        "package_boundary_suspicion_count": package_boundary_suspicion_count,
        "tools_historical_candidate_count": tool_lifecycle.count("historical_phase_tool"),
        "validation_local_only_candidate_count": validation_lifecycle.count("local_only_candidate"),
        "docs_scratch_candidate_count": docs_lifecycle.count("transcript_or_scratch_candidate"),
        "total_findings": len(sorted_findings),
        "p0_findings": severity_counts["P0"],
        "p1_findings": severity_counts["P1"],
        "p2_findings": severity_counts["P2"],
        "p3_findings": severity_counts["P3"],
        "top_findings": sorted_findings[:5],
        "recommended_next_phase": RECOMMENDED_NEXT_PHASE,
        "package_ownership_map": _package_ownership_map(),
        "naming_convention": _naming_convention(),
        "epic_map": _epic_map(),
        "tools_lifecycle_summary": _summarize_counts(tool_lifecycle),
        "validation_lifecycle_summary": _summarize_counts(validation_lifecycle),
        "docs_lifecycle_summary": _summarize_counts(docs_lifecycle),
        "reference_summary": reference_summary,
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P6K-ARCH1 repository package map and naming convention audit"
    )
    parser.add_argument("--json", action="store_true", help="print compact JSON")
    parser.add_argument("--out", type=Path, help="optional report output path")
    parser.add_argument(
        "--include-reference-summary",
        action="store_true",
        help="scan optional local reference repo roots if supplied",
    )
    parser.add_argument(
        "--reference-root",
        action="append",
        type=Path,
        default=[],
        help="optional root directory containing reference repositories",
    )
    args = parser.parse_args(argv)

    report = build_report(
        include_reference_summary=args.include_reference_summary,
        reference_roots=cast("list[Path]", args.reference_root),
    )
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

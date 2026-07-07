from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPOSITORY = "Zephyr-dev"
PHASE = "P6K-QA1"
PREVIOUS_HEAD_SHA = "96eb155f90dee5c7899e21a6b09ad5ff7ae9b92a"
DEFAULT_REPORT_PATH = Path("validation/p6k_qa1_repository_architecture_debt_report.json")
ROOT = Path(__file__).resolve().parents[1]
EXCLUDED_DIRS = {
    ".git",
    ".venv",
    ".pytest_tmp_artifacts",
    ".mypy_cache",
    ".ruff_cache",
    "__pycache__",
}
SCAN_SCOPE = [
    "packages/zephyr-core",
    "packages/uns-stream",
    "packages/it-stream",
    "packages/zephyr-ingest",
    "tools",
    "docs",
    "validation",
    ".github/workflows",
    "Makefile",
    "pyproject.toml",
    "uv.lock",
]
REQUIRED_FINDING_CATEGORIES = [
    "core_bloat",
    "contract_runtime_mixing",
    "package_boundary_violation",
    "uns_stream_boundary",
    "it_stream_boundary",
    "zephyr_ingest_overreach",
    "destination_hidden_compensation_risk",
    "workflow_boundary_confusion",
    "module_runtime_boundary",
    "source_artifact_boundary",
    "vector_pipeline_boundary",
    "tooling_debt",
    "validation_debt",
    "docs_drift",
    "test_coupling",
    "ci_makefile_install_debt",
    "dependency_extras_debt",
    "local_path_or_acl_residue",
    "naming_or_phase_confusion",
    "duplicate_logic",
    "obsolete_or_quarantined_residue",
]
LOCAL_PATH_PATTERNS = [
    r"E:\Github_Projects",
    "E:/Github_Projects",
    "C:\\",
    "/Users/",
    "/home/",
]
WRAPPER_ALGO_MARKERS = [
    "_normalize_units",
    "_chunk_by_character",
    "_by_title_chunks",
    "_window_ranges",
]
CORE_RUNTIME_MARKERS = [
    "requests.",
    "httpx.",
    "subprocess",
    "docker",
    "compose",
    "from PIL",
    "import PIL",
    "paddle",
    "torch",
    "unstructured.partition",
    "open(",
    "Path(",
    "write_text",
    "read_text",
    "replace(",
    "time.sleep",
    "os.environ",
]
SAFE_CORE_HELPER_FILES = {
    "packages/zephyr-core/src/zephyr_core/contracts/v2/package_display.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/package_identity.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/package_manifest_builder.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/rule_based_chunker.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/workflow_compile.py",
}
SAFE_CORE_MARKERS = {"Path(", "open(", "write_text", "read_text", "replace("}
SAFE_INGEST_UNS_RUNTIME_SEAM_FILES = {
    "packages/zephyr-ingest/src/zephyr_ingest/_internal/phase2_uns_representative_runtime.py",
}
MODEL_PROVIDER_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_contracts.py"
)
MODEL_PROVIDER_CONTRACT_SAFE_RUNTIME_MARKERS = {"docker", "paddle", "torch"}
MODEL_PROVIDER_CONTRACT_UNSAFE_RUNTIME_PATTERNS = (
    "subprocess",
    "requests.",
    "httpx.",
    "open(",
    "Path(",
    "read_text",
    "write_text",
    "os.environ",
    "download(",
)
MODEL_PROVIDER_CONTRACT_UNSAFE_FIELD_PATTERN = re.compile(
    r"^\s+(endpoint_url|local_path|weights_path|model_binary|tokenizer_bytes):",
    re.MULTILINE,
)
WORKFLOW_RUNTIME_MARKERS = [
    "def execute_workflow(",
    "execute_workflow(",
    "class WorkflowRuntime",
    "class DAGExecutor",
    "executable=True",
]
MISLEADING_DOC_MARKERS = [
    "compiled workflow plan is executable",
    "workflow runtime added",
    "dual lane runtime exists",
    "destination auto embeds",
    "vector destination accepts partition elements",
    "chunker runtime lives in core",
]
SUSPICIOUS_P45_NAMES = ["p45-test", "p45-live", "p45-real"]
ARCHIVED_TRANSCRIPTS_PREFIX = "docs/archive/transcripts/"


@dataclass(frozen=True)
class Finding:
    id: str
    priority: str
    category: str
    title: str
    evidence_paths: list[str]
    evidence_summary: str
    why_it_matters: str
    recommended_action: str
    suggested_phase: str
    safe_to_fix_now: bool
    needs_manual_review: bool = False

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "id": self.id,
            "priority": self.priority,
            "category": self.category,
            "title": self.title,
            "evidence_paths": self.evidence_paths,
            "evidence_summary": self.evidence_summary,
            "why_it_matters": self.why_it_matters,
            "recommended_action": self.recommended_action,
            "suggested_phase": self.suggested_phase,
            "safe_to_fix_now": self.safe_to_fix_now,
        }
        if self.needs_manual_review:
            payload["needs_manual_review"] = True
        return payload


def _rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def _iter_scope_files() -> list[Path]:
    files: list[Path] = []
    for entry in SCAN_SCOPE:
        path = ROOT / entry
        if path.is_file():
            files.append(path)
            continue
        if not path.exists():
            continue
        for child in path.rglob("*"):
            if any(part in EXCLUDED_DIRS for part in child.parts):
                continue
            if child.is_file():
                files.append(child)
    return sorted(set(files))


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        try:
            return path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            return None
    except OSError:
        return None


def _contains_any(text: str, patterns: list[str]) -> bool:
    return any(pattern in text for pattern in patterns)


def _is_model_provider_contract_safe_runtime_marker(
    *,
    rel_path: str,
    marker: str,
    text: str,
) -> bool:
    if rel_path != MODEL_PROVIDER_CONTRACT_PATH:
        return False
    if marker not in MODEL_PROVIDER_CONTRACT_SAFE_RUNTIME_MARKERS:
        return False

    runtime_patterns = (
        f"import {marker}",
        f"from {marker}",
        f"{marker}.",
        f"{marker}(",
        *MODEL_PROVIDER_CONTRACT_UNSAFE_RUNTIME_PATTERNS,
    )
    if any(pattern in text for pattern in runtime_patterns):
        return False
    return MODEL_PROVIDER_CONTRACT_UNSAFE_FIELD_PATTERN.search(text) is None


def _make_finding(
    *,
    finding_id: str,
    priority: str,
    category: str,
    title: str,
    evidence_paths: list[str],
    evidence_summary: str,
    why_it_matters: str,
    recommended_action: str,
    suggested_phase: str,
    safe_to_fix_now: bool,
    needs_manual_review: bool = False,
) -> Finding:
    return Finding(
        id=finding_id,
        priority=priority,
        category=category,
        title=title,
        evidence_paths=sorted(set(evidence_paths)),
        evidence_summary=evidence_summary,
        why_it_matters=why_it_matters,
        recommended_action=recommended_action,
        suggested_phase=suggested_phase,
        safe_to_fix_now=safe_to_fix_now,
        needs_manual_review=needs_manual_review,
    )


def _scan_text_map(files: list[Path]) -> dict[str, str]:
    text_map: dict[str, str] = {}
    for path in files:
        text = _read_text(path)
        if text is not None:
            text_map[_rel(path)] = text
    return text_map


def _paths_in_scope(files: list[Path], prefix: str, suffix: str | None = None) -> list[Path]:
    selected: list[Path] = []
    for path in files:
        rel_path = _rel(path)
        if not rel_path.startswith(prefix):
            continue
        if suffix is not None and path.suffix != suffix:
            continue
        selected.append(path)
    return selected


def _build_summary(files: list[Path], findings: list[Finding]) -> dict[str, Any]:
    relative_paths = [path.relative_to(ROOT) for path in files]
    priority_counter = Counter(finding.priority for finding in findings)
    category_counter = Counter(finding.category for finding in findings)
    return {
        "total_files_scanned": len(files),
        "python_files_scanned": sum(path.suffix == ".py" for path in relative_paths),
        "tool_files_scanned": sum(
            path.parts[0] == "tools" and path.suffix == ".py" for path in relative_paths
        ),
        "docs_files_scanned": sum(path.parts[0] == "docs" for path in relative_paths),
        "validation_files_scanned": sum(path.parts[0] == "validation" for path in relative_paths),
        "findings_total": len(findings),
        "findings_by_priority": {
            "P0": priority_counter.get("P0", 0),
            "P1": priority_counter.get("P1", 0),
            "P2": priority_counter.get("P2", 0),
            "P3": priority_counter.get("P3", 0),
        },
        "findings_by_category": {
            category: category_counter.get(category, 0) for category in REQUIRED_FINDING_CATEGORIES
        },
    }


def _positive_controls(text_map: dict[str, str]) -> dict[str, bool]:
    wrapper_text = text_map.get(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/rule_based_chunker.py",
        "",
    )
    uns_chunker_text = text_map.get(
        "packages/uns-stream/src/uns_stream/chunking/rule_based.py",
        "",
    )
    workflow_compile_contracts = text_map.get(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/workflow_compile_contracts.py",
        "",
    )
    makefile_text = text_map.get("Makefile", "")
    ci_text = text_map.get(".github/workflows/ci.yml", "")
    return {
        "rule_based_chunker_runtime_in_uns_stream": (
            "def run_rule_based_chunker_v1(" in uns_chunker_text
            and "def default_chunking_config_v1(" in uns_chunker_text
        ),
        "core_rule_based_chunker_wrapper_only": (
            "runtime_impl" in wrapper_text and not _contains_any(wrapper_text, WRAPPER_ALGO_MARKERS)
        ),
        "wf2_compiled_plan_executable_false": (
            "executable: Literal[False]" in workflow_compile_contracts
        ),
        "ordinary_ci_excludes_live_p45": (
            "auth_local_real and not auth_service_live and not auth_recovery_drill and not slow"
            in makefile_text
            and "p45-test-local-real" not in ci_text
            and "p45-test-service-live" not in ci_text
            and "p45-test-recovery-drill" not in ci_text
        ),
    }


def _findings_from_repo(files: list[Path], text_map: dict[str, str]) -> list[Finding]:
    findings: list[Finding] = []
    wrapper_path = "packages/zephyr-core/src/zephyr_core/contracts/v2/rule_based_chunker.py"

    suspicious_core_hits: list[str] = []
    for rel_path, text in text_map.items():
        if not rel_path.startswith("packages/zephyr-core/src/zephyr_core/contracts/"):
            continue
        matched_markers = [marker for marker in CORE_RUNTIME_MARKERS if marker in text]
        if not matched_markers:
            continue
        unsafe_markers = [
            marker
            for marker in matched_markers
            if (
                (rel_path not in SAFE_CORE_HELPER_FILES or marker not in SAFE_CORE_MARKERS)
                and not _is_model_provider_contract_safe_runtime_marker(
                    rel_path=rel_path,
                    marker=marker,
                    text=text,
                )
            )
        ]
        if unsafe_markers:
            suspicious_core_hits.append(f"{rel_path} [{', '.join(sorted(unsafe_markers[:5]))}]")
    if suspicious_core_hits:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-core-contract-runtime-markers",
                priority="P1",
                category="contract_runtime_mixing",
                title="zephyr-core contract files contain suspicious runtime markers",
                evidence_paths=[item.split(" [", 1)[0] for item in suspicious_core_hits[:8]],
                evidence_summary=(
                    "Files under `zephyr_core/contracts` contain runtime-leaning markers "
                    "outside the known contract-safe helper set: "
                    f"{'; '.join(suspicious_core_hits[:5])}."
                ),
                why_it_matters=(
                    "zephyr-core should stay limited to contracts, validators, manifests, "
                    "receipts, registries, and deterministic helpers. Runtime-leaning markers "
                    "here create boundary drift."
                ),
                recommended_action=(
                    "Review the flagged files and move any real runtime behavior into the owning "
                    "stream or ingest package, keeping only contract-safe helpers in core."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    wrapper_text = text_map.get(wrapper_path, "")
    if _contains_any(wrapper_text, WRAPPER_ALGO_MARKERS):
        findings.append(
            _make_finding(
                finding_id="QA1-P0-core-wrapper-regression",
                priority="P0",
                category="contract_runtime_mixing",
                title="Core chunker compatibility wrapper contains runtime algorithm markers",
                evidence_paths=[wrapper_path],
                evidence_summary=(
                    "The S2.5 compatibility wrapper must stay wrapper-only, but algorithmic "
                    "helper markers were detected in the file."
                ),
                why_it_matters=(
                    "This would reintroduce UNS runtime logic into zephyr-core contracts and "
                    "undo the S2.5 boundary fix."
                ),
                recommended_action=(
                    "Strip all algorithmic helpers from the core wrapper and keep only thin "
                    "forwarding glue to uns-stream."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    ci_text = text_map.get(".github/workflows/ci.yml", "")
    root_pyproject = text_map.get("pyproject.toml", "")
    uns_pyproject = text_map.get("packages/uns-stream/pyproject.toml", "")
    if (
        "uv sync --locked --all-groups --all-packages" in ci_text
        and "uns-stream[all-docs]" in root_pyproject
        and 'all-docs = ["unstructured[all-docs]"]' in uns_pyproject
    ):
        findings.append(
            _make_finding(
                finding_id="QA1-P1-ordinary-ci-heavy-dev-install",
                priority="P1",
                category="dependency_extras_debt",
                title="Ordinary CI installs the dev group that pulls uns-stream all-docs extras",
                evidence_paths=[
                    ".github/workflows/ci.yml",
                    "packages/uns-stream/pyproject.toml",
                    "pyproject.toml",
                ],
                evidence_summary=(
                    "All CI jobs run `uv sync --locked --all-groups --all-packages`, while the "
                    "root dev group includes `uns-stream[all-docs]`, which expands to "
                    "`unstructured[all-docs]`."
                ),
                why_it_matters=(
                    "Routine quality and contract jobs inherit optional heavy document extras, "
                    "increasing install time, failure surface, and architecture coupling for "
                    "jobs that do not need those extras."
                ),
                recommended_action=(
                    "Introduce a lean ordinary-CI install profile that excludes the root dev "
                    "group or moves heavy doc extras behind a dedicated optional workflow."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    ingest_artifacts = text_map.get(
        "packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py",
        "",
    )
    if "from it_stream.artifacts import dump_it_artifacts" in ingest_artifacts:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-ingest-it-artifact-coupling",
                priority="P1",
                category="package_boundary_violation",
                title="zephyr-ingest artifact wiring imports it-stream flow-local artifact dumping",
                evidence_paths=[
                    "packages/it-stream/src/it_stream/artifacts.py",
                    "packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py",
                ],
                evidence_summary=(
                    "`zephyr_ingest._internal.artifacts` imports `it_stream.artifacts` and "
                    'branches on `result.engine.name == "it-stream"` to emit IT-specific '
                    "artifacts."
                ),
                why_it_matters=(
                    "The orchestrator layer is taking direct responsibility for a flow-local "
                    "artifact format, which makes flow evolution harder and blurs stream "
                    "ownership boundaries."
                ),
                recommended_action=(
                    "Move IT-specific artifact emission behind a flow-owned hook or adapter so "
                    "ingest coordinates artifact persistence without embedding IT runtime details."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    representative_smoke = text_map.get("tools/p5_nm_representative_smoke.py", "")
    if ".tests._p45_" in representative_smoke or ".tests.test_p45_" in representative_smoke:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-tool-imports-test-helpers",
                priority="P1",
                category="test_coupling",
                title="Representative smoke tool depends on test helper modules and live-test code",
                evidence_paths=["tools/p5_nm_representative_smoke.py"],
                evidence_summary=(
                    "The tool imports `it_stream.tests._p45_*`, `uns_stream.tests._p45_*`, and "
                    "`uns_stream.tests.test_p45_source_wave4_saas_live` helpers directly."
                ),
                why_it_matters=(
                    "Architecture and operator tools become fragile when they depend on test "
                    "packages; test refactors can break tooling, and tool logic can drift into "
                    "an unofficial runtime surface."
                ),
                recommended_action=(
                    "Move reusable helper logic out of test modules into bounded support modules "
                    "or narrow the tool to consume generated evidence instead of test internals."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=False,
            )
        )

    benchmark_common = text_map.get("tools/_p6k_m0_common.py", "")
    if r"E:\Github_Projects\Zephyr-zh-test" in benchmark_common:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-tool-hardcoded-local-benchmark-paths",
                priority="P1",
                category="local_path_or_acl_residue",
                title="Shared P6K benchmark helper still hardcodes workstation-local roots",
                evidence_paths=["tools/_p6k_m0_common.py"],
                evidence_summary=(
                    "The helper defines `BENCHMARK_INPUT_ROOT` and `BENCHMARK_OUTPUT_ROOT` as "
                    "absolute `E:\\Github_Projects\\Zephyr-zh-test` paths."
                ),
                why_it_matters=(
                    "This makes historical audit tooling machine-specific and obscures whether "
                    "a script is portable, archived, or still expected to run in the current repo."
                ),
                recommended_action=(
                    "Move benchmark roots behind CLI arguments or environment variables and mark "
                    "the helper as archived if it is only historical."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    destination_risk_paths: list[str] = []
    for rel_path, text in text_map.items():
        if rel_path in SAFE_INGEST_UNS_RUNTIME_SEAM_FILES:
            continue
        is_destination_code = rel_path.startswith(
            "packages/zephyr-ingest/src/zephyr_ingest/destinations/"
        ) or rel_path.startswith("packages/zephyr-ingest/src/zephyr_ingest/_internal/")
        if not is_destination_code:
            continue
        if "partition_elements" not in text:
            continue
        if any(marker in text for marker in ["chunk", "embed", "embedding", "vector_stager"]):
            destination_risk_paths.append(rel_path)
    if destination_risk_paths:
        findings.append(
            _make_finding(
                finding_id="QA1-P0-destination-hidden-compensation",
                priority="P0",
                category="destination_hidden_compensation_risk",
                title="Destination code appears to compensate for raw partition elements",
                evidence_paths=destination_risk_paths[:8],
                evidence_summary=(
                    "Destination-facing files mention `partition_elements` together with "
                    "chunk/embed/vector-stager markers, which suggests hidden transformation "
                    "logic inside delivery code."
                ),
                why_it_matters=(
                    "Destinations must not silently chunk, embed, or stage content. Hidden "
                    "compensation would create incorrect runtime readiness claims and break "
                    "the current contract-first boundary."
                ),
                recommended_action=(
                    "Keep destination adapters limited to accepted payload contracts and move "
                    "any transformation behavior into explicit module runtimes."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    workflow_runtime_hits: list[str] = []
    misleading_docs_hits: list[str] = []
    for rel_path, text in text_map.items():
        if any(marker in text for marker in WORKFLOW_RUNTIME_MARKERS):
            workflow_runtime_hits.append(rel_path)
        if rel_path.startswith("docs/") and _contains_any(text.lower(), MISLEADING_DOC_MARKERS):
            misleading_docs_hits.append(rel_path)
    workflow_runtime_hits = [
        rel_path
        for rel_path in workflow_runtime_hits
        if rel_path != "docs/p6k/P6K_QA1_REPOSITORY_ARCHITECTURE_DEBT_AUDIT.md"
        and rel_path != "tools/p6k_qa1_repository_architecture_debt_audit.py"
        and "dry_run_workflow_plan_v1" not in text_map.get(rel_path, "")
    ]
    misleading_docs_hits = [
        rel_path
        for rel_path in misleading_docs_hits
        if rel_path != "docs/p6k/P6K_QA1_REPOSITORY_ARCHITECTURE_DEBT_AUDIT.md"
        and not rel_path.startswith(ARCHIVED_TRANSCRIPTS_PREFIX)
    ]
    if workflow_runtime_hits or misleading_docs_hits:
        findings.append(
            _make_finding(
                finding_id="QA1-P0-workflow-runtime-confusion",
                priority="P0",
                category="workflow_boundary_confusion",
                title="Workflow execution terminology appears outside the allowed compile boundary",
                evidence_paths=(workflow_runtime_hits + misleading_docs_hits)[:8],
                evidence_summary=(
                    "The audit detected workflow-runtime markers or misleading executable "
                    "workflow claims in files that should remain planning/compile only."
                ),
                why_it_matters=(
                    "WF1 and WF2 are planning-only phases. Runtime claims here would misstate "
                    "the actual system boundary and create incorrect implementation pressure."
                ),
                recommended_action=(
                    "Remove misleading workflow-runtime language and keep compiled plans "
                    "explicitly non-executable until a later authorized runtime phase."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    spec_registry = text_map.get("packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py", "")
    if '"examples": ["E:/Github_Projects/Zephyr"]' in spec_registry:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-spec-local-path-example",
                priority="P2",
                category="source_artifact_boundary",
                title="Source spec examples still expose a repository-local absolute path",
                evidence_paths=["packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py"],
                evidence_summary=(
                    "The Git document source example uses `E:/Github_Projects/Zephyr` as the "
                    "only example repository root."
                ),
                why_it_matters=(
                    "Spec examples are part of the operator surface; local machine paths in "
                    "examples make the product feel workstation-specific and can leak into docs "
                    "or generated templates."
                ),
                recommended_action=(
                    "Replace absolute machine-specific examples with neutral placeholders such "
                    "as `/path/to/repo` or `C:/repos/example`."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    uns_utils = text_map.get("packages/uns-stream/src/uns_stream/_internal/utils.py", "")
    ingest_utils = text_map.get("packages/zephyr-ingest/src/zephyr_ingest/_internal/utils.py", "")
    ingest_artifacts_text = text_map.get(
        "packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py",
        "",
    )
    it_artifacts = text_map.get("packages/it-stream/src/it_stream/artifacts.py", "")
    if (
        "def sha256_file(" in uns_utils
        and "def sha256_file(" in ingest_utils
        and "def _write_json(" in ingest_artifacts_text
        and "def _write_json(" in it_artifacts
    ):
        findings.append(
            _make_finding(
                finding_id="QA1-P2-duplicate-artifact-and-hash-helpers",
                priority="P2",
                category="duplicate_logic",
                title="Artifact hashing and write helpers are duplicated across packages",
                evidence_paths=[
                    "packages/it-stream/src/it_stream/artifacts.py",
                    "packages/uns-stream/src/uns_stream/_internal/utils.py",
                    "packages/uns-stream/src/uns_stream/chunking/rule_based.py",
                    "packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py",
                    "packages/zephyr-ingest/src/zephyr_ingest/_internal/utils.py",
                ],
                evidence_summary=(
                    "Near-identical `sha256_file` implementations exist in uns-stream and "
                    "zephyr-ingest, while JSON/text artifact writing helpers are repeated across "
                    "it-stream artifacts, ingest artifacts, and the UNS chunker runtime."
                ),
                why_it_matters=(
                    "Repeated persistence and hashing logic increases drift risk for manifest, "
                    "artifact, and evidence formats that are meant to stay stable across phases."
                ),
                recommended_action=(
                    "Inventory the duplicated helper set and converge on bounded shared helpers "
                    "at the correct ownership layer after the current runtime phases settle."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=False,
            )
        )

    top_level_docs = [
        path for path in text_map if path.startswith("docs/") and path.count("/") == 1
    ]
    if "docs/1.txt" in top_level_docs or "docs/phase.txt" in top_level_docs:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-top-level-doc-transcript-residue",
                priority="P2",
                category="docs_drift",
                title="Top-level docs include large transcript-style residue",
                evidence_paths=["docs/1.txt", "docs/phase.txt"],
                evidence_summary=(
                    "The root `docs/` directory contains large free-form transcript files with "
                    "local shell output, absolute paths, and historical command captures."
                ),
                why_it_matters=(
                    "These files are easy to mistake for maintained architecture guidance and "
                    "they inflate scan noise when future audits or contributors look for current "
                    "SSOT docs."
                ),
                recommended_action=(
                    "Archive transcript-style documents under a clearly historical namespace or "
                    "remove them from the active docs surface after preserving any needed evidence."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    tool_paths = _paths_in_scope(files, "tools/", suffix=".py")
    large_tools = [path for path in tool_paths if path.stat().st_size > 20000]
    if len(large_tools) >= 5:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-large-phase-tool-surface",
                priority="P2",
                category="tooling_debt",
                title="The tools surface has accumulated many large phase scripts",
                evidence_paths=[_rel(path) for path in sorted(large_tools)[:8]],
                evidence_summary=(
                    "The repo currently has dozens of `p5_*`, `p6_*`, and `p6k_*` scripts, "
                    "with multiple tool files exceeding 20 KB and some exceeding 50 KB."
                ),
                why_it_matters=(
                    "Large single-file tools are hard to review, can become unofficial runtime "
                    "surfaces, and make it difficult to tell which scripts are still active "
                    "versus archived."
                ),
                recommended_action=(
                    "Create a tool inventory, label authoritative versus archival scripts, and "
                    "split actively maintained large tools into smaller bounded modules."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=False,
                needs_manual_review=True,
            )
        )

    suspicious_p45_paths = [
        rel_path for rel_path in text_map if any(name in rel_path for name in SUSPICIOUS_P45_NAMES)
    ]
    if suspicious_p45_paths:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-ambiguous-p45-naming",
                priority="P2",
                category="naming_or_phase_confusion",
                title="Ambiguous P4.5 naming patterns remain in active files",
                evidence_paths=suspicious_p45_paths[:8],
                evidence_summary=(
                    "The repository still contains files or paths using broad P4.5 names such "
                    "as `p45-test`, `p45-live`, or `p45-real` without the clearer auth/runtime "
                    "qualifiers described in the QA1 brief."
                ),
                why_it_matters=(
                    "Ambiguous phase naming makes it harder to tell which assets are safe, "
                    "local-only, or ordinary CI-facing."
                ),
                recommended_action=(
                    "Rename or quarantine ambiguous P4.5 assets when they next need touch, "
                    "keeping the clearer auth/runtime naming scheme as the active convention."
                ),
                suggested_phase="P6K-QA1-FIX1",
                safe_to_fix_now=False,
            )
        )

    validation_local_only = text_map.get(
        "validation/local_only/p6_m1_m3_base_product/README.md",
        "",
    )
    if "intentionally excluded from automated Zephyr-dev CI" in validation_local_only:
        findings.append(
            _make_finding(
                finding_id="QA1-P3-quarantined-validation-surface",
                priority="P3",
                category="obsolete_or_quarantined_residue",
                title="Historical local-only validation tree remains intentionally quarantined",
                evidence_paths=["validation/local_only/p6_m1_m3_base_product/README.md"],
                evidence_summary=(
                    "The local-only validation subtree is explicitly documented as historical "
                    "and excluded from CI, but it still carries a sizable tracked surface under "
                    "`validation/`."
                ),
                why_it_matters=(
                    "The quarantine is documented, so this is not a correctness bug, but the "
                    "tracked historical surface increases repo weight and audit noise over time."
                ),
                recommended_action=(
                    "Keep the directory quarantined for now, then decide whether to archive it "
                    "outside the main repo or reduce it to the minimum retained evidence set."
                ),
                suggested_phase="P6K-QA1-FIX1",
                safe_to_fix_now=False,
            )
        )

    validation_files = _paths_in_scope(files, "validation/")
    validation_size_bytes = sum(path.stat().st_size for path in validation_files)
    active_validation_local_paths = sorted(
        rel_path
        for rel_path, text in text_map.items()
        if rel_path.startswith("validation/")
        and "local_only/" not in rel_path
        and rel_path != "validation/p6k_qa1_repository_architecture_debt_report.json"
        and _contains_any(text, LOCAL_PATH_PATTERNS)
    )
    if validation_size_bytes > 1_000_000 or active_validation_local_paths:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-validation-report-surface",
                priority="P2",
                category="validation_debt",
                title="Validation surface is large and still contains active local-path residue",
                evidence_paths=active_validation_local_paths[:8] or ["validation/"],
                evidence_summary=(
                    "The tracked validation surface is large, and non-quarantined validation "
                    "artifacts still contain machine-local path references in current reports."
                ),
                why_it_matters=(
                    "Validation artifacts should stay deterministic and portable; local-path "
                    "residue in active reports increases scan noise and makes evidence harder "
                    "to reuse across machines."
                ),
                recommended_action=(
                    "Keep active validation reports portable, quarantine machine-local examples, "
                    "and periodically prune oversized retained evidence."
                ),
                suggested_phase="P6K-QA1-FIX1",
                safe_to_fix_now=False,
            )
        )

    repo_local_cache = text_map.get("pyproject.toml", "")
    makefile = text_map.get("Makefile", "")
    pytest_cleanup_tool = text_map.get("tools/pytest_tmp_cleanup.py", "")
    pytest_cleanup_supported = (
        "pytest-clean:" in makefile
        and "test-clean: pytest-clean" in makefile
        and "tools/pytest_tmp_cleanup.py" in makefile
        and 'TARGETS = (".pytest_tmp_artifacts", ".pytest_cache")' in pytest_cleanup_tool
    )
    if (
        ".pytest_tmp_artifacts/.pytest_cache" in repo_local_cache
        and "--basetemp=.pytest_tmp_artifacts" in makefile
        and not pytest_cleanup_supported
    ):
        findings.append(
            _make_finding(
                finding_id="QA1-P2-repo-local-pytest-cache-surface",
                priority="P2",
                category="local_path_or_acl_residue",
                title="Pytest cache and basetemp are pinned under the repository root",
                evidence_paths=["Makefile", "pyproject.toml"],
                evidence_summary=(
                    "Pytest defaults to `.pytest_tmp_artifacts` for both basetemp and cache "
                    "storage, and the make targets reuse that same repo-local path."
                ),
                why_it_matters=(
                    "Repo-root temp and cache directories are more likely to accumulate ACL or "
                    "cleanup residue that leaks into routine local quality gates."
                ),
                recommended_action=(
                    "Decide whether repo-local pytest temp state is still desired, or move cache "
                    "and basetemp handling behind a managed cleanup/helper convention."
                ),
                suggested_phase="P6K-QA1-FIX1",
                safe_to_fix_now=True,
            )
        )

    test_local_path_hits = sorted(
        rel_path
        for rel_path, text in text_map.items()
        if rel_path.endswith(".py")
        and "/tests/" in rel_path
        and _contains_any(text, LOCAL_PATH_PATTERNS)
    )
    core_wrapper_runtime_test_hits = sorted(
        rel_path
        for rel_path, text in text_map.items()
        if rel_path.endswith(".py")
        and "/tests/" in rel_path
        and "zephyr_core.contracts.v2.rule_based_chunker" in text
        and not rel_path.endswith("test_rule_based_chunker_wrapper.py")
    )
    if test_local_path_hits or core_wrapper_runtime_test_hits:
        findings.append(
            _make_finding(
                finding_id="QA1-P2-cross-package-runtime-test-coupling",
                priority="P2",
                category="test_coupling",
                title="Tests still contain package-boundary or machine-local runtime coupling",
                evidence_paths=(test_local_path_hits + core_wrapper_runtime_test_hits)[:8],
                evidence_summary=(
                    "The audit found tests with absolute local paths or runtime imports through "
                    "the core compatibility wrapper instead of the owning package."
                ),
                why_it_matters=(
                    "Test suites are part of the architecture surface. Cross-package runtime "
                    "coupling in tests makes future boundary refactors harder and hides the "
                    "intended ownership model."
                ),
                recommended_action=(
                    "Keep runtime tests in the owning package and replace local absolute path "
                    "fixtures with portable temp-path or relative-fixture patterns."
                ),
                suggested_phase="P6K-QA1-FIX1",
                safe_to_fix_now=False,
            )
        )

    core_runtime_import_hits = sorted(
        rel_path
        for rel_path, text in text_map.items()
        if rel_path.startswith("packages/zephyr-core/")
        and ("from uns_stream" in text or "import uns_stream" in text or "from uns_stream." in text)
        and rel_path != wrapper_path
        and not rel_path.endswith("test_rule_based_chunker_wrapper.py")
    )
    ingest_uns_runtime_hits = sorted(
        rel_path
        for rel_path, text in text_map.items()
        if rel_path.startswith("packages/zephyr-ingest/")
        and "uns_stream.chunking.rule_based" in text
        and rel_path not in SAFE_INGEST_UNS_RUNTIME_SEAM_FILES
    )
    if core_runtime_import_hits or ingest_uns_runtime_hits:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-cross-package-runtime-import-boundary",
                priority="P1",
                category="package_boundary_violation",
                title="Cross-package runtime imports bypass the intended ownership layers",
                evidence_paths=(core_runtime_import_hits + ingest_uns_runtime_hits)[:8],
                evidence_summary=(
                    "The audit found runtime imports crossing package boundaries in ways that "
                    "should remain isolated to explicit wrappers or orchestration seams."
                ),
                why_it_matters=(
                    "Direct runtime imports across core, stream, and ingest layers make the "
                    "repository harder to evolve and can recreate the same boundary debt that "
                    "S2.5 just corrected."
                ),
                recommended_action=(
                    "Restrict runtime imports to the owning package or an explicit bounded "
                    "adapter layer, keeping core free of package-specific runtime coupling."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    return sorted(findings, key=lambda item: (item.priority, item.category, item.id))


def build_report() -> dict[str, Any]:
    files = _iter_scope_files()
    text_map = _scan_text_map(files)
    findings = _findings_from_repo(files, text_map)
    positive_controls = _positive_controls(text_map)

    if not positive_controls["core_rule_based_chunker_wrapper_only"]:
        findings.append(
            _make_finding(
                finding_id="QA1-P0-core-wrapper-positive-control-failed",
                priority="P0",
                category="module_runtime_boundary",
                title="S2.5 wrapper-only positive control failed",
                evidence_paths=[
                    "packages/zephyr-core/src/zephyr_core/contracts/v2/rule_based_chunker.py"
                ],
                evidence_summary=(
                    "The core rule-based chunker wrapper could not be verified as wrapper-only."
                ),
                why_it_matters=(
                    "This would indicate a regression in the UNS/core runtime boundary."
                ),
                recommended_action=(
                    "Restore wrapper-only behavior before additional UNS runtime work proceeds."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    if not positive_controls["rule_based_chunker_runtime_in_uns_stream"]:
        findings.append(
            _make_finding(
                finding_id="QA1-P0-uns-chunker-positive-control-failed",
                priority="P0",
                category="uns_stream_boundary",
                title="UNS chunker runtime positive control failed",
                evidence_paths=["packages/uns-stream/src/uns_stream/chunking/rule_based.py"],
                evidence_summary=(
                    "The audit could not verify the rule-based chunker runtime in uns-stream."
                ),
                why_it_matters=("S2.5 made this relocation a hard architecture boundary."),
                recommended_action=(
                    "Restore the UNS chunker runtime implementation to uns-stream and keep core "
                    "limited to contracts and wrapper compatibility."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    if not positive_controls["wf2_compiled_plan_executable_false"]:
        findings.append(
            _make_finding(
                finding_id="QA1-P0-wf2-executable-positive-control-failed",
                priority="P0",
                category="workflow_boundary_confusion",
                title="WF2 compiled workflow executable guard could not be verified",
                evidence_paths=[
                    "packages/zephyr-core/src/zephyr_core/contracts/v2/workflow_compile_contracts.py"
                ],
                evidence_summary=(
                    "The audit could not verify that `CompiledWorkflowPlanV1.executable` "
                    "remains `Literal[False]`."
                ),
                why_it_matters=(
                    "WF2 compiled plans must remain static artifacts rather than executable "
                    "workflow runtime definitions."
                ),
                recommended_action=(
                    "Restore the explicit non-executable WF2 compile contract before starting "
                    "runtime-readiness work."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    if not positive_controls["ordinary_ci_excludes_live_p45"]:
        findings.append(
            _make_finding(
                finding_id="QA1-P1-ci-positive-control-failed",
                priority="P1",
                category="ci_makefile_install_debt",
                title="Ordinary CI live-P4.5 exclusion could not be verified",
                evidence_paths=[".github/workflows/ci.yml", "Makefile"],
                evidence_summary=(
                    "The audit could not confirm that standard CI paths exclude live or recovery "
                    "P4.5 markers."
                ),
                why_it_matters=(
                    "Routine CI must not accidentally absorb live-service or recovery drill "
                    "surfaces into ordinary validation."
                ),
                recommended_action=(
                    "Restore explicit exclusion of live/recovery P4.5 markers in ordinary CI "
                    "before expanding further runtime work."
                ),
                suggested_phase="P6K-QA1-FIX0",
                safe_to_fix_now=True,
            )
        )

    summary = _build_summary(files, findings)
    findings_dicts = [finding.to_dict() for finding in findings]
    p0_findings = [item for item in findings_dicts if item["priority"] == "P0"]
    p1_findings = [item for item in findings_dicts if item["priority"] == "P1"]
    p2_findings = [item for item in findings_dicts if item["priority"] == "P2"]
    p3_findings = [item for item in findings_dicts if item["priority"] == "P3"]

    recommended_next_actions: list[str] = []
    if p0_findings:
        recommended_next_actions.append(
            "Resolve P0 boundary regressions before starting WF3 or additional runtime work."
        )
    if p1_findings:
        recommended_next_actions.append(
            "Finish the remaining P1 boundary cleanup items before broadening workflow "
            "or runtime phases."
        )
    recommended_next_actions.extend(
        [
            (
                "Inventory duplicated hashing/artifact-write helpers before WF3 or additional "
                "runtime phases broaden the duplication surface."
            ),
            (
                "Keep transcript-style residues archived and continue reducing oversized retained "
                "validation evidence so future architecture scans stay high-signal."
            ),
        ]
    )

    if p0_findings or p1_findings:
        next_recommended_phase = (
            "P6K-QA1-FIX0 P0/P1 boundary cleanup or P6K-WF3 runtime-readiness integration"
        )
    else:
        next_recommended_phase = "P6K-WF3 runtime-readiness integration"

    return {
        "repository": REPOSITORY,
        "phase": PHASE,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "audit_only": True,
        "runtime_behavior_changed": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "scan_scope": list(SCAN_SCOPE),
        "summary": summary,
        "findings": findings_dicts,
        "p0_findings": p0_findings,
        "p1_findings": p1_findings,
        "p2_findings": p2_findings,
        "p3_findings": p3_findings,
        "positive_controls": positive_controls,
        "recommended_next_actions": recommended_next_actions,
        "next_recommended_phase": next_recommended_phase,
    }


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-QA1 repository architecture debt audit")
    parser.add_argument("--json", action="store_true", help="print JSON report")
    parser.add_argument("--out", type=Path, default=None, help="write JSON report path")
    args = parser.parse_args(argv)

    report = build_report()
    out_path = DEFAULT_REPORT_PATH if args.out is None else args.out
    _write_json(out_path, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import ast
import io
import tokenize
from pathlib import Path
from typing import TypedDict

import pytest

pytestmark = [pytest.mark.contract]


class BoundaryFinding(TypedDict):
    category: str
    path: str
    marker: str
    reason: str


class ItStreamBoundaryAuditResult(TypedDict):
    partition_boundary_findings: list[BoundaryFinding]
    hidden_embed_findings: list[BoundaryFinding]
    ocr_vlm_model_findings: list[BoundaryFinding]
    destination_runtime_findings: list[BoundaryFinding]
    contract_purity_findings: list[BoundaryFinding]


_SKIP_DIR_NAMES = {
    "__pycache__",
    ".pytest_cache",
    ".pytest_tmp_artifacts",
}
_GENERATED_DIR_PREFIXES = (".codex_tmp",)

_PARTITION_MARKERS = {
    "PartitionResult": "partition-shaped result type",
    "PartitionStrategy": "partition strategy type",
    "ZephyrElement": "UNS element-shaped output",
    "DocumentMetadata": "partition document metadata",
    "EngineInfo": "partition engine metadata",
    "partition_input_document": "partition-style service entrypoint",
    "uns_stream": "UNS package import or reference",
}
_KNOWN_SERVICE_PARTITION_MARKERS = set(_PARTITION_MARKERS) | {
    "process_file_returns_partition_result",
}
_KNOWN_PARTITION_BOUNDARY_PATHS = {
    "packages/it-stream/src/it_stream/artifact_adapter.py",
    "packages/it-stream/src/it_stream/artifacts.py",
    "packages/it-stream/src/it_stream/resume.py",
    "packages/it-stream/src/it_stream/service.py",
}
_HIDDEN_EMBED_MARKERS = {
    "embed",
    "embedding",
    "embedder",
    "vectorize",
    "embedding_provider",
    "hidden_embed",
    "vector_stager",
    "vector_destination",
    "vector_db",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
}
_OCR_VLM_MODEL_MARKERS = {
    "ocr",
    "paddleocr",
    "vlm",
    "deepseek",
    "model_provider",
    "gpu",
    "cuda",
    "openai",
    "anthropic",
    "google",
    "bedrock",
    "vertex",
}
_DESTINATION_RUNTIME_MARKERS = {
    "write_to_destination",
    "destination_client",
    "destination_write",
    "vector_destination_write",
    "hidden_destination_compensation",
    "destination_compensation",
}
_CONTRACT_MODULE_NAMES = {
    "structured_sync_contracts.py",
    "structured_read_contracts.py",
}
_ALLOWED_CONTRACT_IMPORT_ROOTS = {
    "__future__",
    "collections",
    "hashlib",
    "json",
    "re",
    "typing",
}
_CONTRACT_RUNTIME_MARKERS = (
    "requests",
    "httpx",
    "urllib",
    "socket",
    "aiohttp",
    "uns_stream",
    "zephyr_ingest",
    "openai",
    "anthropic",
    "google.cloud",
    "boto3",
    "botocore",
    "kubernetes",
    "pydantic",
    "sqlalchemy",
    "subprocess",
    "threading",
    "multiprocessing",
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[5]


def _it_stream_root() -> Path:
    return _repo_root() / "packages" / "it-stream" / "src" / "it_stream"


def _to_repo_path(path: Path) -> str:
    return path.relative_to(_repo_root()).as_posix()


def _is_generated_or_test_path(path: Path) -> bool:
    parts = set(path.parts)
    if "tests" in parts:
        return True
    if parts.intersection(_SKIP_DIR_NAMES):
        return True
    return any(part.startswith(_GENERATED_DIR_PREFIXES) for part in path.parts)


def _iter_it_stream_python_files() -> list[Path]:
    root = _it_stream_root()
    return sorted(path for path in root.rglob("*.py") if not _is_generated_or_test_path(path))


def _source_without_comments_and_strings(source: str) -> str:
    tokens: list[str] = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in {tokenize.STRING, tokenize.COMMENT}:
            continue
        tokens.append(token.string)
    return " ".join(tokens)


def _find_markers(
    *,
    category: str,
    path: Path,
    markers: dict[str, str] | set[str],
    source: str,
) -> list[BoundaryFinding]:
    marker_reasons = (
        markers if isinstance(markers, dict) else dict.fromkeys(markers, f"{category} marker")
    )
    return [
        {
            "category": category,
            "path": _to_repo_path(path),
            "marker": marker,
            "reason": reason,
        }
        for marker, reason in sorted(marker_reasons.items())
        if marker.lower() in source.lower()
    ]


def _imported_modules(tree: ast.Module) -> list[str]:
    imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.append(node.module or "")
    return imports


def _contract_purity_findings(path: Path, source: str) -> list[BoundaryFinding]:
    findings: list[BoundaryFinding] = []
    tree = ast.parse(source)
    for imported_module in _imported_modules(tree):
        import_root = imported_module.split(".", maxsplit=1)[0]
        if import_root not in _ALLOWED_CONTRACT_IMPORT_ROOTS:
            findings.append(
                {
                    "category": "contract_purity",
                    "path": _to_repo_path(path),
                    "marker": imported_module,
                    "reason": "IT contract module imports non-pure dependency",
                }
            )
    code_source = _source_without_comments_and_strings(source)
    findings.extend(
        _find_markers(
            category="contract_purity",
            path=path,
            markers=set(_CONTRACT_RUNTIME_MARKERS),
            source=code_source,
        )
    )
    return findings


def _function_return_findings(path: Path, source: str) -> list[BoundaryFinding]:
    findings: list[BoundaryFinding] = []
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef):
            continue
        returns_partition_result = isinstance(node.returns, ast.Name) and (
            node.returns.id == "PartitionResult"
        )
        if node.name == "process_file" and returns_partition_result:
            findings.append(
                {
                    "category": "partition_boundary",
                    "path": _to_repo_path(path),
                    "marker": "process_file_returns_partition_result",
                    "reason": "process_file returns partition-shaped output",
                }
            )
    return findings


def _audit_it_stream_boundary() -> ItStreamBoundaryAuditResult:
    result: ItStreamBoundaryAuditResult = {
        "partition_boundary_findings": [],
        "hidden_embed_findings": [],
        "ocr_vlm_model_findings": [],
        "destination_runtime_findings": [],
        "contract_purity_findings": [],
    }
    for path in _iter_it_stream_python_files():
        source = path.read_text(encoding="utf-8")
        code_source = _source_without_comments_and_strings(source)
        result["partition_boundary_findings"].extend(
            _find_markers(
                category="partition_boundary",
                path=path,
                markers=_PARTITION_MARKERS,
                source=code_source,
            )
        )
        result["partition_boundary_findings"].extend(
            _function_return_findings(path=path, source=source)
        )
        result["hidden_embed_findings"].extend(
            _find_markers(
                category="hidden_embed",
                path=path,
                markers=_HIDDEN_EMBED_MARKERS,
                source=code_source,
            )
        )
        result["ocr_vlm_model_findings"].extend(
            _find_markers(
                category="ocr_vlm_model",
                path=path,
                markers=_OCR_VLM_MODEL_MARKERS,
                source=code_source,
            )
        )
        result["destination_runtime_findings"].extend(
            _find_markers(
                category="destination_runtime",
                path=path,
                markers=_DESTINATION_RUNTIME_MARKERS,
                source=code_source,
            )
        )
        if path.name in _CONTRACT_MODULE_NAMES:
            result["contract_purity_findings"].extend(
                _contract_purity_findings(path=path, source=source)
            )
    return result


def test_it_stream_boundary_audit_result_schema_is_stable() -> None:
    result = _audit_it_stream_boundary()
    finding_groups: list[list[BoundaryFinding]] = [
        result["partition_boundary_findings"],
        result["hidden_embed_findings"],
        result["ocr_vlm_model_findings"],
        result["destination_runtime_findings"],
        result["contract_purity_findings"],
    ]

    assert set(result) == {
        "partition_boundary_findings",
        "hidden_embed_findings",
        "ocr_vlm_model_findings",
        "destination_runtime_findings",
        "contract_purity_findings",
    }
    for findings in finding_groups:
        for finding in findings:
            assert set(finding) == {"category", "path", "marker", "reason"}


def test_it_stream_boundary_audit_scans_required_sources() -> None:
    scanned = {_to_repo_path(path) for path in _iter_it_stream_python_files()}

    assert "packages/it-stream/src/it_stream/service.py" in scanned
    assert "packages/it-stream/src/it_stream/artifacts.py" in scanned
    assert "packages/it-stream/src/it_stream/identity.py" in scanned
    assert "packages/it-stream/src/it_stream/resume.py" in scanned
    assert "packages/it-stream/src/it_stream/structured_sync_contracts.py" in scanned
    assert "packages/it-stream/src/it_stream/structured_read_contracts.py" in scanned
    assert "packages/it-stream/src/it_stream/sources/http_source.py" in scanned
    assert not any("/tests/" in path for path in scanned)


def test_it_stream_boundary_audit_detects_and_scopes_known_partition_blockers() -> None:
    result = _audit_it_stream_boundary()
    findings = result["partition_boundary_findings"]
    markers = {finding["marker"] for finding in findings}
    paths = {finding["path"] for finding in findings}

    assert "PartitionResult" in markers
    assert "PartitionStrategy" in markers
    assert "ZephyrElement" in markers
    assert "partition_input_document" in markers
    assert "process_file_returns_partition_result" in markers
    assert paths == _KNOWN_PARTITION_BOUNDARY_PATHS
    assert markers.issubset(_KNOWN_SERVICE_PARTITION_MARKERS)


def test_it_stream_boundary_audit_finds_no_hidden_embed_vector_runtime() -> None:
    result = _audit_it_stream_boundary()

    assert result["hidden_embed_findings"] == []


def test_it_stream_boundary_audit_finds_no_ocr_vlm_model_runtime() -> None:
    result = _audit_it_stream_boundary()

    assert result["ocr_vlm_model_findings"] == []


def test_it_stream_boundary_audit_finds_no_destination_runtime() -> None:
    result = _audit_it_stream_boundary()

    assert result["destination_runtime_findings"] == []


def test_it_stream_structured_contract_modules_remain_pure() -> None:
    result = _audit_it_stream_boundary()

    assert result["contract_purity_findings"] == []


def test_it_stream_boundary_audit_imports_no_runtime_packages() -> None:
    test_source = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(test_source)
    imported_roots = {module.split(".", maxsplit=1)[0] for module in _imported_modules(tree)}

    assert imported_roots.issubset(
        {"__future__", "ast", "io", "pathlib", "tokenize", "typing", "pytest"}
    )

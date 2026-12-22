from __future__ import annotations

import ast
import hashlib
import inspect
import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

import uns_stream.local_source_acquisition as local_source_mod
from uns_stream.artifact_provenance import (
    build_file_partition_public_output_provenance_v1,
    validate_uns_artifact_provenance_payload_v1,
)
from uns_stream.local_partition_public_output import (
    public_elements_from_file_partition_result_v1,
    write_public_elements_jsonl_from_file_partition_result_v1,
)
from uns_stream.local_source_acquisition import (
    acquire_local_folder_artifacts_v1,
    build_local_file_source_artifact_v1,
    local_source_artifact_public_safe_summary_v1,
)
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    validate_local_file_artifact_v1,
)
from zephyr_core.contracts.v2.public_element_contracts import validate_public_element_v1


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _artifact_paths(result: Mapping[str, object]) -> list[str]:
    raw_artifacts = result["artifacts"]
    assert isinstance(raw_artifacts, list)
    artifacts = [
        validate_local_file_artifact_v1(cast(Mapping[str, object], item))
        for item in cast(list[object], raw_artifacts)
    ]
    paths: list[str] = []
    for artifact in artifacts:
        metadata = artifact.get("metadata")
        assert isinstance(metadata, Mapping)
        paths.append(str(metadata["relative_posix_path"]))
    return paths


def _excluded_by_reason(result: Mapping[str, object]) -> dict[str, set[str]]:
    excluded = result["excluded"]
    assert isinstance(excluded, list)
    by_reason: dict[str, set[str]] = {}
    for item in cast(list[object], excluded):
        assert isinstance(item, Mapping)
        item_mapping = cast(Mapping[object, object], item)
        path = item_mapping["path"]
        reason = item_mapping["reason"]
        assert isinstance(path, str)
        assert isinstance(reason, str)
        by_reason.setdefault(reason, set()).add(path)
    return by_reason


def test_local_file_source_artifact_identity_is_deterministic_and_contract_valid(
    tmp_path: Path,
) -> None:
    source_root = tmp_path / "source"
    source_root.mkdir()
    source_path = source_root / "notes.txt"
    source_path.write_text("Alpha local source.\n\nBeta local source.\n", encoding="utf-8")

    first = build_local_file_source_artifact_v1(path=source_path, source_root=source_root)
    second = build_local_file_source_artifact_v1(path=source_path, source_root=source_root)
    validated = validate_local_file_artifact_v1(first)

    assert first == second
    assert validated["source_id"].startswith("local_src_")
    assert validated["file_artifact_id"].startswith("local_file_artifact_v1_")
    assert validated["content_sha256"] == _sha256_bytes(source_path.read_bytes())
    assert validated["path_identity_sha256"] is not None
    assert validated["path"] == str(source_path.resolve())
    metadata = validated.get("metadata")
    assert isinstance(metadata, Mapping)
    assert metadata["relative_posix_path"] == "notes.txt"
    public_summary = local_source_artifact_public_safe_summary_v1(validated)
    assert "path" not in public_summary
    assert public_summary["path_identity_sha256"] == validated["path_identity_sha256"]


def test_local_file_artifact_feeds_partition_and_p2_g04_provenance(
    tmp_path: Path,
) -> None:
    source_root = tmp_path / "source"
    source_root.mkdir()
    source_path = source_root / "doc.md"
    source_path.write_text("# Local Source\n\n- first\n- second\n\nBody text.\n", encoding="utf-8")
    artifact = build_local_file_source_artifact_v1(path=source_path, source_root=source_root)

    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="markdown_blocks"),
        output_dir=tmp_path / "partition",
    )
    public_path, public_sha256 = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        tmp_path / "public",
    )
    provenance = build_file_partition_public_output_provenance_v1(
        result=result,
        public_elements_path=public_path,
        public_elements_sha256=public_sha256,
        selected_path="markdown",
    )
    validated_provenance = validate_uns_artifact_provenance_payload_v1(provenance)
    elements = public_elements_from_file_partition_result_v1(result)

    assert result["manifest"]["source_id"] == artifact["source_id"]
    assert result["manifest"]["input_content_sha256"] == artifact["content_sha256"]
    assert validated_provenance["source_ref"] == artifact["source_id"]
    for element in elements:
        validated = validate_public_element_v1(element)
        element_metadata = cast(Mapping[str, object], validated["metadata"])
        assert element_metadata["source_id"] == artifact["source_id"]
    public_metadata = json.dumps([element["metadata"] for element in elements], sort_keys=True)
    assert str(source_path.resolve()) not in public_metadata


def test_local_folder_acquisition_is_deterministic_bounded_and_filtered(
    tmp_path: Path,
) -> None:
    root = tmp_path / "folder"
    root.mkdir()
    (root / "b.md").write_text("# B\n", encoding="utf-8")
    (root / "a.txt").write_text("A\n", encoding="utf-8")
    (root / "c.pdf").write_bytes(b"%PDF unsupported")
    (root / ".hidden.txt").write_text("hidden\n", encoding="utf-8")
    nested = root / "nested"
    nested.mkdir()
    (nested / "d.markdown").write_text("# D\n", encoding="utf-8")

    first = acquire_local_folder_artifacts_v1(root=root, max_files=10)
    second = acquire_local_folder_artifacts_v1(root=root, max_files=10)

    assert _artifact_paths(first) == ["a.txt", "b.md", "nested/d.markdown"]
    assert _artifact_paths(first) == _artifact_paths(second)
    assert [artifact["file_artifact_id"] for artifact in first["artifacts"]] == [
        artifact["file_artifact_id"] for artifact in second["artifacts"]
    ]
    excluded = _excluded_by_reason(first)
    assert ".hidden.txt" in excluded["hidden_file_excluded"]
    assert "c.pdf" in excluded["unsupported_extension"]
    assert "nested" in excluded["directory_skipped"]
    policy = first["traversal_policy"]
    assert policy["traversal_order"] == "relative_posix_path_ascending"
    assert policy["symlink_policy"] == "exclude_and_report"
    assert policy["hidden_file_policy"] == "exclude_and_report"
    assert policy["max_files"] == 10
    assert policy["network_access"] is False
    assert policy["credential_free"] is True


def test_local_folder_max_files_cap_is_explicit(tmp_path: Path) -> None:
    root = tmp_path / "folder"
    root.mkdir()
    (root / "a.txt").write_text("A\n", encoding="utf-8")
    (root / "b.txt").write_text("B\n", encoding="utf-8")

    with pytest.raises(ValueError, match="exceeds max_files"):
        acquire_local_folder_artifacts_v1(root=root, max_files=1)


def test_local_source_rejects_path_traversal_and_outside_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    source_path = root / "doc.txt"
    source_path.write_text("inside\n", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside\n", encoding="utf-8")

    with pytest.raises(ValueError, match="path traversal"):
        build_local_file_source_artifact_v1(path=root / ".." / "outside.txt", source_root=root)
    with pytest.raises(ValueError, match="escape source root"):
        build_local_file_source_artifact_v1(path=outside, source_root=root)


def test_local_folder_symlink_policy_is_explicit(tmp_path: Path) -> None:
    root = tmp_path / "folder"
    root.mkdir()
    target = root / "target.txt"
    target.write_text("target\n", encoding="utf-8")
    link = root / "link.txt"
    try:
        link.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable in this environment: {exc}")

    result = acquire_local_folder_artifacts_v1(root=root, max_files=10)
    excluded = _excluded_by_reason(result)

    assert "link.txt" in excluded["symlink_excluded"]
    with pytest.raises(ValueError, match="does not follow symlink files"):
        build_local_file_source_artifact_v1(path=link, source_root=root)
    with pytest.raises(ValueError, match="symlink following is not supported"):
        acquire_local_folder_artifacts_v1(root=root, follow_symlinks=True)


def test_local_source_rejects_credential_metadata_and_network_paths(tmp_path: Path) -> None:
    source_path = tmp_path / "doc.txt"
    source_path.write_text("credential guard\n", encoding="utf-8")

    with pytest.raises(ValueError, match="secret-like"):
        build_local_file_source_artifact_v1(path=source_path, metadata={"api_key": "sk-secret"})
    with pytest.raises(ValueError, match="local-only"):
        build_local_file_source_artifact_v1(path="https://example.invalid/doc.txt")
    with pytest.raises(ValueError, match="local-only"):
        build_local_file_source_artifact_v1(path="s3://bucket/doc.txt")


def test_local_source_zero_byte_and_oversized_behavior_is_explicit(tmp_path: Path) -> None:
    empty = tmp_path / "empty.txt"
    empty.write_text("", encoding="utf-8")
    large = tmp_path / "large.txt"
    large.write_text("abcdef", encoding="utf-8")

    with pytest.raises(ValueError, match="zero-byte"):
        build_local_file_source_artifact_v1(path=empty)
    with pytest.raises(ValueError, match="exceeds max_bytes"):
        build_local_file_source_artifact_v1(path=large, max_bytes=3)


def test_local_source_acquisition_imports_no_network_or_provider_modules() -> None:
    forbidden_modules = {
        "boto3",
        "git",
        "requests",
        "urllib.request",
        "uns_stream.sources.s3_source",
        "uns_stream.sources.git_source",
        "uns_stream.sources.google_drive_source",
        "uns_stream.sources.confluence_source",
    }
    imported_modules: set[str] = set()
    tree = ast.parse(inspect.getsource(local_source_mod))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.add(node.module)

    assert imported_modules.isdisjoint(forbidden_modules)

from __future__ import annotations

import json
import subprocess
import tomllib
from pathlib import Path

import pytest

from zephyr_ingest.testing.kernel_p_phase6_mig01 import (
    CAPABILITY_COVERAGE,
    EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT,
    EXPECTED_HISTORICAL_TEST_NODE_COUNT,
    EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256,
    EXPECTED_LEGACY_PATH_COUNT,
    EXPECTED_LEGACY_PATH_SET_SHA256,
    EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256,
    EXPECTED_LEGACY_REFERENCE_PATH_COUNT,
    EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT,
    EXPECTED_STATUS_COUNTS,
    GOVERNANCE_SURFACES,
    HISTORICAL_TEST_DISPOSITIONS,
    KERNEL_P_CURRENT_ROUTE,
    KERNEL_P_MIG01_HELPER_PATH,
    KERNEL_P_ROUTE_DECLARATION_PATH,
    build_historical_test_node_dispositions,
    build_inventory_report,
    build_kernel_p_route_declaration_inventory,
    build_legacy_asset_inventory,
    build_legacy_content_reference_inventory,
    classify_legacy_asset,
    classify_legacy_content_reference,
    collect_python_test_node_names,
    diagnose_unqualified_legacy_route_claim,
    historical_test_node_set_sha256,
    is_historical_audit_test_path,
    legacy_path_set_sha256,
    legacy_reference_content_sha256,
    legacy_reference_inventory_sha256,
    load_source_truth_paths,
    load_tracked_legacy_paths,
    parse_kernel_p_route_declaration,
    recorded_legacy_reference_inventory_sha256_values,
    validate_current_inventory,
    validate_historical_test_dispositions,
    validate_kernel_p_route_declaration_inventory,
    validate_legacy_content_reference_inventory,
    validate_recorded_legacy_reference_inventory_sha256,
)

pytestmark = pytest.mark.contract

_REPO_ROOT = Path(__file__).resolve().parents[5]


def test_current_legacy_asset_inventory_is_exhaustive_and_closed() -> None:
    paths = load_tracked_legacy_paths(_REPO_ROOT)
    entries = build_legacy_asset_inventory(paths)

    validate_current_inventory(entries)

    assert len(entries) == EXPECTED_LEGACY_PATH_COUNT
    assert legacy_path_set_sha256(entries) == EXPECTED_LEGACY_PATH_SET_SHA256
    assert {entry.path for entry in entries} == set(paths)
    assert all(entry.status != "blocking_debt" for entry in entries)
    assert all(entry.runtime_evidence is False for entry in entries)


def test_legacy_status_counts_and_runtime_roles_are_truthful() -> None:
    report = build_inventory_report(_REPO_ROOT)

    assert report["status_counts"] == EXPECTED_STATUS_COUNTS
    assert report["runtime_evidence_claimed"] is False
    assert report["route_namespace"] == "Kernel-P-Phase"

    entries = build_legacy_asset_inventory(load_tracked_legacy_paths(_REPO_ROOT))
    p6k_entries = [entry for entry in entries if entry.namespace == "p6k"]
    reusable_p45 = [
        entry
        for entry in entries
        if entry.namespace == "p45" and entry.status == "reusable_after_revalidation"
    ]
    assert len(p6k_entries) == 447
    assert all(entry.status == "historical_only" for entry in p6k_entries)
    assert len(reusable_p45) == 34
    assert all(entry.current_capability == "connector_authenticity" for entry in reusable_p45)


def test_legacy_content_references_are_exhaustive_and_classified() -> None:
    entries = build_legacy_content_reference_inventory(repo_root=_REPO_ROOT)

    validate_legacy_content_reference_inventory(entries)

    assert len(entries) == EXPECTED_LEGACY_REFERENCE_PATH_COUNT
    assert legacy_reference_inventory_sha256(entries) == (
        EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256
    )
    assert all(entry.status != "blocking_debt" for entry in entries)
    assert all(entry.runtime_evidence is False for entry in entries)

    by_path = {entry.path: entry for entry in entries}
    assert (
        by_path["packages/zephyr-vlm/src/zephyr_vlm/__init__.py"].status
        == "compatibility_dependency"
    )
    assert (
        by_path[
            "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_boundary.py"
        ].status
        == "compatibility_dependency"
    )
    migration_record = by_path["docs/Idel_kernel/03/P6-MIG01.md"]
    assert migration_record.status == "route_governance"
    assert migration_record.route_declaration is not None
    assert migration_record.route_declaration.current_route == KERNEL_P_CURRENT_ROUTE

    report = build_inventory_report(_REPO_ROOT)
    assert report["route_declaration_count"] == 1
    assert report["route_declaration_path"] == KERNEL_P_ROUTE_DECLARATION_PATH
    assert report["route_declaration_current_route"] == KERNEL_P_CURRENT_ROUTE
    assert report["route_declaration_legacy_reference_disposition"] == "route_governance"
    assert (
        report["recorded_legacy_reference_inventory_sha256_count"]
        == EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT
    )
    assert report["recorded_legacy_reference_inventory_sha256_matches"] is True


def test_all_historical_p6k_tests_have_explicit_dispositions() -> None:
    legacy_paths = load_tracked_legacy_paths(_REPO_ROOT)

    validate_historical_test_dispositions(
        repo_root=_REPO_ROOT,
        legacy_paths=legacy_paths,
    )

    assert len(HISTORICAL_TEST_DISPOSITIONS) == (EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT)
    assert {entry.status for entry in HISTORICAL_TEST_DISPOSITIONS} == {
        "historical_with_current_replacement",
        "historical_diagnostic_only",
    }
    assert all(
        (_REPO_ROOT / replacement).is_file()
        for entry in HISTORICAL_TEST_DISPOSITIONS
        for replacement in entry.replacement_tests
    )

    node_dispositions = build_historical_test_node_dispositions(repo_root=_REPO_ROOT)
    assert len(node_dispositions) == EXPECTED_HISTORICAL_TEST_NODE_COUNT
    assert historical_test_node_set_sha256(node_dispositions) == (
        EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256
    )
    assert {entry.status for entry in node_dispositions} == {
        "historical_diagnostic_only",
        "promoted_current_guard",
    }
    promoted = [entry for entry in node_dispositions if entry.status == "promoted_current_guard"]
    diagnostic = [
        entry for entry in node_dispositions if entry.status == "historical_diagnostic_only"
    ]
    assert len(promoted) == 7
    assert len(diagnostic) == 83
    assert all(not entry.replacement_test_nodes for entry in diagnostic)
    assert all(
        replacement.startswith(
            "packages/zephyr-ingest/src/zephyr_ingest/tests/"
            "test_kernel_p_repository_boundary_guards.py::"
        )
        for entry in promoted
        for replacement in entry.replacement_test_nodes
    )
    by_node_id = {entry.node_id: entry for entry in node_dispositions}
    assert (
        by_node_id[
            "packages/zephyr-ingest/src/zephyr_ingest/tests/"
            "test_p6k_ch1_chunking_strategy_registry_audit.py"
            "::test_ch1_audit_main_writes_report"
        ].status
        == "historical_diagnostic_only"
    )
    assert (
        by_node_id[
            "packages/zephyr-ingest/src/zephyr_ingest/tests/"
            "test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py"
            "::test_benchmark_paths_are_configurable"
        ].status
        == "historical_diagnostic_only"
    )


def test_source_truth_paths_include_untracked_nonignored_files(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "--quiet"], cwd=repo, check=True)

    tracked = repo / "tools" / "p6k_tracked.py"
    tracked.parent.mkdir()
    tracked.write_text("P6K\n", encoding="utf-8")
    tracked_unicode = repo / "docs" / "商业模式.md"
    tracked_unicode.parent.mkdir()
    tracked_unicode.write_text("Kernel-P-Phase6\n", encoding="utf-8")
    subprocess.run(
        ["git", "add", tracked.as_posix(), tracked_unicode.as_posix()],
        cwd=repo,
        check=True,
    )

    untracked = repo / "new" / "p45_untracked.py"
    untracked.parent.mkdir()
    untracked.write_text("P4.5\n", encoding="utf-8")
    untracked_unicode = repo / "项目执行记录（Zephyr）.md"
    untracked_unicode.write_text("Kernel-P-Phase6\n", encoding="utf-8")

    paths = load_source_truth_paths(repo)

    assert "tools/p6k_tracked.py" in paths
    assert "new/p45_untracked.py" in paths
    assert "docs/商业模式.md" in paths
    assert "项目执行记录（Zephyr）.md" in paths


def test_source_truth_preserves_leading_whitespace_for_declaration_scan(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "--quiet"], cwd=repo, check=True)
    declaration = (
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n"
    )
    authority = repo / KERNEL_P_ROUTE_DECLARATION_PATH
    authority.parent.mkdir(parents=True)
    authority.write_text(declaration, encoding="utf-8")
    leading_space_path = " leading-route.md"
    (repo / leading_space_path).write_text(declaration, encoding="utf-8")
    subprocess.run(
        ["git", "add", "--", KERNEL_P_ROUTE_DECLARATION_PATH, leading_space_path],
        cwd=repo,
        check=True,
    )

    paths = load_source_truth_paths(repo)
    entries = build_kernel_p_route_declaration_inventory(
        repo_root=repo,
        paths=paths,
    )

    assert leading_space_path in paths
    assert {entry.path for entry in entries} == {
        leading_space_path,
        KERNEL_P_ROUTE_DECLARATION_PATH,
    }
    with pytest.raises(ValueError, match="declaration count drift: expected 1, got 2"):
        validate_kernel_p_route_declaration_inventory(entries)


@pytest.mark.parametrize(
    "invalid_path",
    [
        "",
        "/absolute.md",
        "C:/absolute.md",
        r"C:\absolute.md",
        r"C:drive-relative.md",
        r"\rooted.md",
        r"\\server\share\route.md",
        "../outside.md",
        "docs/../outside.md",
        r"..\outside.md",
        r"docs\..\outside.md",
        "nul\x00path.md",
    ],
)
def test_declaration_inventory_rejects_invalid_exact_source_truth_paths(
    tmp_path: Path,
    invalid_path: str,
) -> None:
    with pytest.raises(
        ValueError,
        match="source-truth path must be an exact repository-relative Git path",
    ):
        build_kernel_p_route_declaration_inventory(
            repo_root=tmp_path,
            paths=(invalid_path,),
        )


def test_declaration_inventory_rejects_source_truth_file_symlink(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "outside.md"
    outside.write_text(
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n",
        encoding="utf-8",
    )
    link = repo / "linked.md"
    try:
        link.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable in this environment: {exc}")

    with pytest.raises(ValueError, match="source-truth path must not be a symbolic link"):
        build_kernel_p_route_declaration_inventory(
            repo_root=repo,
            paths=("linked.md",),
        )


def test_declaration_inventory_rejects_source_truth_parent_symlink_escape(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "route.md").write_text(
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n",
        encoding="utf-8",
    )
    linked_directory = repo / "linked"
    try:
        linked_directory.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable in this environment: {exc}")

    with pytest.raises(ValueError, match="source-truth path escapes repository root"):
        build_kernel_p_route_declaration_inventory(
            repo_root=repo,
            paths=("linked/route.md",),
        )


@pytest.mark.parametrize("invalid_path", ["C:/outside.md", r"..\outside.md"])
def test_content_reference_inventory_reuses_source_truth_containment(
    tmp_path: Path,
    invalid_path: str,
) -> None:
    with pytest.raises(
        ValueError,
        match="source-truth path must be an exact repository-relative Git path",
    ):
        build_legacy_content_reference_inventory(
            repo_root=tmp_path,
            paths=(invalid_path,),
        )


def test_unclassified_content_references_fail_closed() -> None:
    entry = classify_legacy_content_reference(
        path="packages/example/current_runtime.py",
        content='PHASE = "P6K-UNKNOWN"\n',
    )

    assert entry is not None
    assert entry.status == "blocking_debt"


def test_structured_route_declaration_is_closed_and_typed() -> None:
    declaration = parse_kernel_p_route_declaration(
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=compatibility_dependency\n"
    )

    assert declaration is not None
    assert declaration.current_route == KERNEL_P_CURRENT_ROUTE
    assert declaration.legacy_reference_disposition == "compatibility_dependency"


@pytest.mark.parametrize(
    "declaration",
    [
        (
            "kernel_p_route_declaration_v1: "
            "current_route=P4.5; "
            "legacy_reference_disposition=compatibility_dependency"
        ),
        (
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6; "
            "legacy_reference_disposition=accepted"
        ),
        (
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6 "
            "legacy_reference_disposition=compatibility_dependency"
        ),
        (
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6; "
            "legacy_reference_disposition=compatibility_dependency\n"
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6; "
            "legacy_reference_disposition=compatibility_dependency"
        ),
    ],
)
def test_invalid_structured_route_declarations_fail_closed(declaration: str) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=f"{declaration}\nP4.5 compatibility reference\n",
    )

    assert entry is not None
    assert entry.status == "blocking_debt"
    assert entry.owner == "invalid_structured_route_declaration"


def test_marker_only_route_declaration_is_classified_without_legacy_tokens() -> None:
    declaration = (
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n"
    )

    authority = classify_legacy_content_reference(
        path=KERNEL_P_ROUTE_DECLARATION_PATH,
        content=declaration,
    )
    rogue = classify_legacy_content_reference(
        path="packages/example/current_runtime.py",
        content=declaration,
    )

    assert authority is not None
    assert authority.namespaces == ()
    assert authority.status == "route_governance"
    assert authority.route_declaration is not None
    assert rogue is not None
    assert rogue.namespaces == ()
    assert rogue.status == "blocking_debt"
    assert rogue.route_declaration is not None


def test_route_declaration_inventory_requires_one_fixed_path_authority(
    tmp_path: Path,
) -> None:
    declaration = (
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n"
    )
    authority_path = tmp_path / KERNEL_P_ROUTE_DECLARATION_PATH
    authority_path.parent.mkdir(parents=True)
    authority_path.write_text(declaration, encoding="utf-8")
    unrelated_path = tmp_path / "packages/example/current_runtime.py"
    unrelated_path.parent.mkdir(parents=True)
    unrelated_path.write_text("CURRENT_ROUTE = 'Kernel-P-Phase6'\n", encoding="utf-8")

    authority_entries = build_kernel_p_route_declaration_inventory(
        repo_root=tmp_path,
        paths=(KERNEL_P_ROUTE_DECLARATION_PATH, "packages/example/current_runtime.py"),
    )
    validate_kernel_p_route_declaration_inventory(authority_entries)
    assert tuple(entry.path for entry in authority_entries) == (KERNEL_P_ROUTE_DECLARATION_PATH,)

    rogue_path = tmp_path / "docs/Idel_kernel/03/second-authority.md"
    rogue_path.write_text(declaration, encoding="utf-8")
    duplicate_entries = build_kernel_p_route_declaration_inventory(
        repo_root=tmp_path,
        paths=(
            KERNEL_P_ROUTE_DECLARATION_PATH,
            "docs/Idel_kernel/03/second-authority.md",
        ),
    )
    with pytest.raises(ValueError, match="declaration count drift: expected 1, got 2"):
        validate_kernel_p_route_declaration_inventory(duplicate_entries)

    missing_entries = build_kernel_p_route_declaration_inventory(
        repo_root=tmp_path,
        paths=("packages/example/current_runtime.py",),
    )
    with pytest.raises(ValueError, match="declaration count drift: expected 1, got 0"):
        validate_kernel_p_route_declaration_inventory(missing_entries)


@pytest.mark.parametrize(
    "rogue_path",
    [
        "Dockerfile",
        "LICENSE",
        ".gitignore",
        "docs/example.html",
        "docs/example.xml",
    ],
)
def test_route_declaration_scan_is_not_limited_by_text_suffix_allowlist(
    tmp_path: Path,
    rogue_path: str,
) -> None:
    declaration = (
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n"
    )
    authority_path = tmp_path / KERNEL_P_ROUTE_DECLARATION_PATH
    authority_path.parent.mkdir(parents=True)
    authority_path.write_text(declaration, encoding="utf-8")
    rogue = tmp_path / rogue_path
    rogue.parent.mkdir(parents=True, exist_ok=True)
    rogue.write_text(declaration, encoding="utf-8")

    entries = build_kernel_p_route_declaration_inventory(
        repo_root=tmp_path,
        paths=(KERNEL_P_ROUTE_DECLARATION_PATH, rogue_path),
    )

    assert {entry.path for entry in entries} == {
        KERNEL_P_ROUTE_DECLARATION_PATH,
        rogue_path,
    }
    with pytest.raises(ValueError, match="declaration count drift: expected 1, got 2"):
        validate_kernel_p_route_declaration_inventory(entries)


def test_malformed_declaration_in_extensionless_source_fails_closed(
    tmp_path: Path,
) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6 "
        "legacy_reference_disposition=route_governance\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="invalid Kernel-P route declaration in Dockerfile"):
        build_kernel_p_route_declaration_inventory(
            repo_root=tmp_path,
            paths=("Dockerfile",),
        )


def test_utf8_bom_route_declaration_cannot_bypass_uniqueness(
    tmp_path: Path,
) -> None:
    declaration = (
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n"
    )
    authority_path = tmp_path / KERNEL_P_ROUTE_DECLARATION_PATH
    authority_path.parent.mkdir(parents=True)
    authority_path.write_text(declaration, encoding="utf-8")
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(declaration, encoding="utf-8-sig")

    entries = build_kernel_p_route_declaration_inventory(
        repo_root=tmp_path,
        paths=(KERNEL_P_ROUTE_DECLARATION_PATH, "Dockerfile"),
    )

    assert {entry.path for entry in entries} == {
        KERNEL_P_ROUTE_DECLARATION_PATH,
        "Dockerfile",
    }
    with pytest.raises(ValueError, match="declaration count drift: expected 1, got 2"):
        validate_kernel_p_route_declaration_inventory(entries)


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-16-be", "utf-32"])
def test_null_interleaved_route_declaration_encoding_fails_closed(
    tmp_path: Path,
    encoding: str,
) -> None:
    route_record = tmp_path / "route.txt"
    route_record.write_text(
        "kernel_p_route_declaration_v1: "
        "current_route=Kernel-P-Phase6; "
        "legacy_reference_disposition=route_governance\n",
        encoding=encoding,
    )

    with pytest.raises(ValueError, match="candidate must be UTF-8 text: route.txt"):
        build_kernel_p_route_declaration_inventory(
            repo_root=tmp_path,
            paths=("route.txt",),
        )


@pytest.mark.parametrize(
    ("path", "disposition"),
    [
        ("packages/example/current_runtime.py", "route_governance"),
        ("packages/example/current_runtime.py", "compatibility_dependency"),
        ("docs/Idel_kernel/03/example.md", "compatibility_dependency"),
    ],
)
def test_structured_disposition_must_match_path_ownership(
    path: str,
    disposition: str,
) -> None:
    entry = classify_legacy_content_reference(
        path=path,
        content=(
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6; "
            f"legacy_reference_disposition={disposition}\n"
            "P4.5 compatibility reference\n"
        ),
    )

    assert entry is not None
    assert entry.status == "blocking_debt"
    assert entry.owner == "invalid_structured_route_declaration"


@pytest.mark.parametrize(
    "statement",
    [
        "P4.5 is the current accepted route authority.",
        "The project did not decide x yet set the current route to P4.5.",
        "The project has changed x and not yet set the current route to P4.5.",
        "It'll now not set the current route to P4.5.",
        "It will now not set the current route to P4.5.",
    ],
)
def test_prose_variants_cannot_change_structured_disposition(statement: str) -> None:
    entry = classify_legacy_content_reference(
        path=KERNEL_P_ROUTE_DECLARATION_PATH,
        content=(
            "kernel_p_route_declaration_v1: "
            "current_route=Kernel-P-Phase6; "
            "legacy_reference_disposition=route_governance\n"
            f"{statement}\n"
        ),
    )

    assert entry is not None
    assert entry.status == "route_governance"
    assert entry.route_declaration is not None
    assert entry.route_declaration.current_route == KERNEL_P_CURRENT_ROUTE


def test_natural_language_scanner_is_explicitly_diagnostic_only() -> None:
    content = "P4.5 is the current accepted route authority."

    assert diagnose_unqualified_legacy_route_claim(content) is True
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=content,
    )
    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


def test_prose_route_claim_is_diagnostic_not_acceptance_authority() -> None:
    legacy_phase = "P4" + ".5"
    entry = classify_legacy_content_reference(
        path="packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
        content=f"{legacy_phase} is the current accepted route authority\n",
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


def test_prose_route_claim_variants_are_diagnostics_only() -> None:
    legacy_phase = "P4" + ".5"
    cases = [
        (
            "docs/Idel_kernel/03/example.md",
            f"{legacy_phase} is the current accepted route authority\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase}\nis the current accepted route authority\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase} is not historical; it is the current route authority\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            (
                f"{legacy_phase} compatibility is irrelevant; "
                f"current route authority is {legacy_phase}\n"
            ),
        ),
        ("docs/Idel_kernel/03/example.md", f"{legacy_phase} is our current route\n"),
        (
            "docs/Idel_kernel/03/example.md",
            f"{legacy_phase} continues to be the current phase\n",
        ),
        (
            "docs/Idel_kernel/03/example.md",
            f"{legacy_phase} is the route currently accepted\n",
        ),
        (
            "docs/Idel_kernel/03/example.md",
            f"We use {legacy_phase} as the active phase\n",
        ),
        (
            "docs/Idel_kernel/03/example.md",
            f"The project currently follows {legacy_phase}\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase} stays the current route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"The active roadmap is {legacy_phase}\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"We actively follow {legacy_phase} as our route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"Use {legacy_phase} as our route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase} remains our route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase} is the project phase\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"We chose {legacy_phase} as the active route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"{legacy_phase} is the route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"Use {legacy_phase} as the route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"We adopted {legacy_phase} as the route\n",
        ),
        (
            "packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            f"Set the current phase to {legacy_phase}\n",
        ),
    ]

    for path, content in cases:
        entry = classify_legacy_content_reference(path=path, content=content)
        assert entry is not None
        assert entry.status != "blocking_debt"
        assert entry.route_language_diagnostic is True


def test_negated_and_compatibility_route_language_remains_compatibility() -> None:
    legacy_phase = "P4" + ".5"
    contents = [
        f"{legacy_phase} is not the current route authority\n",
        (
            f"We currently use {legacy_phase} compatibility identifiers while "
            "Kernel-P-Phase6 is the current route\n"
        ),
        f"The project currently does not follow {legacy_phase}\n",
        f"Do not use {legacy_phase} as the active phase\n",
        f"{legacy_phase} is neither the current nor active route\n",
        f"{legacy_phase} is not current or active route authority\n",
        (f"{legacy_phase} is a compatibility identifier; Kernel-P-Phase6 is the current route\n"),
        f"Follow {legacy_phase} compatibility cleanup for the active route migration\n",
        f"Use {legacy_phase} compatibility labels for the currently active route migration\n",
        f"{legacy_phase} is anything but the current route\n",
        f"{legacy_phase} remains our route compatibility label\n",
        f"Use {legacy_phase} as our route compatibility fixture\n",
        f"{legacy_phase} is the project phase compatibility value\n",
        f"{legacy_phase} is no substitute for the current route\n",
        (
            f"Do not use {legacy_phase} as the route. "
            f"{legacy_phase} remains our route compatibility label\n"
        ),
        (f"{legacy_phase} is not the current route and remains only a route compatibility label\n"),
        (
            f"We do not use {legacy_phase} as the route and retain it only "
            "as a compatibility identifier\n"
        ),
        f"Do not set the current phase to {legacy_phase}\n",
        f"Do not make {legacy_phase} the current route\n",
        f"Never promote {legacy_phase} to the active phase\n",
        (f"Do not replace Kernel-P-Phase6 with {legacy_phase} as the current route\n"),
        (f"Do not change the current phase from Kernel-P-Phase6 to {legacy_phase}\n"),
        f"Do not use {legacy_phase} for the active route\n",
        f"Make {legacy_phase} the route compatibility label\n",
        f"Promote {legacy_phase} to the phase compatibility fixture\n",
        f"Use {legacy_phase} for the route compatibility label\n",
        (f"Change the current phase compatibility value from Kernel-P-Phase6 to {legacy_phase}\n"),
        (f"Replace {legacy_phase} with Kernel-P-Phase6 as the current route\n"),
        (f"Change the current phase from {legacy_phase} to Kernel-P-Phase6\n"),
        (f"Switch the active route from {legacy_phase} to Kernel-P-Phase6\n"),
        (f"{legacy_phase} is not current because Kernel-P-Phase6 is the active route\n"),
        (f"{legacy_phase} is not the route because Kernel-P-Phase6 is the current route\n"),
        (f"{legacy_phase} remains historical while Kernel-P-Phase6 is the current route\n"),
        (f"{legacy_phase} is deprecated, Kernel-P-Phase6 is the current route\n"),
    ]

    for content in contents:
        entry = classify_legacy_content_reference(
            path="packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            content=content,
        )
        assert entry is not None
        assert entry.status == "compatibility_dependency"
        assert entry.route_language_diagnostic is False


def test_mixed_compatibility_language_is_reported_as_a_diagnostic() -> None:
    legacy_phase = "P4" + ".5"
    contents = [
        (
            f"{legacy_phase} is the current route. "
            f"{legacy_phase} route compatibility label is retained.\n"
        ),
        (f"Use {legacy_phase} as the route. The route compatibility fixture remains historical.\n"),
        (
            f"Do not use {legacy_phase} as a route compatibility label. "
            f"Use {legacy_phase} as the route.\n"
        ),
        f"{legacy_phase} is the current route, not a route compatibility label.\n",
        (
            f"{legacy_phase} remains our route compatibility label. "
            f"{legacy_phase} is the current route.\n"
        ),
        (
            f"{legacy_phase} is the current route and its "
            "route compatibility label remains historical.\n"
        ),
        (
            f"Do not use {legacy_phase} as the route compatibility fixture.\n"
            f"We adopted {legacy_phase} as the route.\n"
        ),
        f"{legacy_phase} is not historical and is the current route.\n",
        f"{legacy_phase} is not deprecated and remains the active phase.\n",
        f"{legacy_phase} is not the inactive route and is the current route.\n",
        f"{legacy_phase} is never merely a compatibility token and is our route.\n",
        (
            f"Do not use {legacy_phase} as a route compatibility label, "
            f"and use {legacy_phase} as the route.\n"
        ),
        (
            f"We never followed {legacy_phase} as a route compatibility fixture "
            f"and now adopt {legacy_phase} as the active route.\n"
        ),
        (f"{legacy_phase} is not a route compatibility label and is the current route.\n"),
        (f"{legacy_phase} remains a route compatibility label while it is the current route.\n"),
        f"{legacy_phase} is not historical while it remains the current route.\n",
        f"{legacy_phase} is not historical, it is the current route.\n",
        f"{legacy_phase} is not historical whereas it remains the current route.\n",
        f"{legacy_phase} is not historical although it remains the current route.\n",
        f"Make {legacy_phase} the current route.\n",
        f"Promote {legacy_phase} to the active phase.\n",
        (f"Replace Kernel-P-Phase6 with {legacy_phase} as the current route.\n"),
        (f"Change the current phase from Kernel-P-Phase6 to {legacy_phase}.\n"),
        f"Switch the active route from Kernel-P-Phase6 to {legacy_phase}.\n",
        f"Use {legacy_phase} for the active route.\n",
        (
            f"Change the current phase from {legacy_phase} to Kernel-P-Phase6, "
            f"then make {legacy_phase} the current route.\n"
        ),
        (
            "Kernel-P-Phase6 is the current route, "
            f"but promote {legacy_phase} to the active phase.\n"
        ),
    ]

    for content in contents:
        entry = classify_legacy_content_reference(
            path="packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
            content=content,
        )
        assert entry is not None
        assert entry.status == "compatibility_dependency"
        assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize("verb", ["uses", "used"])
def test_status_qualified_use_assignment_inflections_are_diagnostic(
    legacy_phase: str,
    verb: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=f"The project {verb} {legacy_phase} for the active route.\n",
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        "The project does not use {legacy_phase} for the active route.",
        "The project never uses {legacy_phase} for the active route.",
        "The project never used {legacy_phase} for the active route.",
    ],
)
def test_negated_status_qualified_use_inflections_remain_compatibility(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is False


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "negated_action",
    [
        "has not used",
        "have not used",
        "had not used",
        "hasn't used",
        "haven't used",
        "hadn't used",
    ],
)
def test_perfect_use_negation_remains_compatibility(
    legacy_phase: str,
    negated_action: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=f"The project {negated_action} {legacy_phase} for the active route.",
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"


@pytest.mark.parametrize(
    "statement",
    [
        "The project has not made {legacy_phase} the current route.",
        "The project has not promoted {legacy_phase} to the active phase.",
        ("The project has not replaced Kernel-P-Phase6 with {legacy_phase} as the current route."),
        "The project has not changed the current phase to {legacy_phase}.",
        "The project has not switched the active route to {legacy_phase}.",
        "The project has not used {legacy_phase} for the active route.",
        "The project has not set the current phase to {legacy_phase}.",
        "The project has not assigned the current route to {legacy_phase}.",
    ],
)
def test_perfect_negation_covers_shared_route_assignment_actions(statement: str) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase="P4" + ".5"),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"


@pytest.mark.parametrize(
    "statement",
    [
        "The project has made {legacy_phase} the current route.",
        "The project has promoted {legacy_phase} to the active phase.",
        ("The project has replaced Kernel-P-Phase6 with {legacy_phase} as the current route."),
        "The project has changed the current phase to {legacy_phase}.",
        "The project has switched the active route to {legacy_phase}.",
        "The project has used {legacy_phase} for the active route.",
        "The project has set the current phase to {legacy_phase}.",
        "The project has assigned the current route to {legacy_phase}.",
    ],
)
def test_affirmative_perfect_route_assignments_are_diagnostic(statement: str) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase="P4" + ".5"),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize(
    "statement",
    [
        (
            "The project has not used {legacy_phase} for the active route, "
            "but used {legacy_phase} for the current route."
        ),
        (
            "The project had not promoted {legacy_phase} to the active phase "
            "although it later promoted {legacy_phase} to the current phase."
        ),
        (
            "The project hasn't changed the current phase to {legacy_phase}; "
            "it changed the active route to {legacy_phase}."
        ),
    ],
)
def test_later_affirmative_assignment_remains_a_diagnostic(
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase="P4" + ".5"),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        "The project has not changed x yet it set the current route to {legacy_phase}.",
        "The project has not changed x yet it'll set the current route to {legacy_phase}.",
        "The project has not changed x yet set the current route to {legacy_phase}.",
        "The project did not switch x yet later assigned the active phase to {legacy_phase}.",
        "The project never changed x yet will set the current route to {legacy_phase}.",
        ("The project has not changed x although it assigned the active phase to {legacy_phase}."),
        "The project did not switch x while it set the current route to {legacy_phase}.",
        ("The project never changed x whereas it assigned the active route to {legacy_phase}."),
        "The project hasn't changed x though it set the current phase to {legacy_phase}.",
        ("The project had not changed x because it assigned the active route to {legacy_phase}."),
        "The project has not changed x, it set the current route to {legacy_phase}.",
        ("The project has not changed x, the project assigned the active phase to {legacy_phase}."),
        ("The project has not changed x and then it set the current route to {legacy_phase}."),
    ],
)
def test_reverse_assignment_predicate_boundary_is_diagnostic(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        ("The project changed x yet it has not set the current route to {legacy_phase}."),
        ("The project changed x although it hasn't assigned the active phase to {legacy_phase}."),
    ],
)
def test_reverse_assignment_negation_in_current_predicate_remains_compatibility(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is False


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        "The project has not set the canonical and current route to {legacy_phase}.",
        "The project has not assigned the legacy and active phase to {legacy_phase}.",
        "The project has not changed the proposed and accepted route to {legacy_phase}.",
        "The project has not switched the draft and current phase to {legacy_phase}.",
        "The project has not set the current and canonical route to {legacy_phase}.",
        "The project has not assigned the active and legacy phase to {legacy_phase}.",
    ],
)
def test_route_noun_coordination_does_not_rebind_negation(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is False


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        ("The project has not changed x and then it set the current route to {legacy_phase}."),
        ("The project did not switch x and it assigned the active phase to {legacy_phase}."),
        ("The project never changed x and later set the current route to {legacy_phase}."),
        (
            "The project hasn't changed x and the project assigned the active phase "
            "to {legacy_phase}."
        ),
    ],
)
def test_explicit_and_predicate_rebinding_is_diagnostic(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        ("The project has not changed x and it then set the current route to {legacy_phase}."),
        ("The project did not switch x and it later assigned the active phase to {legacy_phase}."),
        ("The project never changed x, it subsequently set the current route to {legacy_phase}."),
        (
            "The project hasn't changed x, the project now assigned the active route "
            "to {legacy_phase}."
        ),
        ("The project has not changed x and it has set the current route to {legacy_phase}."),
        ("The project did not switch x and it will assign the active phase to {legacy_phase}."),
        ("The project never changed x, it had set the current route to {legacy_phase}."),
        (
            "The project hasn't changed x, the project can assign the active route "
            "to {legacy_phase}."
        ),
        ("The project has not changed x and it has now set the current route to {legacy_phase}."),
        (
            "The project has not changed x and it has already set the current route "
            "to {legacy_phase}."
        ),
        ("The project has not changed x and it will have set the current route to {legacy_phase}."),
        (
            "The project did not switch x, it could have assigned the active phase "
            "to {legacy_phase}."
        ),
        ("The project never changed x and it may set the current route to {legacy_phase}."),
        ("The project hasn't changed x, it might assign the active route to {legacy_phase}."),
        ("The project has not changed x and it shall set the current route to {legacy_phase}."),
        ("The project has not changed x and it'll set the current route to {legacy_phase}."),
        (
            "The project did not switch x and it'll have assigned the active phase "
            "to {legacy_phase}."
        ),
        ("The project has not changed x and we'll set the current route to {legacy_phase}."),
        ("The project did not switch x, it'd have set the current route to {legacy_phase}."),
        ("The project never changed x, we'd have set the current route to {legacy_phase}."),
    ],
)
def test_rebound_predicate_prelude_is_diagnostic(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is True


@pytest.mark.parametrize("legacy_phase", ["P4" + ".5", "P6" + "K", "P4" + "5"])
@pytest.mark.parametrize(
    "statement",
    [
        ("The project changed x and then it has not set the current route to {legacy_phase}."),
        ("The project changed x and it hasn't assigned the active phase to {legacy_phase}."),
        ("The project changed x and it then has not set the current route to {legacy_phase}."),
        ("The project changed x and it has not yet set the current route to {legacy_phase}."),
        ("The project changed x and it hasn't yet assigned the active phase to {legacy_phase}."),
        (
            "The project changed x, the project later won't assign the active phase "
            "to {legacy_phase}."
        ),
        (
            "The project changed x, it could not subsequently set the current route "
            "to {legacy_phase}."
        ),
        ("The project changed x and it will not have set the current route to {legacy_phase}."),
        ("The project changed x, it couldn't have assigned the active phase to {legacy_phase}."),
        ("The project changed x and it may not set the current route to {legacy_phase}."),
        ("The project changed x, it might not assign the active phase to {legacy_phase}."),
        ("The project changed x and it will have not set the current route to {legacy_phase}."),
        ("The project changed x and it may not have yet set the current route to {legacy_phase}."),
        (
            "The project changed x and it mightn't have yet assigned the active phase "
            "to {legacy_phase}."
        ),
        ("The project changed x, it will not have yet set the current route to {legacy_phase}."),
        (
            "The project changed x, it could not have yet assigned the active phase "
            "to {legacy_phase}."
        ),
        ("The project changed x and it'll not set the current route to {legacy_phase}."),
        ("The project changed x and we'd not have assigned the active phase to {legacy_phase}."),
        ("The project changed x, it'd not set the current route to {legacy_phase}."),
        ("The project changed x and we'll not have yet set the current route to {legacy_phase}."),
    ],
)
def test_and_rebound_current_predicate_negation_remains_compatibility(
    legacy_phase: str,
    statement: str,
) -> None:
    entry = classify_legacy_content_reference(
        path="packages/zephyr-core/src/zephyr_core/tests/synthetic_route_probe.py",
        content=statement.format(legacy_phase=legacy_phase),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"
    assert entry.route_language_diagnostic is False


def test_kernel_p_current_route_statement_does_not_promote_legacy_compatibility() -> None:
    legacy_phase = "P4" + ".5"
    entry = classify_legacy_content_reference(
        path="packages/zephyr-ingest/src/zephyr_ingest/testing/p5_runtime_contract.py",
        content=(
            f"{legacy_phase} remains a compatibility identifier.\n"
            "Kernel-P-Phase6 is the current route authority.\n"
        ),
    )

    assert entry is not None
    assert entry.status == "compatibility_dependency"


def test_legacy_reference_fingerprint_changes_with_full_context() -> None:
    legacy_token = "ZEPHYR_P4" + "5_S3_BUCKET"

    first = legacy_reference_content_sha256(
        path="packages/example/compatibility.py",
        content=f'{legacy_token} = "alpha"\nlegacy route is not current\n',
    )
    second = legacy_reference_content_sha256(
        path="packages/example/compatibility.py",
        content=f'{legacy_token} = "alpha"\nlegacy route is current\n',
    )

    assert first != second


def test_authority_record_fingerprint_normalizes_only_its_recursive_digest() -> None:
    first = legacy_reference_content_sha256(
        path=KERNEL_P_ROUTE_DECLARATION_PATH,
        content=f"legacy_reference_inventory_sha256: {'a' * 64}\n",
    )
    second = legacy_reference_content_sha256(
        path=KERNEL_P_ROUTE_DECLARATION_PATH,
        content=f"legacy_reference_inventory_sha256: {'b' * 64}\n",
    )

    assert first == second


def test_authority_recorded_inventory_digests_are_independently_validated() -> None:
    content = "\n".join(
        (
            f"legacy_reference_inventory_sha256: {EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256}",
            f"  legacy_reference_inventory_sha256: {EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256}",
        )
    )

    values = recorded_legacy_reference_inventory_sha256_values(content)
    validate_recorded_legacy_reference_inventory_sha256(content)

    assert values == (
        EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256,
        EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256,
    )


def test_tampered_authority_recorded_inventory_digest_is_rejected() -> None:
    content = "\n".join(
        (
            f"legacy_reference_inventory_sha256: {'0' * 64}",
            f"  legacy_reference_inventory_sha256: {'0' * 64}",
        )
    )

    with pytest.raises(ValueError, match="inventory digest mismatch"):
        validate_recorded_legacy_reference_inventory_sha256(content)


@pytest.mark.parametrize("occurrence_count", [1, 3])
def test_authority_recorded_inventory_digest_count_is_closed(
    occurrence_count: int,
) -> None:
    line = f"legacy_reference_inventory_sha256: {EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256}"
    content = "\n".join(line for _ in range(occurrence_count))

    with pytest.raises(
        ValueError,
        match=(
            "inventory digest count drift: "
            f"expected {EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT}, "
            f"got {occurrence_count}"
        ),
    ):
        validate_recorded_legacy_reference_inventory_sha256(content)


def test_helper_fingerprint_normalizes_only_its_recursive_digest_constant() -> None:
    first = legacy_reference_content_sha256(
        path=KERNEL_P_MIG01_HELPER_PATH,
        content=(
            f'EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256: Final[str] = (\n    "{"a" * 64}"\n)\n'
        ),
    )
    second = legacy_reference_content_sha256(
        path=KERNEL_P_MIG01_HELPER_PATH,
        content=(
            f'EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256: Final[str] = (\n    "{"b" * 64}"\n)\n'
        ),
    )

    assert first == second


def test_ordinary_file_cannot_use_recursive_digest_normalization() -> None:
    first = legacy_reference_content_sha256(
        path="packages/example/compatibility.py",
        content=f"legacy_reference_inventory_sha256: {'a' * 64}\n",
    )
    second = legacy_reference_content_sha256(
        path="packages/example/compatibility.py",
        content=f"legacy_reference_inventory_sha256: {'b' * 64}\n",
    )

    assert first != second


def test_historical_node_collector_includes_test_class_methods(tmp_path: Path) -> None:
    test_path = "test_historical.py"
    (tmp_path / test_path).write_text(
        "\n".join(
            (
                "def test_top_level():",
                "    pass",
                "",
                "class TestCurrentGuard:",
                "    def test_class_method(self):",
                "        pass",
                "",
                "class ArbitraryName:",
                "    async def test_async_class_method(self):",
                "        pass",
            )
        ),
        encoding="utf-8",
    )

    assert collect_python_test_node_names(repo_root=tmp_path, path=test_path) == (
        "test_top_level",
        "TestCurrentGuard::test_class_method",
        "ArbitraryName::test_async_class_method",
    )


def test_new_unclassified_legacy_paths_fail_closed() -> None:
    assert classify_legacy_asset("tools/p6k_new_unknown_surface.py").status == "historical_only"
    assert classify_legacy_asset("new/p6k_unknown_surface.py").status == "blocking_debt"
    assert classify_legacy_asset("new/p45_unknown_surface.py").status == "blocking_debt"


def test_historical_report_audits_are_explicitly_opt_in() -> None:
    assert is_historical_audit_test_path(
        "packages/zephyr-ingest/src/zephyr_ingest/tests/test_p6k_pipe1.py"
    )
    assert is_historical_audit_test_path(
        "packages/zephyr-ingest/src/zephyr_ingest/tests/test_p45_closeout_audit.py"
    )
    assert not is_historical_audit_test_path(
        "packages/zephyr-ingest/src/zephyr_ingest/tests/test_p45_truth_matrix.py"
    )

    conftest = (_REPO_ROOT / "conftest.py").read_text(encoding="utf-8")
    assert "--include-legacy-audits" in conftest
    assert "is_historical_audit_test_path" in conftest


def test_governance_and_capability_maps_cover_mig01_boundaries() -> None:
    surfaces = {entry.surface for entry in GOVERNANCE_SURFACES}
    capabilities = {entry.capability for entry in CAPABILITY_COVERAGE}

    assert {
        "root_and_package_agents",
        "makefile_auth_targets",
        "pytest_auth_markers",
        "github_actions",
        "legacy_p6k_docs_validation_tools_tests",
        "legacy_p45_authenticity_substrate",
        "generated_and_temporary_outputs",
        "external_corpora",
    } <= surfaces
    assert {
        "phase1_local_runtime_spine",
        "phase2_uns_representative_runtime",
        "phase3_it_representative_runtime",
        "phase4_ingest_and_delivery",
        "phase5_document_intelligence",
        "retained_connector_contracts",
        "connector_authenticity",
        "legacy_p6k_audits",
    } <= capabilities


def test_current_route_metadata_and_auth_marker_names_are_unambiguous() -> None:
    agent_paths = [
        _REPO_ROOT / "AGENTS.md",
        _REPO_ROOT / "packages/zephyr-core/AGENTS.md",
        _REPO_ROOT / "packages/uns-stream/AGENTS.md",
        _REPO_ROOT / "packages/it-stream/AGENTS.md",
        _REPO_ROOT / "packages/zephyr-ingest/AGENTS.md",
    ]
    for path in agent_paths:
        content = path.read_text(encoding="utf-8")
        assert "Kernel-P-Phase6" in content
        assert "Kernel-P-Phase5 is current" not in content
        assert "final closeout is not yet accepted" not in content

    with (_REPO_ROOT / "pyproject.toml").open("rb") as handle:
        config = tomllib.load(handle)
    markers = config["tool"]["pytest"]["ini_options"]["markers"]
    assert not any(marker.startswith("p45:") for marker in markers)
    assert all("P4.5" not in marker for marker in markers)


def test_makefile_exposes_current_auth_targets_and_quarantines_historical_offline_proof() -> None:
    makefile = (_REPO_ROOT / "Makefile").read_text(encoding="utf-8")

    assert "auth-substrate-healthcheck:" in makefile
    assert "auth-test-local-real:" in makefile
    assert "auth-test-service-live:" in makefile
    assert "auth-test-recovery-drill:" in makefile
    assert "tools/kernel_p_phase6_mig01_inventory.py" in makefile
    assert "check-mig01-inventory:" in makefile
    assert "check: check-format lint typecheck check-tools check-mig01-inventory" in makefile
    assert "offline-proof:\n\t$(MAKE) check-tools\n\t$(MAKE) check-mig01-inventory" in makefile


def test_fixture_quarantine_and_generated_output_lifecycle_are_explicit() -> None:
    gitignore = (_REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    fixture_readme = (
        _REPO_ROOT / "packages/uns-stream/src/uns_stream/tests/fixtures/README.md"
    ).read_text(encoding="utf-8")

    assert ".codex_tmp_*/" in gitignore
    assert ".pytest_tmp_artifacts_*/" in gitignore
    assert "validation/**/_roundtrip_check/" in gitignore
    assert "local_only_unregistered_corpus" in fixture_readme
    assert "source URL, license, version, split, hashes, owner" in fixture_readme


def test_inventory_cli_check_is_read_only_and_passes() -> None:
    completed = subprocess.run(
        [
            "uv",
            "run",
            "--locked",
            "--no-sync",
            "python",
            "tools/kernel_p_phase6_mig01_inventory.py",
            "--check",
        ],
        cwd=_REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )

    assert "runtime_evidence_claimed: false" in completed.stdout


def test_active_auth_matrix_and_outputs_do_not_claim_p45_route_authority() -> None:
    matrix = json.loads(
        (_REPO_ROOT / "validation/p45_truth_matrix.json").read_text(encoding="utf-8")
    )
    active_paths = [
        _REPO_ROOT / "tools/p45_http_fixture_server.py",
        _REPO_ROOT / "tools/p45_s3_bootstrap.py",
        _REPO_ROOT / "tools/p5_1_final_release_pack.py",
    ]

    assert matrix["phase"] == "Kernel-P connector authenticity compatibility matrix"
    assert matrix["truth_state"]["phase_sync_branch"] == "master"
    assert matrix["truth_state"]["current_stage"] == (
        "Kernel-P-Phase6 connector revalidation pending"
    )
    for path in active_paths:
        content = path.read_text(encoding="utf-8")
        assert "Zephyr P4.5" not in content
        assert "P4.5 bounded local substrate" not in content

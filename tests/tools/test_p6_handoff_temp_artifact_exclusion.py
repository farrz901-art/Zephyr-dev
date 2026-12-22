from __future__ import annotations

from pathlib import Path

import pytest

from tools import (
    p6_commercial_contamination_scan,
    p6_forbidden_import_scan,
    p6_security_sensitive_path_scan,
)

pytestmark = [pytest.mark.contract]


def _repo_root() -> Path:
    current = Path(__file__).resolve()
    for candidate in current.parents:
        if (candidate / "docs/p6").exists() and (candidate / "pyproject.toml").exists():
            return candidate
    raise RuntimeError("Could not locate repository root")


def test_commercial_scan_skips_generated_temp_artifact_directories(tmp_path: Path) -> None:
    (tmp_path / ".pytest_tmp_artifacts" / "core").mkdir(parents=True)
    (tmp_path / ".pytest_tmp_artifacts" / "core" / "usage_record.json").write_text(
        '"license entitlement"\n"quota decision"\n',
        encoding="utf-8",
    )
    (tmp_path / ".codex_tmp_p6k_local" / "out").mkdir(parents=True)
    (tmp_path / ".codex_tmp_p6k_local" / "out" / "invoice.txt").write_text(
        "invoice\n",
        encoding="utf-8",
    )
    (tmp_path / "packages").mkdir()
    (tmp_path / "packages" / "safe.txt").write_text("safe public text\n", encoding="utf-8")

    report = p6_commercial_contamination_scan.scan_repo(
        root=tmp_path,
        denylist=p6_commercial_contamination_scan.load_denylist(
            _repo_root() / "docs/p6/commercial_contamination_denylist.json"
        ),
    )

    assert report["summary"]["blocker_count"] == 0
    assert all(not item["path"].startswith(".codex_tmp") for item in report["findings"])
    assert all(not item["path"].startswith(".pytest_tmp_artifacts") for item in report["findings"])


def test_forbidden_import_scan_skips_generated_temp_artifact_directories(tmp_path: Path) -> None:
    (tmp_path / ".pytest_tmp_artifacts" / "core").mkdir(parents=True)
    (tmp_path / ".pytest_tmp_artifacts" / "core" / "bad.py").write_text(
        "import forbidden_runtime\n",
        encoding="utf-8",
    )
    (tmp_path / ".codex_tmp_imports").mkdir()
    (tmp_path / ".codex_tmp_imports" / "bad.py").write_text(
        "from forbidden_runtime import value\n",
        encoding="utf-8",
    )
    (tmp_path / "packages" / "demo").mkdir(parents=True)
    (tmp_path / "packages" / "demo" / "safe.py").write_text("value = 1\n", encoding="utf-8")

    report = p6_forbidden_import_scan.scan_repo(
        root=tmp_path,
        rules=[
            {
                "id": "demo-forbidden-runtime",
                "source_scope": "demo",
                "source_paths": ["packages/**"],
                "forbidden_patterns": ["forbidden_runtime"],
                "severity": "blocker",
                "reason": "demo forbidden runtime import",
            }
        ],
    )

    assert report["summary"]["blocker_count"] == 0
    assert report["findings"] == []


def test_security_sensitive_scan_skips_generated_temp_artifact_directories(tmp_path: Path) -> None:
    (tmp_path / ".pytest_tmp_artifacts" / "core").mkdir(parents=True)
    (tmp_path / ".pytest_tmp_artifacts" / "core" / "secret.txt").write_text(
        "generated",
        encoding="utf-8",
    )
    (tmp_path / ".codex_tmp_security").mkdir()
    (tmp_path / ".codex_tmp_security" / "secret.txt").write_text("generated", encoding="utf-8")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "safe.md").write_text("safe\n", encoding="utf-8")

    report = p6_security_sensitive_path_scan.scan_repo(
        root=tmp_path,
        rules=[
            {
                "id": "demo-sensitive-generated",
                "path_patterns": [".pytest_tmp_artifacts/**", ".codex_tmp*/**"],
                "required_review": True,
                "allowed_in_zephyr_dev": "runtime_forbidden",
                "owner_hint": "repo-owner",
            }
        ],
    )

    assert report["summary"]["blocked_runtime_paths"] == 0
    assert report["findings"] == []

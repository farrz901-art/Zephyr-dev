from __future__ import annotations

import argparse
import json
import os
import subprocess
from pathlib import Path
from typing import cast

from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_runtime_profile import (
    P6Q01CloudRuntimeProfileValidationError,
    write_p6_q01_cloud_runtime_readiness_v1,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate the P6-Q01 Linux cloud runtime migration boundary.",
    )
    parser.add_argument(
        "--platform-id",
        required=True,
        choices=("huggingface_space_linux_amd64", "kaggle_notebook_linux_amd64"),
    )
    parser.add_argument("--runtime-image-sha256", required=True)
    return parser.parse_args()


def _git(repository_root: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=repository_root,
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode != 0:
        raise P6Q01CloudRuntimeProfileValidationError("git checkout identity cannot be read")
    return result.stdout.strip()


def main() -> int:
    args = _parse_args()
    environment = dict(os.environ)
    repository_value = environment.get("ZEPHYR_CLOUD_REPOSITORY_ROOT")
    output_value = environment.get("ZEPHYR_CLOUD_OUTPUT_ROOT")
    if not repository_value or not output_value:
        raise P6Q01CloudRuntimeProfileValidationError("cloud repository/output roots are required")
    repository_root = Path(repository_value)
    if _git(repository_root, "status", "--porcelain"):
        raise P6Q01CloudRuntimeProfileValidationError("cloud repository checkout must be clean")
    output_path = Path(output_value) / "cloud_runtime_readiness.json"
    written = write_p6_q01_cloud_runtime_readiness_v1(
        output_path,
        repository_revision=_git(repository_root, "rev-parse", "HEAD"),
        branch=_git(repository_root, "branch", "--show-current"),
        repository_clean=True,
        platform_id=cast("str", args.platform_id),
        runtime_image_sha256=cast("str", args.runtime_image_sha256),
        environment=environment,
    )
    print(
        json.dumps(
            {
                "execution_status": "blocked_pending_linux_adapter_runtime_identity",
                "execution_ready": False,
                "profile_valid": True,
                "readiness_artifact": written.name,
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

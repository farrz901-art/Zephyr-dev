from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import cast

from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_linux_runtime import (
    P6Q01CloudLinuxRuntimeExecutionError,
    P6Q01CloudLinuxRuntimeValidationError,
    revalidate_p6_q01_cloud_linux_output_v1,
    run_p6_q01_cloud_linux_runtime_v1,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Execute or revalidate the P6-Q01 closed Linux cloud runtime.",
    )
    subparsers = parser.add_subparsers(dest="operation", required=True)
    run = subparsers.add_parser("run", help="execute the bounded cloud OCR metrics lane")
    run.add_argument("--repetitions", type=int, default=3)
    run.add_argument("--timeout-ms", type=int, default=120_000)
    verify = subparsers.add_parser("verify", help="revalidate returned cloud evidence locally")
    verify.add_argument("--output-root", required=True, type=Path)
    return parser.parse_args()


def _git(repository_root: Path, *args: str) -> str:
    try:
        result = subprocess.run(
            ["git", *args],
            cwd=repository_root,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise P6Q01CloudLinuxRuntimeValidationError("git checkout identity cannot be read") from exc
    if result.returncode != 0:
        raise P6Q01CloudLinuxRuntimeValidationError("git checkout identity cannot be read")
    return result.stdout.strip()


def main() -> int:
    args = _parse_args()
    if args.operation == "verify":
        result = revalidate_p6_q01_cloud_linux_output_v1(cast("Path", args.output_root))
    else:
        environment = dict(os.environ)
        repository_value = environment.get("ZEPHYR_CLOUD_REPOSITORY_ROOT")
        if not repository_value:
            raise P6Q01CloudLinuxRuntimeValidationError("ZEPHYR_CLOUD_REPOSITORY_ROOT is required")
        repository_root = Path(repository_value)
        dirty = bool(_git(repository_root, "status", "--porcelain"))
        result = run_p6_q01_cloud_linux_runtime_v1(
            environment=environment,
            repository_revision=_git(repository_root, "rev-parse", "HEAD"),
            branch=_git(repository_root, "branch", "--show-current"),
            repository_clean=not dirty,
            repetitions=cast("int", args.repetitions),
            timeout_ms=cast("int", args.timeout_ms),
        )
    receipt = cast("dict[str, object]", result["receipt"])
    print(
        json.dumps(
            {
                "execution_status": receipt["execution_status"],
                "gate_id": receipt["gate_id"],
                "receipt_sha256": receipt["receipt_sha256"],
                "returned_evidence_valid": True,
            },
            sort_keys=True,
        )
    )
    return 0 if receipt["execution_status"] == "observed_runtime_pass" else 2


if __name__ == "__main__":
    try:
        exit_code = main()
    except (P6Q01CloudLinuxRuntimeExecutionError, P6Q01CloudLinuxRuntimeValidationError):
        sys.stderr.write("p6_q01_cloud_linux_runtime_rejected\n")
        exit_code = 2
    raise SystemExit(exit_code)

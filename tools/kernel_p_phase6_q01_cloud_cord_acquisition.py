from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_q01_cloud_cord_acquisition import (
    P6Q01CloudCordAcquisitionError,
    acquire_p6_q01_cloud_cord_v2,
    verify_p6_q01_cloud_cord_v2,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Acquire or verify the frozen P6-Q01 CORD selection on Linux cloud storage."
    )
    parser.add_argument("operation", choices=("acquire", "verify"))
    parser.add_argument("--runtime-root", required=True, type=Path)
    parser.add_argument("--timeout-seconds", default=300.0, type=float)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    if args.operation == "acquire":
        result = acquire_p6_q01_cloud_cord_v2(
            runtime_root=args.runtime_root,
            timeout_seconds=args.timeout_seconds,
        )
    else:
        result = verify_p6_q01_cloud_cord_v2(runtime_root=args.runtime_root)
    print(
        json.dumps(
            {
                "dataset_id": result["dataset_id"],
                "file_count": result["file_count"],
                "file_manifest_sha256": result["file_manifest_sha256"],
                "revision_or_release": result["revision_or_release"],
                "test_holdout_accessed": False,
                "verified": True,
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    try:
        exit_code = main()
    except P6Q01CloudCordAcquisitionError:
        sys.stderr.write("p6_q01_cloud_cord_acquisition_rejected\n")
        exit_code = 2
    raise SystemExit(exit_code)

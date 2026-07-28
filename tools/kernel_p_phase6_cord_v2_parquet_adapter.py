from __future__ import annotations

import argparse
import json
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    run_cord_v2_parquet_adapter_v1,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the locked external CORD v2 Parquet adapter and write a hash-only "
            "P6-Q01 case manifest."
        )
    )
    parser.add_argument("--corpus-root", type=Path, required=True)
    parser.add_argument("--external-runtime-root", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--operation",
        choices=("development_inventory",),
        default="development_inventory",
    )
    parser.add_argument("--calibration-limit", type=int, default=100)
    parser.add_argument("--candidate-limit", type=int, default=100)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=args.corpus_root,
        external_runtime_root=args.external_runtime_root,
        work_root=args.work_root,
        operation=args.operation,
        calibration_limit=args.calibration_limit,
        candidate_limit=args.candidate_limit,
    )
    output = args.output
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() or output.is_symlink():
        raise SystemExit("adapter output already exists")
    temporary = output.with_suffix(f"{output.suffix}.tmp")
    if temporary.exists() or temporary.is_symlink():
        raise SystemExit("adapter output staging path already exists")
    encoded = (
        json.dumps(manifest, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    try:
        temporary.write_bytes(encoded)
        temporary.replace(output)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    summary = {
        "adapter_manifest_sha256": manifest["adapter_manifest_sha256"],
        "candidate_count": manifest["candidate_count"],
        "operation": manifest["operation"],
        "output_name": output.name,
        "test_holdout_accessed": manifest["test_holdout_accessed"],
    }
    print(json.dumps(summary, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

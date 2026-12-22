from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import cast

from zephyr_ingest.testing.kernel_p_phase6_ocr_provider_baseline import (
    write_p6_q01_provider_baseline_report_v1,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the development-only P6-Q01 PP-OCRv5 provider baseline.",
    )
    parser.add_argument("--corpus-root", required=True, type=Path)
    parser.add_argument("--adapter-runtime-root", required=True, type=Path)
    parser.add_argument("--work-root", required=True, type=Path)
    parser.add_argument("--model-root", required=True, type=Path)
    parser.add_argument("--temp-root", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--calibration-limit", type=int, default=1)
    parser.add_argument("--candidate-limit", type=int, default=1)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--timeout-ms", type=int, default=120_000)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    output = write_p6_q01_provider_baseline_report_v1(
        cast("Path", args.output),
        corpus_root=cast("Path", args.corpus_root),
        external_runtime_root=cast("Path", args.adapter_runtime_root),
        work_root=cast("Path", args.work_root),
        model_root=cast("Path", args.model_root),
        temp_root=cast("Path", args.temp_root),
        calibration_limit=cast("int", args.calibration_limit),
        candidate_limit=cast("int", args.candidate_limit),
        repetitions=cast("int", args.repetitions),
        timeout_ms=cast("int", args.timeout_ms),
    )
    print(json.dumps({"ok": True, "report": output.name}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

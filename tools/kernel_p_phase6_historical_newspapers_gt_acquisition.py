from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_acquisition import (
    HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
    acquire_historical_newspapers_gt_v1,
    download_historical_newspapers_archives_v1,
    inspect_historical_newspapers_pairs_v1,
    load_historical_newspapers_gt_source_binding_v1,
    verify_historical_newspapers_archives_v1,
    verify_historical_newspapers_promoted_dataset_v1,
)

_DEFAULT_QUARANTINE: Final[Path] = Path(
    r"D:\Zephyr_Runtime-P\benchmarks\quarantine\historical-newspapers-gt\1.0"
)
_DEFAULT_DESTINATION: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0"
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Acquire the pinned CC0 Historical Newspapers OCR ground truth."
    )
    parser.add_argument(
        "action",
        choices=("validate", "download", "inspect", "acquire", "verify"),
    )
    parser.add_argument(
        "--registry",
        type=Path,
        default=HISTORICAL_NEWSPAPERS_GT_DEFAULT_SOURCE_BINDING_PATH,
    )
    parser.add_argument(
        "--quarantine",
        type=Path,
        default=_DEFAULT_QUARANTINE,
    )
    parser.add_argument(
        "--destination",
        type=Path,
        default=_DEFAULT_DESTINATION,
    )
    parser.add_argument("--timeout-seconds", type=float, default=300.0)
    return parser


def main() -> int:
    args = _parser().parse_args()
    binding = load_historical_newspapers_gt_source_binding_v1(args.registry.resolve())
    if args.action == "validate":
        result: object = {
            "dataset_id": binding.dataset.dataset_id,
            "expected_page_count": binding.expected_page_count,
            "license_spdx": binding.dataset.license_spdx,
            "valid": True,
        }
    elif args.action == "download":
        result = download_historical_newspapers_archives_v1(
            binding,
            quarantine=args.quarantine,
            timeout_seconds=args.timeout_seconds,
        )
    elif args.action == "inspect":
        verify_historical_newspapers_archives_v1(binding, quarantine=args.quarantine)
        pairs = inspect_historical_newspapers_pairs_v1(binding, quarantine=args.quarantine)
        result = {
            "dataset_id": binding.dataset.dataset_id,
            "page_count": len(pairs),
            "pair_ids": [pair.pair_id for pair in pairs],
        }
    elif args.action == "acquire":
        acquired = acquire_historical_newspapers_gt_v1(
            binding,
            quarantine=args.quarantine,
            destination=args.destination,
        )
        result = {
            "dataset_id": binding.dataset.dataset_id,
            "destination": str(acquired.destination),
            "page_count": acquired.page_count,
        }
    else:
        result = verify_historical_newspapers_promoted_dataset_v1(
            binding, destination=args.destination
        )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

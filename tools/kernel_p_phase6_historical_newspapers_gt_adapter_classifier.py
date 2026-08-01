from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_adapter_classifier import (
    load_historical_newspapers_gt_adapter_classifier_policy_v2,
    run_historical_newspapers_gt_adapter_classifier_v2,
    verify_historical_newspapers_gt_adapter_classifier_manifest_v2,
    write_historical_newspapers_gt_adapter_classifier_manifest_v2,
)

_DEFAULT_SOURCE_ROOT: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0"
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Build or verify provider-independent Historical Newspapers OCR "
            "adapter/classifier evidence."
        )
    )
    parser.add_argument("action", choices=("validate", "run", "write", "verify"))
    parser.add_argument("--source-root", type=Path, default=_DEFAULT_SOURCE_ROOT)
    parser.add_argument("--output", type=Path)
    return parser


def _summary(manifest: dict[str, object]) -> dict[str, object]:
    return {
        "case_count": manifest["case_count"],
        "case_set_sha256": manifest["case_set_sha256"],
        "classifications": manifest["classifications"],
        "dataset_id": manifest["dataset_id"],
        "manifest_sha256": manifest["manifest_sha256"],
        "page_truth_summary": manifest["page_truth_summary"],
        "role_assignment": manifest["role_assignment"],
        "verified": True,
    }


def main() -> int:
    parser = _parser()
    args = parser.parse_args()
    policy = load_historical_newspapers_gt_adapter_classifier_policy_v2()
    if args.action == "validate":
        result: object = {
            "expected_page_count": policy.expected_page_count,
            "policy_sha256": policy.policy_sha256,
            "valid": True,
        }
    elif args.action == "run":
        result = _summary(
            run_historical_newspapers_gt_adapter_classifier_v2(
                source_root=args.source_root,
            )
        )
    else:
        if args.output is None:
            parser.error("--output is required for write and verify")
        if args.action == "write":
            manifest = write_historical_newspapers_gt_adapter_classifier_manifest_v2(
                source_root=args.source_root,
                output_path=args.output,
            )
        else:
            manifest = verify_historical_newspapers_gt_adapter_classifier_manifest_v2(
                source_root=args.source_root,
                manifest_path=args.output,
            )
        result = _summary(manifest)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

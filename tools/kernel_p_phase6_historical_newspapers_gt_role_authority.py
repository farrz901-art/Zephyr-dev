from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_role_authority import (
    load_historical_newspapers_role_authority_decision_v1,
    run_historical_newspapers_role_authority_decision_v1,
    verify_historical_newspapers_role_authority_decision_v1,
)

_DEFAULT_SOURCE_ROOT: Final[Path] = Path(
    r"E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0"
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate the fail-closed Historical Newspapers role-authority decision."
    )
    parser.add_argument("action", choices=("validate", "run", "verify"))
    parser.add_argument("--source-root", type=Path, default=_DEFAULT_SOURCE_ROOT)
    return parser


def _summary(decision: dict[str, object]) -> dict[str, object]:
    return {
        "dataset_id": decision["dataset_id"],
        "decision": decision["decision"],
        "decision_sha256": decision["decision_sha256"],
        "role_authority": decision["role_authority"],
        "verified": True,
    }


def main() -> int:
    args = _parser().parse_args()
    if args.action == "validate":
        decision = load_historical_newspapers_role_authority_decision_v1()
    elif args.action == "run":
        decision = run_historical_newspapers_role_authority_decision_v1(
            source_root=args.source_root
        )
    else:
        decision = verify_historical_newspapers_role_authority_decision_v1(
            source_root=args.source_root
        )
    print(json.dumps(_summary(decision), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

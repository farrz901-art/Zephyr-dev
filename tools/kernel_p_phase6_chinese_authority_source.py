from __future__ import annotations

import argparse
import json

from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    load_chinese_authority_source_policy_v1,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate the Phase6 Chinese authority-source policy."
    )
    parser.add_argument("action", choices=("validate",))
    return parser


def main() -> int:
    _parser().parse_args()
    policy = load_chinese_authority_source_policy_v1()
    print(
        json.dumps(
            {
                "authority_status": policy["authority_status"],
                "gate_id": policy["gate_id"],
                "policy_id": policy["policy_id"],
                "policy_sha256": policy["policy_sha256"],
                "validated": True,
            },
            ensure_ascii=True,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

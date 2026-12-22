from __future__ import annotations

import argparse
import json
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_mig01 import build_inventory_report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Inventory legacy p6k/P4.5 assets without treating reports as runtime evidence."
        )
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root containing the Git worktree.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the exhaustive machine-readable inventory.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the pinned path set and classification counts.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = build_inventory_report(args.repo_root.resolve())
    if args.json:
        print(json.dumps(report, ensure_ascii=True, indent=2, sort_keys=True))
    else:
        status_counts = report["status_counts"]
        print("Kernel-P-Phase6 MIG01 legacy asset inventory")
        print(f"legacy_path_count: {report['legacy_path_count']}")
        print(f"legacy_path_set_sha256: {report['legacy_path_set_sha256']}")
        print(f"status_counts: {json.dumps(status_counts, sort_keys=True)}")
        print(f"legacy_reference_path_count: {report['legacy_reference_path_count']}")
        print(f"legacy_reference_inventory_sha256: {report['legacy_reference_inventory_sha256']}")
        print(
            "legacy_reference_status_counts: "
            f"{json.dumps(report['legacy_reference_status_counts'], sort_keys=True)}"
        )
        print(f"route_declaration_count: {report['route_declaration_count']}")
        print(f"route_declaration_path: {report['route_declaration_path']}")
        print(f"route_declaration_current_route: {report['route_declaration_current_route']}")
        print(
            "route_declaration_legacy_reference_disposition: "
            f"{report['route_declaration_legacy_reference_disposition']}"
        )
        print(
            "recorded_legacy_reference_inventory_sha256_count: "
            f"{report['recorded_legacy_reference_inventory_sha256_count']}"
        )
        print(
            "recorded_legacy_reference_inventory_sha256_matches: "
            f"{str(report['recorded_legacy_reference_inventory_sha256_matches']).lower()}"
        )
        print(f"historical_test_disposition_count: {len(report['historical_test_dispositions'])}")
        print(f"historical_test_node_count: {report['historical_test_node_count']}")
        print(f"historical_test_node_set_sha256: {report['historical_test_node_set_sha256']}")
        print("runtime_evidence_claimed: false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import argparse
import json
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    Data01ValidationError,
    acquire_dataset,
    build_acquisition_plan,
    default_runtime_root,
    load_data01_registry,
    verify_huggingface_upstream,
    write_runtime_registry_snapshot,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate or execute the governed Kernel-P-Phase6 DATA01 acquisition plan."
    )
    parser.add_argument(
        "--registry",
        type=Path,
        default=DATA01_DEFAULT_REGISTRY_PATH,
        help="Pinned repository corpus registry.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the registry without network or external runtime writes.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the acquisition plan as deterministic JSON.",
    )
    parser.add_argument(
        "--verify-upstream",
        action="store_true",
        help="Verify pinned Hugging Face metadata against declared file manifests.",
    )
    parser.add_argument(
        "--write-runtime-registry",
        action="store_true",
        help="Copy the validated registry to the external runtime registry directory.",
    )
    parser.add_argument(
        "--acquire",
        metavar="DATASET_ID",
        help="Acquire one authorized pinned Hugging Face dataset selection.",
    )
    parser.add_argument(
        "--runtime-root",
        type=Path,
        help=(
            "External benchmark root; defaults to ZEPHYR_BENCHMARK_ROOT "
            "or E:\\Zephyr_Runtime\\benchmarks."
        ),
    )
    parser.add_argument(
        "--acknowledge-restricted-research",
        action="store_true",
        help="Acknowledge non-commercial, non-public research-only terms for a restricted corpus.",
    )
    return parser


def _runtime_root(args: argparse.Namespace) -> Path:
    configured = args.runtime_root
    if isinstance(configured, Path):
        return configured
    return default_runtime_root()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        registry_path = args.registry.resolve()
        registry = load_data01_registry(registry_path)
        plan = build_acquisition_plan(
            registry,
            acknowledge_restricted_research=args.acknowledge_restricted_research,
        )
        upstream_results: dict[str, object] = {}
        if args.verify_upstream:
            for dataset in registry.datasets:
                if dataset.manifest_source.kind != "huggingface_revision":
                    upstream_results[dataset.dataset_id] = {
                        "status": "blocked",
                        "reason": "; ".join(dataset.preflight_blockers),
                    }
                    continue
                files = verify_huggingface_upstream(dataset)
                upstream_results[dataset.dataset_id] = {
                    "status": "verified",
                    "file_count": len(files),
                    "expected_size_bytes": sum(item.size for item in files),
                    "file_manifest_sha256": dataset.file_manifest_sha256,
                }
        runtime_registry_path: str | None = None
        if args.write_runtime_registry:
            runtime_registry_path = str(
                write_runtime_registry_snapshot(
                    registry_path,
                    runtime_root=_runtime_root(args),
                )
            )
        acquired_path: str | None = None
        if isinstance(args.acquire, str):
            dataset = registry.by_id(args.acquire)
            acquired_path = str(
                acquire_dataset(
                    dataset,
                    runtime_root=_runtime_root(args),
                    acknowledge_restricted_research=args.acknowledge_restricted_research,
                )
            )
    except Data01ValidationError as exc:
        print(f"DATA01 validation failed: {exc}")
        return 2

    output = {
        **plan,
        "upstream_verification": upstream_results,
        "runtime_registry_path": runtime_registry_path,
        "acquired_path": acquired_path,
    }
    if args.json:
        print(json.dumps(output, ensure_ascii=True, indent=2, sort_keys=True))
    else:
        print("Kernel-P-Phase6 DATA01 registry valid")
        print(f"dataset_count: {len(registry.datasets)}")
        print(
            "status_counts: "
            + json.dumps(
                {
                    status: sum(
                        dataset.acquisition_status == status for dataset in registry.datasets
                    )
                    for status in sorted(
                        {dataset.acquisition_status for dataset in registry.datasets}
                    )
                },
                sort_keys=True,
            )
        )
        print("network_used: " + str(bool(args.verify_upstream or args.acquire)).lower())
        external_runtime_written = bool(runtime_registry_path or acquired_path)
        print("external_runtime_written: " + str(external_runtime_written).lower())
        print("dataset_acquisition_complete_claimed: false")
        print("benchmark_quality_authority_claimed: false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

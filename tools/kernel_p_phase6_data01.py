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
    rotate_runtime_registry_snapshot,
    validate_omnidocbench_terms_acknowledgement_v1,
    verify_acquired_dataset_v1,
    verify_huggingface_upstream,
    verify_omnidocbench_terms_upstream_v1,
    write_runtime_registry_snapshot,
)
from zephyr_ingest.testing.kernel_p_phase6_doclaynet_acquisition import (
    bootstrap_doclaynet_checksum_candidate_v1,
    observe_doclaynet_upstream_v1,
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
    action = parser.add_mutually_exclusive_group()
    action.add_argument(
        "--check",
        action="store_true",
        help="Validate the registry without network or external runtime writes.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the acquisition plan as deterministic JSON.",
    )
    action.add_argument(
        "--verify-upstream",
        action="store_true",
        help="Verify pinned Hugging Face metadata against declared file manifests.",
    )
    action.add_argument(
        "--verify-omnidocbench-terms",
        action="store_true",
        help=(
            "Verify the pinned OmniDocBench terms bytes and revision metadata without "
            "acknowledging terms or downloading corpus files."
        ),
    )
    action.add_argument(
        "--write-runtime-registry",
        action="store_true",
        help="Copy the validated registry to the external runtime registry directory.",
    )
    action.add_argument(
        "--rotate-runtime-registry-from-sha256",
        metavar="SHA256",
        help=(
            "Atomically replace a drifted external runtime registry only when its current SHA256 "
            "matches this expected value; preserve the old bytes in registry/history."
        ),
    )
    action.add_argument(
        "--acquire",
        metavar="DATASET_ID",
        help="Acquire one authorized checksum-pinned dataset selection.",
    )
    parser.add_argument(
        "--resume-acquisition",
        action="store_true",
        help=(
            "Explicitly resume exactly one validated PubTables-1M acquisition staging directory; "
            "valid only with --acquire pubtables1m."
        ),
    )
    action.add_argument(
        "--verify-acquired",
        metavar="DATASET_ID",
        help="Revalidate one promoted external-runtime dataset without network access.",
    )
    action.add_argument(
        "--observe-doclaynet",
        action="store_true",
        help="Observe the current first-party DocLayNet multipart object identity without writing.",
    )
    action.add_argument(
        "--bootstrap-doclaynet-checksum",
        action="store_true",
        help=(
            "Download the pinned DocLayNet multipart object into quarantine and compute a "
            "locally reproducible checksum candidate."
        ),
    )
    parser.add_argument(
        "--doclaynet-download-workers",
        type=int,
        default=8,
        help="Bounded worker count for DocLayNet checksum bootstrap (1-32; default: 8).",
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
        metavar="TERMS_DECISION_SHA256",
        help=(
            "Acknowledge the exact OmniDocBench non-commercial, non-public research-only "
            "terms decision; valid only with --acquire omnidocbench."
        ),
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
        if args.resume_acquisition and not isinstance(args.acquire, str):
            raise Data01ValidationError("--resume-acquisition requires --acquire DATASET_ID")
        restricted_terms_decision_sha256: str | None = None
        if isinstance(args.acknowledge_restricted_research, str):
            if args.acquire != "omnidocbench" and args.verify_acquired != "omnidocbench":
                raise Data01ValidationError(
                    "OmniDocBench terms acknowledgement is valid only with "
                    "--acquire omnidocbench or --verify-acquired omnidocbench"
                )
            validate_omnidocbench_terms_acknowledgement_v1(args.acknowledge_restricted_research)
            restricted_terms_decision_sha256 = args.acknowledge_restricted_research
        registry_path = args.registry.resolve()
        registry = load_data01_registry(registry_path)
        plan = build_acquisition_plan(
            registry,
            restricted_terms_decision_sha256=restricted_terms_decision_sha256,
        )
        upstream_results: dict[str, object] = {}
        omnidocbench_terms_verification: dict[str, object] | None = None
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
        if args.verify_omnidocbench_terms:
            omnidocbench_terms_verification = verify_omnidocbench_terms_upstream_v1()
        runtime_registry_path: str | None = None
        if isinstance(args.rotate_runtime_registry_from_sha256, str):
            runtime_registry_path = str(
                rotate_runtime_registry_snapshot(
                    registry_path,
                    runtime_root=_runtime_root(args),
                    expected_existing_sha256=args.rotate_runtime_registry_from_sha256,
                )
            )
        elif args.write_runtime_registry:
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
                    restricted_terms_decision_sha256=restricted_terms_decision_sha256,
                    resume_acquisition=args.resume_acquisition,
                )
            )
        acquired_verification: dict[str, object] | None = None
        if isinstance(args.verify_acquired, str):
            dataset = registry.by_id(args.verify_acquired)
            acquired_verification = verify_acquired_dataset_v1(
                dataset,
                runtime_root=_runtime_root(args),
                restricted_terms_decision_sha256=restricted_terms_decision_sha256,
            )
        doclaynet_observation: dict[str, object] | None = None
        if args.observe_doclaynet:
            doclaynet = registry.by_id("doclaynet")
            doclaynet_observation = observe_doclaynet_upstream_v1(doclaynet).to_payload()
        doclaynet_checksum_candidate: dict[str, object] | None = None
        if args.bootstrap_doclaynet_checksum:
            doclaynet = registry.by_id("doclaynet")
            candidate = bootstrap_doclaynet_checksum_candidate_v1(
                doclaynet,
                runtime_root=_runtime_root(args),
                max_workers=args.doclaynet_download_workers,
            )
            doclaynet_checksum_candidate = {
                "archive_path": str(candidate.archive_path),
                "archive_sha256": candidate.archive_sha256,
                "archive_size": candidate.archive_size,
                "manifest_path": str(candidate.manifest_path),
                "recomputed_source_etag": candidate.recomputed_source_etag,
            }
    except Data01ValidationError as exc:
        print(f"DATA01 validation failed: {exc}")
        return 2

    output = {
        **plan,
        "upstream_verification": upstream_results,
        "omnidocbench_terms_verification": omnidocbench_terms_verification,
        "runtime_registry_path": runtime_registry_path,
        "acquired_path": acquired_path,
        "acquired_verification": acquired_verification,
        "doclaynet_observation": doclaynet_observation,
        "doclaynet_checksum_candidate": doclaynet_checksum_candidate,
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
        network_used = bool(
            args.verify_upstream
            or args.verify_omnidocbench_terms
            or args.acquire
            or args.observe_doclaynet
            or args.bootstrap_doclaynet_checksum
        )
        print("network_used: " + str(network_used).lower())
        external_runtime_written = bool(
            runtime_registry_path or acquired_path or doclaynet_checksum_candidate
        )
        print("external_runtime_written: " + str(external_runtime_written).lower())
        print("dataset_acquisition_complete_claimed: false")
        print("benchmark_quality_authority_claimed: false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

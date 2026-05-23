from __future__ import annotations

from pathlib import Path

from it_stream.artifacts import dump_it_artifacts
from zephyr_core import PartitionResult
from zephyr_core.contracts.v1.run_meta import RunProvenanceV1


def dump_it_stream_artifacts(
    *,
    out_dir: Path,
    result: PartitionResult,
    pipeline_version: str,
    run_provenance: RunProvenanceV1 | None,
) -> None:
    dump_it_artifacts(
        out_dir=out_dir,
        result=result,
        pipeline_version=pipeline_version,
        run_provenance=run_provenance,
    )

from __future__ import annotations

from importlib import import_module
from pathlib import Path
from typing import Protocol, cast

from zephyr_core import PartitionResult
from zephyr_core.contracts.v1.run_meta import RunProvenanceV1


class _ItArtifactAdapter(Protocol):
    def dump_it_stream_artifacts(
        self,
        *,
        out_dir: Path,
        result: PartitionResult,
        pipeline_version: str,
        run_provenance: RunProvenanceV1 | None,
    ) -> None: ...


def dump_flow_specific_artifacts(
    *,
    out_dir: Path,
    result: PartitionResult,
    pipeline_version: str,
    run_provenance: RunProvenanceV1 | None,
) -> None:
    if result.engine.name != "it-stream":
        return

    adapter = cast(
        _ItArtifactAdapter,
        import_module("it_stream.artifact_adapter"),
    )
    adapter.dump_it_stream_artifacts(
        out_dir=out_dir,
        result=result,
        pipeline_version=pipeline_version,
        run_provenance=run_provenance,
    )

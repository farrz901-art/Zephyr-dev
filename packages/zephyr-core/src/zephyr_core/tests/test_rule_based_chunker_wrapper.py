from __future__ import annotations

from pathlib import Path

import pytest

from uns_stream.chunking import rule_based as uns_chunker
from zephyr_core.contracts.v2 import rule_based_chunker as core_chunker

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_core_chunker_wrapper_reexports_uns_runtime() -> None:
    assert core_chunker.run_rule_based_chunker_v1.__module__ == core_chunker.__name__
    assert core_chunker.default_chunking_config_v1.__module__ == core_chunker.__name__
    assert core_chunker.read_chunk_manifest_v1.__module__ == core_chunker.__name__
    assert core_chunker.read_chunks_jsonl_v1.__module__ == core_chunker.__name__
    assert uns_chunker.run_rule_based_chunker_v1.__module__ == "uns_stream.chunking.rule_based"


def test_core_chunker_wrapper_source_is_wrapper_only() -> None:
    wrapper_source = Path(core_chunker.__file__).read_text(encoding="utf-8")
    runtime_forward = (
        "from uns_stream.chunking.rule_based import run_rule_based_chunker_v1 as runtime_impl"
    )
    config_forward = (
        "from uns_stream.chunking.rule_based import default_chunking_config_v1 as runtime_impl"
    )

    assert runtime_forward in wrapper_source
    assert config_forward in wrapper_source
    assert "_normalize_units" not in wrapper_source
    assert "_by_character_chunks" not in wrapper_source
    assert "_by_page_chunks" not in wrapper_source
    assert "_by_title_chunks" not in wrapper_source
    assert "_atomic_write_text" not in wrapper_source


def test_core_wrapper_does_not_claim_other_module_runtimes() -> None:
    assert not hasattr(core_chunker, "run_embedder_v1")
    assert not hasattr(core_chunker, "run_vector_stager_v1")

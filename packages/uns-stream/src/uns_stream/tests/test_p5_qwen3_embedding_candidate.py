from __future__ import annotations

import hashlib
import inspect
import math
from pathlib import Path

import pytest

from uns_stream import qwen3_embedding_candidate as candidate_mod
from uns_stream.qwen3_embedding_candidate import (
    DeterministicQwen3EmbeddingProvider,
    LocalQwen3EmbeddingProvider,
    Qwen3EmbeddingCandidateValidationError,
    Qwen3EmbeddingInput,
    Qwen3EmbeddingInvocationRequest,
    Qwen3EmbeddingInvocationResult,
    Qwen3EmbeddingLimits,
    default_qwen3_embedding_limits_v1,
    sha256_qwen3_embedding_model_tree_v1,
    validate_qwen3_embedding_invocation_request_v1,
    validate_qwen3_embedding_invocation_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _request(*, text: str = "Zephyr embedding candidate") -> Qwen3EmbeddingInvocationRequest:
    return Qwen3EmbeddingInvocationRequest(
        items=(
            Qwen3EmbeddingInput(
                source_ref="source:document/demo",
                chunk_id="chunk_v1_demo",
                chunk_index=0,
                text=text,
                text_sha256=_sha256_text(text),
                source_element_ids=("element_v1_demo",),
            ),
        )
    )


def test_deterministic_fixture_proves_contract_and_repeatability() -> None:
    provider = DeterministicQwen3EmbeddingProvider()

    first = provider.invoke(_request())
    second = provider.invoke(_request())

    assert first == second
    assert len(first.vectors) == 1
    assert first.vectors[0]["dimensions"] == 1024
    norm = math.sqrt(sum(value * value for value in first.vectors[0]["values"]))
    assert math.isclose(norm, 1.0, rel_tol=0.0, abs_tol=1e-4)
    validate_qwen3_embedding_invocation_result_v1(request=_request(), result=first)


@pytest.mark.parametrize(
    "invocation_request",
    [
        Qwen3EmbeddingInvocationRequest(items=()),
        Qwen3EmbeddingInvocationRequest(items=_request().items, dimensions=512),
        Qwen3EmbeddingInvocationRequest(items=_request().items, normalize=False),
        Qwen3EmbeddingInvocationRequest(
            items=(
                Qwen3EmbeddingInput(
                    source_ref="source:document/demo",
                    chunk_id="chunk_v1_demo",
                    chunk_index=1,
                    text="text",
                    text_sha256=_sha256_text("text"),
                    source_element_ids=("element_v1_demo",),
                ),
            )
        ),
    ],
)
def test_request_contract_rejects_unbounded_or_misaligned_inputs(
    invocation_request: Qwen3EmbeddingInvocationRequest,
) -> None:
    with pytest.raises(Qwen3EmbeddingCandidateValidationError):
        validate_qwen3_embedding_invocation_request_v1(invocation_request)


def test_request_contract_enforces_batch_and_text_caps() -> None:
    text = "x" * 17
    request = _request(text=text)
    limits = Qwen3EmbeddingLimits(
        max_items=1,
        max_chars_per_item=16,
        max_total_chars=16,
        max_total_bytes=64,
    )

    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="text is invalid"):
        validate_qwen3_embedding_invocation_request_v1(request, limits=limits)


def test_result_tamper_is_rejected() -> None:
    request = _request()
    valid = DeterministicQwen3EmbeddingProvider().invoke(request)
    tampered = Qwen3EmbeddingInvocationResult(
        vectors=valid.vectors,
        input_sha256="0" * 64,
        runtime_profile=valid.runtime_profile,
    )

    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="input hash"):
        validate_qwen3_embedding_invocation_result_v1(request=request, result=tampered)


def test_local_provider_rejects_network_download_and_gpu_authority(tmp_path: Path) -> None:
    provider = LocalQwen3EmbeddingProvider(
        runtime_python=tmp_path / "python",
        model_root=tmp_path / "model",
        temp_root=tmp_path,
        model_revision="revision",
        expected_model_tree_sha256="0" * 64,
        expected_sentence_transformers_version="1.0",
        expected_transformers_version="1.0",
        expected_torch_version="1.0",
        allow_network=True,
    )

    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="authority"):
        provider.invoke(_request())


def test_model_tree_hash_is_stable_and_content_sensitive(tmp_path: Path) -> None:
    model_root = tmp_path / "model"
    model_root.mkdir()
    config_path = model_root / "config.json"
    config_path.write_text("{}", encoding="utf-8")
    limits = default_qwen3_embedding_limits_v1()

    first = sha256_qwen3_embedding_model_tree_v1(
        model_root,
        max_entries=limits.max_model_tree_entries,
        max_bytes=limits.max_model_tree_bytes,
    )
    second = sha256_qwen3_embedding_model_tree_v1(
        model_root,
        max_entries=limits.max_model_tree_entries,
        max_bytes=limits.max_model_tree_bytes,
    )
    config_path.write_text('{"changed":true}', encoding="utf-8")
    changed = sha256_qwen3_embedding_model_tree_v1(
        model_root,
        max_entries=limits.max_model_tree_entries,
        max_bytes=limits.max_model_tree_bytes,
    )

    assert first == second
    assert changed != first


def test_worker_installs_network_guard_before_runtime_site_and_model_imports() -> None:
    worker_path = (
        Path(candidate_mod.__file__).parent / "_internal" / "qwen3_embedding_candidate_worker.py"
    )
    source = worker_path.read_text(encoding="utf-8")
    main_source = source[source.index("def _main()") :]

    assert main_source.index("sys.addaudithook") < main_source.index(
        "_activate_runtime_site_after_guard"
    )
    assert main_source.index("_activate_runtime_site_after_guard") < main_source.index("_run_model")
    assert "local_files_only=True" in source
    assert "trust_remote_code=False" in source
    assert 'device="cpu"' in source


def test_candidate_source_has_no_network_or_vector_runtime_dependencies() -> None:
    source = inspect.getsource(candidate_mod)
    for forbidden in (
        "urllib",
        "requests",
        "httpx",
        "boto3",
        "weaviate",
        "qdrant",
        "pinecone",
        "chromadb",
    ):
        assert forbidden not in source

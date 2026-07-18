from __future__ import annotations

import hashlib
import inspect
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, cast

import pytest

from uns_stream import qwen3_embedding_candidate as candidate_mod
from uns_stream._internal import qwen3_embedding_candidate_worker as worker_mod
from uns_stream.qwen3_embedding_candidate import (
    QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
    QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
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


class _WorkerRunModel(Protocol):
    def __call__(
        self,
        model_root: Path,
        request: Mapping[str, object],
        *,
        distribution_record_sha256s: Mapping[str, str],
    ) -> dict[str, object]: ...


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
        external_runtime_root=tmp_path,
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


def test_local_provider_rejects_nonapproved_model_identity(tmp_path: Path) -> None:
    provider = LocalQwen3EmbeddingProvider(
        external_runtime_root=tmp_path,
        runtime_python=tmp_path / "python",
        model_root=tmp_path / "model",
        temp_root=tmp_path,
        model_revision="operator-self-asserted",
    )

    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="code-approved"):
        provider.invoke(_request())


def test_local_provider_rejects_runtime_path_outside_external_root(tmp_path: Path) -> None:
    external_root = tmp_path / "external-runtime"
    external_root.mkdir()
    outside_python = tmp_path / "outside-python.exe"
    outside_python.write_bytes(b"not-approved")
    provider = LocalQwen3EmbeddingProvider(
        external_runtime_root=external_root,
        runtime_python=outside_python,
        model_root=external_root / "model",
        temp_root=external_root,
    )

    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="runtime Python is invalid"):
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
    assert "_validate_runtime_python_identity" in main_source
    assert "_validate_distribution_integrity" in main_source


def test_worker_reports_cuda_availability_without_claiming_gpu_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Cuda:
        def is_available(self) -> bool:
            return True

    class _Torch:
        cuda = _Cuda()

    class _Array:
        def tolist(self) -> list[list[float]]:
            return [[1.0] + [0.0] * 1023]

    class _Model:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def encode(self, texts: list[str], **kwargs: object) -> _Array:
            del texts, kwargs
            return _Array()

    class _SentenceTransformers:
        SentenceTransformer = _Model

    def _import_module(name: str) -> object:
        return _SentenceTransformers if name == "sentence_transformers" else _Torch()

    monkeypatch.setattr(worker_mod.importlib, "import_module", _import_module)

    def _version(name: str) -> str:
        del name
        return "approved"

    monkeypatch.setattr(worker_mod.importlib.metadata, "version", _version)
    run_model = cast("_WorkerRunModel", getattr(worker_mod, "_run_model"))
    result = run_model(
        Path("."),
        {
            "items": [{"text": "bounded text"}],
            "input_sha256": "0" * 64,
            "model_id": "Qwen/Qwen3-Embedding-0.6B",
            "model_revision": QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
            "model_tree_sha256": QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
        },
        distribution_record_sha256s={
            "sentence-transformers": (QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256),
            "transformers": QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
            "torch": QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
        },
    )
    profile = result["runtime_profile"]

    assert isinstance(profile, dict)
    assert profile["cuda_available"] is True
    assert profile["execution_device"] == "cpu"
    assert profile["gpu_used"] is False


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

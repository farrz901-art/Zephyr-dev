from __future__ import annotations

import hashlib
import inspect
import json
import math
import time
from base64 import urlsafe_b64encode
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Protocol, cast

import pytest

from uns_stream import qwen3_embedding_candidate as candidate_mod
from uns_stream._internal import qwen3_embedding_candidate_worker as worker_mod
from uns_stream.qwen3_embedding_candidate import (
    QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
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
        distribution_count: int,
        distribution_inventory_sha256: str,
    ) -> dict[str, object]: ...


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _wheel_record_hash(value: bytes) -> str:
    encoded = urlsafe_b64encode(hashlib.sha256(value).digest()).rstrip(b"=").decode("ascii")
    return f"sha256={encoded}"


def _write_demo_distribution(site_packages: Path) -> tuple[str, str]:
    package_path = site_packages / "demo" / "__init__.py"
    metadata_path = site_packages / "demo-1.0.dist-info" / "METADATA"
    record_path = site_packages / "demo-1.0.dist-info" / "RECORD"
    package_path.parent.mkdir(parents=True)
    metadata_path.parent.mkdir()
    package_bytes = b"VALUE = 1\n"
    metadata_bytes = b"Metadata-Version: 2.1\nName: demo\nVersion: 1.0\n"
    package_path.write_bytes(package_bytes)
    metadata_path.write_bytes(metadata_bytes)
    record_path.write_text(
        "\n".join(
            (
                f"demo/__init__.py,{_wheel_record_hash(package_bytes)},{len(package_bytes)}",
                (
                    "demo-1.0.dist-info/METADATA,"
                    f"{_wheel_record_hash(metadata_bytes)},{len(metadata_bytes)}"
                ),
                "demo-1.0.dist-info/RECORD,,",
                "",
            )
        ),
        encoding="utf-8",
    )
    record_sha256 = hashlib.sha256(record_path.read_bytes()).hexdigest()
    inventory_sha256 = _sha256_text(f"demo\x001.0\x00{record_sha256}")
    return record_sha256, inventory_sha256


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


def test_worker_validates_full_closure_before_explicit_package_activation() -> None:
    worker_path = (
        Path(candidate_mod.__file__).parent / "_internal" / "qwen3_embedding_candidate_worker.py"
    )
    source = worker_path.read_text(encoding="utf-8")
    main_source = source[source.index("def _main()") :]

    assert main_source.index("sys.addaudithook") < main_source.index("_assert_pre_site_isolation")
    assert main_source.index("_validate_distribution_integrity") < main_source.index(
        "_activate_verified_site_packages"
    )
    assert main_source.index("_activate_verified_site_packages") < main_source.index("_run_model")
    assert "site.main()" not in source
    assert "local_files_only=True" in source
    assert "trust_remote_code=False" in source
    assert 'device="cpu"' in source
    assert "_validate_runtime_python_identity" in main_source
    assert "_validate_distribution_integrity" in main_source
    assert '"-B"' in inspect.getsource(candidate_mod.LocalQwen3EmbeddingProvider.invoke)


def test_worker_reports_observed_cpu_device_without_claiming_gpu_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Cuda:
        def is_available(self) -> bool:
            return False

    class _Torch:
        cuda = _Cuda()

    class _Array:
        def tolist(self) -> list[list[float]]:
            return [[1.0] + [0.0] * 1023]

    class _Model:
        device = "cpu"

        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def parameters(self) -> tuple[object, ...]:
            parameter = type("Parameter", (), {"device": "cpu"})()
            return (parameter,)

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
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "")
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
        distribution_count=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
        distribution_inventory_sha256=(QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256),
    )
    profile = result["runtime_profile"]

    assert isinstance(profile, dict)
    assert profile["cuda_available"] is False
    assert profile["execution_device"] == "cpu"
    assert profile["observed_model_device"] == "cpu"
    assert profile["observed_parameter_devices"] == ["cpu"]
    assert profile["gpu_visibility_blocked"] is True
    assert profile["gpu_used"] is False


def test_worker_rejects_model_that_ignores_cpu_device_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Cuda:
        def is_available(self) -> bool:
            return False

    class _Torch:
        cuda = _Cuda()

    class _Array:
        def tolist(self) -> list[list[float]]:
            return [[1.0] + [0.0] * 1023]

    class _Model:
        device = "cuda:0"

        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def parameters(self) -> tuple[object, ...]:
            parameter = type("Parameter", (), {"device": "cuda:0"})()
            return (parameter,)

        def encode(self, texts: list[str], **kwargs: object) -> _Array:
            del texts, kwargs
            return _Array()

    class _SentenceTransformers:
        SentenceTransformer = _Model

    def _import_module(name: str) -> object:
        return _SentenceTransformers if name == "sentence_transformers" else _Torch()

    def _version(_name: str) -> str:
        return "approved"

    monkeypatch.setattr(
        worker_mod.importlib,
        "import_module",
        _import_module,
    )
    monkeypatch.setattr(worker_mod.importlib.metadata, "version", _version)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "")
    run_model = cast("_WorkerRunModel", getattr(worker_mod, "_run_model"))

    with pytest.raises(RuntimeError, match="not executing on CPU"):
        run_model(
            Path("."),
            {
                "items": [{"text": "bounded text"}],
                "input_sha256": "0" * 64,
                "model_id": "Qwen/Qwen3-Embedding-0.6B",
                "model_revision": QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
                "model_tree_sha256": QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
            },
            distribution_record_sha256s={
                "sentence-transformers": (
                    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
                ),
                "transformers": QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
                "torch": QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
            },
            distribution_count=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
            distribution_inventory_sha256=(QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256),
        )


def test_worker_validates_transitive_distribution_and_exact_file_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    venv_root = tmp_path / "venv"
    site_packages = venv_root / "Lib" / "site-packages"
    record_sha256, inventory_sha256 = _write_demo_distribution(site_packages)
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTIONS", {"demo": ("1.0", record_sha256)})
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTION_COUNT", 1)
    monkeypatch.setattr(
        worker_mod,
        "_APPROVED_DISTRIBUTION_INVENTORY_SHA256",
        inventory_sha256,
    )
    validate = cast(
        "Callable[..., tuple[dict[str, str], int, str]]",
        getattr(worker_mod, "_validate_distribution_integrity"),
    )
    request: dict[str, object] = {
        "distribution_count": 1,
        "distribution_inventory_sha256": inventory_sha256,
        "demo_version": "1.0",
        "demo_record_sha256": record_sha256,
    }

    records, count, observed_inventory = validate(
        request,
        venv_root=venv_root,
        site_packages=site_packages,
    )

    assert records == {"demo": record_sha256}
    assert count == 1
    assert observed_inventory == inventory_sha256
    (site_packages / "demo" / "__init__.py").write_text("VALUE = 2\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="distribution file is invalid"):
        validate(request, venv_root=venv_root, site_packages=site_packages)


@pytest.mark.parametrize("unregistered_name", ["unregistered.py", "activate.pth", "cached.pyc"])
def test_worker_rejects_unregistered_or_preimport_executable_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unregistered_name: str,
) -> None:
    venv_root = tmp_path / "venv"
    site_packages = venv_root / "Lib" / "site-packages"
    record_sha256, inventory_sha256 = _write_demo_distribution(site_packages)
    (site_packages / unregistered_name).write_bytes(b"untrusted")
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTIONS", {"demo": ("1.0", record_sha256)})
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTION_COUNT", 1)
    monkeypatch.setattr(
        worker_mod,
        "_APPROVED_DISTRIBUTION_INVENTORY_SHA256",
        inventory_sha256,
    )
    validate = cast(
        "Callable[..., tuple[dict[str, str], int, str]]",
        getattr(worker_mod, "_validate_distribution_integrity"),
    )

    with pytest.raises(RuntimeError, match="package (?:tree|file inventory)"):
        validate(
            {
                "distribution_count": 1,
                "distribution_inventory_sha256": inventory_sha256,
                "demo_version": "1.0",
                "demo_record_sha256": record_sha256,
            },
            venv_root=venv_root,
            site_packages=site_packages,
        )


def test_parent_validates_base_runtime_manifest_before_worker_launch(tmp_path: Path) -> None:
    external_root = tmp_path / "external"
    base_root = external_root / "base"
    venv_root = external_root / "venv"
    runtime_python = venv_root / "Scripts" / "python.exe"
    base_file = base_root / "Lib" / "json.py"
    base_file.parent.mkdir(parents=True)
    runtime_python.parent.mkdir(parents=True)
    runtime_python.write_bytes(b"launcher")
    base_file.write_bytes(b"trusted stdlib")
    pyvenv_config = venv_root / "pyvenv.cfg"
    pyvenv_config.write_text(f"home = {base_root}\n", encoding="utf-8")
    manifest = {
        "schema_version": 1,
        "python_version": candidate_mod.QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
        "files": [
            {
                "path": "Lib/json.py",
                "sha256": hashlib.sha256(base_file.read_bytes()).hexdigest(),
                "size_bytes": base_file.stat().st_size,
            }
        ],
    }
    manifest_path = venv_root / candidate_mod.QWEN3_EMBEDDING_BASE_RUNTIME_MANIFEST_FILENAME
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    validate = cast(
        "Callable[..., Path]",
        getattr(candidate_mod, "_validate_base_runtime_trust_chain"),
    )
    expected_manifest_sha256 = hashlib.sha256(manifest_path.read_bytes()).hexdigest()

    assert (
        validate(
            runtime_python=runtime_python,
            external_runtime_root=external_root,
            expected_pyvenv_config_sha256=hashlib.sha256(pyvenv_config.read_bytes()).hexdigest(),
            expected_manifest_sha256=expected_manifest_sha256,
            deadline_monotonic=time.monotonic() + 10,
        )
        == base_root
    )
    base_file.write_bytes(b"tampered stdlib")
    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="file integrity"):
        validate(
            runtime_python=runtime_python,
            external_runtime_root=external_root,
            expected_pyvenv_config_sha256=hashlib.sha256(pyvenv_config.read_bytes()).hexdigest(),
            expected_manifest_sha256=expected_manifest_sha256,
            deadline_monotonic=time.monotonic() + 10,
        )


def test_hf02_approved_runtime_closure_identities_are_fixed() -> None:
    assert QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256 == (
        "b7f5fe124a0fd2e5968bb7a7e30acbd8060ae452055a5338cd88f6a0999f57bd"
    )
    assert QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT == 30
    assert QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256 == (
        "f35db23e0324d4f02ce335ccdedbee7fa47c29caee1f04c16755e24bcf266be1"
    )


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

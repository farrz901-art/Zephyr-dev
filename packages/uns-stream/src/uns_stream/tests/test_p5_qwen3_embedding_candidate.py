from __future__ import annotations

import ast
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
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
    QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
    QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
    QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME,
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
        distribution_inventory: tuple[tuple[str, str, str], ...],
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


def _worker_inventory() -> tuple[tuple[str, str, str], ...]:
    return tuple(
        (identity.name, identity.version, identity.record_sha256)
        for identity in QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY
    )


def _file_integrity(root: Path) -> dict[Path, tuple[int, str]]:
    return {
        path.resolve(): (path.stat().st_size, hashlib.sha256(path.read_bytes()).hexdigest())
        for path in root.rglob("*")
        if path.is_file()
    }


def _write_venv_runtime_manifest(venv_root: Path) -> tuple[Path, str]:
    manifest_path = venv_root / QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME
    files = [
        path
        for path in sorted(venv_root.rglob("*"), key=lambda item: item.as_posix())
        if path.is_file() and path != manifest_path
    ]
    payload = {
        "schema_version": 1,
        "python_version": candidate_mod.QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
        "files": [
            {
                "path": path.relative_to(venv_root).as_posix(),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "size_bytes": path.stat().st_size,
            }
            for path in files
        ],
    }
    manifest_path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    return manifest_path, hashlib.sha256(manifest_path.read_bytes()).hexdigest()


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


def _approved_runtime_profile() -> candidate_mod.Qwen3EmbeddingRuntimeProfile:
    return candidate_mod.Qwen3EmbeddingRuntimeProfile(
        provider_version="1",
        python_version=candidate_mod.QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
        runtime_python_sha256=candidate_mod.QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
        sentence_transformers_version=(
            candidate_mod.QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
        ),
        sentence_transformers_record_sha256=(
            QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
        ),
        transformers_version=candidate_mod.QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
        transformers_record_sha256=QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
        torch_version=candidate_mod.QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
        torch_record_sha256=QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
        base_runtime_manifest_sha256=QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
        base_runtime_integrity_verified=True,
        venv_runtime_manifest_sha256=QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
        venv_runtime_integrity_verified=True,
        distribution_count=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
        distribution_inventory=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY,
        distribution_inventory_sha256=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
        distribution_integrity_verified=True,
        network_guard_installed_before_site=True,
        python_network_guard_operational=True,
        site_activation_disabled=True,
        pth_files_absent=True,
        third_party_bytecode_absent=True,
        bytecode_writes_disabled=True,
        execution_device="cpu",
        observed_model_device="cpu",
        observed_parameter_devices=("cpu",),
        gpu_visibility_blocked=True,
        gpu_used=False,
        cuda_available=False,
        model_id=candidate_mod.QWEN3_EMBEDDING_MODEL_ID,
        model_revision=QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
        model_tree_sha256=QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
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
    assert main_source.index("_validate_venv_runtime_integrity") < main_source.index(
        "_validate_distribution_integrity"
    )
    assert main_source.index("_activate_verified_site_packages") < main_source.index("_run_model")
    assert "site.main()" not in source
    assert "local_files_only=True" in source
    assert "trust_remote_code=False" in source
    assert 'device="cpu"' in source
    assert "_validate_runtime_python_identity" in main_source
    assert "_validate_distribution_integrity" in main_source
    assert '"-B"' in inspect.getsource(candidate_mod.LocalQwen3EmbeddingProvider.invoke)


def test_parent_revalidates_complete_venv_after_worker_execution() -> None:
    source = inspect.getsource(candidate_mod.LocalQwen3EmbeddingProvider.invoke)
    first_validation = source.index("_validate_venv_runtime_trust_chain")
    worker_launch = source.index("_launch_worker")
    result_decode = source.index("_invocation_result_from_worker")
    second_validation = source.index(
        "_validate_venv_runtime_trust_chain",
        first_validation + 1,
    )

    assert first_validation < worker_launch < result_decode < second_validation
    assert source.count("_validate_venv_runtime_trust_chain") == 2


def test_parent_rejects_persistent_venv_drift_after_worker_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    external_root = tmp_path / "external"
    runtime_python = external_root / "venv" / "Scripts" / "python.exe"
    model_root = external_root / "model"
    temp_root = external_root / "temp"
    base_root = external_root / "base"
    runtime_python.parent.mkdir(parents=True)
    runtime_python.write_bytes(b"launcher")
    model_root.mkdir(parents=True)
    temp_root.mkdir()
    base_root.mkdir()
    fixture = DeterministicQwen3EmbeddingProvider().invoke(_request())
    approved_result = Qwen3EmbeddingInvocationResult(
        vectors=fixture.vectors,
        input_sha256=fixture.input_sha256,
        runtime_profile=_approved_runtime_profile(),
    )

    def _sha256_file(path: Path) -> str:
        if path.resolve() == runtime_python.resolve():
            return candidate_mod.QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def _validate_model_root(*_args: object, **_kwargs: object) -> Path:
        return model_root

    def _model_tree_hash(*_args: object, **_kwargs: object) -> str:
        return QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256

    def _validate_base_runtime(**_kwargs: object) -> Path:
        return base_root

    def _read_json(*_args: object, **_kwargs: object) -> object:
        return {}

    def _decode_result(_value: object) -> Qwen3EmbeddingInvocationResult:
        return approved_result

    class _Process:
        returncode = 0

        def communicate(self, *, timeout: float) -> tuple[bytes, bytes]:
            del timeout
            return b"", b""

    def _launch_worker(*, command: tuple[str, ...], env: Mapping[str, str], cwd: Path) -> _Process:
        del command, env
        (cwd / "output.json").write_text("{}", encoding="utf-8")
        return _Process()

    venv_validations = 0

    def _validate_venv(**_kwargs: object) -> Path:
        nonlocal venv_validations
        venv_validations += 1
        if venv_validations == 2:
            raise Qwen3EmbeddingCandidateValidationError("persistent package drift")
        return runtime_python.parent.parent

    monkeypatch.setattr(candidate_mod, "_sha256_file", _sha256_file)
    monkeypatch.setattr(candidate_mod, "_validate_model_root", _validate_model_root)
    monkeypatch.setattr(
        candidate_mod,
        "sha256_qwen3_embedding_model_tree_v1",
        _model_tree_hash,
    )
    monkeypatch.setattr(candidate_mod, "_validate_base_runtime_trust_chain", _validate_base_runtime)
    monkeypatch.setattr(candidate_mod, "_validate_venv_runtime_trust_chain", _validate_venv)
    monkeypatch.setattr(candidate_mod, "_launch_worker", _launch_worker)
    monkeypatch.setattr(candidate_mod, "_read_bounded_json", _read_json)
    monkeypatch.setattr(candidate_mod, "_invocation_result_from_worker", _decode_result)
    provider = LocalQwen3EmbeddingProvider(
        external_runtime_root=external_root,
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
    )

    with pytest.raises(
        candidate_mod.Qwen3EmbeddingCandidateExecutionError,
        match="virtual environment changed",
    ):
        provider.invoke(_request())

    assert venv_validations == 2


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
        distribution_inventory=_worker_inventory(),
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
            distribution_inventory=_worker_inventory(),
            distribution_inventory_sha256=(QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256),
        )


def test_worker_validates_transitive_distribution_and_exact_file_closure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    venv_root = tmp_path / "venv"
    site_packages = venv_root / "Lib" / "site-packages"
    record_sha256, inventory_sha256 = _write_demo_distribution(site_packages)
    approved_inventory = (("demo", "1.0", record_sha256),)
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTION_INVENTORY", approved_inventory)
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
        "distribution_inventory": [
            {"name": "demo", "version": "1.0", "record_sha256": record_sha256}
        ],
        "distribution_inventory_sha256": inventory_sha256,
    }
    venv_integrity = _file_integrity(venv_root)

    records, count, observed_inventory = validate(
        request,
        venv_root=venv_root,
        site_packages=site_packages,
        venv_integrity=venv_integrity,
    )

    assert records == {"demo": record_sha256}
    assert count == 1
    assert observed_inventory == inventory_sha256
    (site_packages / "demo" / "__init__.py").write_text("VALUE = 2\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="distribution file is invalid"):
        validate(
            request,
            venv_root=venv_root,
            site_packages=site_packages,
            venv_integrity=venv_integrity,
        )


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
    approved_inventory = (("demo", "1.0", record_sha256),)
    monkeypatch.setattr(worker_mod, "_APPROVED_DISTRIBUTION_INVENTORY", approved_inventory)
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
                "distribution_inventory": [
                    {"name": "demo", "version": "1.0", "record_sha256": record_sha256}
                ],
                "distribution_inventory_sha256": inventory_sha256,
            },
            venv_root=venv_root,
            site_packages=site_packages,
            venv_integrity=_file_integrity(venv_root),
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


@pytest.mark.parametrize("injected_path", ["Scripts/rogue.dll", "rogue.exe"])
def test_parent_rejects_unregistered_files_anywhere_in_venv(
    tmp_path: Path,
    injected_path: str,
) -> None:
    external_root = tmp_path / "external"
    venv_root = external_root / "venv"
    runtime_python = venv_root / "Scripts" / "python.exe"
    runtime_python.parent.mkdir(parents=True)
    runtime_python.write_bytes(b"approved launcher")
    (venv_root / "pyvenv.cfg").write_text("home = approved-base\n", encoding="utf-8")
    _manifest_path, manifest_sha256 = _write_venv_runtime_manifest(venv_root)
    validate = cast(
        "Callable[..., Path]",
        getattr(candidate_mod, "_validate_venv_runtime_trust_chain"),
    )

    assert (
        validate(
            runtime_python=runtime_python,
            external_runtime_root=external_root,
            expected_manifest_sha256=manifest_sha256,
            limits=default_qwen3_embedding_limits_v1(),
            deadline_monotonic=time.monotonic() + 10,
        )
        == venv_root
    )
    injected = venv_root / injected_path
    injected.parent.mkdir(parents=True, exist_ok=True)
    injected.write_bytes(b"unregistered executable content")
    with pytest.raises(Qwen3EmbeddingCandidateValidationError, match="file inventory"):
        validate(
            runtime_python=runtime_python,
            external_runtime_root=external_root,
            expected_manifest_sha256=manifest_sha256,
            limits=default_qwen3_embedding_limits_v1(),
            deadline_monotonic=time.monotonic() + 10,
        )


def test_worker_venv_manifest_binds_all_executable_paths(tmp_path: Path) -> None:
    venv_root = tmp_path / "venv"
    runtime_python = venv_root / "Scripts" / "python.exe"
    runtime_python.parent.mkdir(parents=True)
    runtime_python.write_bytes(b"launcher")
    _manifest_path, _manifest_sha256 = _write_venv_runtime_manifest(venv_root)
    validate = cast(
        "Callable[..., dict[Path, tuple[int, str]]]",
        getattr(worker_mod, "_validate_venv_runtime_integrity"),
    )
    request: dict[str, object] = {
        "max_venv_tree_entries": 50,
        "max_venv_tree_bytes": 1024 * 1024,
    }

    verified = validate(request, venv_root=venv_root)

    assert runtime_python.resolve() in verified
    (venv_root / "Scripts" / "rogue.dll").write_bytes(b"rogue")
    with pytest.raises(RuntimeError, match="file inventory"):
        validate(request, venv_root=venv_root)


def test_worker_path_excludes_venv_scripts_and_uses_verified_base_runtime(
    tmp_path: Path,
) -> None:
    base_runtime_root = tmp_path / "base"
    base_runtime_root.mkdir()
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    environment = cast(
        "Callable[..., dict[str, str]]",
        getattr(candidate_mod, "_worker_environment"),
    )(work_dir, base_runtime_root=base_runtime_root)

    assert environment["PATH"] in {
        str(base_runtime_root),
        str(base_runtime_root / "bin"),
    }
    assert "Scripts" not in environment["PATH"]


def test_hf03_approved_runtime_closure_identities_are_fixed_and_auditable() -> None:
    assert QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256 == (
        "b7f5fe124a0fd2e5968bb7a7e30acbd8060ae452055a5338cd88f6a0999f57bd"
    )
    assert QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT == 30
    assert len(QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY) == 30
    assert tuple(identity.name for identity in QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY) == (
        "certifi",
        "charset-normalizer",
        "colorama",
        "filelock",
        "fsspec",
        "huggingface-hub",
        "idna",
        "jinja2",
        "joblib",
        "markupsafe",
        "mpmath",
        "narwhals",
        "networkx",
        "numpy",
        "packaging",
        "pyyaml",
        "regex",
        "requests",
        "safetensors",
        "scikit-learn",
        "scipy",
        "sentence-transformers",
        "sympy",
        "threadpoolctl",
        "tokenizers",
        "torch",
        "tqdm",
        "transformers",
        "typing-extensions",
        "urllib3",
    )
    assert QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256 == (
        "f35db23e0324d4f02ce335ccdedbee7fa47c29caee1f04c16755e24bcf266be1"
    )
    inventory_text = "\n".join(
        "\0".join((identity.name, identity.version, identity.record_sha256))
        for identity in QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY
    )
    assert _sha256_text(inventory_text) == (QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256)
    assert QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256 == (
        "423bc65ca29f289f9e4a17682669567980d5a627f2a244144a2c9e3e1190f645"
    )


def _assert_parent_worker_trust_anchors_remain_identical() -> None:
    candidate_globals: Mapping[str, object] = vars(candidate_mod)
    worker_globals: Mapping[str, object] = vars(worker_mod)
    shared_anchors = {
        "_PROVIDER_VERSION": candidate_globals["_QWEN3_EMBEDDING_PROVIDER_VERSION"],
        "_PROVIDER_PROFILE": candidate_mod.QWEN3_EMBEDDING_PROVIDER_PROFILE,
        "_MODEL_ID": candidate_mod.QWEN3_EMBEDDING_MODEL_ID,
        "_DIMENSIONS": candidate_mod.QWEN3_EMBEDDING_DIMENSIONS,
        "_APPROVED_MODEL_REVISION": candidate_mod.QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
        "_APPROVED_MODEL_TREE_SHA256": candidate_mod.QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
        "_APPROVED_PYTHON_VERSION": candidate_mod.QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
        "_APPROVED_RUNTIME_PYTHON_SHA256": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256
        ),
        "_APPROVED_PYVENV_CONFIG_SHA256": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256
        ),
        "_BASE_RUNTIME_MANIFEST_FILENAME": (
            candidate_mod.QWEN3_EMBEDDING_BASE_RUNTIME_MANIFEST_FILENAME
        ),
        "_APPROVED_BASE_RUNTIME_MANIFEST_SHA256": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
        ),
        "_VENV_RUNTIME_MANIFEST_FILENAME": (
            candidate_mod.QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME
        ),
        "_APPROVED_VENV_RUNTIME_MANIFEST_SHA256": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
        ),
        "_APPROVED_DISTRIBUTION_COUNT": (candidate_mod.QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT),
        "_APPROVED_DISTRIBUTION_INVENTORY_SHA256": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
        ),
    }

    assert {name: worker_globals[name] for name in shared_anchors} == shared_anchors
    assert worker_globals["_APPROVED_DISTRIBUTION_INVENTORY"] == _worker_inventory()
    assert worker_globals["_APPROVED_DISTRIBUTIONS"] == {
        name: (version, record_sha256) for name, version, record_sha256 in _worker_inventory()
    }
    worker_distributions = cast(
        "Mapping[str, tuple[str, str]]", worker_globals["_APPROVED_DISTRIBUTIONS"]
    )
    critical_parent_distributions = {
        "sentence-transformers": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION,
            candidate_mod.QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256,
        ),
        "transformers": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
            candidate_mod.QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
        ),
        "torch": (
            candidate_mod.QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
            candidate_mod.QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
        ),
    }
    assert {
        name: worker_distributions[name] for name in critical_parent_distributions
    } == critical_parent_distributions


def test_hf05_parent_and_worker_trust_anchors_remain_identical() -> None:
    _assert_parent_worker_trust_anchors_remain_identical()


@pytest.mark.parametrize(
    ("module", "attribute", "drifted_value"),
    [
        (worker_mod, "_PROVIDER_VERSION", "drifted-worker-version"),
        (
            candidate_mod,
            "QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION",
            "drifted-parent-version",
        ),
    ],
)
def test_hf05_one_sided_trust_anchor_drift_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
    module: object,
    attribute: str,
    drifted_value: str,
) -> None:
    monkeypatch.setattr(module, attribute, drifted_value)

    with pytest.raises(AssertionError):
        _assert_parent_worker_trust_anchors_remain_identical()


def test_candidate_source_has_no_network_or_vector_runtime_dependencies() -> None:
    source = inspect.getsource(candidate_mod)
    parsed = ast.parse(source)
    imported_roots = {
        alias.name.split(".", 1)[0]
        for node in ast.walk(parsed)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imported_roots.update(
        node.module.split(".", 1)[0]
        for node in ast.walk(parsed)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    )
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
        assert forbidden not in imported_roots

"""Bounded offline Qwen3 embedding candidate for Kernel-P Phase5 P5-G07."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import signal
import subprocess
import tempfile
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Protocol, TypeGuard, cast

from zephyr_core.contracts.v2.embedding_contracts import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddingVectorV1,
    validate_embedding_vector_v1,
)

QWEN3_EMBEDDING_PROVIDER_ID: Final[str] = "qwen3_embedding_local"
QWEN3_EMBEDDING_PROVIDER_PROFILE: Final[str] = "qwen3-embedding-0.6b-local-cpu-v1"
_QWEN3_EMBEDDING_PROVIDER_VERSION: Final[str] = "1"
QWEN3_EMBEDDING_MODEL_ID: Final[str] = "Qwen/Qwen3-Embedding-0.6B"
QWEN3_EMBEDDING_DIMENSIONS: Final[int] = 1024
QWEN3_EMBEDDING_APPROVED_MODEL_REVISION: Final[str] = "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3"
QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256: Final[str] = (
    "bb69b9ce2cf9f59713d0cce393b732a48431a3fe50d63f34306500f7b34d9cbd"
)
QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION: Final[str] = "3.12.6"
QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256: Final[str] = (
    "3470f7919170d235d7e6079691462c4b217745ec67ee612e745730e46d98f238"
)
QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256: Final[str] = (
    "153581dab3b0d07f00fa2cdd2d5f2a7e871b349f51171735e7ee47320b8df3ef"
)
QWEN3_EMBEDDING_BASE_RUNTIME_MANIFEST_FILENAME: Final[str] = (
    "qwen3_embedding_base_runtime_manifest.json"
)
QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256: Final[str] = (
    "b7f5fe124a0fd2e5968bb7a7e30acbd8060ae452055a5338cd88f6a0999f57bd"
)
QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME: Final[str] = (
    "qwen3_embedding_venv_runtime_manifest.json"
)
QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256: Final[str] = (
    "423bc65ca29f289f9e4a17682669567980d5a627f2a244144a2c9e3e1190f645"
)
QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT: Final[int] = 30
QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256: Final[str] = (
    "f35db23e0324d4f02ce335ccdedbee7fa47c29caee1f04c16755e24bcf266be1"
)
QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION: Final[str] = "5.6.0"
QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION: Final[str] = "4.57.6"
QWEN3_EMBEDDING_APPROVED_TORCH_VERSION: Final[str] = "2.13.0"
QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256: Final[str] = (
    "0c0d12c96d9271ecac1ac0d28575d609a0c1b79d90a81ebfbc0790869dafe914"
)
QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256: Final[str] = (
    "c252b589839f27b8df5c12d7d489265fe420fcd429d00a74cc741f134f8e6e3b"
)
QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256: Final[str] = (
    "5bde1156b5b350b0ab3d3c5b72db4db79f96c0d93e5f513a901d2d427a188e63"
)
QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT_ENV: Final[str] = (
    "ZEPHYR_QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT"
)
QWEN3_EMBEDDING_MODEL_ROOT_ENV: Final[str] = "ZEPHYR_QWEN3_EMBEDDING_MODEL_ROOT"
QWEN3_EMBEDDING_RUNTIME_PYTHON_ENV: Final[str] = "ZEPHYR_QWEN3_EMBEDDING_RUNTIME_PYTHON"
QWEN3_EMBEDDING_TEMP_ROOT_ENV: Final[str] = "ZEPHYR_QWEN3_EMBEDDING_TEMP_ROOT"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")


class Qwen3EmbeddingCandidateValidationError(ValueError):
    """Raised when a candidate request, result, or runtime policy is invalid."""


class Qwen3EmbeddingCandidateExecutionError(RuntimeError):
    """Raised when the isolated local embedding worker fails closed."""


class Qwen3EmbeddingCandidateTimeoutError(Qwen3EmbeddingCandidateExecutionError):
    """Raised after the isolated process tree is cancelled on timeout."""


class _KillProcessGroup(Protocol):
    def __call__(self, process_group_id: int, signal_number: int) -> None: ...


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingDistributionIdentity:
    name: str
    version: str
    record_sha256: str


QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY: Final[
    tuple[Qwen3EmbeddingDistributionIdentity, ...]
] = (
    Qwen3EmbeddingDistributionIdentity(
        "certifi", "2026.6.17", "f010bf8e6401172bf2ac5eb50c0a44e60d4f5917b88a8f95ac05e37633a1803b"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "charset-normalizer",
        "3.4.9",
        "7a7f49fb17a01d95ddf2a0265dc0416f27215e0def67a204df2d35b8f884bfd9",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "colorama", "0.4.6", "88413e126edc8a81419b409279ef89424081f27bccd4aeec0140d6f03f1ade7f"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "filelock", "3.31.0", "6399ca09b1c46d67a05266d6831230909ece68916f6786782ed8759b508f3f51"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "fsspec", "2026.6.0", "49d74c7ad21b7267b1843b7e95c11bc559cf91a9790f14eaa62071304e137e9a"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "huggingface-hub",
        "0.36.2",
        "c06204b7d752e45bad1cbc99e3b9083901709dfa61e6dcd5f8a4b4bd1fb8e4cf",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "idna", "3.18", "0000de5fb7e3bbce46a586fb959f8e46543a2fbeae256ff5c3327222a952f533"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "jinja2", "3.1.6", "4551b3fb657b85a9f01e961c0f8a235da65d758149b619400211964b3ac02bdc"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "joblib", "1.5.3", "de09a1190b65801ed7ada8395671b94da2278e33d15356223b2b2d3201180e76"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "markupsafe",
        "3.0.3",
        "3fccc26f889a0d7ed3f84148f7045bcc5e014e51aa3bfd07d8e2e35eec3587cb",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "mpmath", "1.3.0", "09cbd04e87d0c5ab64aab08291b31883e4ea27e8d2c640710e0beb1995e86b9b"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "narwhals", "2.24.0", "84b81901888fba4975b695f2ebdab261d0d9652ddb6520616022844e80f0879a"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "networkx", "3.6.1", "f6833bb525b720a7809dd6280817601af3dbd78efef02d9e55d4b887ec1f52da"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "numpy", "2.5.1", "a7d6736b5073138c7a3dab61e90af6390003c747ce07da074229f3734c6badf1"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "packaging", "26.2", "34a791dcc687723f1d7601aa68319f6d51aa00e44d85818995dd33a1b7c5a49c"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "pyyaml", "6.0.3", "6fef717920e6590ce79f8f922755690f9d1f3199508e9d79baeb382ea4813c9c"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "regex", "2026.7.10", "52b49554f8c7dff1f926737369acc871fa8387f0c2c724ffd0c13ccc17c6658e"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "requests", "2.34.2", "fc8c5216d0e865d815bd04cc240b5adc5d56f6c3dbe9aef3b4ea3b83d735bdfe"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "safetensors", "0.8.0", "5104da9df47c2cfd517218e0450554a9045addf1f97b31cc83fda17f1e556625"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "scikit-learn",
        "1.9.0",
        "c565de2da08d772c70af34ab4af6c57a91666e4f31287874b07d0fba21b63142",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "scipy", "1.18.0", "0153cf7f2fbb1398aaff83ba9a390584a724d2c767619e122f542378582833cf"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "sentence-transformers",
        "5.6.0",
        "0c0d12c96d9271ecac1ac0d28575d609a0c1b79d90a81ebfbc0790869dafe914",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "sympy", "1.14.0", "7d2695e8e16755256c3730c13f0a2f78482fd474979fa5b5821af629e3dacca2"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "threadpoolctl",
        "3.6.0",
        "21fd60a7b59ad0785db0d87b7f45a58b9c6961097749168c577efa5b1619e95e",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "tokenizers", "0.22.2", "d943687f4a80a55035b20111b22b042511fcd31cedc244ff7b3b8c8e0521254d"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "torch", "2.13.0", "5bde1156b5b350b0ab3d3c5b72db4db79f96c0d93e5f513a901d2d427a188e63"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "tqdm", "4.69.0", "d233592530a580bd12a5c5f07df0d53c4c59303c8ab834e50cca3b28f74bb00e"
    ),
    Qwen3EmbeddingDistributionIdentity(
        "transformers",
        "4.57.6",
        "c252b589839f27b8df5c12d7d489265fe420fcd429d00a74cc741f134f8e6e3b",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "typing-extensions",
        "4.16.0",
        "9e07fea845cac76293d927afa7157a14ecba39b318bc8af236b8de530b7656c1",
    ),
    Qwen3EmbeddingDistributionIdentity(
        "urllib3", "2.7.0", "4869c7ca2082c964b4e2bb8244deda15cfa069d93e4543d3a16eca6a63cbb81f"
    ),
)


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingLimits:
    max_items: int = 8
    max_chars_per_item: int = 16_384
    max_total_chars: int = 65_536
    max_total_bytes: int = 262_144
    max_worker_output_bytes: int = 16_000_000
    max_model_tree_entries: int = 50_000
    max_model_tree_bytes: int = 8 * 1024 * 1024 * 1024
    max_venv_tree_entries: int = 50_000
    max_venv_tree_bytes: int = 4 * 1024 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingInput:
    source_ref: str
    chunk_id: str
    chunk_index: int
    text: str
    text_sha256: str
    source_element_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingInvocationRequest:
    items: tuple[Qwen3EmbeddingInput, ...]
    dimensions: int = QWEN3_EMBEDDING_DIMENSIONS
    normalize: bool = True


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingRuntimeProfile:
    provider_version: str
    python_version: str
    runtime_python_sha256: str
    sentence_transformers_version: str
    sentence_transformers_record_sha256: str
    transformers_version: str
    transformers_record_sha256: str
    torch_version: str
    torch_record_sha256: str
    base_runtime_manifest_sha256: str
    base_runtime_integrity_verified: bool
    venv_runtime_manifest_sha256: str
    venv_runtime_integrity_verified: bool
    distribution_count: int
    distribution_inventory: tuple[Qwen3EmbeddingDistributionIdentity, ...]
    distribution_inventory_sha256: str
    distribution_integrity_verified: bool
    network_guard_installed_before_site: bool
    python_network_guard_operational: bool
    site_activation_disabled: bool
    pth_files_absent: bool
    third_party_bytecode_absent: bool
    bytecode_writes_disabled: bool
    execution_device: str
    observed_model_device: str
    observed_parameter_devices: tuple[str, ...]
    gpu_visibility_blocked: bool
    gpu_used: bool
    cuda_available: bool
    model_id: str
    model_revision: str
    model_tree_sha256: str


@dataclass(frozen=True, slots=True)
class Qwen3EmbeddingInvocationResult:
    vectors: tuple[EmbeddingVectorV1, ...]
    input_sha256: str
    runtime_profile: Qwen3EmbeddingRuntimeProfile


class Qwen3EmbeddingCandidateProvider(Protocol):
    def invoke(
        self, request: Qwen3EmbeddingInvocationRequest
    ) -> Qwen3EmbeddingInvocationResult: ...


@dataclass(frozen=True, slots=True)
class DeterministicQwen3EmbeddingProvider:
    """Portable contract fixture; never the accepted semantic runtime authority."""

    model_revision: str = "deterministic-fixture"
    model_tree_sha256: str = "0" * 64

    def invoke(self, request: Qwen3EmbeddingInvocationRequest) -> Qwen3EmbeddingInvocationResult:
        validate_qwen3_embedding_invocation_request_v1(request)
        vectors = tuple(_deterministic_vector(item.text) for item in request.items)
        return Qwen3EmbeddingInvocationResult(
            vectors=vectors,
            input_sha256=_request_input_sha256(request),
            runtime_profile=Qwen3EmbeddingRuntimeProfile(
                provider_version="deterministic-fixture-v1",
                python_version="not-loaded",
                runtime_python_sha256="0" * 64,
                sentence_transformers_version="not-loaded",
                sentence_transformers_record_sha256="0" * 64,
                transformers_version="not-loaded",
                transformers_record_sha256="0" * 64,
                torch_version="not-loaded",
                torch_record_sha256="0" * 64,
                base_runtime_manifest_sha256="0" * 64,
                base_runtime_integrity_verified=False,
                venv_runtime_manifest_sha256="0" * 64,
                venv_runtime_integrity_verified=False,
                distribution_count=0,
                distribution_inventory=(),
                distribution_inventory_sha256="0" * 64,
                distribution_integrity_verified=False,
                network_guard_installed_before_site=True,
                python_network_guard_operational=True,
                site_activation_disabled=True,
                pth_files_absent=True,
                third_party_bytecode_absent=True,
                bytecode_writes_disabled=True,
                execution_device="deterministic-fixture",
                observed_model_device="deterministic-fixture",
                observed_parameter_devices=(),
                gpu_visibility_blocked=True,
                gpu_used=False,
                cuda_available=False,
                model_id=QWEN3_EMBEDDING_MODEL_ID,
                model_revision=self.model_revision,
                model_tree_sha256=self.model_tree_sha256,
            ),
        )


@dataclass(frozen=True, slots=True)
class LocalQwen3EmbeddingProvider:
    external_runtime_root: Path
    runtime_python: Path
    model_root: Path
    temp_root: Path
    model_revision: str = QWEN3_EMBEDDING_APPROVED_MODEL_REVISION
    expected_model_tree_sha256: str = QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256
    expected_python_version: str = QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION
    expected_runtime_python_sha256: str = QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256
    expected_pyvenv_config_sha256: str = QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256
    expected_base_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
    )
    expected_venv_runtime_manifest_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
    )
    expected_distribution_count: int = QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT
    expected_distribution_inventory_sha256: str = (
        QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
    )
    expected_sentence_transformers_version: str = (
        QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
    )
    expected_transformers_version: str = QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION
    expected_torch_version: str = QWEN3_EMBEDDING_APPROVED_TORCH_VERSION
    timeout_ms: int = 2_700_000
    allow_network: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    limits: Qwen3EmbeddingLimits = field(default_factory=Qwen3EmbeddingLimits)

    def invoke(self, request: Qwen3EmbeddingInvocationRequest) -> Qwen3EmbeddingInvocationResult:
        validate_qwen3_embedding_invocation_request_v1(request, limits=self.limits)
        _validate_limits(self.limits)
        if type(self.timeout_ms) is not int or not 100 <= self.timeout_ms <= 3_600_000:
            raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding timeout is invalid")
        if self.allow_network or self.allow_model_download or self.allow_gpu:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding network, download, and GPU authority must remain disabled"
            )
        _validate_approved_runtime_identity(self)

        deadline = time.monotonic() + (self.timeout_ms / 1000)
        external_runtime_root = _validate_external_runtime_root(self.external_runtime_root)
        runtime_python = _validate_absolute_file(
            "runtime Python", self.runtime_python, external_runtime_root=external_runtime_root
        )
        if _sha256_file(runtime_python) != self.expected_runtime_python_sha256:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding runtime Python is not the approved executable"
            )
        model_root = _validate_model_root(
            self.model_root,
            external_runtime_root=external_runtime_root,
            expected_tree_sha256=self.expected_model_tree_sha256,
            limits=self.limits,
            deadline_monotonic=deadline,
        )
        temp_root = _validate_temp_root(self.temp_root, external_runtime_root=external_runtime_root)
        worker_path = Path(__file__).parent / "_internal" / "qwen3_embedding_candidate_worker.py"
        if not worker_path.is_file():
            raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding worker is unavailable")
        with tempfile.TemporaryDirectory(dir=temp_root, prefix="qwen3-embedding-") as raw_dir:
            work_dir = Path(raw_dir)
            request_path = work_dir / "request.json"
            output_path = work_dir / "output.json"
            request_path.write_text(
                _canonical_json(
                    {
                        "schema_version": 1,
                        "provider_profile": QWEN3_EMBEDDING_PROVIDER_PROFILE,
                        "model_id": QWEN3_EMBEDDING_MODEL_ID,
                        "model_revision": self.model_revision,
                        "model_tree_sha256": self.expected_model_tree_sha256,
                        "python_version": self.expected_python_version,
                        "runtime_python_sha256": self.expected_runtime_python_sha256,
                        "pyvenv_config_sha256": self.expected_pyvenv_config_sha256,
                        "base_runtime_manifest_sha256": (
                            self.expected_base_runtime_manifest_sha256
                        ),
                        "venv_runtime_manifest_sha256": (
                            self.expected_venv_runtime_manifest_sha256
                        ),
                        "distribution_count": self.expected_distribution_count,
                        "distribution_inventory": _distribution_inventory_payload(
                            QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY
                        ),
                        "distribution_inventory_sha256": (
                            self.expected_distribution_inventory_sha256
                        ),
                        "sentence_transformers_version": (
                            self.expected_sentence_transformers_version
                        ),
                        "sentence_transformers_record_sha256": (
                            QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
                        ),
                        "transformers_version": self.expected_transformers_version,
                        "transformers_record_sha256": (
                            QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256
                        ),
                        "torch_version": self.expected_torch_version,
                        "torch_record_sha256": QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
                        "dimensions": request.dimensions,
                        "normalize": request.normalize,
                        "items": [_input_payload(item) for item in request.items],
                        "input_sha256": _request_input_sha256(request),
                        "max_model_tree_entries": self.limits.max_model_tree_entries,
                        "max_model_tree_bytes": self.limits.max_model_tree_bytes,
                        "max_venv_tree_entries": self.limits.max_venv_tree_entries,
                        "max_venv_tree_bytes": self.limits.max_venv_tree_bytes,
                    }
                ),
                encoding="utf-8",
            )
            if _sha256_file(runtime_python) != self.expected_runtime_python_sha256:
                raise Qwen3EmbeddingCandidateValidationError(
                    "Qwen3 embedding runtime Python changed before worker launch"
                )
            base_runtime_root = _validate_base_runtime_trust_chain(
                runtime_python=runtime_python,
                external_runtime_root=external_runtime_root,
                expected_pyvenv_config_sha256=self.expected_pyvenv_config_sha256,
                expected_manifest_sha256=self.expected_base_runtime_manifest_sha256,
                deadline_monotonic=deadline,
            )
            _validate_venv_runtime_trust_chain(
                runtime_python=runtime_python,
                external_runtime_root=external_runtime_root,
                expected_manifest_sha256=self.expected_venv_runtime_manifest_sha256,
                limits=self.limits,
                deadline_monotonic=deadline,
            )
            process = _launch_worker(
                command=(
                    str(runtime_python),
                    "-I",
                    "-S",
                    "-B",
                    str(worker_path),
                    "--model-root",
                    str(model_root),
                    "--request-json",
                    str(request_path),
                    "--output-json",
                    str(output_path),
                ),
                env=_worker_environment(work_dir, base_runtime_root=base_runtime_root),
                cwd=work_dir,
            )
            try:
                process.communicate(timeout=_remaining_timeout_seconds(deadline))
            except subprocess.TimeoutExpired as exc:
                _cancel_process_tree(process)
                raise Qwen3EmbeddingCandidateTimeoutError(
                    "Qwen3 embedding worker exceeded timeout"
                ) from exc
            except BaseException:
                _cancel_process_tree(process)
                raise
            if process.returncode != 0 or not output_path.is_file():
                raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding worker failed")
            if output_path.is_symlink() or output_path.resolve().parent != work_dir:
                raise Qwen3EmbeddingCandidateExecutionError(
                    "Qwen3 embedding worker result path is invalid"
                )
            decoded = _read_bounded_json(
                output_path,
                max_bytes=self.limits.max_worker_output_bytes,
                deadline_monotonic=deadline,
            )

        result = _invocation_result_from_worker(decoded)
        validate_qwen3_embedding_invocation_result_v1(request=request, result=result)
        runtime = result.runtime_profile
        if (
            runtime.provider_version != _QWEN3_EMBEDDING_PROVIDER_VERSION
            or runtime.python_version != self.expected_python_version
            or runtime.runtime_python_sha256 != self.expected_runtime_python_sha256
            or runtime.sentence_transformers_version != self.expected_sentence_transformers_version
            or runtime.sentence_transformers_record_sha256
            != QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
            or runtime.transformers_version != self.expected_transformers_version
            or runtime.transformers_record_sha256
            != QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256
            or runtime.torch_version != self.expected_torch_version
            or runtime.torch_record_sha256 != QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256
            or runtime.base_runtime_manifest_sha256 != self.expected_base_runtime_manifest_sha256
            or runtime.base_runtime_integrity_verified is not True
            or runtime.venv_runtime_manifest_sha256 != self.expected_venv_runtime_manifest_sha256
            or runtime.venv_runtime_integrity_verified is not True
            or runtime.distribution_count != self.expected_distribution_count
            or runtime.distribution_inventory != QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY
            or runtime.distribution_inventory_sha256 != self.expected_distribution_inventory_sha256
            or runtime.distribution_integrity_verified is not True
            or runtime.network_guard_installed_before_site is not True
            or runtime.python_network_guard_operational is not True
            or runtime.site_activation_disabled is not True
            or runtime.pth_files_absent is not True
            or runtime.third_party_bytecode_absent is not True
            or runtime.bytecode_writes_disabled is not True
            or runtime.execution_device != "cpu"
            or runtime.observed_model_device != "cpu"
            or runtime.observed_parameter_devices != ("cpu",)
            or runtime.gpu_visibility_blocked is not True
            or runtime.gpu_used is not False
            or runtime.cuda_available is not False
            or runtime.model_id != QWEN3_EMBEDDING_MODEL_ID
            or runtime.model_revision != self.model_revision
            or runtime.model_tree_sha256 != self.expected_model_tree_sha256
        ):
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding worker runtime profile is not approved"
            )
        observed_hash = sha256_qwen3_embedding_model_tree_v1(
            model_root,
            max_entries=self.limits.max_model_tree_entries,
            max_bytes=self.limits.max_model_tree_bytes,
            deadline_monotonic=deadline,
        )
        if observed_hash != self.expected_model_tree_sha256:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding model assets changed during invocation"
            )
        if _sha256_file(runtime_python) != self.expected_runtime_python_sha256:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding runtime Python changed during invocation"
            )
        try:
            _validate_base_runtime_trust_chain(
                runtime_python=runtime_python,
                external_runtime_root=external_runtime_root,
                expected_pyvenv_config_sha256=self.expected_pyvenv_config_sha256,
                expected_manifest_sha256=self.expected_base_runtime_manifest_sha256,
                deadline_monotonic=deadline,
            )
        except Qwen3EmbeddingCandidateValidationError as exc:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding base runtime changed during invocation"
            ) from exc
        try:
            _validate_venv_runtime_trust_chain(
                runtime_python=runtime_python,
                external_runtime_root=external_runtime_root,
                expected_manifest_sha256=self.expected_venv_runtime_manifest_sha256,
                limits=self.limits,
                deadline_monotonic=deadline,
            )
        except Qwen3EmbeddingCandidateValidationError as exc:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding virtual environment changed during invocation"
            ) from exc
        _ensure_deadline(deadline)
        return result


def default_qwen3_embedding_limits_v1() -> Qwen3EmbeddingLimits:
    return Qwen3EmbeddingLimits()


def validate_qwen3_embedding_invocation_request_v1(
    request: Qwen3EmbeddingInvocationRequest,
    *,
    limits: Qwen3EmbeddingLimits | None = None,
) -> Qwen3EmbeddingInvocationRequest:
    accepted_limits = limits or default_qwen3_embedding_limits_v1()
    _validate_limits(accepted_limits)
    if request.dimensions != QWEN3_EMBEDDING_DIMENSIONS or request.normalize is not True:
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding profile requires normalized 1024-dimensional vectors"
        )
    if not 1 <= len(request.items) <= accepted_limits.max_items:
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding item count is invalid")
    total_chars = 0
    total_bytes = 0
    observed_chunk_ids: set[str] = set()
    for expected_index, item in enumerate(request.items):
        _validate_ref("source_ref", item.source_ref)
        _validate_ref("chunk_id", item.chunk_id)
        if item.chunk_id in observed_chunk_ids or item.chunk_index != expected_index:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding chunk ids and indexes must be unique and contiguous"
            )
        observed_chunk_ids.add(item.chunk_id)
        if not item.text or len(item.text) > accepted_limits.max_chars_per_item:
            raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding text is invalid")
        if item.text_sha256 != _sha256_text(item.text):
            raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding text hash is invalid")
        if not item.source_element_ids or len(set(item.source_element_ids)) != len(
            item.source_element_ids
        ):
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding source element refs are invalid"
            )
        for element_id in item.source_element_ids:
            _validate_ref("source_element_id", element_id)
        total_chars += len(item.text)
        total_bytes += len(item.text.encode("utf-8"))
    if (
        total_chars > accepted_limits.max_total_chars
        or total_bytes > accepted_limits.max_total_bytes
    ):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding batch exceeds input cap")
    return request


def validate_qwen3_embedding_invocation_result_v1(
    *,
    request: Qwen3EmbeddingInvocationRequest,
    result: Qwen3EmbeddingInvocationResult,
) -> Qwen3EmbeddingInvocationResult:
    if result.input_sha256 != _request_input_sha256(request):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding result input hash is invalid")
    if len(result.vectors) != len(request.items):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding vector count does not match input count"
        )
    for vector in result.vectors:
        try:
            validated = validate_embedding_vector_v1(vector)
        except (TypeError, ValueError) as exc:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding vector is invalid"
            ) from exc
        if validated["dimensions"] != QWEN3_EMBEDDING_DIMENSIONS:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding vector dimensions are invalid"
            )
        norm = math.sqrt(sum(value * value for value in validated["values"]))
        if not math.isclose(norm, 1.0, rel_tol=0.0, abs_tol=1e-4):
            raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding vector is not normalized")
    return result


def resolve_qwen3_embedding_external_path_v1(value: Path | None, *, env_name: str) -> Path:
    candidate = value
    if candidate is None:
        raw = os.environ.get(env_name)
        if not raw:
            raise Qwen3EmbeddingCandidateValidationError(
                f"Qwen3 embedding external path env '{env_name}' is required"
            )
        candidate = Path(raw)
    if type(candidate) is not type(Path()):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding external path type is invalid"
        )
    return candidate


def sha256_qwen3_embedding_model_tree_v1(
    root: Path,
    *,
    max_entries: int,
    max_bytes: int,
    deadline_monotonic: float | None = None,
) -> str:
    files = _bounded_tree_files(
        root,
        max_entries=max_entries,
        max_bytes=max_bytes,
        deadline_monotonic=deadline_monotonic,
    )
    if not files:
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding model tree is empty")
    digest = hashlib.sha256()
    observed_bytes = 0
    for path in files:
        _ensure_deadline(deadline_monotonic)
        digest.update(path.relative_to(root).as_posix().encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                observed_bytes += len(chunk)
                if observed_bytes > max_bytes:
                    raise Qwen3EmbeddingCandidateValidationError(
                        "Qwen3 embedding model tree exceeds byte cap"
                    )
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def _deterministic_vector(text: str) -> EmbeddingVectorV1:
    values: list[float] = []
    block = 0
    while len(values) < QWEN3_EMBEDDING_DIMENSIONS:
        digest = hashlib.sha256(f"{block}:{text}".encode()).digest()
        values.extend((byte - 127.5) / 127.5 for byte in digest)
        block += 1
    values = values[:QWEN3_EMBEDDING_DIMENSIONS]
    norm = math.sqrt(sum(value * value for value in values))
    rounded = [round(value / norm, 12) for value in values]
    return validate_embedding_vector_v1(
        {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "dimensions": QWEN3_EMBEDDING_DIMENSIONS,
            "values": rounded,
            "vector_sha256": _vector_sha256(rounded),
        }
    )


def _input_payload(item: Qwen3EmbeddingInput) -> dict[str, object]:
    return {
        "source_ref": item.source_ref,
        "chunk_id": item.chunk_id,
        "chunk_index": item.chunk_index,
        "text": item.text,
        "text_sha256": item.text_sha256,
        "source_element_ids": list(item.source_element_ids),
    }


def _distribution_inventory_payload(
    inventory: Sequence[Qwen3EmbeddingDistributionIdentity],
) -> list[dict[str, object]]:
    return [
        {
            "name": identity.name,
            "version": identity.version,
            "record_sha256": identity.record_sha256,
        }
        for identity in inventory
    ]


def _distribution_inventory_from_json(
    value: object,
) -> tuple[Qwen3EmbeddingDistributionIdentity, ...]:
    if not _is_exact_array(value) or len(value) > 256:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding distribution inventory is invalid"
        )
    inventory: list[Qwen3EmbeddingDistributionIdentity] = []
    for raw_identity in value:
        if not _is_exact_object(raw_identity) or set(raw_identity) != {
            "name",
            "version",
            "record_sha256",
        }:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding distribution inventory is invalid"
            )
        name = raw_identity["name"]
        version = raw_identity["version"]
        record_sha256 = raw_identity["record_sha256"]
        if (
            type(name) is not str
            or not name
            or len(name) > 128
            or type(version) is not str
            or not version
            or len(version) > 128
            or type(record_sha256) is not str
            or not _SHA256_RE.fullmatch(record_sha256)
        ):
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding distribution inventory is invalid"
            )
        inventory.append(
            Qwen3EmbeddingDistributionIdentity(
                name=name,
                version=version,
                record_sha256=record_sha256,
            )
        )
    return tuple(inventory)


def _request_input_sha256(request: Qwen3EmbeddingInvocationRequest) -> str:
    return _sha256_json([_input_payload(item) for item in request.items])


def _invocation_result_from_worker(value: object) -> Qwen3EmbeddingInvocationResult:
    if not _is_exact_object(value) or set(value) != {"vectors", "input_sha256", "runtime_profile"}:
        raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding worker output is invalid")
    raw_vectors = value["vectors"]
    runtime_value = value["runtime_profile"]
    if not _is_exact_array(raw_vectors) or not _is_exact_object(runtime_value):
        raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding worker output is invalid")
    runtime_fields = {
        "provider_version",
        "python_version",
        "runtime_python_sha256",
        "sentence_transformers_version",
        "sentence_transformers_record_sha256",
        "transformers_version",
        "transformers_record_sha256",
        "torch_version",
        "torch_record_sha256",
        "base_runtime_manifest_sha256",
        "base_runtime_integrity_verified",
        "venv_runtime_manifest_sha256",
        "venv_runtime_integrity_verified",
        "distribution_count",
        "distribution_inventory",
        "distribution_inventory_sha256",
        "distribution_integrity_verified",
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "site_activation_disabled",
        "pth_files_absent",
        "third_party_bytecode_absent",
        "bytecode_writes_disabled",
        "execution_device",
        "observed_model_device",
        "observed_parameter_devices",
        "gpu_visibility_blocked",
        "gpu_used",
        "cuda_available",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    }
    if set(runtime_value) != runtime_fields:
        raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding runtime profile is invalid")
    vectors: list[EmbeddingVectorV1] = []
    for raw_vector in raw_vectors:
        if not isinstance(raw_vector, Mapping):
            raise Qwen3EmbeddingCandidateExecutionError("Qwen3 embedding vector is invalid")
        try:
            vectors.append(validate_embedding_vector_v1(cast("Mapping[str, object]", raw_vector)))
        except (TypeError, ValueError) as exc:
            raise Qwen3EmbeddingCandidateExecutionError(
                "Qwen3 embedding vector is invalid"
            ) from exc
    try:
        return Qwen3EmbeddingInvocationResult(
            vectors=tuple(vectors),
            input_sha256=cast("str", value["input_sha256"]),
            runtime_profile=Qwen3EmbeddingRuntimeProfile(
                provider_version=cast("str", runtime_value["provider_version"]),
                python_version=cast("str", runtime_value["python_version"]),
                runtime_python_sha256=cast("str", runtime_value["runtime_python_sha256"]),
                sentence_transformers_version=cast(
                    "str", runtime_value["sentence_transformers_version"]
                ),
                sentence_transformers_record_sha256=cast(
                    "str", runtime_value["sentence_transformers_record_sha256"]
                ),
                transformers_version=cast("str", runtime_value["transformers_version"]),
                transformers_record_sha256=cast("str", runtime_value["transformers_record_sha256"]),
                torch_version=cast("str", runtime_value["torch_version"]),
                torch_record_sha256=cast("str", runtime_value["torch_record_sha256"]),
                base_runtime_manifest_sha256=cast(
                    "str", runtime_value["base_runtime_manifest_sha256"]
                ),
                base_runtime_integrity_verified=cast(
                    "bool", runtime_value["base_runtime_integrity_verified"]
                ),
                venv_runtime_manifest_sha256=cast(
                    "str", runtime_value["venv_runtime_manifest_sha256"]
                ),
                venv_runtime_integrity_verified=cast(
                    "bool", runtime_value["venv_runtime_integrity_verified"]
                ),
                distribution_count=cast("int", runtime_value["distribution_count"]),
                distribution_inventory=_distribution_inventory_from_json(
                    runtime_value["distribution_inventory"]
                ),
                distribution_inventory_sha256=cast(
                    "str", runtime_value["distribution_inventory_sha256"]
                ),
                distribution_integrity_verified=cast(
                    "bool", runtime_value["distribution_integrity_verified"]
                ),
                network_guard_installed_before_site=cast(
                    "bool", runtime_value["network_guard_installed_before_site"]
                ),
                python_network_guard_operational=cast(
                    "bool", runtime_value["python_network_guard_operational"]
                ),
                site_activation_disabled=cast("bool", runtime_value["site_activation_disabled"]),
                pth_files_absent=cast("bool", runtime_value["pth_files_absent"]),
                third_party_bytecode_absent=cast(
                    "bool", runtime_value["third_party_bytecode_absent"]
                ),
                bytecode_writes_disabled=cast("bool", runtime_value["bytecode_writes_disabled"]),
                execution_device=cast("str", runtime_value["execution_device"]),
                observed_model_device=cast("str", runtime_value["observed_model_device"]),
                observed_parameter_devices=tuple(
                    cast("list[str]", runtime_value["observed_parameter_devices"])
                ),
                gpu_visibility_blocked=cast("bool", runtime_value["gpu_visibility_blocked"]),
                gpu_used=cast("bool", runtime_value["gpu_used"]),
                cuda_available=cast("bool", runtime_value["cuda_available"]),
                model_id=cast("str", runtime_value["model_id"]),
                model_revision=cast("str", runtime_value["model_revision"]),
                model_tree_sha256=cast("str", runtime_value["model_tree_sha256"]),
            ),
        )
    except (KeyError, TypeError) as exc:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding worker output is invalid"
        ) from exc


def _validate_limits(limits: Qwen3EmbeddingLimits) -> None:
    defaults = default_qwen3_embedding_limits_v1()
    bounds = (
        ("max_items", limits.max_items, 1, defaults.max_items),
        ("max_chars_per_item", limits.max_chars_per_item, 1, defaults.max_chars_per_item),
        ("max_total_chars", limits.max_total_chars, 1, defaults.max_total_chars),
        ("max_total_bytes", limits.max_total_bytes, 1, defaults.max_total_bytes),
        ("max_worker_output_bytes", limits.max_worker_output_bytes, 1024, 64_000_000),
        ("max_model_tree_entries", limits.max_model_tree_entries, 1, 1_000_000),
        ("max_model_tree_bytes", limits.max_model_tree_bytes, 1, 1024**4),
        ("max_venv_tree_entries", limits.max_venv_tree_entries, 1, 1_000_000),
        ("max_venv_tree_bytes", limits.max_venv_tree_bytes, 1, 1024**4),
    )
    for name, value, lower, upper in bounds:
        if type(value) is not int or not lower <= value <= upper:
            raise Qwen3EmbeddingCandidateValidationError(f"Qwen3 embedding {name} is invalid")


def _validate_approved_runtime_identity(provider: LocalQwen3EmbeddingProvider) -> None:
    approved = (
        (
            "model revision",
            provider.model_revision,
            QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
        ),
        (
            "model tree",
            provider.expected_model_tree_sha256,
            QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
        ),
        (
            "Python version",
            provider.expected_python_version,
            QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
        ),
        (
            "runtime Python",
            provider.expected_runtime_python_sha256,
            QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
        ),
        (
            "pyvenv config",
            provider.expected_pyvenv_config_sha256,
            QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256,
        ),
        (
            "base runtime manifest",
            provider.expected_base_runtime_manifest_sha256,
            QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
        ),
        (
            "virtual environment manifest",
            provider.expected_venv_runtime_manifest_sha256,
            QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
        ),
        (
            "distribution count",
            provider.expected_distribution_count,
            QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
        ),
        (
            "distribution inventory",
            provider.expected_distribution_inventory_sha256,
            QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
        ),
        (
            "sentence-transformers version",
            provider.expected_sentence_transformers_version,
            QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION,
        ),
        (
            "transformers version",
            provider.expected_transformers_version,
            QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
        ),
        (
            "torch version",
            provider.expected_torch_version,
            QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
        ),
    )
    for name, observed, expected in approved:
        if observed != expected:
            raise Qwen3EmbeddingCandidateValidationError(
                f"Qwen3 embedding {name} is not code-approved"
            )


def _validate_external_runtime_root(value: Path) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding external runtime root is invalid"
        )
    resolved = expanded.resolve()
    if not resolved.is_dir():
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding external runtime root is invalid"
        )
    return resolved


def _validate_base_runtime_trust_chain(
    *,
    runtime_python: Path,
    external_runtime_root: Path,
    expected_pyvenv_config_sha256: str,
    expected_manifest_sha256: str,
    deadline_monotonic: float,
) -> Path:
    venv_root = runtime_python.parent.parent.resolve()
    if not venv_root.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding virtual environment is outside the external runtime root"
        )
    pyvenv_config = _validated_runtime_file(venv_root / "pyvenv.cfg", external_runtime_root)
    if (
        pyvenv_config.stat().st_size > 4096
        or _sha256_file(pyvenv_config) != expected_pyvenv_config_sha256
    ):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding pyvenv config is not approved"
        )
    base_runtime_root = _base_runtime_home_from_pyvenv(pyvenv_config)
    if (
        _path_has_link_component(base_runtime_root)
        or not base_runtime_root.is_dir()
        or not base_runtime_root.is_relative_to(external_runtime_root)
    ):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding base runtime root is invalid")
    manifest_path = _validated_runtime_file(
        venv_root / QWEN3_EMBEDDING_BASE_RUNTIME_MANIFEST_FILENAME,
        external_runtime_root,
    )
    if (
        manifest_path.stat().st_size > 4 * 1024 * 1024
        or _sha256_file(manifest_path) != expected_manifest_sha256
    ):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding base runtime manifest is not approved"
        )
    try:
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding base runtime manifest is invalid"
        ) from exc
    if (
        not _is_exact_object(decoded)
        or set(decoded) != {"schema_version", "python_version", "files"}
        or decoded["schema_version"] != 1
        or decoded["python_version"] != QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION
        or not _is_exact_array(decoded["files"])
        or not 1 <= len(decoded["files"]) <= 20_000
    ):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding base runtime manifest is invalid"
        )
    expected_files: dict[str, tuple[int, str]] = {}
    for raw_entry in decoded["files"]:
        if not _is_exact_object(raw_entry) or set(raw_entry) != {
            "path",
            "sha256",
            "size_bytes",
        }:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding base runtime manifest entry is invalid"
            )
        relative_path = raw_entry["path"]
        sha256 = raw_entry["sha256"]
        size_bytes = raw_entry["size_bytes"]
        if (
            type(relative_path) is not str
            or not relative_path
            or "\\" in relative_path
            or relative_path.startswith("/")
            or any(part in {"", ".", ".."} for part in relative_path.split("/"))
            or relative_path in expected_files
            or type(size_bytes) is not int
            or size_bytes < 0
            or type(sha256) is not str
            or not _SHA256_RE.fullmatch(sha256)
        ):
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding base runtime manifest entry is invalid"
            )
        expected_files[relative_path] = (size_bytes, sha256)
    if list(expected_files) != sorted(expected_files):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding base runtime manifest ordering is invalid"
        )
    actual_files = _bounded_tree_files(
        base_runtime_root,
        max_entries=20_000,
        max_bytes=1024 * 1024 * 1024,
        deadline_monotonic=deadline_monotonic,
    )
    actual_relative = tuple(path.relative_to(base_runtime_root).as_posix() for path in actual_files)
    if actual_relative != tuple(expected_files):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding base runtime file inventory is invalid"
        )
    for relative_path, path in zip(actual_relative, actual_files, strict=True):
        _ensure_deadline(deadline_monotonic)
        expected_size, expected_sha256 = expected_files[relative_path]
        if path.stat().st_size != expected_size or _sha256_file(path) != expected_sha256:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding base runtime file integrity is invalid"
            )
    return base_runtime_root


def _validate_venv_runtime_trust_chain(
    *,
    runtime_python: Path,
    external_runtime_root: Path,
    expected_manifest_sha256: str,
    limits: Qwen3EmbeddingLimits,
    deadline_monotonic: float,
) -> Path:
    venv_root = runtime_python.parent.parent.resolve()
    if not venv_root.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding virtual environment is outside the external runtime root"
        )
    manifest_path = _validated_runtime_file(
        venv_root / QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME,
        external_runtime_root,
    )
    if (
        manifest_path.stat().st_size > 8 * 1024 * 1024
        or _sha256_file(manifest_path) != expected_manifest_sha256
    ):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding virtual environment manifest is not approved"
        )
    expected_files = _read_runtime_manifest_entries(
        manifest_path,
        max_entries=limits.max_venv_tree_entries,
        error_subject="virtual environment",
    )
    actual_files = tuple(
        path
        for path in _bounded_tree_files(
            venv_root,
            max_entries=limits.max_venv_tree_entries + 1,
            max_bytes=limits.max_venv_tree_bytes + manifest_path.stat().st_size,
            deadline_monotonic=deadline_monotonic,
        )
        if path != manifest_path
    )
    actual_relative = tuple(path.relative_to(venv_root).as_posix() for path in actual_files)
    if actual_relative != tuple(expected_files):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding virtual environment file inventory is invalid"
        )
    integrity_items = tuple(
        (path, expected_files[relative_path])
        for relative_path, path in zip(actual_relative, actual_files, strict=True)
    )
    try:
        with ThreadPoolExecutor(max_workers=8, thread_name_prefix="qwen3-venv") as executor:
            if not all(executor.map(_runtime_file_integrity_matches, integrity_items)):
                raise Qwen3EmbeddingCandidateValidationError(
                    "Qwen3 embedding virtual environment file integrity is invalid"
                )
    except OSError as exc:
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding virtual environment is unavailable"
        ) from exc
    _ensure_deadline(deadline_monotonic)
    return venv_root


def _read_runtime_manifest_entries(
    manifest_path: Path,
    *,
    max_entries: int,
    error_subject: str,
) -> dict[str, tuple[int, str]]:
    try:
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise Qwen3EmbeddingCandidateValidationError(
            f"Qwen3 embedding {error_subject} manifest is invalid"
        ) from exc
    if (
        not _is_exact_object(decoded)
        or set(decoded) != {"schema_version", "python_version", "files"}
        or decoded["schema_version"] != 1
        or decoded["python_version"] != QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION
        or not _is_exact_array(decoded["files"])
        or not 1 <= len(decoded["files"]) <= max_entries
    ):
        raise Qwen3EmbeddingCandidateValidationError(
            f"Qwen3 embedding {error_subject} manifest is invalid"
        )
    expected_files: dict[str, tuple[int, str]] = {}
    for raw_entry in decoded["files"]:
        if not _is_exact_object(raw_entry) or set(raw_entry) != {
            "path",
            "sha256",
            "size_bytes",
        }:
            raise Qwen3EmbeddingCandidateValidationError(
                f"Qwen3 embedding {error_subject} manifest entry is invalid"
            )
        relative_path = raw_entry["path"]
        sha256 = raw_entry["sha256"]
        size_bytes = raw_entry["size_bytes"]
        if (
            type(relative_path) is not str
            or not relative_path
            or "\\" in relative_path
            or relative_path.startswith("/")
            or any(part in {"", ".", ".."} for part in relative_path.split("/"))
            or relative_path in expected_files
            or type(size_bytes) is not int
            or size_bytes < 0
            or type(sha256) is not str
            or not _SHA256_RE.fullmatch(sha256)
        ):
            raise Qwen3EmbeddingCandidateValidationError(
                f"Qwen3 embedding {error_subject} manifest entry is invalid"
            )
        expected_files[relative_path] = (size_bytes, sha256)
    if list(expected_files) != sorted(expected_files):
        raise Qwen3EmbeddingCandidateValidationError(
            f"Qwen3 embedding {error_subject} manifest ordering is invalid"
        )
    return expected_files


def _runtime_file_integrity_matches(item: tuple[Path, tuple[int, str]]) -> bool:
    path, (expected_size, expected_sha256) = item
    return path.stat().st_size == expected_size and _sha256_file(path) == expected_sha256


def _validated_runtime_file(path: Path, external_runtime_root: Path) -> Path:
    if _path_has_link_component(path):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding runtime trust file is invalid"
        )
    resolved = path.resolve()
    if not resolved.is_file() or not resolved.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding runtime trust file is invalid"
        )
    return resolved


def _base_runtime_home_from_pyvenv(path: Path) -> Path:
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeError) as exc:
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding pyvenv config is invalid"
        ) from exc
    home_values = [line.split("=", 1)[1].strip() for line in lines if line.startswith("home =")]
    if len(home_values) != 1:
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding pyvenv config is invalid")
    home = Path(home_values[0]).expanduser()
    if not home.is_absolute():
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding pyvenv config is invalid")
    return home.resolve()


def _validate_ref(name: str, value: str) -> None:
    if not _REF_RE.fullmatch(value) or ".." in value.split("/"):
        raise Qwen3EmbeddingCandidateValidationError(f"Qwen3 embedding {name} is invalid")


def _validate_absolute_file(name: str, value: Path, *, external_runtime_root: Path) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Qwen3EmbeddingCandidateValidationError(f"Qwen3 embedding {name} is invalid")
    resolved = expanded.resolve()
    if not resolved.is_file() or not resolved.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError(f"Qwen3 embedding {name} is invalid")
    return resolved


def _validate_model_root(
    value: Path,
    *,
    external_runtime_root: Path,
    expected_tree_sha256: str,
    limits: Qwen3EmbeddingLimits,
    deadline_monotonic: float,
) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding model root is invalid")
    resolved = expanded.resolve()
    if not resolved.is_dir() or not resolved.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding model root is invalid")
    observed = sha256_qwen3_embedding_model_tree_v1(
        resolved,
        max_entries=limits.max_model_tree_entries,
        max_bytes=limits.max_model_tree_bytes,
        deadline_monotonic=deadline_monotonic,
    )
    if observed != expected_tree_sha256:
        raise Qwen3EmbeddingCandidateValidationError(
            "Qwen3 embedding model tree hash does not match the approved asset"
        )
    return resolved


def _validate_temp_root(value: Path, *, external_runtime_root: Path) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding temp root is invalid")
    resolved = expanded.resolve()
    if not resolved.is_dir() or not resolved.is_relative_to(external_runtime_root):
        raise Qwen3EmbeddingCandidateValidationError("Qwen3 embedding temp root is invalid")
    return resolved


def _launch_worker(
    *, command: tuple[str, ...], env: Mapping[str, str], cwd: Path
) -> subprocess.Popen[bytes]:
    creation_flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    start_new_session = os.name != "nt"
    try:
        return subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd=cwd,
            env=dict(env),
            creationflags=creation_flags,
            start_new_session=start_new_session,
        )
    except OSError as exc:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding worker could not start"
        ) from exc


def _cancel_process_tree(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(
                ("taskkill", "/PID", str(process.pid), "/T", "/F"),
                check=False,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
        else:
            kill_process_group = cast("_KillProcessGroup", getattr(os, "killpg"))
            signal_kill = cast("int", getattr(signal, "SIGKILL"))
            kill_process_group(process.pid, signal_kill)
    except (OSError, subprocess.SubprocessError):
        process.kill()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()


def _worker_environment(work_dir: Path, *, base_runtime_root: Path) -> dict[str, str]:
    runtime_bin = base_runtime_root if os.name == "nt" else base_runtime_root / "bin"
    env: dict[str, str] = {
        "PATH": str(runtime_bin),
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "CUDA_VISIBLE_DEVICES": "",
        "TOKENIZERS_PARALLELISM": "false",
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "HF_HOME": str(work_dir / "hf-home"),
        "HUGGINGFACE_HUB_CACHE": str(work_dir / "hf-cache"),
        "TRANSFORMERS_CACHE": str(work_dir / "transformers-cache"),
        "TORCH_HOME": str(work_dir / "torch-home"),
        "TMP": str(work_dir),
        "TEMP": str(work_dir),
    }
    if os.name == "nt":
        env["SYSTEMROOT"] = os.environ.get("SYSTEMROOT", r"C:\Windows")
        env["WINDIR"] = os.environ.get("WINDIR", env["SYSTEMROOT"])
    else:
        env["HOME"] = str(work_dir)
        env["LD_LIBRARY_PATH"] = str(base_runtime_root / "lib")
    return env


def _bounded_tree_files(
    root: Path,
    *,
    max_entries: int,
    max_bytes: int,
    deadline_monotonic: float | None,
) -> tuple[Path, ...]:
    files: list[Path] = []
    observed_bytes = 0
    for path in sorted(root.rglob("*"), key=lambda item: item.as_posix()):
        _ensure_deadline(deadline_monotonic)
        if path.is_symlink() or _is_windows_reparse_point(path):
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding model tree contains a link"
            )
        if not path.is_file():
            continue
        files.append(path)
        if len(files) > max_entries:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding model tree exceeds entry cap"
            )
        observed_bytes += path.stat().st_size
        if observed_bytes > max_bytes:
            raise Qwen3EmbeddingCandidateValidationError(
                "Qwen3 embedding model tree exceeds byte cap"
            )
    return tuple(files)


def _path_has_link_component(path: Path) -> bool:
    current = path.expanduser()
    while True:
        if current.exists() and (current.is_symlink() or _is_windows_reparse_point(current)):
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _is_windows_reparse_point(path: Path) -> bool:
    if os.name != "nt":
        return False
    try:
        return bool(path.lstat().st_file_attributes & 0x400)
    except (AttributeError, OSError):
        return False


def _read_bounded_json(path: Path, *, max_bytes: int, deadline_monotonic: float) -> object:
    _ensure_deadline(deadline_monotonic)
    try:
        with path.open("rb") as stream:
            raw = stream.read(max_bytes + 1)
    except OSError as exc:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding worker output is unavailable"
        ) from exc
    if len(raw) > max_bytes:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding worker output exceeds byte cap"
        )
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise Qwen3EmbeddingCandidateExecutionError(
            "Qwen3 embedding worker output is invalid"
        ) from exc


def _ensure_deadline(deadline_monotonic: float | None) -> None:
    if deadline_monotonic is not None and time.monotonic() > deadline_monotonic:
        raise Qwen3EmbeddingCandidateTimeoutError("Qwen3 embedding operation exceeded timeout")


def _remaining_timeout_seconds(deadline_monotonic: float) -> float:
    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        raise Qwen3EmbeddingCandidateTimeoutError("Qwen3 embedding operation exceeded timeout")
    return remaining


def _vector_sha256(values: Sequence[float]) -> str:
    return _sha256_json({"dimensions": QWEN3_EMBEDDING_DIMENSIONS, "values": list(values)})


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _is_exact_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_array(value: object) -> TypeGuard[list[object]]:
    return type(value) is list


def _canonical_json(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _sha256_json(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


__all__ = [
    "QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256",
    "QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT",
    "QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY",
    "QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256",
    "QWEN3_EMBEDDING_APPROVED_MODEL_REVISION",
    "QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256",
    "QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION",
    "QWEN3_EMBEDDING_APPROVED_PYVENV_CONFIG_SHA256",
    "QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256",
    "QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256",
    "QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION",
    "QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256",
    "QWEN3_EMBEDDING_APPROVED_TORCH_VERSION",
    "QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256",
    "QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION",
    "QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256",
    "QWEN3_EMBEDDING_DIMENSIONS",
    "QWEN3_EMBEDDING_BASE_RUNTIME_MANIFEST_FILENAME",
    "QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT_ENV",
    "QWEN3_EMBEDDING_MODEL_ID",
    "QWEN3_EMBEDDING_MODEL_ROOT_ENV",
    "QWEN3_EMBEDDING_PROVIDER_ID",
    "QWEN3_EMBEDDING_PROVIDER_PROFILE",
    "QWEN3_EMBEDDING_RUNTIME_PYTHON_ENV",
    "QWEN3_EMBEDDING_TEMP_ROOT_ENV",
    "QWEN3_EMBEDDING_VENV_RUNTIME_MANIFEST_FILENAME",
    "DeterministicQwen3EmbeddingProvider",
    "LocalQwen3EmbeddingProvider",
    "Qwen3EmbeddingCandidateExecutionError",
    "Qwen3EmbeddingCandidateProvider",
    "Qwen3EmbeddingCandidateTimeoutError",
    "Qwen3EmbeddingCandidateValidationError",
    "Qwen3EmbeddingDistributionIdentity",
    "Qwen3EmbeddingInput",
    "Qwen3EmbeddingInvocationRequest",
    "Qwen3EmbeddingInvocationResult",
    "Qwen3EmbeddingLimits",
    "Qwen3EmbeddingRuntimeProfile",
    "default_qwen3_embedding_limits_v1",
    "resolve_qwen3_embedding_external_path_v1",
    "sha256_qwen3_embedding_model_tree_v1",
    "validate_qwen3_embedding_invocation_request_v1",
    "validate_qwen3_embedding_invocation_result_v1",
]

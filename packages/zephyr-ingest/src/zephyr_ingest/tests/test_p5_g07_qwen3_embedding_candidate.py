from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from uns_stream.qwen3_embedding_candidate import (
    QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY,
    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256,
    QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
    QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
    QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
    QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION,
    QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256,
    QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
    QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256,
    DeterministicQwen3EmbeddingProvider,
    Qwen3EmbeddingCandidateExecutionError,
    Qwen3EmbeddingInvocationRequest,
    Qwen3EmbeddingInvocationResult,
    Qwen3EmbeddingRuntimeProfile,
)
from zephyr_core.contracts.v2.embedding_contracts import (
    EmbeddedChunkV1,
    EmbeddingManifestV1,
    validate_embedded_chunk_v1,
    validate_embedding_manifest_v1,
)
from zephyr_ingest._internal import p5_qwen3_embedding_candidate as gate_mod
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateValidationError,
)
from zephyr_ingest._internal.p5_qwen3_embedding_candidate import (
    P5Qwen3EmbeddingGateConfig,
    P5Qwen3EmbeddingRequest,
    P5Qwen3EmbeddingResult,
    default_p5_qwen3_embedding_gate_config_v1,
    enabled_p5_qwen3_embedding_gate_config_v1,
    run_p5_qwen3_embedding_candidate_v1,
    validate_p5_qwen3_embedding_result_binding_v1,
    write_p5_qwen3_embedding_artifacts_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _chunk(*, index: int, text: str, source_artifact_id: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "chunk_id": f"chunk_v1_{index:064x}",
        "chunk_index": index,
        "strategy": "by_character",
        "text": text,
        "text_sha256": _sha256_text(text),
        "char_start": 0,
        "char_end": len(text),
        "source": {
            "schema_version": 1,
            "source_artifact_kind": "chunks",
            "source_artifact_id": source_artifact_id,
            "source_element_ids": [f"element_v1_{index}"],
            "source_sha256": "1" * 64,
            "page_number": index + 1,
            "metadata": {
                "absolute_path": r"C:\private\secret.txt",
                "authorization": "Bearer should-not-leak",
            },
        },
    }


def _request() -> P5Qwen3EmbeddingRequest:
    source_artifact_id = "chunks_v1_fixture"
    return P5Qwen3EmbeddingRequest(
        run_id="run_p5_g07",
        source_ref="source:document/red-team",
        source_artifact_id=source_artifact_id,
        chunks=(
            _chunk(
                index=0,
                text=r"authorization=Bearer hidden C:\internal\document.txt",
                source_artifact_id=source_artifact_id,
            ),
            _chunk(
                index=1,
                text="Second bounded chunk for semantic embedding.",
                source_artifact_id=source_artifact_id,
            ),
        ),
    )


def _config() -> P5Qwen3EmbeddingGateConfig:
    return enabled_p5_qwen3_embedding_gate_config_v1()


class _FixtureProvider:
    def invoke(self, request: Qwen3EmbeddingInvocationRequest) -> Qwen3EmbeddingInvocationResult:
        fixture = DeterministicQwen3EmbeddingProvider().invoke(request)
        return Qwen3EmbeddingInvocationResult(
            vectors=fixture.vectors,
            input_sha256=fixture.input_sha256,
            runtime_profile=Qwen3EmbeddingRuntimeProfile(
                provider_version="1",
                python_version=QWEN3_EMBEDDING_APPROVED_PYTHON_VERSION,
                runtime_python_sha256=QWEN3_EMBEDDING_APPROVED_RUNTIME_PYTHON_SHA256,
                sentence_transformers_version=(
                    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_VERSION
                ),
                sentence_transformers_record_sha256=(
                    QWEN3_EMBEDDING_APPROVED_SENTENCE_TRANSFORMERS_RECORD_SHA256
                ),
                transformers_version=QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_VERSION,
                transformers_record_sha256=(QWEN3_EMBEDDING_APPROVED_TRANSFORMERS_RECORD_SHA256),
                torch_version=QWEN3_EMBEDDING_APPROVED_TORCH_VERSION,
                torch_record_sha256=QWEN3_EMBEDDING_APPROVED_TORCH_RECORD_SHA256,
                base_runtime_manifest_sha256=(
                    QWEN3_EMBEDDING_APPROVED_BASE_RUNTIME_MANIFEST_SHA256
                ),
                base_runtime_integrity_verified=True,
                venv_runtime_manifest_sha256=(
                    QWEN3_EMBEDDING_APPROVED_VENV_RUNTIME_MANIFEST_SHA256
                ),
                venv_runtime_integrity_verified=True,
                distribution_count=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_COUNT,
                distribution_inventory=QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY,
                distribution_inventory_sha256=(
                    QWEN3_EMBEDDING_APPROVED_DISTRIBUTION_INVENTORY_SHA256
                ),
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
                model_id="Qwen/Qwen3-Embedding-0.6B",
                model_revision=QWEN3_EMBEDDING_APPROVED_MODEL_REVISION,
                model_tree_sha256=QWEN3_EMBEDDING_APPROVED_MODEL_TREE_SHA256,
            ),
        )


def _fixture_provider_factory(config: P5Qwen3EmbeddingGateConfig) -> _FixtureProvider:
    del config
    return _FixtureProvider()


def _run_with_fixture(monkeypatch: pytest.MonkeyPatch) -> P5Qwen3EmbeddingResult:
    monkeypatch.setattr(gate_mod, "_local_provider_from_config", _fixture_provider_factory)
    return run_p5_qwen3_embedding_candidate_v1(config=_config(), request=_request())


def test_gate_is_disabled_and_has_no_runtime_authority_by_default() -> None:
    config = default_p5_qwen3_embedding_gate_config_v1()

    assert config.enabled is False
    assert config.allow_network is False
    assert config.allow_model_download is False
    assert config.allow_gpu is False
    with pytest.raises(P5ProviderGateBlockedError, match="disabled by default"):
        run_p5_qwen3_embedding_candidate_v1(config=config, request=_request())


def test_candidate_builds_contract_valid_private_embeddings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_with_fixture(monkeypatch)

    assert len(result.embedded_chunks) == 2
    assert all(validate_embedded_chunk_v1(item) == item for item in result.embedded_chunks)
    assert validate_embedding_manifest_v1(result.embedding_manifest) == result.embedding_manifest
    assert result.embedding_manifest["provider"] == "qwen3_embedding_local"
    assert result.embedding_manifest["dimensions"] == 1024
    assert result.receipt_payload["vector_runtime_output"] is False
    validate_p5_qwen3_embedding_result_binding_v1(request=_request(), result=result)


def test_artifact_planes_are_registered_and_public_projection_is_content_free(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request = _request()
    result = _run_with_fixture(monkeypatch)
    written = write_p5_qwen3_embedding_artifacts_v1(
        out_dir=tmp_path / "out",
        run_id="run_p5_g07",
        task_id="task_p5_g07",
        request=request,
        result=result,
    )

    assert written.unregistered_output_paths == ()
    assert {item["artifact_kind"] for item in written.manifest["artifacts"]} == {
        "qwen3_embedded_chunks",
        "qwen3_embedding_manifest",
        "p5_qwen3_embedding_candidate",
        "p5_qwen3_embedding_evidence",
        "p5_qwen3_embedding_public_safe_projection",
        "p5_qwen3_embedding_receipt",
    }
    visibility = {
        item["artifact_kind"]: item["visibility"] for item in written.manifest["artifacts"]
    }
    assert visibility["qwen3_embedded_chunks"] == "internal"
    assert visibility["qwen3_embedding_manifest"] == "operator"
    assert visibility["p5_qwen3_embedding_evidence"] == "evidence"
    assert visibility["p5_qwen3_embedding_public_safe_projection"] == "public"
    public_text = written.public_projection_path.read_text(encoding="utf-8")
    assert "authorization" not in public_text.lower()
    assert "bearer" not in public_text.lower()
    assert "C:\\internal" not in public_text
    assert '"values"' not in public_text
    assert written.embedded_chunks_path.read_text(encoding="utf-8").count("\n") == 2


def test_repeated_fixture_runs_emit_identical_candidate_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request = _request()
    first_result = _run_with_fixture(monkeypatch)
    second_result = _run_with_fixture(monkeypatch)
    first = write_p5_qwen3_embedding_artifacts_v1(
        out_dir=tmp_path / "first",
        run_id="run_p5_g07",
        task_id="task_p5_g07",
        request=request,
        result=first_result,
    )
    second = write_p5_qwen3_embedding_artifacts_v1(
        out_dir=tmp_path / "second",
        run_id="run_p5_g07",
        task_id="task_p5_g07",
        request=request,
        result=second_result,
    )

    for first_path, second_path in (
        (first.embedded_chunks_path, second.embedded_chunks_path),
        (first.embedding_manifest_path, second.embedding_manifest_path),
        (first.candidate_path, second.candidate_path),
        (first.evidence_path, second.evidence_path),
        (first.public_projection_path, second.public_projection_path),
        (first.receipt_path, second.receipt_path),
    ):
        assert first_path.read_bytes() == second_path.read_bytes()


def test_result_plane_tampering_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run_with_fixture(monkeypatch)
    tampered_evidence = {**result.evidence_payload, "embedded_chunk_count": 99}

    with pytest.raises(P5ProviderGateValidationError, match="not bound"):
        validate_p5_qwen3_embedding_result_binding_v1(
            request=_request(),
            result=replace(result, evidence_payload=tampered_evidence),
        )


def test_extra_fields_and_operator_metadata_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_with_fixture(monkeypatch)
    evidence = {**result.evidence_payload, "authorization": "Bearer hidden"}
    metadata = dict(result.embedding_manifest.get("metadata") or {})
    manifest = {
        **result.embedding_manifest,
        "metadata": {
            **metadata,
            "model_root": r"E:\private\model",
        },
    }

    with pytest.raises(P5ProviderGateValidationError, match="evidence fields"):
        validate_p5_qwen3_embedding_result_binding_v1(
            request=_request(),
            result=replace(result, evidence_payload=evidence),
        )
    with pytest.raises(P5ProviderGateValidationError, match="manifest metadata"):
        validate_p5_qwen3_embedding_result_binding_v1(
            request=_request(),
            result=replace(
                result,
                embedding_manifest=cast("EmbeddingManifestV1", manifest),
            ),
        )


def test_core_contract_failures_use_shared_gate_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_with_fixture(monkeypatch)
    malformed = {**result.embedded_chunks[0], "text_sha256": "0" * 64}

    with pytest.raises(P5ProviderGateValidationError, match="embedded chunk contract"):
        validate_p5_qwen3_embedding_result_binding_v1(
            request=_request(),
            result=replace(
                result,
                embedded_chunks=(
                    cast("EmbeddedChunkV1", malformed),
                    result.embedded_chunks[1],
                ),
            ),
        )


def test_provider_execution_errors_are_normalized(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FailingProvider:
        def invoke(
            self, request: Qwen3EmbeddingInvocationRequest
        ) -> Qwen3EmbeddingInvocationResult:
            del request
            raise Qwen3EmbeddingCandidateExecutionError("private runtime detail")

    def _failing_provider_factory(
        config: P5Qwen3EmbeddingGateConfig,
    ) -> _FailingProvider:
        del config
        return _FailingProvider()

    monkeypatch.setattr(gate_mod, "_local_provider_from_config", _failing_provider_factory)
    with pytest.raises(P5ProviderGateExecutionError, match="candidate execution failed") as exc:
        run_p5_qwen3_embedding_candidate_v1(config=_config(), request=_request())

    assert "private runtime detail" not in str(exc.value)


@pytest.mark.parametrize(
    "config",
    [
        replace(_config(), allow_network=True),
        replace(_config(), allow_model_download=True),
        replace(_config(), allow_gpu=True),
    ],
)
def test_gate_rejects_network_download_and_gpu_authority(
    config: P5Qwen3EmbeddingGateConfig,
) -> None:
    with pytest.raises(P5ProviderGateBlockedError, match="forbids"):
        run_p5_qwen3_embedding_candidate_v1(config=config, request=_request())


def test_source_refs_and_chunk_contracts_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gate_mod, "_local_provider_from_config", _fixture_provider_factory)
    bad_source = replace(_request(), source_ref=r"C:\private\document")
    bad_binding = replace(_request(), source_artifact_id="different")

    with pytest.raises(P5ProviderGateValidationError, match="source_ref"):
        run_p5_qwen3_embedding_candidate_v1(config=_config(), request=bad_source)
    with pytest.raises(P5ProviderGateValidationError, match="source artifact binding"):
        run_p5_qwen3_embedding_candidate_v1(config=_config(), request=bad_binding)


def test_mixed_source_artifact_kinds_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gate_mod, "_local_provider_from_config", _fixture_provider_factory)
    request = _request()
    second = dict(request.chunks[1])
    second_source = dict(cast("dict[str, object]", second["source"]))
    second_source["source_artifact_kind"] = "elements"
    second["source"] = second_source

    with pytest.raises(P5ProviderGateValidationError, match="source artifact kind binding"):
        run_p5_qwen3_embedding_candidate_v1(
            config=_config(),
            request=replace(request, chunks=(request.chunks[0], second)),
        )


def test_embedded_source_kind_and_page_tampering_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_with_fixture(monkeypatch)
    first = dict(result.embedded_chunks[0])
    source = dict(cast("dict[str, object]", first["source"]))
    source["page_number"] = 99
    first["source"] = source

    with pytest.raises(P5ProviderGateValidationError, match="chunk binding"):
        validate_p5_qwen3_embedding_result_binding_v1(
            request=_request(),
            result=replace(
                result,
                embedded_chunks=(
                    cast("EmbeddedChunkV1", first),
                    result.embedded_chunks[1],
                ),
            ),
        )


def test_writer_rejects_cross_run_artifact_binding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(P5ProviderGateValidationError, match="run_id does not match"):
        write_p5_qwen3_embedding_artifacts_v1(
            out_dir=tmp_path / "out",
            run_id="different_run",
            task_id="task_p5_g07",
            request=_request(),
            result=_run_with_fixture(monkeypatch),
        )


@pytest.mark.parametrize(
    "config",
    [
        replace(_config(), model_revision="operator-self-asserted"),
        replace(_config(), expected_model_tree_sha256="0" * 64),
        replace(_config(), expected_python_version="3.12.7"),
        replace(_config(), expected_runtime_python_sha256="0" * 64),
        replace(_config(), expected_pyvenv_config_sha256="0" * 64),
        replace(_config(), expected_base_runtime_manifest_sha256="0" * 64),
        replace(_config(), expected_venv_runtime_manifest_sha256="0" * 64),
        replace(_config(), expected_distribution_count=29),
        replace(_config(), expected_distribution_inventory_sha256="0" * 64),
        replace(_config(), expected_sentence_transformers_version="5.6.1"),
        replace(_config(), expected_transformers_version="4.57.7"),
        replace(_config(), expected_torch_version="2.13.1"),
    ],
)
def test_enabled_gate_rejects_nonapproved_runtime_identity(
    config: P5Qwen3EmbeddingGateConfig,
) -> None:
    with pytest.raises(P5ProviderGateValidationError, match="not code-approved"):
        run_p5_qwen3_embedding_candidate_v1(config=config, request=_request())


def test_gate_rejects_contradictory_cuda_visibility_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ContradictoryProvider:
        def invoke(
            self, request: Qwen3EmbeddingInvocationRequest
        ) -> Qwen3EmbeddingInvocationResult:
            valid = _FixtureProvider().invoke(request)
            return replace(
                valid,
                runtime_profile=replace(valid.runtime_profile, cuda_available=True),
            )

    def _provider_factory(_config: P5Qwen3EmbeddingGateConfig) -> _ContradictoryProvider:
        return _ContradictoryProvider()

    monkeypatch.setattr(
        gate_mod,
        "_local_provider_from_config",
        _provider_factory,
    )

    with pytest.raises(P5ProviderGateExecutionError, match="runtime profile is not approved"):
        run_p5_qwen3_embedding_candidate_v1(config=_config(), request=_request())


@pytest.mark.parametrize(
    "mutation",
    ["venv_manifest", "venv_integrity", "distribution_inventory"],
)
def test_gate_rejects_unapproved_venv_or_distribution_identity(
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
) -> None:
    class _TamperedProvider:
        def invoke(
            self, request: Qwen3EmbeddingInvocationRequest
        ) -> Qwen3EmbeddingInvocationResult:
            valid = _FixtureProvider().invoke(request)
            runtime = valid.runtime_profile
            if mutation == "venv_manifest":
                runtime = replace(runtime, venv_runtime_manifest_sha256="0" * 64)
            elif mutation == "venv_integrity":
                runtime = replace(runtime, venv_runtime_integrity_verified=False)
            else:
                runtime = replace(
                    runtime, distribution_inventory=runtime.distribution_inventory[:-1]
                )
            return replace(valid, runtime_profile=runtime)

    def _provider_factory(_config: P5Qwen3EmbeddingGateConfig) -> _TamperedProvider:
        return _TamperedProvider()

    monkeypatch.setattr(gate_mod, "_local_provider_from_config", _provider_factory)

    with pytest.raises(P5ProviderGateExecutionError, match="runtime profile is not approved"):
        run_p5_qwen3_embedding_candidate_v1(config=_config(), request=_request())


def test_no_vector_runtime_or_provider_artifact_is_emitted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    written = write_p5_qwen3_embedding_artifacts_v1(
        out_dir=tmp_path / "out",
        run_id="run_p5_g07",
        task_id="task_p5_g07",
        request=_request(),
        result=_run_with_fixture(monkeypatch),
    )
    names = {path.name for path in written.out_dir.iterdir()}

    assert "vectors.jsonl" not in names
    assert "embeddings.jsonl" not in names
    assert "provider_response.json" not in names
    assert "destination_write_result.json" not in names
    assert "vector_runtime_output.json" not in names
    receipt = json.loads(written.receipt_path.read_text(encoding="utf-8"))
    assert receipt["retrieval_performed"] is False
    assert receipt["vector_runtime_output"] is False


def test_real_qwen3_embedding_selected_corpus_when_external_runtime_is_enabled(
    tmp_path: Path,
) -> None:
    if os.environ.get("ZEPHYR_QWEN3_EMBEDDING_REAL_TEST") != "1":
        pytest.skip("real Qwen3 embedding fixture requires explicit external runtime opt-in")
    required = {
        "external_runtime_root": os.environ.get("ZEPHYR_QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT"),
        "runtime_python": os.environ.get("ZEPHYR_QWEN3_EMBEDDING_RUNTIME_PYTHON"),
        "model_root": os.environ.get("ZEPHYR_QWEN3_EMBEDDING_MODEL_ROOT"),
        "temp_root": os.environ.get("ZEPHYR_QWEN3_EMBEDDING_TEMP_ROOT"),
    }
    if any(value is None for value in required.values()):
        pytest.fail("all explicit Qwen3 embedding external runtime facts are required")
    model_root = Path(cast("str", required["model_root"]))
    repo_root = Path(__file__).resolve().parents[6]
    assert not model_root.resolve().is_relative_to(repo_root)
    source_artifact_id = "chunks_v1_real_qwen3"
    request = P5Qwen3EmbeddingRequest(
        run_id="run-real-p5g07",
        source_ref="source:real-qwen3-selected",
        source_artifact_id=source_artifact_id,
        chunks=tuple(
            _chunk(index=index, text=text, source_artifact_id=source_artifact_id)
            for index, text in enumerate(
                (
                    "The cat sits on the mat.",
                    "A feline rests on a rug.",
                    "Quarterly revenue increased after the product launch.",
                )
            )
        ),
    )
    config = enabled_p5_qwen3_embedding_gate_config_v1(
        external_runtime_root=Path(cast("str", required["external_runtime_root"])),
        runtime_python=Path(cast("str", required["runtime_python"])),
        model_root=model_root,
        temp_root=Path(cast("str", required["temp_root"])),
        timeout_ms=2_700_000,
    )

    first = run_p5_qwen3_embedding_candidate_v1(config=config, request=request)
    second = run_p5_qwen3_embedding_candidate_v1(config=config, request=request)
    assert first == second
    vectors = [item["embedding"]["values"] for item in first.embedded_chunks]
    similar = sum(left * right for left, right in zip(vectors[0], vectors[1], strict=True))
    unrelated = sum(left * right for left, right in zip(vectors[0], vectors[2], strict=True))
    assert math.isfinite(similar)
    assert math.isfinite(unrelated)
    assert similar > unrelated
    written = write_p5_qwen3_embedding_artifacts_v1(
        out_dir=tmp_path,
        run_id="run-real-p5g07",
        task_id="task-real-p5g07",
        request=request,
        result=first,
    )
    assert written.unregistered_output_paths == ()
    assert str(model_root) not in written.evidence_path.read_text(encoding="utf-8")
    assert str(model_root) not in written.public_projection_path.read_text(encoding="utf-8")

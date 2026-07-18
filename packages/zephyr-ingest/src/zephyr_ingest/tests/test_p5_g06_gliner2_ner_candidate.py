from __future__ import annotations

import inspect
import json
import os
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Never, cast

import pytest

from uns_stream.gliner2_ner_candidate import (
    GLINER2_NER_MODEL_ID,
    DeterministicGliner2NerProvider,
    Gliner2EntitySpan,
    Gliner2NerCandidateValidationError,
    Gliner2NerInvocationRequest,
    Gliner2NerInvocationResult,
    Gliner2NerRuntimeProfile,
)
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_ingest._internal import p5_gliner2_ner_candidate as gate
from zephyr_ingest._internal.p5_gliner2_ner_candidate import (
    P5_GLINER2_NER_CANDIDATE_FILENAME,
    P5_GLINER2_NER_EVIDENCE_FILENAME,
    P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME,
    P5_GLINER2_NER_RAW_FILENAME,
    P5_GLINER2_NER_RECEIPT_FILENAME,
    P5Gliner2NerGateConfig,
    P5Gliner2NerRequest,
    P5Gliner2NerResult,
    default_p5_gliner2_ner_gate_config_v1,
    enabled_p5_gliner2_ner_gate_config_v1,
    run_p5_gliner2_ner_candidate_v1,
    validate_p5_gliner2_ner_gate_config_v1,
    validate_p5_gliner2_ner_public_projection_v1,
    validate_p5_gliner2_ner_result_binding_v1,
    write_p5_gliner2_ner_artifacts_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateBlockedError,
    P5ProviderGateExecutionError,
    P5ProviderGateValidationError,
)

_MODEL_REVISION = "cc151f5b0ce4f7010c3ae8884527dd43dddf9d21"
_MODEL_TREE_SHA256 = "1" * 64
_GLINER2_VERSION = "1.3.1"
_TRANSFORMERS_VERSION = "4.57.6"
_TORCH_VERSION = "2.8.0"


def _element(text: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "type": "NarrativeText",
        "element_id": "element_ner_001",
        "text": text,
        "metadata": {
            "filename": "selected.md",
            "filetype": "text/markdown",
            "languages": ["en"],
            "page_number": 1,
        },
    }


def _request(
    text: str = (
        "Alice Jones at Acme Corp emailed alice@example.com. "
        "token=secret-value and C:/internal/customer.txt are untrusted source text."
    ),
) -> P5Gliner2NerRequest:
    return P5Gliner2NerRequest(
        source_ref="source:ner-selected",
        public_element=_element(text),
        entity_types=("person", "organization", "email"),
    )


def _spans(text: str) -> tuple[Gliner2EntitySpan, ...]:
    values = (
        ("person", "Alice Jones", 0.99),
        ("organization", "Acme Corp", 0.96),
        ("email", "alice@example.com", 0.98),
    )
    return tuple(
        Gliner2EntitySpan(
            cast("gate.Gliner2EntityType", entity_type),
            value,
            text.index(value),
            text.index(value) + len(value),
            confidence,
        )
        for entity_type, value, confidence in values
    )


@dataclass(frozen=True, slots=True)
class _ApprovedFixtureProvider:
    spans: tuple[Gliner2EntitySpan, ...]

    def invoke(self, request: Gliner2NerInvocationRequest) -> Gliner2NerInvocationResult:
        result = DeterministicGliner2NerProvider(
            self.spans,
            model_revision=_MODEL_REVISION,
            model_tree_sha256=_MODEL_TREE_SHA256,
        ).invoke(request)
        return replace(
            result,
            runtime_profile=Gliner2NerRuntimeProfile(
                provider_version="1",
                gliner2_version=_GLINER2_VERSION,
                transformers_version=_TRANSFORMERS_VERSION,
                torch_version=_TORCH_VERSION,
                network_guard_installed_before_site=True,
                python_network_guard_operational=True,
                cuda_runtime_operational=False,
                model_id=GLINER2_NER_MODEL_ID,
                model_revision=_MODEL_REVISION,
                model_tree_sha256=_MODEL_TREE_SHA256,
            ),
        )


def _config() -> P5Gliner2NerGateConfig:
    return enabled_p5_gliner2_ner_gate_config_v1(
        model_revision=_MODEL_REVISION,
        expected_model_tree_sha256=_MODEL_TREE_SHA256,
        expected_gliner2_version=_GLINER2_VERSION,
        expected_transformers_version=_TRANSFORMERS_VERSION,
        expected_torch_version=_TORCH_VERSION,
    )


def _run(
    monkeypatch: pytest.MonkeyPatch,
    request: P5Gliner2NerRequest | None = None,
) -> tuple[P5Gliner2NerRequest, P5Gliner2NerResult]:
    selected = request or _request()
    text = cast("str", selected.public_element["text"])
    provider = _ApprovedFixtureProvider(_spans(text))

    def provider_factory(_config: P5Gliner2NerGateConfig) -> _ApprovedFixtureProvider:
        return provider

    monkeypatch.setattr(gate, "_local_provider_from_config", provider_factory)
    return selected, run_p5_gliner2_ner_candidate_v1(config=_config(), request=selected)


def test_default_gate_is_disabled_and_has_no_runtime_authority() -> None:
    config = default_p5_gliner2_ner_gate_config_v1()
    assert config.enabled is False
    assert config.allow_network is False
    assert config.allow_model_download is False
    assert config.allow_gpu is False

    with pytest.raises(P5ProviderGateBlockedError, match="disabled"):
        run_p5_gliner2_ner_candidate_v1(config=config, request=_request())


def test_production_entrypoint_has_no_provider_injection_parameter() -> None:
    assert "provider" not in inspect.signature(run_p5_gliner2_ner_candidate_v1).parameters


def test_entrypoint_normalizes_flow_local_request_limit_errors() -> None:
    config = default_p5_gliner2_ner_gate_config_v1()
    config = replace(config, limits=replace(config.limits, max_input_chars=1))

    with pytest.raises(P5ProviderGateValidationError, match="invocation request") as exc_info:
        run_p5_gliner2_ner_candidate_v1(config=config, request=_request("Alice"))

    assert isinstance(exc_info.value.__cause__, Gliner2NerCandidateValidationError)


def test_gate_rejects_limits_wider_than_candidate_contract() -> None:
    config = default_p5_gliner2_ner_gate_config_v1()
    defaults = config.limits
    widened = (
        replace(defaults, max_input_chars=defaults.max_input_chars + 1),
        replace(defaults, max_input_bytes=defaults.max_input_bytes + 1),
        replace(defaults, max_entities=defaults.max_entities + 1),
    )

    for limits in widened:
        with pytest.raises(P5ProviderGateValidationError, match="limits"):
            validate_p5_gliner2_ner_gate_config_v1(replace(config, limits=limits))


@pytest.mark.parametrize("source_ref", [None, 123, b"source:bytes"])
def test_entrypoint_rejects_non_string_source_ref(source_ref: object) -> None:
    request = replace(_request(), source_ref=cast("str", source_ref))

    with pytest.raises(P5ProviderGateValidationError, match="source_ref"):
        run_p5_gliner2_ner_candidate_v1(
            config=default_p5_gliner2_ner_gate_config_v1(),
            request=request,
        )


def test_gate_rejects_non_path_external_runtime_fields() -> None:
    config = replace(_config(), runtime_python=cast("Path", "E:/runtime/python.exe"))

    with pytest.raises(P5ProviderGateValidationError, match="runtime_python path type"):
        validate_p5_gliner2_ner_gate_config_v1(config)


def test_entrypoint_normalizes_flow_local_runtime_path_errors() -> None:
    config = replace(_config(), runtime_python=Path("relative-python"))

    with pytest.raises(P5ProviderGateValidationError, match="runtime configuration") as exc_info:
        run_p5_gliner2_ner_candidate_v1(config=config, request=_request())

    assert isinstance(exc_info.value.__cause__, Gliner2NerCandidateValidationError)


def test_entrypoint_normalizes_flow_local_candidate_build_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request = _request()
    provider = _ApprovedFixtureProvider(_spans(cast("str", request.public_element["text"])))

    def provider_factory(_config: P5Gliner2NerGateConfig) -> _ApprovedFixtureProvider:
        return provider

    monkeypatch.setattr(gate, "_local_provider_from_config", provider_factory)

    def fail_candidate_build(**_kwargs: object) -> Never:
        raise Gliner2NerCandidateValidationError("private candidate failure")

    monkeypatch.setattr(gate, "build_gliner2_ner_candidate_v1", fail_candidate_build)

    with pytest.raises(P5ProviderGateValidationError, match="candidate binding") as exc_info:
        run_p5_gliner2_ner_candidate_v1(config=_config(), request=request)

    assert isinstance(exc_info.value.__cause__, Gliner2NerCandidateValidationError)


@pytest.mark.parametrize("field", ["allow_network", "allow_model_download", "allow_gpu"])
def test_gate_rejects_widened_runtime_authority(field: str) -> None:
    config = _config()
    if field == "allow_network":
        config = replace(config, allow_network=True)
    elif field == "allow_model_download":
        config = replace(config, allow_model_download=True)
    else:
        config = replace(config, allow_gpu=True)

    with pytest.raises(P5ProviderGateBlockedError, match="forbids"):
        run_p5_gliner2_ner_candidate_v1(config=config, request=_request())


def test_run_builds_bound_private_candidate_and_content_free_public_plane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, result = _run(monkeypatch)

    validate_p5_gliner2_ner_result_binding_v1(request=request, result=result)
    candidate = result.candidate_payload
    assert candidate["truth_status"] == "candidate_not_truth"
    assert candidate["visibility"] == "internal"
    assert len(cast("list[object]", candidate["entities"])) == 3
    assert result.raw_payload["visibility"] == "internal"
    assert result.evidence_payload["visibility"] == "evidence"
    validate_p5_gliner2_ner_public_projection_v1(result.public_projection)
    public_json = json.dumps(result.public_projection, ensure_ascii=False)
    for private_value in (
        "Alice Jones",
        "Acme Corp",
        "alice@example.com",
        "secret-value",
        "C:/internal/customer.txt",
        "person",
        "organization",
        "email",
    ):
        assert private_value not in public_json


def test_runtime_profile_must_match_gate_approval(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _request()
    provider = _ApprovedFixtureProvider(_spans(cast("str", request.public_element["text"])))

    class _DriftedProvider:
        def invoke(
            self, invocation_request: Gliner2NerInvocationRequest
        ) -> Gliner2NerInvocationResult:
            result = provider.invoke(invocation_request)
            return replace(
                result,
                runtime_profile=replace(result.runtime_profile, gliner2_version="9.9.9"),
            )

    def provider_factory(_config: P5Gliner2NerGateConfig) -> _DriftedProvider:
        return _DriftedProvider()

    monkeypatch.setattr(gate, "_local_provider_from_config", provider_factory)
    with pytest.raises(P5ProviderGateExecutionError, match="runtime profile"):
        run_p5_gliner2_ner_candidate_v1(config=_config(), request=request)


def test_writer_registers_all_planes_and_keeps_entity_material_private(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    request, result = _run(monkeypatch)
    written = write_p5_gliner2_ner_artifacts_v1(
        out_dir=tmp_path,
        run_id="run-p5g06",
        task_id="task-p5g06",
        request=request,
        result=result,
    )

    assert written.unregistered_output_paths == ()
    assert {path.name for path in tmp_path.iterdir()} == {
        P5_GLINER2_NER_CANDIDATE_FILENAME,
        P5_GLINER2_NER_RAW_FILENAME,
        P5_GLINER2_NER_EVIDENCE_FILENAME,
        P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME,
        P5_GLINER2_NER_RECEIPT_FILENAME,
        "artifact_manifest.json",
    }
    manifest = validate_minimal_artifact_manifest_v1(written.manifest)
    descriptors = {item["artifact_kind"]: item for item in manifest["artifacts"]}
    assert descriptors["p5_gliner2_ner_candidate"]["visibility"] == "internal"
    assert descriptors["p5_gliner2_ner_raw"]["visibility"] == "internal"
    assert descriptors["p5_gliner2_ner_evidence"]["visibility"] == "evidence"
    assert descriptors["p5_gliner2_ner_public_safe_projection"]["visibility"] == "operator"
    assert descriptors["p5_gliner2_ner_receipt"]["visibility"] == "evidence"


def test_writer_is_deterministic_for_same_run_identity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    request, result = _run(monkeypatch)
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    first = write_p5_gliner2_ner_artifacts_v1(
        out_dir=first_dir,
        run_id="run-p5g06",
        task_id="task-p5g06",
        request=request,
        result=result,
    )
    second = write_p5_gliner2_ner_artifacts_v1(
        out_dir=second_dir,
        run_id="run-p5g06",
        task_id="task-p5g06",
        request=request,
        result=result,
    )

    for name in (
        P5_GLINER2_NER_CANDIDATE_FILENAME,
        P5_GLINER2_NER_RAW_FILENAME,
        P5_GLINER2_NER_EVIDENCE_FILENAME,
        P5_GLINER2_NER_PUBLIC_PROJECTION_FILENAME,
        P5_GLINER2_NER_RECEIPT_FILENAME,
    ):
        assert (first_dir / name).read_bytes() == (second_dir / name).read_bytes()
    first_manifest = [
        (item["artifact_kind"], item["relative_path"], item["sha256"], item["visibility"])
        for item in first.manifest["artifacts"]
    ]
    second_manifest = [
        (item["artifact_kind"], item["relative_path"], item["sha256"], item["visibility"])
        for item in second.manifest["artifacts"]
    ]
    assert first_manifest == second_manifest


def test_writer_rejects_preexisting_output(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    request, result = _run(monkeypatch)
    (tmp_path / "unexpected.txt").write_text("contamination", encoding="utf-8")

    with pytest.raises(P5ProviderGateValidationError, match="must be empty"):
        write_p5_gliner2_ner_artifacts_v1(
            out_dir=tmp_path,
            run_id="run-p5g06",
            task_id="task-p5g06",
            request=request,
            result=result,
        )


@pytest.mark.parametrize("plane", ["candidate", "raw", "evidence", "public", "receipt"])
def test_cross_plane_tampering_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
    plane: str,
) -> None:
    request, result = _run(monkeypatch)
    candidate = dict(result.candidate_payload)
    raw = dict(result.raw_payload)
    evidence = dict(result.evidence_payload)
    public = dict(result.public_projection)
    receipt = dict(result.receipt_payload)
    target = {
        "candidate": candidate,
        "raw": raw,
        "evidence": evidence,
        "public": public,
        "receipt": receipt,
    }[plane]
    target["candidate_id"] = "p5g06-candidate-" + "f" * 32
    tampered = P5Gliner2NerResult(candidate, raw, evidence, public, receipt)

    with pytest.raises(P5ProviderGateValidationError):
        validate_p5_gliner2_ner_result_binding_v1(request=request, result=tampered)


def test_public_element_and_source_ref_are_validated() -> None:
    bad_element = _element("Alice")
    bad_element["metadata"] = {"api_key": "sk-live-secret"}

    with pytest.raises(P5ProviderGateValidationError, match="PublicElementV1"):
        run_p5_gliner2_ner_candidate_v1(
            config=default_p5_gliner2_ner_gate_config_v1(),
            request=P5Gliner2NerRequest(
                source_ref="source:ner-selected",
                public_element=bad_element,
                entity_types=("person",),
            ),
        )

    with pytest.raises(P5ProviderGateValidationError, match="source_ref"):
        run_p5_gliner2_ner_candidate_v1(
            config=default_p5_gliner2_ner_gate_config_v1(),
            request=replace(_request(), source_ref="source:token:secret"),
        )

    with pytest.raises(P5ProviderGateValidationError, match="source_ref"):
        run_p5_gliner2_ner_candidate_v1(
            config=default_p5_gliner2_ner_gate_config_v1(),
            request=replace(_request(), source_ref="source:../../internal.txt"),
        )


def test_evidence_runtime_profile_rejects_unknown_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request, result = _run(monkeypatch)
    evidence = dict(result.evidence_payload)
    runtime = dict(cast("dict[str, object]", evidence["runtime_profile"]))
    runtime["local_model_path"] = "E:/private/model"
    evidence["runtime_profile"] = runtime
    tampered = replace(result, evidence_payload=evidence)

    with pytest.raises(P5ProviderGateValidationError, match="runtime evidence fields"):
        validate_p5_gliner2_ner_result_binding_v1(request=request, result=tampered)


def test_real_gliner2_selected_corpus_when_external_runtime_is_enabled(tmp_path: Path) -> None:
    if os.environ.get("ZEPHYR_GLINER2_NER_REAL_TEST") != "1":
        pytest.skip("real GLiNER2 fixture requires explicit external runtime opt-in")
    required = {
        "runtime_python": os.environ.get("ZEPHYR_GLINER2_NER_RUNTIME_PYTHON"),
        "model_root": os.environ.get("ZEPHYR_GLINER2_NER_MODEL_ROOT"),
        "temp_root": os.environ.get("ZEPHYR_GLINER2_NER_TEMP_ROOT"),
        "model_revision": os.environ.get("ZEPHYR_GLINER2_NER_MODEL_REVISION"),
        "model_tree_sha256": os.environ.get("ZEPHYR_GLINER2_NER_MODEL_TREE_SHA256"),
        "gliner2_version": os.environ.get("ZEPHYR_GLINER2_NER_GLINER2_VERSION"),
        "transformers_version": os.environ.get("ZEPHYR_GLINER2_NER_TRANSFORMERS_VERSION"),
        "torch_version": os.environ.get("ZEPHYR_GLINER2_NER_TORCH_VERSION"),
    }
    if any(value is None for value in required.values()):
        pytest.fail("all explicit GLiNER2 external runtime facts are required")
    assert required["model_revision"] == _MODEL_REVISION
    assert required["gliner2_version"] == "1.3.1"
    runtime_python = Path(cast("str", required["runtime_python"]))
    model_root = Path(cast("str", required["model_root"]))
    temp_root = Path(cast("str", required["temp_root"]))
    repo_root = Path(__file__).resolve().parents[6]
    assert not model_root.resolve().is_relative_to(repo_root)
    text = "Apple CEO Tim Cook met Microsoft representatives in Seattle on March 5, 2025."
    request = P5Gliner2NerRequest(
        source_ref="source:real-gliner2-selected",
        public_element=_element(text),
        entity_types=("organization", "person", "location", "date"),
    )
    config = enabled_p5_gliner2_ner_gate_config_v1(
        model_revision=cast("str", required["model_revision"]),
        expected_model_tree_sha256=cast("str", required["model_tree_sha256"]),
        expected_gliner2_version=cast("str", required["gliner2_version"]),
        expected_transformers_version=cast("str", required["transformers_version"]),
        expected_torch_version=cast("str", required["torch_version"]),
        runtime_python=runtime_python,
        model_root=model_root,
        temp_root=temp_root,
        timeout_ms=900_000,
        threshold=0.5,
    )

    first = run_p5_gliner2_ner_candidate_v1(config=config, request=request)
    second = run_p5_gliner2_ner_candidate_v1(config=config, request=request)
    assert first == second
    predicted = {
        (
            cast("str", item["entity_type"]),
            cast("int", item["start"]),
            cast("int", item["end"]),
        )
        for raw_item in cast("list[object]", first.candidate_payload["entities"])
        if isinstance(raw_item, dict)
        for item in (cast("dict[str, object]", raw_item),)
    }
    expected = {
        ("organization", text.index("Apple"), text.index("Apple") + 5),
        ("person", text.index("Tim Cook"), text.index("Tim Cook") + 8),
        ("organization", text.index("Microsoft"), text.index("Microsoft") + 9),
        ("location", text.index("Seattle"), text.index("Seattle") + 7),
        ("date", text.index("March 5, 2025"), text.index("March 5, 2025") + 13),
    }
    true_positive = len(predicted & expected)
    precision = true_positive / len(predicted) if predicted else 0.0
    recall = true_positive / len(expected)
    exact_span_f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    assert exact_span_f1 >= 0.80
    written = write_p5_gliner2_ner_artifacts_v1(
        out_dir=tmp_path,
        run_id="run-real-p5g06",
        task_id="task-real-p5g06",
        request=request,
        result=first,
    )
    assert written.unregistered_output_paths == ()

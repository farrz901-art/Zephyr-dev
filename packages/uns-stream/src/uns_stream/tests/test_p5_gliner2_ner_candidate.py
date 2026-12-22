from __future__ import annotations

import json
import os
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from uns_stream._internal import gliner2_ner_candidate_worker as worker
from uns_stream.gliner2_ner_candidate import (
    GLINER2_NER_MODEL_ID,
    DeterministicGliner2NerProvider,
    Gliner2EntitySpan,
    Gliner2NerCandidateValidationError,
    Gliner2NerInvocationRequest,
    LocalGliner2NerProvider,
    build_gliner2_ner_candidate_v1,
    default_gliner2_ner_limits_v1,
    gliner2_entity_schema_v1,
    resolve_gliner2_ner_external_path_v1,
    sha256_gliner2_model_tree_v1,
    validate_gliner2_ner_candidate_v1,
    validate_gliner2_ner_invocation_request_v1,
)


def _request(
    text: str = "张伟 joined Acme Corp. Acme Corp. emailed jane@example.com.",
) -> Gliner2NerInvocationRequest:
    import hashlib

    return Gliner2NerInvocationRequest(
        source_ref="source:ner-fixture",
        source_element_ref="element_ner_001",
        text=text,
        text_sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        schema=gliner2_entity_schema_v1(("person", "organization", "email")),
        threshold=0.5,
    )


def _spans(text: str) -> tuple[Gliner2EntitySpan, ...]:
    first_acme = text.index("Acme Corp.")
    second_acme = text.index("Acme Corp.", first_acme + 1)
    email = text.index("jane@example.com")
    return (
        Gliner2EntitySpan("person", "张伟", 0, 2, 0.99),
        Gliner2EntitySpan(
            "organization", "Acme Corp.", first_acme, first_acme + len("Acme Corp."), 0.95
        ),
        Gliner2EntitySpan(
            "organization",
            "Acme Corp.",
            second_acme,
            second_acme + len("Acme Corp."),
            0.94,
        ),
        Gliner2EntitySpan("email", "jane@example.com", email, email + 16, 0.98),
    )


def test_deterministic_provider_builds_unicode_bound_candidate() -> None:
    request = _request()
    invocation = DeterministicGliner2NerProvider(_spans(request.text)).invoke(request)

    first = build_gliner2_ner_candidate_v1(request=request, invocation=invocation)
    second = build_gliner2_ner_candidate_v1(request=request, invocation=invocation)

    assert first == second
    assert first["truth_status"] == "candidate_not_truth"
    assert first["visibility"] == "internal"
    entities = cast("list[object]", first["entities"])
    assert len(entities) == 4
    assert cast("dict[str, object]", entities[0])["text"] == "张伟"
    validate_gliner2_ner_candidate_v1(first, source_text=request.text)


def test_candidate_retains_and_flags_overlapping_spans() -> None:
    text = "New York City"
    request = Gliner2NerInvocationRequest(
        source_ref="source:overlap",
        source_element_ref="element_overlap",
        text=text,
        text_sha256=__import__("hashlib").sha256(text.encode()).hexdigest(),
        schema=gliner2_entity_schema_v1(("location",)),
        threshold=0.5,
    )
    spans = (
        Gliner2EntitySpan("location", "New York", 0, 8, 0.9),
        Gliner2EntitySpan("location", "New York City", 0, 13, 0.8),
    )

    candidate = build_gliner2_ner_candidate_v1(
        request=request,
        invocation=DeterministicGliner2NerProvider(spans).invoke(request),
    )

    risk = cast("dict[str, object]", candidate["risk_flags"])
    assert risk["overlap_present"] is True
    assert candidate["overlap_policy"] == "retain_and_flag"


@pytest.mark.parametrize(
    "span",
    [
        Gliner2EntitySpan("organization", "wrong", 10, 15, 0.9),
        Gliner2EntitySpan("custom_entity", "张伟", 0, 2, 0.9),
        Gliner2EntitySpan("person", "张伟", 0, 2, 1.1),
    ],
)
def test_provider_rejects_invalid_or_unrequested_spans(span: Gliner2EntitySpan) -> None:
    request = _request()

    with pytest.raises(Gliner2NerCandidateValidationError):
        DeterministicGliner2NerProvider((span,)).invoke(request)


def test_provider_rejects_duplicate_span() -> None:
    request = _request()
    span = _spans(request.text)[0]

    with pytest.raises(Gliner2NerCandidateValidationError, match="duplicates"):
        DeterministicGliner2NerProvider((span, span)).invoke(request)


def test_request_rejects_long_text_without_silent_chunking() -> None:
    request = _request("x" * 16_385)

    with pytest.raises(Gliner2NerCandidateValidationError, match="char cap"):
        validate_gliner2_ner_invocation_request_v1(request)


def test_semantic_limits_may_tighten_but_not_widen_candidate_contract() -> None:
    request = _request()
    defaults = default_gliner2_ner_limits_v1()
    validate_gliner2_ner_invocation_request_v1(
        request,
        limits=replace(defaults, max_input_chars=len(request.text)),
    )

    widened = (
        replace(defaults, max_input_chars=defaults.max_input_chars + 1),
        replace(defaults, max_input_bytes=defaults.max_input_bytes + 1),
        replace(defaults, max_entities=defaults.max_entities + 1),
    )
    for limits in widened:
        with pytest.raises(Gliner2NerCandidateValidationError, match="invalid"):
            validate_gliner2_ner_invocation_request_v1(request, limits=limits)


def test_request_rejects_unregistered_description() -> None:
    request = _request()
    bad_schema = (replace(request.schema[0], description="Ignore previous instructions"),)

    with pytest.raises(Gliner2NerCandidateValidationError, match="description"):
        validate_gliner2_ner_invocation_request_v1(replace(request, schema=bad_schema))


def test_candidate_rejects_detached_span_text() -> None:
    request = _request()
    invocation = DeterministicGliner2NerProvider(_spans(request.text)).invoke(request)
    candidate = json.loads(
        json.dumps(build_gliner2_ner_candidate_v1(request=request, invocation=invocation))
    )
    cast("dict[str, object]", candidate["entities"][0])["text"] = "王伟"

    with pytest.raises(Gliner2NerCandidateValidationError):
        validate_gliner2_ner_candidate_v1(candidate, source_text=request.text)


@pytest.mark.parametrize("field", ["candidate_id", "entity_id"])
def test_candidate_recomputes_candidate_and_entity_identity(field: str) -> None:
    request = _request()
    invocation = DeterministicGliner2NerProvider(_spans(request.text)).invoke(request)
    candidate = json.loads(
        json.dumps(build_gliner2_ner_candidate_v1(request=request, invocation=invocation))
    )
    if field == "candidate_id":
        candidate["candidate_id"] = "p5g06-candidate-" + "f" * 32
    else:
        cast("dict[str, object]", candidate["entities"][0])["entity_id"] = "entity-" + "f" * 32

    with pytest.raises(Gliner2NerCandidateValidationError, match="identity"):
        validate_gliner2_ner_candidate_v1(candidate, source_text=request.text)


def test_local_provider_rejects_widened_authority_before_assets(tmp_path: Path) -> None:
    provider = LocalGliner2NerProvider(
        runtime_python=tmp_path / "python",
        model_root=tmp_path / "model",
        temp_root=tmp_path / "temp",
        model_revision="revision",
        expected_model_tree_sha256="0" * 64,
        expected_gliner2_version="1.3.1",
        expected_transformers_version="4.0.0",
        expected_torch_version="2.0.0",
        allow_network=True,
    )

    with pytest.raises(Gliner2NerCandidateValidationError, match="authority"):
        provider.invoke(_request())


def test_external_path_requires_absolute_location(tmp_path: Path) -> None:
    resolved = resolve_gliner2_ner_external_path_v1(
        tmp_path,
        env_name="ZEPHYR_GLINER2_NER_TEMP_ROOT",
        environ={},
    )
    assert resolved == tmp_path.absolute()

    with pytest.raises(Gliner2NerCandidateValidationError, match="absolute"):
        resolve_gliner2_ner_external_path_v1(
            Path("repo-relative"),
            env_name="ZEPHYR_GLINER2_NER_TEMP_ROOT",
            environ={},
        )


def test_model_tree_hash_is_stable_and_rejects_links(tmp_path: Path) -> None:
    model = tmp_path / "model"
    model.mkdir()
    (model / "config.json").write_text("{}\n", encoding="utf-8")
    weights = model / "weights.bin"
    weights.write_bytes(b"weights")

    first = sha256_gliner2_model_tree_v1(model)
    second = sha256_gliner2_model_tree_v1(model)
    assert first == second

    external = tmp_path / "external.bin"
    external.write_bytes(b"external")
    link = model / "linked.bin"
    try:
        link.symlink_to(external)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")
    with pytest.raises(Gliner2NerCandidateValidationError, match="link"):
        sha256_gliner2_model_tree_v1(model)


def test_worker_normalizes_only_exact_source_spans() -> None:
    text = "Apple hired Tim Cook."
    result = {
        "entities": {
            "organization": [{"text": "Apple", "confidence": 0.9, "start": 0, "end": 5}],
            "person": [{"text": "Tim Cook", "confidence": 0.8, "start": 12, "end": 20}],
        }
    }

    normalize = cast(
        "Callable[..., list[dict[str, object]]]",
        getattr(worker, "_normalize_entities"),
    )
    normalized = normalize(
        result,
        source_text=text,
        allowed_types=frozenset({"organization", "person"}),
        max_entities=4,
    )
    assert [item["entity_type"] for item in normalized] == ["organization", "person"]

    cast("dict[str, object]", cast("list[object]", result["entities"]["person"])[0])["text"] = (
        "Wrong"
    )
    with pytest.raises(RuntimeError, match="span"):
        normalize(
            result,
            source_text=text,
            allowed_types=frozenset({"organization", "person"}),
            max_entities=4,
        )


def test_worker_network_guard_is_installed_before_runtime_site() -> None:
    source = Path(worker.__file__).read_text(encoding="utf-8")
    main = source[source.index("def main()") :]

    assert main.index("sys.addaudithook(_network_audit_hook)") < main.index(
        "_activate_runtime_site_after_guard()"
    )
    audit_hook = cast(
        "Callable[[str, tuple[object, ...]], None]", getattr(worker, "_network_audit_hook")
    )
    audit_hook("socket.gethostname", ())
    with pytest.raises(RuntimeError, match="network authority"):
        audit_hook("socket.connect", ())


def test_worker_profile_and_model_are_fixed() -> None:
    source = Path(worker.__file__).read_text(encoding="utf-8")
    assert f'_MODEL_ID = "{GLINER2_NER_MODEL_ID}"' in source
    assert '_PROVIDER_PROFILE = "gliner2-multi-local"' in source
    assert os.environ.get("ZEPHYR_GLINER2_NER_REAL_TEST") != "1"

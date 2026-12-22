"""Bounded GLiNER2 entity-candidate contract for Kernel-P Phase5 P5-G06."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal, Protocol, TypeGuard, cast

GLINER2_NER_CANDIDATE_SCHEMA_VERSION: Final[int] = 1
GLINER2_NER_PROVIDER_ID: Final[str] = "gliner2-local"
GLINER2_NER_MODEL_ROOT_ENV: Final[str] = "ZEPHYR_GLINER2_NER_MODEL_ROOT"
GLINER2_NER_RUNTIME_PYTHON_ENV: Final[str] = "ZEPHYR_GLINER2_NER_RUNTIME_PYTHON"
GLINER2_NER_TEMP_ROOT_ENV: Final[str] = "ZEPHYR_GLINER2_NER_TEMP_ROOT"
GLINER2_NER_PROFILE: Final[str] = "gliner2-multi-local"
GLINER2_NER_MODEL_ID: Final[str] = "fastino/gliner2-multi-v1"

Gliner2EntityType = Literal[
    "person",
    "organization",
    "location",
    "date",
    "money",
    "invoice_number",
    "tax_id",
    "contract_party",
    "email",
    "phone",
    "address",
    "product",
    "policy_name",
    "custom_entity",
]

GLINER2_ENTITY_TYPES: Final[tuple[Gliner2EntityType, ...]] = (
    "person",
    "organization",
    "location",
    "date",
    "money",
    "invoice_number",
    "tax_id",
    "contract_party",
    "email",
    "phone",
    "address",
    "product",
    "policy_name",
    "custom_entity",
)
_ENTITY_DESCRIPTIONS: Final[Mapping[Gliner2EntityType, str]] = {
    "person": "A named individual person",
    "organization": "A named company, institution, agency, or organization",
    "location": "A named geographic place, facility, or address locality",
    "date": "A date or calendar time expression",
    "money": "A monetary amount including its currency when present",
    "invoice_number": "An explicit invoice identifier",
    "tax_id": "An explicit tax identification number",
    "contract_party": "A named party explicitly participating in a contract",
    "email": "An email address",
    "phone": "A telephone number",
    "address": "A postal or street address",
    "product": "A named product, service, or model",
    "policy_name": "A named policy, plan, or insurance policy",
    "custom_entity": "A caller-selected bounded custom entity class",
}

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_MODEL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,255}$")
_ENTITY_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "entity_id",
        "entity_type",
        "text",
        "text_sha256",
        "start",
        "end",
        "confidence",
        "source_ref",
        "source_element_ref",
        "source_text_sha256",
        "truth_status",
        "visibility",
    }
)
_CANDIDATE_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "candidate_id",
        "candidate_kind",
        "provider_id",
        "provider_profile",
        "model_id",
        "model_revision",
        "model_tree_sha256",
        "runtime_profile_sha256",
        "raw_output_sha256",
        "truth_status",
        "claims_status",
        "visibility",
        "source_ref",
        "source_element_ref",
        "source_text_sha256",
        "schema_sha256",
        "threshold",
        "offset_unit",
        "end_semantics",
        "overlap_policy",
        "entities",
        "risk_flags",
        "nonclaims",
    }
)


class Gliner2NerCandidateValidationError(ValueError):
    """Raised when a G06 request, result, or candidate violates its contract."""


class Gliner2NerCandidateExecutionError(RuntimeError):
    """Raised when the isolated local GLiNER2 worker fails closed."""


class Gliner2NerCandidateTimeoutError(Gliner2NerCandidateExecutionError):
    """Raised after the isolated process tree is cancelled on timeout."""


@dataclass(frozen=True, slots=True)
class Gliner2NerLimits:
    max_input_chars: int = 16_384
    max_input_bytes: int = 65_536
    max_schema_labels: int = 14
    max_entities: int = 512
    max_worker_output_bytes: int = 2_000_000
    max_model_tree_entries: int = 50_000
    max_model_tree_bytes: int = 8 * 1024 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Gliner2EntitySchema:
    entity_type: Gliner2EntityType
    description: str


@dataclass(frozen=True, slots=True)
class Gliner2NerInvocationRequest:
    source_ref: str
    source_element_ref: str
    text: str
    text_sha256: str
    schema: tuple[Gliner2EntitySchema, ...]
    threshold: float = 0.5


@dataclass(frozen=True, slots=True)
class Gliner2EntitySpan:
    entity_type: Gliner2EntityType
    text: str
    start: int
    end: int
    confidence: float


@dataclass(frozen=True, slots=True)
class Gliner2NerRuntimeProfile:
    provider_version: str
    gliner2_version: str
    transformers_version: str
    torch_version: str
    network_guard_installed_before_site: bool
    python_network_guard_operational: bool
    cuda_runtime_operational: bool
    model_id: str
    model_revision: str
    model_tree_sha256: str


@dataclass(frozen=True, slots=True)
class Gliner2NerInvocationResult:
    entities: tuple[Gliner2EntitySpan, ...]
    raw_output_sha256: str
    input_sha256: str
    schema_sha256: str
    threshold: float
    runtime_profile: Gliner2NerRuntimeProfile


class Gliner2NerCandidateProvider(Protocol):
    def invoke(self, request: Gliner2NerInvocationRequest) -> Gliner2NerInvocationResult:
        """Run one bounded entity-candidate invocation."""
        ...


@dataclass(frozen=True, slots=True)
class DeterministicGliner2NerProvider:
    """Fixture-bound provider for portable contract tests, never runtime authority."""

    spans: tuple[Gliner2EntitySpan, ...]
    model_revision: str = "deterministic-fixture"
    model_tree_sha256: str = "0" * 64

    def invoke(self, request: Gliner2NerInvocationRequest) -> Gliner2NerInvocationResult:
        validate_gliner2_ner_invocation_request_v1(request)
        _validate_spans(request=request, spans=self.spans, max_entities=512)
        normalized = _span_payloads(self.spans)
        return Gliner2NerInvocationResult(
            entities=tuple(sorted(self.spans, key=_span_sort_key)),
            raw_output_sha256=_sha256_json({"entities": normalized}),
            input_sha256=request.text_sha256,
            schema_sha256=gliner2_ner_schema_sha256_v1(request.schema),
            threshold=request.threshold,
            runtime_profile=Gliner2NerRuntimeProfile(
                provider_version="deterministic-fixture-v1",
                gliner2_version="not-loaded",
                transformers_version="not-loaded",
                torch_version="not-loaded",
                network_guard_installed_before_site=True,
                python_network_guard_operational=True,
                cuda_runtime_operational=False,
                model_id=GLINER2_NER_MODEL_ID,
                model_revision=self.model_revision,
                model_tree_sha256=self.model_tree_sha256,
            ),
        )


@dataclass(frozen=True, slots=True)
class LocalGliner2NerProvider:
    runtime_python: Path
    model_root: Path
    temp_root: Path
    model_revision: str
    expected_model_tree_sha256: str
    expected_gliner2_version: str
    expected_transformers_version: str
    expected_torch_version: str
    timeout_ms: int = 300_000
    allow_network: bool = False
    allow_model_download: bool = False
    allow_gpu: bool = False
    limits: Gliner2NerLimits = field(default_factory=Gliner2NerLimits)

    def invoke(self, request: Gliner2NerInvocationRequest) -> Gliner2NerInvocationResult:
        validate_gliner2_ner_invocation_request_v1(request, limits=self.limits)
        _validate_limits(self.limits)
        if type(self.timeout_ms) is not int or not 100 <= self.timeout_ms <= 900_000:
            raise Gliner2NerCandidateValidationError("GLiNER2 timeout_ms is invalid")
        if self.allow_network or self.allow_model_download or self.allow_gpu:
            raise Gliner2NerCandidateValidationError(
                "GLiNER2 network, download, and GPU authority must remain disabled"
            )
        _validate_model_identity(self.model_revision, self.expected_model_tree_sha256)
        for name, value in (
            ("gliner2", self.expected_gliner2_version),
            ("transformers", self.expected_transformers_version),
            ("torch", self.expected_torch_version),
        ):
            if not value or len(value) > 128 or any(character.isspace() for character in value):
                raise Gliner2NerCandidateValidationError(
                    f"GLiNER2 expected {name} version is invalid"
                )
        deadline = time.monotonic() + (self.timeout_ms / 1000)
        runtime_python = _validate_absolute_file("runtime Python", self.runtime_python)
        model_root = _validate_model_root(
            self.model_root,
            expected_tree_sha256=self.expected_model_tree_sha256,
            limits=self.limits,
            deadline_monotonic=deadline,
        )
        temp_root = _validate_temp_root(self.temp_root)
        worker_path = Path(__file__).parent / "_internal" / "gliner2_ner_candidate_worker.py"
        if not worker_path.is_file():
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker is unavailable")
        with tempfile.TemporaryDirectory(dir=temp_root, prefix="gliner2-ner-") as raw_work_dir:
            work_dir = Path(raw_work_dir)
            request_path = work_dir / "request.json"
            output_path = work_dir / "output.json"
            request_path.write_text(
                _canonical_json(
                    {
                        "schema_version": 1,
                        "text": request.text,
                        "text_sha256": request.text_sha256,
                        "schema": [
                            {
                                "entity_type": item.entity_type,
                                "description": item.description,
                            }
                            for item in request.schema
                        ],
                        "schema_sha256": gliner2_ner_schema_sha256_v1(request.schema),
                        "threshold": request.threshold,
                        "provider_profile": GLINER2_NER_PROFILE,
                        "model_id": GLINER2_NER_MODEL_ID,
                        "model_revision": self.model_revision,
                        "model_tree_sha256": self.expected_model_tree_sha256,
                        "max_entities": self.limits.max_entities,
                        "max_model_tree_entries": self.limits.max_model_tree_entries,
                        "max_model_tree_bytes": self.limits.max_model_tree_bytes,
                    }
                ),
                encoding="utf-8",
            )
            process = _launch_worker(
                command=(
                    str(runtime_python),
                    "-I",
                    "-S",
                    str(worker_path),
                    "--model-root",
                    str(model_root),
                    "--request-json",
                    str(request_path),
                    "--output-json",
                    str(output_path),
                ),
                env=_worker_environment(work_dir, runtime_python=runtime_python),
                cwd=work_dir,
            )
            try:
                process.communicate(timeout=_remaining_timeout_seconds(deadline))
            except subprocess.TimeoutExpired as exc:
                _cancel_process_tree(process)
                raise Gliner2NerCandidateTimeoutError("GLiNER2 worker exceeded timeout") from exc
            except BaseException:
                _cancel_process_tree(process)
                raise
            if process.returncode != 0 or not output_path.is_file():
                raise Gliner2NerCandidateExecutionError("GLiNER2 worker failed")
            if output_path.is_symlink() or output_path.resolve().parent != work_dir:
                raise Gliner2NerCandidateExecutionError("GLiNER2 worker result path is invalid")
            decoded = _read_bounded_json(
                output_path,
                max_bytes=self.limits.max_worker_output_bytes,
                deadline_monotonic=deadline,
            )
        result = _invocation_result_from_worker(decoded)
        _validate_invocation_result(request, result, limits=self.limits)
        runtime = result.runtime_profile
        expected_versions = (
            self.expected_gliner2_version,
            self.expected_transformers_version,
            self.expected_torch_version,
        )
        observed_versions = (
            runtime.gliner2_version,
            runtime.transformers_version,
            runtime.torch_version,
        )
        if (
            observed_versions != expected_versions
            or runtime.provider_version != "1"
            or runtime.model_id != GLINER2_NER_MODEL_ID
            or runtime.model_revision != self.model_revision
            or runtime.model_tree_sha256 != self.expected_model_tree_sha256
            or runtime.network_guard_installed_before_site is not True
            or runtime.python_network_guard_operational is not True
            or runtime.cuda_runtime_operational is not False
        ):
            raise Gliner2NerCandidateExecutionError(
                "GLiNER2 worker runtime profile is not approved"
            )
        observed_tree_sha256 = sha256_gliner2_model_tree_v1(
            model_root,
            max_entries=self.limits.max_model_tree_entries,
            max_bytes=self.limits.max_model_tree_bytes,
            deadline_monotonic=deadline,
        )
        if observed_tree_sha256 != self.expected_model_tree_sha256:
            raise Gliner2NerCandidateExecutionError(
                "GLiNER2 model assets changed during invocation"
            )
        _ensure_deadline(deadline)
        return result


def default_gliner2_ner_limits_v1() -> Gliner2NerLimits:
    return Gliner2NerLimits()


def gliner2_entity_schema_v1(
    entity_types: Sequence[Gliner2EntityType],
) -> tuple[Gliner2EntitySchema, ...]:
    if not entity_types:
        raise Gliner2NerCandidateValidationError("GLiNER2 entity schema must not be empty")
    if len(set(entity_types)) != len(entity_types):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity schema contains duplicates")
    schema = tuple(
        Gliner2EntitySchema(entity_type=item, description=_ENTITY_DESCRIPTIONS[item])
        for item in entity_types
    )
    _validate_schema(schema, max_labels=14)
    return schema


def gliner2_ner_schema_sha256_v1(schema: Sequence[Gliner2EntitySchema]) -> str:
    _validate_schema(schema, max_labels=14)
    return _sha256_json(
        [{"entity_type": item.entity_type, "description": item.description} for item in schema]
    )


def validate_gliner2_ner_invocation_request_v1(
    request: Gliner2NerInvocationRequest,
    *,
    limits: Gliner2NerLimits | None = None,
) -> None:
    effective = limits or default_gliner2_ner_limits_v1()
    _validate_limits(effective)
    _validate_ref("source_ref", request.source_ref)
    _validate_ref("source_element_ref", request.source_element_ref)
    if not request.text or len(request.text) > effective.max_input_chars:
        raise Gliner2NerCandidateValidationError("GLiNER2 input text is outside the char cap")
    if len(request.text.encode("utf-8")) > effective.max_input_bytes:
        raise Gliner2NerCandidateValidationError("GLiNER2 input text is outside the byte cap")
    if request.text_sha256 != _sha256_text(request.text):
        raise Gliner2NerCandidateValidationError("GLiNER2 input text hash is invalid")
    _validate_schema(request.schema, max_labels=effective.max_schema_labels)
    if type(request.threshold) is not float:
        raise Gliner2NerCandidateValidationError("GLiNER2 threshold is invalid")
    threshold = float(request.threshold)
    if not 0.0 < threshold <= 1.0:
        raise Gliner2NerCandidateValidationError("GLiNER2 threshold is invalid")


def resolve_gliner2_ner_external_path_v1(
    configured: Path | None,
    *,
    env_name: str,
    environ: Mapping[str, str] | None = None,
) -> Path:
    env = os.environ if environ is None else environ
    value = configured
    if value is None:
        raw = env.get(env_name)
        value = Path(raw) if raw else None
    if value is None or not value.is_absolute():
        raise Gliner2NerCandidateValidationError(f"{env_name} must name an absolute external path")
    return value.expanduser().absolute()


def sha256_gliner2_model_tree_v1(
    root: Path,
    *,
    max_entries: int = 50_000,
    max_bytes: int = 8 * 1024 * 1024 * 1024,
    deadline_monotonic: float | None = None,
) -> str:
    if type(max_entries) is not int or not 1 <= max_entries <= 1_000_000:
        raise Gliner2NerCandidateValidationError("GLiNER2 model tree entry cap is invalid")
    if type(max_bytes) is not int or not 1 <= max_bytes <= 1024 * 1024 * 1024 * 1024:
        raise Gliner2NerCandidateValidationError("GLiNER2 model tree byte cap is invalid")
    expanded = root.expanduser()
    if _path_has_link_component(expanded):
        raise Gliner2NerCandidateValidationError("GLiNER2 model root is invalid")
    resolved = expanded.resolve()
    if not resolved.is_dir():
        raise Gliner2NerCandidateValidationError("GLiNER2 model root is invalid")
    files = _bounded_tree_files(
        resolved,
        max_entries=max_entries,
        max_bytes=max_bytes,
        deadline_monotonic=deadline_monotonic,
    )
    if not files:
        raise Gliner2NerCandidateValidationError("GLiNER2 model root is empty")
    digest = hashlib.sha256()
    observed_bytes = 0
    for path in files:
        _ensure_deadline(deadline_monotonic)
        digest.update(path.relative_to(resolved).as_posix().encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                observed_bytes += len(chunk)
                if observed_bytes > max_bytes:
                    raise Gliner2NerCandidateValidationError("GLiNER2 model tree exceeds byte cap")
                digest.update(chunk)
                _ensure_deadline(deadline_monotonic)
        digest.update(b"\0")
    return digest.hexdigest()


def build_gliner2_ner_candidate_v1(
    *,
    request: Gliner2NerInvocationRequest,
    invocation: Gliner2NerInvocationResult,
) -> Mapping[str, object]:
    validate_gliner2_ner_invocation_request_v1(request)
    _validate_invocation_result(request, invocation, limits=default_gliner2_ner_limits_v1())
    runtime = invocation.runtime_profile
    runtime_payload: dict[str, object] = {
        "provider_version": runtime.provider_version,
        "gliner2_version": runtime.gliner2_version,
        "transformers_version": runtime.transformers_version,
        "torch_version": runtime.torch_version,
        "network_guard_installed_before_site": runtime.network_guard_installed_before_site,
        "python_network_guard_operational": runtime.python_network_guard_operational,
        "cuda_runtime_operational": runtime.cuda_runtime_operational,
        "model_id": runtime.model_id,
        "model_revision": runtime.model_revision,
        "model_tree_sha256": runtime.model_tree_sha256,
    }
    runtime_sha256 = _sha256_json(runtime_payload)
    identity = {
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "model_id": runtime.model_id,
        "model_revision": runtime.model_revision,
        "model_tree_sha256": runtime.model_tree_sha256,
        "source_ref": request.source_ref,
        "source_element_ref": request.source_element_ref,
        "source_text_sha256": request.text_sha256,
        "schema_sha256": invocation.schema_sha256,
        "threshold": invocation.threshold,
        "raw_output_sha256": invocation.raw_output_sha256,
        "runtime_profile_sha256": runtime_sha256,
    }
    candidate_id = f"p5g06-candidate-{_sha256_json(identity)[:32]}"
    entities: list[dict[str, object]] = []
    for span in invocation.entities:
        entity_identity = {
            "candidate_id": candidate_id,
            "entity_type": span.entity_type,
            "text_sha256": _sha256_text(span.text),
            "start": span.start,
            "end": span.end,
        }
        entities.append(
            {
                "schema_version": 1,
                "entity_id": f"entity-{_sha256_json(entity_identity)[:32]}",
                "entity_type": span.entity_type,
                "text": span.text,
                "text_sha256": _sha256_text(span.text),
                "start": span.start,
                "end": span.end,
                "confidence": span.confidence,
                "source_ref": request.source_ref,
                "source_element_ref": request.source_element_ref,
                "source_text_sha256": request.text_sha256,
                "truth_status": "candidate_not_truth",
                "visibility": "internal",
            }
        )
    overlap_present = _overlap_present(invocation.entities)
    payload: dict[str, object] = {
        "schema_version": GLINER2_NER_CANDIDATE_SCHEMA_VERSION,
        "candidate_id": candidate_id,
        "candidate_kind": "entity_mentions",
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "provider_profile": GLINER2_NER_PROFILE,
        "model_id": runtime.model_id,
        "model_revision": runtime.model_revision,
        "model_tree_sha256": runtime.model_tree_sha256,
        "runtime_profile_sha256": runtime_sha256,
        "raw_output_sha256": invocation.raw_output_sha256,
        "truth_status": "candidate_not_truth",
        "claims_status": "unverified_model_claims",
        "visibility": "internal",
        "source_ref": request.source_ref,
        "source_element_ref": request.source_element_ref,
        "source_text_sha256": request.text_sha256,
        "schema_sha256": invocation.schema_sha256,
        "threshold": invocation.threshold,
        "offset_unit": "unicode_code_point",
        "end_semantics": "exclusive",
        "overlap_policy": "retain_and_flag",
        "entities": entities,
        "risk_flags": {
            "contains_private_text": bool(entities),
            "overlap_present": overlap_present,
            "semantic_correctness_unverified": True,
        },
        "nonclaims": [
            "entity_truth_not_claimed",
            "field_extraction_not_claimed",
            "DocTree_integration_not_claimed",
            "public_PII_output_not_claimed",
            "NER_quality_authority_not_claimed",
            "production_readiness_not_claimed",
        ],
    }
    return validate_gliner2_ner_candidate_v1(payload, source_text=request.text)


def validate_gliner2_ner_candidate_v1(
    payload: Mapping[str, object],
    *,
    source_text: str | None = None,
) -> Mapping[str, object]:
    if frozenset(payload) != _CANDIDATE_FIELDS:
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate fields are invalid")
    expected: dict[str, object] = {
        "schema_version": 1,
        "candidate_kind": "entity_mentions",
        "provider_id": GLINER2_NER_PROVIDER_ID,
        "provider_profile": GLINER2_NER_PROFILE,
        "truth_status": "candidate_not_truth",
        "claims_status": "unverified_model_claims",
        "visibility": "internal",
        "offset_unit": "unicode_code_point",
        "end_semantics": "exclusive",
        "overlap_policy": "retain_and_flag",
    }
    for name, value in expected.items():
        if payload.get(name) != value or type(payload.get(name)) is not type(value):
            raise Gliner2NerCandidateValidationError(f"GLiNER2 candidate {name} is invalid")
    candidate_id = payload.get("candidate_id")
    if not isinstance(candidate_id, str) or not re.fullmatch(
        r"p5g06-candidate-[0-9a-f]{32}", candidate_id
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate id is invalid")
    for name in (
        "model_tree_sha256",
        "runtime_profile_sha256",
        "raw_output_sha256",
        "source_text_sha256",
        "schema_sha256",
    ):
        value = payload.get(name)
        if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
            raise Gliner2NerCandidateValidationError(f"GLiNER2 candidate {name} is invalid")
    for name in ("model_id", "model_revision", "source_ref", "source_element_ref"):
        value = payload.get(name)
        if not isinstance(value, str) or not value:
            raise Gliner2NerCandidateValidationError(f"GLiNER2 candidate {name} is invalid")
    threshold = payload.get("threshold")
    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not 0 < float(threshold) <= 1
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate threshold is invalid")
    if source_text is not None and payload["source_text_sha256"] != _sha256_text(source_text):
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate source text binding is invalid")
    candidate_identity = {
        "provider_id": payload["provider_id"],
        "model_id": payload["model_id"],
        "model_revision": payload["model_revision"],
        "model_tree_sha256": payload["model_tree_sha256"],
        "source_ref": payload["source_ref"],
        "source_element_ref": payload["source_element_ref"],
        "source_text_sha256": payload["source_text_sha256"],
        "schema_sha256": payload["schema_sha256"],
        "threshold": payload["threshold"],
        "raw_output_sha256": payload["raw_output_sha256"],
        "runtime_profile_sha256": payload["runtime_profile_sha256"],
    }
    if candidate_id != f"p5g06-candidate-{_sha256_json(candidate_identity)[:32]}":
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate identity is invalid")
    raw_entities = payload.get("entities")
    if not _is_exact_json_array(raw_entities) or len(raw_entities) > 512:
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate entities are invalid")
    previous_key: tuple[int, int, str, str] | None = None
    observed_ids: set[str] = set()
    for raw_entity in raw_entities:
        if not _is_exact_json_object(raw_entity) or frozenset(raw_entity) != _ENTITY_FIELDS:
            raise Gliner2NerCandidateValidationError("GLiNER2 candidate entity fields are invalid")
        _validate_candidate_entity(
            raw_entity,
            expected_candidate_id=candidate_id,
            source_text=source_text,
            expected_source_ref=cast("str", payload["source_ref"]),
            expected_element_ref=cast("str", payload["source_element_ref"]),
            expected_source_sha256=cast("str", payload["source_text_sha256"]),
        )
        entity_id = cast("str", raw_entity["entity_id"])
        if entity_id in observed_ids:
            raise Gliner2NerCandidateValidationError("GLiNER2 candidate entity ids are duplicated")
        observed_ids.add(entity_id)
        key = (
            cast("int", raw_entity["start"]),
            cast("int", raw_entity["end"]),
            cast("str", raw_entity["entity_type"]),
            cast("str", raw_entity["text"]),
        )
        if previous_key is not None and key < previous_key:
            raise Gliner2NerCandidateValidationError("GLiNER2 candidate entities are not ordered")
        previous_key = key
    risk_flags = payload.get("risk_flags")
    expected_risk = {
        "contains_private_text": bool(raw_entities),
        "overlap_present": _payload_overlap_present(raw_entities),
        "semantic_correctness_unverified": True,
    }
    if not _strict_json_equal(risk_flags, expected_risk):
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate risk flags are invalid")
    nonclaims = payload.get("nonclaims")
    required_nonclaims = {
        "entity_truth_not_claimed",
        "field_extraction_not_claimed",
        "DocTree_integration_not_claimed",
        "public_PII_output_not_claimed",
        "NER_quality_authority_not_claimed",
        "production_readiness_not_claimed",
    }
    if not _is_exact_json_array(nonclaims) or set(nonclaims) != required_nonclaims:
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate nonclaims are invalid")
    return payload


def _validate_candidate_entity(
    entity: Mapping[str, object],
    *,
    expected_candidate_id: str,
    source_text: str | None,
    expected_source_ref: str,
    expected_element_ref: str,
    expected_source_sha256: str,
) -> None:
    if (
        entity.get("schema_version") != 1
        or entity.get("truth_status") != "candidate_not_truth"
        or entity.get("visibility") != "internal"
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 candidate entity policy is invalid")
    entity_id = entity.get("entity_id")
    entity_type = entity.get("entity_type")
    text = entity.get("text")
    start = entity.get("start")
    end = entity.get("end")
    confidence = entity.get("confidence")
    if not isinstance(entity_id, str) or not re.fullmatch(r"entity-[0-9a-f]{32}", entity_id):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity id is invalid")
    if entity_type not in GLINER2_ENTITY_TYPES or not isinstance(text, str) or not text:
        raise Gliner2NerCandidateValidationError("GLiNER2 entity value is invalid")
    if type(start) is not int or type(end) is not int or not 0 <= start < end:
        raise Gliner2NerCandidateValidationError("GLiNER2 entity span is invalid")
    if (
        isinstance(confidence, bool)
        or not isinstance(confidence, (int, float))
        or not 0 <= float(confidence) <= 1
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity confidence is invalid")
    if entity.get("text_sha256") != _sha256_text(text):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity text hash is invalid")
    entity_identity = {
        "candidate_id": expected_candidate_id,
        "entity_type": entity_type,
        "text_sha256": entity["text_sha256"],
        "start": start,
        "end": end,
    }
    if entity_id != f"entity-{_sha256_json(entity_identity)[:32]}":
        raise Gliner2NerCandidateValidationError("GLiNER2 entity identity is invalid")
    if (
        entity.get("source_ref") != expected_source_ref
        or entity.get("source_element_ref") != expected_element_ref
        or entity.get("source_text_sha256") != expected_source_sha256
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity source binding is invalid")
    if source_text is not None and (end > len(source_text) or source_text[start:end] != text):
        raise Gliner2NerCandidateValidationError("GLiNER2 entity span does not match source text")


def _validate_schema(schema: Sequence[Gliner2EntitySchema], *, max_labels: int) -> None:
    if not schema or len(schema) > max_labels:
        raise Gliner2NerCandidateValidationError("GLiNER2 entity schema is outside the cap")
    observed: set[str] = set()
    for item in schema:
        if item.entity_type not in GLINER2_ENTITY_TYPES:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity schema is invalid")
        if item.description != _ENTITY_DESCRIPTIONS[item.entity_type]:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity description is not registered")
        if item.entity_type in observed:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity schema contains duplicates")
        observed.add(item.entity_type)


def _validate_spans(
    *,
    request: Gliner2NerInvocationRequest,
    spans: Sequence[Gliner2EntitySpan],
    max_entities: int,
) -> None:
    if len(spans) > max_entities:
        raise Gliner2NerCandidateValidationError("GLiNER2 entity output exceeds the cap")
    allowed = {item.entity_type for item in request.schema}
    observed: set[tuple[int, int, str, str]] = set()
    for span in spans:
        if span.entity_type not in allowed:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity type is not requested")
        if (
            type(span.start) is not int
            or type(span.end) is not int
            or not 0 <= span.start < span.end <= len(request.text)
        ):
            raise Gliner2NerCandidateValidationError("GLiNER2 entity span is invalid")
        if not span.text or request.text[span.start : span.end] != span.text:
            raise Gliner2NerCandidateValidationError(
                "GLiNER2 entity span does not match source text"
            )
        if type(span.confidence) is not float or not 0 <= span.confidence <= 1:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity confidence is invalid")
        key = _span_sort_key(span)
        if key in observed:
            raise Gliner2NerCandidateValidationError("GLiNER2 entity output contains duplicates")
        observed.add(key)


def _validate_invocation_result(
    request: Gliner2NerInvocationRequest,
    result: Gliner2NerInvocationResult,
    *,
    limits: Gliner2NerLimits,
) -> None:
    _validate_spans(request=request, spans=result.entities, max_entities=limits.max_entities)
    if tuple(sorted(result.entities, key=_span_sort_key)) != result.entities:
        raise Gliner2NerCandidateValidationError("GLiNER2 invocation entities are not ordered")
    if result.input_sha256 != request.text_sha256:
        raise Gliner2NerCandidateValidationError("GLiNER2 invocation input hash is invalid")
    if result.schema_sha256 != gliner2_ner_schema_sha256_v1(request.schema):
        raise Gliner2NerCandidateValidationError("GLiNER2 invocation schema hash is invalid")
    if float(result.threshold) != float(request.threshold):
        raise Gliner2NerCandidateValidationError("GLiNER2 invocation threshold is invalid")
    expected_raw = _sha256_json({"entities": _span_payloads(result.entities)})
    if result.raw_output_sha256 != expected_raw:
        raise Gliner2NerCandidateValidationError("GLiNER2 invocation raw output hash is invalid")
    runtime = result.runtime_profile
    if (
        not runtime.provider_version
        or not runtime.gliner2_version
        or not runtime.transformers_version
        or not runtime.torch_version
        or runtime.model_id != GLINER2_NER_MODEL_ID
        or not _SHA256_RE.fullmatch(runtime.model_tree_sha256)
        or type(runtime.network_guard_installed_before_site) is not bool
        or type(runtime.python_network_guard_operational) is not bool
        or type(runtime.cuda_runtime_operational) is not bool
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 runtime profile is invalid")


def _invocation_result_from_worker(value: object) -> Gliner2NerInvocationResult:
    if not _is_exact_json_object(value):
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker result is invalid")
    required = {
        "entities",
        "raw_output_sha256",
        "input_sha256",
        "schema_sha256",
        "threshold",
        "runtime_profile",
    }
    if set(value) != required or not _is_exact_json_array(value.get("entities")):
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker result is invalid")
    spans: list[Gliner2EntitySpan] = []
    for item in cast("list[object]", value["entities"]):
        if not _is_exact_json_object(item) or set(item) != {
            "entity_type",
            "text",
            "start",
            "end",
            "confidence",
        }:
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker entity is invalid")
        entity_type = item["entity_type"]
        text = item["text"]
        start = item["start"]
        end = item["end"]
        confidence = item["confidence"]
        if (
            entity_type not in GLINER2_ENTITY_TYPES
            or not isinstance(text, str)
            or type(start) is not int
            or type(end) is not int
            or isinstance(confidence, bool)
            or not isinstance(confidence, (int, float))
        ):
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker entity is invalid")
        spans.append(
            Gliner2EntitySpan(
                entity_type=_entity_type_from_object(entity_type),
                text=text,
                start=start,
                end=end,
                confidence=float(confidence),
            )
        )
    runtime_value = value.get("runtime_profile")
    if not _is_exact_json_object(runtime_value):
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker runtime profile is invalid")
    runtime_fields = {
        "provider_version",
        "gliner2_version",
        "transformers_version",
        "torch_version",
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "cuda_runtime_operational",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    }
    if set(runtime_value) != runtime_fields:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker runtime profile is invalid")
    for name in (
        "provider_version",
        "gliner2_version",
        "transformers_version",
        "torch_version",
        "model_id",
        "model_revision",
        "model_tree_sha256",
    ):
        if not isinstance(runtime_value[name], str):
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker runtime profile is invalid")
    for name in (
        "network_guard_installed_before_site",
        "python_network_guard_operational",
        "cuda_runtime_operational",
    ):
        if type(runtime_value[name]) is not bool:
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker runtime profile is invalid")
    for name in ("raw_output_sha256", "input_sha256", "schema_sha256"):
        if not isinstance(value[name], str):
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker result is invalid")
    threshold = value["threshold"]
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)):
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker result is invalid")
    return Gliner2NerInvocationResult(
        entities=tuple(spans),
        raw_output_sha256=cast("str", value["raw_output_sha256"]),
        input_sha256=cast("str", value["input_sha256"]),
        schema_sha256=cast("str", value["schema_sha256"]),
        threshold=float(threshold),
        runtime_profile=Gliner2NerRuntimeProfile(
            provider_version=cast("str", runtime_value["provider_version"]),
            gliner2_version=cast("str", runtime_value["gliner2_version"]),
            transformers_version=cast("str", runtime_value["transformers_version"]),
            torch_version=cast("str", runtime_value["torch_version"]),
            network_guard_installed_before_site=cast(
                "bool", runtime_value["network_guard_installed_before_site"]
            ),
            python_network_guard_operational=cast(
                "bool", runtime_value["python_network_guard_operational"]
            ),
            cuda_runtime_operational=cast("bool", runtime_value["cuda_runtime_operational"]),
            model_id=cast("str", runtime_value["model_id"]),
            model_revision=cast("str", runtime_value["model_revision"]),
            model_tree_sha256=cast("str", runtime_value["model_tree_sha256"]),
        ),
    )


def _validate_limits(limits: Gliner2NerLimits) -> None:
    defaults = default_gliner2_ner_limits_v1()
    bounds = (
        ("max_input_chars", limits.max_input_chars, 1, defaults.max_input_chars),
        ("max_input_bytes", limits.max_input_bytes, 1, defaults.max_input_bytes),
        ("max_schema_labels", limits.max_schema_labels, 1, len(GLINER2_ENTITY_TYPES)),
        ("max_entities", limits.max_entities, 1, defaults.max_entities),
        ("max_worker_output_bytes", limits.max_worker_output_bytes, 1024, 32_000_000),
        ("max_model_tree_entries", limits.max_model_tree_entries, 1, 1_000_000),
        ("max_model_tree_bytes", limits.max_model_tree_bytes, 1, 1024 * 1024 * 1024 * 1024),
    )
    for name, value, lower, upper in bounds:
        if type(value) is not int or not lower <= value <= upper:
            raise Gliner2NerCandidateValidationError(f"GLiNER2 {name} is invalid")


def _validate_model_identity(model_revision: str, tree_sha256: str) -> None:
    if (
        not model_revision
        or len(model_revision) > 256
        or any(character.isspace() for character in model_revision)
    ):
        raise Gliner2NerCandidateValidationError("GLiNER2 model revision is invalid")
    if not _SHA256_RE.fullmatch(tree_sha256):
        raise Gliner2NerCandidateValidationError("GLiNER2 model tree hash is invalid")


def _validate_ref(name: str, value: str) -> None:
    if not _REF_RE.fullmatch(value):
        raise Gliner2NerCandidateValidationError(f"GLiNER2 {name} is invalid")


def _validate_absolute_file(name: str, value: Path) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Gliner2NerCandidateValidationError(f"GLiNER2 {name} is invalid")
    resolved = expanded.resolve()
    if not resolved.is_file():
        raise Gliner2NerCandidateValidationError(f"GLiNER2 {name} is invalid")
    return resolved


def _validate_model_root(
    value: Path,
    *,
    expected_tree_sha256: str,
    limits: Gliner2NerLimits,
    deadline_monotonic: float,
) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Gliner2NerCandidateValidationError("GLiNER2 model root is invalid")
    resolved = expanded.resolve()
    observed = sha256_gliner2_model_tree_v1(
        expanded,
        max_entries=limits.max_model_tree_entries,
        max_bytes=limits.max_model_tree_bytes,
        deadline_monotonic=deadline_monotonic,
    )
    if observed != expected_tree_sha256:
        raise Gliner2NerCandidateValidationError("GLiNER2 model tree hash is invalid")
    return resolved


def _validate_temp_root(value: Path) -> Path:
    expanded = value.expanduser()
    if not expanded.is_absolute() or _path_has_link_component(expanded):
        raise Gliner2NerCandidateValidationError("GLiNER2 temp root is invalid")
    resolved = expanded.resolve()
    if not resolved.is_dir():
        raise Gliner2NerCandidateValidationError("GLiNER2 temp root is invalid")
    return resolved


def _launch_worker(
    *,
    command: Sequence[str],
    env: Mapping[str, str],
    cwd: Path,
) -> subprocess.Popen[bytes]:
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    start_new_session = os.name != "nt"
    try:
        return subprocess.Popen(
            command,
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
            start_new_session=start_new_session,
        )
    except OSError as exc:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker could not start") from exc


def _cancel_process_tree(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    try:
        if os.name == "nt":
            completed = subprocess.run(
                ("taskkill", "/PID", str(process.pid), "/T", "/F"),
                check=False,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
            if completed.returncode not in {0, 128} and process.poll() is None:
                raise Gliner2NerCandidateExecutionError(
                    "GLiNER2 worker process tree cancellation failed"
                )
        else:
            killpg = cast("Callable[[int, int], None]", getattr(os, "killpg"))
            sigkill = cast("int", getattr(signal, "SIGKILL"))
            killpg(process.pid, sigkill)
        process.wait(timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise Gliner2NerCandidateExecutionError(
            "GLiNER2 worker process tree cancellation failed"
        ) from exc
    if process.poll() is None:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker process tree cancellation failed")


def _worker_environment(work_dir: Path, *, runtime_python: Path) -> dict[str, str]:
    env: dict[str, str] = {
        "PYTHONNOUSERSITE": "1",
        "PYTHONHASHSEED": "0",
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "HF_DATASETS_OFFLINE": "1",
        "TOKENIZERS_PARALLELISM": "false",
        "CUDA_VISIBLE_DEVICES": "",
        "HOME": str(work_dir),
        "USERPROFILE": str(work_dir),
        "TMP": str(work_dir),
        "TEMP": str(work_dir),
    }
    path = os.environ.get("PATH")
    if path:
        env["PATH"] = path
    system_root = os.environ.get("SYSTEMROOT")
    if system_root:
        env["SystemRoot"] = system_root
    env["VIRTUAL_ENV"] = str(runtime_python.parent.parent)
    return env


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
            raise Gliner2NerCandidateValidationError("GLiNER2 model tree contains a link")
        if not path.is_file():
            continue
        files.append(path)
        if len(files) > max_entries:
            raise Gliner2NerCandidateValidationError("GLiNER2 model tree exceeds entry cap")
        observed_bytes += path.stat().st_size
        if observed_bytes > max_bytes:
            raise Gliner2NerCandidateValidationError("GLiNER2 model tree exceeds byte cap")
    return tuple(files)


def _read_bounded_json(
    path: Path,
    *,
    max_bytes: int,
    deadline_monotonic: float,
) -> object:
    _ensure_deadline(deadline_monotonic)
    try:
        with path.open("rb") as stream:
            raw = stream.read(max_bytes + 1)
    except OSError as exc:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker output is unavailable") from exc
    if len(raw) > max_bytes:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker output exceeds byte cap")
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise Gliner2NerCandidateExecutionError("GLiNER2 worker output is invalid") from exc


def _ensure_deadline(deadline_monotonic: float | None) -> None:
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise Gliner2NerCandidateTimeoutError("GLiNER2 operation exceeded timeout")


def _remaining_timeout_seconds(deadline_monotonic: float) -> float:
    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        raise Gliner2NerCandidateTimeoutError("GLiNER2 operation exceeded timeout")
    return remaining


def _span_sort_key(span: Gliner2EntitySpan) -> tuple[int, int, str, str]:
    return (span.start, span.end, span.entity_type, span.text)


def _entity_type_from_object(value: object) -> Gliner2EntityType:
    match value:
        case "person":
            return "person"
        case "organization":
            return "organization"
        case "location":
            return "location"
        case "date":
            return "date"
        case "money":
            return "money"
        case "invoice_number":
            return "invoice_number"
        case "tax_id":
            return "tax_id"
        case "contract_party":
            return "contract_party"
        case "email":
            return "email"
        case "phone":
            return "phone"
        case "address":
            return "address"
        case "product":
            return "product"
        case "policy_name":
            return "policy_name"
        case "custom_entity":
            return "custom_entity"
        case _:
            raise Gliner2NerCandidateExecutionError("GLiNER2 worker entity type is invalid")


def _span_payloads(spans: Sequence[Gliner2EntitySpan]) -> list[dict[str, object]]:
    return [
        {
            "entity_type": span.entity_type,
            "text": span.text,
            "start": span.start,
            "end": span.end,
            "confidence": span.confidence,
        }
        for span in sorted(spans, key=_span_sort_key)
    ]


def _overlap_present(spans: Sequence[Gliner2EntitySpan]) -> bool:
    ordered = sorted(spans, key=_span_sort_key)
    return any(left.end > right.start for left, right in zip(ordered, ordered[1:]))


def _payload_overlap_present(entities: Sequence[object]) -> bool:
    spans = [
        (
            cast("int", cast("dict[str, object]", item)["start"]),
            cast("int", cast("dict[str, object]", item)["end"]),
        )
        for item in entities
    ]
    return any(left[1] > right[0] for left, right in zip(spans, spans[1:]))


def _strict_json_equal(actual: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        if not _is_exact_json_object(actual):
            return False
        expected_mapping = cast("Mapping[object, object]", expected)
        actual_mapping = cast("Mapping[object, object]", actual)
        return set(actual_mapping) == set(expected_mapping) and all(
            _strict_json_equal(actual_mapping[key], value)
            for key, value in expected_mapping.items()
        )
    if isinstance(expected, list):
        expected_list = cast("list[object]", expected)
        if not _is_exact_json_array(actual) or len(actual) != len(expected_list):
            return False
        return all(
            _strict_json_equal(left, right)
            for left, right in zip(actual, expected_list, strict=True)
        )
    return type(actual) is type(expected) and actual == expected


def _is_exact_json_object(value: object) -> TypeGuard[dict[str, object]]:
    return type(value) is dict


def _is_exact_json_array(value: object) -> TypeGuard[list[object]]:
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
    "GLINER2_ENTITY_TYPES",
    "GLINER2_NER_CANDIDATE_SCHEMA_VERSION",
    "GLINER2_NER_MODEL_ID",
    "GLINER2_NER_MODEL_ROOT_ENV",
    "GLINER2_NER_PROFILE",
    "GLINER2_NER_PROVIDER_ID",
    "GLINER2_NER_RUNTIME_PYTHON_ENV",
    "GLINER2_NER_TEMP_ROOT_ENV",
    "DeterministicGliner2NerProvider",
    "Gliner2EntitySchema",
    "Gliner2EntitySpan",
    "Gliner2EntityType",
    "Gliner2NerCandidateExecutionError",
    "Gliner2NerCandidateProvider",
    "Gliner2NerCandidateTimeoutError",
    "Gliner2NerCandidateValidationError",
    "Gliner2NerInvocationRequest",
    "Gliner2NerInvocationResult",
    "Gliner2NerLimits",
    "Gliner2NerRuntimeProfile",
    "LocalGliner2NerProvider",
    "build_gliner2_ner_candidate_v1",
    "default_gliner2_ner_limits_v1",
    "gliner2_entity_schema_v1",
    "gliner2_ner_schema_sha256_v1",
    "resolve_gliner2_ner_external_path_v1",
    "sha256_gliner2_model_tree_v1",
    "validate_gliner2_ner_candidate_v1",
    "validate_gliner2_ner_invocation_request_v1",
]

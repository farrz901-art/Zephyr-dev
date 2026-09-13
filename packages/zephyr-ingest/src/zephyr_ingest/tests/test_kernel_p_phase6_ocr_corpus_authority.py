from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterator, Sequence
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_AUTHORITY_STATUS,
    P6_Q01_DATA01_CORD_ADAPTER_ID,
    P6_Q01_DATA01_CORD_SELECTOR_ID,
    P6_Q01_DATA01_REGISTRY_PATH,
    OcrCaseCandidateV1,
    OcrCorpusAuthorityValidationError,
    OcrSelectedCaseV1,
    OcrSupplementalAuthorityBindingV2,
    build_ocr_selection_manifest_v1,
    load_ocr_corpus_authority_registry_v1,
    load_ocr_dataset_authority_binding_v2,
    select_ocr_cases_v1,
    validate_ocr_selection_manifest_payload_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _candidate(
    case_ref: str,
    *,
    split: str = "validation",
    ground_truth: str | None = None,
) -> OcrCaseCandidateV1:
    return OcrCaseCandidateV1(
        dataset_id="cord-v2",
        revision_or_release="7f0115a4b758a71d6473b8d085751692da2fef98",
        source_split=split,
        source_case_ref=case_ref,
        input_sha256=_sha(f"input:{case_ref}"),
        ground_truth_sha256=_sha(ground_truth or f"truth:{case_ref}"),
        slice_ids=("receipt",),
    )


def _registry_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_DATA01_REGISTRY_PATH.read_text(encoding="utf-8")),
    )


def _write_registry(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "ocr-corpus-authority.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path


def test_registry_closes_legal_metric_and_slice_boundaries() -> None:
    registry = load_ocr_corpus_authority_registry_v1()

    assert registry.authority_status == P6_Q01_DATA01_AUTHORITY_STATUS
    assert registry.corpus("cord-v2").authority_class == ("bounded_release_authority_candidate")
    assert registry.corpus("omnidocbench").authority_class == ("restricted_research_reference_only")
    assert registry.corpus("doclaynet").authority_class == "metric_domain_excluded"
    assert registry.corpus("pubtables1m").authority_class == "metric_domain_excluded"
    assert registry.coverage.covered_release_candidate_slices == (
        "clean",
        "degraded",
        "scan",
        "receipt",
    )
    assert registry.coverage.uncovered_release_slices == (
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert "numeric_exact_match" in registry.corpus("cord-v2").intended_metric_families
    assert "ocr_release_authority_ready_not_claimed" in registry.nonclaims
    assert "holdout_evaluated_not_claimed" in registry.nonclaims


def test_registry_resolves_exact_supplemental_dataset_slice_authorities() -> None:
    registry = load_ocr_corpus_authority_registry_v1()

    scan = registry.supplemental_dataset("ocr-d-gt-vd-sbb")
    puredoc = registry.supplemental_dataset("puredocbench-v1.0")

    assert scan.authorized_slices == ("scan",)
    assert scan.evidence_contract_id == "ocrd_scan_authority_v1"
    assert puredoc.authorized_slices == ("clean", "degraded")
    assert puredoc.evidence_contract_id == "puredocbench_slice_authority_receipt_v1"
    assert registry.authorized_slices_for_dataset("cord-v2") == ("receipt",)
    assert registry.authorized_slices_for_dataset("ocr-d-gt-vd-sbb") == ("scan",)
    assert registry.authorized_slices_for_dataset("puredocbench-v1.0") == (
        "clean",
        "degraded",
    )
    resolved = load_ocr_dataset_authority_binding_v2("puredocbench-v1.0")
    assert type(resolved) is OcrSupplementalAuthorityBindingV2
    assert resolved == puredoc


def test_registry_does_not_cross_authorize_supplemental_datasets() -> None:
    registry = load_ocr_corpus_authority_registry_v1()

    assert "scan" not in registry.authorized_slices_for_dataset("puredocbench-v1.0")
    assert "clean" not in registry.authorized_slices_for_dataset("ocr-d-gt-vd-sbb")
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="unknown supplemental OCR authority dataset",
    ):
        registry.authority_dataset("doclaynet")


def test_registry_binds_cord_roles_and_external_parquet_decision() -> None:
    registry = load_ocr_corpus_authority_registry_v1()
    cord = registry.corpus("cord-v2")

    assert cord.split_for_role("calibration").source_split == "train"
    assert cord.split_for_role("candidate").source_split == "validation"
    holdout = cord.split_for_role("holdout")
    assert holdout.source_split == "test"
    assert holdout.ground_truth_access == "sealed_release_only"
    assert holdout.selector_id == P6_Q01_DATA01_CORD_SELECTOR_ID

    assert len(registry.external_adapter_decisions) == 1
    adapter = registry.external_adapter_decisions[0]
    assert adapter.adapter_id == P6_Q01_DATA01_CORD_ADAPTER_ID
    assert adapter.execution_plane == "external_benchmark_runtime"
    assert adapter.runtime_dependency == "pyarrow"
    assert adapter.implementation_status == "implemented_external_profile_bound"
    assert adapter.runtime_profile_id == "p6-q01-cord-v2-pyarrow25-py312-v3"
    assert (
        adapter.runtime_profile_sha256
        == "44ed9499337b8e8f23e7f71c34abe16c1b14cc56e3ca1c10430f2acf433cabcc"
    )
    assert (
        adapter.worker_source_sha256
        == "7fa3585f1b7defeddab90561388a667fbab3af2e22b5e68699fa8c1452bfec0c"
    )
    assert adapter.repository_dependency_change_allowed is False
    assert adapter.source_truth_mutation_allowed is False


@pytest.mark.parametrize(
    ("dataset_id", "authority_class"),
    [
        ("omnidocbench", "bounded_release_authority_candidate"),
        ("doclaynet", "bounded_release_authority_candidate"),
        ("pubtables1m", "bounded_release_authority_candidate"),
    ],
)
def test_registry_rejects_authority_elevation(
    tmp_path: Path,
    dataset_id: str,
    authority_class: str,
) -> None:
    payload = _registry_payload()
    corpora = cast("list[dict[str, object]]", payload["corpora"])
    corpus = next(item for item in corpora if item["dataset_id"] == dataset_id)
    corpus["authority_class"] = authority_class

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="authority class drifted",
    ):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_data01_identity_or_unknown_key_drift(tmp_path: Path) -> None:
    payload = _registry_payload()
    corpora = cast("list[dict[str, object]]", payload["corpora"])
    cord = next(item for item in corpora if item["dataset_id"] == "cord-v2")
    binding = cast("dict[str, object]", cord["data01_binding"])
    binding["file_manifest_sha256"] = "0" * 64

    with pytest.raises(OcrCorpusAuthorityValidationError, match="DATA01 binding drifted"):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    payload["quality_ready"] = True
    with pytest.raises(OcrCorpusAuthorityValidationError, match="keys drifted"):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_duplicate_keys_links_and_oversized_input(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}\n', encoding="utf-8")
    with pytest.raises(OcrCorpusAuthorityValidationError, match="duplicate JSON key"):
        load_ocr_corpus_authority_registry_v1(duplicate)

    source = _write_registry(tmp_path, _registry_payload())
    hardlink_candidate = tmp_path / "hardlink.json"
    hardlink_path: Path | None = hardlink_candidate
    try:
        os.link(source, hardlink_candidate)
    except OSError:
        hardlink_path = None
    if hardlink_path is not None:
        with pytest.raises(OcrCorpusAuthorityValidationError, match="single-link regular file"):
            load_ocr_corpus_authority_registry_v1(hardlink_path)

    oversized = tmp_path / "oversized.json"
    oversized.write_bytes(b"{" + b" " * 1_000_001 + b"}")
    with pytest.raises(OcrCorpusAuthorityValidationError, match="invalid byte size"):
        load_ocr_corpus_authority_registry_v1(oversized)


def test_registry_rejects_split_role_and_holdout_access_drift(tmp_path: Path) -> None:
    payload = _registry_payload()
    corpora = cast("list[dict[str, object]]", payload["corpora"])
    cord = next(item for item in corpora if item["dataset_id"] == "cord-v2")
    bindings = cast("list[dict[str, object]]", cord["split_bindings"])
    bindings[2]["ground_truth_access"] = "development_visible"

    with pytest.raises(OcrCorpusAuthorityValidationError, match="split isolation policy drifted"):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_claim_slice_or_selector_elevation(tmp_path: Path) -> None:
    payload = _registry_payload()
    corpora = cast("list[dict[str, object]]", payload["corpora"])
    cord = next(item for item in corpora if item["dataset_id"] == "cord-v2")
    claims = cast("list[str]", cord["allowed_claim_scopes"])
    claims.append("general_ocr_quality")
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="metric or claim scope drifted",
    ):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    coverage = cast("dict[str, object]", payload["coverage"])
    covered = cast("list[str]", coverage["covered_release_candidate_slices"])
    uncovered = cast("list[str]", coverage["uncovered_release_slices"])
    covered.append(uncovered.pop(0))
    with pytest.raises(OcrCorpusAuthorityValidationError, match="covered slice policy drifted"):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    selectors = cast("list[dict[str, object]]", payload["selectors"])
    selectors[0]["seed_sha256"] = "f" * 64
    with pytest.raises(OcrCorpusAuthorityValidationError, match="selector policy drifted"):
        load_ocr_corpus_authority_registry_v1(_write_registry(tmp_path, payload))


def test_selector_is_order_independent_and_does_not_rank_on_ground_truth() -> None:
    candidates = (
        _candidate("data/validation-00000.parquet#row=2"),
        _candidate("data/validation-00000.parquet#row=0"),
        _candidate("data/validation-00000.parquet#row=1"),
    )
    selected = select_ocr_cases_v1(
        candidates,
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=3,
    )
    reordered = select_ocr_cases_v1(
        tuple(reversed(candidates)),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=3,
    )
    truth_changed = select_ocr_cases_v1(
        tuple(
            _candidate(item.source_case_ref, ground_truth=f"changed:{item.source_case_ref}")
            for item in candidates
        ),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=3,
    )

    assert [item.case_id for item in selected] == [item.case_id for item in reordered]
    assert [item.selector_rank_sha256 for item in selected] == [
        item.selector_rank_sha256 for item in truth_changed
    ]
    assert [item.ground_truth_sha256 for item in selected] != [
        item.ground_truth_sha256 for item in truth_changed
    ]


def test_selector_enforces_holdout_purpose_and_split_isolation() -> None:
    holdout_candidates = (_candidate("data/test-00000.parquet#row=0", split="test"),)
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="holdout selection is restricted",
    ):
        select_ocr_cases_v1(
            holdout_candidates,
            dataset_id="cord-v2",
            evaluation_role="holdout",
            purpose="development",
            limit=1,
        )

    selected = select_ocr_cases_v1(
        holdout_candidates,
        dataset_id="cord-v2",
        evaluation_role="holdout",
        purpose="release_evaluation",
        limit=1,
    )
    assert selected[0].evaluation_role == "holdout"
    assert selected[0].source_split == "test"

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="does not match the selected corpus split",
    ):
        select_ocr_cases_v1(
            holdout_candidates,
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
        )


def test_selector_rejects_duplicates_unsafe_refs_and_excluded_corpora() -> None:
    duplicate = _candidate("data/validation-00000.parquet#row=0")
    with pytest.raises(OcrCorpusAuthorityValidationError, match="duplicate source_case_ref"):
        select_ocr_cases_v1(
            (duplicate, duplicate),
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=2,
        )

    with pytest.raises(OcrCorpusAuthorityValidationError, match="safe relative ref"):
        _candidate("../holdout.parquet#row=0")

    registry = load_ocr_corpus_authority_registry_v1()
    excluded = replace(
        duplicate,
        dataset_id="doclaynet",
        revision_or_release=registry.corpus("doclaynet").data01_binding.revision_or_release,
    )
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="not an OCR release-authority candidate",
    ):
        select_ocr_cases_v1(
            (excluded,),
            dataset_id="doclaynet",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
            registry=registry,
        )


@pytest.mark.parametrize(
    ("case_ref",),
    [
        ("C:holdout.parquet#row=0",),
        ("https://example.invalid/holdout.parquet#row=0",),
        ("file:data/holdout.parquet#row=0",),
        ("data/holdout.parquet:stream#row=0",),
        ("CON",),
    ],
)
def test_case_ref_rejects_drive_uri_ads_and_reserved_paths(case_ref: str) -> None:
    with pytest.raises(OcrCorpusAuthorityValidationError, match="safe relative ref"):
        _candidate(case_ref)


def test_selector_rejects_unproved_slice_labels() -> None:
    candidate = replace(
        _candidate("data/validation-00000.parquet#row=0"),
        slice_ids=("receipt", "chinese"),
    )
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="exceed the bounded CORD OCR authority",
    ):
        select_ocr_cases_v1(
            (candidate,),
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
        )


def test_selector_materializes_candidate_inventory_once() -> None:
    candidate = _candidate("data/validation-00000.parquet#row=0")

    class LyingCandidateInventory:
        iterations = 0

        def __len__(self) -> int:
            return 100_001

        def __iter__(self) -> Iterator[OcrCaseCandidateV1]:
            self.iterations += 1
            yield candidate

    inventory = LyingCandidateInventory()
    selected = select_ocr_cases_v1(
        cast("Sequence[OcrCaseCandidateV1]", inventory),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )

    assert inventory.iterations == 1
    assert selected[0].source_case_ref == candidate.source_case_ref


def test_selector_rejects_candidate_dataclass_subclasses() -> None:
    candidate = _candidate("data/validation-00000.parquet#row=0")

    class CandidateSubclass(OcrCaseCandidateV1):
        def __post_init__(self) -> None:
            pass

    subclass = CandidateSubclass(
        dataset_id=candidate.dataset_id,
        revision_or_release=candidate.revision_or_release,
        source_split=candidate.source_split,
        source_case_ref=candidate.source_case_ref,
        input_sha256=candidate.input_sha256,
        ground_truth_sha256=candidate.ground_truth_sha256,
        slice_ids=candidate.slice_ids,
    )

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="exact OcrCaseCandidateV1",
    ):
        select_ocr_cases_v1(
            (subclass,),
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
        )


def test_case_models_reject_non_builtin_slice_containers() -> None:
    class SliceTuple(tuple[str, ...]):
        pass

    candidate = _candidate("data/validation-00000.parquet#row=0")
    with pytest.raises(OcrCorpusAuthorityValidationError, match="exact builtin tuple"):
        replace(candidate, slice_ids=SliceTuple(("receipt",)))

    selected = select_ocr_cases_v1(
        (candidate,),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]
    with pytest.raises(OcrCorpusAuthorityValidationError, match="exact builtin tuple"):
        replace(selected, slice_ids=SliceTuple(("receipt",)))

    with pytest.raises(OcrCorpusAuthorityValidationError, match="exact builtin tuple"):
        replace(candidate, slice_ids=cast("tuple[str, ...]", ["receipt"]))


def test_selector_revalidates_supplied_in_memory_authority() -> None:
    registry = load_ocr_corpus_authority_registry_v1()
    injected = replace(
        registry,
        coverage=replace(
            registry.coverage,
            covered_release_candidate_slices=(
                "clean",
                "degraded",
                "scan",
                "receipt",
                "numeric_dense",
            ),
            uncovered_release_slices=(
                "chinese",
                "english",
                "mixed_language",
            ),
        ),
    )

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="covered slice policy drifted",
    ):
        select_ocr_cases_v1(
            (_candidate("data/validation-00000.parquet#row=0"),),
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
            registry=injected,
        )


def test_selected_case_constructor_rejects_malformed_direct_instances() -> None:
    with pytest.raises(OcrCorpusAuthorityValidationError, match="safe relative ref"):
        OcrSelectedCaseV1(
            case_id="cord-v2-000000000000000000000000",
            dataset_id="cord-v2",
            revision_or_release="7f0115a4b758a71d6473b8d085751692da2fef98",
            source_split="validation",
            source_case_ref="../test-00000.parquet#row=0",
            evaluation_role="candidate",
            input_sha256="0" * 64,
            ground_truth_sha256="1" * 64,
            slice_ids=("receipt",),
            selector_rank_sha256="2" * 64,
        )

    with pytest.raises(OcrCorpusAuthorityValidationError, match="lowercase SHA256"):
        OcrSelectedCaseV1(
            case_id="cord-v2-000000000000000000000000",
            dataset_id="cord-v2",
            revision_or_release="7f0115a4b758a71d6473b8d085751692da2fef98",
            source_split="validation",
            source_case_ref="data/validation-00000.parquet#row=0",
            evaluation_role="candidate",
            input_sha256="not-a-sha",
            ground_truth_sha256="1" * 64,
            slice_ids=("receipt",),
            selector_rank_sha256="2" * 64,
        )


def test_selection_manifest_contains_hashes_not_truth_content_or_absolute_paths() -> None:
    truth = "private receipt ground truth 4111-1111-1111-1111"
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0", ground_truth=truth),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )
    payload = build_ocr_selection_manifest_v1(
        selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True)

    assert truth not in encoded
    assert "E:\\\\" not in encoded
    assert "/home/" not in encoded
    assert payload["evaluation_role"] == "candidate"
    assert payload["source_split"] == "validation"
    assert payload["case_count"] == 1
    assert len(cast("str", payload["case_set_sha256"])) == 64
    assert (
        payload["authority_registry_sha256"]
        == hashlib.sha256(P6_Q01_DATA01_REGISTRY_PATH.read_bytes()).hexdigest()
    )
    registry = load_ocr_corpus_authority_registry_v1()
    assert payload["data01_registry_sha256"] == registry.data01_registry_sha256
    assert payload["corpus_file_manifest_sha256"] == (
        registry.corpus("cord-v2").data01_binding.file_manifest_sha256
    )
    assert len(cast("str", payload["selector_policy_sha256"])) == 64
    assert len(cast("str", payload["selection_manifest_sha256"])) == 64
    assert validate_ocr_selection_manifest_payload_v1(payload) == payload


def test_manifest_revalidates_selected_case_derived_authority() -> None:
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]
    forged_cases = (
        replace(selected, case_id="cord-v2-000000000000000000000000"),
        replace(selected, selector_rank_sha256="f" * 64),
        replace(selected, revision_or_release="wrong-revision"),
        replace(selected, slice_ids=("receipt", "numeric_dense")),
    )

    for forged in forged_cases:
        with pytest.raises(OcrCorpusAuthorityValidationError):
            build_ocr_selection_manifest_v1(
                (forged,),
                selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
            )


def test_manifest_builder_uses_one_validated_selected_case_snapshot() -> None:
    valid = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]
    forged = replace(
        valid,
        case_id="cord-v2-000000000000000000000000",
        selector_rank_sha256="f" * 64,
    )

    class FlippingSelection:
        iterations = 0

        def __len__(self) -> int:
            return 1

        def __iter__(self) -> Iterator[OcrSelectedCaseV1]:
            self.iterations += 1
            yield valid if self.iterations == 1 else forged

    selection = FlippingSelection()
    payload = build_ocr_selection_manifest_v1(
        cast("Sequence[OcrSelectedCaseV1]", selection),
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )
    cases = cast("list[dict[str, object]]", payload["cases"])

    assert selection.iterations == 1
    assert cases[0]["case_id"] == valid.case_id
    assert cases[0]["selector_rank_sha256"] == valid.selector_rank_sha256
    assert validate_ocr_selection_manifest_payload_v1(payload) == payload


def test_manifest_builder_rejects_selected_case_dataclass_subclasses() -> None:
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]

    class ForgingSelectedCase(OcrSelectedCaseV1):
        def __post_init__(self) -> None:
            pass

        def to_payload(self) -> dict[str, object]:
            return {
                "case_id": "cord-v2-forged",
                "selector_rank_sha256": "f" * 64,
                "slice_ids": ["numeric_dense"],
            }

    forged = ForgingSelectedCase(
        case_id=selected.case_id,
        dataset_id=selected.dataset_id,
        revision_or_release=selected.revision_or_release,
        source_split=selected.source_split,
        source_case_ref=selected.source_case_ref,
        evaluation_role=selected.evaluation_role,
        input_sha256=selected.input_sha256,
        ground_truth_sha256=selected.ground_truth_sha256,
        slice_ids=selected.slice_ids,
        selector_rank_sha256=selected.selector_rank_sha256,
    )

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="exact OcrSelectedCaseV1",
    ):
        build_ocr_selection_manifest_v1(
            (forged,),
            selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
        )


def test_manifest_builder_does_not_dispatch_case_to_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )

    def fail_if_dispatched(_selected: OcrSelectedCaseV1) -> dict[str, object]:
        raise AssertionError("builder dispatched caller-overridable serialization")

    monkeypatch.setattr(OcrSelectedCaseV1, "to_payload", fail_if_dispatched)
    payload = build_ocr_selection_manifest_v1(
        selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )

    assert validate_ocr_selection_manifest_payload_v1(payload) == payload


def test_manifest_validator_rejects_non_plain_json_containers() -> None:
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )
    payload = build_ocr_selection_manifest_v1(
        selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )

    class AlwaysEqualDict(dict[str, object]):
        def __eq__(self, other: object) -> bool:
            return True

        def __ne__(self, other: object) -> bool:
            return False

    top_level = AlwaysEqualDict(payload)
    top_level["authority_registry_sha256"] = "0" * 64
    with pytest.raises(OcrCorpusAuthorityValidationError, match="plain JSON object"):
        validate_ocr_selection_manifest_payload_v1(top_level)

    class CasesList(list[object]):
        pass

    cases_subclass = dict(payload)
    cases_subclass["cases"] = CasesList(cast("list[object]", payload["cases"]))
    with pytest.raises(OcrCorpusAuthorityValidationError, match="plain JSON array"):
        validate_ocr_selection_manifest_payload_v1(cases_subclass)


def test_manifest_validator_rejects_header_case_and_seal_tampering() -> None:
    selected = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )
    payload = build_ocr_selection_manifest_v1(
        selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )

    for key, replacement in (
        ("evaluation_role", "holdout"),
        ("source_split", "test"),
        ("authority_registry_sha256", "0" * 64),
        ("data01_registry_sha256", "1" * 64),
        ("corpus_file_manifest_sha256", "2" * 64),
        ("selector_policy_sha256", "3" * 64),
        ("selection_manifest_sha256", "4" * 64),
    ):
        tampered = cast(
            "dict[str, object]",
            json.loads(json.dumps(payload, ensure_ascii=True)),
        )
        tampered[key] = replacement
        with pytest.raises(OcrCorpusAuthorityValidationError):
            validate_ocr_selection_manifest_payload_v1(tampered)

    tampered_case = cast(
        "dict[str, object]",
        json.loads(json.dumps(payload, ensure_ascii=True)),
    )
    cases = cast("list[dict[str, object]]", tampered_case["cases"])
    cases[0]["ground_truth_sha256"] = "5" * 64
    with pytest.raises(OcrCorpusAuthorityValidationError):
        validate_ocr_selection_manifest_payload_v1(tampered_case)


def test_manifest_rejects_role_mixing() -> None:
    candidate = select_ocr_cases_v1(
        (_candidate("data/validation-00000.parquet#row=0"),),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]
    holdout = select_ocr_cases_v1(
        (_candidate("data/test-00000.parquet#row=0", split="test"),),
        dataset_id="cord-v2",
        evaluation_role="holdout",
        purpose="release_evaluation",
        limit=1,
    )[0]

    with pytest.raises(OcrCorpusAuthorityValidationError, match="cannot mix"):
        build_ocr_selection_manifest_v1(
            (candidate, holdout),
            selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
        )


def test_manifest_rejects_selector_relabeling_or_case_reordering() -> None:
    selected = select_ocr_cases_v1(
        (
            _candidate("data/validation-00000.parquet#row=0"),
            _candidate("data/validation-00000.parquet#row=1"),
        ),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=2,
    )
    with pytest.raises(OcrCorpusAuthorityValidationError, match="not authorized"):
        build_ocr_selection_manifest_v1(selected, selector_id="untrusted-selector-v1")
    with pytest.raises(OcrCorpusAuthorityValidationError, match="selector order"):
        build_ocr_selection_manifest_v1(
            tuple(reversed(selected)),
            selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
        )

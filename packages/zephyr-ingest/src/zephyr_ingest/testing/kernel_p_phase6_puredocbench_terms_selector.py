from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Final, NoReturn, cast

P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_SCHEMA: Final[str] = (
    "kernel_p_phase6_puredocbench_terms_selector_v1"
)
P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01"
)
P6_Q01_PUREDOCBENCH_DATASET_ID: Final[str] = "puredocbench-v1.0"
P6_Q01_PUREDOCBENCH_GITHUB_COMMIT: Final[str] = "33aa1d98522da55e27af3d2c089a888a8aeba363"
P6_Q01_PUREDOCBENCH_HF_REVISION: Final[str] = "dbc6d20b49c7feba5aa43ba7a191dd56374943b6"
P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_terms_selector.json"
)
P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_EVIDENCE_SHA256: Final[str] = (
    "6a02ef64cabb0ee0692c2be2a5ef51059603130f6254d864956494d763885f84"
)
P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_FILE_SHA256: Final[str] = (
    "f4d463bf157280d4af1a722ab9364893d0587a5a17453433edc47ed50eb3a3db"
)

_MAX_SELECTOR_BYTES: Final[int] = 256_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_TOP_LEVEL_KEYS: Final[frozenset[str]] = frozenset(
    {
        "acquisition",
        "authority_effect",
        "blockers",
        "corpus_downloaded",
        "dataset",
        "decision",
        "distribution",
        "evidence_sha256",
        "gate_id",
        "manifest_scan",
        "nonclaims",
        "observed_at",
        "official_sources",
        "provider_executed",
        "role_readiness",
        "schema_version",
        "slice_candidates",
        "terms",
    }
)
_EXPECTED_BLOCKERS: Final[tuple[str, ...]] = (
    "full_corpus_not_acquired_or_locally_verified",
    "extracted_release_manifest_not_locally_validated",
    "clean_classifier_not_implemented",
    "real_degraded_classifier_not_implemented",
    "evaluation_roles_not_assigned",
    "sealed_holdout_not_created",
    "slice_authority_reconciliation_not_completed",
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "puredocbench_acquisition_not_claimed",
    "puredocbench_local_archive_verification_not_claimed",
    "clean_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "digital_degradation_as_real_degradation_not_claimed",
    "language_slice_authority_not_claimed",
    "numeric_dense_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_EXPECTED_ARCHIVE_PARTS: Final[tuple[tuple[str, int, str], ...]] = (
    (
        "pdb_full.tar.part-000",
        4_089_446_400,
        "9ebd7bec847c232c5d1aca391f24954683f5f82f8a7ca27056529370b9772a2f",
    ),
    (
        "pdb_full.tar.part-001",
        4_089_446_400,
        "f9f3db9c5c46ea5903f0c514ce786e91210e5218f449e3d9e5afe37b796184e2",
    ),
    (
        "pdb_full.tar.part-002",
        4_089_446_400,
        "7c6d0c8e08811c088dc0acd4d59a3389a5a3de2ef0a81eba7c58f40f989a8b90",
    ),
    (
        "pdb_full.tar.part-003",
        4_089_446_400,
        "31778157b2aa21734712810bfd56460e97ae3d9c5b93adb7fc3752622345138e",
    ),
    (
        "pdb_full.tar.part-004",
        4_089_446_400,
        "faa6b856e871746ff88d1904702124cf8832954e6e2b8d9c38603d04ca093da7",
    ),
    (
        "pdb_full.tar.part-005",
        4_089_446_400,
        "97b1723189eff6475ed36d53e195acd8d63392761682c3025320adda8ca352e3",
    ),
    (
        "pdb_full.tar.part-006",
        4_089_446_400,
        "5ccdde19c0094cd02b3c318857651a7f658833190f746afe95db809f3ab67d23",
    ),
    (
        "pdb_full.tar.part-007",
        4_089_446_400,
        "179849c360dd90a763c35c5cc85d28a2d3f964899b8f33e0fab6b564b70c5551",
    ),
    (
        "pdb_full.tar.part-008",
        4_089_446_400,
        "89643737968651246b88e79560e71cdaaebf8280131c466c410580ca63893bbe",
    ),
    (
        "pdb_full.tar.part-009",
        802_099_200,
        "2db230331214356efbdb4be97e3e15528ed92c17259e1dd063dbfb126c5aa84d",
    ),
)
_EXPECTED_METADATA_RECEIPTS: Final[tuple[tuple[str, int, str], ...]] = (
    (
        "github/LICENSE_DATA",
        409,
        "683d1e62ec599d07f545aa7c85ab863f465b1aeaac165824ce7935650e006dae",
    ),
    (
        "github/README.md",
        26_282,
        "d4f4c3f53194e7c65e5efe53cec7c3a254194e541511a6af2a7196a4de270916",
    ),
    (
        "github/manifests/release_manifest_candidate_1475.csv",
        939_732,
        "1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195",
    ),
    (
        "hf/DATASET_CARD.md",
        5_127,
        "0f2a79ef0827cd873f8a2a1a1649b883cc994d4bc313c33624906bbb235979eb",
    ),
    (
        "hf/LICENSE",
        665,
        "2b69655b654f0aedac901244ab9b56474d2a9f79cbbb0bc5826f3a0e7caaed38",
    ),
    (
        "hf/SHA256SUMS.txt",
        880,
        "261b5b8282bc0e0763a467f2a5ec89215f4a6925a2d0bc50580a283181c778ac",
    ),
    (
        "hf/README_FULL_DATASET_PARTS.txt",
        186,
        "5b94a23323cff2029c3d90047ec7a4efdaeee2c4d397281eeb0ebb9ccd6b027f",
    ),
    (
        "hf/dataset-metadata.json",
        465,
        "4c9ed4c0ae0995ed2b6638d97aa97d145157b1d4237aa05639b5f5dd0f79f74a",
    ),
    (
        "hf/release_manifest_candidate_1475.csv",
        941_208,
        "ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7",
    ),
    (
        "hf/gt/latest.json",
        583,
        "a6707232a83ea464ccb5bd282ae197bab367b7e9adf2645abbf4cd86a1637f4a",
    ),
    (
        "hf/gt/manifest.json",
        1_337,
        "ac2814c452e94a5981106103382d0d0c77f8106f23d062808ea9f67ec090bcb1",
    ),
    (
        "hf/gt/puredocbench_gt_latest.sha256",
        96,
        "21ebac94904671162fc6cb085c93a279eea7157e2640c1ceba72403401b7cea9",
    ),
    (
        "hf/pdb_full.tar.sha256",
        79,
        "add8d692fc70dbacf1ff875839cd6728086165e0841a97a7b72508166dd17698",
    ),
)


class PureDocBenchTermsSelectorValidationError(ValueError):
    """Raised when the pinned PureDocBench decision drifts or overclaims."""


class PureDocBenchAcquisitionNotAuthorizedError(RuntimeError):
    """Raised when acquisition is attempted through this metadata-only gate."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PureDocBenchTermsSelectorValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _bounded_file_opener(path: str, flags: int) -> int:
    for flag_name in (
        "O_BINARY",
        "O_CLOEXEC",
        "O_NOINHERIT",
        "O_NOCTTY",
        "O_NOFOLLOW",
        "O_NONBLOCK",
    ):
        flag = getattr(os, flag_name, None)
        if type(flag) is int:
            flags |= flag
    return os.open(path, flags)


def _read_json(path: Path) -> tuple[dict[str, object], bytes]:
    if ".." in path.parts:
        raise PureDocBenchTermsSelectorValidationError("selector path boundary is invalid")
    unresolved = path.absolute()
    if _path_has_link_component(unresolved):
        raise PureDocBenchTermsSelectorValidationError("selector path traverses a link")
    try:
        path_before = unresolved.lstat()
        if (
            not stat.S_ISREG(path_before.st_mode)
            or path_before.st_nlink != 1
            or path_before.st_size <= 0
            or path_before.st_size > _MAX_SELECTOR_BYTES
        ):
            raise PureDocBenchTermsSelectorValidationError(
                "selector must be a bounded single-link regular file"
            )
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_file_opener) as stream:
            opened_before = os.fstat(stream.fileno())
            raw = stream.read(_MAX_SELECTOR_BYTES + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except PureDocBenchTermsSelectorValidationError:
        raise
    except OSError as exc:
        raise PureDocBenchTermsSelectorValidationError("selector cannot be read") from exc
    if (
        _path_has_link_component(unresolved)
        or len(raw) != path_before.st_size
        or len(raw) > _MAX_SELECTOR_BYTES
        or not stat.S_ISREG(opened_before.st_mode)
        or opened_before.st_nlink != 1
        or not os.path.samestat(path_before, opened_before)
        or not os.path.samestat(opened_before, opened_after)
        or not os.path.samestat(opened_after, path_after)
        or opened_before.st_size != opened_after.st_size
        or opened_before.st_mtime_ns != opened_after.st_mtime_ns
        or opened_before.st_ctime_ns != opened_after.st_ctime_ns
        or resolved_before != resolved_after
    ):
        raise PureDocBenchTermsSelectorValidationError("selector path identity drifted while read")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PureDocBenchTermsSelectorValidationError(
            "selector must be strict UTF-8 JSON"
        ) from exc
    return _object(value, label="selector"), raw


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise PureDocBenchTermsSelectorValidationError(f"{label} must be an exact object")
    mapping = cast("dict[object, object]", value)
    if not all(type(key) is str for key in mapping):
        raise PureDocBenchTermsSelectorValidationError(f"{label} must use string keys")
    return cast("dict[str, object]", mapping)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise PureDocBenchTermsSelectorValidationError(f"{label} keys drifted")


def _integer(value: object, *, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise PureDocBenchTermsSelectorValidationError(
            f"{label} must be an exact integer >= {minimum}"
        )
    return value


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or value != value.strip():
        raise PureDocBenchTermsSelectorValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise PureDocBenchTermsSelectorValidationError(f"{label} must be lowercase SHA256")
    return text


def _fail(label: str) -> NoReturn:
    raise PureDocBenchTermsSelectorValidationError(f"{label} drifted")


def _expect_exact(value: object, expected: object, *, label: str) -> None:
    if type(value) is not type(expected):
        _fail(f"{label} type")
    if type(expected) is dict:
        observed_object = _object(value, label=label)
        expected_object = cast("dict[str, object]", expected)
        _exact_keys(observed_object, frozenset(expected_object), label=label)
        for key, expected_item in expected_object.items():
            _expect_exact(observed_object[key], expected_item, label=f"{label}.{key}")
        return
    if type(expected) is list:
        observed_items = cast("list[object]", value)
        expected_items = cast("list[object]", expected)
        if len(observed_items) != len(expected_items):
            _fail(f"{label} length")
        for index, expected_item in enumerate(expected_items):
            _expect_exact(observed_items[index], expected_item, label=f"{label}[{index}]")
        return
    if value != expected:
        _fail(label)


def _validate_distribution(value: object) -> None:
    distribution = _object(value, label="distribution")
    _exact_keys(
        distribution,
        frozenset(
            {
                "full_archive_part_bytes",
                "full_archive_part_count",
                "full_archive_parts",
                "full_archive_sha256",
                "gt_archive",
                "huggingface_file_bytes",
                "huggingface_file_count",
                "metadata_receipts",
            }
        ),
        label="distribution",
    )
    if _integer(distribution["full_archive_part_count"], label="full_archive_part_count") != 10:
        _fail("full archive part count")
    if (
        _integer(distribution["full_archive_part_bytes"], label="full_archive_part_bytes")
        != 37_607_116_800
    ):
        _fail("full archive part bytes")
    if (
        _integer(distribution["huggingface_file_count"], label="huggingface_file_count") != 26
        or _integer(distribution["huggingface_file_bytes"], label="huggingface_file_bytes")
        != 37_616_140_862
    ):
        _fail("Hugging Face file inventory")
    if (
        _sha256(distribution["full_archive_sha256"], label="full_archive_sha256")
        != "598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524"
    ):
        _fail("full archive receipt")

    parts = distribution["full_archive_parts"]
    if type(parts) is not list:
        _fail("full archive parts")
    observed_parts = cast("list[object]", parts)
    if len(observed_parts) != len(_EXPECTED_ARCHIVE_PARTS):
        _fail("full archive parts")
    total_bytes = 0
    for index, (expected_path, expected_size, expected_sha256) in enumerate(
        _EXPECTED_ARCHIVE_PARTS
    ):
        part = _object(observed_parts[index], label=f"full_archive_parts[{index}]")
        _exact_keys(part, frozenset({"path", "sha256", "size_bytes"}), label="archive part")
        if (
            _string(part["path"], label="archive part path") != expected_path
            or _integer(part["size_bytes"], label="archive part size") != expected_size
            or _sha256(part["sha256"], label="archive part SHA256") != expected_sha256
        ):
            _fail("archive part receipt")
        total_bytes += expected_size
    if total_bytes != 37_607_116_800:
        _fail("archive part size total")

    _expect_exact(
        distribution["gt_archive"],
        {
            "path": "gt/puredocbench_gt_latest.tar.gz",
            "sha256": "b598cb8daee6602d3254078d74a735c988a7ecbe26a9d2bfa5251a993f406bb8",
            "size_bytes": 8_042_656,
            "version": "2026-07-28",
        },
        label="gt_archive",
    )
    receipts = distribution["metadata_receipts"]
    if type(receipts) is not list:
        _fail("metadata receipts")
    receipt_items = cast("list[object]", receipts)
    if len(receipt_items) != len(_EXPECTED_METADATA_RECEIPTS):
        _fail("metadata receipts")
    for index, (expected_path, expected_size, expected_sha256) in enumerate(
        _EXPECTED_METADATA_RECEIPTS
    ):
        item = receipt_items[index]
        receipt = _object(item, label=f"metadata_receipts[{index}]")
        _exact_keys(receipt, frozenset({"path", "sha256", "size_bytes"}), label="receipt")
        if (
            _string(receipt["path"], label="metadata receipt path") != expected_path
            or _integer(receipt["size_bytes"], label="metadata receipt size", minimum=1)
            != expected_size
            or _sha256(receipt["sha256"], label="metadata receipt SHA256") != expected_sha256
        ):
            _fail("metadata receipt")


def validate_puredocbench_terms_selector_v1(value: object) -> dict[str, object]:
    selector = _object(value, label="selector")
    _exact_keys(selector, _TOP_LEVEL_KEYS, label="selector")
    if selector["schema_version"] != P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_SCHEMA:
        _fail("schema")
    if selector["gate_id"] != P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_GATE_ID:
        _fail("gate")
    if selector["decision"] != "selected_pending_acquisition":
        _fail("decision")
    if selector["observed_at"] != "2026-08-14":
        _fail("observed_at")
    if selector["corpus_downloaded"] is not False or selector["provider_executed"] is not False:
        _fail("execution boundary")

    evidence_sha256 = _sha256(selector["evidence_sha256"], label="evidence_sha256")
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]
    if (
        evidence_sha256 != P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_EVIDENCE_SHA256
        or _sha256_bytes(_canonical_json_bytes(unsigned)) != evidence_sha256
    ):
        _fail("semantic seal")

    _expect_exact(
        selector["dataset"],
        {
            "dataset_id": P6_Q01_PUREDOCBENCH_DATASET_ID,
            "publisher": "PureDocBench authors",
            "release_version": "1.0",
            "title": "PureDocBench",
        },
        label="dataset",
    )
    _expect_exact(
        selector["official_sources"],
        {
            "github": {
                "commit_sha": P6_Q01_PUREDOCBENCH_GITHUB_COMMIT,
                "commit_timestamp": "2026-07-15T12:33:02Z",
                "license_blob_sha": "4b6dc8c059678441ffa21aabdc3298b3429d88ff",
                "release_manifest_blob_sha": "f209e5f3624c7c3a7a4ba6b39071c5c1601b7329",
                "repository_url": "https://github.com/zhihengli-casia/PureDocBench",
                "root_tree_sha": "94102492fc669198cc3b1b0481d86a788bfb3b2d",
            },
            "huggingface": {
                "dataset_url": ("https://huggingface.co/datasets/zhihengli-casia/puredocbench"),
                "last_modified": "2026-07-29T05:12:53.000Z",
                "revision_sha": P6_Q01_PUREDOCBENCH_HF_REVISION,
            },
        },
        label="official_sources",
    )
    _expect_exact(
        selector["terms"],
        {
            "attribution_required": True,
            "commercial_use_allowed": True,
            "dataset_assets_license_id": "CC-BY-4.0",
            "dataset_assets_license_scope": "publisher_declared_all_dataset_assets",
            "modification_notice_required": True,
            "real_degraded_source_status": (
                "synthetic_underlying_documents_with_physical_or_capture_conditions"
            ),
            "source_document_status": "synthetically_generated_not_scraped",
            "terms_status": "eligible_for_separate_bounded_acquisition_gate",
        },
        label="terms",
    )
    _validate_distribution(selector["distribution"])
    _expect_exact(
        selector["manifest_scan"],
        {
            "category_count": 10,
            "clean_path_count": 1_475,
            "digital_degraded_path_count": 1_475,
            "github_manifest_sha256": (
                "1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195"
            ),
            "gt_path_count": 1_475,
            "hf_manifest_sha256": (
                "ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7"
            ),
            "html_path_count": 1_475,
            "line_ending_difference_only": True,
            "normalized_manifest_sha256": (
                "1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195"
            ),
            "official_image_count": 4_425,
            "official_page_count": 1_475,
            "page_info_match_count": 1_475,
            "physical_capture_chain_count": 30,
            "physical_capture_real_degraded_count": 1_275,
            "real_chain_count": 31,
            "real_degraded_path_count": 1_475,
            "screenshot_compressed_excluded_count": 200,
            "source_group_count": 1_475,
            "subcategory_count": 66,
            "subcategory_with_physical_capture_count": 66,
            "unique_page_id_count": 1_475,
            "unmatched_track_path_count": 0,
        },
        label="manifest_scan",
    )
    _expect_exact(
        selector["role_readiness"],
        {
            "assigned_role_group_count": 0,
            "available_source_group_count": 1_475,
            "conservative_role_group_count": 66,
            "holdout_membership_disclosed": False,
            "page_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "role_assignment_status": "not_authorized",
            "role_group_key": "subcategory",
            "source_alignment_key": "page_id",
            "subcategory_atomic_assignment_required": True,
            "track_siblings_must_share_role": True,
        },
        label="role_readiness",
    )
    _expect_exact(
        selector["slice_candidates"],
        [
            {
                "authority_source_group_count": 0,
                "candidate_source_group_count": 1_475,
                "evidence_kind": "publisher_clean_track_and_source_manifest",
                "slice_id": "clean",
                "status": "selected_pending_acquisition_and_classifier",
            },
            {
                "authority_source_group_count": 0,
                "candidate_source_group_count": 1_275,
                "digital_degraded_source_group_count": 1_475,
                "eligible_real_chain_count": 30,
                "evidence_kind": "publisher_physical_or_capture_chain_metadata",
                "excluded_real_chain_label": "screenshot_compressed",
                "excluded_source_group_count": 200,
                "slice_id": "degraded",
                "status": "selected_pending_acquisition_and_classifier",
            },
        ],
        label="slice_candidates",
    )
    _expect_exact(
        selector["acquisition"],
        {
            "authorized": False,
            "full_archive_parts_downloaded": 0,
            "future_gate": "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01",
            "metadata_files_inspected": 13,
            "scope": "metadata_only_terms_selector",
        },
        label="acquisition",
    )
    _expect_exact(
        selector["authority_effect"],
        {
            "clean_authority_granted": False,
            "degraded_authority_granted": False,
            "main_slice_authority_changed": False,
        },
        label="authority_effect",
    )
    _expect_exact(selector["blockers"], list(_EXPECTED_BLOCKERS), label="blockers")
    _expect_exact(selector["nonclaims"], list(_EXPECTED_NONCLAIMS), label="nonclaims")
    return selector


def load_puredocbench_terms_selector_v1(
    path: Path = P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH,
) -> dict[str, object]:
    selector, raw = _read_json(path)
    validated = validate_puredocbench_terms_selector_v1(selector)
    if path == P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH and (
        _sha256_bytes(raw) != P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_FILE_SHA256
    ):
        _fail("checked-in file seal")
    return validated


def assert_puredocbench_acquisition_authorized_v1() -> NoReturn:
    raise PureDocBenchAcquisitionNotAuthorizedError(
        "PureDocBench acquisition requires a separate authorized acquisition gate"
    )

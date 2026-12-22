from __future__ import annotations

import hashlib
import io
import json
import os
import random
import re
import shutil
import stat
import zlib
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Literal, cast

import PIL
from PIL import Image, ImageDraw, ImageEnhance, ImageFilter, ImageFont, features

from zephyr_ingest.testing.kernel_p_phase6_chinese_corpus_lanes import (
    P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
    P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
    load_chinese_corpus_lane_contract_v1,
)

P6_Q01_CHINESE_SYNTHETIC_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01"
P6_Q01_CHINESE_SYNTHETIC_DATASET_ID: Final[str] = "zephyr-chinese-synthetic-ocr"
P6_Q01_CHINESE_SYNTHETIC_REVISION: Final[str] = "v1.0.1"
P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV: Final[str] = "ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT"
P6_Q01_CHINESE_SYNTHETIC_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_chinese_synthetic_corpus_manifest_v2"
)
P6_Q01_CHINESE_SYNTHETIC_RECEIPT_SCHEMA: Final[str] = (
    "kernel_p_phase6_chinese_synthetic_corpus_receipt_v2"
)
P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_chinese_synthetic_corpus_receipt.json"
)
P6_Q01_CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256: Final[str] = (
    "7c6773cd75a601322cc8ff44b2e0175ea2b3c28f0af3b514e905c42337628141"
)
P6_Q01_CHINESE_SYNTHETIC_RENDERER_ID: Final[str] = "pillow-noto-cjk-png-v2"
P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED: Final[str] = "zephyr-p6-q01-chinese-render-v1"
P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED: Final[str] = "zephyr-p6-q01-chinese-degradation-v1"
P6_Q01_CHINESE_SYNTHETIC_PILLOW_VERSION: Final[str] = "12.1.1"
P6_Q01_CHINESE_SYNTHETIC_FREETYPE_VERSION: Final[str] = "2.14.1"
P6_Q01_CHINESE_SYNTHETIC_ZLIB_VERSION: Final[str] = "1.3.1"

EvaluationRole = Literal["calibration", "candidate", "synthetic_holdback"]
ContentProfile = Literal[
    "simplified_chinese",
    "traditional_chinese",
    "numeric_dense",
    "mixed_language",
]
DegradationProfile = Literal["clean", "degraded_v1"]

_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
_CORPUS_RELATIVE_PATH: Final[PurePosixPath] = PurePosixPath(
    "corpus/zephyr-chinese-synthetic-ocr/v1"
)
_ARTIFACT_MANIFEST_NAME: Final[str] = "artifact_manifest.json"
_CASE_MANIFEST_NAME: Final[str] = "cases.jsonl"
_RIGHTS_RECEIPT_NAME: Final[str] = "rights_receipt.json"
_MAX_JSON_BYTES: Final[int] = 4 * 1024 * 1024
_MAX_TEXT_BYTES: Final[int] = 64 * 1024
_MAX_IMAGE_BYTES: Final[int] = 16 * 1024 * 1024
_ENCRYPTED_FILE_ATTRIBUTE: Final[int] = 0x4000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")
_ROLES: Final[tuple[EvaluationRole, ...]] = (
    "calibration",
    "candidate",
    "synthetic_holdback",
)
_PROFILES: Final[tuple[ContentProfile, ...]] = (
    "simplified_chinese",
    "traditional_chinese",
    "numeric_dense",
    "mixed_language",
)
_BLOCKED_CLAIMS: Final[tuple[str, ...]] = (
    "independent_holdout_custody",
    "mandatory_chinese_slice_complete",
    "natural_document_distribution_quality",
    "ocr_provider_quality",
    "real_world_chinese_release_authority",
)


class ChineseSyntheticCorpusValidationError(ValueError):
    """Raised when controlled synthetic Chinese corpus evidence is invalid."""


@dataclass(frozen=True, slots=True)
class ChineseSyntheticFontAsset:
    font_id: str
    relative_path: str
    language_profile: str
    byte_size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class ChineseSyntheticCaseSpec:
    case_id: str
    document_group_id: str
    evaluation_role: EvaluationRole
    content_profile: ContentProfile
    degradation_profile: DegradationProfile
    font_id: str
    ground_truth: str
    slice_ids: tuple[str, ...]
    render_seed: int
    degradation_seed: int


@dataclass(frozen=True, slots=True)
class ChineseSyntheticRenderRequest:
    case_id: str
    ground_truth: str
    font_path: Path
    degradation_profile: DegradationProfile
    render_seed: int
    degradation_seed: int
    width: int = 1400
    height: int = 900


@dataclass(frozen=True, slots=True)
class ChineseSyntheticCorpusResult:
    destination: Path
    manifest_path: Path
    case_count: int
    document_group_count: int
    manifest_sha256: str


@dataclass(frozen=True, slots=True)
class _ChineseSyntheticDeterminismProof:
    run_count: int
    compared_artifact_count: int
    first_manifest_sha256: str
    second_manifest_sha256: str
    first_artifact_set_sha256: str
    second_artifact_set_sha256: str
    byte_equality_verified: bool
    proof_sha256: str


_FONT_ASSETS: Final[tuple[ChineseSyntheticFontAsset, ...]] = (
    ChineseSyntheticFontAsset(
        font_id="noto_sans_cjk_sc_regular_2_004",
        relative_path="assets/fonts/noto-cjk/Sans2.004/NotoSansCJKsc-Regular.otf",
        language_profile="simplified_chinese",
        byte_size=16_437_364,
        sha256="2c76254f6fc379fddfce0a7e84fb5385bb135d3e399294f6eeb6680d0365b74b",
    ),
    ChineseSyntheticFontAsset(
        font_id="noto_sans_cjk_tc_regular_2_004",
        relative_path="assets/fonts/noto-cjk/Sans2.004/NotoSansCJKtc-Regular.otf",
        language_profile="traditional_chinese",
        byte_size=16_435_884,
        sha256="dce08bd4fd91aa8aa76ed8fea4b694c2dfb8550f67871e326843212ddbeb88b4",
    ),
)
_LICENSE_RELATIVE_PATH: Final[str] = "assets/fonts/noto-cjk/Sans2.004/LICENSE.OFL-1.1.txt"
_LICENSE_BYTE_SIZE: Final[int] = 4_301
_LICENSE_SHA256: Final[str] = "6a73f9541c2de74158c0e7cf6b0a58ef774f5a780bf191f2d7ec9cc53efe2bf2"
_FONT_SOURCE_COMMIT: Final[str] = "523d033d6cb47f4a80c58a35753646f5c3608a78"
_FONT_SOURCE_TAG: Final[str] = "Sans2.004"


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
            raise ChineseSyntheticCorpusValidationError("JSON contains a duplicate key")
        result[key] = value
    return result


def _seed_value(namespace: str, case_id: str) -> int:
    digest = hashlib.sha256(f"{namespace}:{case_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _path_is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _is_encrypted_at_rest(path: Path) -> bool:
    attributes = getattr(path.stat(), "st_file_attributes", 0)
    return bool(attributes & _ENCRYPTED_FILE_ATTRIBUTE)


def _require_encrypted(path: Path, *, label: str) -> None:
    try:
        encrypted = _is_encrypted_at_rest(path)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be inspected") from None
    if not encrypted:
        raise ChineseSyntheticCorpusValidationError(
            f"{label} is not covered by verifiable encryption at rest"
        )


def resolve_chinese_synthetic_corpus_root_v1(
    environ: Mapping[str, str] | None = None,
) -> Path:
    environment = os.environ if environ is None else environ
    raw = environment.get(P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV, "")
    if not raw or "\x00" in raw:
        raise ChineseSyntheticCorpusValidationError(
            "Chinese synthetic corpus root is not configured"
        )
    candidate = Path(raw)
    if not candidate.is_absolute() or ".." in candidate.parts:
        raise ChineseSyntheticCorpusValidationError(
            "Chinese synthetic corpus root boundary is invalid"
        )
    try:
        unresolved = candidate.absolute()
        if _path_has_link_component(unresolved):
            raise ChineseSyntheticCorpusValidationError(
                "Chinese synthetic corpus root traverses a link"
            )
        resolved = unresolved.resolve(strict=True)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(
            "Chinese synthetic corpus root cannot be resolved"
        ) from None
    if not resolved.is_dir() or _path_is_within(resolved, _REPOSITORY_ROOT):
        raise ChineseSyntheticCorpusValidationError("Chinese synthetic corpus root is not external")
    _require_encrypted(resolved, label="Chinese synthetic corpus root")
    return resolved


def _safe_relative_path(value: str, *, label: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (
        not value
        or path.is_absolute()
        or ".." in path.parts
        or "\\" in value
        or ":" in value
        or path.as_posix() != value
    ):
        raise ChineseSyntheticCorpusValidationError(f"{label} is not a safe relative path")
    return path


def _read_regular_file(
    path: Path,
    *,
    label: str,
    maximum_bytes: int,
    require_encryption: bool = True,
) -> bytes:
    try:
        if _path_has_link_component(path.absolute()):
            raise ChineseSyntheticCorpusValidationError(f"{label} traverses a link")
        before = path.lstat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_size <= 0
            or before.st_size > maximum_bytes
        ):
            raise ChineseSyntheticCorpusValidationError(
                f"{label} must be a bounded single-link regular file"
            )
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            raw = stream.read(maximum_bytes + 1)
        after = path.lstat()
    except OSError:
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be read") from None
    if (
        not os.path.samestat(before, opened)
        or not os.path.samestat(opened, after)
        or before.st_size != after.st_size
        or before.st_mtime_ns != after.st_mtime_ns
        or len(raw) != after.st_size
        or len(raw) > maximum_bytes
    ):
        raise ChineseSyntheticCorpusValidationError(f"{label} changed while reading")
    if require_encryption:
        _require_encrypted(path, label=label)
    return raw


def _write_new_file(path: Path, raw: bytes, *, label: str) -> None:
    if path.exists():
        raise ChineseSyntheticCorpusValidationError(f"{label} already exists")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError:
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be written") from None
    _require_encrypted(path, label=label)


def _font_asset(font_id: str) -> ChineseSyntheticFontAsset:
    for asset in _FONT_ASSETS:
        if asset.font_id == font_id:
            return asset
    raise ChineseSyntheticCorpusValidationError("synthetic case references an unknown font")


def _validate_font_assets(root: Path) -> dict[str, Path]:
    license_path = root.joinpath(
        *_safe_relative_path(_LICENSE_RELATIVE_PATH, label="font license path").parts
    )
    license_raw = _read_regular_file(
        license_path,
        label="font license",
        maximum_bytes=64 * 1024,
    )
    if len(license_raw) != _LICENSE_BYTE_SIZE or _sha256_bytes(license_raw) != _LICENSE_SHA256:
        raise ChineseSyntheticCorpusValidationError("font license pin drifted")
    if b"SIL OPEN FONT LICENSE Version 1.1" not in license_raw:
        raise ChineseSyntheticCorpusValidationError("font license identity drifted")

    paths: dict[str, Path] = {}
    for asset in _FONT_ASSETS:
        path = root.joinpath(
            *_safe_relative_path(asset.relative_path, label="font asset path").parts
        )
        raw = _read_regular_file(path, label="font asset", maximum_bytes=32 * 1024 * 1024)
        if len(raw) != asset.byte_size or _sha256_bytes(raw) != asset.sha256:
            raise ChineseSyntheticCorpusValidationError("font asset pin drifted")
        paths[asset.font_id] = path
    return paths


def _profile_text(profile: ContentProfile, role_index: int) -> str:
    serial = role_index + 1
    if profile == "simplified_chinese":
        return (
            f"\u6d4b\u8bd5\u6587\u6863 {serial:02d}\n"
            "\u5317\u4eac\u4eca\u65e5\u5929\u6c14\u6674\u6717\uff0c\u6570\u636e\u7ba1\u9053\u8fd0\u884c\u7a33\u5b9a\u3002\n"
            "\u8bf7\u6838\u5bf9\u6761\u76ee\u3001\u91d1\u989d\u4e0e\u65e5\u671f\u3002"
        )
    if profile == "traditional_chinese":
        return (
            f"\u6e2c\u8a66\u6587\u4ef6 {serial:02d}\n"
            "\u81fa\u5317\u4eca\u65e5\u5929\u6c23\u6674\u6717\uff0c\u8cc7\u6599\u7ba1\u7dda\u904b\u4f5c\u7a69\u5b9a\u3002\n"
            "\u8acb\u6838\u5c0d\u689d\u76ee\u3001\u91d1\u984d\u8207\u65e5\u671f\u3002"
        )
    if profile == "numeric_dense":
        return (
            "\u7535\u5b50\u6536\u636e\n"
            f"\u5355\u636e\u53f7: ZP-202608-{serial:04d}\n"
            "\u6570\u91cf: 128  \u5355\u4ef7: CNY 39.50\n"
            "\u5c0f\u8ba1: 5056.00  \u7a0e\u7387: 13%  \u7a0e\u989d: 657.28\n"
            "\u5408\u8ba1: CNY 5713.28  \u65e5\u671f: 2026-08-01"
        )
    return (
        f"Zephyr \u4e2d\u82f1\u6df7\u5408\u6587\u6863 {serial:02d}\n"
        "Pipeline status: \u6210\u529f success\n"
        "Document ID: CN-2026-A17  Confidence target: 99.5%\n"
        "\u8bf7 verify \u6587\u672c, numbers 12345, and punctuation !?"
    )


def build_chinese_synthetic_case_specs_v1() -> tuple[ChineseSyntheticCaseSpec, ...]:
    specs: list[ChineseSyntheticCaseSpec] = []
    for role_index, role in enumerate(_ROLES):
        for profile in _PROFILES:
            group_id = f"{role}-{profile}-g01"
            font_id = (
                "noto_sans_cjk_tc_regular_2_004"
                if profile == "traditional_chinese"
                else "noto_sans_cjk_sc_regular_2_004"
            )
            profile_slices = {
                "simplified_chinese": ("chinese", "simplified_chinese"),
                "traditional_chinese": ("chinese", "traditional_chinese"),
                "numeric_dense": ("chinese", "numeric_dense"),
                "mixed_language": ("chinese", "mixed_language"),
            }[profile]
            for degradation in ("clean", "degraded_v1"):
                suffix = "clean" if degradation == "clean" else "degraded"
                case_id = f"{group_id}-{suffix}"
                slices = (
                    (*profile_slices, "clean")
                    if degradation == "clean"
                    else (*profile_slices, "degraded")
                )
                specs.append(
                    ChineseSyntheticCaseSpec(
                        case_id=case_id,
                        document_group_id=group_id,
                        evaluation_role=role,
                        content_profile=profile,
                        degradation_profile=degradation,
                        font_id=font_id,
                        ground_truth=_profile_text(profile, role_index),
                        slice_ids=tuple(sorted(slices)),
                        render_seed=_seed_value(P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED, case_id),
                        degradation_seed=_seed_value(
                            P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED, case_id
                        ),
                    )
                )
    return tuple(specs)


def validate_chinese_synthetic_case_specs_v1(
    specs: Sequence[ChineseSyntheticCaseSpec],
) -> None:
    if len(specs) != 24:
        raise ChineseSyntheticCorpusValidationError("synthetic case inventory drifted")
    case_ids: set[str] = set()
    group_roles: dict[str, str] = {}
    role_profiles: Counter[tuple[str, str]] = Counter()
    group_counts: Counter[str] = Counter()
    for spec in specs:
        if _IDENTIFIER_RE.fullmatch(spec.case_id) is None or spec.case_id in case_ids:
            raise ChineseSyntheticCorpusValidationError("synthetic case identity drifted")
        case_ids.add(spec.case_id)
        if not spec.ground_truth.strip() or "\x00" in spec.ground_truth:
            raise ChineseSyntheticCorpusValidationError("synthetic ground truth is invalid")
        if spec.evaluation_role not in _ROLES or spec.content_profile not in _PROFILES:
            raise ChineseSyntheticCorpusValidationError("synthetic case classification drifted")
        prior_role = group_roles.setdefault(spec.document_group_id, spec.evaluation_role)
        if prior_role != spec.evaluation_role:
            raise ChineseSyntheticCorpusValidationError("document group crosses evaluation roles")
        _font_asset(spec.font_id)
        role_profiles[(spec.evaluation_role, spec.content_profile)] += 1
        group_counts[spec.document_group_id] += 1
    if set(role_profiles.values()) != {2} or set(group_counts.values()) != {2}:
        raise ChineseSyntheticCorpusValidationError("synthetic role/profile coverage drifted")
    if len(group_roles) != 12:
        raise ChineseSyntheticCorpusValidationError("synthetic document group count drifted")


def _ground_truth_relative_path(spec: ChineseSyntheticCaseSpec) -> str:
    return f"ground_truth/{spec.evaluation_role}/{spec.case_id}.txt"


def _image_relative_path(spec: ChineseSyntheticCaseSpec) -> str:
    return f"images/{spec.evaluation_role}/{spec.case_id}.png"


def _artifact_row(relative_path: str, raw: bytes, *, artifact_kind: str) -> dict[str, object]:
    return {
        "artifact_kind": artifact_kind,
        "byte_size": len(raw),
        "relative_path": relative_path,
        "sha256": _sha256_bytes(raw),
    }


def _rights_receipt_payload() -> dict[str, object]:
    return {
        "content_rights": {
            "provider_generated_text": False,
            "rights_basis": "zephyr_programmatic_original_content_v1",
        },
        "font_rights": {
            "assets": [
                {
                    "byte_size": asset.byte_size,
                    "file_name": PurePosixPath(asset.relative_path).name,
                    "font_id": asset.font_id,
                    "sha256": asset.sha256,
                }
                for asset in _FONT_ASSETS
            ],
            "license_file_sha256": _LICENSE_SHA256,
            "license_spdx": "OFL-1.1",
            "source_commit": _FONT_SOURCE_COMMIT,
            "source_id": "notofonts/noto-cjk",
            "source_tag": _FONT_SOURCE_TAG,
        },
        "gate_id": P6_Q01_CHINESE_SYNTHETIC_GATE_ID,
        "schema_version": "kernel_p_phase6_chinese_synthetic_rights_receipt_v1",
    }


def _expected_renderer_runtime_payload() -> dict[str, object]:
    return {
        "freetype_version": P6_Q01_CHINESE_SYNTHETIC_FREETYPE_VERSION,
        "pillow_version": P6_Q01_CHINESE_SYNTHETIC_PILLOW_VERSION,
        "renderer_id": P6_Q01_CHINESE_SYNTHETIC_RENDERER_ID,
        "zlib_version": P6_Q01_CHINESE_SYNTHETIC_ZLIB_VERSION,
    }


def _require_canonical_renderer_runtime() -> dict[str, object]:
    observed = {
        "freetype_version": features.version_module("freetype2"),
        "pillow_version": PIL.__version__,
        "renderer_id": P6_Q01_CHINESE_SYNTHETIC_RENDERER_ID,
        "zlib_version": zlib.ZLIB_RUNTIME_VERSION,
    }
    expected = _expected_renderer_runtime_payload()
    if observed != expected:
        raise ChineseSyntheticCorpusValidationError("canonical renderer runtime drifted")
    return expected


def _render_png_v1(request: ChineseSyntheticRenderRequest) -> bytes:
    _require_canonical_renderer_runtime()
    font_size = 45 + request.render_seed % 4
    try:
        font = ImageFont.truetype(str(request.font_path), font_size)
    except OSError:
        raise ChineseSyntheticCorpusValidationError(
            "canonical renderer cannot load the font"
        ) from None
    image = Image.new("L", (request.width, request.height), color=248)
    draw = ImageDraw.Draw(image)
    render_rng = random.Random(request.render_seed)
    x = 90 + render_rng.randrange(0, 16)
    y = 80 + render_rng.randrange(0, 16)
    line_gap = font_size + 22
    for line in request.ground_truth.splitlines():
        draw.text((x, y), line, fill=16, font=font, stroke_width=0)
        y += line_gap
    if request.degradation_profile == "degraded_v1":
        degradation_rng = random.Random(request.degradation_seed)
        image = ImageEnhance.Contrast(image).enhance(0.68)
        image = image.filter(ImageFilter.GaussianBlur(radius=0.75))
        pixels = ImageDraw.Draw(image)
        for _ in range(900):
            px = degradation_rng.randrange(0, request.width)
            py = degradation_rng.randrange(0, request.height)
            shade = degradation_rng.randrange(205, 246)
            pixels.point((px, py), fill=shade)
        angle = (-0.65, 0.65)[request.degradation_seed % 2]
        image = image.rotate(
            angle,
            resample=Image.Resampling.BICUBIC,
            expand=False,
            fillcolor=248,
        )
    output = io.BytesIO()
    image.save(output, format="PNG", optimize=False, compress_level=9)
    return output.getvalue()


def _validate_rendered_png(raw: bytes, *, label: str) -> None:
    if len(raw) <= 8 or len(raw) > _MAX_IMAGE_BYTES:
        raise ChineseSyntheticCorpusValidationError(f"{label} is not a bounded PNG")
    try:
        with Image.open(io.BytesIO(raw)) as probe:
            if (
                probe.format != "PNG"
                or probe.size != (1400, 900)
                or probe.mode != "L"
                or getattr(probe, "n_frames", 1) != 1
                or probe.info
            ):
                raise ChineseSyntheticCorpusValidationError(
                    f"{label} does not match the canonical PNG shape"
                )
            probe.verify()
        with Image.open(io.BytesIO(raw)) as decoded:
            decoded.load()
            extrema = cast("tuple[int, int]", decoded.getextrema())
    except ChineseSyntheticCorpusValidationError:
        raise
    except (OSError, SyntaxError, ValueError):
        raise ChineseSyntheticCorpusValidationError(f"{label} cannot be fully decoded") from None
    if extrema[0] == extrema[1]:
        raise ChineseSyntheticCorpusValidationError(f"{label} contains no rendered signal")


def construct_chinese_synthetic_corpus_v1(
    *,
    root: Path,
    destination: Path,
) -> ChineseSyntheticCorpusResult:
    lane_contract = load_chinese_corpus_lane_contract_v1()
    lane = lane_contract.lane("synthetic_controlled_regression")
    if lane.status != "authorized_for_construction" or lane.provider_output_allowed_in_ground_truth:
        raise ChineseSyntheticCorpusValidationError("synthetic lane is not authorized")
    root_input = root.absolute()
    if _path_has_link_component(root_input):
        raise ChineseSyntheticCorpusValidationError("synthetic corpus root traverses a link")
    root = root_input.resolve(strict=True)
    destination = destination.absolute()
    if (
        _path_has_link_component(root)
        or not _path_is_within(destination, root)
        or destination == root
        or destination.exists()
    ):
        raise ChineseSyntheticCorpusValidationError("synthetic destination boundary is invalid")
    _require_encrypted(root, label="Chinese synthetic corpus root")
    font_paths = _validate_font_assets(root)
    renderer_runtime = _require_canonical_renderer_runtime()
    specs = build_chinese_synthetic_case_specs_v1()
    validate_chinese_synthetic_case_specs_v1(specs)

    destination.mkdir(parents=True)
    _require_encrypted(destination, label="synthetic corpus destination")
    artifact_rows: list[dict[str, object]] = []
    case_rows: list[dict[str, object]] = []
    for spec in specs:
        ground_truth_raw = (spec.ground_truth + "\n").encode("utf-8")
        ground_truth_relative = _ground_truth_relative_path(spec)
        ground_truth_path = destination.joinpath(
            *_safe_relative_path(ground_truth_relative, label="ground truth path").parts
        )
        _write_new_file(
            ground_truth_path,
            ground_truth_raw,
            label="synthetic ground truth",
        )
        # The canonical renderer runs only after the immutable GT bytes are fsynced.
        image_raw = _render_png_v1(
            ChineseSyntheticRenderRequest(
                case_id=spec.case_id,
                ground_truth=spec.ground_truth,
                font_path=font_paths[spec.font_id],
                degradation_profile=spec.degradation_profile,
                render_seed=spec.render_seed,
                degradation_seed=spec.degradation_seed,
            )
        )
        _validate_rendered_png(image_raw, label="canonical renderer output")
        image_relative = _image_relative_path(spec)
        image_path = destination.joinpath(
            *_safe_relative_path(image_relative, label="image path").parts
        )
        _write_new_file(image_path, image_raw, label="synthetic image")
        ground_truth_hash = _sha256_bytes(ground_truth_raw)
        image_hash = _sha256_bytes(image_raw)
        case_rows.append(
            {
                "case_id": spec.case_id,
                "content_profile": spec.content_profile,
                "degradation_profile": spec.degradation_profile,
                "degradation_seed": spec.degradation_seed,
                "document_group_id": spec.document_group_id,
                "evaluation_role": spec.evaluation_role,
                "font_id": spec.font_id,
                "ground_truth_preexisted_render": True,
                "ground_truth_relative_path": ground_truth_relative,
                "ground_truth_sha256": ground_truth_hash,
                "input_relative_path": image_relative,
                "input_sha256": image_hash,
                "provider_generated_text": False,
                "render_seed": spec.render_seed,
                "slice_ids": list(spec.slice_ids),
            }
        )
        artifact_rows.extend(
            (
                _artifact_row(
                    ground_truth_relative,
                    ground_truth_raw,
                    artifact_kind="ground_truth_text",
                ),
                _artifact_row(image_relative, image_raw, artifact_kind="ocr_input_png"),
            )
        )

    case_manifest_raw = b"".join(_canonical_json_bytes(row) for row in case_rows)
    case_manifest_path = destination / _CASE_MANIFEST_NAME
    _write_new_file(case_manifest_path, case_manifest_raw, label="case manifest")
    artifact_rows.append(
        _artifact_row(_CASE_MANIFEST_NAME, case_manifest_raw, artifact_kind="case_manifest")
    )
    rights_raw = _canonical_json_bytes(_rights_receipt_payload())
    rights_path = destination / _RIGHTS_RECEIPT_NAME
    _write_new_file(rights_path, rights_raw, label="rights receipt")
    artifact_rows.append(
        _artifact_row(_RIGHTS_RECEIPT_NAME, rights_raw, artifact_kind="rights_receipt")
    )
    artifact_rows.sort(key=lambda row: cast("str", row["relative_path"]))
    role_counts = Counter(spec.evaluation_role for spec in specs)
    profile_counts = Counter(spec.content_profile for spec in specs)
    manifest: dict[str, object] = {
        "allowed_claims": [
            "controlled_synthetic_chinese_ocr_regression",
            "deterministic_render_and_degradation_evidence",
        ],
        "artifact_count": len(artifact_rows),
        "artifact_set_sha256": _sha256_bytes(_canonical_json_bytes(artifact_rows)),
        "artifacts": artifact_rows,
        "blocked_claims": list(_BLOCKED_CLAIMS),
        "case_count": len(specs),
        "case_set_sha256": _sha256_bytes(case_manifest_raw),
        "content_profile_counts": dict(sorted(profile_counts.items())),
        "dataset_id": P6_Q01_CHINESE_SYNTHETIC_DATASET_ID,
        "degradation_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED,
        "document_group_count": len({spec.document_group_id for spec in specs}),
        "document_group_role_isolation": True,
        "encryption_at_rest": "ntfs_efs",
        "gate_id": P6_Q01_CHINESE_SYNTHETIC_GATE_ID,
        "ground_truth_source": "pre_render_programmatic_source_text",
        "release_holdout_present": False,
        "synthetic_holdback_semantics": "source_reconstructable_regression_only",
        "threshold_tuning_eligible": False,
        "independent_holdout_custody": False,
        "lane_contract_file_sha256": P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
        "lane_contract_sha256": P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
        "provider_output_allowed_in_ground_truth": False,
        "render_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED,
        "renderer_id": P6_Q01_CHINESE_SYNTHETIC_RENDERER_ID,
        "renderer_runtime": renderer_runtime,
        "revision": P6_Q01_CHINESE_SYNTHETIC_REVISION,
        "role_counts": dict(sorted(role_counts.items())),
        "schema_version": P6_Q01_CHINESE_SYNTHETIC_MANIFEST_SCHEMA,
        "self_registration_policy": "artifact_manifest_excluded_to_avoid_recursive_hash",
        "status": "constructed_controlled_regression_only",
    }
    manifest["manifest_sha256"] = _sha256_bytes(_canonical_json_bytes(manifest))
    manifest_raw = _canonical_json_bytes(manifest)
    manifest_path = destination / _ARTIFACT_MANIFEST_NAME
    _write_new_file(manifest_path, manifest_raw, label="artifact manifest")
    verified = verify_chinese_synthetic_corpus_v1(root=root, destination=destination)
    return ChineseSyntheticCorpusResult(
        destination=destination,
        manifest_path=manifest_path,
        case_count=cast("int", verified["case_count"]),
        document_group_count=cast("int", verified["document_group_count"]),
        manifest_sha256=cast("str", verified["manifest_sha256"]),
    )


def _load_json_object(path: Path, *, label: str) -> dict[str, object]:
    raw = _read_regular_file(path, label=label, maximum_bytes=_MAX_JSON_BYTES)
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ChineseSyntheticCorpusValidationError(f"{label} is not valid JSON") from None
    if type(value) is not dict:
        raise ChineseSyntheticCorpusValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", value)


def _expect_sha256(value: object, *, label: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ChineseSyntheticCorpusValidationError(f"{label} is not a lowercase SHA256")
    return value


def _expect_int(value: object, *, label: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ChineseSyntheticCorpusValidationError(f"{label} is not a non-negative integer")
    return value


def _parse_case_manifest(cases_raw: bytes) -> tuple[dict[str, object], ...]:
    rows: list[dict[str, object]] = []
    for index, line in enumerate(cases_raw.splitlines()):
        if not line:
            raise ChineseSyntheticCorpusValidationError("case manifest contains an empty row")
        try:
            value = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ChineseSyntheticCorpusValidationError(
                f"case manifest row {index} is invalid"
            ) from None
        if type(value) is not dict:
            raise ChineseSyntheticCorpusValidationError(
                f"case manifest row {index} must be an object"
            )
        rows.append(cast("dict[str, object]", value))
    if len(rows) != 24:
        raise ChineseSyntheticCorpusValidationError("case manifest row count drifted")
    return tuple(rows)


def _validate_case_manifest_rows(
    destination: Path,
    cases_raw: bytes,
) -> None:
    expected_fields = {
        "case_id",
        "content_profile",
        "degradation_profile",
        "degradation_seed",
        "document_group_id",
        "evaluation_role",
        "font_id",
        "ground_truth_preexisted_render",
        "ground_truth_relative_path",
        "ground_truth_sha256",
        "input_relative_path",
        "input_sha256",
        "provider_generated_text",
        "render_seed",
        "slice_ids",
    }
    specs = build_chinese_synthetic_case_specs_v1()
    validate_chinese_synthetic_case_specs_v1(specs)
    rows = _parse_case_manifest(cases_raw)
    for index, (row, spec) in enumerate(zip(rows, specs, strict=True)):
        if set(row) != expected_fields:
            raise ChineseSyntheticCorpusValidationError(f"case manifest row {index} fields drifted")
        ground_truth_relative = _ground_truth_relative_path(spec)
        image_relative = _image_relative_path(spec)
        ground_truth_raw = _read_regular_file(
            destination.joinpath(*PurePosixPath(ground_truth_relative).parts),
            label=f"case[{index}] ground truth",
            maximum_bytes=_MAX_TEXT_BYTES,
        )
        image_raw = _read_regular_file(
            destination.joinpath(*PurePosixPath(image_relative).parts),
            label=f"case[{index}] image",
            maximum_bytes=_MAX_IMAGE_BYTES,
        )
        expected_row: dict[str, object] = {
            "case_id": spec.case_id,
            "content_profile": spec.content_profile,
            "degradation_profile": spec.degradation_profile,
            "degradation_seed": spec.degradation_seed,
            "document_group_id": spec.document_group_id,
            "evaluation_role": spec.evaluation_role,
            "font_id": spec.font_id,
            "ground_truth_preexisted_render": True,
            "ground_truth_relative_path": ground_truth_relative,
            "ground_truth_sha256": _sha256_bytes(ground_truth_raw),
            "input_relative_path": image_relative,
            "input_sha256": _sha256_bytes(image_raw),
            "provider_generated_text": False,
            "render_seed": spec.render_seed,
            "slice_ids": list(spec.slice_ids),
        }
        if ground_truth_raw != (spec.ground_truth + "\n").encode("utf-8"):
            raise ChineseSyntheticCorpusValidationError(
                f"case manifest row {index} ground truth drifted"
            )
        if row != expected_row:
            raise ChineseSyntheticCorpusValidationError(
                f"case manifest row {index} semantic binding drifted"
            )


def verify_chinese_synthetic_corpus_v1(
    *,
    root: Path,
    destination: Path,
) -> dict[str, object]:
    root_input = root.absolute()
    destination_input = destination.absolute()
    if _path_has_link_component(root_input) or _path_has_link_component(destination_input):
        raise ChineseSyntheticCorpusValidationError("synthetic corpus path traverses a link")
    root = root_input.resolve(strict=True)
    destination = destination_input.resolve(strict=True)
    if (
        _path_has_link_component(root)
        or _path_has_link_component(destination)
        or not _path_is_within(destination, root)
        or destination == root
    ):
        raise ChineseSyntheticCorpusValidationError("synthetic corpus boundary is invalid")
    _require_encrypted(root, label="Chinese synthetic corpus root")
    _validate_font_assets(root)
    renderer_runtime = _expected_renderer_runtime_payload()
    manifest_path = destination / _ARTIFACT_MANIFEST_NAME
    manifest = _load_json_object(manifest_path, label="artifact manifest")
    required_fields = {
        "allowed_claims",
        "artifact_count",
        "artifact_set_sha256",
        "artifacts",
        "blocked_claims",
        "case_count",
        "case_set_sha256",
        "content_profile_counts",
        "dataset_id",
        "degradation_seed_namespace",
        "document_group_count",
        "document_group_role_isolation",
        "encryption_at_rest",
        "gate_id",
        "ground_truth_source",
        "independent_holdout_custody",
        "lane_contract_file_sha256",
        "lane_contract_sha256",
        "manifest_sha256",
        "provider_output_allowed_in_ground_truth",
        "release_holdout_present",
        "render_seed_namespace",
        "renderer_id",
        "renderer_runtime",
        "revision",
        "role_counts",
        "schema_version",
        "self_registration_policy",
        "status",
        "synthetic_holdback_semantics",
        "threshold_tuning_eligible",
    }
    if set(manifest) != required_fields:
        raise ChineseSyntheticCorpusValidationError("artifact manifest fields drifted")
    observed_manifest_hash = _expect_sha256(manifest["manifest_sha256"], label="manifest_sha256")
    unsigned = dict(manifest)
    del unsigned["manifest_sha256"]
    if observed_manifest_hash != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise ChineseSyntheticCorpusValidationError("artifact manifest seal drifted")
    expected_scalars: dict[str, object] = {
        "blocked_claims": list(_BLOCKED_CLAIMS),
        "case_count": 24,
        "content_profile_counts": dict.fromkeys(_PROFILES, 6),
        "dataset_id": P6_Q01_CHINESE_SYNTHETIC_DATASET_ID,
        "degradation_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED,
        "document_group_count": 12,
        "document_group_role_isolation": True,
        "encryption_at_rest": "ntfs_efs",
        "gate_id": P6_Q01_CHINESE_SYNTHETIC_GATE_ID,
        "ground_truth_source": "pre_render_programmatic_source_text",
        "independent_holdout_custody": False,
        "lane_contract_file_sha256": P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
        "lane_contract_sha256": P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
        "provider_output_allowed_in_ground_truth": False,
        "release_holdout_present": False,
        "render_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED,
        "renderer_id": P6_Q01_CHINESE_SYNTHETIC_RENDERER_ID,
        "renderer_runtime": renderer_runtime,
        "revision": P6_Q01_CHINESE_SYNTHETIC_REVISION,
        "role_counts": dict.fromkeys(_ROLES, 8),
        "schema_version": P6_Q01_CHINESE_SYNTHETIC_MANIFEST_SCHEMA,
        "self_registration_policy": "artifact_manifest_excluded_to_avoid_recursive_hash",
        "status": "constructed_controlled_regression_only",
        "synthetic_holdback_semantics": "source_reconstructable_regression_only",
        "threshold_tuning_eligible": False,
    }
    for field, expected in expected_scalars.items():
        if manifest[field] != expected:
            raise ChineseSyntheticCorpusValidationError(f"artifact manifest {field} drifted")
    if manifest["allowed_claims"] != [
        "controlled_synthetic_chinese_ocr_regression",
        "deterministic_render_and_degradation_evidence",
    ]:
        raise ChineseSyntheticCorpusValidationError("artifact manifest claims drifted")

    artifacts_value = manifest["artifacts"]
    if not isinstance(artifacts_value, list):
        raise ChineseSyntheticCorpusValidationError("artifact inventory must be a list")
    artifact_rows = cast("list[object]", artifacts_value)
    if _expect_int(manifest["artifact_count"], label="artifact_count") != len(artifact_rows):
        raise ChineseSyntheticCorpusValidationError("artifact count drifted")
    if _expect_sha256(
        manifest["artifact_set_sha256"], label="artifact_set_sha256"
    ) != _sha256_bytes(_canonical_json_bytes(artifact_rows)):
        raise ChineseSyntheticCorpusValidationError("artifact inventory seal drifted")

    registered: set[str] = set()
    prior_path = ""
    for index, row_raw in enumerate(artifact_rows):
        if type(row_raw) is not dict:
            raise ChineseSyntheticCorpusValidationError("artifact row must be an object")
        row = cast("dict[str, object]", row_raw)
        if set(row) != {"artifact_kind", "byte_size", "relative_path", "sha256"}:
            raise ChineseSyntheticCorpusValidationError("artifact row fields drifted")
        relative_raw = row["relative_path"]
        if not isinstance(relative_raw, str):
            raise ChineseSyntheticCorpusValidationError("artifact relative path must be a string")
        relative = _safe_relative_path(relative_raw, label=f"artifact[{index}].relative_path")
        if relative_raw <= prior_path or relative_raw in registered:
            raise ChineseSyntheticCorpusValidationError("artifact paths are not strictly ordered")
        prior_path = relative_raw
        registered.add(relative_raw)
        raw = _read_regular_file(
            destination.joinpath(*relative.parts),
            label=f"artifact[{index}]",
            maximum_bytes=_MAX_IMAGE_BYTES,
        )
        if _expect_int(row["byte_size"], label=f"artifact[{index}].byte_size") != len(
            raw
        ) or _expect_sha256(row["sha256"], label=f"artifact[{index}].sha256") != _sha256_bytes(raw):
            raise ChineseSyntheticCorpusValidationError("artifact content drifted")
        if row["artifact_kind"] == "ocr_input_png":
            _validate_rendered_png(raw, label=f"artifact[{index}] image")
    actual = {
        path.relative_to(destination).as_posix()
        for path in destination.rglob("*")
        if path.is_file()
    }
    expected_actual = registered | {_ARTIFACT_MANIFEST_NAME}
    if actual != expected_actual:
        raise ChineseSyntheticCorpusValidationError("unregistered output detector is not clean")
    cases_raw = _read_regular_file(
        destination / _CASE_MANIFEST_NAME,
        label="case manifest",
        maximum_bytes=_MAX_JSON_BYTES,
    )
    if _expect_sha256(manifest["case_set_sha256"], label="case_set_sha256") != _sha256_bytes(
        cases_raw
    ):
        raise ChineseSyntheticCorpusValidationError("case manifest seal drifted")
    _validate_case_manifest_rows(destination, cases_raw)
    return manifest


def _compare_chinese_synthetic_corpus_runs(
    *,
    root: Path,
    first: Path,
    second: Path,
) -> tuple[dict[str, object], _ChineseSyntheticDeterminismProof]:
    first_input = first.absolute()
    second_input = second.absolute()
    if _path_has_link_component(first_input) or _path_has_link_component(second_input):
        raise ChineseSyntheticCorpusValidationError("determinism run path traverses a link")
    if first_input.resolve(strict=True) == second_input.resolve(strict=True):
        raise ChineseSyntheticCorpusValidationError(
            "determinism proof requires two distinct run directories"
        )
    first_manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=first)
    second_manifest = verify_chinese_synthetic_corpus_v1(root=root, destination=second)
    if first_manifest != second_manifest:
        raise ChineseSyntheticCorpusValidationError("repeated manifests are not deterministic")
    artifacts = cast("list[dict[str, object]]", first_manifest["artifacts"])
    for artifact in artifacts:
        relative = _safe_relative_path(
            cast("str", artifact["relative_path"]), label="determinism artifact path"
        )
        first_bytes = _read_regular_file(
            first.joinpath(*relative.parts),
            label="first determinism artifact",
            maximum_bytes=_MAX_IMAGE_BYTES,
        )
        second_bytes = _read_regular_file(
            second.joinpath(*relative.parts),
            label="second determinism artifact",
            maximum_bytes=_MAX_IMAGE_BYTES,
        )
        if first_bytes != second_bytes:
            raise ChineseSyntheticCorpusValidationError(
                "repeated artifact bytes are not deterministic"
            )
    full_manifest_sha256 = _sha256_bytes(_canonical_json_bytes(first_manifest))
    artifact_set_sha256 = _expect_sha256(
        first_manifest["artifact_set_sha256"], label="artifact_set_sha256"
    )
    proof_fields: dict[str, object] = {
        "byte_equality_verified": True,
        "compared_artifact_count": len(artifacts),
        "first_artifact_set_sha256": artifact_set_sha256,
        "first_manifest_sha256": full_manifest_sha256,
        "run_count": 2,
        "second_artifact_set_sha256": artifact_set_sha256,
        "second_manifest_sha256": full_manifest_sha256,
    }
    return (
        first_manifest,
        _ChineseSyntheticDeterminismProof(
            run_count=2,
            compared_artifact_count=len(artifacts),
            first_manifest_sha256=full_manifest_sha256,
            second_manifest_sha256=full_manifest_sha256,
            first_artifact_set_sha256=artifact_set_sha256,
            second_artifact_set_sha256=artifact_set_sha256,
            byte_equality_verified=True,
            proof_sha256=_sha256_bytes(_canonical_json_bytes(proof_fields)),
        ),
    )


def _validate_determinism_proof(
    proof: _ChineseSyntheticDeterminismProof,
) -> _ChineseSyntheticDeterminismProof:
    if type(proof) is not _ChineseSyntheticDeterminismProof:
        raise ChineseSyntheticCorpusValidationError("determinism proof has an invalid type")
    for label, value in (
        ("first_manifest_sha256", proof.first_manifest_sha256),
        ("second_manifest_sha256", proof.second_manifest_sha256),
        ("first_artifact_set_sha256", proof.first_artifact_set_sha256),
        ("second_artifact_set_sha256", proof.second_artifact_set_sha256),
        ("proof_sha256", proof.proof_sha256),
    ):
        _expect_sha256(value, label=label)
    if (
        proof.run_count != 2
        or proof.compared_artifact_count <= 0
        or not proof.byte_equality_verified
        or proof.first_manifest_sha256 != proof.second_manifest_sha256
        or proof.first_artifact_set_sha256 != proof.second_artifact_set_sha256
    ):
        raise ChineseSyntheticCorpusValidationError(
            "determinism proof does not prove two equal runs"
        )
    proof_fields: dict[str, object] = {
        "byte_equality_verified": proof.byte_equality_verified,
        "compared_artifact_count": proof.compared_artifact_count,
        "first_artifact_set_sha256": proof.first_artifact_set_sha256,
        "first_manifest_sha256": proof.first_manifest_sha256,
        "run_count": proof.run_count,
        "second_artifact_set_sha256": proof.second_artifact_set_sha256,
        "second_manifest_sha256": proof.second_manifest_sha256,
    }
    if proof.proof_sha256 != _sha256_bytes(_canonical_json_bytes(proof_fields)):
        raise ChineseSyntheticCorpusValidationError("determinism proof seal drifted")
    return proof


def _build_chinese_synthetic_public_receipt(
    manifest: Mapping[str, object],
    *,
    determinism_proof: _ChineseSyntheticDeterminismProof,
) -> dict[str, object]:
    proof = _validate_determinism_proof(determinism_proof)
    manifest_hash = _expect_sha256(manifest.get("manifest_sha256"), label="manifest_sha256")
    if (
        proof.first_manifest_sha256 != _sha256_bytes(_canonical_json_bytes(dict(manifest)))
        or proof.first_artifact_set_sha256 != manifest.get("artifact_set_sha256")
        or proof.compared_artifact_count != manifest.get("artifact_count")
    ):
        raise ChineseSyntheticCorpusValidationError("determinism proof does not bind the manifest")
    receipt: dict[str, object] = {
        "aggregate_counts": {
            "case_count": manifest["case_count"],
            "content_profile_counts": manifest["content_profile_counts"],
            "document_group_count": manifest["document_group_count"],
            "role_counts": manifest["role_counts"],
        },
        "allowed_claims": manifest["allowed_claims"],
        "artifact_set_sha256": manifest["artifact_set_sha256"],
        "blocked_claims": manifest["blocked_claims"],
        "case_set_sha256": manifest["case_set_sha256"],
        "dataset_id": P6_Q01_CHINESE_SYNTHETIC_DATASET_ID,
        "determinism": {
            "byte_equality_verified": proof.byte_equality_verified,
            "compared_artifact_count": proof.compared_artifact_count,
            "degradation_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED,
            "first_artifact_set_sha256": proof.first_artifact_set_sha256,
            "first_manifest_sha256": proof.first_manifest_sha256,
            "proof_sha256": proof.proof_sha256,
            "render_seed_namespace": P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED,
            "run_count": proof.run_count,
            "second_artifact_set_sha256": proof.second_artifact_set_sha256,
            "second_manifest_sha256": proof.second_manifest_sha256,
        },
        "encryption_at_rest": "ntfs_efs_verified_during_construction",
        "font_rights": _rights_receipt_payload()["font_rights"],
        "gate_id": P6_Q01_CHINESE_SYNTHETIC_GATE_ID,
        "ground_truth_source": "pre_render_programmatic_source_text",
        "lane_contract_file_sha256": P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
        "lane_contract_sha256": P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
        "manifest_sha256": manifest_hash,
        "provider_generated_text": False,
        "release_holdout_present": False,
        "renderer_runtime": manifest["renderer_runtime"],
        "revision": P6_Q01_CHINESE_SYNTHETIC_REVISION,
        "schema_version": P6_Q01_CHINESE_SYNTHETIC_RECEIPT_SCHEMA,
        "status": "constructed_controlled_regression_only",
        "synthetic_holdback_semantics": "source_reconstructable_regression_only",
        "threshold_tuning_eligible": False,
    }
    receipt["receipt_sha256"] = _sha256_bytes(_canonical_json_bytes(receipt))
    return receipt


def build_chinese_synthetic_public_receipt_v1(
    *,
    root: Path,
    first: Path,
    second: Path,
) -> dict[str, object]:
    if first.exists() or second.exists():
        raise ChineseSyntheticCorpusValidationError(
            "determinism construction requires two fresh run directories"
        )
    completed_runs: list[Path] = []
    try:
        construct_chinese_synthetic_corpus_v1(root=root, destination=first)
        completed_runs.append(first)
        construct_chinese_synthetic_corpus_v1(root=root, destination=second)
        completed_runs.append(second)
        manifest, proof = _compare_chinese_synthetic_corpus_runs(
            root=root,
            first=first,
            second=second,
        )
        return _build_chinese_synthetic_public_receipt(
            manifest,
            determinism_proof=proof,
        )
    except Exception:
        for path in reversed(completed_runs):
            if path.exists():
                shutil.rmtree(path)
        raise


def validate_chinese_synthetic_public_receipt_v1(
    value: Mapping[str, object],
    *,
    manifest: Mapping[str, object] | None = None,
) -> dict[str, object]:
    receipt = dict(value)
    required = {
        "aggregate_counts",
        "allowed_claims",
        "artifact_set_sha256",
        "blocked_claims",
        "case_set_sha256",
        "dataset_id",
        "determinism",
        "encryption_at_rest",
        "font_rights",
        "gate_id",
        "ground_truth_source",
        "lane_contract_file_sha256",
        "lane_contract_sha256",
        "manifest_sha256",
        "provider_generated_text",
        "release_holdout_present",
        "receipt_sha256",
        "renderer_runtime",
        "revision",
        "schema_version",
        "status",
        "synthetic_holdback_semantics",
        "threshold_tuning_eligible",
    }
    if set(receipt) != required:
        raise ChineseSyntheticCorpusValidationError("public receipt fields drifted")
    observed_receipt_hash = _expect_sha256(receipt["receipt_sha256"], label="receipt_sha256")
    unsigned = dict(receipt)
    del unsigned["receipt_sha256"]
    if observed_receipt_hash != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise ChineseSyntheticCorpusValidationError("public receipt seal drifted")
    expected_static: dict[str, object] = {
        "aggregate_counts": {
            "case_count": 24,
            "content_profile_counts": dict.fromkeys(_PROFILES, 6),
            "document_group_count": 12,
            "role_counts": dict.fromkeys(_ROLES, 8),
        },
        "allowed_claims": [
            "controlled_synthetic_chinese_ocr_regression",
            "deterministic_render_and_degradation_evidence",
        ],
        "blocked_claims": list(_BLOCKED_CLAIMS),
        "dataset_id": P6_Q01_CHINESE_SYNTHETIC_DATASET_ID,
        "encryption_at_rest": "ntfs_efs_verified_during_construction",
        "font_rights": _rights_receipt_payload()["font_rights"],
        "gate_id": P6_Q01_CHINESE_SYNTHETIC_GATE_ID,
        "ground_truth_source": "pre_render_programmatic_source_text",
        "lane_contract_file_sha256": P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
        "lane_contract_sha256": P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
        "provider_generated_text": False,
        "release_holdout_present": False,
        "renderer_runtime": _expected_renderer_runtime_payload(),
        "revision": P6_Q01_CHINESE_SYNTHETIC_REVISION,
        "schema_version": P6_Q01_CHINESE_SYNTHETIC_RECEIPT_SCHEMA,
        "status": "constructed_controlled_regression_only",
        "synthetic_holdback_semantics": "source_reconstructable_regression_only",
        "threshold_tuning_eligible": False,
    }
    for field, expected in expected_static.items():
        if receipt[field] != expected:
            raise ChineseSyntheticCorpusValidationError(f"public receipt {field} drifted")
    for field in ("artifact_set_sha256", "case_set_sha256", "manifest_sha256"):
        _expect_sha256(receipt[field], label=f"receipt.{field}")
    determinism_raw = receipt["determinism"]
    if type(determinism_raw) is not dict:
        raise ChineseSyntheticCorpusValidationError("public receipt determinism must be an object")
    determinism = cast("dict[str, object]", determinism_raw)
    if set(determinism) != {
        "byte_equality_verified",
        "compared_artifact_count",
        "degradation_seed_namespace",
        "first_artifact_set_sha256",
        "first_manifest_sha256",
        "proof_sha256",
        "render_seed_namespace",
        "run_count",
        "second_artifact_set_sha256",
        "second_manifest_sha256",
    }:
        raise ChineseSyntheticCorpusValidationError("public receipt determinism fields drifted")
    if (
        determinism["degradation_seed_namespace"] != P6_Q01_CHINESE_SYNTHETIC_DEGRADATION_SEED
        or determinism["render_seed_namespace"] != P6_Q01_CHINESE_SYNTHETIC_RENDER_SEED
    ):
        raise ChineseSyntheticCorpusValidationError("public receipt seed binding drifted")
    byte_equality = determinism["byte_equality_verified"]
    if not isinstance(byte_equality, bool):
        raise ChineseSyntheticCorpusValidationError(
            "receipt determinism byte_equality_verified is not a boolean"
        )
    proof = _validate_determinism_proof(
        _ChineseSyntheticDeterminismProof(
            run_count=_expect_int(determinism["run_count"], label="receipt.run_count"),
            compared_artifact_count=_expect_int(
                determinism["compared_artifact_count"],
                label="receipt.compared_artifact_count",
            ),
            first_manifest_sha256=_expect_sha256(
                determinism["first_manifest_sha256"],
                label="receipt.first_manifest_sha256",
            ),
            second_manifest_sha256=_expect_sha256(
                determinism["second_manifest_sha256"],
                label="receipt.second_manifest_sha256",
            ),
            first_artifact_set_sha256=_expect_sha256(
                determinism["first_artifact_set_sha256"],
                label="receipt.first_artifact_set_sha256",
            ),
            second_artifact_set_sha256=_expect_sha256(
                determinism["second_artifact_set_sha256"],
                label="receipt.second_artifact_set_sha256",
            ),
            byte_equality_verified=byte_equality,
            proof_sha256=_expect_sha256(
                determinism["proof_sha256"],
                label="receipt.proof_sha256",
            ),
        )
    )
    if manifest is not None:
        expected_receipt = _build_chinese_synthetic_public_receipt(
            manifest,
            determinism_proof=proof,
        )
        if receipt != expected_receipt:
            raise ChineseSyntheticCorpusValidationError(
                "public receipt does not bind the verified external corpus"
            )
    load_chinese_corpus_lane_contract_v1()
    return receipt


def load_chinese_synthetic_public_receipt_v1(
    path: Path = P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH,
    *,
    manifest: Mapping[str, object] | None = None,
) -> dict[str, object]:
    raw = _read_regular_file(
        path,
        label="Chinese synthetic public receipt",
        maximum_bytes=256 * 1024,
        require_encryption=False,
    )
    if path == P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH and (
        _sha256_bytes(raw) != P6_Q01_CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256
    ):
        raise ChineseSyntheticCorpusValidationError("checked-in public receipt file seal drifted")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ChineseSyntheticCorpusValidationError(
            "Chinese synthetic public receipt is invalid JSON"
        ) from None
    if type(value) is not dict:
        raise ChineseSyntheticCorpusValidationError(
            "Chinese synthetic public receipt must be an object"
        )
    return validate_chinese_synthetic_public_receipt_v1(
        cast("dict[str, object]", value),
        manifest=manifest,
    )


def expected_chinese_synthetic_corpus_path_v1(root: Path) -> Path:
    return root.joinpath(*_CORPUS_RELATIVE_PATH.parts)


__all__ = [
    "P6_Q01_CHINESE_SYNTHETIC_DATASET_ID",
    "P6_Q01_CHINESE_SYNTHETIC_GATE_ID",
    "P6_Q01_CHINESE_SYNTHETIC_RECEIPT_FILE_SHA256",
    "P6_Q01_CHINESE_SYNTHETIC_RECEIPT_PATH",
    "P6_Q01_CHINESE_SYNTHETIC_RECEIPT_SCHEMA",
    "P6_Q01_CHINESE_SYNTHETIC_REVISION",
    "P6_Q01_CHINESE_SYNTHETIC_ROOT_ENV",
    "ChineseSyntheticCaseSpec",
    "ChineseSyntheticCorpusResult",
    "ChineseSyntheticCorpusValidationError",
    "ChineseSyntheticFontAsset",
    "ChineseSyntheticRenderRequest",
    "build_chinese_synthetic_case_specs_v1",
    "build_chinese_synthetic_public_receipt_v1",
    "construct_chinese_synthetic_corpus_v1",
    "expected_chinese_synthetic_corpus_path_v1",
    "load_chinese_synthetic_public_receipt_v1",
    "resolve_chinese_synthetic_corpus_root_v1",
    "validate_chinese_synthetic_case_specs_v1",
    "validate_chinese_synthetic_public_receipt_v1",
    "verify_chinese_synthetic_corpus_v1",
]

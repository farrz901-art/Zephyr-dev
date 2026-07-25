from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DOCLAYNET_SELECTOR_ADAPTER_VERSION,
    Data01ValidationError,
    hash_file,
)

DOCLAYNET_SELECTION_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_doclaynet_selection_v1"
DOCLAYNET_SOURCE_RELEASE: Final[str] = "1.0.0"

_SPLIT_ANNOTATIONS: Final[tuple[tuple[str, str], ...]] = (
    ("validation", "COCO/val.json"),
    ("test", "COCO/test.json"),
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "doclaynet_archive_checksum_verified_not_claimed",
    "doclaynet_acquisition_complete_not_claimed",
    "benchmark_quality_authority_not_claimed",
    "model_quality_not_claimed",
    "production_readiness_not_claimed",
    "Phase6_complete_not_claimed",
)
_MAX_COCO_JSON_BYTES: Final[int] = 512 * 1024 * 1024
_MAX_SELECTION_MANIFEST_BYTES: Final[int] = 32 * 1024 * 1024
_MAX_IMAGES_PER_SPLIT: Final[int] = 100_000
_MAX_ANNOTATIONS_PER_SPLIT: Final[int] = 2_000_000
_PNG_SIGNATURE: Final[bytes] = b"\x89PNG\r\n\x1a\n"
_WINDOWS_INVALID_FILENAME_CHARS: Final[frozenset[str]] = frozenset('<>:"/\\|?*')
_WINDOWS_RESERVED_NAMES: Final[frozenset[str]] = frozenset(
    {
        "aux",
        "clock$",
        "con",
        "conin$",
        "conout$",
        "nul",
        "prn",
        *(f"com{index}" for index in range(1, 10)),
        *(f"lpt{index}" for index in range(1, 10)),
        "com\u00b9",
        "com\u00b2",
        "com\u00b3",
        "lpt\u00b9",
        "lpt\u00b2",
        "lpt\u00b3",
    }
)
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class DocLayNetAnnotationFile:
    split: str
    path: str
    size: int
    sha256: str
    image_count: int
    annotation_count: int

    def to_payload(self) -> dict[str, object]:
        return {
            "annotation_count": self.annotation_count,
            "image_count": self.image_count,
            "path": self.path,
            "sha256": self.sha256,
            "size": self.size,
            "split": self.split,
        }


@dataclass(frozen=True, slots=True)
class DocLayNetSelectedImage:
    split: str
    image_id: int
    path: str
    width: int
    height: int
    size: int
    sha256: str

    def to_payload(self) -> dict[str, object]:
        return {
            "height": self.height,
            "image_id": self.image_id,
            "path": self.path,
            "sha256": self.sha256,
            "size": self.size,
            "split": self.split,
            "width": self.width,
        }


@dataclass(frozen=True, slots=True)
class DocLayNetSelection:
    annotation_files: tuple[DocLayNetAnnotationFile, ...]
    selected_images: tuple[DocLayNetSelectedImage, ...]
    canonical_selection_sha256: str

    def to_payload(self) -> dict[str, object]:
        return {
            **_selection_basis(
                annotation_files=self.annotation_files,
                selected_images=self.selected_images,
            ),
            "canonical_selection_sha256": self.canonical_selection_sha256,
            "nonclaims": list(_NONCLAIMS),
        }


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Data01ValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json_object(path: Path, *, label: str, max_bytes: int) -> tuple[dict[str, object], bytes]:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError(f"{label} must be a regular file")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be read") from exc
    if len(raw) > max_bytes:
        raise Data01ValidationError(f"{label} exceeds {max_bytes} bytes")
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Data01ValidationError(f"{label} is not strict UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise Data01ValidationError(f"{label} must be a JSON object")
    raw_mapping = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in raw_mapping):
        raise Data01ValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", raw_mapping), raw


def _expect_list(value: object, *, label: str, maximum: int) -> list[object]:
    if not isinstance(value, list):
        raise Data01ValidationError(f"{label} must be an array")
    items = cast("list[object]", value)
    if not items:
        raise Data01ValidationError(f"{label} must not be empty")
    if len(items) > maximum:
        raise Data01ValidationError(f"{label} exceeds the bounded item limit")
    return items


def _expect_mapping(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise Data01ValidationError(f"{label} must be a JSON object")
    raw_mapping = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in raw_mapping):
        raise Data01ValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", raw_mapping)


def _expect_int(value: object, *, label: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise Data01ValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _safe_png_filename(value: object, *, label: str) -> str:
    if not isinstance(value, str) or value != value.strip() or not value:
        raise Data01ValidationError(f"{label} must be a non-empty filename")
    if "\x00" in value or any(character in _WINDOWS_INVALID_FILENAME_CHARS for character in value):
        raise Data01ValidationError(f"{label} contains an unsafe path character")
    path = PurePosixPath(value)
    if len(path.parts) != 1 or path.name in {"", ".", ".."}:
        raise Data01ValidationError(f"{label} must be a PNG basename")
    if value.endswith((" ", ".")) or any(ord(character) < 32 for character in value):
        raise Data01ValidationError(f"{label} is unsafe on Windows")
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeEncodeError as exc:
        raise Data01ValidationError(f"{label} contains invalid Unicode") from exc
    if path.suffix.casefold() != ".png":
        raise Data01ValidationError(f"{label} must reference a PNG file")
    if path.stem.split(".", 1)[0].casefold() in _WINDOWS_RESERVED_NAMES:
        raise Data01ValidationError(f"{label} uses a reserved Windows filename")
    return value


def _assert_directory(path: Path, *, label: str) -> Path:
    if _is_link_like(path) or not path.is_dir():
        raise Data01ValidationError(f"{label} must be a regular directory")
    try:
        return path.resolve(strict=True)
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be resolved") from exc


def _hash_png(path: Path, *, label: str) -> tuple[int, str]:
    if _is_link_like(path) or not path.is_file():
        raise Data01ValidationError(f"{label} must be a regular PNG file")
    try:
        with path.open("rb") as stream:
            signature = stream.read(len(_PNG_SIGNATURE))
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be read") from exc
    if signature != _PNG_SIGNATURE:
        raise Data01ValidationError(f"{label} does not have a PNG signature")
    return hash_file(path)


def _ensure_within_root(path: Path, *, root: Path, label: str) -> None:
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise Data01ValidationError(f"{label} cannot be resolved") from exc
    if not resolved.is_relative_to(root):
        raise Data01ValidationError(f"{label} escapes the DocLayNet source root")


def _load_split(
    *,
    root: Path,
    png_root: Path,
    split: str,
    annotation_path: str,
) -> tuple[DocLayNetAnnotationFile, tuple[DocLayNetSelectedImage, ...]]:
    annotation_file = root / PurePosixPath(annotation_path)
    _ensure_within_root(annotation_file, root=root, label=f"DocLayNet {split} annotation")
    payload, raw = _read_json_object(
        annotation_file,
        label=f"DocLayNet {split} annotation",
        max_bytes=_MAX_COCO_JSON_BYTES,
    )
    images = _expect_list(
        payload.get("images"),
        label=f"DocLayNet {split} images",
        maximum=_MAX_IMAGES_PER_SPLIT,
    )
    annotations = _expect_list(
        payload.get("annotations"),
        label=f"DocLayNet {split} annotations",
        maximum=_MAX_ANNOTATIONS_PER_SPLIT,
    )

    selected: list[DocLayNetSelectedImage] = []
    image_ids: set[int] = set()
    image_paths: set[str] = set()
    for index, raw_image in enumerate(images):
        image = _expect_mapping(raw_image, label=f"{split}.images[{index}]")
        image_id = _expect_int(image.get("id"), label=f"{split}.images[{index}].id")
        if image_id in image_ids:
            raise Data01ValidationError(f"{split} contains duplicate image id: {image_id}")
        image_ids.add(image_id)
        filename = _safe_png_filename(
            image.get("file_name"),
            label=f"{split}.images[{index}].file_name",
        )
        relative_path = f"PNG/{filename}"
        path_key = relative_path.casefold()
        if path_key in image_paths:
            raise Data01ValidationError(f"{split} contains duplicate image path: {relative_path}")
        image_paths.add(path_key)
        image_path = png_root / filename
        _ensure_within_root(image_path, root=root, label=f"{split} selected PNG")
        size, sha256 = _hash_png(image_path, label=f"{split} selected PNG")
        selected.append(
            DocLayNetSelectedImage(
                split=split,
                image_id=image_id,
                path=relative_path,
                width=_expect_int(
                    image.get("width"),
                    label=f"{split}.images[{index}].width",
                    minimum=1,
                ),
                height=_expect_int(
                    image.get("height"),
                    label=f"{split}.images[{index}].height",
                    minimum=1,
                ),
                size=size,
                sha256=sha256,
            )
        )

    annotation_ids: set[int] = set()
    for index, raw_annotation in enumerate(annotations):
        annotation = _expect_mapping(raw_annotation, label=f"{split}.annotations[{index}]")
        annotation_id = _expect_int(
            annotation.get("id"),
            label=f"{split}.annotations[{index}].id",
        )
        if annotation_id in annotation_ids:
            raise Data01ValidationError(
                f"{split} contains duplicate annotation id: {annotation_id}"
            )
        annotation_ids.add(annotation_id)
        image_id = _expect_int(
            annotation.get("image_id"),
            label=f"{split}.annotations[{index}].image_id",
        )
        if image_id not in image_ids:
            raise Data01ValidationError(
                f"{split} annotation references unknown image id: {image_id}"
            )

    annotation_size = len(raw)
    annotation_sha256 = hashlib.sha256(raw).hexdigest()
    actual_size, actual_sha256 = hash_file(annotation_file)
    if (actual_size, actual_sha256) != (annotation_size, annotation_sha256):
        raise Data01ValidationError(f"DocLayNet {split} annotation changed while selecting")
    return (
        DocLayNetAnnotationFile(
            split=split,
            path=annotation_path,
            size=annotation_size,
            sha256=annotation_sha256,
            image_count=len(selected),
            annotation_count=len(annotations),
        ),
        tuple(sorted(selected, key=lambda item: (item.path.casefold(), item.path))),
    )


def _selection_basis(
    *,
    annotation_files: tuple[DocLayNetAnnotationFile, ...],
    selected_images: tuple[DocLayNetSelectedImage, ...],
) -> dict[str, object]:
    return {
        "adapter_version": DOCLAYNET_SELECTOR_ADAPTER_VERSION,
        "annotation_files": [item.to_payload() for item in annotation_files],
        "dataset_id": "doclaynet",
        "schema_version": DOCLAYNET_SELECTION_SCHEMA_VERSION,
        "selected_image_bytes": sum(item.size for item in selected_images),
        "selected_image_count": len(selected_images),
        "selected_images": [item.to_payload() for item in selected_images],
        "selected_splits": [split for split, _ in _SPLIT_ANNOTATIONS],
        "source_release": DOCLAYNET_SOURCE_RELEASE,
        "source_truth_policy": "read_only_source_truth_sha256_guarded",
    }


def collect_doclaynet_validation_test_required_paths_v1(
    source_root: Path,
) -> tuple[str, ...]:
    """Return the bounded archive members required by the validation/test selector."""

    root = _assert_directory(source_root, label="DocLayNet source root")
    coco_root = _assert_directory(root / "COCO", label="DocLayNet COCO directory")
    _ensure_within_root(coco_root, root=root, label="DocLayNet COCO directory")

    required_paths = [annotation_path for _, annotation_path in _SPLIT_ANNOTATIONS]
    global_image_paths: set[str] = set()
    for split, annotation_path in _SPLIT_ANNOTATIONS:
        annotation_file = root / PurePosixPath(annotation_path)
        _ensure_within_root(
            annotation_file,
            root=root,
            label=f"DocLayNet {split} annotation",
        )
        payload, _ = _read_json_object(
            annotation_file,
            label=f"DocLayNet {split} annotation",
            max_bytes=_MAX_COCO_JSON_BYTES,
        )
        images = _expect_list(
            payload.get("images"),
            label=f"DocLayNet {split} images",
            maximum=_MAX_IMAGES_PER_SPLIT,
        )
        image_ids: set[int] = set()
        split_image_paths: set[str] = set()
        for index, raw_image in enumerate(images):
            image = _expect_mapping(raw_image, label=f"{split}.images[{index}]")
            image_id = _expect_int(image.get("id"), label=f"{split}.images[{index}].id")
            if image_id in image_ids:
                raise Data01ValidationError(f"{split} contains duplicate image id: {image_id}")
            image_ids.add(image_id)
            filename = _safe_png_filename(
                image.get("file_name"),
                label=f"{split}.images[{index}].file_name",
            )
            relative_path = f"PNG/{filename}"
            path_key = relative_path.casefold()
            if path_key in split_image_paths:
                raise Data01ValidationError(
                    f"{split} contains duplicate image path: {relative_path}"
                )
            if path_key in global_image_paths:
                raise Data01ValidationError(
                    f"DocLayNet validation/test split overlap: {relative_path}"
                )
            split_image_paths.add(path_key)
            global_image_paths.add(path_key)
            required_paths.append(relative_path)

    return tuple(
        sorted(
            required_paths,
            key=lambda value: (value.casefold(), value),
        )
    )


def build_doclaynet_validation_test_selection_v1(source_root: Path) -> DocLayNetSelection:
    root = _assert_directory(source_root, label="DocLayNet source root")
    coco_root = _assert_directory(root / "COCO", label="DocLayNet COCO directory")
    png_root = _assert_directory(root / "PNG", label="DocLayNet PNG directory")
    _ensure_within_root(coco_root, root=root, label="DocLayNet COCO directory")
    _ensure_within_root(png_root, root=root, label="DocLayNet PNG directory")

    annotation_files: list[DocLayNetAnnotationFile] = []
    selected_images: list[DocLayNetSelectedImage] = []
    global_image_paths: set[str] = set()
    for split, annotation_path in _SPLIT_ANNOTATIONS:
        annotation, images = _load_split(
            root=root,
            png_root=png_root,
            split=split,
            annotation_path=annotation_path,
        )
        annotation_files.append(annotation)
        for image in images:
            path_key = image.path.casefold()
            if path_key in global_image_paths:
                raise Data01ValidationError(
                    f"DocLayNet validation/test split overlap: {image.path}"
                )
            global_image_paths.add(path_key)
            selected_images.append(image)

    ordered_annotations = tuple(annotation_files)
    ordered_images = tuple(
        sorted(
            selected_images,
            key=lambda item: (item.path.casefold(), item.path, item.split, item.image_id),
        )
    )
    basis = _selection_basis(
        annotation_files=ordered_annotations,
        selected_images=ordered_images,
    )
    return DocLayNetSelection(
        annotation_files=ordered_annotations,
        selected_images=ordered_images,
        canonical_selection_sha256=hashlib.sha256(_canonical_json_bytes(basis)).hexdigest(),
    )


def write_doclaynet_selection_manifest_v1(
    source_root: Path,
    *,
    target: Path,
) -> Path:
    selection = build_doclaynet_validation_test_selection_v1(source_root)
    source = _assert_directory(source_root, label="DocLayNet source root")
    parent = _assert_directory(target.parent, label="DocLayNet selection manifest directory")
    candidate = parent / target.name
    if candidate.resolve(strict=False).is_relative_to(source):
        raise Data01ValidationError(
            "DocLayNet selection manifest must not be written into source truth"
        )
    if _is_link_like(candidate):
        raise Data01ValidationError("DocLayNet selection manifest must not be a link")
    content = _canonical_json_bytes(selection.to_payload())
    if candidate.exists():
        try:
            existing = candidate.read_bytes()
        except OSError as exc:
            raise Data01ValidationError("DocLayNet selection manifest cannot be read") from exc
        if existing != content:
            raise Data01ValidationError("DocLayNet selection manifest already exists with drift")
        load_and_validate_doclaynet_selection_manifest_v1(candidate, source_root=source)
        return candidate

    staging = candidate.with_name(f".{candidate.name}.tmp")
    if staging.exists() or _is_link_like(staging):
        raise Data01ValidationError("stale DocLayNet selection manifest staging file exists")
    try:
        with staging.open("xb") as stream:
            stream.write(content)
            stream.flush()
        load_and_validate_doclaynet_selection_manifest_v1(staging, source_root=source)
        staging.replace(candidate)
    except Exception:
        staging.unlink(missing_ok=True)
        raise
    return candidate


def load_and_validate_doclaynet_selection_manifest_v1(
    path: Path,
    *,
    source_root: Path,
) -> DocLayNetSelection:
    payload, raw = _read_json_object(
        path,
        label="DocLayNet selection manifest",
        max_bytes=_MAX_SELECTION_MANIFEST_BYTES,
    )
    selection = build_doclaynet_validation_test_selection_v1(source_root)
    expected_payload = selection.to_payload()
    if payload != expected_payload:
        raise Data01ValidationError(
            "DocLayNet selection manifest does not match current source truth"
        )
    if raw != _canonical_json_bytes(expected_payload):
        raise Data01ValidationError("DocLayNet selection manifest is not canonical JSON")
    digest = payload.get("canonical_selection_sha256")
    if not isinstance(digest, str) or _SHA256_RE.fullmatch(digest) is None:
        raise Data01ValidationError("DocLayNet selection manifest has an invalid canonical digest")
    return selection


__all__ = [
    "DOCLAYNET_SELECTION_SCHEMA_VERSION",
    "DOCLAYNET_SELECTOR_ADAPTER_VERSION",
    "DOCLAYNET_SOURCE_RELEASE",
    "DocLayNetAnnotationFile",
    "DocLayNetSelectedImage",
    "DocLayNetSelection",
    "build_doclaynet_validation_test_selection_v1",
    "collect_doclaynet_validation_test_required_paths_v1",
    "load_and_validate_doclaynet_selection_manifest_v1",
    "write_doclaynet_selection_manifest_v1",
]

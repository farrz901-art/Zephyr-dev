from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import shutil
import stat
import tarfile
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Final, Protocol, cast

from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_source_selection import (
    P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
    P6_Q01_HF_CHINESE_PRIMARY_REVISION,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
    load_hf_chinese_source_selection_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_terms_source_policy import (
    P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256,
    load_hf_chinese_terms_source_policy_v1,
)

P6_Q01_HF_CHINESE_ACQUISITION_SCHEMA: Final[str] = "kernel_p_phase6_q01_hf_chinese_acquisition_v1"
P6_Q01_HF_CHINESE_ACQUISITION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01"
)
P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV: Final[str] = "ZEPHYR_P6_Q01_HF_CHINESE_QUARANTINE_ROOT"
P6_Q01_HF_CHINESE_ACQUISITION_RECEIPT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_q01_hf_chinese_acquisition_receipt.json"
)
P6_Q01_HF_CHINESE_ACQUISITION_EVIDENCE_SHA256: Final[str] = (
    "54b58a6145e71cea71eb2becd899c4526636c808ebba70aa211a7a2f7e684f7a"
)
P6_Q01_HF_CHINESE_ACQUISITION_FILE_SHA256: Final[str] = (
    "45f740e0d84df0d20cb09c01fe02a9db3375e8b6e019e07e6cd00c994cb725a9"
)

_TERMS_URL: Final[str] = "https://huggingface.co/terms-of-service"
_LICENSE_DOC_URL: Final[str] = "https://huggingface.co/docs/hub/repositories-licenses"
_EXPECTED_ROW_COUNT: Final[int] = 2_000
_EXPECTED_ZH_ROW_COUNT: Final[int] = 1_000
_MAX_JSONL_BYTES: Final[int] = 8_000_000
_MAX_DATASET_CARD_BYTES: Final[int] = 64_000
_MAX_TERMS_BYTES: Final[int] = 2_000_000
_MAX_EVIDENCE_BYTES: Final[int] = 2_000_000
_MAX_ARCHIVE_MEMBERS: Final[int] = 4_100
_MAX_ARCHIVE_MEMBER_BYTES: Final[int] = 64 * 1024 * 1024
_MAX_ARCHIVE_TOTAL_BYTES: Final[int] = 2 * 1024**3
_MAX_ARCHIVE_COMPRESSION_RATIO: Final[float] = 20.0
_COPY_CHUNK_BYTES: Final[int] = 8 * 1024 * 1024
_DOWNLOAD_PART_BYTES: Final[int] = 32 * 1024 * 1024
_DOWNLOAD_WORKERS: Final[int] = 8
_DOWNLOAD_ATTEMPTS: Final[int] = 4
_TRANSACTION_MARKER_NAME: Final[str] = ".acquisition_transaction.json"
_ARCHIVE_DOWNLOAD_URL: Final[str] = (
    "https://huggingface.co/datasets/ChatDOC/OCRFlux-bench-single/resolve/"
    f"{P6_Q01_HF_CHINESE_PRIMARY_REVISION}/pdfs.tar.gz?download=true"
)
_ALLOWED_DOWNLOAD_HOSTS: Final[frozenset[str]] = frozenset({"huggingface.co"})
_ALLOWED_DOWNLOAD_HOST_SUFFIXES: Final[tuple[str, ...]] = (".huggingface.co", ".hf.co")
_DOCUMENT_GROUP_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<document_id>.+)_(?P<page_number>[0-9]+)\.pdf"
)
_CANONICAL_UTC_SECONDS_RE: Final[re.Pattern[str]] = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"
)

_EXPECTED_REMOTE_FILES: Final[tuple[tuple[str, int, str, str | None, str | None], ...]] = (
    (
        ".gitattributes",
        2_461,
        "1ef325f1b111266a6b26e0196871bd78baa8c2f3",
        None,
        None,
    ),
    (
        "README.md",
        1_553,
        "f2fcfa4d75fb801f1c761dd269e9c63a9467bd30",
        None,
        "8eda68e06c8a109693e31bd163e7b6b26db4fda230b6f8bb3f5eaec925905ea0",
    ),
    (
        "data.jsonl",
        5_917_732,
        "a19d8c5d9e8710492463dff5d079eeaef16a269e",
        None,
        "9ec96ad8d9954df98b5801d080b8c4fd8e73e5896baabe1335f8eb1ad2667c35",
    ),
    (
        "pdfs.tar.gz",
        655_152_927,
        "e163d6526f9d21a5cc65d951c32724d03b4acc0f",
        "4cd5b1815cc59c69a64038c7dde7bef418f60e00c4b6e512c9b0dd445f28c95f",
        None,
    ),
)

_NONCLAIMS: Final[tuple[str, ...]] = (
    "legal_clearance_not_claimed",
    "per_asset_rights_clearance_not_claimed",
    "original_document_redistribution_not_authorized",
    "commercial_product_use_not_authorized",
    "chinese_slice_authority_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "ocr_provider_execution_not_claimed",
    "ocr_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class HfChineseAcquisitionError(ValueError):
    """Raised when the pinned public-HF acquisition cannot be proven safely."""


@dataclass(frozen=True)
class HfChineseRemoteFile:
    path: str
    size_bytes: int
    blob_id: str
    lfs_sha256: str | None
    content_sha256: str | None


@dataclass(frozen=True)
class HfChineseAcquisitionLayout:
    root: Path
    materialized_root: Path
    cache_root: Path
    staging_root: Path

    @property
    def corpus_root(self) -> Path:
        return self.materialized_root / "corpus"

    @property
    def evidence_root(self) -> Path:
        return self.materialized_root / "evidence"


@dataclass(frozen=True)
class HfChineseTermsObservation:
    observed_at_utc: str
    terms_sha256: str
    license_documentation_sha256: str


@dataclass(frozen=True)
class HfChineseAcquisitionVerification:
    row_count: int
    zh_row_count: int
    pdf_count: int
    document_group_count: int
    corpus_bytes: int
    archive_sha256: str
    pdf_manifest_sha256: str


@dataclass(frozen=True)
class HfChineseAcquisitionResult:
    verification: HfChineseAcquisitionVerification
    repository_receipt: Mapping[str, object]


class _LfsInfoLike(Protocol):
    sha256: str


class _RepoFileLike(Protocol):
    rfilename: str
    size: int
    blob_id: str
    lfs: _LfsInfoLike | None


class _DatasetInfoLike(Protocol):
    sha: str
    siblings: Sequence[_RepoFileLike]


class _HfApiLike(Protocol):
    def dataset_info(
        self, repo_id: str, *, revision: str, files_metadata: bool, timeout: float
    ) -> _DatasetInfoLike: ...


class _HuggingFaceModuleLike(Protocol):
    HfApi: Callable[[], _HfApiLike]

    def hf_hub_download(
        self,
        *,
        repo_id: str,
        filename: str,
        repo_type: str,
        revision: str,
        cache_dir: Path,
        local_dir: Path,
    ) -> str: ...


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _git_blob_id(value: bytes) -> str:
    digest = hashlib.sha1(usedforsecurity=False)
    digest.update(f"blob {len(value)}\0".encode())
    digest.update(value)
    return digest.hexdigest()


def _json_object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise HfChineseAcquisitionError(f"{label} must be an object")
    raw = cast("dict[object, object]", value)
    if not all(type(key) is str for key in raw):
        raise HfChineseAcquisitionError(f"{label} keys must be strings")
    return cast("dict[str, object]", raw)


def _huggingface_module() -> _HuggingFaceModuleLike:
    try:
        module = importlib.import_module("huggingface_hub")
    except ImportError as exc:
        raise HfChineseAcquisitionError(
            "install the zephyr-ingest ccocrv2-acquisition extra"
        ) from exc
    return cast("_HuggingFaceModuleLike", module)


def _hash_file(path: Path, *, expected_size: int | None = None) -> tuple[int, str]:
    if _is_link_like(path) or not path.is_file():
        raise HfChineseAcquisitionError(f"expected a regular acquisition file: {path.name}")
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise HfChineseAcquisitionError("acquisition file identity is unsafe")
            while chunk := stream.read(_COPY_CHUNK_BYTES):
                size += len(chunk)
                digest.update(chunk)
            after = os.fstat(stream.fileno())
    except HfChineseAcquisitionError:
        raise
    except OSError as exc:
        raise HfChineseAcquisitionError("acquisition file cannot be hashed") from exc
    if not os.path.samestat(before, after) or before.st_size != after.st_size:
        raise HfChineseAcquisitionError("acquisition file changed while hashing")
    if expected_size is not None and size != expected_size:
        raise HfChineseAcquisitionError("acquisition file size drifted")
    return size, digest.hexdigest()


def _read_bounded_regular_file(path: Path, *, max_bytes: int) -> bytes:
    if _is_link_like(path) or not path.is_file():
        raise HfChineseAcquisitionError(f"expected a regular acquisition file: {path.name}")
    try:
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1
                or before.st_size > max_bytes
            ):
                raise HfChineseAcquisitionError("acquisition file identity or size is unsafe")
            raw = stream.read(max_bytes + 1)
            after = os.fstat(stream.fileno())
    except HfChineseAcquisitionError:
        raise
    except OSError as exc:
        raise HfChineseAcquisitionError("acquisition file cannot be read") from exc
    if (
        len(raw) > max_bytes
        or not os.path.samestat(before, after)
        or before.st_size != after.st_size
        or len(raw) != before.st_size
    ):
        raise HfChineseAcquisitionError("acquisition file changed while reading")
    return raw


def _hash_open_file(stream: BinaryIO) -> tuple[int, str]:
    stream.seek(0)
    digest = hashlib.sha256()
    size = 0
    while chunk := stream.read(_COPY_CHUNK_BYTES):
        size += len(chunk)
        digest.update(chunk)
    stream.seek(0)
    return size, digest.hexdigest()


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _ensure_no_link_components(path: Path) -> None:
    current = path.absolute()
    while True:
        if current.exists() and _is_link_like(current):
            raise HfChineseAcquisitionError("external acquisition path traverses a link")
        parent = current.parent
        if parent == current:
            return
        current = parent


def _validate_external_root(root: Path) -> Path:
    if not root.is_absolute() or ".." in root.parts:
        raise HfChineseAcquisitionError("external acquisition root must be an absolute path")
    resolved_repo = Path(__file__).resolve().parents[5]
    resolved_root = root.resolve(strict=False)
    if resolved_root == resolved_repo or resolved_repo in resolved_root.parents:
        raise HfChineseAcquisitionError("corpus acquisition root must be outside the repository")
    _ensure_no_link_components(root)
    return root


def default_hf_chinese_acquisition_layout_v1() -> HfChineseAcquisitionLayout:
    raw_root = os.environ.get(P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV)
    if raw_root is None or not raw_root.strip():
        raise HfChineseAcquisitionError(f"{P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV} is required")
    root = _validate_external_root(Path(raw_root))
    return HfChineseAcquisitionLayout(
        root=root,
        materialized_root=root / "materialized",
        cache_root=root / "cache",
        staging_root=root / ".materialized.partial",
    )


def _expected_remote_inventory() -> tuple[HfChineseRemoteFile, ...]:
    return tuple(HfChineseRemoteFile(*row) for row in _EXPECTED_REMOTE_FILES)


def _validate_remote_inventory(
    inventory: Sequence[HfChineseRemoteFile],
) -> tuple[HfChineseRemoteFile, ...]:
    expected = _expected_remote_inventory()
    observed = tuple(sorted(inventory, key=lambda item: item.path))
    if observed != expected:
        raise HfChineseAcquisitionError("pinned Hugging Face remote inventory drifted")
    return observed


def _source_inventory_value(
    inventory: Sequence[HfChineseRemoteFile],
) -> dict[str, object]:
    return {
        "files": [
            {
                "blob_id": item.blob_id,
                "content_sha256": item.content_sha256,
                "lfs_sha256": item.lfs_sha256,
                "path": item.path,
                "size_bytes": item.size_bytes,
            }
            for item in inventory
        ],
        "repository_id": P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
        "revision_sha": P6_Q01_HF_CHINESE_PRIMARY_REVISION,
    }


def _load_remote_inventory(api: _HfApiLike) -> tuple[HfChineseRemoteFile, ...]:
    info = api.dataset_info(
        P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
        revision=P6_Q01_HF_CHINESE_PRIMARY_REVISION,
        files_metadata=True,
        timeout=60.0,
    )
    if info.sha != P6_Q01_HF_CHINESE_PRIMARY_REVISION:
        raise HfChineseAcquisitionError("Hugging Face resolved revision drifted")
    inventory = tuple(
        HfChineseRemoteFile(
            path=item.rfilename,
            size_bytes=item.size,
            blob_id=item.blob_id,
            lfs_sha256=None if item.lfs is None else item.lfs.sha256,
            content_sha256=next(
                (
                    expected_content_sha
                    for path, _, _, _, expected_content_sha in _EXPECTED_REMOTE_FILES
                    if path == item.rfilename
                ),
                None,
            ),
        )
        for item in info.siblings
    )
    return _validate_remote_inventory(inventory)


def _fetch_bounded_url(url: str, *, timeout_seconds: float) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "Zephyr-Q01-acquisition/1"})
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            if response.status != 200 or response.geturl() != url:
                raise HfChineseAcquisitionError("live terms request identity drifted")
            value = response.read(_MAX_TERMS_BYTES + 1)
    except HfChineseAcquisitionError:
        raise
    except OSError as exc:
        raise HfChineseAcquisitionError("live terms request failed") from exc
    if not value or len(value) > _MAX_TERMS_BYTES:
        raise HfChineseAcquisitionError("live terms response is outside bounds")
    return value


def _utc_now_string() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _observe_live_terms(
    fetcher: Callable[[str], bytes],
) -> HfChineseTermsObservation:
    terms = fetcher(_TERMS_URL)
    licenses = fetcher(_LICENSE_DOC_URL)
    terms_text = terms.decode("utf-8", errors="ignore")
    license_text = licenses.decode("utf-8", errors="ignore")
    if (
        "September 15, 2022" not in terms_text
        or "at your own risk" not in terms_text
        or "apache-2.0" not in license_text.lower()
    ):
        raise HfChineseAcquisitionError("live Hugging Face terms semantics drifted")
    return HfChineseTermsObservation(
        observed_at_utc=_utc_now_string(),
        terms_sha256=_sha256_bytes(terms),
        license_documentation_sha256=_sha256_bytes(licenses),
    )


def _validate_bound_controls() -> None:
    selection = load_hf_chinese_source_selection_v1()
    policy = load_hf_chinese_terms_source_policy_v1()
    if (
        selection["evidence_sha256"] != P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256
        or policy["evidence_sha256"] != P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256
    ):
        raise HfChineseAcquisitionError("accepted Chinese source controls drifted")


def _download_snapshot(
    target: Path,
    *,
    cache_root: Path,
    inventory: Sequence[HfChineseRemoteFile],
) -> Mapping[str, Path]:
    huggingface = _huggingface_module()
    target.mkdir(parents=True)
    result: dict[str, Path] = {}
    for item in inventory:
        if item.path == "pdfs.tar.gz":
            result[item.path] = _download_archive_by_ranges(
                target / item.path,
                cache_root=cache_root,
                item=item,
            )
            continue
        local = huggingface.hf_hub_download(
            repo_id=P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
            filename=item.path,
            repo_type="dataset",
            revision=P6_Q01_HF_CHINESE_PRIMARY_REVISION,
            cache_dir=cache_root,
            local_dir=target,
        )
        result[item.path] = Path(local)
    metadata = target / ".cache"
    if metadata.exists():
        shutil.rmtree(metadata)
    return result


def _download_host_allowed(url: str) -> bool:
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ""
    return parsed.scheme == "https" and (
        host in _ALLOWED_DOWNLOAD_HOSTS
        or any(host.endswith(suffix) for suffix in _ALLOWED_DOWNLOAD_HOST_SUFFIXES)
    )


def _download_range_once(
    *,
    target: Path,
    start: int,
    end: int,
    total_size: int,
) -> None:
    request = urllib.request.Request(
        _ARCHIVE_DOWNLOAD_URL,
        headers={
            "Accept-Encoding": "identity",
            "Range": f"bytes={start}-{end}",
            "User-Agent": "Zephyr-Q01-acquisition/1",
        },
    )
    partial = target.with_suffix(".partial")
    partial.unlink(missing_ok=True)
    expected_size = end - start + 1
    with urllib.request.urlopen(request, timeout=120.0) as response:
        if (
            response.status != 206
            or not _download_host_allowed(response.geturl())
            or response.headers.get("Content-Range") != f"bytes {start}-{end}/{total_size}"
            or response.headers.get("Content-Length") != str(expected_size)
        ):
            raise HfChineseAcquisitionError("archive range response identity drifted")
        size = 0
        with partial.open("xb") as stream:
            while chunk := response.read(_COPY_CHUNK_BYTES):
                stream.write(chunk)
                size += len(chunk)
            stream.flush()
            os.fsync(stream.fileno())
    if size != expected_size:
        partial.unlink(missing_ok=True)
        raise HfChineseAcquisitionError("archive range response size drifted")
    partial.replace(target)


def _download_range(
    *,
    target: Path,
    start: int,
    end: int,
    total_size: int,
) -> None:
    expected_size = end - start + 1
    if target.is_file() and not _is_link_like(target) and target.stat().st_size == expected_size:
        return
    if target.exists() or _is_link_like(target):
        raise HfChineseAcquisitionError("archive range cache entry is unsafe")
    last_error: OSError | urllib.error.URLError | None = None
    for _ in range(_DOWNLOAD_ATTEMPTS):
        try:
            _download_range_once(
                target=target,
                start=start,
                end=end,
                total_size=total_size,
            )
            return
        except (OSError, urllib.error.URLError) as exc:
            last_error = exc
            target.with_suffix(".partial").unlink(missing_ok=True)
    raise HfChineseAcquisitionError("archive range download failed") from last_error


def _download_archive_by_ranges(
    target: Path,
    *,
    cache_root: Path,
    item: HfChineseRemoteFile,
) -> Path:
    if item.lfs_sha256 is None:
        raise HfChineseAcquisitionError("archive LFS hash is missing")
    verified = cache_root / "pdfs.tar.gz.verified"
    if verified.exists() or _is_link_like(verified):
        _, sha256 = _hash_file(verified, expected_size=item.size_bytes)
        if sha256 != item.lfs_sha256:
            raise HfChineseAcquisitionError("cached archive LFS hash drifted")
        return verified
    parts_root = cache_root / "ocrflux-pdfs-tar-gz-parts"
    parts_root.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(parts_root)
    ranges = tuple(
        (index, start, min(start + _DOWNLOAD_PART_BYTES - 1, item.size_bytes - 1))
        for index, start in enumerate(range(0, item.size_bytes, _DOWNLOAD_PART_BYTES))
    )
    with ThreadPoolExecutor(max_workers=_DOWNLOAD_WORKERS) as executor:
        futures = [
            executor.submit(
                _download_range,
                target=parts_root / f"{index:04d}.part",
                start=start,
                end=end,
                total_size=item.size_bytes,
            )
            for index, start, end in ranges
        ]
        try:
            for future in as_completed(futures):
                future.result()
        except Exception:
            for future in futures:
                future.cancel()
            raise
    assembling = cache_root / "pdfs.tar.gz.assembling"
    assembling.unlink(missing_ok=True)
    with assembling.open("xb") as output:
        for index, start, end in ranges:
            part = parts_root / f"{index:04d}.part"
            expected_size = end - start + 1
            if _is_link_like(part) or not part.is_file() or part.stat().st_size != expected_size:
                raise HfChineseAcquisitionError("archive range cache is incomplete")
            with part.open("rb") as source:
                shutil.copyfileobj(source, output, length=_COPY_CHUNK_BYTES)
        output.flush()
        os.fsync(output.fileno())
    _, sha256 = _hash_file(assembling, expected_size=item.size_bytes)
    if sha256 != item.lfs_sha256:
        assembling.unlink(missing_ok=True)
        raise HfChineseAcquisitionError("assembled archive LFS hash drifted")
    assembling.replace(verified)
    shutil.rmtree(parts_root)
    del target
    return verified


def _validate_downloads(
    paths: Mapping[str, Path], inventory: Sequence[HfChineseRemoteFile]
) -> None:
    if frozenset(paths) != frozenset(item.path for item in inventory):
        raise HfChineseAcquisitionError("download result keys drifted")
    for item in inventory:
        path = paths[item.path]
        size, sha256 = _hash_file(path, expected_size=item.size_bytes)
        del size
        if item.lfs_sha256 is not None:
            if sha256 != item.lfs_sha256:
                raise HfChineseAcquisitionError(f"LFS hash drifted: {item.path}")
            continue
        raw = path.read_bytes()
        if _git_blob_id(raw) != item.blob_id:
            raise HfChineseAcquisitionError(f"Git blob identity drifted: {item.path}")
        if item.content_sha256 is not None and sha256 != item.content_sha256:
            raise HfChineseAcquisitionError(f"content hash drifted: {item.path}")


def _parse_data_jsonl(path: Path) -> tuple[dict[str, str], ...]:
    raw = _read_bounded_regular_file(path, max_bytes=_MAX_JSONL_BYTES)
    if not raw:
        raise HfChineseAcquisitionError("data.jsonl is outside bounds")
    rows: list[dict[str, str]] = []
    seen_names: set[str] = set()
    try:
        text = raw.decode("utf-8")
        for line_number, line in enumerate(text.splitlines(), start=1):
            value: object = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
            row = _json_object(value, label=f"data.jsonl row {line_number}")
            if frozenset(row) != frozenset({"language", "markdown", "pdf_name"}):
                raise HfChineseAcquisitionError(f"data.jsonl row {line_number} schema drifted")
            language = row["language"]
            markdown = row["markdown"]
            pdf_name = row["pdf_name"]
            if (
                type(language) is not str
                or language not in {"zh", "en"}
                or type(markdown) is not str
                or not markdown.strip()
                or type(pdf_name) is not str
            ):
                raise HfChineseAcquisitionError(f"data.jsonl row {line_number} value drifted")
            safe = PurePosixPath(pdf_name)
            if (
                safe.is_absolute()
                or len(safe.parts) != 1
                or safe.name != pdf_name
                or safe.suffix.lower() != ".pdf"
                or pdf_name in seen_names
                or _DOCUMENT_GROUP_RE.fullmatch(pdf_name) is None
            ):
                raise HfChineseAcquisitionError(
                    f"data.jsonl row {line_number} PDF identity drifted"
                )
            seen_names.add(pdf_name)
            rows.append(
                {
                    "language": language,
                    "markdown": markdown,
                    "pdf_name": pdf_name,
                }
            )
    except HfChineseAcquisitionError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HfChineseAcquisitionError("data.jsonl cannot be parsed") from exc
    if len(rows) != _EXPECTED_ROW_COUNT:
        raise HfChineseAcquisitionError("data.jsonl row count drifted")
    if sum(row["language"] == "zh" for row in rows) != _EXPECTED_ZH_ROW_COUNT:
        raise HfChineseAcquisitionError("data.jsonl Chinese row count drifted")
    return tuple(rows)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise HfChineseAcquisitionError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _safe_tar_member_path(name: str) -> PurePosixPath:
    value = PurePosixPath(name)
    if (
        not name
        or "\\" in name
        or value.is_absolute()
        or any(part in {"", ".", ".."} for part in value.parts)
        or ":" in value.parts[0]
    ):
        raise HfChineseAcquisitionError("archive member path is unsafe")
    return value


def _extract_pdfs(
    archive_path: Path,
    *,
    rows: Sequence[Mapping[str, str]],
    destination: Path,
    expected_archive_size: int,
    expected_archive_sha256: str,
) -> tuple[list[dict[str, object]], int, int]:
    expected_names = {row["pdf_name"] for row in rows}
    found: set[str] = set()
    total_size = 0
    member_count = 0
    validated_members: list[tuple[str, str, int]] = []
    try:
        if _is_link_like(archive_path):
            raise HfChineseAcquisitionError("archive file identity is unsafe")
        with archive_path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise HfChineseAcquisitionError("archive file identity is unsafe")
            archive_size, archive_sha256 = _hash_open_file(stream)
            if archive_size != expected_archive_size or archive_sha256 != expected_archive_sha256:
                raise HfChineseAcquisitionError("archive identity drifted before extraction")
            with tarfile.open(fileobj=stream, mode="r:gz") as archive:
                for member in archive:
                    member_count += 1
                    if member_count > _MAX_ARCHIVE_MEMBERS:
                        raise HfChineseAcquisitionError("archive member count exceeds bounds")
                    relative = _safe_tar_member_path(member.name.rstrip("/"))
                    if (
                        member.issym()
                        or member.islnk()
                        or (not member.isdir() and not member.isfile())
                    ):
                        raise HfChineseAcquisitionError("archive contains a forbidden member type")
                    member_kind = "directory" if member.isdir() else "file"
                    validated_members.append((member.name, member_kind, member.size))
                    if member.isdir():
                        continue
                    if member.size > _MAX_ARCHIVE_MEMBER_BYTES:
                        raise HfChineseAcquisitionError("archive member exceeds size bounds")
                    total_size += member.size
                    if (
                        total_size > _MAX_ARCHIVE_TOTAL_BYTES
                        or total_size / max(archive_size, 1) > _MAX_ARCHIVE_COMPRESSION_RATIO
                    ):
                        raise HfChineseAcquisitionError("archive expansion exceeds bounds")
                    if relative.name not in expected_names or relative.suffix.lower() != ".pdf":
                        raise HfChineseAcquisitionError("archive contains an unreferenced file")
                    if relative.name in found:
                        raise HfChineseAcquisitionError("archive PDF basename is duplicated")
                    found.add(relative.name)
                if frozenset(found) != frozenset(expected_names):
                    raise HfChineseAcquisitionError("JSONL-to-archive PDF mapping is incomplete")

            stream.seek(0)
            destination.mkdir(parents=True)
            manifest: list[dict[str, object]] = []
            observed_members: list[tuple[str, str, int]] = []
            with tarfile.open(fileobj=stream, mode="r:gz") as archive:
                for member in archive:
                    member_kind = "directory" if member.isdir() else "file"
                    observed_members.append((member.name, member_kind, member.size))
                    if not member.isfile():
                        continue
                    relative = _safe_tar_member_path(member.name)
                    pdf_name = relative.name
                    if pdf_name not in expected_names:
                        raise HfChineseAcquisitionError("archive contains an unreferenced file")
                    source = archive.extractfile(member)
                    if source is None:
                        raise HfChineseAcquisitionError("archive PDF member cannot be read")
                    target = destination / pdf_name
                    digest = hashlib.sha256()
                    size = 0
                    with source, target.open("xb") as output:
                        while chunk := source.read(_COPY_CHUNK_BYTES):
                            output.write(chunk)
                            digest.update(chunk)
                            size += len(chunk)
                    if size != member.size:
                        raise HfChineseAcquisitionError("extracted PDF size drifted")
                    manifest.append(
                        {
                            "pdf_name": pdf_name,
                            "sha256": digest.hexdigest(),
                            "size_bytes": size,
                        }
                    )
            if observed_members != validated_members:
                raise HfChineseAcquisitionError("archive members changed during extraction")
            final_size, final_sha256 = _hash_open_file(stream)
            after = os.fstat(stream.fileno())
            if (
                not os.path.samestat(before, after)
                or before.st_size != after.st_size
                or final_size != expected_archive_size
                or final_sha256 != expected_archive_sha256
            ):
                raise HfChineseAcquisitionError("archive changed during extraction")
    except HfChineseAcquisitionError:
        raise
    except (OSError, tarfile.TarError) as exc:
        raise HfChineseAcquisitionError("PDF archive cannot be safely extracted") from exc
    return (
        sorted(manifest, key=lambda item: cast("str", item["pdf_name"])),
        member_count,
        total_size,
    )


def _write_json(path: Path, value: object) -> str:
    raw = _canonical_json_bytes(value)
    path.write_bytes(raw)
    return _sha256_bytes(raw)


def _write_jsonl(path: Path, rows: Sequence[Mapping[str, object]]) -> str:
    digest = hashlib.sha256()
    with path.open("xb") as stream:
        for row in rows:
            raw = _canonical_json_bytes(row)
            stream.write(raw)
            digest.update(raw)
    return digest.hexdigest()


def _transaction_marker_value() -> dict[str, object]:
    return {
        "gate_id": P6_Q01_HF_CHINESE_ACQUISITION_GATE_ID,
        "repository_id": P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
        "revision_sha": P6_Q01_HF_CHINESE_PRIMARY_REVISION,
        "state": "materializing",
    }


def _recover_stale_staging(layout: HfChineseAcquisitionLayout) -> None:
    if not (layout.staging_root.exists() or _is_link_like(layout.staging_root)):
        return
    if _is_link_like(layout.staging_root) or not layout.staging_root.is_dir():
        raise HfChineseAcquisitionError("stale acquisition staging root is unsafe")
    marker = layout.staging_root / _TRANSACTION_MARKER_NAME
    if _is_link_like(marker) or not marker.is_file():
        raise HfChineseAcquisitionError("stale acquisition staging marker is missing")
    try:
        value: object = json.loads(
            _read_bounded_regular_file(marker, max_bytes=16_000),
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HfChineseAcquisitionError("stale acquisition staging marker is invalid") from exc
    if _json_object(value, label="transaction marker") != _transaction_marker_value():
        raise HfChineseAcquisitionError("stale acquisition staging marker drifted")
    shutil.rmtree(layout.staging_root)


def _repository_receipt(
    *,
    terms: HfChineseTermsObservation,
    verification: HfChineseAcquisitionVerification,
    source_inventory_sha256: str,
    dataset_card_sha256: str,
    data_jsonl_sha256: str,
    archive_member_count: int,
    archive_total_bytes: int,
) -> dict[str, object]:
    value: dict[str, object] = {
        "authority_effect": {
            "acquisition_completed": True,
            "chinese_slice_authorized": False,
            "commercial_product_use_authorized": False,
            "main_authority_registry_changed": False,
            "provider_executed": False,
            "redistribution_authorized": False,
            "roles_assigned": False,
            "sealed_holdout_created": False,
        },
        "dataset": {
            "archive_member_count": archive_member_count,
            "archive_sha256": verification.archive_sha256,
            "archive_total_uncompressed_bytes": archive_total_bytes,
            "corpus_bytes": verification.corpus_bytes,
            "data_jsonl_sha256": data_jsonl_sha256,
            "dataset_card_sha256": dataset_card_sha256,
            "document_group_count": verification.document_group_count,
            "pdf_count": verification.pdf_count,
            "pdf_manifest_sha256": verification.pdf_manifest_sha256,
            "repository_id": P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
            "revision_sha": P6_Q01_HF_CHINESE_PRIMARY_REVISION,
            "row_count": verification.row_count,
            "source_inventory_sha256": source_inventory_sha256,
            "source_statement": "sampled_from_private_document_datasets",
            "zh_row_count": verification.zh_row_count,
        },
        "decision": "pinned_public_hf_assets_materialized_in_external_quarantine",
        "gate_id": P6_Q01_HF_CHINESE_ACQUISITION_GATE_ID,
        "input_bindings": {
            "source_selection_evidence_sha256": (
                P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256
            ),
            "terms_source_policy_evidence_sha256": (
                P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256
            ),
        },
        "nonclaims": list(_NONCLAIMS),
        "schema_version": P6_Q01_HF_CHINESE_ACQUISITION_SCHEMA,
        "terms_observation": {
            "hugging_face_license_documentation_sha256": (terms.license_documentation_sha256),
            "hugging_face_terms_sha256": terms.terms_sha256,
            "observed_at_utc": terms.observed_at_utc,
            "terms_semantics_rechecked": True,
        },
    }
    value["evidence_sha256"] = _sha256_bytes(_canonical_json_bytes(value))
    return value


def _validate_receipt(value: object) -> dict[str, object]:
    receipt = _json_object(value, label="acquisition receipt")
    expected_top_keys = frozenset(
        {
            "authority_effect",
            "dataset",
            "decision",
            "evidence_sha256",
            "gate_id",
            "input_bindings",
            "nonclaims",
            "schema_version",
            "terms_observation",
        }
    )
    if frozenset(receipt) != expected_top_keys:
        raise HfChineseAcquisitionError("acquisition receipt keys drifted")
    unsigned = dict(receipt)
    evidence_sha256 = unsigned.pop("evidence_sha256")
    if (
        evidence_sha256 != _sha256_bytes(_canonical_json_bytes(unsigned))
        or receipt["schema_version"] != P6_Q01_HF_CHINESE_ACQUISITION_SCHEMA
        or receipt["gate_id"] != P6_Q01_HF_CHINESE_ACQUISITION_GATE_ID
        or receipt["decision"] != "pinned_public_hf_assets_materialized_in_external_quarantine"
        or receipt["nonclaims"] != list(_NONCLAIMS)
    ):
        raise HfChineseAcquisitionError("acquisition receipt seal or policy drifted")
    if receipt["authority_effect"] != {
        "acquisition_completed": True,
        "chinese_slice_authorized": False,
        "commercial_product_use_authorized": False,
        "main_authority_registry_changed": False,
        "provider_executed": False,
        "redistribution_authorized": False,
        "roles_assigned": False,
        "sealed_holdout_created": False,
    }:
        raise HfChineseAcquisitionError("acquisition receipt authority effect drifted")
    if receipt["input_bindings"] != {
        "source_selection_evidence_sha256": P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
        "terms_source_policy_evidence_sha256": (
            P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256
        ),
    }:
        raise HfChineseAcquisitionError("acquisition receipt input binding drifted")
    _validate_terms_observation(receipt["terms_observation"])
    return receipt


def _validate_terms_observation(value: object) -> dict[str, object]:
    observation = _json_object(value, label="terms observation")
    if frozenset(observation) != frozenset(
        {
            "hugging_face_license_documentation_sha256",
            "hugging_face_terms_sha256",
            "observed_at_utc",
            "terms_semantics_rechecked",
        }
    ):
        raise HfChineseAcquisitionError("terms observation keys drifted")
    license_sha256 = observation["hugging_face_license_documentation_sha256"]
    terms_sha256 = observation["hugging_face_terms_sha256"]
    observed_at_utc = observation["observed_at_utc"]
    if (
        type(license_sha256) is not str
        or re.fullmatch(r"[0-9a-f]{64}", license_sha256) is None
        or type(terms_sha256) is not str
        or re.fullmatch(r"[0-9a-f]{64}", terms_sha256) is None
        or type(observed_at_utc) is not str
        or observation["terms_semantics_rechecked"] is not True
    ):
        raise HfChineseAcquisitionError("terms observation value drifted")
    if _CANONICAL_UTC_SECONDS_RE.fullmatch(observed_at_utc) is None:
        raise HfChineseAcquisitionError("terms observation timestamp drifted")
    try:
        datetime.strptime(observed_at_utc, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as exc:
        raise HfChineseAcquisitionError("terms observation timestamp drifted") from exc
    return observation


def _trusted_receipt_identity(value: object) -> dict[str, object]:
    receipt = dict(_validate_receipt(value))
    receipt.pop("evidence_sha256")
    terms_observation = dict(_validate_terms_observation(receipt["terms_observation"]))
    terms_observation.pop("observed_at_utc")
    receipt["terms_observation"] = terms_observation
    return receipt


def _scan_materialized_files(
    root: Path,
) -> tuple[tuple[str, int, int, int, int, int], ...]:
    if _is_link_like(root) or not root.is_dir():
        raise HfChineseAcquisitionError("materialized corpus root is unsafe")
    _ensure_no_link_components(root)
    result: list[tuple[str, int, int, int, int, int]] = []
    pending = [root]
    while pending:
        current = pending.pop()
        try:
            with os.scandir(current) as iterator:
                entries = tuple(iterator)
        except OSError as exc:
            raise HfChineseAcquisitionError("materialized corpus cannot be scanned") from exc
        for entry in entries:
            path = Path(entry.path)
            if entry.is_symlink() or _is_link_like(path):
                raise HfChineseAcquisitionError("materialized corpus contains a link")
            if entry.is_file(follow_symlinks=False):
                try:
                    file_stat = entry.stat(follow_symlinks=False)
                except OSError as exc:
                    raise HfChineseAcquisitionError(
                        "materialized corpus file identity cannot be read"
                    ) from exc
                result.append(
                    (
                        path.relative_to(root).as_posix(),
                        file_stat.st_dev,
                        file_stat.st_ino,
                        file_stat.st_size,
                        file_stat.st_mtime_ns,
                        file_stat.st_ctime_ns,
                    )
                )
            elif entry.is_dir(follow_symlinks=False):
                pending.append(path)
            else:
                raise HfChineseAcquisitionError("materialized corpus contains a special file")
    return tuple(sorted(result, key=lambda item: item[0]))


def _verify_materialized(
    layout: HfChineseAcquisitionLayout,
    *,
    materialized_root: Path | None = None,
    trusted_receipt: Mapping[str, object] | None = None,
) -> HfChineseAcquisitionVerification:
    root = materialized_root or layout.materialized_root
    initial_snapshot = _scan_materialized_files(root)
    corpus_root = root / "corpus"
    evidence_root = root / "evidence"
    receipt_path = evidence_root / "acquisition_receipt.json"
    manifest_path = evidence_root / "pdf_asset_manifest.jsonl"
    data_path = corpus_root / "data.jsonl"
    if not receipt_path.is_file() or not manifest_path.is_file() or not data_path.is_file():
        raise HfChineseAcquisitionError("materialized acquisition evidence is incomplete")
    rows = _parse_data_jsonl(data_path)
    manifest_raw = _read_bounded_regular_file(manifest_path, max_bytes=_MAX_EVIDENCE_BYTES)
    manifest_rows: list[dict[str, object]] = []
    manifest_names: set[str] = set()
    try:
        for line in manifest_raw.splitlines():
            value: object = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
            row = _json_object(value, label="PDF asset manifest row")
            if frozenset(row) != frozenset({"pdf_name", "sha256", "size_bytes"}):
                raise HfChineseAcquisitionError("PDF asset manifest schema drifted")
            pdf_name = row["pdf_name"]
            sha256 = row["sha256"]
            size_bytes = row["size_bytes"]
            if (
                type(pdf_name) is not str
                or pdf_name in manifest_names
                or type(sha256) is not str
                or re.fullmatch(r"[0-9a-f]{64}", sha256) is None
                or type(size_bytes) is not int
                or size_bytes < 0
            ):
                raise HfChineseAcquisitionError("PDF asset manifest value drifted")
            manifest_names.add(pdf_name)
            manifest_rows.append(row)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HfChineseAcquisitionError("PDF asset manifest cannot be parsed") from exc
    expected_pdf_names = {row["pdf_name"] for row in rows}
    if manifest_names != expected_pdf_names:
        raise HfChineseAcquisitionError("PDF asset manifest identity set drifted")
    corpus_bytes = data_path.stat().st_size
    for item in manifest_rows:
        pdf_name = item["pdf_name"]
        sha256 = item["sha256"]
        size_bytes = item["size_bytes"]
        if type(pdf_name) is not str or type(sha256) is not str or type(size_bytes) is not int:
            raise HfChineseAcquisitionError("PDF asset manifest value drifted")
        size, observed_sha = _hash_file(corpus_root / "pdfs" / pdf_name, expected_size=size_bytes)
        if observed_sha != sha256:
            raise HfChineseAcquisitionError("materialized PDF hash drifted")
        corpus_bytes += size
    receipt_value: object = json.loads(
        _read_bounded_regular_file(receipt_path, max_bytes=_MAX_EVIDENCE_BYTES),
        object_pairs_hook=_reject_duplicate_keys,
    )
    receipt_map = _validate_receipt(receipt_value)
    dataset = receipt_map.get("dataset")
    if type(dataset) is not dict:
        raise HfChineseAcquisitionError("acquisition receipt dataset drifted")
    dataset_map = cast("dict[str, object]", dataset)
    source_inventory_raw = _read_bounded_regular_file(
        evidence_root / "source_inventory.json", max_bytes=_MAX_EVIDENCE_BYTES
    )
    if source_inventory_raw != _canonical_json_bytes(
        _source_inventory_value(_expected_remote_inventory())
    ):
        raise HfChineseAcquisitionError("source inventory binding drifted")
    archive_inventory_value: object = json.loads(
        _read_bounded_regular_file(
            evidence_root / "archive_inventory.json", max_bytes=_MAX_EVIDENCE_BYTES
        ),
        object_pairs_hook=_reject_duplicate_keys,
    )
    archive_inventory = _json_object(archive_inventory_value, label="archive inventory")
    terms_value: object = json.loads(
        _read_bounded_regular_file(
            evidence_root / "terms_observation.json", max_bytes=_MAX_EVIDENCE_BYTES
        ),
        object_pairs_hook=_reject_duplicate_keys,
    )
    terms_observation = _json_object(terms_value, label="terms observation")
    if (
        dataset_map.get("repository_id") != P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID
        or dataset_map.get("revision_sha") != P6_Q01_HF_CHINESE_PRIMARY_REVISION
        or dataset_map.get("source_statement") != "sampled_from_private_document_datasets"
        or dataset_map.get("source_inventory_sha256") != _sha256_bytes(source_inventory_raw)
        or dataset_map.get("data_jsonl_sha256") != _hash_file(data_path)[1]
        or dataset_map.get("dataset_card_sha256") != _hash_file(evidence_root / "README.md")[1]
        or receipt_map["terms_observation"] != terms_observation
    ):
        raise HfChineseAcquisitionError("materialized acquisition binding drifted")
    if trusted_receipt is not None and _trusted_receipt_identity(
        receipt_map
    ) != _trusted_receipt_identity(dict(trusted_receipt)):
        raise HfChineseAcquisitionError("materialized corpus trusted receipt identity drifted")
    verification = HfChineseAcquisitionVerification(
        row_count=len(rows),
        zh_row_count=sum(row["language"] == "zh" for row in rows),
        pdf_count=len(manifest_rows),
        document_group_count=len(
            {
                cast("re.Match[str]", _DOCUMENT_GROUP_RE.fullmatch(row["pdf_name"])).group(
                    "document_id"
                )
                for row in rows
            }
        ),
        corpus_bytes=corpus_bytes,
        archive_sha256=cast("str", dataset_map.get("archive_sha256")),
        pdf_manifest_sha256=_sha256_bytes(manifest_raw),
    )
    for key, observed in (
        ("row_count", verification.row_count),
        ("zh_row_count", verification.zh_row_count),
        ("pdf_count", verification.pdf_count),
        ("document_group_count", verification.document_group_count),
        ("corpus_bytes", verification.corpus_bytes),
        ("pdf_manifest_sha256", verification.pdf_manifest_sha256),
    ):
        if dataset_map.get(key) != observed:
            raise HfChineseAcquisitionError(f"acquisition receipt {key} drifted")
    if archive_inventory != {
        "archive_sha256": verification.archive_sha256,
        "member_count": dataset_map.get("archive_member_count"),
        "pdf_file_count": verification.pdf_count,
        "total_uncompressed_bytes": dataset_map.get("archive_total_uncompressed_bytes"),
    }:
        raise HfChineseAcquisitionError("archive inventory binding drifted")
    expected_files = {
        "corpus/data.jsonl",
        *(f"corpus/pdfs/{row['pdf_name']}" for row in rows),
        "evidence/README.md",
        "evidence/acquisition_receipt.json",
        "evidence/archive_inventory.json",
        "evidence/pdf_asset_manifest.jsonl",
        "evidence/source_inventory.json",
        "evidence/terms_observation.json",
    }
    final_snapshot = _scan_materialized_files(root)
    initial_files = {item[0] for item in initial_snapshot}
    final_files = {item[0] for item in final_snapshot}
    if initial_snapshot != final_snapshot:
        raise HfChineseAcquisitionError("materialized acquisition changed during verification")
    if initial_files != expected_files or final_files != expected_files:
        raise HfChineseAcquisitionError("materialized acquisition file set drifted")
    return verification


def _run_acquisition(
    *,
    layout: HfChineseAcquisitionLayout,
    terms_fetcher: Callable[[str], bytes],
    inventory_loader: Callable[[], Sequence[HfChineseRemoteFile]],
    downloader: Callable[[Path, Path, Sequence[HfChineseRemoteFile]], Mapping[str, Path]],
    enforce_external_root: bool,
    trusted_receipt: Mapping[str, object] | None,
) -> HfChineseAcquisitionResult:
    _validate_bound_controls()
    if enforce_external_root:
        _validate_external_root(layout.root)
    elif not layout.root.is_absolute() or ".." in layout.root.parts:
        raise HfChineseAcquisitionError("test acquisition root must be an absolute path")
    if layout.materialized_root.exists():
        verification = _verify_materialized(layout, trusted_receipt=trusted_receipt)
        receipt = json.loads(
            _read_bounded_regular_file(
                layout.evidence_root / "acquisition_receipt.json",
                max_bytes=_MAX_EVIDENCE_BYTES,
            ),
            object_pairs_hook=_reject_duplicate_keys,
        )
        return HfChineseAcquisitionResult(
            verification=verification,
            repository_receipt=cast("dict[str, object]", receipt),
        )
    _recover_stale_staging(layout)
    layout.root.mkdir(parents=True, exist_ok=True)
    layout.cache_root.mkdir(parents=True, exist_ok=True)
    terms = _observe_live_terms(terms_fetcher)
    inventory = _validate_remote_inventory(inventory_loader())
    layout.staging_root.mkdir()
    _write_json(
        layout.staging_root / _TRANSACTION_MARKER_NAME,
        _transaction_marker_value(),
    )
    try:
        source_root = layout.staging_root / "source"
        downloaded = downloader(source_root, layout.cache_root, inventory)
        _validate_downloads(downloaded, inventory)
        rows = _parse_data_jsonl(downloaded["data.jsonl"])
        corpus_root = layout.staging_root / "corpus"
        evidence_root = layout.staging_root / "evidence"
        corpus_root.mkdir()
        evidence_root.mkdir()
        shutil.copyfile(downloaded["data.jsonl"], corpus_root / "data.jsonl")
        shutil.copyfile(downloaded["README.md"], evidence_root / "README.md")
        archive_item = next(item for item in inventory if item.path == "pdfs.tar.gz")
        if archive_item.lfs_sha256 is None:
            raise HfChineseAcquisitionError("archive LFS hash is missing")
        pdf_manifest, member_count, archive_total_bytes = _extract_pdfs(
            downloaded["pdfs.tar.gz"],
            rows=rows,
            destination=corpus_root / "pdfs",
            expected_archive_size=archive_item.size_bytes,
            expected_archive_sha256=archive_item.lfs_sha256,
        )
        pdf_manifest_sha256 = _write_jsonl(evidence_root / "pdf_asset_manifest.jsonl", pdf_manifest)
        source_inventory = _source_inventory_value(inventory)
        source_inventory_sha256 = _write_json(
            evidence_root / "source_inventory.json", source_inventory
        )
        archive_sha256 = next(
            cast("str", item.lfs_sha256) for item in inventory if item.path == "pdfs.tar.gz"
        )
        _write_json(
            evidence_root / "archive_inventory.json",
            {
                "archive_sha256": archive_sha256,
                "member_count": member_count,
                "pdf_file_count": len(pdf_manifest),
                "total_uncompressed_bytes": archive_total_bytes,
            },
        )
        _write_json(
            evidence_root / "terms_observation.json",
            {
                "hugging_face_license_documentation_sha256": (terms.license_documentation_sha256),
                "hugging_face_terms_sha256": terms.terms_sha256,
                "observed_at_utc": terms.observed_at_utc,
                "terms_semantics_rechecked": True,
            },
        )
        corpus_bytes = (corpus_root / "data.jsonl").stat().st_size + sum(
            cast("int", item["size_bytes"]) for item in pdf_manifest
        )
        verification = HfChineseAcquisitionVerification(
            row_count=len(rows),
            zh_row_count=sum(row["language"] == "zh" for row in rows),
            pdf_count=len(pdf_manifest),
            document_group_count=len(
                {
                    cast("re.Match[str]", _DOCUMENT_GROUP_RE.fullmatch(row["pdf_name"])).group(
                        "document_id"
                    )
                    for row in rows
                }
            ),
            corpus_bytes=corpus_bytes,
            archive_sha256=archive_sha256,
            pdf_manifest_sha256=pdf_manifest_sha256,
        )
        receipt = _repository_receipt(
            terms=terms,
            verification=verification,
            source_inventory_sha256=source_inventory_sha256,
            dataset_card_sha256=_hash_file(downloaded["README.md"])[1],
            data_jsonl_sha256=_hash_file(downloaded["data.jsonl"])[1],
            archive_member_count=member_count,
            archive_total_bytes=archive_total_bytes,
        )
        _write_json(evidence_root / "acquisition_receipt.json", receipt)
        shutil.rmtree(source_root)
        (layout.staging_root / _TRANSACTION_MARKER_NAME).unlink()
        verified = _verify_materialized(
            layout,
            materialized_root=layout.staging_root,
            trusted_receipt=trusted_receipt,
        )
        layout.staging_root.replace(layout.materialized_root)
    except Exception:
        shutil.rmtree(layout.staging_root, ignore_errors=True)
        raise
    return HfChineseAcquisitionResult(
        verification=verified,
        repository_receipt=receipt,
    )


def acquire_hf_chinese_primary_v1() -> HfChineseAcquisitionResult:
    layout = default_hf_chinese_acquisition_layout_v1()
    trusted_receipt = load_hf_chinese_acquisition_receipt_v1()

    def terms_fetcher(url: str) -> bytes:
        return _fetch_bounded_url(url, timeout_seconds=60.0)

    def inventory_loader() -> Sequence[HfChineseRemoteFile]:
        return _load_remote_inventory(_huggingface_module().HfApi())

    def downloader(
        target: Path,
        cache_root: Path,
        inventory: Sequence[HfChineseRemoteFile],
    ) -> Mapping[str, Path]:
        return _download_snapshot(target, cache_root=cache_root, inventory=inventory)

    return _run_acquisition(
        layout=layout,
        terms_fetcher=terms_fetcher,
        inventory_loader=inventory_loader,
        downloader=downloader,
        enforce_external_root=True,
        trusted_receipt=trusted_receipt,
    )


def verify_hf_chinese_primary_v1() -> HfChineseAcquisitionVerification:
    _validate_bound_controls()
    return _verify_materialized(
        default_hf_chinese_acquisition_layout_v1(),
        trusted_receipt=load_hf_chinese_acquisition_receipt_v1(),
    )


def load_hf_chinese_acquisition_receipt_v1(
    path: Path = P6_Q01_HF_CHINESE_ACQUISITION_RECEIPT_PATH,
) -> dict[str, object]:
    raw = _read_bounded_regular_file(path, max_bytes=64_000)
    size = len(raw)
    sha256 = _sha256_bytes(raw)
    if size > 64_000 or sha256 != P6_Q01_HF_CHINESE_ACQUISITION_FILE_SHA256:
        raise HfChineseAcquisitionError("checked-in acquisition receipt file seal drifted")
    try:
        value: object = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HfChineseAcquisitionError("checked-in acquisition receipt cannot be parsed") from exc
    receipt = _validate_receipt(value)
    if receipt["evidence_sha256"] != P6_Q01_HF_CHINESE_ACQUISITION_EVIDENCE_SHA256:
        raise HfChineseAcquisitionError("checked-in acquisition evidence seal drifted")
    _validate_bound_controls()
    return receipt


def run_hf_chinese_acquisition_test_seam_v1(
    *,
    layout: HfChineseAcquisitionLayout,
    terms_fetcher: Callable[[str], bytes],
    inventory_loader: Callable[[], Sequence[HfChineseRemoteFile]],
    downloader: Callable[[Path, Path, Sequence[HfChineseRemoteFile]], Mapping[str, Path]],
    trusted_receipt: Mapping[str, object] | None = None,
) -> HfChineseAcquisitionResult:
    return _run_acquisition(
        layout=layout,
        terms_fetcher=terms_fetcher,
        inventory_loader=inventory_loader,
        downloader=downloader,
        enforce_external_root=False,
        trusted_receipt=trusted_receipt,
    )


__all__ = [
    "HfChineseAcquisitionError",
    "HfChineseAcquisitionLayout",
    "HfChineseAcquisitionResult",
    "HfChineseAcquisitionVerification",
    "HfChineseRemoteFile",
    "P6_Q01_HF_CHINESE_ACQUISITION_GATE_ID",
    "P6_Q01_HF_CHINESE_ACQUISITION_EVIDENCE_SHA256",
    "P6_Q01_HF_CHINESE_ACQUISITION_FILE_SHA256",
    "P6_Q01_HF_CHINESE_ACQUISITION_RECEIPT_PATH",
    "P6_Q01_HF_CHINESE_ACQUISITION_SCHEMA",
    "P6_Q01_HF_CHINESE_QUARANTINE_ROOT_ENV",
    "acquire_hf_chinese_primary_v1",
    "default_hf_chinese_acquisition_layout_v1",
    "load_hf_chinese_acquisition_receipt_v1",
    "run_hf_chinese_acquisition_test_seam_v1",
    "verify_hf_chinese_primary_v1",
]

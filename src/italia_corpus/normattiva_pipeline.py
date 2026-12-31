"""Fail-closed, all-collections snapshot pipeline."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path, PurePosixPath
from zipfile import BadZipFile, ZipFile, ZipInfo

import requests
from github import Github, GithubException

from .config import (
    DOWNLOAD_MAX_ATTEMPTS, DOWNLOAD_RETRY_SLEEP_SEC, DOWNLOAD_TIMEOUT, ENDPOINT_URL,
    GIT_AUTHOR_EMAIL, GIT_AUTHOR_NAME, GITHUB_USERNAME, GIT_TARGET_BRANCH, GIT_TARGET_TOKEN,
    GIT_TARGET_URL, GIT_TARGET_USERNAME, PUBLISH_TARGET, TARGET_REPO_NAME, WORKER_PROCESSES, logger,
)
from .akn import AknFrontmatter, RenderStats, _anchor_tag, akn_xml_to_markdown
from .converter import (
    UPSTREAM_TRUNCATION_ERROR, Candidate, ConversionError, ConversionReport,
    SnapshotDeadlineReached, discover_candidate, discover_candidates, render_candidates,
    select_canonical, worker_mp_context,
)
from .filename import collection_subdir_name, safe_repo_name
from .git_ops import git, push_snapshot, rollback_snapshot, stage_snapshot
from .github_client import get_or_create_repo
from .law_history import _SUPPLEMENTAL_COLLECTIONS, _act_key, snapshot_revisions
from .normattiva import collection_download_params, fetch_predefined_collections, merge_collections_by_name
from .snapshot import (
    QualityGateError, audit_upstream_internal_link_drops, build_artifacts, build_legacy_archive,
    safe_zip_members, validate_report, validate_required_coverage, write_delta, write_indexes,
    sha256_file,
)
from .supplemental import OPENDATA_COLLECTION, fetch_missing_sources, fetch_opendata_missing

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://dati.normattiva.it",
}
NORMATTIVA_DETAIL_URL = "https://www.normattiva.it/atto/caricaDettaglioAtto"
NORMATTIVA_AKN_URL = "https://www.normattiva.it/do/atto/caricaAKN"
_MEMBER_ID = re.compile(r"^(\d{4}-\d{2}-\d{2})_([0-9A-Z]+)_")
SMOKE_XML_PER_COLLECTION = 1_000
CACHE_INVENTORY = "inventory.json"
FINGERPRINTS_FILE = "fingerprints.json"
DISCOVERY_CACHE_VERSION = 7
MAX_RELEASE_ASSET_BYTES = 2 * 1024 * 1024 * 1024 - 1
DISCOVERY_WORKERS = WORKER_PROCESSES
# Transient upstream statuses worth a bounded retry; every other HTTP error fails closed.
_RETRYABLE_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})
_RELEASE_UPLOAD_RETRY_STATUS = _RETRYABLE_HTTP_STATUS | {408}
_RELEASE_UPLOAD_MAX_ATTEMPTS = 3
_RELEASE_UPLOAD_RETRY_SLEEP_SEC = 10.0
_DISCOVERY_ARCHIVE: ZipFile | None = None
_DISCOVERY_ARCHIVE_NAME: str | None = None
_DISCOVERY_ARCHIVE_ROOT = Path()


def _deadline_reached(deadline_monotonic: float | None) -> bool:
    return deadline_monotonic is not None and time.monotonic() >= deadline_monotonic


def _verify_zip(path: Path) -> tuple[str, int]:
    """Checksum the bytes and validate the central directory.

    Member CRC errors surface as BadZipFile when discovery reads each member,
    so decompressing everything here would only double the cost of cache hits.
    """
    with ZipFile(path) as archive:
        members = safe_zip_members(archive)
        if not members:
            raise ValueError("ZIP archive has no files")
    return sha256_file(path), len(members)


def _load_cache_inventory(cache_root: Path) -> dict:
    path = cache_root / CACHE_INVENTORY
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        if value.get("schema_version") == 1 and isinstance(value.get("archives"), dict):
            return value
    except (OSError, ValueError, AttributeError):
        pass
    return {"schema_version": 1, "archives": {}}


def _write_cache_inventory(cache_root: Path, inventory: dict) -> None:
    path = cache_root / CACHE_INVENTORY
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(inventory, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


_CACHE_INVENTORY_LOCK = threading.Lock()
DOWNLOAD_WORKERS = 4


def _cache_zip(cache: Path, source: Path, params: dict, digest: str, members: int) -> None:
    cache.parent.mkdir(parents=True, exist_ok=True)
    source.replace(cache)
    cache.with_suffix(cache.suffix + ".sha256").write_text(
        f"{digest}  {cache.name}\n", encoding="ascii"
    )
    with _CACHE_INVENTORY_LOCK:
        inventory = _load_cache_inventory(cache.parent)
        inventory["archives"][cache.name] = {
            "collection": params.get("nome"),
            "format": params.get("formatoRichiesta"),
            "members": members,
            "sha256": digest,
            "size": cache.stat().st_size,
        }
        _write_cache_inventory(cache.parent, inventory)


def _archive_cache_name(collection: dict, params: dict) -> str:
    return "-".join((
        safe_repo_name(params["nome"]), params["formatoRichiesta"],
        str(collection.get("dataCreazione") or "unknown"),
    )) + ".zip"


def _prune_download_cache(
    cache_root: Path,
    archive_names: set[str],
    discovery_names: set[str],
    recovery_names: set[str] | None = None,
) -> None:
    """Keep only inputs used by a successful snapshot."""
    inventory = _load_cache_inventory(cache_root)
    removed = 0
    for archive in cache_root.glob("*.zip"):
        if archive.name not in archive_names:
            archive.unlink()
            archive.with_suffix(archive.suffix + ".sha256").unlink(missing_ok=True)
            inventory["archives"].pop(archive.name, None)
            removed += 1
    for partial in cache_root.glob("*.zip.partial*"):
        partial.unlink()
    discovery_root = cache_root / "discovery"
    for discovery in discovery_root.glob("*-v*.json.gz"):
        if discovery.name not in discovery_names:
            discovery.unlink()
            removed += 1
    if recovery_names is not None:
        recovery_root = cache_root / "recovery"
        for recovered in recovery_root.glob("*.xml"):
            if recovered.name not in recovery_names:
                recovered.unlink()
                removed += 1
    _write_cache_inventory(cache_root, inventory)
    if removed:
        logger.info("Pruned %s stale download-cache entries", removed)


def _restore_cached_zip(cache: Path, destination: Path) -> bool:
    if not cache.is_file():
        return False
    checksum = cache.with_suffix(cache.suffix + ".sha256")
    with _CACHE_INVENTORY_LOCK:
        inventory = _load_cache_inventory(cache.parent)
        entry = inventory["archives"].get(cache.name)
    try:
        expected_line = checksum.read_text(encoding="ascii").strip()
        digest, members = _verify_zip(cache)
        if (
            expected_line != f"{digest}  {cache.name}"
            or not isinstance(entry, dict)
            or entry.get("sha256") != digest
            or entry.get("size") != cache.stat().st_size
            or entry.get("members") != members
        ):
            raise ValueError("cache checksum or inventory mismatch")
    except (OSError, BadZipFile, QualityGateError, ValueError):
        logger.warning("Discarding invalid cached ZIP %s", cache)
        cache.unlink(missing_ok=True)
        checksum.unlink(missing_ok=True)
        with _CACHE_INVENTORY_LOCK:
            inventory = _load_cache_inventory(cache.parent)
            inventory["archives"].pop(cache.name, None)
            _write_cache_inventory(cache.parent, inventory)
        return False
    if cache != destination:
        shutil.copy2(cache, destination)
    return True


def _download(
    params: dict,
    destination: Path,
    cache: Path | None = None,
    *,
    deadline_monotonic: float | None = None,
) -> bool:
    started = time.perf_counter()
    if cache and cache.is_file():
        if _restore_cached_zip(cache, destination):
            logger.info(
                "Download collection=%r format=%s cache_hit=true elapsed=%.2fs",
                params.get("nome"), params.get("formatoRichiesta"), time.perf_counter() - started,
            )
            return True
    if _deadline_reached(deadline_monotonic):
        raise SnapshotDeadlineReached("download")
    partial = (
        cache.parent / (
            f"{safe_repo_name(str(params.get('nome')))}-"
            f"{params.get('formatoRichiesta')}.zip.partial"
        )
        if cache else destination.with_suffix(destination.suffix + ".partial")
    )
    partial_metadata = partial.with_suffix(partial.suffix + ".json")
    partial.parent.mkdir(parents=True, exist_ok=True)
    last_error: Exception | None = None
    for attempt in range(1, DOWNLOAD_MAX_ATTEMPTS + 1):
        if _deadline_reached(deadline_monotonic):
            raise SnapshotDeadlineReached("download")
        try:
            offset = partial.stat().st_size if partial.exists() else 0
            headers = HEADERS | ({"Range": f"bytes={offset}-"} if offset else {})
            with requests.get(ENDPOINT_URL, params=params, headers=headers,
                              timeout=DOWNLOAD_TIMEOUT, stream=True) as response:
                response.raise_for_status()
                response_headers = getattr(response, "headers", {})
                resumed = offset > 0 and getattr(response, "status_code", 200) == 206
                if resumed and not response_headers.get("Content-Range", "").startswith(
                    f"bytes {offset}-"
                ):
                    raise ValueError("invalid range response")
                if resumed and cache:
                    try:
                        previous = json.loads(partial_metadata.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        previous = {}
                    current_etag = response_headers.get("X-ETag") or response_headers.get("ETag")
                    previous_etag = previous.get("etag")
                    if (
                        (previous_etag and current_etag and current_etag != previous_etag)
                        or (
                            previous.get("edition") != cache.name
                            and (not current_etag or current_etag != previous_etag)
                        )
                    ):
                        raise ValueError("partial download belongs to a different archive")
                    partial_metadata.write_text(json.dumps({
                        "edition": cache.name,
                        "etag": current_etag,
                    }), encoding="utf-8")
                elif cache:
                    partial_metadata.write_text(json.dumps({
                        "edition": cache.name,
                        "etag": response_headers.get("X-ETag") or response_headers.get("ETag"),
                    }), encoding="utf-8")
                with partial.open("ab" if resumed else "wb") as stream:
                    for chunk in response.iter_content(8 * 1024 * 1024):
                        stream.write(chunk)
                        if _deadline_reached(deadline_monotonic):
                            raise SnapshotDeadlineReached("download")
            if partial.stat().st_size == 0:
                raise ValueError("empty download")
            verify_started = time.perf_counter()
            digest, members = _verify_zip(partial)
            verify_elapsed = time.perf_counter() - verify_started
            if cache:
                _cache_zip(cache, partial, params, digest, members)
                if cache != destination:
                    shutil.copy2(cache, destination)
            else:
                partial.replace(destination)
            partial_metadata.unlink(missing_ok=True)
            logger.info(
                "Download collection=%r format=%s cache_hit=false resumed=%s "
                "attempt=%d verify=%.2fs elapsed=%.2fs",
                params.get("nome"), params.get("formatoRichiesta"), str(resumed).lower(),
                attempt, verify_elapsed, time.perf_counter() - started,
            )
            return False
        except SnapshotDeadlineReached:
            raise
        except requests.RequestException as exc:
            last_error = exc
            if attempt < DOWNLOAD_MAX_ATTEMPTS:
                delay = DOWNLOAD_RETRY_SLEEP_SEC * attempt
                if deadline_monotonic is not None and time.monotonic() + delay >= deadline_monotonic:
                    raise SnapshotDeadlineReached("download")
                time.sleep(delay)
        except (OSError, BadZipFile, QualityGateError, ValueError) as exc:
            last_error = exc
            partial.unlink(missing_ok=True)
            partial_metadata.unlink(missing_ok=True)
            if attempt < DOWNLOAD_MAX_ATTEMPTS:
                delay = DOWNLOAD_RETRY_SLEEP_SEC * attempt
                if deadline_monotonic is not None and time.monotonic() + delay >= deadline_monotonic:
                    raise SnapshotDeadlineReached("download")
                time.sleep(delay)
    name = params.get("nome", "unknown collection")
    raise RuntimeError(
        f"{name}: download failed after {DOWNLOAD_MAX_ATTEMPTS} attempts: {last_error}"
    )


@contextmanager
def _prefetch_collections(
    collections: list[dict],
    cache_root: Path,
    smoke_test: bool,
    deadline_monotonic: float | None,
) -> Iterator[list[Future[tuple[dict, bool] | None]]]:
    """Download Normattiva collection ZIPs concurrently with bounded parallelism."""
    workers = max(1, min(DOWNLOAD_WORKERS, len(collections)))
    pool = ThreadPoolExecutor(max_workers=workers)
    futures = [
        pool.submit(
            _download_collection_for_run,
            collection,
            None,
            cache_root,
            smoke_test=smoke_test,
            deadline_monotonic=deadline_monotonic,
        )
        for collection in collections
    ]
    try:
        yield futures
    finally:
        for future in futures:
            future.cancel()
        pool.shutdown(wait=True, cancel_futures=True)


def _markdown_stats(markdown: str) -> tuple[int, int, int]:
    articles = len(re.findall(r'<a id="[^"]+" data-akn-name="article"', markdown))
    internal = len(re.findall(r"\]\((?!https://www\.normattiva\.it)[^)]+\)", markdown))
    external = len(re.findall(r"\]\(https://www\.normattiva\.it[^)]*\)", markdown))
    return articles, internal, external


def _update_collection_counts(
    report: ConversionReport, memberships: dict[str, set[str]], urn_index: dict[str, str]
) -> None:
    # Collection coverage includes shared acts regardless of their canonical source.
    for name, urns in memberships.items():
        paths = {urn_index[urn] for urn in urns if urn in urn_index}
        counts = report.collections.setdefault(name, {})
        counts["converted"] = len(paths)
        counts["articles"] = sum(report.document_articles.get(path, 0) for path in paths)


def _load_published_documents(source: Path) -> dict | None:
    index = source / "urn-index.json"
    return json.loads(index.read_text(encoding="utf-8"))["documents"] if index.is_file() else None


def _load_previous_manifest(clone: Path, published: dict | None = None) -> dict | None:
    path = clone / "manifest.json"
    if not path.exists():
        return None
    previous = json.loads(path.read_text(encoding="utf-8"))
    files = previous.get("files", {})
    if previous.get("counts", {}).get("acts") == len(files):
        return previous
    # Older fallback runs counted shared carried documents more than once.
    report = ConversionReport(collections=previous["by_collection"])
    for name in files:
        articles, internal, external = _markdown_stats(
            (clone / name).read_text(encoding="utf-8")
        )
        report.document_articles[name] = articles
        report.articles += articles
        report.internal_links += internal
        report.external_links += external
    documents = published if published is not None else _load_published_documents(clone)
    if documents is None:
        raise QualityGateError("cannot repair legacy counts without the published URN index")
    memberships = {
        data["name"]: set(data["urns"])
        for file in (clone / "collections").glob("*.json")
        for data in [json.loads(file.read_text(encoding="utf-8"))]
    }
    _update_collection_counts(report, memberships, {u: d["path"] for u, d in documents.items()})
    previous["document_articles"] = report.document_articles
    previous["counts"].update(
        acts=len(files), articles=report.articles,
        internal_links=report.internal_links, external_links=report.external_links,
    )
    logger.warning("Recomputed duplicated legacy snapshot counts from %d published files", len(files))
    return previous


def _discovery_cache_path(
    cache_root: Path, collection: dict, source_format: str | None = None,
) -> Path:
    params = collection_download_params(collection)
    source_format = source_format or params["formatoRichiesta"]
    edition = str(collection.get("dataCreazione") or "unknown")
    name = safe_repo_name(params["nome"])
    return cache_root / "discovery" / (
        f"{name}-{source_format}-{edition}-v{DISCOVERY_CACHE_VERSION}.json.gz"
    )


def _load_fingerprints(cache_root: Path) -> dict:
    path = cache_root / FINGERPRINTS_FILE
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        if value.get("schema_version") == 1 and isinstance(value.get("collections"), dict):
            return value
    except (OSError, ValueError, AttributeError):
        pass
    return {"schema_version": 1, "collections": {}}


def _collection_fingerprint(collection: dict, session: requests.Session | None = None) -> dict:
    """Probe the download endpoint with a one-byte range instead of pulling the package."""
    params = collection_download_params(collection)
    get = session.get if session is not None else requests.get
    last_error: Exception | None = None
    for attempt in range(1, DOWNLOAD_MAX_ATTEMPTS + 1):
        try:
            with get(
                ENDPOINT_URL, params=params, headers=HEADERS | {"Range": "bytes=0-0"},
                timeout=DOWNLOAD_TIMEOUT, stream=True,
            ) as response:
                response.raise_for_status()
                content_range = (
                    re.fullmatch(r"bytes 0-0/([0-9]+)", response.headers.get("Content-Range", ""))
                    if response.status_code == 206 else None
                )
                return {
                    "format": params["formatoRichiesta"],
                    "numero_atti": int(collection.get("numeroAtti") or 0),
                    "etag": response.headers.get("ETag") or response.headers.get("X-ETag") or "",
                    "length": int(content_range[1]) if content_range else 0,
                }
        except requests.HTTPError as exc:
            response = exc.response
            if response is None or response.status_code not in _RETRYABLE_HTTP_STATUS:
                raise
            last_error = exc
        except requests.RequestException as exc:
            last_error = exc
        if attempt < DOWNLOAD_MAX_ATTEMPTS:
            time.sleep(DOWNLOAD_RETRY_SLEEP_SEC * attempt)
    assert last_error is not None
    raise last_error


def _probe_upstream(
    collections: list[dict], session: requests.Session | None = None,
) -> dict:
    if session is not None or len(collections) <= 1:
        with nullcontext(session) if session is not None else requests.Session() as client:
            return {
                collection_download_params(c)["nome"]: _collection_fingerprint(c, client)
                for c in collections
            }
    local = threading.local()
    created: list[requests.Session] = []
    lock = threading.Lock()

    def probe_one(collection: dict) -> tuple[str, dict]:
        client = getattr(local, "session", None)
        if client is None:
            client = requests.Session()
            local.session = client
            with lock:
                created.append(client)
        name = collection_download_params(collection)["nome"]
        return name, _collection_fingerprint(collection, client)

    try:
        with ThreadPoolExecutor(max_workers=min(6, len(collections))) as pool:
            return dict(pool.map(probe_one, collections))
    finally:
        for client in created:
            client.close()


def store_upstream_fingerprints(
    cache_root: Path, collections: list[dict], fingerprints_by_name: dict | None = None,
    *, session: requests.Session | None = None,
) -> None:
    """Record the upstream packages a successful snapshot was built from."""
    if fingerprints_by_name is None:
        fingerprints_by_name = _probe_upstream(collections, session)
    fingerprints = {"schema_version": 1, "collections": fingerprints_by_name}
    path = cache_root / FINGERPRINTS_FILE
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(fingerprints, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)
    logger.info("Stored upstream fingerprints for %d collections", len(fingerprints_by_name))


def upstream_collections_are_cached(
    cache_root: Path, *, session: requests.Session | None = None,
) -> bool:
    """Return false when upstream metadata needs a full, validated snapshot."""
    collections = merge_collections_by_name(fetch_predefined_collections())
    stored = _load_fingerprints(cache_root)["collections"]
    names = {collection_download_params(c)["nome"] for c in collections}
    if not names or names != stored.keys():
        logger.info("Upstream check requires a full snapshot: collection fingerprints missing or changed")
        return False
    with nullcontext(session) if session is not None else requests.Session() as client:
        for collection in collections:
            params = collection_download_params(collection)
            fingerprint = _collection_fingerprint(collection, client)
            if (
                not fingerprint.get("etag") or not fingerprint.get("length")
                or stored.get(params["nome"]) != fingerprint
            ):
                logger.info(
                    "Upstream check: %s changed (stored %s, current %s)",
                    params["nome"], stored.get(params["nome"]), fingerprint,
                )
                return False
    logger.info("Upstream check: %d collections unchanged", len(collections))
    return True


@dataclass
class _DiscoveryCheckpoint:
    candidates: list[Candidate]
    report: ConversionReport
    archive_sha256: str
    source_format: str
    member_meta: dict[str, tuple[int, int]] | None = None


def _cache_discovery(path: Path, checkpoint: _DiscoveryCheckpoint) -> None:
    payload: dict = {
        "version": DISCOVERY_CACHE_VERSION,
        "archive_sha256": checkpoint.archive_sha256,
        "source_format": checkpoint.source_format,
        "candidates": [{
            "collection": candidate.collection,
            "source_format": candidate.source_format,
            "metadata": vars(candidate.metadata),
            "source_articles": candidate.source_articles,
            "source": candidate.source,
            "path_suffix": candidate.path_suffix,
            "xml_path": candidate.xml_path.as_posix(),
            "archive_name": candidate.archive_name,
            "member_name": candidate.member_name,
            "xml_sha256": candidate.xml_sha256,
        } for candidate in checkpoint.candidates],
        "report": checkpoint.report.to_dict(),
    }
    if checkpoint.member_meta is not None:
        payload["member_meta"] = {
            name: [crc, size] for name, (crc, size) in checkpoint.member_meta.items()
        }
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with gzip.open(temporary, "wt", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=False, separators=(",", ":"))
    temporary.replace(path)


def _restore_discovery(path: Path) -> _DiscoveryCheckpoint | None:
    if not path.is_file():
        return None
    try:
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            payload = json.load(stream)
        if payload.get("version") != DISCOVERY_CACHE_VERSION:
            return None
        archive_sha256 = payload["archive_sha256"]
        source_format = payload["source_format"]
        if not re.fullmatch(r"[a-f0-9]{64}", archive_sha256) or source_format not in {"V", "O", "M"}:
            raise ValueError("invalid archive identity in discovery cache")
        report_data = payload["report"]
        report = ConversionReport(
            xml_received=int(report_data["xml_received"]),
            skipped=int(report_data["skipped"]),
            errors=[ConversionError(**error) for error in report_data["errors"]],
            unsupported_tags=set(report_data["unsupported_tags"]),
            collections=report_data["collections"],
        )
        candidates = [Candidate(
            Path(item["xml_path"]), item["collection"], item["source_format"],
            AknFrontmatter(**item["metadata"]), None, int(item["source_articles"]),
            item["source"], item.get("path_suffix", ""), item.get("archive_name"),
            item.get("member_name"), item.get("xml_sha256", ""),
        ) for item in payload["candidates"]]
        raw_meta = payload.get("member_meta")
        member_meta = (
            {str(k): (int(v[0]), int(v[1])) for k, v in raw_meta.items()}
            if isinstance(raw_meta, dict)
            else None
        )
        return _DiscoveryCheckpoint(candidates, report, archive_sha256, source_format, member_meta)
    except (OSError, EOFError, ValueError, KeyError, TypeError, AttributeError):
        logger.warning("Discarding invalid discovery cache %s", path)
        path.unlink(missing_ok=True)
        return None


def _latest_discovery_checkpoint(
    cache_root: Path, collection_name: str, source_format: str,
) -> _DiscoveryCheckpoint | None:
    """Load the newest prior discovery cache for a collection to enable incremental diffing."""
    discovery_root = cache_root / "discovery"
    if not discovery_root.is_dir():
        return None
    prefix = f"{safe_repo_name(collection_name)}-{source_format}-"
    suffix = f"-v{DISCOVERY_CACHE_VERSION}.json.gz"
    matches = sorted(
        (p for p in discovery_root.glob(f"{prefix}*{suffix}") if p.is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for candidate_path in matches:
        restored = _restore_discovery(candidate_path)
        if restored is not None and restored.member_meta:
            return restored
    return None


def _restore_discovery_sources(
    archive_path: Path, checkpoint: _DiscoveryCheckpoint, source_format: str,
    archive_sha256: str | None = None,
) -> bool:
    """Check that the ZIP and recovered files still back discovery."""
    if checkpoint.source_format != source_format:
        return False
    try:
        if checkpoint.archive_sha256 != (archive_sha256 or sha256_file(archive_path)):
            return False
        with ZipFile(archive_path) as archive:
            for candidate in checkpoint.candidates:
                if candidate.archive_name is None:
                    if not candidate.xml_path.is_file():
                        return False
                else:
                    if (
                        candidate.archive_name != archive_path.name
                        or candidate.source_format != source_format
                        or candidate.member_name is None
                    ):
                        return False
                    archive.getinfo(candidate.member_name)
    except (OSError, BadZipFile, KeyError):
        return False
    return True


def _release_assets(artifacts: list[Path]) -> list[Path]:
    """Split artifacts that GitHub Releases cannot accept as one upload."""
    assets: list[Path] = []
    for artifact in artifacts:
        if artifact.name == "SHA256SUMS" or artifact.stat().st_size <= MAX_RELEASE_ASSET_BYTES:
            assets.append(artifact)
            continue
        remaining = artifact.stat().st_size
        with artifact.open("rb") as source:
            for number in range(1, 10_000):
                part = artifact.with_name(f"{artifact.name}.part{number:03d}")
                part_size = min(MAX_RELEASE_ASSET_BYTES, remaining)
                with part.open("wb") as destination:
                    while part_size:
                        block = source.read(min(8 * 1024 * 1024, part_size))
                        if not block:
                            raise OSError(f"unexpected EOF while splitting {artifact}")
                        destination.write(block)
                        part_size -= len(block)
                assets.append(part)
                remaining -= part.stat().st_size
                if not remaining:
                    break
        artifact.unlink()
        logger.info("Split release asset %s into %d parts", artifact.name, number)
    return assets


def _download_collection(
    collection: dict,
    destination: Path | None,
    cache_root: Path,
    *,
    deadline_monotonic: float | None = None,
) -> tuple[dict, bool]:
    params = collection_download_params(collection)
    preferred = params["formatoRichiesta"]
    available = collection.get("formatiDisponibili") or [preferred]
    failures = []
    formats = [
        preferred,
        *(value for value in ("V", "O", "M") if value in available and value != preferred),
    ]
    for source_format in formats:
        attempt = params | {"formatoRichiesta": source_format}
        cache_name = _archive_cache_name(collection, attempt)
        try:
            cache = cache_root / cache_name
            target = destination if destination is not None else cache
            if deadline_monotonic is None:
                cache_hit = _download(attempt, target, cache)
            else:
                cache_hit = _download(attempt, target, cache, deadline_monotonic=deadline_monotonic)
            if source_format != preferred:
                logger.warning(
                    "Using %s instead of unavailable preferred format %s for %r",
                    source_format, preferred, attempt["nome"],
                )
            return attempt, cache_hit
        except RuntimeError as exc:
            failures.append(str(exc))
    raise RuntimeError("all advertised formats failed:\n- " + "\n- ".join(failures))


def _download_collection_for_run(
    collection: dict,
    destination: Path | None,
    cache_root: Path,
    *,
    smoke_test: bool,
    deadline_monotonic: float | None = None,
) -> tuple[dict, bool] | None:
    try:
        if deadline_monotonic is None:
            return _download_collection(collection, destination, cache_root)
        return _download_collection(
            collection, destination, cache_root, deadline_monotonic=deadline_monotonic
        )
    except RuntimeError as exc:
        if not smoke_test:
            raise
        logger.warning("Skipping unavailable collection during smoke test: %s", exc)
        return None


@dataclass(slots=True)
class _DiscoveryOutcome:
    candidate: Candidate | None
    error: ConversionError | None = None
    rejected_raw: bytes | None = None


def _open_discovery_archive(path: Path) -> None:
    global _DISCOVERY_ARCHIVE, _DISCOVERY_ARCHIVE_NAME
    if _DISCOVERY_ARCHIVE is not None:
        _DISCOVERY_ARCHIVE.close()
    _DISCOVERY_ARCHIVE = ZipFile(path)
    _DISCOVERY_ARCHIVE_NAME = path.name


def _init_discovery_worker(cache_root: Path) -> None:
    global _DISCOVERY_ARCHIVE, _DISCOVERY_ARCHIVE_NAME, _DISCOVERY_ARCHIVE_ROOT
    if _DISCOVERY_ARCHIVE is not None:
        _DISCOVERY_ARCHIVE.close()
    _DISCOVERY_ARCHIVE = None
    _DISCOVERY_ARCHIVE_NAME = None
    _DISCOVERY_ARCHIVE_ROOT = cache_root


def _discover_archive_member(
    payload: tuple[str, str, str, str, bool],
) -> _DiscoveryOutcome:
    global _DISCOVERY_ARCHIVE, _DISCOVERY_ARCHIVE_NAME
    collection, source_format, archive_name, member, capture_rejected = payload
    if _DISCOVERY_ARCHIVE is None or _DISCOVERY_ARCHIVE_NAME != archive_name:
        if _DISCOVERY_ARCHIVE is not None:
            _DISCOVERY_ARCHIVE.close()
        _DISCOVERY_ARCHIVE = ZipFile(_DISCOVERY_ARCHIVE_ROOT / archive_name)
        _DISCOVERY_ARCHIVE_NAME = archive_name
    raw = _DISCOVERY_ARCHIVE.read(member)
    source = f"{collection}/{member}"
    report = ConversionReport()
    candidate = discover_candidate(collection, source_format, source, raw, report)
    if candidate is not None:
        return _DiscoveryOutcome(
            replace(candidate, content=None, archive_name=archive_name, member_name=member)
        )
    return _DiscoveryOutcome(
        None,
        report.errors[-1] if report.errors else ConversionError(source, "invalid XML", collection, "invalid_xml"),
        raw if capture_rejected else None,
    )


def _discover_member(
    payload: tuple[str, str, str, str],
) -> tuple[Candidate | None, ConversionReport, bytes | None]:
    collection, source_format, archive_name, member = payload
    if _DISCOVERY_ARCHIVE is None:
        raise RuntimeError("discovery archive was not initialized")
    raw = _DISCOVERY_ARCHIVE.read(member)
    source = f"{collection}/{member}"
    report = ConversionReport()
    candidate = discover_candidate(collection, source_format, source, raw, report)
    if candidate:
        candidate = replace(
            candidate, content=None, archive_name=archive_name, member_name=member
        )
    return candidate, report, raw if candidate is None else None


def _merge_discovery_report(target: ConversionReport, source: ConversionReport) -> None:
    target.xml_received += source.xml_received
    target.skipped += source.skipped
    target.errors.extend(source.errors)
    for collection, counts in source.collections.items():
        for metric, amount in counts.items():
            target.increment(collection, metric, amount)


def _member_id(source: str) -> tuple[str, str]:
    match = _MEMBER_ID.match(PurePosixPath(source).name)
    if not match:
        raise ValueError(f"cannot identify Normattiva act from {source!r}")
    return match.group(1), match.group(2)


def _direct_akn_params(source: str, coverage_date: str) -> dict[str, str]:
    publication_date, editorial_code = _member_id(source)
    return {
        "dataGU": publication_date.replace("-", ""),
        "codiceRedaz": editorial_code,
        "dataVigenza": coverage_date.replace("-", ""),
    }


def _fetch_direct_akn(session: requests.Session, source: str, coverage_date: str) -> bytes:
    publication_date, editorial_code = _member_id(source)
    detail = session.get(NORMATTIVA_DETAIL_URL, params={
        "atto.dataPubblicazioneGazzetta": publication_date,
        "atto.codiceRedazionale": editorial_code,
        "atto.articolo.numero": "0",
        "atto.articolo.sottoArticolo": "1",
        "atto.articolo.sottoArticolo1": "0",
    }, timeout=DOWNLOAD_TIMEOUT)
    detail.raise_for_status()
    response = session.get(
        NORMATTIVA_AKN_URL, params=_direct_akn_params(source, coverage_date),
        headers={"Referer": detail.url}, timeout=DOWNLOAD_TIMEOUT,
    )
    response.raise_for_status()
    return response.content


def _recover_truncated_member(
    session: requests.Session,
    collection: str,
    source: str,
    coverage_date: str,
    recovery_cache: Path | None = None,
    *,
    deadline_monotonic: float | None = None,
) -> tuple[Candidate, ConversionReport] | None:
    last_error = "invalid AKN payload"
    expected_code = _member_id(source)[1]
    if recovery_cache is not None and recovery_cache.is_file():
        try:
            cached_report = ConversionReport()
            cached_candidate = discover_candidate(
                collection,
                "V",
                f"{collection}/direct/{source}",
                recovery_cache.read_bytes(),
                cached_report,
            )
            if cached_candidate and cached_candidate.metadata.codice_redazionale == expected_code:
                return replace(cached_candidate, xml_path=recovery_cache, content=None), cached_report
        except OSError:
            pass
    for attempt in range(1, DOWNLOAD_MAX_ATTEMPTS + 1):
        if _deadline_reached(deadline_monotonic):
            raise SnapshotDeadlineReached("recovery")
        try:
            report = ConversionReport()
            raw = _fetch_direct_akn(session, source, coverage_date)
            candidate = discover_candidate(collection, "V", f"{collection}/direct/{source}", raw, report)
            if candidate and candidate.metadata.codice_redazionale == expected_code:
                if recovery_cache:
                    recovery_cache.parent.mkdir(parents=True, exist_ok=True)
                    temporary = recovery_cache.with_suffix(".tmp")
                    temporary.write_text(candidate.content or "", encoding="utf-8")
                    temporary.replace(recovery_cache)
                    candidate = replace(candidate, xml_path=recovery_cache, content=None)
                return candidate, report
            last_error = (
                report.errors[-1].message
                if report.errors
                else f"direct AKN identity mismatch for {expected_code}"
            )
        except (requests.RequestException, ValueError) as exc:
            last_error = str(exc)
        if attempt < DOWNLOAD_MAX_ATTEMPTS:
            delay = DOWNLOAD_RETRY_SLEEP_SEC * attempt
            if deadline_monotonic is not None and time.monotonic() + delay >= deadline_monotonic:
                raise SnapshotDeadlineReached("recovery")
            time.sleep(delay)
    logger.warning("Direct AKN recovery failed for %s: %s", source, last_error)
    return None


def _upload_release_asset(release, artifact: Path) -> None:
    for attempt in range(1, _RELEASE_UPLOAD_MAX_ATTEMPTS + 1):
        try:
            if attempt > 1:
                for asset in release.get_assets():
                    if asset.name == artifact.name:
                        asset.delete_asset()
            release.upload_asset(str(artifact), label=artifact.name)
            return
        except (GithubException, requests.RequestException, OSError) as exc:
            retryable = (
                not isinstance(exc, GithubException)
                or exc.status in _RELEASE_UPLOAD_RETRY_STATUS
            )
            if not retryable or attempt >= _RELEASE_UPLOAD_MAX_ATTEMPTS:
                raise
            delay = _RELEASE_UPLOAD_RETRY_SLEEP_SEC * attempt
            logger.warning(
                "Release asset upload failed for %s (attempt %d/%d): %s; retrying in %.0fs",
                artifact.name, attempt, _RELEASE_UPLOAD_MAX_ATTEMPTS, exc, delay,
            )
            time.sleep(delay)


def _stage_release(repo, tag: str, artifacts: list[Path]):
    release = repo.create_git_release(tag=tag, name=tag, message="Italia Corpus · Validated Normattiva snapshot", draft=True)
    try:
        for artifact in artifacts:
            _upload_release_asset(release, artifact)
        return release
    except Exception:
        release.delete_release()
        raise


def _detect_collection_fallbacks(
    memberships: dict[str, set[str]], previous: dict, source_dir: Path,
    published: dict | None = None,
) -> tuple[list[str], dict[str, int]]:
    """Compare complete source memberships, before canonical deduplication."""
    per_collection = {name: len(urns) for name, urns in memberships.items()}
    all_current_urns = set().union(*memberships.values()) if memberships else set()
    if published is None:
        published = _load_published_documents(source_dir)
    fallbacks = []
    for collection, counts in previous.get("by_collection", {}).items():
        prior = int(counts.get("converted", 0))
        slug = "-".join(collection.casefold().split())
        membership = source_dir / "collections" / f"{slug}.json"
        if membership.is_file():
            published_urns = set(json.loads(membership.read_text(encoding="utf-8"))["urns"])
            # Legacy lists included candidates that were never published.
            if published is not None:
                published_urns.intersection_update(published)
            current_urns = (
                all_current_urns
                if collection == OPENDATA_COLLECTION
                else memberships.get(collection, set())
            )
            regressed = bool(published_urns - current_urns)
        else:
            regressed = (
                False
                if collection == OPENDATA_COLLECTION and all_current_urns
                else per_collection.get(collection, 0) < prior
            )
        if prior > 0 and regressed:
            fallbacks.append(collection)
    return sorted(fallbacks), per_collection


_MAX_HISTORY_RECOVERY_PER_COLLECTION = 50


def _recover_missing_from_history(
    memberships: dict[str, set[str]],
    previous: dict,
    source_dir: Path,
    published: dict | None,
    history_root: Path,
    history_report: dict,
    retain: Callable[[list[Candidate]], None],
    report: ConversionReport,
) -> int:
    """Restore collection-omitted published URNs from verified history archives (fail-closed)."""
    import sqlite3
    from contextlib import closing

    from .history import decompress_markdown_blob, event_time, has_markdown_blobs_table
    from .history_sync import _key

    db_path = history_root / "history.sqlite"
    state_path = history_root / "state.json"
    if not db_path.is_file() or not state_path.is_file():
        return 0
    if published is None:
        published = _load_published_documents(source_dir)

    missing_by_collection: dict[str, set[str]] = {}
    for collection, counts in previous.get("by_collection", {}).items():
        if int(counts.get("converted", 0)) <= 0:
            continue
        slug = "-".join(collection.casefold().split())
        membership = source_dir / "collections" / f"{slug}.json"
        if not membership.is_file():
            continue
        published_urns = set(json.loads(membership.read_text(encoding="utf-8"))["urns"])
        if published is not None:
            published_urns.intersection_update(published)
        missing = published_urns - memberships.get(collection, set())
        if 0 < len(missing) <= _MAX_HISTORY_RECOVERY_PER_COLLECTION:
            missing_by_collection[collection] = missing
    if not missing_by_collection:
        return 0

    needed_urns = {urn for urns in missing_by_collection.values() for urn in urns}
    state = json.loads(state_path.read_text(encoding="utf-8"))
    publications = state.get("publications", {})
    newest_by_urn: dict[str, tuple[str, str, str, str, str]] = {}
    for key, record in state["events"].items():
        urn = record[0]
        if urn not in needed_urns:
            continue
        stem, day, _event = key.split("/", 2)
        code = stem.split("-", 1)[0]
        pub = publications.get(stem, "")
        current = newest_by_urn.get(urn)
        if current is None or event_time(day) > event_time(current[0]):
            newest_by_urn[urn] = (day, record[2], code, pub, stem)
    del state

    recovered = 0
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE INDEX IF NOT EXISTS by_markdown ON versions(markdown_sha256)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS versions_identity ON versions(urn, code, publication)"
        )
        use_blobs = has_markdown_blobs_table(db)
        for collection, missing_urns in sorted(missing_by_collection.items()):
            col_key = _key(collection)
            for urn in sorted(missing_urns):
                row = None
                day = ""
                md_sha = ""
                ev = newest_by_urn.get(urn)
                if ev is not None:
                    day, md_sha, code, pub, _ = ev
                    if use_blobs:
                        row = db.execute(
                            "SELECT v.archive, v.member, v.source_sha256, "
                            "COALESCE(v.markdown, b.data), v.day FROM versions v "
                            "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
                            "WHERE v.markdown_sha256=? AND v.urn=? AND v.code=? "
                            "AND (v.publication=? OR v.archive IN ('direct','Codici-M+586'))",
                            (md_sha, urn, code, pub),
                        ).fetchone()
                    else:
                        row = db.execute(
                            "SELECT archive, member, source_sha256, markdown, day FROM versions "
                            "WHERE markdown_sha256=? AND urn=? AND code=? "
                            "AND (publication=? OR archive IN ('direct','Codici-M+586'))",
                            (md_sha, urn, code, pub),
                        ).fetchone()
                if row is None:
                    if use_blobs:
                        row = db.execute(
                            "SELECT v.archive, v.member, v.source_sha256, "
                            "COALESCE(v.markdown, b.data), v.day FROM versions v "
                            "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
                            "WHERE v.archive IN (?, ?) AND v.urn=? ORDER BY v.day DESC LIMIT 1",
                            (f"{col_key}-M", f"{col_key}-O", urn),
                        ).fetchone()
                    else:
                        row = db.execute(
                            "SELECT archive, member, source_sha256, markdown, day FROM versions "
                            "WHERE archive IN (?, ?) AND urn=? ORDER BY day DESC LIMIT 1",
                            (f"{col_key}-M", f"{col_key}-O", urn),
                        ).fetchone()
                if row is None or row[3] is None:
                    continue
                archive, member, source_sha256, blob, row_day = row
                day = day or row_day
                raw_md = decompress_markdown_blob(blob)
                if md_sha and hashlib.sha256(raw_md).hexdigest() != md_sha:
                    continue
                try:
                    xml = _verified_source_xml(
                        history_root,
                        history_report,
                        archive,
                        member,
                        f"{collection}/{urn}",
                        day,
                        source_sha256,
                    )
                except QualityGateError as exc:
                    logger.warning("Cannot recover omitted %s/%s from history: %s", collection, urn, exc)
                    continue
                source_format = "O" if archive.endswith("-O") else "V"
                scratch_report = ConversionReport()
                candidate = discover_candidate(
                    collection,
                    source_format,
                    f"{collection}/verified/{member}",
                    xml.encode("utf-8"),
                    scratch_report,
                )
                if candidate is None or candidate.metadata.urn != urn:
                    continue
                retain([candidate])
                report.xml_received += 1
                report.increment(collection, "xml_received", 1)
                recovered += 1
                logger.warning(
                    "RECOVERED_MISSING %s (%s): restored omitted act from verified history (%s on %s)",
                    collection,
                    candidate.metadata.codice_redazionale or urn,
                    archive,
                    day,
                )
    return recovered


def _carry_document(
    source_dir: Path, snapshot: Path, urn: str, path: str,
    report: ConversionReport, carried_index: dict[str, str],
) -> tuple[int, int, int]:
    markdown = (source_dir / path).read_text(encoding="utf-8")
    target = snapshot / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(markdown, encoding="utf-8", newline="\n")
    articles, internal, external = _markdown_stats(markdown)
    report.hashes[path] = hashlib.sha256(markdown.encode()).hexdigest()
    report.document_articles[path] = articles
    report.document_urns[path] = urn
    report.document_links[path] = (internal, external, 0)
    report.articles += articles
    report.internal_links += internal
    report.external_links += external
    report.converted += 1
    report.urns += 1
    report.editorial_codes += 1
    carried_index[urn] = path
    return articles, internal, external


def _only_editorial_notes_removed(old: Path, new: Path, prior: int, current: int) -> bool:
    """Discount a legacy pseudo-article only when every real article survives in order."""
    from .dataset import ARTICLE

    before = old.read_text(encoding="utf-8")
    anchors = [m[1] for m in ARTICLE.finditer(before)]
    if not current or len(anchors) != prior:
        return False
    notes = re.findall(
        r"""<a id="(art-note-all-art-(\d+))" data-akn-name="article"></a>\n"""
        r"""#{2,6} Art\. note-all'art\.-\2\.\n""", before,
    )
    if not notes or len(notes) != prior - current:
        return False
    excluded = {anchor for anchor, _ in notes}
    after = [m[1] for m in ARTICLE.finditer(new.read_text(encoding="utf-8"))]
    return len(after) == current and after == [a for a in anchors if a not in excluded]


def _preserve_regressed_documents(
    source_dir: Path, snapshot: Path, candidates: list[Candidate], report: ConversionReport,
    carried_index: dict[str, str], *, rendered: bool, previous: dict | None = None,
    published: dict | None = None,
) -> tuple[list[Candidate], list[dict]]:
    if published is None:
        published = _load_published_documents(source_dir)
    if not published:
        return candidates, []
    paths = {candidate.repo_path: candidate.metadata.urn for candidate in candidates}
    cached_counts = (previous or {}).get("document_articles")
    article_counts = cached_counts if isinstance(cached_counts, dict) else {}
    fresh = []
    fallbacks = []
    for candidate in candidates:
        urn = candidate.metadata.urn or ""
        entry = published.get(urn)
        path = candidate.repo_path
        if not entry or (rendered and path not in report.hashes):
            fresh.append(candidate)
            continue
        old_path = entry["path"]
        old_articles = article_counts.get(old_path)
        if rendered and (type(old_articles) is not int or old_articles < 0):
            old_articles = _markdown_stats((source_dir / old_path).read_text(encoding="utf-8"))[0]
        reason = ""
        if path != old_path:
            reason = "published path changed"
        elif rendered and isinstance(old_articles, int):
            current = report.document_articles[path]
            if current < old_articles and not _only_editorial_notes_removed(
                source_dir / old_path, snapshot / path, old_articles, current,
            ):
                reason = "article coverage decreased"
        if not reason:
            fresh.append(candidate)
            continue
        if old_path in paths and paths[old_path] != urn:
            raise QualityGateError(f"Cannot preserve {urn}: published path {old_path} now collides")
        if rendered:
            internal, external, unresolved = report.document_links.pop(path)
            report.internal_links -= internal
            report.external_links -= external
            report.unresolved_links -= unresolved
            report.articles -= report.document_articles.pop(path)
            report.document_urns.pop(path, None)
            del report.hashes[path]
            report.converted -= 1
            report.urns -= 1
            report.editorial_codes -= 1
            (snapshot / path).unlink()
        _carry_document(source_dir, snapshot, urn, old_path, report, carried_index)
        fallbacks.append({
            "collection": candidate.collection, "urn": urn, "reason": reason, "acts": 1,
        })
    if fallbacks:
        logger.warning(
            "Preserved %d individual documents with regressed coverage or changed paths",
            len(fallbacks),
        )
    return fresh, fallbacks


def _carry_previous_collection(
    source_dir: Path,
    collection: str,
    snapshot: Path,
    report: ConversionReport,
    carried_index: dict[str, str],
    memberships: dict[str, set[str]],
    skip_urns: set[str],
    published: dict | None = None,
) -> dict:
    """Freeze a regressed collection at its published content and account for it in the report."""
    slug = "-".join(collection.casefold().split())
    membership = json.loads(
        (source_dir / "collections" / f"{slug}.json").read_text(encoding="utf-8")
    )["urns"]
    documents = published if published is not None else _load_published_documents(source_dir)
    if documents is None:
        raise QualityGateError(f"Cannot carry {collection} without the published URN index")
    carried = {"collection": collection, "acts": 0, "internal_links": 0, "external_links": 0}
    carried_internal = 0
    carried_external = 0
    carried_acts = 0
    carried_articles = 0
    frontmatter_map: dict[str, str] | None = None
    for urn in membership:
        if urn in skip_urns:
            memberships.setdefault(collection, set()).add(urn)
            # l'atto esiste gia' nel render corrente (e' cambiato di collezione a monte):
            # vince la versione fresca, il carry non deve duplicarlo in sqlite
            continue
        entry = documents.get(urn)
        if not entry:
            # recupero: l'urn-index pubblicato puo' non contenere gli atti carried da un
            # run precedente; l'urn e' nel frontmatter del markdown gia' pubblicato
            if frontmatter_map is None:
                frontmatter_map = {}
                for md in (source_dir / "atti").rglob("*.md"):
                    head = md.read_text(encoding="utf-8", errors="replace")[:2000]
                    m = re.search(r"^urn:\s*(\S+)", head, re.MULTILINE)
                    if m:
                        frontmatter_map[m.group(1)] = md.relative_to(source_dir).as_posix()
            path = frontmatter_map.get(urn)
            if not path:
                raise QualityGateError(f"Cannot carry published URN {urn} from {collection}")
        else:
            path = entry["path"]
        source = source_dir / path
        if not source.is_file():
            raise QualityGateError(f"Cannot carry missing published file {path}")
        articles, internal, external = _carry_document(
            source_dir, snapshot, urn, path, report, carried_index
        )
        carried_internal += internal
        carried_external += external
        memberships.setdefault(collection, set()).add(urn)
        carried_acts += 1
        carried_articles += articles
    carried.update(acts=carried_acts, internal_links=carried_internal, external_links=carried_external)
    report.increment(collection, "converted", carried_acts)
    report.increment(collection, "articles", carried_articles)
    return carried


def _direct_export_candidates(sources: Path, edition: str, member: str) -> Iterator[Path]:
    """Where a dated direct export can live: current edition first, older cache behind.

    Live runs write each edition's exports below sources/<edition>/, Codici at
    the edition root and every other collection in its key subdirectory; offline
    runs skip the edition directory, and a collection whose cached plan was
    reused keeps its exports in the edition that fetched them. The SHA-256 in
    versions.source_sha256, not the layout, decides which file is the source.
    """
    if not sources.is_dir():
        return
    current = sources / edition
    if current.is_dir():
        yield current / member
        yield from sorted(sub / member for sub in current.iterdir() if sub.is_dir())
    yield sources / member
    for prior in sorted(sub for sub in sources.iterdir() if sub.is_dir() and sub.name != edition):
        yield prior / member
        yield from sorted(sub / member for sub in prior.iterdir() if sub.is_dir())


def _verified_source_xml(
    history_root: Path, history_report: dict, archive: str, member: str, path: str, day: str,
    source_sha256: str,
) -> str:
    """Raw XML of a verified version: a collection archive member or a dated direct export."""
    from .converter import _source_xml_text

    if archive in {"direct", "Codici-M+586"}:
        edition = hashlib.sha256(
            json.dumps(history_report["sources"], sort_keys=True).encode()
        ).hexdigest()
        for candidate in _direct_export_candidates(history_root / "sources", edition, member):
            if not candidate.is_file():
                continue
            raw = candidate.read_bytes()
            if hashlib.sha256(raw).hexdigest() != source_sha256:
                continue
            # Direct exports are stored as fetched and decoded with utf-8-sig
            # by history.py; _source_xml_text would treat a BOM as base64.
            return raw.decode("utf-8-sig")
        raise QualityGateError(f"{path}: missing verified source {archive}/{member} on {day}")
    fingerprint = history_report["fingerprints"].get(archive)
    if fingerprint is None:
        raise QualityGateError(f"{path}: unfingerprinted verified archive {archive} on {day}")
    token = hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()
    archive_file = history_root / "archives" / token / f"{archive}.zip"
    if not archive_file.is_file():
        raise QualityGateError(f"{path}: missing verified archive {archive_file} on {day}")
    try:
        with ZipFile(archive_file) as zip_file:
            raw = zip_file.read(member)
    except (BadZipFile, KeyError) as exc:
        raise QualityGateError(
            f"{path}: unreadable verified archive member {archive}/{member} on {day}"
        ) from exc
    if hashlib.sha256(raw).hexdigest() == source_sha256:
        return _source_xml_text(raw)
    # A member indexed from a recovered truncated export carries the SHA-256 of
    # the recovered bytes: only the recovery file can back its verified text.
    recovered = history_root / "recovery" / (
        f"{hashlib.sha256(f'{archive}:{member}'.encode()).hexdigest()}.xml"
    )
    if recovered.is_file():
        cached = recovered.read_bytes()
        if hashlib.sha256(cached).hexdigest() == source_sha256:
            return _source_xml_text(cached)
    return _source_xml_text(raw)


def _restore_agreement_headings(structured: str, verified: str, stats: RenderStats) -> str:
    """The original export can flatten an entire agreement into one paragraph."""
    from .dataset import ARTICLE

    original = [m[1] for m in ARTICLE.finditer(verified)]
    anchors = [m[1] for m in ARTICLE.finditer(structured)]
    if not original or anchors[:len(original)] != original or len(original) != stats.articles:
        return verified
    extra = anchors[len(original):]
    if not extra or extra != [f"accordo-art-{n}" for n in range(1, len(extra) + 1)]:
        return verified
    titles = list(re.finditer(r"(?im)^[ \t]*ACCORDO[ \t]*$", verified))
    if len(titles) != 1 or titles[0].start() < verified.rfind('data-akn-name="article"'):
        return verified
    start = titles[0].end()
    matches = list(re.finditer(r"(?im)^[ \t]*Articolo[ \t]+(\d+)[ \t]*$", verified[start:]))
    if [f"accordo-art-{m[1]}" for m in matches] != extra:
        return verified

    parts = []
    pos = 0
    for anchor, match in zip(extra, matches, strict=True):
        offset = start + match.start()
        parts.append(verified[pos:offset])
        tag = _anchor_tag(anchor, None, None, "article", derived=True)
        parts.append(f"{tag}\n## Art. {match[1]}\n\n")
        stats.articles += 1
        stats.article_intervals.append({"anchor": anchor, "valid_from": None, "valid_to": None})
        pos = offset
    return "".join(parts) + verified[pos:]


def reconcile_verified_history(
    canonical: list[Candidate],
    snapshot: Path,
    report: ConversionReport,
    urn_index: dict[str, str],
    history_root: Path,
    history_report: dict,
    previous: dict | None,
    render_cache_path: Path | None,
) -> None:
    """Publish the verified history text for acts the VIGENZA export leaves stale.

    The verified history is authoritative: its newest event per act survived
    live dated direct exports and reviewed overlaps. The canonical candidate
    renders the VIGENZA member, which can carry older wording when Normattiva's
    V export lags the multiversion one or another collection won the overlap
    (atti/088G0492.md was the first such failure). Diverging acts are
    re-rendered from the verified source XML with the full snapshot urn_index,
    so link resolution, report counts and the render cache stay exact and the
    verified-history gate compares equal wording. A missing, corrupted or
    unreproducible verified record fails closed.
    """
    if previous is None or not previous.get("coverage_date") or not previous.get("files"):
        return
    import sqlite3
    from contextlib import closing

    from .converter import (
        _RenderOutcome, _apply_outcome, _extract_external_keys, _extract_internal_targets,
        _save_render_cache,
    )
    from .history import decompress_markdown_blob, event_time, has_markdown_blobs_table
    from .law_history import same_wording

    state_file = history_root / "state.json"
    if not (history_root / "history.sqlite").is_file() or not state_file.is_file():
        raise QualityGateError(f"verified history incomplete in {history_root}")
    groups: dict[tuple[str, str, str], list[Candidate]] = {}
    for candidate in canonical:
        if (
            candidate.metadata.fonte != "Normattiva"
            or candidate.collection in _SUPPLEMENTAL_COLLECTIONS
        ):
            continue
        groups.setdefault(_act_key(candidate), []).append(candidate)
    if not groups:
        return
    coverage = str(previous["coverage_date"])
    newest: dict[tuple[str, str, str], tuple[str, str, str]] = {}
    state = json.loads(state_file.read_text(encoding="utf-8"))
    publications = state.get("publications", {})
    for key, record in state["events"].items():
        stem, day, event = key.split("/", 2)
        identity = (record[0], stem.split("-", 1)[0], publications.get(stem, ""))
        if identity not in groups:
            continue
        current = newest.get(identity)
        # Same stable order the verified-history gate uses: first of the newest.
        if current is None or event_time(day) > event_time(current[0]):
            newest[identity] = (day, event, record[2])
    del state
    reconciled: list[_RenderOutcome] = []
    with closing(sqlite3.connect(history_root / "history.sqlite")) as db:
        db.execute("CREATE INDEX IF NOT EXISTS by_markdown ON versions(markdown_sha256)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS versions_identity ON versions(urn, code, publication)"
        )
        use_blobs = has_markdown_blobs_table(db)
        for identity, candidates in groups.items():
            verified_event = newest.get(identity)
            if verified_event is None:
                continue
            day, event, md_sha = verified_event
            for candidate in candidates:
                path = candidate.repo_path
                if (
                    day[:10] < coverage
                    and previous["files"].get(path) == report.hashes.get(path)
                ):
                    continue
                target = snapshot / path
                if not target.is_file():
                    continue
                if use_blobs:
                    row = db.execute(
                        "SELECT v.archive, v.member, COALESCE(v.markdown, b.data), v.source_sha256 "
                        "FROM versions v LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
                        "WHERE v.markdown_sha256=? AND v.urn=? AND v.code=? "
                        "AND (v.publication=? OR v.archive IN ('direct','Codici-M+586'))",
                        (md_sha, *identity),
                    ).fetchone()
                else:
                    row = db.execute(
                        "SELECT archive, member, markdown, source_sha256 FROM versions "
                        "WHERE markdown_sha256=? AND urn=? AND code=? "
                        "AND (publication=? OR archive IN ('direct','Codici-M+586'))",
                        (md_sha, *identity),
                    ).fetchone()
                if row is None or row[2] is None:
                    raise QualityGateError(f"{path}: missing verified version on {day}")
                archive, member, blob, source_sha256 = row
                verified = decompress_markdown_blob(blob).decode()
                if hashlib.sha256(verified.encode()).hexdigest() != md_sha:
                    raise QualityGateError(f"{path}: corrupted verified version on {day}")
                after = target.read_text(encoding="utf-8")
                if same_wording(after, verified):
                    continue
                if path not in report.document_links or path not in report.document_articles:
                    raise QualityGateError(f"{path}: rendered document lacks report stats")
                xml = _verified_source_xml(
                    history_root, history_report, archive, member, path, day, source_sha256
                )
                fm, rendered, stats = akn_xml_to_markdown(
                    xml, urn_index, path, "O" if archive.endswith("-O") else "V"
                )
                if (
                    fm.urn != candidate.metadata.urn
                    or fm.codice_redazionale != candidate.metadata.codice_redazionale
                ):
                    raise QualityGateError(
                        f"{path}: verified source identity differs from discovery on {day}"
                    )
                if not rendered.partition("---\n")[2].strip("-\n "):
                    raise QualityGateError(f"{path}: empty verified render on {day}")
                if stats.articles < report.document_articles[path]:
                    rendered = _restore_agreement_headings(after, rendered, stats)
                if not same_wording(rendered, verified):
                    raise QualityGateError(
                        f"{path}: verified source does not reproduce the verified text on {day}"
                    )
                old_internal, old_external, old_unresolved = report.document_links.pop(path)
                old_articles = report.document_articles.pop(path)
                report.internal_links -= old_internal
                report.external_links -= old_external
                report.unresolved_links -= old_unresolved
                report.articles -= old_articles
                counts = report.collections[candidate.collection]
                counts["converted"] -= 1
                counts["articles"] -= old_articles
                report.converted -= 1
                report.urns -= 1
                report.editorial_codes -= 1
                encoded = rendered.encode("utf-8")
                target.write_bytes(encoded)
                # unsupported_tags keep the union: per-path tag provenance is not tracked.
                outcome = _RenderOutcome(
                    repo_path=path,
                    collection=candidate.collection,
                    source=str(candidate.xml_path),
                    converted=True,
                    articles=stats.articles,
                    internal_links=stats.internal_links,
                    external_links=stats.external_links,
                    unresolved_links=stats.unresolved_links,
                    unsupported_tags=tuple(stats.unsupported_tags or ()),
                    sha256=hashlib.sha256(encoded).hexdigest(),
                    has_urn=bool(fm.urn),
                    has_editorial_code=bool(fm.codice_redazionale),
                    urn=fm.urn or "",
                    codice_redazionale=fm.codice_redazionale or "",
                    source_format=candidate.source_format,
                    # The cache entry must keep matching the discovered V member while
                    # reproducing the verified text the snapshot now publishes.
                    xml_sha256=candidate.xml_sha256,
                    external_keys=_extract_external_keys(rendered, stats.external_links),
                    internal_targets=_extract_internal_targets(
                        rendered, path, stats.internal_links
                    ),
                )
                _apply_outcome(report, outcome)
                reconciled.append(outcome)
                logger.warning(
                    "RECONCILED %s: rendered the verified history text (%s on %s from %s)",
                    path, event, day, archive,
                )
    if reconciled and render_cache_path is not None:
        _save_render_cache(
            render_cache_path,
            urn_index,
            {candidate.repo_path for candidate in canonical if candidate.repo_path in report.hashes},
            reconciled,
        )
    if reconciled:
        logger.info(
            "Reconciled %d canonical acts with the verified history", len(reconciled)
        )


@contextmanager
def _report_phase_timings(
    phases: dict[str, float], started: float
) -> Iterator[None]:
    status = "ok"
    try:
        yield
    except SnapshotDeadlineReached as exc:
        status = f"deadline:{exc.phase}"
        raise
    except BaseException as exc:
        status = f"error:{type(exc).__name__}"
        raise
    finally:
        total = max(time.perf_counter() - started, 1e-9)
        parts = " ".join(
            f"{name}={elapsed:.2f}s({elapsed * 100 / total:.1f}%)"
            for name, elapsed in sorted(phases.items(), key=lambda item: -item[1])
            if elapsed > 0
        )
        logger.info(
            "Normattiva phase timings status=%s total=%.2fs %s",
            status, total, parts,
        )


def publish_normattiva_snapshot(
    root_path: str,
    gh: Github | None,
    *,
    dry_run: bool = False,
    baseline: Path | None = None,
    smoke_test: bool = False,
    download_cache: Path | None = None,
    on_success: Callable[[Path], None] | None = None,
    history_report: dict | None = None,
    deadline_monotonic: float | None = None,
) -> Path:
    """Build a validated snapshot and publish it unless ``dry_run`` is set."""
    if smoke_test and not dry_run:
        raise ValueError("smoke_test requires dry_run")
    work_root = Path(root_path)
    work_root.mkdir(parents=True, exist_ok=True)
    cache_root = download_cache or work_root / "download-cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    if PUBLISH_TARGET not in {"github", "git"} and not (dry_run and PUBLISH_TARGET == "local"):
        raise RuntimeError("PUBLISH_TARGET must be github or git")
    using_github = PUBLISH_TARGET == "github"
    if not dry_run and using_github and (not TARGET_REPO_NAME or not GITHUB_USERNAME or gh is None):
        raise RuntimeError("GITHUB_TARGET_REPO and GITHUB_USERNAME are required")
    if not dry_run and not using_github and not GIT_TARGET_URL:
        raise RuntimeError("GIT_TARGET_URL is required when PUBLISH_TARGET=git")
    if _deadline_reached(deadline_monotonic):
        raise SnapshotDeadlineReached("startup")
    snapshot_started = time.perf_counter()
    phase_timings: dict[str, float] = {}

    def record_phase(name: str, started: float) -> None:
        phase_timings[name] = phase_timings.get(name, 0.0) + (time.perf_counter() - started)

    t_phase = time.perf_counter()
    collections = merge_collections_by_name(fetch_predefined_collections())
    # A package changed during the run must still trigger the next check.
    if dry_run:
        run_fingerprints = None
    elif history_report is not None and isinstance(history_report.get("fingerprints"), dict):
        from .history_sync import _key as history_collection_key

        hist_fps = history_report["fingerprints"]
        run_fingerprints = {}
        missing_for_probe = []
        for col in collections:
            params = collection_download_params(col)
            archive_key = f"{history_collection_key(params['nome'])}-{params['formatoRichiesta']}"
            if archive_key in hist_fps:
                run_fingerprints[params["nome"]] = hist_fps[archive_key]
            else:
                missing_for_probe.append(col)
        if missing_for_probe:
            run_fingerprints.update(_probe_upstream(missing_for_probe))
    else:
        run_fingerprints = _probe_upstream(collections)
    record_phase("collections_and_probe", t_phase)
    repo = get_or_create_repo(gh, TARGET_REPO_NAME) if using_github and gh else None
    branch = (repo.default_branch or "main") if repo else GIT_TARGET_BRANCH
    if history_report is not None and branch == "history":
        raise QualityGateError("Snapshot and history branches must be distinct")
    clone_url = f"https://github.com/{repo.full_name}.git" if repo else GIT_TARGET_URL

    completed_collections = 0
    saved_checkpoints = 0

    def check_deadline(phase: str) -> None:
        if _deadline_reached(deadline_monotonic):
            raise SnapshotDeadlineReached(
                phase,
                completed_collections=completed_collections,
                total_collections=len(collections),
                saved_checkpoints=saved_checkpoints,
            )

    workspace = (
        nullcontext(tempfile.mkdtemp(prefix="italia-corpus-dry-run-", dir=work_root))
        if dry_run
        else tempfile.TemporaryDirectory(prefix="italia-corpus-", dir=work_root)
    )
    with _report_phase_timings(phase_timings, snapshot_started), workspace as temporary:
        root = Path(temporary)
        active_archives: set[str] = set()
        active_discovery: set[str] = set()
        active_recovery: set[str] = set()
        recovery_dir = cache_root / "recovery"
        clone = root / "repo"
        if not dry_run:
            check_deadline("clone")
            t_phase = time.perf_counter()
            git(
                ["clone", "--depth=1", clone_url, str(clone)], str(root),
                github_auth=using_github, auth_token=GIT_TARGET_TOKEN,
                auth_username=GIT_TARGET_USERNAME,
            )
            git(["config", "user.email", str(GIT_AUTHOR_EMAIL)], str(clone))
            git(["config", "user.name", str(GIT_AUTHOR_NAME)], str(clone))
            record_phase("git_clone", t_phase)
        source_dir = baseline or clone
        published = _load_published_documents(source_dir)
        previous = _load_previous_manifest(source_dir, published)
        spool = root / "spool"
        spool.mkdir()
        candidates_by_urn: dict[str, Candidate] = {}
        memberships: dict[str, set[str]] = {}
        article_counts: dict[str, int] = {}
        covered_v_pairs: set[tuple[str, str]] = set()
        covered_all_pairs: set[tuple[str, str]] = set()
        rejected: list[dict[str, str]] = []

        def retain(candidates: list[Candidate]) -> None:
            for candidate in candidates:
                urn = candidate.metadata.urn or ""
                code = candidate.metadata.codice_redazionale or ""
                pub_date = candidate.metadata.data_pubblicazione or ""
                if not pub_date and candidate.member_name:
                    match = _MEMBER_ID.match(PurePosixPath(candidate.member_name).name)
                    if match:
                        pub_date = match.group(1)
                if code and pub_date:
                    pair = (code, pub_date)
                    covered_all_pairs.add(pair)
                    if candidate.source_format == "V":
                        covered_v_pairs.add(pair)
                memberships.setdefault(candidate.collection, set()).add(urn)
                article_counts[code] = max(article_counts.get(code, 0), candidate.source_articles)
                previous_candidate = candidates_by_urn.get(urn)
                if previous_candidate:
                    report.duplicates += 1
                if previous_candidate and previous_candidate.rank() <= candidate.rank():
                    continue
                if candidate.archive_name is not None or candidate.content is None:
                    candidates_by_urn[urn] = replace(candidate, content=None)
                    continue
                target = spool / f"{hashlib.sha256(urn.encode()).hexdigest()}.xml"
                target.write_text(candidate.content, encoding="utf-8")
                candidates_by_urn[urn] = replace(candidate, xml_path=target, content=None)

        report = ConversionReport()
        collections_downloaded = 0
        logger.info("Discovery workers: %d", DISCOVERY_WORKERS)
        with ExitStack() as discovery_stack:
            discovery_pool: ProcessPoolExecutor | None = None
            prefetched: list[Future[tuple[dict, bool] | None]] | None = None
            if (
                history_report is None
                and run_fingerprints is None
                and len(collections) > 1
            ):
                prefetched = discovery_stack.enter_context(
                    _prefetch_collections(
                        collections, cache_root, smoke_test, deadline_monotonic
                    )
                )
            for number, collection in enumerate(collections, 1):
                check_deadline("discovery")
                collection_started = time.perf_counter()
                name = collection_download_params(collection)["nome"]
                logger.info(
                    "Collection %d/%d start name=%r formats=%s",
                    number, len(collections), name,
                    ",".join(collection.get("formatiDisponibili") or []),
                )
                download: tuple[dict, bool] | None
                t_download = time.perf_counter()
                try:
                    if history_report is not None and run_fingerprints is not None:
                        from .history_sync import snapshot_archive

                        source = snapshot_archive(
                            cache_root / "history", history_report, collection, run_fingerprints[name]
                        )
                        params = collection_download_params(collection)
                        cache = cache_root / _archive_cache_name(collection, params)
                        if not cache.exists() or not cache.samefile(source):
                            temporary_zip = cache.with_suffix(".link")
                            temporary_zip.unlink(missing_ok=True)
                            temporary_zip.hardlink_to(source)
                            with ZipFile(source) as shared:
                                count = len(safe_zip_members(shared))
                            _cache_zip(cache, temporary_zip, params, sha256_file(source), count)
                        download = params, True
                    elif prefetched is not None:
                        download = prefetched[number - 1].result()
                    else:
                        download = _download_collection_for_run(
                            collection,
                            None,
                            cache_root,
                            smoke_test=smoke_test,
                            deadline_monotonic=deadline_monotonic,
                        )
                except SnapshotDeadlineReached as exc:
                    raise SnapshotDeadlineReached(
                        exc.phase,
                        completed_collections=completed_collections,
                        total_collections=len(collections),
                        saved_checkpoints=saved_checkpoints,
                    ) from None
                finally:
                    record_phase("download_wait", t_download)
                if download is None:
                    completed_collections += 1
                    continue
                params, cache_hit = download
                source_format = params["formatoRichiesta"]
                preferred = collection_download_params(collection)["formatoRichiesta"]
                if run_fingerprints is not None and source_format != preferred:
                    run_fingerprints.pop(name, None)
                archive_name = _archive_cache_name(collection, params)
                archive = cache_root / archive_name
                active_archives.add(archive_name)
                collections_downloaded += 1
                # _download validates the archive against the inventory on every cache hit.
                archive_sha256 = _load_cache_inventory(cache_root)["archives"][archive_name]["sha256"]
                discovery_cache = _discovery_cache_path(cache_root, collection, source_format)
                if not smoke_test:
                    t_dcache = time.perf_counter()
                    active_discovery.add(discovery_cache.name)
                    cached_discovery = _restore_discovery(discovery_cache)
                    if cached_discovery is not None:
                        if _restore_discovery_sources(
                            archive, cached_discovery, source_format, archive_sha256
                        ):
                            _merge_discovery_report(report, cached_discovery.report)
                            retain(cached_discovery.candidates)
                            for candidate in cached_discovery.candidates:
                                if (
                                    candidate.archive_name is None
                                    and candidate.xml_path.parent == recovery_dir
                                ):
                                    active_recovery.add(candidate.xml_path.name)
                            completed_collections += 1
                            record_phase("discovery_cache", t_dcache)
                            logger.info(
                                "Collection %d/%d done name=%r discovery_cache_hit=true candidates=%d",
                                number, len(collections), name, len(cached_discovery.candidates),
                            )
                            continue
                        logger.warning("Discarding incoherent discovery cache %s", discovery_cache)
                        discovery_cache.unlink(missing_ok=True)
                    record_phase("discovery_cache", t_dcache)
                pending_truncations: list[tuple[ZipInfo, ConversionError]] = []

                def reject(
                    member: ZipInfo, error: ConversionError, raw: bytes | None
                ) -> None:
                    if not dry_run:
                        return
                    assert raw is not None
                    source = f"{name}/{member.filename}"
                    rejected_dir = root / "rejected"
                    rejected_dir.mkdir(exist_ok=True)
                    digest = hashlib.sha256(source.encode()).hexdigest()
                    path = rejected_dir / f"{digest}.xml"
                    path.write_bytes(raw)
                    rejected.append({
                        "collection": name,
                        "source": member.filename,
                        "path": path.relative_to(root).as_posix(),
                        "error": error.message,
                    })

                t_dzip = time.perf_counter()
                with ZipFile(archive) as zf:
                    members = [
                        member for member in safe_zip_members(zf)
                        if member.filename.casefold().endswith(".xml")
                    ]
                if smoke_test:
                    members = members[:SMOKE_XML_PER_COLLECTION]
                xml_seen = len(members)
                member_meta = {member.filename: (member.CRC, member.file_size) for member in members}
                collection_candidates: list[Candidate] = []
                collection_report = ConversionReport()
                reused_members: set[str] = set()
                if not smoke_test:
                    prior_checkpoint = _latest_discovery_checkpoint(cache_root, name, source_format)
                    if prior_checkpoint is not None and prior_checkpoint.member_meta:
                        prior_by_member = {
                            c.member_name: c
                            for c in prior_checkpoint.candidates
                            if c.archive_name is not None and c.member_name is not None
                        }
                        for member in members:
                            prev_sig = prior_checkpoint.member_meta.get(member.filename)
                            prev_cand = prior_by_member.get(member.filename)
                            if (
                                prev_cand is not None
                                and prev_sig == (member.CRC, member.file_size)
                            ):
                                updated_cand = replace(prev_cand, archive_name=archive_name)
                                report.xml_received += 1
                                report.increment(name, "xml_received")
                                collection_report.xml_received += 1
                                collection_report.increment(name, "xml_received")
                                retain([updated_cand])
                                collection_candidates.append(updated_cand)
                                reused_members.add(member.filename)
                        if reused_members:
                            logger.info(
                                "Collection %d/%d incremental discovery reused %d/%d unchanged ZIP members",
                                number, len(collections), len(reused_members), xml_seen,
                            )
                todo_members = [m for m in members if m.filename not in reused_members]
                todo_count = len(todo_members)
                progress_step = max(1, (todo_count + 19) // 20)
                next_progress = progress_step
                if todo_count and discovery_pool is None:
                    discovery_pool = discovery_stack.enter_context(ProcessPoolExecutor(
                        max_workers=DISCOVERY_WORKERS,
                        mp_context=worker_mp_context(allow_fork=True),
                        initializer=_init_discovery_worker,
                        initargs=(cache_root,),
                    ))
                batch_size = max(DISCOVERY_WORKERS * 256, 1024)
                chunksize = 32
                for offset in range(0, todo_count, batch_size):
                    check_deadline("discovery")
                    batch = todo_members[offset:offset + batch_size]
                    payloads = [
                        (name, source_format, archive_name, member.filename, dry_run)
                        for member in batch
                    ]
                    assert discovery_pool is not None
                    results = discovery_pool.map(
                        _discover_archive_member, payloads, chunksize=chunksize
                    )
                    for member, outcome in zip(batch, results, strict=True):
                        if outcome.candidate is not None:
                            report.xml_received += 1
                            report.increment(name, "xml_received")
                            collection_report.xml_received += 1
                            collection_report.increment(name, "xml_received")
                            retain([outcome.candidate])
                            collection_candidates.append(outcome.candidate)
                        else:
                            assert outcome.error is not None
                            if outcome.error.message == UPSTREAM_TRUNCATION_ERROR:
                                pending_truncations.append((member, outcome.error))
                            else:
                                report.xml_received += 1
                                report.skipped += 1
                                report.increment(name, "xml_received")
                                report.increment(name, "skipped")
                                report.errors.append(outcome.error)
                                collection_report.xml_received += 1
                                collection_report.skipped += 1
                                collection_report.increment(name, "xml_received")
                                collection_report.increment(name, "skipped")
                                collection_report.errors.append(outcome.error)
                                if dry_run:
                                    assert outcome.rejected_raw is not None
                                    reject(member, outcome.error, outcome.rejected_raw)
                    processed = offset + len(batch)
                    if processed >= next_progress or processed == todo_count:
                        logger.info(
                            "Collection %d/%d discovery=%d/%d (%.0f%%)",
                            number, len(collections), processed, todo_count,
                            processed * 100 / todo_count,
                        )
                        next_progress = processed + progress_step
                record_phase("discovery_zip", t_dzip)
                if pending_truncations:
                    t_rec = time.perf_counter()
                    recovered_count = 0
                    recovery_step = max(1, (len(pending_truncations) + 19) // 20)
                    with requests.Session() as session, ZipFile(archive) as primary_archive:
                        session.headers["User-Agent"] = HEADERS["User-Agent"]
                        for recovery_number, (member, error) in enumerate(pending_truncations, 1):
                            check_deadline("recovery")
                            recovery_file = (root if smoke_test else cache_root) / "recovery" / (
                                hashlib.sha256(
                                    f"{name}\0{archive_sha256}\0{member.filename}".encode()
                                ).hexdigest()
                                + ".xml"
                            )
                            try:
                                fallback = _recover_truncated_member(
                                    session,
                                    name,
                                    member.filename,
                                    str(collection.get("dataCreazione") or ""),
                                    recovery_file,
                                    deadline_monotonic=deadline_monotonic,
                                )
                            except SnapshotDeadlineReached as exc:
                                raise SnapshotDeadlineReached(
                                    exc.phase,
                                    completed_collections=completed_collections,
                                    total_collections=len(collections),
                                    saved_checkpoints=saved_checkpoints,
                                ) from None
                            if fallback:
                                candidate, fallback_report = fallback
                                _merge_discovery_report(report, fallback_report)
                                _merge_discovery_report(collection_report, fallback_report)
                                retain([candidate])
                                collection_candidates.append(candidate)
                                if not smoke_test:
                                    active_recovery.add(recovery_file.name)
                                recovered_count += 1
                            else:
                                report.xml_received += 1
                                report.skipped += 1
                                report.increment(name, "xml_received")
                                report.increment(name, "skipped")
                                report.errors.append(error)
                                collection_report.xml_received += 1
                                collection_report.skipped += 1
                                collection_report.increment(name, "xml_received")
                                collection_report.increment(name, "skipped")
                                collection_report.errors.append(error)
                                reject(
                                    member,
                                    error,
                                    primary_archive.read(member) if dry_run else None,
                                )
                            if (
                                recovery_number % recovery_step == 0
                                or recovery_number == len(pending_truncations)
                            ):
                                logger.info(
                                    "Collection %d/%d recovery=%d/%d (%.0f%%)",
                                    number, len(collections), recovery_number,
                                    len(pending_truncations),
                                    recovery_number * 100 / len(pending_truncations),
                                )
                    logger.info(
                        "Recovered %d/%d truncated payloads from direct AKN export for %r",
                        recovered_count, len(pending_truncations), name,
                    )
                    record_phase("recovery_http", t_rec)
                if not smoke_test:
                    t_dcache = time.perf_counter()
                    _cache_discovery(discovery_cache, _DiscoveryCheckpoint(
                        collection_candidates, collection_report, archive_sha256, source_format,
                        member_meta=member_meta,
                    ))
                    saved_checkpoints += 1
                    record_phase("discovery_cache", t_dcache)
                completed_collections += 1
                logger.info(
                    "Collection %d/%d done name=%r format=%s cache_hit=%s xml=%d elapsed=%.2fs",
                    number, len(collections), name, params["formatoRichiesta"],
                    str(cache_hit).lower(), xml_seen, time.perf_counter() - collection_started,
                )

        if rejected:
            (root / "rejected" / "index.json").write_text(
                json.dumps(rejected, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )

        check_deadline("supplemental")
        t_phase = time.perf_counter()
        supplemental = (
            []
            if smoke_test
            else fetch_missing_sources(article_counts, cache_root / "supplemental", set(candidates_by_urn))
        )
        retain(discover_candidates(supplemental, report))
        record_phase("supplemental", t_phase)
        opendata_sources: list[tuple[str, str, Path]] = []
        if (
            not smoke_test
            and os.getenv("NORMATTIVA_OPENDATA_CATALOG", "").strip().lower() in {"1", "true", "yes", "on"}
        ):
            check_deadline("opendata")
            t_phase = time.perf_counter()
            try:
                opendata_sources = fetch_opendata_missing(
                    covered_v_pairs,
                    covered_all_pairs,
                    cache_root / "opendata",
                    date.today().isoformat(),
                    deadline_monotonic=deadline_monotonic,
                )
            except SnapshotDeadlineReached as exc:
                raise SnapshotDeadlineReached(
                    exc.phase,
                    completed_collections=completed_collections,
                    total_collections=len(collections),
                    saved_checkpoints=saved_checkpoints,
                ) from None
            retain(discover_candidates(opendata_sources, report))
            record_phase("opendata", t_phase)
        t_phase = time.perf_counter()
        carried_index: dict[str, str] = {}
        fallbacks: list[dict] = []
        fallback_collections: list[str] = []
        per_collection_urns: dict[str, int] = {}
        if previous is not None:
            if history_report is not None:
                _recover_missing_from_history(
                    memberships,
                    previous,
                    source_dir,
                    published,
                    cache_root / "history",
                    history_report,
                    retain,
                    report,
                )
            fallback_collections, per_collection_urns = _detect_collection_fallbacks(
                memberships, previous, source_dir, published
            )
            candidates_by_urn = {
                urn: candidate for urn, candidate in candidates_by_urn.items()
                if candidate.collection not in fallback_collections
            }
            for name in fallback_collections:
                memberships[name] = set()
                info = _carry_previous_collection(
                    source_dir, name, root / "snapshot", report,
                    carried_index, memberships, set(candidates_by_urn) | set(carried_index),
                    published,
                )
                fallbacks.append(info)
                logger.error(
                    "FALLBACK %s: the new edition covers %d acts vs %d published; carried the "
                    "published content into the snapshot and marked it in the manifest",
                    name, per_collection_urns.get(name, 0),
                    int(previous.get("by_collection", {}).get(name, {}).get("converted", 0)),
                )
        duplicates = report.duplicates
        existing_paths = {urn: entry["path"] for urn, entry in (published or {}).items()}
        canonical = select_canonical(list(candidates_by_urn.values()), report, existing_paths)
        report.duplicates = duplicates
        snapshot = root / "snapshot"
        if previous is not None:
            canonical, path_fallbacks = _preserve_regressed_documents(
                source_dir, snapshot, canonical, report, carried_index,
                rendered=False, previous=previous, published=published,
            )
            fallbacks.extend(path_fallbacks)
        record_phase("select_and_fallback", t_phase)
        check_deadline("render")
        t_phase = time.perf_counter()
        try:
            urn_index = render_candidates(
                canonical,
                snapshot,
                report,
                cache_root,
                carried_index=carried_index,
                reuse_source=source_dir if previous is not None else None,
                render_cache_path=None if smoke_test else cache_root / "render-cache.sqlite",
                deadline_monotonic=deadline_monotonic,
            )
        except SnapshotDeadlineReached as exc:
            raise SnapshotDeadlineReached(
                exc.phase,
                completed_collections=completed_collections,
                total_collections=len(collections),
                saved_checkpoints=saved_checkpoints,
            ) from None
        finally:
            record_phase("render", t_phase)
        t_phase = time.perf_counter()
        if history_report is not None:
            # Il testo pubblicato deve coincidere con la storia verificata: il membro
            # VIGENZA puo' restare indietro rispetto alla versione autorevole.
            reconcile_verified_history(
                canonical, snapshot, report, urn_index, cache_root / "history",
                history_report, previous,
                None if smoke_test else cache_root / "render-cache.sqlite",
            )
        if previous is not None:
            canonical, document_fallbacks = _preserve_regressed_documents(
                source_dir, snapshot, canonical, report, carried_index,
                rendered=True, previous=previous, published=published,
            )
            fallbacks.extend(document_fallbacks)
        _update_collection_counts(
            report, memberships,
            {**{c.metadata.urn or "": c.repo_path for c in canonical}, **carried_index},
        )
        requirements = Path(__file__).parents[2] / "coverage-requirements.json"
        if previous is not None:
            report.verified_internal_link_drops = audit_upstream_internal_link_drops(
                source_dir, snapshot, report, previous
            )
            if report.verified_internal_link_drops:
                total_drops = sum(report.verified_internal_link_drops.values())
                top = sorted(
                    report.verified_internal_link_drops.items(),
                    key=lambda item: (-item[1], item[0]),
                )[:5]
                summary = ", ".join(f"{path} (-{drop})" for path, drop in top)
                logger.info(
                    "Verified %d upstream internal link drops across %d updated vigente "
                    "documents (%s)",
                    total_drops,
                    len(report.verified_internal_link_drops),
                    summary,
                )
        # prima la coerenza del report: un render error reale non deve essere sepolto dal gate di copertura.
        validate_report(report, previous, Path(__file__).parents[2] / "quality-exceptions.json")
        known_gaps = [] if smoke_test else validate_required_coverage(report, requirements, snapshot)
        record_phase("reconcile_and_validate", t_phase)
        t_phase = time.perf_counter()
        manifest = write_indexes(
            snapshot,
            canonical,
            report,
            len(collections),
            collections_downloaded + len(supplemental) + len(opendata_sources),
            known_gaps,
            memberships,
            fallbacks,
            {urn: {"path": path} for urn, path in carried_index.items()},
            previous=previous,
            source_editions={c["nomeCollezione"]: str(c.get("dataCreazione") or "") for c in collections},
        )
        record_phase("indexes_and_delta", t_phase)
        if series := os.getenv("GAZZETTA_SERIES", "").strip():
            t_phase = time.perf_counter()
            from .dataset import write_json
            from .gazzetta import add_to_snapshot, collect

            gazzetta_dir = cache_root / "gazzetta"
            inventory = collect(gazzetta_dir, since=os.getenv("GAZZETTA_SINCE") or None,
                                series=tuple(value.strip() for value in series.split(",")))
            manifest["gazzetta"] = add_to_snapshot(snapshot, gazzetta_dir, inventory, canonical)
            write_json(snapshot / "manifest.json", manifest)
            record_phase("gazzetta", t_phase)
        elif previous and previous.get("gazzetta"):
            t_phase = time.perf_counter()
            from .dataset import write_json

            source = baseline or clone
            for name in ("originals", "source-aliases.json", "gazzetta-provenance.json"):
                if (source / name).is_dir():
                    shutil.copytree(source / name, snapshot / name)
                elif (source / name).is_file():
                    shutil.copy2(source / name, snapshot / name)
                else:
                    raise QualityGateError(f"previous Gazzetta source missing: {name}")
            manifest["gazzetta"] = {**previous["gazzetta"], "refreshed": False}
            write_json(snapshot / "manifest.json", manifest)
            record_phase("gazzetta", t_phase)
        t_phase = time.perf_counter()
        write_delta(previous, manifest, snapshot)
        record_phase("indexes_and_delta", t_phase)
        check_deadline("history_revisions")
        t_phase = time.perf_counter()
        with requests.Session() as session:
            revisions = snapshot_revisions(
                canonical, carried_index, source_dir, snapshot, previous, manifest,
                lambda source, day: _fetch_direct_akn(session, source, day),
                history_root=cache_root / "history" if history_report is not None else None,
            )
        record_phase("history_revisions", t_phase)
        if dry_run and revisions:
            (root / "history.json").write_text(json.dumps([
                {"date": r.stamp,
                 "event": r.event, "path": r.path, "urn": r.urn}
                for r in revisions
            ], indent=2) + "\n", encoding="utf-8")

        def release_artifacts() -> list[Path]:
            check_deadline("artifacts")
            t_art = time.perf_counter()
            history_db = cache_root / "history" / "history.sqlite"
            try:
                return build_artifacts(
                    snapshot, root / "artifacts", deadline_monotonic=deadline_monotonic,
                    history_db=history_db if history_db.is_file() else None,
                )
            except SnapshotDeadlineReached as exc:
                raise SnapshotDeadlineReached(
                    exc.phase,
                    completed_collections=completed_collections,
                    total_collections=len(collections),
                    saved_checkpoints=saved_checkpoints,
                ) from None
            finally:
                record_phase("artifacts", t_art)

        if dry_run:
            release_artifacts()
            shutil.rmtree(root / "sources", ignore_errors=True)
            for archive in root.glob("*.zip"):
                archive.unlink()
            logger.info("Dry-run output: %s", root)
            return root
        check_deadline("stage")
        t_phase = time.perf_counter()
        legacy_dirs = sorted({collection_subdir_name(c["nomeCollezione"]) for c in collections})
        legacy_root = root / "legacy"
        if using_github:
            for name in legacy_dirs:
                if (clone / name).is_dir():
                    legacy_root.mkdir(exist_ok=True)
                    (clone / name).replace(legacy_root / name)
        staged = stage_snapshot(snapshot, clone, legacy_dirs, revisions)
        record_phase("git_stage", t_phase)
        if staged:
            tag, previous_sha = staged
            if using_github:
                assert repo is not None
                artifacts = release_artifacts()
                t_legacy = time.perf_counter()
                if legacy_archive := build_legacy_archive(legacy_root, legacy_dirs, root / "artifacts"):
                    artifacts.append(legacy_archive)
                    record_phase("artifacts", t_legacy)
                check_deadline("release")
                t_rel = time.perf_counter()
                release = _stage_release(repo, tag, _release_assets(artifacts))
                record_phase("release_upload", t_rel)
                pushed = False
                try:
                    t_push = time.perf_counter()
                    push_snapshot(clone, branch, tag)
                    record_phase("git_push", t_push)
                    pushed = True
                    t_rel = time.perf_counter()
                    release.update_release(name=tag, message="Italia Corpus · Validated Normattiva snapshot", draft=False)
                    record_phase("release_upload", t_rel)
                except Exception:
                    try:
                        if pushed:
                            rollback_snapshot(clone, branch, tag, previous_sha)
                    finally:
                        release.delete_release()
                    raise
            else:
                t_push = time.perf_counter()
                push_snapshot(
                    clone, branch, tag, github_auth=False, auth_token=GIT_TARGET_TOKEN,
                    auth_username=GIT_TARGET_USERNAME,
                )
                record_phase("git_push", t_push)
        from .hf_publish import export_normattiva_identities

        t_phase = time.perf_counter()
        artifacts_dir = root / "artifacts"
        reference_source = artifacts_dir if (artifacts_dir / "corpus.sqlite").is_file() else snapshot
        export_normattiva_identities(reference_source, cache_root.parent / "reference")
        _prune_download_cache(
            cache_root,
            active_archives,
            active_discovery,
            active_recovery,
        )
        store_upstream_fingerprints(cache_root, collections, run_fingerprints)
        record_phase("cache_prune_and_refs", t_phase)
        logger.info("Published %s acts from %s XML files", report.converted, report.xml_received)
        if on_success is not None:
            t_phase = time.perf_counter()
            on_success(snapshot)
            record_phase("on_success", t_phase)
        return root

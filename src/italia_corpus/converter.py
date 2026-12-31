"""Two-pass AKN discovery, canonical selection and rendering."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import multiprocessing
import os
import posixpath
import re
import shutil
import sqlite3
import time
import xml.etree.ElementTree as ET
import zlib
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, field, replace
from functools import lru_cache
from pathlib import Path
from threading import Lock, active_count
from zipfile import ZipFile

from .config import WORKER_PROCESSES, logger
from .akn import (
    AKN_NS, AknFrontmatter, akn_xml_to_markdown, count_akn_articles, extract_frontmatter,
    parse_akn_xml,
)
from .supplemental import GAZZETTA_COLLECTION, NORMATTIVA_COLLECTION, OPENDATA_COLLECTION

_ILLEGAL_XML10 = re.compile(rb"[\x00-\x08\x0B\x0C\x0E-\x1F]")
_ILLEGAL_XML10_BYTES = bytes(range(0x00, 0x09)) + b"\x0b\x0c" + bytes(range(0x0e, 0x20))
_FORMAT_RANK = {"V": 0, "M": 1, "O": 2}
_GAP_FILLER_COLLECTIONS = frozenset({
    OPENDATA_COLLECTION.casefold(),
    NORMATTIVA_COLLECTION.casefold(),
    GAZZETTA_COLLECTION.casefold(),
})
_UPSTREAM_TRUNCATION_SIZE = 1024 * 1024
UPSTREAM_TRUNCATION_ERROR = "source payload is exactly 1 MiB and appears truncated"
_NORMATTIVA_LINK_PREFIX = "https://www.normattiva.it/uri-res/N2Ls?"
_EXTERNAL_NORMATTIVA_LINK = re.compile(
    r"\]\(https://www\.normattiva\.it/uri-res/N2Ls\?([^#)\s]+)(?:#[^)\s]*)?\)"
)
_INTERNAL_MD_LINK = re.compile(
    r"\]\((?!https://www\.normattiva\.it)([^#)\s]+)(?:#[^)\s]*)?\)"
)
_RENDER_CACHE_SCHEMA_VERSION = 2


class SnapshotDeadlineReached(Exception):
    """Raised when Normattiva snapshot work stops cleanly at deadline_monotonic."""

    def __init__(
        self,
        phase: str,
        *,
        completed_collections: int = 0,
        total_collections: int = 0,
        saved_checkpoints: int = 0,
    ) -> None:
        self.phase = phase
        self.completed_collections = completed_collections
        self.total_collections = total_collections
        self.saved_checkpoints = saved_checkpoints
        super().__init__(
            f"Normattiva snapshot paused at deadline during {phase} "
            f"({completed_collections}/{total_collections} collections, "
            f"{saved_checkpoints} discovery checkpoints saved)"
        )


def _os_thread_count() -> int:
    """Count OS-level threads, including native pools (Arrow, zstd) invisible to threading."""
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith("Threads:"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return active_count()


def worker_mp_context(*, allow_fork: bool = True) -> multiprocessing.context.BaseContext:
    """Return fork only when safe (single-threaded process); otherwise forkserver or spawn."""
    default = multiprocessing.get_context()
    if allow_fork and default.get_start_method() == "fork" and _os_thread_count() <= 1:
        return default
    methods = multiprocessing.get_all_start_methods()
    if "forkserver" in methods:
        return multiprocessing.get_context("forkserver")
    return multiprocessing.get_context("spawn")


@lru_cache(maxsize=8)
def _collection_priorities(value: str) -> tuple[str, ...]:
    return tuple(name.strip().casefold() for name in value.split(",") if name.strip())


@dataclass(frozen=True, slots=True)
class Candidate:
    xml_path: Path
    collection: str
    source_format: str
    metadata: AknFrontmatter
    content: str | None
    source_articles: int
    source: str = ""
    path_suffix: str = ""
    archive_name: str | None = None
    member_name: str | None = None
    xml_sha256: str = ""

    @property
    def repo_path(self) -> str:
        return f"atti/{self.metadata.codice_redazionale}{self.path_suffix}.md"

    def rank(self, priorities: tuple[str, ...] | None = None) -> tuple[int, int, str, str]:
        if priorities is None:
            priorities = _collection_priorities(os.getenv("CANONICAL_COLLECTION_PRIORITY", "Codici"))
        collection = self.collection.casefold()
        if collection in _GAP_FILLER_COLLECTIONS:
            primary_rank = len(priorities) + 1
        else:
            primary_rank = next(
                (index for index, name in enumerate(priorities) if name in collection),
                len(priorities),
            )
        return (
            _FORMAT_RANK.get(self.source_format, 9),
            primary_rank,
            collection,
            (self.source or self.xml_path.as_posix()).casefold(),
        )


@dataclass
class ConversionError:
    source: str
    message: str
    collection: str = "*"
    metric: str = "conversion_error"


@dataclass
class ConversionReport:
    xml_received: int = 0
    converted: int = 0
    skipped: int = 0
    articles: int = 0
    internal_links: int = 0
    external_links: int = 0
    unresolved_links: int = 0
    urns: int = 0
    editorial_codes: int = 0
    duplicates: int = 0
    errors: list[ConversionError] = field(default_factory=list)
    unsupported_tags: set[str] = field(default_factory=set)
    hashes: dict[str, str] = field(default_factory=dict)
    document_articles: dict[str, int] = field(default_factory=dict)
    document_urns: dict[str, str] = field(default_factory=dict)
    document_links: dict[str, tuple[int, int, int]] = field(default_factory=dict)
    verified_internal_link_drops: dict[str, int] = field(default_factory=dict)
    document_anchors: dict[str, list[str]] = field(default_factory=dict)
    article_intervals: dict[str, list[dict[str, str | None]]] = field(default_factory=dict)
    collections: dict[str, dict[str, int]] = field(default_factory=dict)

    def increment(self, collection: str, metric: str, amount: int = 1) -> None:
        counts = self.collections.setdefault(collection, {})
        counts[metric] = counts.get(metric, 0) + amount

    def to_dict(self) -> dict:
        value = asdict(self)
        value["unsupported_tags"] = sorted(self.unsupported_tags)
        return value


def _read_xml(path: Path) -> str:
    raw = path.read_bytes()
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("utf-8", errors="replace")


def _strip_illegal_xml10_bytes(xml_bytes: bytes) -> bytes:
    """Remove trailing NUL padding and all XML 1.0 illegal control bytes in C."""
    if xml_bytes.endswith(b"\x00"):
        first_nul = xml_bytes.find(b"\x00")
        if first_nul != -1 and xml_bytes.count(b"\x00", first_nul) == len(xml_bytes) - first_nul:
            xml_bytes = xml_bytes[:first_nul]
    return xml_bytes.translate(None, _ILLEGAL_XML10_BYTES)


def _source_xml_bytes(raw: bytes) -> bytes:
    if raw.startswith(b"<") or raw.lstrip().startswith(b"<"):
        return _strip_illegal_xml10_bytes(raw)
    content = raw.decode("utf-8", errors="replace")
    xml_bytes = raw
    if not content.lstrip().startswith("<"):
        try:
            decoded = base64.b64decode(content, validate=True)
        except (ValueError, binascii.Error) as exc:
            if len(raw) == _UPSTREAM_TRUNCATION_SIZE:
                raise ValueError(UPSTREAM_TRUNCATION_ERROR) from exc
            raise ValueError("payload is not XML") from exc
        prefix = decoded.lstrip().lower()
        if prefix.startswith((b"<html", b"<!doctype html")):
            raise ValueError("base64-wrapped HTML, not AKN XML")
        try:
            decoded.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("base64 payload is not UTF-8 XML") from exc
        xml_bytes = decoded
    return _strip_illegal_xml10_bytes(xml_bytes)


def _source_xml_text(raw: bytes) -> str:
    return _source_xml_bytes(raw).decode("utf-8", errors="replace")


def discover_candidate(
    collection: str,
    source_format: str,
    source: str,
    raw: bytes,
    report: ConversionReport,
) -> Candidate | None:
    """Parse one XML candidate without materializing its collection on disk."""
    report.xml_received += 1
    report.increment(collection, "xml_received")
    try:
        xml_bytes = _source_xml_bytes(raw)
        content = xml_bytes.decode("utf-8", errors="replace")
        try:
            xml_root = parse_akn_xml(content)
        except ET.ParseError:
            if len(raw) == _UPSTREAM_TRUNCATION_SIZE:
                raise ValueError(UPSTREAM_TRUNCATION_ERROR) from None
            raise
        if xml_root.tag != f"{{{AKN_NS}}}akomaNtoso":
            raise ValueError("XML root is not Akoma Ntoso")
        metadata = extract_frontmatter(xml_root, source_format)
        if not metadata.urn:
            raise ValueError("missing URN")
        if not metadata.codice_redazionale:
            raise ValueError("missing codice_redazionale")
        article_count = count_akn_articles(xml_root)
        return Candidate(
            Path(source), collection, source_format, metadata, content, article_count, source,
            xml_sha256=hashlib.sha256(xml_bytes).hexdigest(),
        )
    except Exception as exc:
        report.skipped += 1
        report.increment(collection, "skipped")
        report.errors.append(ConversionError(source, str(exc), collection, "invalid_xml"))
        return None


def discover_candidates(
    collection_dirs: list[tuple[str, str, Path]], report: ConversionReport
) -> list[Candidate]:
    """Parse metadata for every XML without rendering or mutating an index."""
    candidates: list[Candidate] = []
    for collection, source_format, root in sorted(collection_dirs):
        for path in sorted(root.rglob("*.xml"), key=lambda p: p.as_posix().casefold()):
            candidate = discover_candidate(
                collection, source_format, str(path), path.read_bytes(), report
            )
            if candidate:
                candidates.append(candidate)
    return candidates


def select_canonical(candidates: list[Candidate], report: ConversionReport,
                     existing_paths: dict[str, str] | None = None) -> list[Candidate]:
    by_urn: dict[str, list[Candidate]] = {}
    for candidate in candidates:
        urn = candidate.metadata.urn or ""
        by_urn.setdefault(urn, []).append(candidate)
    priorities = _collection_priorities(os.getenv("CANONICAL_COLLECTION_PRIORITY", "Codici"))
    report.duplicates = sum(max(0, len(group) - 1) for group in by_urn.values())
    chosen = [
        group[0] if len(group) == 1 else min(group, key=lambda c: c.rank(priorities))
        for _, group in sorted(by_urn.items())
    ]

    by_code: dict[str, list[Candidate]] = {}
    for candidate in chosen:
        by_code.setdefault(candidate.metadata.codice_redazionale or "", []).append(candidate)
    collisions = {code for code, group in by_code.items() if len(group) > 1}
    selected = [
        replace(
            candidate,
            path_suffix=f"-{hashlib.sha256((candidate.metadata.urn or '').encode()).hexdigest()[:12]}",
        )
        if (candidate.metadata.codice_redazionale or "") in collisions else candidate
        for candidate in chosen
    ]
    if existing_paths:
        occupied = set(existing_paths.values())

        def _preserve_existing_suffix(c: Candidate) -> Candidate:
            urn = c.metadata.urn or ""
            code = c.metadata.codice_redazionale or ""
            existing = existing_paths.get(urn)
            if existing is not None:
                stem = Path(existing).stem
                if stem.startswith(code):
                    return replace(c, path_suffix=stem[len(code):])
            return c

        selected = [_preserve_existing_suffix(c) for c in selected]
        if len({c.repo_path for c in selected}) != len(selected):
            raise ValueError("canonical paths collide with published paths")
        if any(c.repo_path in occupied and existing_paths.get(c.metadata.urn or "") != c.repo_path
               for c in selected):
            raise ValueError("canonical path already belongs to another act")
    return selected


@dataclass(slots=True)
class _RenderOutcome:
    repo_path: str
    collection: str
    source: str
    converted: bool = False
    articles: int = 0
    internal_links: int = 0
    external_links: int = 0
    unresolved_links: int = 0
    unsupported_tags: tuple[str, ...] = ()
    sha256: str = ""
    has_urn: bool = False
    has_editorial_code: bool = False
    urn: str = ""
    codice_redazionale: str = ""
    source_format: str = ""
    xml_sha256: str = ""
    external_keys: tuple[str, ...] | None = None
    internal_targets: tuple[str, ...] | None = None
    error: ConversionError | None = None


@dataclass(frozen=True, slots=True)
class _CachedRenderEntry:
    xml_sha256: str
    source_format: str
    urn: str
    codice_redazionale: str
    md_sha256: str
    articles: int
    internal_links: int
    external_links: int
    unresolved_links: int
    unsupported_tags: tuple[str, ...]
    external_keys: tuple[str, ...] | None
    internal_targets: tuple[str, ...] | None = None


_RENDER_CREATED_DIRS: set[Path] = set()


def _ensure_parent_dir(target: Path) -> None:
    parent = target.parent
    if parent not in _RENDER_CREATED_DIRS:
        parent.mkdir(parents=True, exist_ok=True)
        _RENDER_CREATED_DIRS.add(parent)


def _extract_external_keys(markdown: str, external_links: int) -> tuple[str, ...] | None:
    """Return all urn_index keys whose addition could upgrade an external link in markdown."""
    if external_links == 0:
        return ()
    matched = _EXTERNAL_NORMATTIVA_LINK.findall(markdown)
    if len(matched) != external_links or markdown.count(_NORMATTIVA_LINK_PREFIX) != external_links:
        return None
    from .refs import URN_ALIAS_PREFIX

    keys: set[str] = set()
    for lookup_urn in matched:
        keys.add(lookup_urn)
        tail = lookup_urn.rsplit(":", 1)[-1]
        keys.add(f"{URN_ALIAS_PREFIX}{tail}")
    return tuple(sorted(keys))


def _extract_internal_targets(
    markdown: str, repo_path: str, internal_links: int,
) -> tuple[str, ...] | None:
    """Return normalized repo_paths of internal links so cache invalidation is selective."""
    if internal_links == 0:
        return ()
    matched = _INTERNAL_MD_LINK.findall(markdown)
    if len(matched) != internal_links:
        return None
    source_dir = posixpath.dirname(repo_path)
    targets = {
        posixpath.normpath(posixpath.join(source_dir, rel)) if source_dir else posixpath.normpath(rel)
        for rel in matched
    }
    return tuple(sorted(targets))


@lru_cache(maxsize=1)
def _renderer_fingerprint() -> str:
    """Fingerprint renderer source modules so any converter/AKN/ref edit invalidates the cache."""
    digest = hashlib.sha256(f"render-cache-v{_RENDER_CACHE_SCHEMA_VERSION}\0".encode("ascii"))
    package_dir = Path(__file__).parent
    for name in ("akn.py", "refs.py", "converter.py"):
        digest.update(name.encode("ascii") + b"\0")
        digest.update((package_dir / name).read_bytes())
    return digest.hexdigest()


def _load_render_cache(
    cache_path: Path, current_urn_index: dict[str, str],
) -> tuple[dict[str, _CachedRenderEntry], set[str], set[str]]:
    if not cache_path.is_file():
        return {}, set(), set()
    try:
        with closing(sqlite3.connect(cache_path)) as db:
            meta = dict(db.execute("SELECT key, value FROM meta"))
            if meta.get("renderer_fp") != _renderer_fingerprint():
                return {}, set(), set()
            encoded_index = meta.get("urn_index_zlib")
            if not encoded_index:
                return {}, set(), set()
            prev_urn_index = json.loads(
                zlib.decompress(base64.b64decode(encoded_index.encode("ascii"))).decode("utf-8")
            )
            if not isinstance(prev_urn_index, dict):
                return {}, set(), set()
            moved_or_removed_paths = {
                value for key, value in prev_urn_index.items()
                if current_urn_index.get(key) != value
            }
            added_keys = current_urn_index.keys() - prev_urn_index.keys()
            columns = {row[1] for row in db.execute("PRAGMA table_info(entries)")}
            has_internal = "internal_targets" in columns
            select_internal = ", internal_targets" if has_internal else ""
            entries: dict[str, _CachedRenderEntry] = {}
            for row in db.execute(
                f"""
                SELECT repo_path, xml_sha256, source_format, urn, codice_redazionale, md_sha256,
                       articles, internal_links, external_links, unresolved_links,
                       unsupported_tags, external_keys{select_internal}
                FROM entries
                """
            ):
                tags = () if not row[10] or row[10] == "[]" else tuple(json.loads(row[10]))
                ext_keys = (
                    None if row[11] is None
                    else () if row[11] == "[]"
                    else tuple(json.loads(row[11]))
                )
                int_targets = (
                    None if not has_internal or row[12] is None
                    else () if row[12] == "[]"
                    else tuple(json.loads(row[12]))
                )
                entries[row[0]] = _CachedRenderEntry(
                    xml_sha256=row[1],
                    source_format=row[2],
                    urn=row[3],
                    codice_redazionale=row[4],
                    md_sha256=row[5],
                    articles=row[6],
                    internal_links=row[7],
                    external_links=row[8],
                    unresolved_links=row[9],
                    unsupported_tags=tags,
                    external_keys=ext_keys,
                    internal_targets=int_targets,
                )
            return entries, moved_or_removed_paths, added_keys
    except (OSError, sqlite3.Error, ValueError, TypeError, zlib.error):
        logger.warning("Ignoring invalid render cache %s", cache_path)
        return {}, set(), set()


def _save_render_cache(
    cache_path: Path,
    urn_index: dict[str, str],
    active_paths: set[str],
    updated_outcomes: list[_RenderOutcome],
) -> None:
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        encoded_index = base64.b64encode(
            zlib.compress(
                json.dumps(urn_index, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
                level=1,
            )
        ).decode("ascii")
        with closing(sqlite3.connect(cache_path)) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS entries (
                    repo_path TEXT PRIMARY KEY,
                    xml_sha256 TEXT NOT NULL,
                    source_format TEXT NOT NULL,
                    urn TEXT NOT NULL,
                    codice_redazionale TEXT NOT NULL,
                    md_sha256 TEXT NOT NULL,
                    articles INTEGER NOT NULL,
                    internal_links INTEGER NOT NULL,
                    external_links INTEGER NOT NULL,
                    unresolved_links INTEGER NOT NULL,
                    unsupported_tags TEXT NOT NULL,
                    external_keys TEXT,
                    internal_targets TEXT
                );
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(entries)")}
            if "internal_targets" not in columns:
                db.execute("ALTER TABLE entries ADD COLUMN internal_targets TEXT")
            with db:
                existing_paths = {row[0] for row in db.execute("SELECT repo_path FROM entries")}
                stale_paths = existing_paths - active_paths
                if stale_paths:
                    db.executemany(
                        "DELETE FROM entries WHERE repo_path = ?",
                        ((path,) for path in stale_paths),
                    )
                rows = [
                    (
                        outcome.repo_path,
                        outcome.xml_sha256,
                        outcome.source_format,
                        outcome.urn,
                        outcome.codice_redazionale,
                        outcome.sha256,
                        outcome.articles,
                        outcome.internal_links,
                        outcome.external_links,
                        outcome.unresolved_links,
                        json.dumps(list(outcome.unsupported_tags), ensure_ascii=False),
                        None if outcome.external_keys is None else json.dumps(
                            list(outcome.external_keys), ensure_ascii=False
                        ),
                        None if outcome.internal_targets is None else json.dumps(
                            list(outcome.internal_targets), ensure_ascii=False
                        ),
                    )
                    for outcome in updated_outcomes
                    if outcome.converted and outcome.xml_sha256
                ]
                if rows:
                    db.executemany(
                        """
                        INSERT OR REPLACE INTO entries (
                            repo_path, xml_sha256, source_format, urn, codice_redazionale,
                            md_sha256, articles, internal_links, external_links,
                            unresolved_links, unsupported_tags, external_keys, internal_targets
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                        """,
                        rows,
                    )
                db.executemany(
                    "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                    [
                        ("renderer_fp", _renderer_fingerprint()),
                        ("urn_index_zlib", encoded_index),
                    ],
                )
    except (OSError, sqlite3.Error) as exc:
        logger.warning("Cannot persist render cache %s: %s", cache_path, exc)


def _try_reuse_cached_render(
    candidate: Candidate,
    entry: _CachedRenderEntry | None,
    reuse_source: Path,
    output: Path,
    moved_or_removed_paths: set[str],
    added_keys: set[str],
) -> _RenderOutcome | None:
    if entry is None or not candidate.xml_sha256:
        return None
    if (
        entry.xml_sha256 != candidate.xml_sha256
        or entry.source_format != candidate.source_format
        or entry.urn != (candidate.metadata.urn or "")
        or entry.codice_redazionale != (candidate.metadata.codice_redazionale or "")
    ):
        return None
    if moved_or_removed_paths:
        if entry.unresolved_links > 0:
            return None
        if entry.internal_links > 0 and (
            entry.internal_targets is None
            or not moved_or_removed_paths.isdisjoint(entry.internal_targets)
        ):
            return None
    if added_keys:
        if entry.unresolved_links > 0:
            return None
        if entry.external_links > 0:
            if entry.external_keys is None or not added_keys.isdisjoint(entry.external_keys):
                return None
    source_file = reuse_source / candidate.repo_path
    if not source_file.is_file():
        return None
    try:
        with source_file.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
    except OSError:
        return None
    if digest != entry.md_sha256:
        return None
    target = output / candidate.repo_path
    _ensure_parent_dir(target)
    if source_file.resolve() != target.resolve():
        if target.exists() or target.is_symlink():
            target.unlink()
        try:
            os.link(source_file, target)
        except OSError:
            shutil.copy2(source_file, target)
    return _RenderOutcome(
        repo_path=candidate.repo_path,
        collection=candidate.collection,
        source=str(candidate.xml_path),
        converted=True,
        articles=entry.articles,
        internal_links=entry.internal_links,
        external_links=entry.external_links,
        unresolved_links=entry.unresolved_links,
        unsupported_tags=entry.unsupported_tags,
        sha256=entry.md_sha256,
        has_urn=bool(entry.urn),
        has_editorial_code=bool(entry.codice_redazionale),
        urn=entry.urn,
        codice_redazionale=entry.codice_redazionale,
        source_format=entry.source_format,
        xml_sha256=entry.xml_sha256,
        external_keys=entry.external_keys,
        internal_targets=entry.internal_targets,
    )


def _render_to_outcome(
    candidate: Candidate, content: str, urn_index: dict[str, str], output_dir: str
) -> _RenderOutcome:
    outcome = _RenderOutcome(
        repo_path=candidate.repo_path,
        collection=candidate.collection,
        source=str(candidate.xml_path),
        source_format=candidate.source_format,
        xml_sha256=candidate.xml_sha256,
    )
    try:
        fm, markdown, stats = akn_xml_to_markdown(
            content, urn_index, candidate.repo_path, candidate.source_format
        )
        if (
            fm.urn != candidate.metadata.urn
            or fm.codice_redazionale != candidate.metadata.codice_redazionale
        ):
            raise ValueError(f"rendered identity differs from discovery for {candidate.source}")
        if not markdown.partition("---\n")[2].strip("-\n "):
            raise ValueError("empty rendered document")
        encoded = markdown.encode("utf-8")
        target = Path(output_dir) / candidate.repo_path
        _ensure_parent_dir(target)
        target.write_bytes(encoded)
        outcome.converted = True
        outcome.articles = stats.articles
        outcome.internal_links = stats.internal_links
        outcome.external_links = stats.external_links
        outcome.unresolved_links = stats.unresolved_links
        outcome.unsupported_tags = tuple(stats.unsupported_tags or ())
        outcome.sha256 = hashlib.sha256(encoded).hexdigest()
        outcome.has_urn = bool(fm.urn)
        outcome.has_editorial_code = bool(fm.codice_redazionale)
        outcome.urn = fm.urn or ""
        outcome.codice_redazionale = fm.codice_redazionale or ""
        outcome.external_keys = _extract_external_keys(markdown, stats.external_links)
        outcome.internal_targets = _extract_internal_targets(
            markdown, candidate.repo_path, stats.internal_links
        )
    except Exception as exc:
        outcome.error = ConversionError(
            str(candidate.xml_path), str(exc), candidate.collection, "render_error"
        )
    return outcome


def _apply_outcome(report: ConversionReport, outcome: _RenderOutcome) -> None:
    if outcome.error is not None:
        report.skipped += 1
        report.increment(outcome.collection, "skipped")
        report.errors.append(outcome.error)
        return
    report.converted += 1
    report.increment(outcome.collection, "converted")
    report.articles += outcome.articles
    report.increment(outcome.collection, "articles", outcome.articles)
    report.internal_links += outcome.internal_links
    report.external_links += outcome.external_links
    report.unresolved_links += outcome.unresolved_links
    report.unsupported_tags.update(outcome.unsupported_tags)
    report.hashes[outcome.repo_path] = outcome.sha256
    report.document_articles[outcome.repo_path] = outcome.articles
    report.document_urns[outcome.repo_path] = outcome.urn
    report.document_links[outcome.repo_path] = (
        outcome.internal_links, outcome.external_links, outcome.unresolved_links
    )
    report.urns += outcome.has_urn
    report.editorial_codes += outcome.has_editorial_code


_RENDER_ARCHIVE: ZipFile | None = None
_RENDER_ARCHIVE_NAME: str | None = None
_RENDER_ARCHIVE_ROOT = Path()
_RENDER_OUTPUT = ""
_RENDER_URN_INDEX: dict[str, str] = {}
_RENDER_POOL_LOCK = Lock()


def _init_render_worker(root: Path, output: str, urn_index: dict[str, str] | None) -> None:
    global _RENDER_ARCHIVE_ROOT, _RENDER_OUTPUT, _RENDER_URN_INDEX
    _RENDER_ARCHIVE_ROOT = root
    _RENDER_OUTPUT = output
    _RENDER_CREATED_DIRS.clear()
    if urn_index is not None:
        _RENDER_URN_INDEX = urn_index


def _render_archive_member(candidate: Candidate) -> _RenderOutcome:
    global _RENDER_ARCHIVE, _RENDER_ARCHIVE_NAME
    if candidate.archive_name is None or candidate.member_name is None:
        raise RuntimeError(f"missing ZIP member reference for {candidate.source}")
    if _RENDER_ARCHIVE is None or _RENDER_ARCHIVE_NAME != candidate.archive_name:
        if _RENDER_ARCHIVE is not None:
            _RENDER_ARCHIVE.close()
        _RENDER_ARCHIVE = ZipFile(_RENDER_ARCHIVE_ROOT / candidate.archive_name)
        _RENDER_ARCHIVE_NAME = candidate.archive_name
    content = _source_xml_text(_RENDER_ARCHIVE.read(candidate.member_name))
    return _render_to_outcome(candidate, content, _RENDER_URN_INDEX, _RENDER_OUTPUT)


RENDER_POOL_MIN_MEMBERS = 512


def _add_date_number_aliases(urn_index: dict[str, str]) -> None:
    """Register the invariant date;number tail of every act so alias URN forms resolve."""
    from .refs import URN_ALIAS_PREFIX

    if constitution := urn_index.get("urn:nir:stato:costituzione"):
        for suffix in ("const", "costituzione", ""):
            urn_index.setdefault(f"urn:nir:stato:costituzione:1947-12-27;{suffix}", constitution)

    tails: dict[str, set[str]] = {}
    for urn, path in urn_index.items():
        tail = urn.rsplit(":", 1)[-1]
        if ";" in tail:
            tails.setdefault(tail, set()).add(path)
    for tail, paths in tails.items():
        if len(paths) != 1:
            continue
        alias = f"{URN_ALIAS_PREFIX}{tail}"
        urn_index.setdefault(alias, next(iter(paths)))
    # forme con sola annata (es. legge:1988;400 per legge:1988-08-23;400), se non ambigue
    coarse: dict[str, set[str]] = {}
    for tail, paths in tails.items():
        if len(paths) != 1 or "-" not in tail:
            continue
        year, number = tail.split(";", 1)
        coarse.setdefault(f"{year.split('-')[0]};{number}", set()).update(paths)
    for tail, paths in coarse.items():
        if len(paths) != 1:
            continue
        alias = f"{URN_ALIAS_PREFIX}{tail}"
        urn_index.setdefault(alias, next(iter(paths)))


def render_candidates(
    candidates: list[Candidate],
    output: Path,
    report: ConversionReport,
    archive_root: Path | None = None,
    carried_index: dict[str, str] | None = None,
    *,
    reuse_source: Path | None = None,
    render_cache_path: Path | None = None,
    deadline_monotonic: float | None = None,
) -> dict[str, str]:
    render_started = time.perf_counter()
    cache_load_seconds = 0.0
    cache_reuse_seconds = 0.0
    local_render_seconds = 0.0
    pool_render_seconds = 0.0
    cache_save_seconds = 0.0

    urn_index = {candidate.metadata.urn or "": candidate.repo_path for candidate in candidates}
    urn_index.update(carried_index or {})
    _add_date_number_aliases(urn_index)
    output.mkdir(parents=True, exist_ok=True)
    _RENDER_CREATED_DIRS.clear()

    cached_entries: dict[str, _CachedRenderEntry] = {}
    moved_or_removed: set[str] = set()
    added_keys: set[str] = set()
    if reuse_source is not None and render_cache_path is not None:
        t0 = time.perf_counter()
        cached_entries, moved_or_removed, added_keys = _load_render_cache(
            render_cache_path, urn_index
        )
        cache_load_seconds = time.perf_counter() - t0

    reused_count = 0
    fresh_outcomes: list[_RenderOutcome] = []

    def check_deadline() -> None:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("render")

    def apply_and_record(outcome: _RenderOutcome) -> None:
        _apply_outcome(report, outcome)
        if render_cache_path is not None and outcome.converted and outcome.xml_sha256:
            fresh_outcomes.append(outcome)

    def render(candidate: Candidate, content: str) -> None:
        apply_and_record(_render_to_outcome(candidate, content, urn_index, str(output)))

    local_candidates: list[Candidate] = []
    archive_candidates: dict[str, list[Candidate]] = {}
    ordered_candidates = sorted(candidates, key=lambda c: c.repo_path)
    reuse_started = time.perf_counter()
    if reuse_source is not None and cached_entries and len(ordered_candidates) >= 256:
        from itertools import batched

        # Pre-create parent directories on the main thread before parallel cache reuse.
        for candidate in ordered_candidates:
            _ensure_parent_dir(output / candidate.repo_path)
        reuse_workers = min(4, max(1, os.cpu_count() or 1))
        with ThreadPoolExecutor(max_workers=reuse_workers) as reuse_pool:
            def _reuse_one(cand: Candidate) -> tuple[Candidate, _RenderOutcome | None]:
                return cand, _try_reuse_cached_render(
                    cand,
                    cached_entries.get(cand.repo_path),
                    reuse_source,
                    output,
                    moved_or_removed,
                    added_keys,
                )

            for reuse_batch in batched(ordered_candidates, 512):
                check_deadline()
                for candidate, reused in reuse_pool.map(_reuse_one, reuse_batch):
                    if reused is not None:
                        _apply_outcome(report, reused)
                        reused_count += 1
                    elif candidate.archive_name is None:
                        local_candidates.append(candidate)
                    else:
                        archive_candidates.setdefault(candidate.archive_name, []).append(candidate)
    else:
        for index, candidate in enumerate(ordered_candidates):
            if index % 512 == 0:
                check_deadline()
            if reuse_source is not None and cached_entries:
                reused = _try_reuse_cached_render(
                    candidate,
                    cached_entries.get(candidate.repo_path),
                    reuse_source,
                    output,
                    moved_or_removed,
                    added_keys,
                )
                if reused is not None:
                    _apply_outcome(report, reused)
                    reused_count += 1
                    continue
            if candidate.archive_name is None:
                local_candidates.append(candidate)
            else:
                archive_candidates.setdefault(candidate.archive_name, []).append(candidate)

    cache_reuse_seconds = time.perf_counter() - reuse_started
    if reused_count:
        logger.info(
            "Render cache reused %d/%d unchanged documents (%d to render)",
            reused_count, len(candidates), len(candidates) - reused_count,
        )

    local_started = time.perf_counter()
    for index, candidate in enumerate(local_candidates):
        if index % 256 == 0:
            check_deadline()
        if candidate.content is not None:
            render(candidate, candidate.content)
        else:
            render(candidate, _read_xml(candidate.xml_path))
    local_render_seconds = time.perf_counter() - local_started

    pool_started = time.perf_counter()
    global _RENDER_URN_INDEX
    with ExitStack() as stack:
        pool = None
        render_batch_size = max(WORKER_PROCESSES * 256, 1024)
        for archive_name, grouped in sorted(archive_candidates.items()):
            check_deadline()
            if archive_root is None:
                raise RuntimeError(f"archive root is required for {archive_name}")
            if len(grouped) < RENDER_POOL_MIN_MEMBERS:
                with ZipFile(archive_root / archive_name) as archive:
                    for index, candidate in enumerate(grouped):
                        if index % 256 == 0:
                            check_deadline()
                        if candidate.member_name is None:
                            raise RuntimeError(f"missing ZIP member reference for {candidate.source}")
                        render(candidate, _source_xml_text(archive.read(candidate.member_name)))
                continue
            if pool is None:
                context = worker_mp_context(allow_fork=True)
                fork = context.get_start_method() == "fork"
                if fork:
                    stack.enter_context(_RENDER_POOL_LOCK)
                    _RENDER_URN_INDEX = urn_index

                    def clear_inherited_index() -> None:
                        global _RENDER_URN_INDEX
                        _RENDER_URN_INDEX = {}

                    stack.callback(clear_inherited_index)
                pool = stack.enter_context(ProcessPoolExecutor(
                    max_workers=WORKER_PROCESSES,
                    mp_context=context,
                    initializer=_init_render_worker,
                    initargs=(archive_root, str(output), None if fork else urn_index),
                ))
            if deadline_monotonic is None:
                for outcome in pool.map(_render_archive_member, grouped, chunksize=64):
                    apply_and_record(outcome)
            else:
                for offset in range(0, len(grouped), render_batch_size):
                    check_deadline()
                    batch = grouped[offset:offset + render_batch_size]
                    for outcome in pool.map(_render_archive_member, batch, chunksize=64):
                        apply_and_record(outcome)

    pool_render_seconds = time.perf_counter() - pool_started
    if render_cache_path is not None:
        t0 = time.perf_counter()
        _save_render_cache(
            render_cache_path,
            urn_index,
            {candidate.repo_path for candidate in candidates if candidate.repo_path in report.hashes},
            fresh_outcomes,
        )
        cache_save_seconds = time.perf_counter() - t0
    logger.info(
        "Render timings total=%.2fs reused=%d rendered=%d cache_load=%.2fs "
        "cache_reuse=%.2fs local=%.2fs pool=%.2fs cache_save=%.2fs",
        time.perf_counter() - render_started,
        reused_count,
        len(candidates) - reused_count,
        cache_load_seconds,
        cache_reuse_seconds,
        local_render_seconds,
        pool_render_seconds,
        cache_save_seconds,
    )
    return urn_index


def convert_akn_dir_to_md(src_dir: str, md_dir: str, urn_index: dict[str, str],
                          collection_name: str) -> int:
    """Compatibility wrapper; new callers should use the explicit two-pass API."""
    report = ConversionReport()
    candidates = discover_candidates([(collection_name, "V", Path(src_dir))], report)
    chosen = select_canonical(candidates, report)
    render_candidates(chosen, Path(md_dir), report)
    urn_index.update({c.metadata.urn or "": c.repo_path for c in chosen})
    if report.errors:
        raise RuntimeError("; ".join(error.message for error in report.errors))
    return report.converted

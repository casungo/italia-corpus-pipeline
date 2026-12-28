"""Build an isolated Git history from Normattiva's Codici archives."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import subprocess
import tempfile
import time as time_mod
import xml.etree.ElementTree as ET
import zlib
from collections import Counter
from collections.abc import Callable, Iterable, Set
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import date, datetime, time
from functools import lru_cache, partial
from itertools import batched, chain, groupby
from pathlib import Path
from urllib.parse import urlencode
from zipfile import BadZipFile, ZipFile

import requests
import zstandard

from .akn import AKN_NS, body_to_markdown, extract_frontmatter, format_frontmatter, parse_akn_xml
from .config import logger
from .converter import (
    SnapshotDeadlineReached,
    _add_date_number_aliases,
    _source_xml_text,
    worker_mp_context,
)
from .history_review import (
    CURRENT_EXCEPTIONS,
    INVENTORY_EXCEPTIONS,
    PENAL_MEMBER_SHA256,
    navigation_headings,
    review_penal,
    reviewed_exception,
)
from .law_history import ROME, _publication
from .refs import RefContext
from .snapshot import QualityGateError, safe_zip_members, sha256_file

START = date(1970, 1, 1)
TRUNCATED_XML_SIZE = 1024 * 1024
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_ZSTD_COMPRESSOR = zstandard.ZstdCompressor(level=3)
_ZSTD_DECOMPRESSOR = zstandard.ZstdDecompressor()
MEMBER = re.compile(
    r"(\d{4}-\d{2}-\d{2})_([A-Z0-9]+)_(?:ORIGINALE|VIGENZA_(\d{4}-\d{2}-\d{2}))_V\d+\.xml"
)


def compress_markdown_blob(data: bytes) -> bytes:
    """Compress Markdown bytes with zstd for content-addressed history storage."""
    return _ZSTD_COMPRESSOR.compress(data)


def decompress_markdown_blob(blob: bytes) -> bytes:
    """Decompress either a zstd or legacy zlib Markdown blob from history.sqlite."""
    if blob[:4] == _ZSTD_MAGIC:
        return _ZSTD_DECOMPRESSOR.decompress(blob)
    return zlib.decompress(blob)


def has_markdown_blobs_table(db: sqlite3.Connection) -> bool:
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='markdown_blobs'"
        ).fetchone()
        is not None
    )


def read_version_blob(db: sqlite3.Connection, rowid: int) -> bytes:
    """Return the compressed Markdown blob for a versions rowid (inline or deduplicated)."""
    if has_markdown_blobs_table(db):
        row = db.execute(
            "SELECT COALESCE(v.markdown, b.data) FROM versions v "
            "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
            "WHERE v.rowid=?",
            (rowid,),
        ).fetchone()
    else:
        row = db.execute("SELECT markdown FROM versions WHERE rowid=?", (rowid,)).fetchone()
    if row is None or row[0] is None:
        raise QualityGateError(f"Invalid cached Markdown: row {rowid}")
    return row[0]


def read_version_markdown(db: sqlite3.Connection, rowid: int) -> bytes:
    """Return the decompressed UTF-8 Markdown bytes for a versions rowid."""
    return decompress_markdown_blob(read_version_blob(db, rowid))


def _identity(name: str) -> tuple[str, str, str | None]:
    match = MEMBER.fullmatch(Path(name).name)
    if not match:
        raise QualityGateError(f"Unrecognized Normattiva member: {name}")
    publication, code, version = match.groups()
    published = date.fromisoformat(publication)
    if version and date.fromisoformat(version) < published and published >= START:
        raise QualityGateError(f"Version precedes publication: {name}")
    return publication, code, version


def _members(archive: ZipFile) -> list[str]:
    names = [entry.filename for entry in safe_zip_members(archive)]
    if not names or len(set(names)) != len(names):
        raise QualityGateError("Empty archive or duplicate ZIP member")
    return sorted(names)


ActKey = tuple[str, str, str]  # URN, codice redazionale, data di pubblicazione
Stems = dict[ActKey, str]
CAPO_HEADING = re.compile(r"^## - — (Capo [IVXLCDM]+) ", re.M)
ENVELOPE_LINES = 25  # Fac-simile envelope lines allowed beyond the initial text.
ENVELOPE_SHARE = 0.05  # ... or this share of the initial-text lines, whichever is larger.
GLUE_RUN = 8  # Re-aligned fragments may insert runs of at most this size...
GLUE_CHARS = 500  # ... up to this many glued characters in the middle of the text.
MARGIN_CHARS = 4000  # The envelope may add this many characters at the text edges.
GRAPHIC_MARKER = "INFORMATOGRAFICO"  # "in formato grafico", unspaced and uppercased.
DECORATIVE_LINE = re.compile(r"[-<>]+")  # Lines made of dashes and arrows only.
BORDER_CHARS = "=+-|" + "".join(chr(cp) for cp in range(0x2500, 0x25A0))  # Table borders.


def _stems(acts: set[ActKey]) -> Stems:
    """Disambiguate shared editorial codes without conflating acts sharing a URN."""
    counts = Counter(code for _, code, _ in acts)
    pairs = Counter((urn, code) for urn, code, _ in acts)
    result = {}
    for identity in acts:
        urn, code, publication = identity
        stem = code
        if counts[code] > 1:
            stem += "-" + hashlib.sha256(urn.encode()).hexdigest()[:12]
        if pairs[urn, code] > 1:
            stem += "-" + publication
        result[identity] = stem
    return result


def _identities(path: Path) -> Stems:
    identities: set[ActKey] = set()
    with ZipFile(path) as archive:
        for name in _members(archive):
            publication, code, _ = _identity(name)
            root = parse_akn_xml(_source_xml_text(archive.read(name)))
            fm = extract_frontmatter(root)
            if not fm.urn or fm.codice_redazionale != code or (fm.urn, code, publication) in identities:
                raise QualityGateError(f"Ambiguous current identity: {name}")
            identities.add((fm.urn, code, publication))
    return _stems(identities)


@lru_cache(maxsize=1)
def _worker_archive(path: Path) -> ZipFile:
    # Each worker reads one immutable ZIP at a time.
    return ZipFile(path)


@lru_cache(maxsize=1)
def _multiversion_archive(path: Path) -> ZipFile:
    # Keep the current O/V archive open while looking up oversized acts.
    return ZipFile(path)


def _recover_wrapped_xml(
    path: Path, name: str, version: str | None, raw: bytes,
) -> bytes | None:
    archive = _multiversion_archive(path)
    candidate = name
    if version:
        prefix = name.rsplit("_VIGENZA_", 1)[0] + "_"
        dated = (
            (_identity(member)[2] or "", member)
            for member in archive.namelist()
            if member.startswith(prefix) and MEMBER.fullmatch(Path(member).name)
        )
        candidate = max((item for item in dated if item[0] <= version), default=("", ""))[1]
    try:
        info = archive.getinfo(candidate)
    except KeyError:
        return None
    if info.file_size <= len(raw):
        return None
    # Some O/V exports wrap at 1 MiB. Verify the entire surviving circular
    # buffer against the same act in the multiversion archive.
    full = archive.read(info)
    offset = len(full) % len(raw)
    return full if full[-len(raw):] == raw[offset:] + raw[:offset] else None


def _recover_truncated_xml(
    archive_key: str,
    name: str,
    version_date: str,
    recovery_dir: Path,
) -> bytes:
    recovery_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(f"{archive_key}:{name}".encode()).hexdigest()
    cached = recovery_dir / f"{digest}.xml"
    if cached.is_file():
        return cached.read_bytes()
    import requests
    from .normattiva_pipeline import _fetch_direct_akn

    with requests.Session() as session:
        fetched = _fetch_direct_akn(session, name, version_date)
    try:
        parse_akn_xml(_source_xml_text(fetched))
    except (ET.ParseError, ValueError) as exc:
        raise QualityGateError(f"Invalid Normattiva recovery XML for {name}: {exc}") from exc
    tmp = cached.with_suffix(".partial")
    tmp.write_bytes(fetched)
    tmp.replace(cached)
    return fetched


_WORKER_INDEX_CACHE: tuple[Stems, dict[str, str]] | None = None


def _identities_urn_index(identities: Stems) -> dict[str, str]:
    global _WORKER_INDEX_CACHE
    if _WORKER_INDEX_CACHE is not None and _WORKER_INDEX_CACHE[0] == identities:
        return _WORKER_INDEX_CACHE[1]
    # A reference without an editorial code cannot select one of several acts.
    counts = Counter(urn for urn, _, _ in identities)
    index = {
        urn: f"atti/{stem}.md" for (urn, _, _), stem in identities.items() if counts[urn] == 1
    }
    _add_date_number_aliases(index)
    _WORKER_INDEX_CACHE = (identities, index)
    return index


def _render(
    args: tuple[Path, str, Stems | None]
    | tuple[Path, str, Stems | None, Path | None],
    *, multiversion: Path | None = None,
) -> tuple:
    if len(args) == 4:
        path, name, identities, recovery_dir = args
    else:
        path, name, identities = args
        recovery_dir = None
    publication, code, version = _identity(name)
    raw = _worker_archive(path).read(name)
    try:
        root = parse_akn_xml(_source_xml_text(raw))
    except (ET.ParseError, ValueError):
        if len(raw) != TRUNCATED_XML_SIZE:
            raise
        recovered = (
            _recover_wrapped_xml(multiversion, name, version, raw) if multiversion else None
        )
        if recovered is None:
            if recovery_dir is None:
                raise
            recovered = _recover_truncated_xml(path.stem, name, version or publication, recovery_dir)
        raw = recovered
        root = parse_akn_xml(_source_xml_text(raw))
    fm = extract_frontmatter(root, "V" if version else "O", historical=True)
    published = _publication(fm.data_pubblicazione)
    if version and version < publication:
        # Only the pre-1970 baseline can contain retroactive dates. Require
        # independent evidence from the expression or a lifecycle event.
        from .akn import NS

        if not path.stem.endswith("-M") or not (
            fm.versione_data == version or any(
                ref.get("date") == version
                for ref in root.findall(".//akn:meta/akn:lifecycle/akn:eventRef", NS)
            )
        ):
            raise QualityGateError(f"Unverified version before publication: {name}")
    if (
        fm.codice_redazionale != code
        or not fm.urn
        or (identities is not None and (fm.urn, code, publication) not in identities)
        or (fm.data_pubblicazione and (not published or str(published.date()) != publication))
    ):
        raise QualityGateError(f"Identity or publication mismatch: {name}")
    if identities is not None:
        index = _identities_urn_index(identities)
        target = f"atti/{identities[fm.urn, code, publication]}.md"
    else:
        target = f"atti/{code}.md"
        index = {fm.urn: target}
        _add_date_number_aliases(index)
    body, stats = body_to_markdown(root, RefContext(index, target), historical=True)
    if not body.strip():
        raise QualityGateError(f"Empty historical text: {name}")
    # M names date the entire text, including attachments. The expression date
    # of the enacting decree alone can remain unchanged for decades.
    if path.stem.endswith("-O") and version:
        raise QualityGateError(f"Unexpected version in original archive: {name}")
    if path.stem.endswith("-M") and version:
        fm = replace(fm, versione_data=version)
    day = version or publication
    md = (format_frontmatter(fm) + body + "\n").encode()
    exact = None
    if not version and published and fm.data_pubblicazione != publication:
        exact = published.isoformat()
    if version:
        from .akn import NS

        expression = root.find(
            "./akn:act/akn:meta/akn:identification/akn:FRBRExpression/akn:FRBRdate", NS
        )
        value = expression.get("date") if expression is not None else None
        stamp = _publication(value)
        if stamp and str(stamp.date()) == version and value != version:
            exact = stamp.isoformat()
    return (
        path.stem,
        name,
        code,
        fm.urn,
        day,
        "versione" if version else "pubblicazione",
        stats.articles,
        hashlib.sha256(raw).hexdigest(),
        hashlib.sha256(body.encode()).hexdigest(),
        hashlib.sha256(md).hexdigest(),
        compress_markdown_blob(md),
        exact,
        fm.entrata_in_vigore,
        fm.abrogazione_data,
        publication,
    )


def _schema(db: sqlite3.Connection) -> None:
    if db.execute("PRAGMA page_count").fetchone()[0] == 0:
        db.execute("PRAGMA page_size=8192")
    schema = """CREATE TABLE IF NOT EXISTS versions (
        archive TEXT, member TEXT, code TEXT, urn TEXT, day TEXT, event TEXT, articles INTEGER,
        source_sha256 TEXT, body_sha256 TEXT, markdown_sha256 TEXT, markdown BLOB,
        publication TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (archive,member), UNIQUE (archive,urn,code,publication,day,event))"""
    db.execute(schema)
    db.execute(
        "CREATE TABLE IF NOT EXISTS markdown_blobs ("
        "sha256 TEXT PRIMARY KEY, data BLOB NOT NULL)"
    )
    if not db.execute(
        "SELECT 1 FROM pragma_table_info('versions') WHERE name='publication'"
    ).fetchone():
        logger.info("Adding publication dates to historical act identities")

        def publication_date(archive: str, member: str) -> str:
            if archive in {"direct", "Codici-M+586"}:
                return ""
            return _identity(member)[0]

        db.create_function("publication_date", 2, publication_date)
        db.execute("SAVEPOINT migrate_versions")
        try:
            db.execute("ALTER TABLE versions RENAME TO previous_versions")
            db.execute(schema)
            db.execute(
                "INSERT INTO versions(rowid,archive,member,code,urn,day,event,articles,"
                "source_sha256,body_sha256,markdown_sha256,markdown,publication) "
                "SELECT rowid,*,publication_date(archive,member) FROM previous_versions"
            )
            db.execute("DROP TABLE previous_versions")
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='plans'").fetchone():
                db.execute("DELETE FROM plans")
        except Exception:
            db.execute("ROLLBACK TO migrate_versions")
            raise
        finally:
            db.execute("RELEASE migrate_versions")
            db.create_function("publication_date", 2, None)
    db.execute("CREATE TABLE IF NOT EXISTS sources (archive TEXT PRIMARY KEY, sha256 TEXT)")

    db.execute("""CREATE TABLE IF NOT EXISTS dates (
        archive TEXT, member TEXT, exact TEXT, entry TEXT, repeal TEXT,
        PRIMARY KEY (archive,member))""")


def _insert(db: sqlite3.Connection, row: tuple) -> None:
    db.execute("INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)", (row[9], row[10]))
    db.execute(
        "INSERT INTO versions VALUES (?,?,?,?,?,?,?,?,?,?,NULL,?)",
        (*row[:10], row[14]),
    )
    db.execute("INSERT INTO dates VALUES (?,?,?,?,?)", (*row[:2], *row[11:14]))


def compact_history_db(db_path: Path) -> dict[str, int]:
    """Deduplicate inline versions.markdown into zstd markdown_blobs and VACUUM."""
    if not db_path.is_file():
        return {"migrated_rows": 0, "unique_blobs": 0, "bytes_before": 0, "bytes_after": 0}
    bytes_before = db_path.stat().st_size
    migrated = 0
    with closing(sqlite3.connect(db_path)) as db:
        _schema(db)
        last_rowid = 0
        while True:
            rows = db.execute(
                "SELECT rowid, markdown_sha256, markdown FROM versions "
                "WHERE markdown IS NOT NULL AND rowid > ? ORDER BY rowid LIMIT 1000",
                (last_rowid,),
            ).fetchall()
            if not rows:
                break
            last_rowid = rows[-1][0]
            blobs: list[tuple[str, bytes]] = []
            rowids: list[tuple[int]] = []
            for rowid, sha, blob in rows:
                if blob[:4] != _ZSTD_MAGIC:
                    blob = compress_markdown_blob(zlib.decompress(blob))
                blobs.append((sha, blob))
                rowids.append((rowid,))
            with db:
                db.executemany("INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)", blobs)
                db.executemany("UPDATE versions SET markdown=NULL WHERE rowid=?", rowids)
            migrated += len(rows)
        unique_blobs = db.execute("SELECT count(*) FROM markdown_blobs").fetchone()[0]
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("VACUUM")
    bytes_after = db_path.stat().st_size
    return {
        "migrated_rows": migrated,
        "unique_blobs": unique_blobs,
        "bytes_before": bytes_before,
        "bytes_after": bytes_after,
    }


def index_archives(root: Path, db: sqlite3.Connection, workers: int) -> None:
    sources = root / "sources"
    current = sources / "Codici-V.zip"
    identities = _identities(current)
    _schema(db)
    with ProcessPoolExecutor(workers, mp_context=worker_mp_context()) as pool:
        for kind in ("V", "O", "M"):
            path = sources / f"Codici-{kind}.zip"
            digest = sha256_file(path)
            known = db.execute(
                "SELECT sha256 FROM sources WHERE archive=?", (path.stem,)
            ).fetchone()
            if known and known[0] != digest:
                raise QualityGateError(f"Changed archive, use a fresh workspace: {path}")
            db.execute("INSERT OR IGNORE INTO sources VALUES (?,?)", (path.stem, digest))
            db.commit()
            _index_members(db, pool, path, identities)


def _index_members(
    db: sqlite3.Connection,
    pool: ProcessPoolExecutor,
    path: Path,
    identities: Stems | None,
    *,
    recovery_dir: Path | None = None,
    multiversion: Path | None = None,
    deadline_monotonic: float | None = None,
) -> None:
    with ZipFile(path) as archive:
        names = _members(archive)
    done = {r[0] for r in db.execute("SELECT member FROM versions WHERE archive=?", (path.stem,))}
    todo = (name for name in names if name not in done)
    logger.info("%s: %d/%d indexed", path.stem, len(done), len(names))

    render = partial(_render, multiversion=multiversion)
    i = len(done)
    for batch in batched(todo, 256):
        if deadline_monotonic is not None and time_mod.monotonic() >= deadline_monotonic:
            db.commit()
            raise SnapshotDeadlineReached("history_index")
        tasks = ((path, name, identities, recovery_dir) for name in batch)
        rows = list(pool.map(render, tasks, chunksize=4))
        i += len(rows)
        if rows:
            db.executemany(
                "INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)",
                ((row[9], row[10]) for row in rows),
            )
            db.executemany(
                "INSERT INTO versions VALUES (?,?,?,?,?,?,?,?,?,?,NULL,?)",
                ((*row[:10], row[14]) for row in rows),
            )
            db.executemany(
                "INSERT INTO dates VALUES (?,?,?,?,?)",
                ((*row[:2], *row[11:14]) for row in rows),
            )
        db.commit()
        if i % 256 == 0:
            logger.info("%s: %d/%d indexed", path.stem, i, len(names))
    db.commit()


def _direct_exporter(
    sources: Path,
    download: bool,
    collection: str,
    identity: ActKey,
    stems: Stems,
    collection_name: str,
    code: str,
    current_member: str,
) -> Callable[[str], tuple[str, str]]:
    """Build a validated direct-AKN loader for one historical act."""
    from .normattiva_pipeline import NORMATTIVA_AKN_URL, _direct_akn_params, _fetch_direct_akn

    expected_urn, editorial_code, publication = identity
    if collection == "Codici":
        index = _identities_urn_index(stems)
    else:
        index = {expected_urn: f"atti/{code}.md"}
        _add_date_number_aliases(index)

    def direct(query: str) -> tuple[str, str]:
        path = sources / f"{code}-{query}.xml"
        url = f"{NORMATTIVA_AKN_URL}?{urlencode(_direct_akn_params(current_member, query))}"
        cached = path.is_file()
        origin = f"{path} (cached from {url})" if cached else url
        context = f"{collection_name}/{code} ({expected_urn}) on {query} from {origin}"
        try:
            if cached:
                raw = path.read_bytes()
            elif download:
                with requests.Session() as session:
                    raw = _fetch_direct_akn(session, current_member, query)
            else:
                raise ValueError(f"conflicting versions, supply {path} or use --download")
            xml = raw.decode("utf-8-sig")
            if xml.lstrip().lower().startswith(("<!doctype html", "<html")):
                raise ValueError("received HTML instead of Akoma Ntoso")
            root = parse_akn_xml(xml)
            if root.tag != f"{{{AKN_NS}}}akomaNtoso":
                raise ValueError("XML root is not Akoma Ntoso")
            fm = extract_frontmatter(root)
        except (ET.ParseError, OSError, ValueError) as exc:
            raise QualityGateError(f"Invalid direct export for {context}: {exc}") from exc
        target = f"atti/{code}.md"
        if (
            fm.codice_redazionale != editorial_code
            or not fm.urn
            or fm.urn != expected_urn
            or fm.data_pubblicazione != publication
        ):
            raise QualityGateError(f"Direct export identity mismatch for {context}")
        body, _ = body_to_markdown(root, RefContext(index, target), historical=True)
        if not body.strip():
            raise QualityGateError(f"Empty direct export for {context}")
        if not path.exists():
            temporary = path.with_suffix(".partial")
            temporary.write_bytes(raw)
            temporary.replace(path)
        return body, hashlib.sha256(raw).hexdigest()

    return direct


def _has_audited_penal_window(db: sqlite3.Connection, active: list[tuple]) -> bool:
    """True when active holds the audited Penal Code Oct 2026 duplicate member."""
    idx = next((i for i, v in enumerate(active) if v[0] == "2026-09-30"), None)
    if idx is None or idx + 3 > len(active):
        return False
    days = [v[0] for v in active[idx : idx + 4]]
    if not (
        (idx + 3 == len(active) and days == ["2026-09-30", "2026-10-23", "2026-10-31"])
        or days == ["2026-09-30", "2026-10-23", "2026-10-31", "2026-12-10"]
    ):
        return False
    (source_hash,) = db.execute(
        "SELECT source_sha256 FROM versions WHERE rowid=?", (active[idx + 1][4],)
    ).fetchone()
    return source_hash == PENAL_MEMBER_SHA256


def _confirm_latest(
    db: sqlite3.Connection,
    sources: Path,
    active: list[tuple],
    until: date,
    download: bool,
    collection: str,
    identity: ActKey,
    stems: Stems,
    collection_name: str,
) -> tuple[tuple, dict]:
    """Resolve conflicting exports only with the same text on both requested dates."""
    latest = active[-1]
    day, code, event, multi_digest, _, _ = latest
    current = db.execute(
        "SELECT member, body_sha256, rowid, markdown_sha256, source_sha256 FROM versions "
        "WHERE archive=? AND urn=? AND code=? AND publication=?",
        (collection + "-V", *identity),
    ).fetchone()
    direct = _direct_exporter(
        sources, download, collection, identity, stems, collection_name, code, current[0]
    )

    evidence = {}
    digests = set()
    for query in sorted({day, until.isoformat()}):
        body, sha = direct(query)
        digests.add(hashlib.sha256(body.encode()).hexdigest())
        evidence[f"{code}-{query}.xml"] = sha
    if digests == {multi_digest}:
        return latest, {"selected": "M", "direct": evidence}
    if digests == {current[1]}:
        return (day, code, event, current[1], current[2], current[3]), {
            "selected": "V",
            "direct": evidence,
        }
    (multi_source,) = db.execute(
        "SELECT source_sha256 FROM versions WHERE rowid=?", (latest[4],)
    ).fetchone()
    if len(digests) == 1:
        from .law_history import _body, _plain

        multi_md = read_version_markdown(db, latest[4]).decode()
        current_md = read_version_markdown(db, current[2]).decode()
        direct_plain = _plain(_body("---\n---\n" + body))
        multi_same = _plain(_body(multi_md)) == direct_plain
        current_same = _plain(_body(current_md)) == direct_plain
        # When both renditions have exactly the exported wording, preserve
        # the dated M rendition. The two requested exports must still agree.
        if multi_same and (not current_same or len(set(evidence.values())) == 1):
            return latest, {"selected": "M", "direct": evidence, "difference": "wording rendition"}
        if current_same and not multi_same:
            return (day, code, event, current[1], current[2], current[3]), {
                "selected": "V",
                "direct": evidence,
                "difference": "wording rendition",
            }
    if evidence and len(set(evidence.values())) == 1:
        reviewed = CURRENT_EXCEPTIONS.get(
            (multi_source, current[4], next(iter(evidence.values())))
        )
        if reviewed and (
            not reviewed.get("expires") or reviewed["expires"] >= datetime.now(ROME).date().isoformat()
        ):
            if reviewed.get("selected") == "M":
                return latest, {"selected": "M", "direct": evidence, "review": reviewed}
            return (day, code, event, current[1], current[2], current[3]), {
                "selected": "V",
                "direct": evidence,
                "review": reviewed,
            }
    if collection == "Codici" and code == "042U0327" and len(digests) == 1:
        previous = read_version_markdown(db, latest[4]).decode().split("\n---\n", 1)[1][:-1]
        if navigation_headings(previous) == navigation_headings(body):
            return latest, {"selected": "M", "direct": evidence, "difference": "rubric separators"}
    logger.warning(
        "Unresolved direct export for %s, retaining the archival text (M=%s V=%s direct=%s)",
        code,
        multi_source,
        current[4],
        sorted(set(evidence.values())),
    )
    return latest, {"selected": "M", "unresolved": True, "direct": evidence}


def _history_body(blob: bytes) -> str:
    """Body of a cached Markdown rendition, without the front matter."""
    return decompress_markdown_blob(blob).decode().split("\n---\n", 1)[1]


def _rendition_line(line: str) -> str:
    """One rendered line regardless of spacing and letter case.

    Headings render differently across the two exports: "Capo" can sit before
    the dash or after it, and a rubric can follow the article number after an
    em dash or start its own lines. Drop the dash on heading lines so both
    renditions compare equal; em dashes in the body stay discriminating.
    Tables also render with different borders: strip the border characters
    (box drawing, runs of "=", "-" and "+", cell pipes) from the line edges.
    """
    if line.startswith("#"):
        line = CAPO_HEADING.sub(r"## \1 — ", line).replace("—", "")
    else:
        line = CAPO_HEADING.sub(r"## \1 — ", line)
    return re.sub(r"\s+", "", line).upper().strip(BORDER_CHARS)


def _rendition(text: str) -> str:
    """The act text regardless of spacing, line wrapping and letter case.

    Only the rendered presentation of the same characters may differ: any
    difference that survives this normalization is substantive.
    """
    return "".join(_rendition_lines(text))


def _rendition_lines(text: str) -> list[str]:
    """Per-line renditions, dropping blank and purely decorative lines.

    Separators made of dashes and arrows ("---->", "<----", "---") are the
    graphic ruling of the fac-simile and carry no text.
    """
    return [
        rendition
        for rendition in (_rendition_line(line) for line in text.splitlines())
        if rendition and not DECORATIVE_LINE.fullmatch(rendition)
    ]


def _envelope_limit(m_lines: list[str]) -> float:
    return max(ENVELOPE_LINES, ENVELOPE_SHARE * len(m_lines))


def _subsequence(needle: Iterable[str], haystack: list[str]) -> bool:
    """Every needle item appears in the haystack, in this order."""
    remaining = iter(haystack)
    for item in needle:
        for candidate in remaining:
            if candidate == item:
                break
        else:
            return False
    return True


def _lines_reconcile(o_lines: list[str], m_lines: list[str]) -> bool:
    """Every initial-text line appears in the fac-simile, in order, within the cap."""
    return _subsequence(m_lines, o_lines) and len(o_lines) - len(m_lines) <= _envelope_limit(
        m_lines
    )


def _graphic_segments(o_lines: list[str]) -> list[list[str]] | None:
    """Fac-simile lines split at the graphic-attachment markers.

    Returns None when the fac-simile announces no graphic attachment. The
    marker lines and the attachment headings immediately beside them carry no
    comparable text and are dropped.
    """
    marked = {i for i, line in enumerate(o_lines) if GRAPHIC_MARKER in line}
    if not marked:
        return None
    drop = set(marked)
    for i in marked:
        for j in (i - 1, i + 1):
            if j not in marked and 0 <= j < len(o_lines) and o_lines[j].startswith("#"):
                drop.add(j)
    segments: list[list[str]] = [[]]
    for i, line in enumerate(o_lines):
        if i in marked:
            segments.append([])
        elif i not in drop:
            segments[-1].append(line)
    return segments


def _graphic_reconciles(o_lines: list[str], m_lines: list[str]) -> bool:
    """The fac-simile announces a graphic attachment: the containment inverts.

    The multivigente export renders as text what the fac-simile keeps as an
    image: every fac-simile line (minus the marker lines and the attachment
    headings beside them, capped like an envelope) must still appear in the
    multivigente text, in order. The additional multivigente content is the
    attachment itself and is not bounded.
    """
    segments = _graphic_segments(o_lines)
    if segments is None:
        return False
    kept = sum(len(segment) for segment in segments)
    if len(o_lines) - kept > _envelope_limit(m_lines):
        return False  # too many dropped marker and heading lines to be an envelope
    remaining = iter(m_lines)
    for segment in segments:
        for line in segment:
            for candidate in remaining:
                if candidate == line:
                    break
            else:
                return False
    return True


def _glued(o_stream: str, m_stream: str) -> bool:
    """concat(M) is a subsequence of concat(O) with insertions only on the O side.

    Renditions may re-wrap lines, number paragraphs or decorate headings
    differently: every initial-text character must still be there, in order.
    The fac-simile may only insert glue inside the text (a run of at most
    GLUE_RUN characters, GLUE_CHARS in total: numbering prefixes, decorative
    markers) or the envelope at its edges (at most MARGIN_CHARS characters).
    Longer inserted runs mean reordered or substituted text and fail.
    """
    margin = max(MARGIN_CHARS, ENVELOPE_SHARE * len(m_stream))
    edge = 0  # characters inserted before the first or after the last match
    glue = 0
    started = False
    j = 0
    n = len(o_stream)
    for char in m_stream:
        run = 0
        while j < n and o_stream[j] != char:
            j += 1
            run += 1
        if j == n:
            return False  # initial text missing from the fac-simile
        j += 1
        if run:
            if started:
                glue += run
                if run > GLUE_RUN or glue > GLUE_CHARS:
                    return False
            else:
                edge += run
        started = True
    return edge + n - j <= margin


def _glued_reconciles(o_lines: list[str], m_lines: list[str]) -> bool:
    """Fallback for renditions that re-wrap lines or number paragraphs differently.

    The initial text is still all there: compare the concatenated renditions,
    character by character, with only O-side insertions. The line cap keeps
    bounding the exchange: the fac-simile cannot gain lines beyond the envelope
    limit even when every inserted character would fit the glue budget.
    """
    if len(o_lines) - len(m_lines) > _envelope_limit(m_lines):
        return False
    return _glued("".join(o_lines), "".join(m_lines))


def _original_reconciles(original: str, multi: str) -> str | None:
    """Classify how the fac-simile O relates to the initial multivigente text.

    Returns the reconciliation class, or None when the renditions differ
    substantively and the pair can only pass through a reviewed exception.
    """
    if _rendition(original) == _rendition(multi):
        return "resa"
    o_lines, m_lines = _rendition_lines(original), _rendition_lines(multi)
    if _lines_reconcile(o_lines, m_lines):
        return "busta"
    if _glued_reconciles(o_lines, m_lines):
        return "blocchi"
    if _graphic_reconciles(o_lines, m_lines):
        return "allegato_grafico"
    return None


def _same_initial_text(
    db: sqlite3.Connection, multi_rowid: int, collection: str, identity: ActKey,
) -> bool:
    """Compare two exports of the same initial XML member for rendition only."""
    row = db.execute(
        """SELECT m.rowid, v.rowid FROM versions AS m JOIN versions AS v USING(member)
           WHERE m.rowid=? AND v.archive=? AND (v.urn,v.code,v.publication)=(?,?,?)
           AND m.event='pubblicazione' AND v.event='pubblicazione'""",
        (multi_rowid, collection + "-V", *identity),
    ).fetchone()
    if row is None:
        return False
    # The current export wraps some quoted passages onto indented lines.
    multi, current = (
        " ".join(_history_body(read_version_blob(db, rid)).split()).replace(" »", "»")
        for rid in row
    )
    return multi == current


def _review_inventory(
    collection: str,
    base_kind: str,
    inventories: dict[str, Set[ActKey]],
    today: date,
) -> dict | None:
    """The unexpired audited review of these inventories, if the discrepancy matches.

    The review pins the audited collection formats and the exact missing/extra
    identity sets by count and digest. A refreshed edition that adds or updates
    acts symmetrically on every format re-indexes different archive bytes yet
    keeps the identical symmetric differences, so the review still holds; any
    other change fails closed.
    """
    base = inventories[base_kind]
    deltas = {
        kind: {"missing": base - members, "extra": members - base}
        for kind, members in inventories.items()
        if members != base
    }
    if base and not deltas:
        return None

    def fingerprint(identities: Set[ActKey]) -> tuple[int, str]:
        encoded = json.dumps(sorted(identities), ensure_ascii=False, separators=(",", ":"))
        return len(identities), hashlib.sha256(encoded.encode()).hexdigest()

    differences = {
        kind: {change: fingerprint(identities) for change, identities in delta.items() if identities}
        for kind, delta in deltas.items()
    }
    exception = INVENTORY_EXCEPTIONS.get(collection)
    if (
        not base
        or exception is None
        or (exception.expires is not None and exception.expires < today)
        or "".join(sorted(inventories)) != exception.formats
        or differences != exception.differences
    ):
        counts = [
            f"{kind}: {len(delta['missing'])} missing, {len(delta['extra'])} extra"
            for kind, delta in deltas.items()
        ]
        raise QualityGateError(
            f"Different act inventories across {collection} archives"
            + (f" ({'; '.join(counts)}) without a matching unexpired review" if counts else "")
        )

    result: dict = {
        "formats": exception.formats,
        "differences": {
            kind: {
                "missing": len(delta["missing"]),
                "extra": len(delta["extra"]),
                **{f"{change}_sha256": digest for change, (_, digest) in differences[kind].items()},
            }
            for kind, delta in deltas.items()
        },
        "reason": exception.reason,
    }
    if exception.expires is not None:
        result["expires"] = exception.expires.isoformat()
    return result


def _timeline(
    db: sqlite3.Connection,
    until: date,
    sources: Path,
    download: bool,
    *,
    collection: str = "Codici",
    formats: str = "MOV",
    continuous: bool = False,
    stems: Stems | None = None,
    collection_name: str | None = None,
) -> tuple[list[tuple], dict]:
    if not START <= until <= datetime.now(ROME).date():
        raise ValueError("Invalid history cutoff")

    def inventory(kind: str) -> dict[ActKey, str]:
        if kind not in formats:
            return {}
        result: dict[ActKey, str] = {}
        for urn, code, publication, digest in db.execute(
            "SELECT urn,code,publication,body_sha256 FROM versions WHERE archive=?",
            (collection + "-" + kind,),
        ):
            if (urn, code, publication) in result:
                raise QualityGateError(f"Ambiguous {collection}-{kind} export: {urn} {code}")
            result[urn, code, publication] = digest
        return result

    current = inventory("V")
    originals = inventory("O")
    base_kind = "M" if "M" in formats else "O"
    base = set(db.execute(
        "SELECT DISTINCT urn,code,publication FROM versions WHERE archive=?",
        (f"{collection}-{base_kind}",),
    ))
    today = datetime.now(ROME).date()
    source_digests = dict(db.execute("SELECT archive,sha256 FROM sources"))
    inventories: dict[str, Set[ActKey]] = {base_kind: base}
    inventories.update(
        (kind, members.keys()) for kind, members in (("O", originals), ("V", current))
        if kind in formats
    )
    review = _review_inventory(collection_name or collection, base_kind, inventories, today)
    acts = base | originals.keys()
    if stems is None:
        stems = _stems(acts)
    latest_export = db.execute(
        "SELECT max(day) FROM versions WHERE archive=?", (collection + "-V",)
    ).fetchone()[0]
    compare_current = (
        latest_export is not None and "V" in formats and until.isoformat() >= latest_export
    )

    def rows(kind: str) -> sqlite3.Cursor:
        return db.execute(
            """SELECT day, urn, code, publication, event, body_sha256, rowid, markdown_sha256
               FROM versions WHERE archive=? ORDER BY urn,code,publication,day,event""",
            (f"{collection}-{kind}",),
        )

    original_extras = originals.keys() - base
    dated = chain(
        rows(base_kind),
        (row for row in rows("O") if row[1:4] in original_extras) if original_extras else (),
    )
    events = []
    report: dict = {
        "start": START.isoformat(),
        "until": until.isoformat(),
        "sources": source_digests,
        "acts": {},
        "future_versions": 0,
        "unchanged_versions": 0,
        "review_expires": None,
    }
    review_expiries: list[str] = []
    if review:
        report["inventory_exception"] = review | {"excluded_v_only": sorted(current.keys() - acts)}
        if expiry := review.get("expires"):
            review_expiries.append(expiry)
    for identity, group in groupby(dated, key=lambda row: row[1:4]):
        code = stems[identity]
        versions = [(v[0], code, *v[4:]) for v in group]
        if versions[0][0] < identity[2]:
            versions.sort(key=lambda v: (v[2] != "pubblicazione", v[0]))
        if versions[0][2] != "pubblicazione" or any(v[2] == "pubblicazione" for v in versions[1:]):
            raise QualityGateError(f"Missing or ambiguous original: {code}")
        active = [v for v in versions if v[0] <= until.isoformat()]
        report["future_versions"] += len(versions) - len(active)
        if not active:
            continue
        latest_multi = active[-1]
        original_source = "O" if identity in original_extras else base_kind
        original_match = True if "O" not in formats else None
        if identity in originals:
            original_match = originals[identity] == versions[0][3]
        reconciliation: str | None = None
        if original_match is False:
            # The fac-simile may re-render the same text, carry an envelope or
            # announce a graphic attachment; anything else is a substantive
            # difference between the renditions, tolerated only by a reviewed,
            # exact source pair (history_review.REVIEWED_EXCEPTIONS).
            original = db.execute(
                "SELECT rowid,markdown_sha256,source_sha256 FROM versions "
                "WHERE urn=? AND code=? AND publication=? AND archive=?",
                (*identity, collection + "-O"),
            ).fetchone()
            multi = db.execute(
                "SELECT source_sha256 FROM versions WHERE rowid=?", (versions[0][4],)
            ).fetchone()
            reconciliation = _original_reconciles(
                _history_body(read_version_blob(db, original[0])),
                _history_body(read_version_blob(db, versions[0][4])),
            )
            if reconciliation is None:
                reviewed = reviewed_exception(original[2], multi[0], today)
                if reviewed is None:
                    raise QualityGateError(f"Original text mismatch for {code} ({identity[0]})")
                if expiry := reviewed.get("expires"):
                    review_expiries.append(expiry)
                reconciliation = "eccezione_revisionata"
            active[0] = (*active[0][:3], originals[identity], original[0], original[1])
            original_source = "O"
        match = (
            current[identity] == active[-1][3] if compare_current and identity in current else None
        )
        resolution: dict = {}
        penal_resolved_tail = False
        if (
            base_kind == "M"
            and code == "030U1398"
            and until >= date(2026, 11, 18)
            and _has_audited_penal_window(db, active)
        ):
            current_row = db.execute(
                "SELECT member, body_sha256 FROM versions "
                "WHERE archive=? AND urn=? AND code=? AND publication=?",
                (collection + "-V", *identity),
            ).fetchone()
            if current_row is not None:
                direct = _direct_exporter(
                    sources,
                    download,
                    collection,
                    identity,
                    stems,
                    collection_name or collection,
                    code,
                    current_row[0],
                )
                resolution = review_penal(db, active, direct, current_row[1], until.isoformat())
                penal_resolved_tail = active[-1][0] <= "2026-12-10"
        if not penal_resolved_tail and match is False and len(active) == 1 and base_kind == "M":
            # V is checked against the initial M text. An O fac-simile already
            # reconciled with M stays at publication in the resulting history.
            if current[identity] == latest_multi[3]:
                match = True
            elif _same_initial_text(db, latest_multi[4], collection, identity):
                match = True
                resolution = {"selected": original_source, "difference": "initial rendition"}
        if not penal_resolved_tail and match is False:
            if identity not in base or base_kind != "M":
                raise QualityGateError(f"{code}: missing dated versions between O and V")
            active[-1], resolution = _confirm_latest(
                db, sources, active, until, download, collection, identity, stems,
                collection_name or collection,
            )
            if (review := resolution.get("review")) and (expiry := review.get("expires")):
                review_expiries.append(expiry)
        baseline = [v for v in active if v[0] <= START.isoformat()]
        previous = None
        for day, _, event, body, rowid, digest in active[max(0, len(baseline) - 1) :]:
            if previous == body:
                report["unchanged_versions"] += 1
                continue
            previous = body
            dates = (
                db.execute(
                    "SELECT exact,entry,repeal FROM dates JOIN versions USING(archive,member) "
                    "WHERE versions.rowid=?",
                    (rowid,),
                ).fetchone()
                if continuous
                else None
            )
            if day <= START.isoformat():
                if continuous and (
                    (event == "pubblicazione" and not (dates and dates[1]))
                    or (dates and dates[2] and dates[2] <= START.isoformat())
                ):
                    report.setdefault("excluded_baseline", []).append(code)
                    previous = None
                    continue
                if dates and dates[1] and dates[1] > START.isoformat():
                    if dates[1] > until.isoformat():
                        previous = None
                        continue
                    day, event = dates[1], "entrata in vigore"
                else:
                    day, event = START.isoformat(), "base"
            elif dates and dates[0] and dates[0][:10] == day:
                day = dates[0]
            if continuous and len(day) > 10 and event_time(day) > datetime.now(ROME):
                report["future_versions"] += 1
                report["pending_today"] = True
                continue
            events.append((day, code, event, rowid, digest))
        act = {
            "versions": len(active),
            "baseline": baseline[-1][0] if baseline else None,
            "last": active[-1][0],
            "original_match": original_match,
            "original_source": original_source,
            "current_match": match,
            "resolution": resolution,
            "final_body_sha256": active[-1][3],
        }
        if reconciliation is not None:
            act["reconciliation"] = reconciliation
        report["acts"][code] = act
    if not events and not continuous:
        raise QualityGateError("No act before the cutoff")
    if compare_current:
        expected_current = {stems[identity] for identity in current.keys() & acts}
        if expected_current - report["acts"].keys():
            raise QualityGateError("Missing current acts in the timeline")
    report["review_expires"] = min(review_expiries, default=None)
    return sorted(events), report


def _write_commits(
    db: sqlite3.Connection,
    repo: Path,
    events: list[tuple],
    *,
    ref: str = "refs/heads/history",
    parent: str = "",
    label: str = "Codici",
) -> None:
    with subprocess.Popen(
        ["git", "fast-import", "--quiet"], cwd=repo, stdin=subprocess.PIPE
    ) as git:
        assert git.stdin
        # fast-import compares consecutive blobs. Keep revisions of each act
        # adjacent in the pack, then reference them from chronological commits.
        marks = {}
        for mark, (_, _, _, rowid, digest) in enumerate(
            sorted(events, key=lambda e: (e[1], e[0])), 1
        ):
            markdown = read_version_markdown(db, rowid)
            if hashlib.sha256(markdown).hexdigest() != digest:
                raise QualityGateError(f"Invalid cached Markdown: row {rowid}")
            marks[rowid] = mark
            git.stdin.write(f"blob\nmark :{mark}\ndata {len(markdown)}\n".encode())
            git.stdin.write(markdown + b"\n")
        for i, (day, group) in enumerate(groupby(events, key=lambda e: e[0]), 1):
            if i % 250 == 0:
                logger.info("Importing commit %d (%s)", i, day)
            changes = list(group)
            # Noon is a convention for day precision. Midnight in Rome on
            # 1970-01-01 precedes Unix epoch and cannot be represented in Git.
            stamp = event_time(day)
            title = f"{label} al 1 gennaio 1970" if day == START.isoformat() else f"{day} · {label}"
            lines = [f"{event} {code}" for _, code, event, _, _ in changes]
            message = ("atti: " + title + "\n\n" + "\n".join(lines) + "\n").encode()
            git.stdin.write(
                (
                    f"commit {ref}\n"
                    f"committer Italia Corpus <history@italia-corpus.invalid> {int(stamp.timestamp())} {stamp:%z}\n"
                    f"data {len(message)}\n"
                ).encode()
                + message
                + b"\n"
            )
            if i == 1 and parent:
                git.stdin.write(f"from {parent}\n".encode())
            for _, code, _, rowid, _ in changes:
                git.stdin.write(f"M 100644 :{marks[rowid]} atti/{code}.md\n".encode())
            git.stdin.write(b"\n")
        git.stdin.write(b"done\n")
        git.stdin.close()
        if git.wait():
            raise QualityGateError("Git history import failed")


def event_time(day: str) -> datetime:
    if len(day) > 10:
        return datetime.fromisoformat(day).astimezone(ROME)
    return datetime.combine(date.fromisoformat(day), time(12), ROME)


def _import_commits(db: sqlite3.Connection, repo: Path, events: list[tuple]) -> None:
    subprocess.run(["git", "init", "-q", "-b", "history", str(repo)], check=True)
    _write_commits(db, repo, events)
    subprocess.run(["git", "reset", "--hard", "-q", "HEAD"], cwd=repo, check=True)
    subprocess.run(["git", "fsck", "--strict"], cwd=repo, check=True)
    dates = subprocess.check_output(
        ["git", "log", "--reverse", "--format=%as"], cwd=repo, text=True
    )
    if dates.splitlines() != sorted({event[0] for event in events}):
        raise QualityGateError("Unexpected Git timeline")
    for code, digest in {e[1]: e[4] for e in events}.items():
        if sha256_file(repo / "atti" / f"{code}.md") != digest:
            raise QualityGateError(f"Final Git content mismatch: {code}")


def build_history(root: Path, until: date, workers: int, *, download: bool = False) -> dict:
    root = root.resolve()
    destination = root / "codici"
    if destination.exists():
        raise FileExistsError(f"Refusing to overwrite {destination}")
    with closing(sqlite3.connect(root / "history.sqlite")) as db:
        index_archives(root, db, workers)
        events, report = _timeline(db, until, root / "sources", download)
        db.commit()
        report["unresolved"] = [
            code for code, act in report["acts"].items() if act["resolution"].get("unresolved")
        ]
        report["commits"] = len({event[0] for event in events})
        report["changes"] = len(events)
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            repo = Path(tmp) / "codici"
            _import_commits(db, repo, events)
            report["head"] = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=repo, text=True
            ).strip()
            (root / "report.json").write_text(
                json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            repo.rename(destination)
    return report


def history_cli(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="italia-corpus normattiva history",
        description="Ricostruisce la storia dei Codici dal 1970 in un repository Git isolato.",
    )
    parser.add_argument("directory", type=Path)
    parser.add_argument("--until", type=date.fromisoformat, default=datetime.now(ROME).date())
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=2)
    parser.add_argument(
        "--download",
        action="store_true",
        help="Scarica gli ZIP mancanti e verifica le discordanze su Normattiva.",
    )
    parser.add_argument("--sync", action="store_true", help="Aggiorna la cronologia persistente.")
    parser.add_argument("--collection", action="append", help="Limita --sync a questa collezione.")
    parser.add_argument("--dry-run", action="store_true", help="Pianifica --sync senza commit.")
    parser.add_argument(
        "--compact", action="store_true",
        help="Deduplica e ricomprime history.sqlite con zstd + VACUUM.",
    )
    args = parser.parse_args(argv)
    if args.compact:
        result = compact_history_db(args.directory / "history.sqlite")
        print(json.dumps(result, indent=2))
        return 0
    if (args.dry_run or args.collection) and not args.sync:
        parser.error("--dry-run e --collection richiedono --sync")
    if (args.directory / "codici").exists():
        parser.error("La directory codici esiste già. Usa una nuova directory di lavoro.")
    if not START <= args.until <= datetime.now(ROME).date():
        parser.error("La data deve essere compresa tra il 1 gennaio 1970 e oggi.")
    if args.sync:
        from .history_sync import sync_history

        result = sync_history(
            args.directory,
            args.until,
            selected=set(args.collection or []),
            dry_run=args.dry_run,
            workers=args.workers,
        )
        print(f"{result['acts']} atti, {result['added']} nuove modifiche")
        return 0
    if args.download:
        from .normattiva_pipeline import _download

        sources = args.directory / "sources"
        sources.mkdir(parents=True, exist_ok=True)
        for kind in ("O", "V", "M"):
            path = sources / f"Codici-{kind}.zip"
            if not path.exists():
                _download({"nome": "Codici", "formato": "AKN", "formatoRichiesta": kind}, path)
    try:
        report = build_history(args.directory, args.until, args.workers, download=args.download)
    except (QualityGateError, BadZipFile, subprocess.CalledProcessError) as exc:
        parser.error(str(exc))
    if report["unresolved"]:
        print("Confronto non risolto per " + ", ".join(report["unresolved"]))
    print(
        f"{report['commits']} commit, {len(report['acts'])} atti. {args.directory / 'report.json'}"
    )
    return 0

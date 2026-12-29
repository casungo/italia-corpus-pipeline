"""Resumable archive of complete PDF issues and original act texts."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from array import array
from collections.abc import Callable, Mapping
from contextlib import ExitStack, closing
from datetime import date, datetime, timedelta, timezone
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from html.parser import HTMLParser
from itertools import groupby
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse, urlunparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import InvalidHeader

from .source_conditions import SOURCE_CONDITIONS_BYTES
from .archive_files import archive_sha256, matches_archive_size
from .dataset import load_json, write_json
from .gazzetta import (
    BASE,
    SERIES,
    Collector,
    DeadlineReached,
    NonTextualPublication,
    Page,
    act_url_identity,
    extract_s3_metadata,
    is_normative_act_type,
    official_url,
    reject_error_page,
)

logger = logging.getLogger(__name__)

MIN_YEAR = 1861
DEFAULT_SINCE_YEAR = 2000
DEFAULT_TEXT_WORKERS = 24
MAX_TEXT_WORKERS = 24
DEFAULT_TEXT_INTERVAL = 0.006
DISCOVERY_WORKERS = 6

NORMATIVE_TEXT_SOURCES = (
    "testuale-serie_generale",
    "testuale-corte_costituzionale",
    "testuale-regioni",
    "atto-serie_generale-originario",
)

NORMATIVE_SOURCE_SINCE_YEARS: dict[str, int] = {
    "testuale-serie_generale": 1986,
    "testuale-corte_costituzionale": 1956,
    "testuale-regioni": 1988,
    "atto-serie_generale-originario": 1861,
}

EXCLUDED_NON_NORMATIVE_SOURCES: dict[str, str] = {
    "testuale-concorsi": "s4",
    "testuale-parte_seconda": "p2",
    "testuale-contratti": "s5",
}

_act_url_identity = act_url_identity


class MissingPublication(ValueError):
    """The official site reports that an individual publication or act is unavailable."""


class SearchForm(HTMLParser):
    def __init__(self, html: str):
        super().__init__(convert_charrefs=True)
        self.action = ""
        self.years: list[int] = []
        self._years = False
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "form" and attrs.get("id", "").startswith("ricercaBean"):
            self.action = official_url(attrs["action"])
        if tag == "select":
            self._years = attrs.get("name") == "annoPubblicazione"
        if tag == "option" and self._years and re_year(attrs.get("value", "")):
            self.years.append(int(attrs["value"]))

    def handle_endtag(self, tag):
        if tag == "select":
            self._years = False


def re_year(value: str) -> bool:
    return len(value) == 4 and value.isascii() and value.isdigit()


def canonical_url(url: str) -> str:
    # Some official RSS feeds still contain HTTP links: upgrade only this exact host.
    if url.startswith("http://www.gazzettaufficiale.it/"):
        url = "https://" + url.removeprefix("http://")
    parts = urlparse(official_url(url))
    return urlunparse(parts._replace(query="&".join(sorted(parts.query.split("&")))))


def discover_sources(collector: Collector, *, kinds: tuple[str, ...] = ("pdf", "text"),
                     source_filter: tuple[str, ...] = ()) -> list[dict]:
    def daily_page(url: str) -> bytes:
        path = collector.cache / hashlib.sha256(official_url(url).encode()).hexdigest()
        refresh = not path.is_file() or time.time() - path.stat().st_mtime > 86400
        return collector.get(url, refresh=refresh)

    seeds: set[str] = set()
    for home in ("/homePostLogin", "/homeArchivi"):
        page = Page(daily_page(home).decode("utf-8"))
        seeds.update(official_url(u) for u, _ in page.links
                     if urlparse(u).path.startswith(("/ricerca/pdf/", "/ricerca/testuale/"))
                     or (urlparse(u).path.startswith("/ricerca/atto/")
                         and parse_qs(urlparse(u).query).get("normativi") == ["true"]))
    if not seeds:
        raise ValueError("archive landing pages contain no recognizable search links")
    sources = []
    for seed in sorted(seeds):
        path = urlparse(seed).path
        source_id = path.removeprefix("/ricerca/").replace("/", "-")
        kind = "pdf" if path.startswith("/ricerca/pdf/") else "text"
        if kind not in kinds or (source_filter and source_id not in source_filter):
            continue
        form = SearchForm(daily_page(seed).decode("utf-8"))
        normative = parse_qs(urlparse(seed).query).get("normativi") == ["true"]
        if normative and form.action:
            form.years = list(range(1861, datetime.now(timezone.utc).year + 1))
        if not form.action or not form.years:
            raise ValueError(f"unrecognized archive search form: {seed}")
        series = next((key for key, name in SERIES.items() if name in path.split("/")), None)
        sources.append({"id": source_id, "url": seed, "action": form.action,
                        "years": sorted(set(form.years)), "kind": kind,
                        "series": series, "mode": "acts" if normative else "issues"})
    return sources


def rss_updates(collector: Collector, *, series: tuple[str, ...] = tuple(SERIES)) -> dict:
    feeds = {}
    for code in series:
        url = f"{BASE}/rss/{code.upper()}"
        try:
            root = ET.fromstring(collector.get(url, refresh=True))
            channel = root.find("channel")
            if root.tag != "rss" or channel is None or not channel.findtext("link"):
                raise ValueError("unrecognized RSS feed")
            feeds[code] = {"url": url, "issue": canonical_url(channel.findtext("link", "")),
                             "acts": [canonical_url(item.findtext("link", ""))
                                      for item in channel.findall("item") if item.findtext("link")],
                             "checked_at": datetime.now(timezone.utc).isoformat()}
        except (ValueError, ET.ParseError, OSError) as exc:
            feeds[code] = {"url": url, "error": str(exc)}
    write_json(collector.destination / "rss.json", feeds)
    return feeds


def _signed_publication(url: str) -> bool:
    parsed = urlparse(url)
    return parsed.path.lower().endswith(".p7m") or any(
        value.lower().endswith(".p7m")
        for value in parse_qs(parsed.query).get("estensione", [])
    )


def result_links(html: str, kind: str, year: int) -> dict[str, str]:
    links = {}
    page = Page(html)
    for raw, label in page.links:
        path = urlparse(raw).path
        query = parse_qs(urlparse(raw).query)
        if kind == "pdf" and path in {"/do/gazzetta/downloadPdf", "/do/ruan/downloadPdf"}:
            if _signed_publication(raw):
                continue
            published = query.get("dataPubblicazioneGazzetta", query.get("anno", [""]))[0]
            if not published.startswith(str(year)):
                raise ValueError(f"archive search returned another year: {raw}")
            links[canonical_url(raw)] = "pdf"
        elif kind == "text" and path.startswith("/gazzetta/") and "caricaDettaglio" in path:
            if not query.get("dataPubblicazioneGazzetta", [""])[0].startswith(str(year)):
                raise ValueError(f"archive search returned another year: {raw}")
            links[canonical_url(raw)] = "issue"
        if any(word in label.casefold() for word in ("successiva", "successivo", "ultima pagina")):
            raise ValueError("paginated archive response requires explicit pagination support")
    if not links and not any(marker in html.casefold() for marker in (
            "nessun risultato", "nessuna gazzetta", "non sono stati trovati", "non sono state trovate",
            "la ricerca effettuata non ha prodotto risultati")):
        raise ValueError("unrecognized or empty archive results; coverage not advanced")
    return links


def _database(destination: Path) -> sqlite3.Connection:
    db = sqlite3.connect(destination / "archive.sqlite")
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS publications (
            url TEXT PRIMARY KEY, kind TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            path TEXT, sha256 TEXT, bytes INTEGER, metadata TEXT, error TEXT
        );
        CREATE TABLE IF NOT EXISTS windows (
            source TEXT NOT NULL, year INTEGER NOT NULL, status TEXT NOT NULL,
            checked_at TEXT, error TEXT, PRIMARY KEY(source,year)
        );
        CREATE TABLE IF NOT EXISTS window_items (
            source TEXT NOT NULL, year INTEGER NOT NULL, url TEXT NOT NULL,
            PRIMARY KEY(source,year,url)
        );
        CREATE TABLE IF NOT EXISTS acts (
            url TEXT PRIMARY KEY, status TEXT NOT NULL, record TEXT, error TEXT
        );
        CREATE TABLE IF NOT EXISTS issue_acts (
            issue_url TEXT NOT NULL, act_url TEXT NOT NULL, PRIMARY KEY(act_url, issue_url)
        );
    """)
    columns = {row["name"] for row in db.execute("PRAGMA table_info(acts)")}
    indexed = {"series": "TEXT", "urn": "TEXT", "articles": "INTEGER", "source_id": "TEXT"}
    if indexed.keys() - columns or not db.execute("PRAGMA user_version").fetchone()[0]:
        with db:
            db.execute("BEGIN")
            for name, kind in indexed.items():
                if name not in columns:
                    db.execute(f"ALTER TABLE acts ADD COLUMN {name} {kind}")
            db.execute("""
                WITH act_sources AS MATERIALIZED (
                    SELECT w.url, min(w.source) AS source
                    FROM window_items w JOIN publications p ON p.url=w.url
                    WHERE p.kind='act' GROUP BY w.url
                )
                UPDATE acts SET
                    series=coalesce(series, json_extract(record, '$.series')),
                    urn=coalesce(urn, json_extract(record, '$.urn')),
                    articles=coalesce(articles, json_extract(record, '$.articles')),
                    source_id=coalesce(source_id, json_extract(record, '$.source_id'),
                        (SELECT source FROM act_sources WHERE act_sources.url=acts.url))
                WHERE status='complete' AND json_valid(record)
                    AND (series IS NULL OR urn IS NULL OR articles IS NULL OR source_id IS NULL)
            """)
            db.execute("""
                UPDATE publications SET metadata=json_object(
                    'urn', json_extract(metadata, '$.act.urn'),
                    'series', json_extract(metadata, '$.act.series'),
                    'articles', json_extract(metadata, '$.act.articles'))
                WHERE kind='act' AND metadata IS NOT NULL AND json_type(metadata, '$.act')='object'
            """)
            db.execute("PRAGMA user_version=1")
    db.execute("CREATE INDEX IF NOT EXISTS acts_export ON acts(status, series, articles, urn, url)")
    return db


class ArchiveCheckpoint:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.items = 0
        self.last_commit = time.monotonic()

    def save(self, *, force: bool = False) -> None:
        self.items += 1
        now = time.monotonic()
        if force or self.items >= 50 or now - self.last_commit >= 2:
            self.db.commit()
            self.last_commit = now
            self.items = 0


def normative_links(collector: Collector, source: dict, year: int) -> dict[str, str]:
    """Split searches over 500 hits; replay POST filters for every pagination request."""
    collector.get(source["url"], refresh=True)
    found: dict[str, str] = {}
    expected_total: int | None = None
    pending = [(date(year, 1, 1), date(year, 12, 31))]
    while pending:
        start, end = pending.pop()
        data = {"attiNumerati": "true", "cerca": "Cerca",
                "giornoPubblicazioneDa": str(start.day), "mesePubblicazioneDa": str(start.month),
                "annoPubblicazioneDa": str(start.year), "giornoPubblicazioneA": str(end.day),
                "mesePubblicazioneA": str(end.month), "annoPubblicazioneA": str(end.year)}
        raw = collector.request(source["action"], data=data, refresh=year == datetime.now(timezone.utc).year)
        html = raw.decode("utf-8")
        total = re.search(r"(?:trovati|trovato|Risultati della ricerca:)\s+([\d.]+)\s+att[oi]", html)
        if not total:
            if "la ricerca effettuata non ha prodotto risultati" in html.casefold():
                continue
            raise ValueError("unrecognized normative search count; coverage not advanced")
        expected = int(total[1].replace(".", ""))
        if expected_total is None:
            expected_total = expected
        if expected > 500:
            if start == end:
                raise ValueError(f"more than 500 normative acts in one day: {start}")
            midpoint = start + (end - start) // 2
            pending.extend([(start, midpoint), (midpoint + timedelta(days=1), end)])
            continue
        pages = Page(html)
        links = {canonical_url(u) for u, _ in pages.links if "caricaDettaglioAtto/" in u}
        prefix = source["action"].rsplit("/", 1)[0] + "/"
        pagination = {official_url(u) for u, _ in pages.links
                      if urlparse(urljoin(BASE, u)).path.startswith(urlparse(prefix).path)
                      and re.fullmatch(r"\d+", urlparse(u).path.rsplit("/", 1)[-1])}
        for url in sorted(pagination):
            page = Page(collector.request(url, data=data, refresh=year == datetime.now(timezone.utc).year).decode("utf-8"))
            links.update(canonical_url(u) for u, _ in page.links if "caricaDettaglioAtto/" in u)
        if len(links) != expected:
            raise ValueError(f"normative pagination incomplete: {len(links)}/{expected} in {start}..{end}")
        for url in links:
            published = parse_qs(urlparse(url).query).get("atto.dataPubblicazioneGazzetta", [""])[0]
            if not start.isoformat() <= published <= end.isoformat():
                raise ValueError(f"normative search returned another interval: {url}")
            found[url] = "act"
    if expected_total is not None and len(found) != expected_total:
        raise ValueError(f"normative interval split incomplete: {len(found)}/{expected_total}")
    return found


def _discover_window(
    collector: Collector,
    source: dict,
    year: int,
    current_year: int,
    deadline_monotonic: float | None = None,
) -> dict[str, str]:
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise DeadlineReached("Gazzetta window discovery reached deadline")
    if source.get("mode") == "acts":
        return normative_links(collector, source, year)
    data = {"annoPubblicazione": str(year), "cerca": "Cerca"}
    raw = collector.request(
        source["action"],
        data=data,
        refresh=year == current_year,
        deadline_monotonic=deadline_monotonic,
    )
    return result_links(raw.decode("utf-8"), source["kind"], year)


def _discover_windows(
    stack: ExitStack,
    tasks: list[tuple[dict, int]],
    collector: Collector,
    current_year: int,
    deadline_monotonic: float | None,
    *,
    parallel: bool = True,
) -> list[tuple[dict, int, Future[dict[str, str]]]]:
    if not parallel or len(tasks) <= 1:
        # Execute lazily via a 1-worker executor? No, run inline in caller when sequential.
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        futures = [
            (
                source,
                year,
                pool.submit(
                    _discover_window, collector, source, year, current_year, deadline_monotonic
                ),
            )
            for source, year in tasks
        ]
    else:
        local = threading.local()

        def worker_collector() -> Collector:
            c = getattr(local, "collector", None)
            if c is None:
                c = Collector(
                    collector.destination,
                    pacer=collector.pacer,
                    cache_http=collector.cache_http,
                    fast_full_act=True,
                )
                local.collector = c
            return c

        def run_one(source: dict, year: int) -> dict[str, str]:
            return _discover_window(
                worker_collector(), source, year, current_year, deadline_monotonic
            )

        workers = max(1, min(DISCOVERY_WORKERS, len(tasks)))
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=workers))
        futures = [(source, year, pool.submit(run_one, source, year)) for source, year in tasks]

    def cancel_all() -> None:
        for _, _, future in futures:
            future.cancel()

    stack.callback(cancel_all)
    return futures


def verify_archive(db: sqlite3.Connection, destination: Path) -> int:
    """Audit the archived PDF and XML files and reopen windows that need repair."""
    from itertools import batched

    damaged = 0
    error = "disk verification failed"
    invalid_publications = array("q")
    hash_workers = min(4, max(1, os.cpu_count() or 1))
    with ThreadPoolExecutor(max_workers=hash_workers) as hash_pool:
        pub_rows = db.execute("""
            SELECT rowid,path,sha256 FROM publications p WHERE status='complete' AND
                (kind='pdf' OR (kind='act' AND NOT EXISTS (SELECT 1 FROM acts a WHERE a.url=p.url)))
        """)
        for batch in batched(pub_rows, 256):
            if len(batch) > 16 and hash_workers > 1:
                digests = list(hash_pool.map(lambda r: archive_sha256(destination, r["path"]), batch))
            else:
                digests = [archive_sha256(destination, r["path"]) for r in batch]
            for row, digest in zip(batch, digests, strict=True):
                if digest is None or digest != row["sha256"]:
                    damaged += 1
                    invalid_publications.append(row["rowid"])

        rows = db.execute("""
            SELECT rowid,url,series,json_extract(record,'$.path') AS path,
                json_extract(record,'$.xml_sha256') AS sha256,
                json_extract(record,'$.publication_date') AS published
            FROM acts WHERE status='complete' ORDER BY path
        """)
        invalid_acts = array("q")
        legacy_dates: dict[str, set[str]] = {}
        grouped = ((path, list(group)) for path, group in groupby(rows, key=lambda row: row["path"]))
        for batch in batched(grouped, 256):
            if len(batch) > 16 and hash_workers > 1:
                digests = list(hash_pool.map(lambda item: archive_sha256(destination, item[0]), batch))
            else:
                digests = [archive_sha256(destination, item[0]) for item in batch]
            for (_, records), digest in zip(batch, digests, strict=True):
                # Alternate official URLs can share the same XML destination.
                if digest is not None and any(digest == row["sha256"] for row in records):
                    continue
                damaged += 1
                for row in records:
                    invalid_acts.append(row["rowid"])
                    url = row["url"]
                    # Even a link to an absent issue suppresses the legacy fallback.
                    linked = False
                    for key, is_issue in db.execute("""
                        SELECT rowid, 0 FROM publications WHERE url=?
                        UNION ALL
                        SELECT p.rowid, 1 FROM issue_acts i
                        LEFT JOIN publications p ON p.url=i.issue_url WHERE i.act_url=?
                    """, (url, url)):
                        linked |= bool(is_issue)
                        if key is not None:
                            invalid_publications.append(key)
                    series = SERIES.get(row["series"])
                    if not linked and series and row["published"]:
                        legacy_dates.setdefault(series, set()).add(f"{row['published']}&")

    # Legacy checkpoints lack issue links. Scan each affected series once,
    # matching the original raw date substring including its trailing delimiter.
    for series, dates in legacy_dates.items():
        lengths = {len(value) for value in dates}
        for issue in db.execute("""
            SELECT rowid,url FROM publications
            WHERE kind='issue' AND status='complete' AND url GLOB ?
        """, (f"{BASE}/gazzetta/{series}/caricaDettaglio?*",)):
            url = issue["url"] + "&"
            if any(
                url[match.end():match.end() + size] in dates
                for match in re.finditer("dataPubblicazioneGazzetta=", url)
                for size in lengths
            ):
                invalid_publications.append(issue["rowid"])

    # The runner can commit on interruption. Apply or roll back all invalidations together.
    with db:
        db.executemany("UPDATE acts SET status='pending',error=? WHERE rowid=?",
                       ((error, key) for key in invalid_acts))
        db.executemany("UPDATE publications SET status='pending',error=? WHERE rowid=?",
                       ((error, key) for key in invalid_publications))
        db.execute("""UPDATE windows SET status='pending' WHERE EXISTS (
            SELECT 1 FROM window_items w JOIN publications p ON p.url=w.url
            WHERE w.source=windows.source AND w.year=windows.year AND p.kind<>'p7m'
                AND p.status NOT IN ('complete','non_textual','covered_by_normattiva'))""")
    return damaged


def prune_http_cache(destination: Path, *, min_age_hours: int = 24) -> dict[str, int]:
    """Delete stale raw HTML files from acquisition/http after XML extraction."""
    http_dir = destination / "http"
    if not http_dir.is_dir():
        return {"removed_files": 0, "reclaimed_bytes": 0}
    cutoff = time.time() - max(0, min_age_hours) * 3600
    removed = 0
    reclaimed = 0
    with os.scandir(http_dir) as entries:
        for entry in entries:
            if not entry.is_file(follow_symlinks=False):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
                if min_age_hours == 0 or st.st_mtime <= cutoff:
                    os.unlink(entry.path)
                    removed += 1
                    reclaimed += st.st_size
            except OSError:
                continue
    if removed:
        logger.info(
            "Pruned %d cached Gazzetta HTTP files (%.1f MB reclaimed)",
            removed, reclaimed / (1024 * 1024),
        )
    return {"removed_files": removed, "reclaimed_bytes": reclaimed}


def compact_archive_db(destination: Path) -> dict[str, int]:
    """Trim redundant resource lists from full-act print records and VACUUM archive.sqlite."""
    db_path = destination / "archive.sqlite"
    if not db_path.is_file():
        return {"updated_rows": 0, "bytes_before": 0, "bytes_after": 0}
    bytes_before = db_path.stat().st_size
    updated = 0
    db = _database(destination)
    try:
        rows = db.execute(
            "SELECT rowid, record FROM acts WHERE status='complete' AND record IS NOT NULL"
        )
        batch: list[tuple[str, int]] = []
        for row in rows:
            try:
                rec = json.loads(row["record"])
            except ValueError:
                continue
            resources = rec.get("resources")
            if isinstance(resources, list) and len(resources) > 1:
                compact = [r for r in resources if r.get("format") == "pdf"]
                if not compact:
                    compact = resources[:1]
                if len(compact) != len(resources):
                    rec["resources"] = compact
                    batch.append((json.dumps(rec, ensure_ascii=False, separators=(",", ":")), row["rowid"]))
            if len(batch) >= 1000:
                with db:
                    db.executemany("UPDATE acts SET record=? WHERE rowid=?", batch)
                updated += len(batch)
                batch.clear()
        if batch:
            with db:
                db.executemany("UPDATE acts SET record=? WHERE rowid=?", batch)
            updated += len(batch)
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("VACUUM")
    finally:
        db.close()
    bytes_after = db_path.stat().st_size
    return {"updated_rows": updated, "bytes_before": bytes_before, "bytes_after": bytes_after}


def backfill_s3_metadata(destination: Path, *, apply: bool = False) -> dict[str, Any]:
    """Backfill `is_normative` and normalized `s3_metadata` for completed `s3` acts.

    Opens `archive.sqlite` read-only when `apply=False` (dry-run). Idempotent when `apply=True`.
    """
    db_path = destination / "archive.sqlite"
    if not db_path.is_file():
        raise FileNotFoundError(f"Gazzetta archive database not found: {db_path}")

    stats: dict[str, Any] = {
        "applied": bool(apply),
        "total": 0,
        "updated_rows": 0,
        "is_normative_backfilled": 0,
        "is_normative_true": 0,
        "is_normative_false": 0,
        "with_ente": 0,
        "by_ente_tipo": {"regione": 0, "provincia_autonoma": 0},
        "with_bur_date": 0,
        "with_bur_number": 0,
        "with_bur_both": 0,
        "with_doc_date": 0,
        "doc_date_recovered": 0,
        "with_doc_number": 0,
        "doc_number_recovered": 0,
        "with_nir_urn_candidate": 0,
        "missing_xml": 0,
    }

    conn: sqlite3.Connection
    if apply:
        conn = _database(destination)
    else:
        conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row

    with closing(conn) as db:
        rows = db.execute(
            "SELECT rowid, record FROM acts WHERE series='s3' AND status='complete' ORDER BY rowid"
        )
        batch: list[tuple[str, int]] = []
        for row in rows:
            try:
                rec = json.loads(row["record"])
            except (TypeError, ValueError):
                continue
            stats["total"] += 1
            xml_text: str | None = None
            rel_path = rec.get("path")
            if isinstance(rel_path, str) and rel_path:
                xml_file = destination / rel_path
                if xml_file.is_file():
                    xml_text = xml_file.read_text(encoding="utf-8", errors="replace")
                else:
                    stats["missing_xml"] += 1
            else:
                stats["missing_xml"] += 1

            is_norm = is_normative_act_type(rec.get("type"))
            if rec.get("is_normative") is None:
                stats["is_normative_backfilled"] += 1
            if is_norm:
                stats["is_normative_true"] += 1
            else:
                stats["is_normative_false"] += 1

            had_date = bool(str(rec.get("date") or "").strip())
            had_number = bool(str(rec.get("number") or "").strip())
            meta = extract_s3_metadata(rec, xml_text)

            if meta["ente_tipo"]:
                stats["with_ente"] += 1
                stats["by_ente_tipo"][meta["ente_tipo"]] += 1
            if meta["bur_date"]:
                stats["with_bur_date"] += 1
            if meta["bur_number"]:
                stats["with_bur_number"] += 1
            if meta["bur_date"] and meta["bur_number"]:
                stats["with_bur_both"] += 1
            if meta["doc_date"]:
                stats["with_doc_date"] += 1
                if not had_date:
                    stats["doc_date_recovered"] += 1
            if meta["doc_number"]:
                stats["with_doc_number"] += 1
                if not had_number:
                    stats["doc_number_recovered"] += 1
            if meta["nir_urn_candidate"]:
                stats["with_nir_urn_candidate"] += 1

            updated_rec = dict(rec)
            updated_rec["is_normative"] = is_norm
            updated_rec["s3_metadata"] = meta
            if not had_date and meta["doc_date"]:
                updated_rec["date"] = meta["doc_date"]
            if not had_number and meta["doc_number"]:
                updated_rec["number"] = meta["doc_number"]

            if updated_rec != rec:
                stats["updated_rows"] += 1
                if apply:
                    batch.append((json.dumps(updated_rec, ensure_ascii=False), row["rowid"]))
                    if len(batch) >= 500:
                        with db:
                            db.executemany("UPDATE acts SET record=? WHERE rowid=?", batch)
                        batch.clear()
        if apply and batch:
            with db:
                db.executemany("UPDATE acts SET record=? WHERE rowid=?", batch)
    return stats


def _infer_series_from_url(url: str) -> str | None:
    parsed = urlparse(url)
    path_parts = [part for part in parsed.path.split("/") if part]
    if len(path_parts) >= 2 and path_parts[0] == "atto":
        for code, name in SERIES.items():
            if path_parts[1] == name:
                return code
    if len(path_parts) >= 6 and path_parts[0] == "eli" and path_parts[1] == "id":
        code = path_parts[5].lower()
        if code in SERIES:
            return code
    return None


def drain_pending_acts(
    destination: Path,
    *,
    series_filter: tuple[str, ...] = (),
    max_acts: int | None = None,
    text_workers: int = DEFAULT_TEXT_WORKERS,
    deadline_monotonic: float | None = None,
) -> dict[str, Any]:
    """Explicitly drain orphan/pending rows in `acts` without touching window discovery."""
    import fcntl

    if max_acts is not None and max_acts < 1:
        raise ValueError("max_acts must be positive")
    if text_workers < 1 or text_workers > MAX_TEXT_WORKERS:
        raise ValueError(f"text_workers must be between 1 and {MAX_TEXT_WORKERS}")
    destination.mkdir(parents=True, exist_ok=True)
    with (destination / ".archive.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db = _database(destination)
        checkpoint = ArchiveCheckpoint(db)
        completed = 0
        non_textual = 0
        missing = 0
        failed = 0
        deadline_hit = False
        try:
            sql = "SELECT url, series, source_id FROM acts WHERE status='pending'"
            params: list[Any] = []
            if series_filter:
                placeholders = ",".join("?" for _ in series_filter)
                sql += f" AND series IN ({placeholders})"
                params.extend(series_filter)
            sql += " ORDER BY url"
            if max_acts is not None:
                sql += " LIMIT ?"
                params.append(max_acts)
            pending_rows = db.execute(sql, params).fetchall()
            found = len(pending_rows)
            if found:
                pacer = PDFRequestPacer(interval=DEFAULT_TEXT_INTERVAL, rate_increment=1.0)
                collector = Collector(
                    destination, pacer=pacer, cache_http=False, fast_full_act=True,
                )
                for row in pending_rows:
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        deadline_hit = True
                        break
                    act_url = row["url"]
                    series = row["series"] or _infer_series_from_url(act_url) or "sg"
                    source_id = row["source_id"]
                    try:
                        _acquire_archived_act(
                            collector,
                            db,
                            act_url,
                            series,
                            source_id,
                            deadline_monotonic=deadline_monotonic,
                        )
                        completed += 1
                    except DeadlineReached:
                        deadline_hit = True
                        break
                    except NonTextualPublication:
                        non_textual += 1
                    except MissingPublication:
                        missing += 1
                    except Exception:
                        failed += 1
                    checkpoint.save()
                checkpoint.save(force=True)
            remaining = db.execute(
                "SELECT count(*) FROM acts WHERE status='pending'"
            ).fetchone()[0]
            return {
                "found": found,
                "completed": completed,
                "non_textual": non_textual,
                "missing": missing,
                "failed": failed,
                "remaining": remaining,
                "stopped_by_deadline": deadline_hit,
            }
        finally:
            try:
                db.commit()
            finally:
                db.close()


class PDFRequestPacer:
    """Share AIMD request spacing, server backoff, and gradual recovery across worker threads."""
    def __init__(
        self,
        interval: float = 1.0,
        *,
        min_interval: float | None = None,
        max_interval: float = 30.0,
        recovery_window: int = 20,
        recovery_factor: float = 0.85,
        rate_increment: float | None = None,
    ):
        self.interval = interval
        self.min_interval = interval if min_interval is None else min_interval
        self.max_interval = max_interval
        self.recovery_window = max(1, recovery_window)
        self.recovery_factor = recovery_factor
        self.rate_increment = rate_increment
        self.blocked = False
        self.next_request = 0.0
        self._clean_streak = 0
        self.lock = threading.Lock()

    def wait(self, *, deadline_monotonic: float | None = None) -> None:
        while True:
            with self.lock:
                now = time.monotonic()
                if deadline_monotonic is not None and now >= deadline_monotonic:
                    raise DeadlineReached("request pacer reached deadline")
                if self.blocked:
                    raise ValueError("Gazzetta requests stopped after upstream rejection")
                delay = self.next_request - now
                if delay <= 0:
                    self.next_request = now + self.interval
                    return
            if deadline_monotonic is not None and now + delay >= deadline_monotonic:
                raise DeadlineReached("request pacer sleep would exceed deadline")
            time.sleep(delay)

    def backoff(self, retry_after: str | None = None, *, blocked: bool = False) -> None:
        delay = 0.0
        if retry_after:
            try:
                delay = Retry().parse_retry_after(retry_after)
            except InvalidHeader:
                pass
        with self.lock:
            self.blocked |= blocked
            self._clean_streak = 0
            self.interval = min(self.max_interval, self.interval * 2)
            self.next_request = max(self.next_request, time.monotonic() + max(delay, self.interval, 1.0))

    def on_success(self) -> None:
        """Gradually recover pacing interval after consecutive clean 200 responses."""
        with self.lock:
            if self.interval <= self.min_interval:
                return
            self._clean_streak += 1
            if self._clean_streak >= self.recovery_window:
                # Text traffic adds a fixed number of requests/s per clean window.
                recovered = (
                    1 / (1 / self.interval + self.rate_increment)
                    if self.rate_increment is not None
                    else self.interval * self.recovery_factor
                )
                self.interval = max(self.min_interval, recovered)
                self._clean_streak = 0


def download_publication(collector: Collector, url: str, kind: str,
                         *, pacer: PDFRequestPacer | None = None) -> dict:
    if kind != "pdf" or _signed_publication(url):
        raise ValueError("only unsigned PDF publications are downloaded")
    url = official_url(url)
    target = collector.destination / "publications" / (hashlib.sha256(url.encode()).hexdigest() + "." + kind)
    target.parent.mkdir(exist_ok=True)
    # A stopped process may have completed the atomic file write before its SQLite commit.
    if target.is_file():
        if target.stat().st_size > 1024 ** 3:
            raise ValueError(f"publication exceeds 1 GiB safety limit: {url}")
        digest = hashlib.sha256()
        with target.open("rb") as stream:
            header = stream.read(5)
            stream.seek(0)
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
            stream.seek(max(0, target.stat().st_size - 65536))
            complete = b"%%EOF" in stream.read()
        if header == b"%PDF-" and complete:
            return {"path": str(target.relative_to(collector.destination)), "sha256": digest.hexdigest(),
                    "bytes": target.stat().st_size,
                    "acquired_at": datetime.fromtimestamp(target.stat().st_mtime, timezone.utc).isoformat(),
                    "source_url": url, "resolved_url": None, "text_status": "not_extracted",
                    "signature_verified": False}
    temporary = target.with_suffix(target.suffix + ".partial")
    current = url
    retries = 0
    try:
        for _ in range(5):
            if pacer:
                pacer.wait()
            with collector.session.get(official_url(current), stream=True, timeout=(10, 120),
                                       allow_redirects=False) as response:
                if response.is_redirect:
                    redirect = urljoin(current, response.headers["Location"])
                    if urlparse(redirect).path == "/gazzetta/pdf/notFound":
                        canonical_url(redirect)  # The official missing-PDF redirect can use HTTP.
                        raise MissingPublication(f"PDF not found: {url} redirects to {redirect}")
                    if _signed_publication(redirect):
                        raise ValueError("only unsigned PDF publications are downloaded")
                    current = official_url(redirect)
                    continue
                if pacer and response.status_code in {429, 500, 502, 503, 504}:
                    pacer.backoff(response.headers.get("Retry-After"))
                    retries += 1
                    if retries < 3:
                        continue
                response.raise_for_status()
                digest, size = hashlib.sha256(), 0
                header, tail = b"", b""
                with temporary.open("wb") as stream:
                    for block in response.iter_content(1024 * 1024):
                        if not header:
                            header = block[:4096]
                            reject_error_page(header, url)
                            if kind == "pdf" and not header.startswith(b"%PDF-"):
                                raise ValueError(f"archive download is not a PDF: {url}")
                        size += len(block)
                        if size > 1024 ** 3:
                            raise ValueError(f"publication exceeds 1 GiB safety limit: {url}")
                        stream.write(block)
                        digest.update(block)
                        tail = (tail + block)[-65536:]
                if not size or (kind == "pdf" and b"%%EOF" not in tail):
                    raise ValueError(f"empty or truncated archive download: {url}")
                temporary.replace(target)
                time.sleep(0.5)
                return {"path": str(target.relative_to(collector.destination)),
                        "sha256": digest.hexdigest(), "bytes": size,
                        "acquired_at": datetime.now(timezone.utc).isoformat(),
                        "source_url": url, "resolved_url": current,
                        "text_status": "not_extracted", "signature_verified": False}
        raise ValueError("too many archive download redirects")
    finally:
        temporary.unlink(missing_ok=True)


def pdf_download_results(
    destination: Path, rows: list, workers: int, pacer: PDFRequestPacer,
    *, deadline_monotonic: float | None = None,
):
    sessions = threading.local()

    def download(row):
        if not hasattr(sessions, "collector"):
            sessions.collector = Collector(destination)
            # Retries must pass through the shared pacer, not happen inside urllib3.
            sessions.collector.session.mount("https://", HTTPAdapter(max_retries=0))
        for attempt in range(3):
            try:
                return download_publication(sessions.collector, row["url"], "pdf", pacer=pacer), None
            except requests.HTTPError as exc:
                return None, exc
            except requests.RequestException as exc:
                pacer.backoff()
                if attempt == 2:
                    return None, exc
            except Exception as exc:
                return None, exc
        raise AssertionError("network retries exhausted without a result")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending: dict = {}
        position = failures = 0
        while position < len(rows) or pending:
            while failures < 3 and position < len(rows) and len(pending) < workers:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    break
                if shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                    if not pending:
                        raise OSError("less than 20 GiB free; archive paused without deleting data")
                    break
                row = rows[position]
                pending[pool.submit(download, row)] = row
                position += 1
            if not pending:
                break
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in completed:
                row = pending.pop(future)
                info, error = future.result()
                failures += error is not None and not isinstance(error, MissingPublication)
                drained = not pending and (
                    position == len(rows)
                    or failures >= 3
                    or (deadline_monotonic is not None and time.monotonic() >= deadline_monotonic)
                )
                yield row, info, error, drained


def _fetch_act_record(
    collector: Collector,
    url: str,
    series: str,
    *,
    deadline_monotonic: float | None = None,
) -> dict:
    try:
        if deadline_monotonic is not None:
            return collector.acquire_act(url, series, deadline_monotonic=deadline_monotonic)
        return collector.acquire_act(url, series)
    except requests.HTTPError as exc:
        response = exc.response
        if response is None or response.status_code != 400:
            raise
        reject_error_page(response.content, response.url or url, status_code=response.status_code)
        raise MissingPublication(f"HTTP 400 acquiring act {url}: {exc}") from exc


def _record_act_success(
    db: sqlite3.Connection, url: str, series: str, source_id: str | None, record: dict,
) -> None:
    db.execute("""
        INSERT OR REPLACE INTO acts(url,status,record,series,urn,articles,source_id)
        VALUES (?,'complete',?,?,?,?,?)
    """, (url, json.dumps(record), series, record.get("urn"), record.get("articles"), source_id))


def _record_act_failure(
    db: sqlite3.Connection, url: str, series: str, source_id: str | None, exc: Exception,
) -> None:
    if isinstance(exc, NonTextualPublication):
        status = "non_textual"
    elif isinstance(exc, MissingPublication):
        status = "missing"
    else:
        status = "failed"
    db.execute(
        "INSERT OR REPLACE INTO acts(url,status,error,series,source_id) VALUES (?,?,?,?,?)",
        (url, status, str(exc), series, source_id),
    )


def _act_already_complete(
    destination: Path, db: sqlite3.Connection, url: str, source_id: str | None = None,
) -> dict | None:
    previous = db.execute(
        "SELECT record,source_id FROM acts WHERE url=? AND status='complete'", (url,),
    ).fetchone()
    if not previous:
        return None
    record: dict = json.loads(previous[0])
    path = destination / record["path"]
    size = record.get("xml_bytes")
    if matches_archive_size(path, size):
        if source_id is not None and previous["source_id"] is None:
            db.execute("UPDATE acts SET source_id=? WHERE url=?", (source_id, url))
        return record
    return None


def _complete_acts_batch(
    destination: Path,
    db: sqlite3.Connection,
    urls: list[str],
    source_id: str | None = None,
) -> set[str]:
    """Return the subset of urls already complete on disk, using batched SQLite lookups."""
    complete: set[str] = set()
    update_source: list[tuple[str, str]] = []
    for offset in range(0, len(urls), 500):
        chunk = urls[offset : offset + 500]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"SELECT url, record, source_id FROM acts WHERE status='complete' AND url IN ({placeholders})",
            chunk,
        ).fetchall()
        for row in rows:
            record: dict = json.loads(row["record"])
            path = destination / record["path"]
            size = record.get("xml_bytes")
            if matches_archive_size(path, size):
                complete.add(row["url"])
                if source_id is not None and row["source_id"] is None:
                    update_source.append((source_id, row["url"]))
    if update_source:
        db.executemany("UPDATE acts SET source_id=? WHERE url=?", update_source)
    return complete


def _acquire_archived_act(
    collector: Collector,
    db: sqlite3.Connection,
    url: str,
    series: str,
    source_id: str | None = None,
    *,
    deadline_monotonic: float | None = None,
) -> dict:
    if existing := _act_already_complete(collector.destination, db, url, source_id):
        return existing
    try:
        record = _fetch_act_record(collector, url, series, deadline_monotonic=deadline_monotonic)
    except DeadlineReached:
        raise
    except Exception as exc:
        _record_act_failure(db, url, series, source_id, exc)
        raise
    _record_act_success(db, url, series, source_id, record)
    return record


def _graphical_issue_link(link: str, label: str, identity: dict[str, list[str]], series: str) -> bool:
    parsed = urlparse(link)
    if parsed.path == "/gu/vediPermalink":
        query = parse_qs(parsed.query)
        matches_issue = (all(identity.get(key) and query.get(key) == identity[key]
                             for key in ("dataPubblicazioneGazzetta", "numeroGazzetta"))
                         and query.get("tipoSerie") == [SERIES[series]])
        if matches_issue:
            canonical_url(link)
        return matches_issue
    direct_pdf = (parsed.path == "/do/gazzetta/downloadPdf"
                  or parsed.path.endswith("/caricaPdf")
                  or (parsed.path.startswith("/do/gazzetta/") and parsed.path.endswith("/pdfPaginato")))
    # The generic "Formato Grafico PDF" navigation link appears on unrelated pages too.
    linked_pdf = (parsed.path not in {"", "/", "/caricaHtml"}
                  and any(text in label.casefold() for text in ("visualizza pdf", "formato grafico")))
    if direct_pdf or linked_pdf:
        canonical_url(link)
        return True
    return False


def _fetch_issue_acts(
    collector: Collector,
    url: str,
    series: str,
    *,
    deadline_monotonic: float | None = None,
) -> tuple[list[str], list[str]]:
    """Fetch an issue page (plus any linked supplements) and return (sorted_acts, sorted_pages)."""
    pending = [url]
    visited: set[str] = set()
    acts: set[str] = set()
    identity = parse_qs(urlparse(url).query)
    while pending:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise DeadlineReached("Gazzetta issue discovery reached deadline")
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        raw = (
            collector.request(current, deadline_monotonic=deadline_monotonic)
            if deadline_monotonic is not None
            else collector.get(current)
        )
        reject_error_page(raw, current)
        html = raw.decode("utf-8")
        if re.search(r"<(?:title|h1)\b[^>]*>[^<]*\b(?:manutenzione|maintenance|service unavailable"
                     r"|access denied|request rejected|errore)\b", html, flags=re.IGNORECASE):
            raise ValueError(f"Gazzetta issue error page: {current}")
        page = Page(html)
        page_acts = {canonical_url(u) for u, _ in page.links if "caricaDettaglioAtto/" in u}
        supplements = []
        for link, _ in page.links:
            query = parse_qs(urlparse(link).query)
            if (urlparse(link).path.startswith("/gazzetta/") and "caricaDettaglio" in link
                    and all(identity.get(k) and query.get(k) == identity[k] for k in (
                        "dataPubblicazioneGazzetta", "numeroGazzetta"))):
                linked = canonical_url(link)
                if linked not in visited:
                    supplements.append(linked)
        if not page_acts and not supplements and not any(
                _graphical_issue_link(link, label, identity, series) for link, label in page.links):
            raise ValueError(f"issue has no recognizable acts: {current}")
        acts.update(page_acts)
        pending.extend(supplements)
    if not acts:
        raise NonTextualPublication(f"official issue has no article text links: {url}")
    return sorted(acts), sorted(visited)


def _parallel_act_fetches(
    destination: Path,
    urls: list[str],
    series: str,
    workers: int,
    pacer: PDFRequestPacer,
    *,
    deadline_monotonic: float | None = None,
    cache_http: bool = False,
    fast_full_act: bool = True,
):
    sessions = threading.local()

    def fetch(act_url: str) -> tuple[dict | None, Exception | None]:
        if not hasattr(sessions, "collector"):
            sessions.collector = Collector(
                destination, pacer=pacer, cache_http=cache_http, fast_full_act=fast_full_act,
            )
        try:
            return _fetch_act_record(
                sessions.collector, act_url, series, deadline_monotonic=deadline_monotonic,
            ), None
        except Exception as exc:
            return None, exc

    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending: dict = {}
        position = 0
        abort = False
        while position < len(urls) or pending:
            while not abort and position < len(urls) and len(pending) < workers:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    abort = True
                    break
                act_url = urls[position]
                pending[pool.submit(fetch, act_url)] = act_url
                position += 1
            if not pending:
                break
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in completed:
                act_url = pending.pop(future)
                record, error = future.result()
                if error is not None and not isinstance(error, (MissingPublication, NonTextualPublication)):
                    abort = True
                yield act_url, record, error


def acquire_issue(
    collector: Collector,
    db: sqlite3.Connection,
    url: str,
    series: str,
    *,
    source_id: str | None = None,
    text_workers: int = 1,
    text_pacer: PDFRequestPacer | None = None,
    skip_normattiva: set[tuple[str, str]] | None = None,
    deadline_monotonic: float | None = None,
) -> dict:
    ordered_acts, issue_pages = _fetch_issue_acts(
        collector, url, series, deadline_monotonic=deadline_monotonic,
    )
    db.executemany("INSERT OR IGNORE INTO issue_acts(issue_url,act_url) VALUES (?,?)",
                   ((url, act) for act in ordered_acts))
    checkpoint = ArchiveCheckpoint(db)
    missing: list[str] = []
    skipped_normattiva = 0
    to_fetch: list[str] = []
    deadline_hit = False
    try:
        already_complete = _complete_acts_batch(collector.destination, db, ordered_acts, source_id)
        for act in ordered_acts:
            if act in already_complete:
                continue
            if skip_normattiva and (act_id := _act_url_identity(act)) and act_id in skip_normattiva:
                db.execute(
                    "INSERT OR REPLACE INTO acts(url,status,error,series,source_id) "
                    "VALUES (?,'covered_by_normattiva',NULL,?,?)",
                    (act, series, source_id),
                )
                skipped_normattiva += 1
                checkpoint.save()
                continue
            to_fetch.append(act)

        if text_workers > 1 and len(to_fetch) > 1:
            pacer = text_pacer or PDFRequestPacer(interval=DEFAULT_TEXT_INTERVAL, rate_increment=1.0)
            first_failure: Exception | None = None
            for act, record, error in _parallel_act_fetches(
                collector.destination, to_fetch, series, text_workers, pacer,
                deadline_monotonic=deadline_monotonic,
            ):
                if isinstance(error, DeadlineReached):
                    deadline_hit = True
                    continue
                if error is not None:
                    _record_act_failure(db, act, series, source_id, error)
                    if isinstance(error, MissingPublication):
                        missing.append(str(error))
                    elif isinstance(error, NonTextualPublication):
                        logger.info("Skipping non-textual act in %s: %s", url, error)
                    elif first_failure is None:
                        first_failure = error
                elif record is not None:
                    _record_act_success(db, act, series, source_id, record)
                checkpoint.save()
            if first_failure is not None:
                raise ValueError(f"Act failed in {url}: {first_failure}") from first_failure
        else:
            for act in to_fetch:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    deadline_hit = True
                    break
                try:
                    _acquire_archived_act(
                        collector, db, act, series, source_id,
                        deadline_monotonic=deadline_monotonic,
                    )
                except DeadlineReached:
                    deadline_hit = True
                    break
                except MissingPublication as exc:
                    missing.append(str(exc))
                except NonTextualPublication as exc:
                    logger.info("Skipping non-textual act in %s: %s", url, exc)
                except Exception as exc:
                    raise ValueError(f"Act failed in {url}: {exc}") from exc
                checkpoint.save()
    finally:
        checkpoint.save(force=True)
    if deadline_hit:
        raise DeadlineReached(f"Deadline reached while acquiring {url}")
    if missing:
        raise MissingPublication(f"{len(missing)} acts missing in {url}: {missing[0]}")
    return {
        "acts": len(ordered_acts),
        "skipped_normattiva": skipped_normattiva,
        "issue_pages": issue_pages,
    }


_DEFAULT_ACQUIRE_ISSUE = acquire_issue


def _load_normattiva_skip_set(
    normattiva_reference: Path | None, destination: Path,
) -> set[tuple[str, str]]:
    """Load Normattiva (code, publication_date) skip set with on-disk fingerprint caching."""
    if normattiva_reference is None:
        return set()
    from .hf_publish import IDENTITY_FILE, normattiva_identity_index

    if (normattiva_reference.is_file() or (normattiva_reference / IDENTITY_FILE).is_file()
            or (normattiva_reference / "corpus.sqlite").is_file()):
        # The release already has a covering index. Avoid a second, possibly stale cache.
        return set(normattiva_identity_index(normattiva_reference))
    if not (normattiva_reference / "atti").is_dir():
        return set()
    fingerprint: dict[str, str | int] | None = None
    for marker in ("manifest.json", "urn-index.json"):
        marker_path = normattiva_reference / marker
        if marker_path.is_file():
            stat = marker_path.stat()
            fingerprint = {
                "reference": str(normattiva_reference.resolve()),
                "marker": marker,
                "mtime_ns": stat.st_mtime_ns,
                "size": stat.st_size,
            }
            break
    cache_path = destination / ".normattiva-identities-cache.json"
    if fingerprint is not None:
        cached = load_json(cache_path)
        if isinstance(cached, dict) and cached.get("fingerprint") == fingerprint:
            pairs = cached.get("identities")
            if isinstance(pairs, list):
                result = {(item[0], item[1]) for item in pairs if isinstance(item, list) and len(item) == 2}
                if result:
                    logger.info(
                        "Gazzetta archive loaded %d cached Normattiva identities for overlap skip",
                        len(result),
                    )
                return result
    identities = set(normattiva_identity_index(normattiva_reference))
    if fingerprint is not None:
        destination.mkdir(parents=True, exist_ok=True)
        write_json(cache_path, {
            "fingerprint": fingerprint,
            "identities": [[code, pub] for code, pub in sorted(identities)],
        })
    if identities:
        logger.info(
            "Gazzetta archive loaded %d Normattiva identities for overlap skip",
            len(identities),
        )
    return identities


def _acquire_issues_pipelined(
    destination: Path,
    db: sqlite3.Connection,
    checkpoint: ArchiveCheckpoint,
    pending_rows: list,
    source: dict,
    year: int,
    *,
    text_workers: int,
    text_pacer: PDFRequestPacer,
    skip_normattiva: set[tuple[str, str]],
    deadline_monotonic: float | None,
    on_issue_done: Callable[[], None],
) -> tuple[int, int, str | None, bool]:
    """Acquire multiple text issues using one persistent worker pool and cross-issue act batching."""
    series = source["series"]
    source_id = source["id"]
    batch_size = max(text_workers * 4, 16)
    downloaded = 0
    failures = 0
    first_error: str | None = None
    deadline_hit = False
    sessions = threading.local()

    def worker_collector() -> Collector:
        if not hasattr(sessions, "collector"):
            sessions.collector = Collector(
                destination, pacer=text_pacer, cache_http=False, fast_full_act=True,
            )
        return sessions.collector

    def discover_issue(issue_url: str) -> tuple[list[str] | None, list[str] | None, Exception | None]:
        try:
            acts, pages = _fetch_issue_acts(
                worker_collector(), issue_url, series, deadline_monotonic=deadline_monotonic,
            )
            return acts, pages, None
        except Exception as exc:
            return None, None, exc

    def fetch_act(act_url: str) -> tuple[dict | None, Exception | None]:
        try:
            return _fetch_act_record(
                worker_collector(), act_url, series, deadline_monotonic=deadline_monotonic,
            ), None
        except Exception as exc:
            return None, exc

    def mark_issue_complete(issue_url: str, metadata: dict) -> None:
        nonlocal downloaded
        db.execute(
            "UPDATE publications SET status='complete',path=NULL,sha256=NULL,bytes=NULL,"
            "metadata=?,error=NULL WHERE url=?",
            (json.dumps(metadata), issue_url),
        )
        downloaded += 1
        on_issue_done()
        logger.info("Archived %s %s (%s)", source_id, year, downloaded)

    def mark_issue_status(issue_url: str, status: str, error_msg: str) -> None:
        db.execute(
            "UPDATE publications SET status=?,path=NULL,sha256=NULL,bytes=NULL,metadata=NULL,error=? "
            "WHERE url=?",
            (status, error_msg, issue_url),
        )
        on_issue_done()

    with ThreadPoolExecutor(max_workers=text_workers) as pool:
        for offset in range(0, len(pending_rows), batch_size):
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                deadline_hit = True
                break
            if shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                raise OSError("less than 20 GiB free; archive paused without deleting data")

            batch = pending_rows[offset : offset + batch_size]
            # Stage A: discover issue pages (and any linked supplements) in parallel.
            issue_futures = {pool.submit(discover_issue, row["url"]): row for row in batch}
            discovered: list[tuple[str, list[str], list[str]]] = []
            for future, row in issue_futures.items():
                issue_url = row["url"]
                acts, pages, error = future.result()
                if isinstance(error, DeadlineReached):
                    deadline_hit = True
                    continue
                if isinstance(error, NonTextualPublication):
                    logger.info("Archive fascicle has graphical text only: %s", error)
                    mark_issue_status(issue_url, "non_textual", str(error))
                    continue
                if error is not None:
                    if not failures:
                        first_error = str(error)
                    failures += 1
                    mark_issue_status(issue_url, "failed", str(error))
                    logger.error("Archive publication failed: %s", error)
                    continue
                assert acts is not None and pages is not None
                discovered.append((issue_url, acts, pages))

            if discovered:
                all_issue_act_pairs = [
                    (issue_url, act) for issue_url, acts, _ in discovered for act in acts
                ]
                db.executemany(
                    "INSERT OR IGNORE INTO issue_acts(issue_url,act_url) VALUES (?,?)",
                    all_issue_act_pairs,
                )
                unique_acts = list(dict.fromkeys(act for _, acts, _ in discovered for act in acts))
                already_complete = _complete_acts_batch(destination, db, unique_acts, source_id)

                issue_state: dict[str, dict] = {}
                act_to_issues: dict[str, list[str]] = {}
                batch_to_fetch: list[str] = []
                skipped_marked: set[str] = set()

                for issue_url, acts, pages in discovered:
                    remaining: set[str] = set()
                    skipped_normattiva = 0
                    for act in acts:
                        if act in already_complete:
                            continue
                        if skip_normattiva and (act_id := _act_url_identity(act)) and act_id in skip_normattiva:
                            if act not in skipped_marked:
                                db.execute(
                                    "INSERT OR REPLACE INTO acts(url,status,error,series,source_id) "
                                    "VALUES (?,'covered_by_normattiva',NULL,?,?)",
                                    (act, series, source_id),
                                )
                                skipped_marked.add(act)
                            skipped_normattiva += 1
                            continue
                        remaining.add(act)
                        if act not in act_to_issues:
                            act_to_issues[act] = []
                            batch_to_fetch.append(act)
                        act_to_issues[act].append(issue_url)

                    if not remaining:
                        mark_issue_complete(issue_url, {
                            "acts": len(acts),
                            "skipped_normattiva": skipped_normattiva,
                            "issue_pages": pages,
                        })
                    else:
                        issue_state[issue_url] = {
                            "remaining": remaining,
                            "total_acts": len(acts),
                            "skipped_normattiva": skipped_normattiva,
                            "issue_pages": pages,
                            "missing": [],
                            "failed": None,
                            "finalized": False,
                        }
                checkpoint.save(force=True)

                # Stage B: fetch all pending acts across the batch with full worker saturation.
                in_flight: dict = {}
                position = 0
                abort_batch = deadline_hit or bool(failures)
                while position < len(batch_to_fetch) or in_flight:
                    # Keep one wave queued while the SQLite writer commits on slow filesystems.
                    while (not abort_batch and position < len(batch_to_fetch)
                           and len(in_flight) < 2 * text_workers):
                        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                            deadline_hit = True
                            abort_batch = True
                            break
                        act_url = batch_to_fetch[position]
                        in_flight[pool.submit(fetch_act, act_url)] = act_url
                        position += 1
                    if not in_flight:
                        break
                    completed_futures, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                    for act_future in completed_futures:
                        act_url = in_flight.pop(act_future)
                        if act_future.cancelled():
                            continue
                        record, error = act_future.result()
                        if isinstance(error, DeadlineReached):
                            deadline_hit = True
                            abort_batch = True
                            continue
                        if error is not None:
                            _record_act_failure(db, act_url, series, source_id, error)
                            if not isinstance(error, (MissingPublication, NonTextualPublication)):
                                abort_batch = True
                        elif record is not None:
                            _record_act_success(db, act_url, series, source_id, record)

                        for issue_url in act_to_issues[act_url]:
                            state = issue_state[issue_url]
                            state["remaining"].discard(act_url)
                            if isinstance(error, MissingPublication):
                                state["missing"].append(str(error))
                            elif isinstance(error, NonTextualPublication):
                                pass
                            elif error is not None and state["failed"] is None:
                                state["failed"] = error

                            if not state["remaining"] and not state["finalized"]:
                                state["finalized"] = True
                                if state["failed"] is not None:
                                    err_msg = f"Act failed in {issue_url}: {state['failed']}"
                                    if not failures:
                                        first_error = err_msg
                                    failures += 1
                                    mark_issue_status(issue_url, "failed", err_msg)
                                    logger.error("Archive publication failed: %s", err_msg)
                                elif state["missing"]:
                                    err_msg = (
                                        f"{len(state['missing'])} acts missing in {issue_url}: "
                                        f"{state['missing'][0]}"
                                    )
                                    first_error = first_error or err_msg
                                    mark_issue_status(issue_url, "partial", err_msg)
                                    logger.warning("Archive publication incomplete: %s", err_msg)
                                else:
                                    mark_issue_complete(issue_url, {
                                        "acts": state["total_acts"],
                                        "skipped_normattiva": state["skipped_normattiva"],
                                        "issue_pages": state["issue_pages"],
                                    })
                        checkpoint.save()
                    if abort_batch:
                        for pending in in_flight:
                            pending.cancel()

                # Record failed status for any issue that aborted mid-flight due to upstream error.
                for issue_url, state in issue_state.items():
                    if not state["finalized"] and state["failed"] is not None:
                        state["finalized"] = True
                        err_msg = f"Act failed in {issue_url}: {state['failed']}"
                        if not failures:
                            first_error = err_msg
                        failures += 1
                        mark_issue_status(issue_url, "failed", err_msg)
                        logger.error("Archive publication failed: %s", err_msg)

            checkpoint.save(force=True)
            if deadline_hit or failures >= 3 or (failures and discovered):
                break

    return downloaded, failures, first_error, deadline_hit


def _validate_source_since_years(
    source_since_years: Mapping[str, int] | None,
) -> dict[str, int] | None:
    if source_since_years is None:
        return None
    validated: dict[str, int] = {}
    for source_id, year in source_since_years.items():
        name = source_id.strip() if isinstance(source_id, str) else ""
        if not name or isinstance(year, bool) or not isinstance(year, int) or year < MIN_YEAR:
            raise ValueError(
                f"invalid source_since_years entry: {source_id!r}={year!r} (year must be >= {MIN_YEAR})"
            )
        validated[name] = year
    return validated


def archive(
    destination: Path,
    *,
    since_year: int | None = None,
    until_year: int | None = None,
    kinds: tuple[str, ...] = ("text",),
    source_filter: tuple[str, ...] = (),
    source_since_years: Mapping[str, int] | None = None,
    max_downloads: int | None = None,
    verify: bool = False,
    pdf_workers: int = 2,
    text_workers: int = DEFAULT_TEXT_WORKERS,
    normattiva_reference: Path | None = None,
    deadline_monotonic: float | None = None,
    on_progress: Callable[[], None] | None = None,
) -> dict:
    """A one-shot run; complete historical years stay cached, current years are rediscovered."""
    import fcntl

    current_year = datetime.now(timezone.utc).year
    end = until_year if until_year is not None else current_year
    base_since_year = DEFAULT_SINCE_YEAR if since_year is None else since_year
    validated_source_since = _validate_source_since_years(source_since_years)
    default_normative = kinds == ("text",) and not source_filter
    if default_normative:
        source_filter = NORMATIVE_TEXT_SOURCES
    resolved_source_since: Mapping[str, int] | None
    if validated_source_since is not None:
        resolved_source_since = validated_source_since
    elif since_year is None and default_normative:
        resolved_source_since = NORMATIVE_SOURCE_SINCE_YEARS
    else:
        resolved_source_since = None
    min_since_year = (
        min((resolved_source_since.get(sid, base_since_year) for sid in source_filter), default=base_since_year)
        if resolved_source_since is not None and source_filter
        else min(resolved_source_since.values(), default=base_since_year)
        if resolved_source_since is not None
        else base_since_year
    )
    if (
        isinstance(base_since_year, bool)
        or base_since_year < MIN_YEAR
        or end < min_since_year
        or not kinds
        or set(kinds) - {"pdf", "text"}
    ):
        raise ValueError("invalid archive years or kinds")
    if max_downloads is not None and max_downloads < 1:
        raise ValueError("max_downloads must be positive")
    if pdf_workers not in {1, 2, 4}:
        raise ValueError("pdf_workers must be 1, 2 or 4")
    if text_workers < 1 or text_workers > MAX_TEXT_WORKERS:
        raise ValueError(f"text_workers must be between 1 and {MAX_TEXT_WORKERS}")
    destination.mkdir(parents=True, exist_ok=True)
    skip_normattiva = _load_normattiva_skip_set(normattiva_reference, destination)
    with (destination / ".archive.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (destination / "SOURCE_CONDITIONS.md").write_bytes(SOURCE_CONDITIONS_BYTES)
        downloaded = 0

        def progress(phase: str, **window: str | int) -> float:
            write_json(destination / "archive-progress.json", {
                "pid": os.getpid(), "phase": phase, **window, "downloaded_this_run": downloaded,
                "updated_at": datetime.now(timezone.utc).isoformat()})
            if on_progress is not None:
                on_progress()
            return time.monotonic()

        progress("initializing")
        text_pacer = PDFRequestPacer(interval=DEFAULT_TEXT_INTERVAL, rate_increment=1.0)
        collector = Collector(destination, pacer=text_pacer)
        text_collector = Collector(
            destination, pacer=text_pacer, cache_http=False, fast_full_act=True,
        )
        sources = discover_sources(collector, kinds=kinds, source_filter=source_filter)
        write_json(destination / "sources.json", sources)
        if set(source_filter) - {s["id"] for s in sources}:
            raise ValueError("unknown archive source; see sources.json")
        if end >= current_year:
            series = tuple(code for code in SERIES if any(s["series"] == code for s in sources))
            if source_filter or kinds == ("text",):
                rss_updates(collector, series=series)
            else:
                rss_updates(collector)
        db = _database(destination)
        checkpoint = ArchiveCheckpoint(db)
        pacer = PDFRequestPacer()
        stopped = False
        stopped_by_deadline = False
        final_phase = "interrupted"
        window: dict[str, str | int] = {}
        discovery_stack = ExitStack()
        try:
            db.execute("UPDATE publications SET status='excluded',error='signed copies excluded by user' WHERE kind='p7m' AND status<>'complete'")
            db.commit()
            if verify:
                verify_archive(db, destination)
            effective_since_by_source = {
                source["id"]: (
                    resolved_source_since.get(source["id"], base_since_year)
                    if resolved_source_since is not None
                    else base_since_year
                )
                for source in sources
            }
            tasks = [
                (source, year)
                for source in sources
                for year in source["years"]
                if source["kind"] in kinds
                and effective_since_by_source[source["id"]] <= year <= end
                and (not source_filter or source["id"] in source_filter)
            ]
            # Preserve all historical fascicles before extracting individual acts.
            tasks.sort(key=lambda task: (task[0]["kind"] != "pdf", -task[1],
                                         task[0].get("series") != "sg", task[0]["id"]))
            db.executemany("INSERT OR IGNORE INTO windows VALUES (?,?,'queued',NULL,NULL)",
                           [(source["id"], year) for source, year in tasks])
            db.commit()
            active_tasks: list[tuple[dict, int]] = []
            for source, year in tasks:
                prior = db.execute("SELECT status FROM windows WHERE source=? AND year=?",
                                   (source["id"], year)).fetchone()
                if year < current_year and prior and prior[0] in {"complete", "non_textual"}:
                    continue
                active_tasks.append((source, year))
            use_parallel_discovery = (
                max_downloads is None and text_workers > 1 and len(active_tasks) > 2
            )
            prefetched_windows: dict[int, Future[dict[str, str]]] = {}
            for task_index, (source, year) in enumerate(active_tasks):
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    stopped = True
                    stopped_by_deadline = True
                    break
                logger.info("Archive %s %s: discovery", source["id"], year)
                window = {"source": source["id"], "year": year}
                progress("discovery", **window)
                try:
                    if task_index in prefetched_windows:
                        links = prefetched_windows[task_index].result()
                    else:
                        links = _discover_window(
                            collector, source, year, current_year, deadline_monotonic
                        )
                    db.executemany("INSERT OR IGNORE INTO publications(url,kind) VALUES (?,?)", links.items())
                    db.executemany("INSERT OR IGNORE INTO window_items VALUES (?,?,?)",
                                   ((source["id"], year, url) for url in links))
                    db.execute("INSERT OR REPLACE INTO windows VALUES (?,?,'pending',?,NULL)",
                               (source["id"], year, datetime.now(timezone.utc).isoformat()))
                    checkpoint.save(force=True)
                    rows = db.execute("""SELECT p.* FROM publications p JOIN window_items w ON p.url=w.url
                        WHERE w.source=? AND w.year=? AND p.kind<>'p7m' ORDER BY p.url""", (source["id"], year)).fetchall()
                    failures = 0
                    first_error = None
                    pending_rows = []
                    for row in rows:
                        if row["status"] in {"non_textual", "covered_by_normattiva"}:
                            continue
                        if row["status"] == "complete":
                            if row["kind"] == "issue":
                                continue
                            path = destination / row["path"]
                            if path.is_file() and path.stat().st_size == row["bytes"]:
                                continue
                        if (
                            row["kind"] == "act"
                            and skip_normattiva
                            and (act_id := _act_url_identity(row["url"]))
                            and act_id in skip_normattiva
                        ):
                            db.execute(
                                "UPDATE publications SET status='covered_by_normattiva',error=NULL WHERE url=?",
                                (row["url"],),
                            )
                            db.execute(
                                "INSERT OR REPLACE INTO acts(url,status,error,series,source_id) "
                                "VALUES (?,'covered_by_normattiva',NULL,?,?)",
                                (row["url"], source["series"], source["id"]),
                            )
                            checkpoint.save()
                            continue
                        pending_rows.append(row)
                    limited = False
                    if max_downloads is not None:
                        remaining = max_downloads - downloaded
                        limited = len(pending_rows) > remaining
                        pending_rows = pending_rows[:remaining]
                    progress_at = progress("acquiring", **window) if pending_rows else time.monotonic()
                    progress_items = 0
                    deadline_hit = False
                    use_pipelined = (
                        source["kind"] == "text"
                        and text_workers > 1
                        and len(pending_rows) > 1
                        and all(row["kind"] == "issue" for row in pending_rows)
                        and acquire_issue is _DEFAULT_ACQUIRE_ISSUE
                    )
                    if use_pipelined:
                        def on_issue_done() -> None:
                            nonlocal progress_items, progress_at
                            progress_items += 1
                            if progress_items >= 25 or time.monotonic() - progress_at >= 5:
                                progress_at = progress("acquiring", **window)
                                progress_items = 0

                        pipelined_downloaded, failures, first_error, deadline_hit = _acquire_issues_pipelined(
                            destination,
                            db,
                            checkpoint,
                            pending_rows,
                            source,
                            year,
                            text_workers=text_workers,
                            text_pacer=text_pacer,
                            skip_normattiva=skip_normattiva,
                            deadline_monotonic=deadline_monotonic,
                            on_issue_done=on_issue_done,
                        )
                        downloaded += pipelined_downloaded
                    else:
                        if source["kind"] == "pdf":
                            results = pdf_download_results(
                                destination, pending_rows, pdf_workers, pacer,
                                deadline_monotonic=deadline_monotonic,
                            )
                        else:
                            results = ((row, None, None, True) for row in pending_rows)
                        for row, prepared, error, downloads_drained in results:
                            if (
                                source["kind"] != "pdf"
                                and deadline_monotonic is not None
                                and time.monotonic() >= deadline_monotonic
                            ):
                                deadline_hit = True
                                break
                            if source["kind"] != "pdf" and shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                                raise OSError("less than 20 GiB free; archive paused without deleting data")
                            try:
                                if error:
                                    raise error
                                if row["kind"] == "issue":
                                    info = metadata = acquire_issue(
                                        text_collector, db, row["url"], source["series"],
                                        source_id=source["id"],
                                        text_workers=text_workers,
                                        text_pacer=text_pacer,
                                        skip_normattiva=skip_normattiva,
                                        deadline_monotonic=deadline_monotonic,
                                    )
                                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                                        deadline_hit = True
                                        break
                                elif row["kind"] == "act":
                                    record = _acquire_archived_act(
                                        text_collector, db, row["url"],
                                        source["series"], source["id"],
                                        deadline_monotonic=deadline_monotonic,
                                    )
                                    path = destination / record["path"]
                                    info = {"path": record["path"], "sha256": record["xml_sha256"],
                                            "bytes": path.stat().st_size}
                                    metadata = {key: record[key] for key in ("urn", "series", "articles")}
                                else:
                                    assert prepared is not None
                                    info = metadata = prepared
                                db.execute("""UPDATE publications SET status='complete',path=?,sha256=?,bytes=?,
                                    metadata=?,error=NULL WHERE url=?""", (
                                    info.get("path"), info.get("sha256"), info.get("bytes"),
                                    json.dumps(metadata), row["url"]))
                                downloaded += 1
                                logger.info("Archived %s %s (%s)", source["id"], year, downloaded)
                            except DeadlineReached:
                                deadline_hit = True
                                break
                            except (MissingPublication, NonTextualPublication) as exc:
                                if isinstance(exc, NonTextualPublication):
                                    status = "non_textual"
                                    logger.info("Archive publication has no textual content: %s", exc)
                                else:
                                    first_error = first_error or str(exc)
                                    status = "partial" if row["kind"] == "issue" else "missing"
                                    logger.warning("Archive publication incomplete: %s", exc)
                                db.execute("""UPDATE publications SET status=?,path=NULL,sha256=NULL,
                                    bytes=NULL,metadata=NULL,error=? WHERE url=?""",
                                    (status, str(exc), row["url"]))
                            except Exception as exc:
                                if not failures:
                                    first_error = str(exc)
                                failures += 1
                                db.execute("UPDATE publications SET status='failed',error=? WHERE url=?", (str(exc), row["url"]))
                                checkpoint.save(force=True)
                                logger.error("Archive publication failed: %s", exc)
                            checkpoint.save(force=row["kind"] == "issue")
                            progress_items += 1
                            if progress_items >= 25 or time.monotonic() - progress_at >= 5:
                                progress_at = progress("acquiring", **window)
                                progress_items = 0
                            if failures >= 3 and downloads_drained:
                                break
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        deadline_hit = True
                    if deadline_hit:
                        stopped_by_deadline = True
                    stopped = limited or deadline_hit
                    if not (limited or deadline_hit) or first_error:
                        unfinished, non_textual, total = db.execute("""
                            SELECT sum(p.status NOT IN ('complete','non_textual','covered_by_normattiva')),
                                sum(p.status='non_textual'), count(*)
                            FROM window_items w JOIN publications p ON p.url=w.url
                            WHERE w.source=? AND w.year=? AND p.kind<>'p7m'
                        """, (source["id"], year)).fetchone()
                        status = "partial" if unfinished else "complete"
                        if total and non_textual == total:
                            status = "non_textual"
                        db.execute("UPDATE windows SET status=?,error=? WHERE source=? AND year=?", (
                            status, first_error, source["id"], year))
                    checkpoint.save(force=True)
                    if failures:
                        # Stop instead of retrying a blocked or unavailable site across centuries.
                        stopped = True
                except DeadlineReached:
                    stopped = True
                    stopped_by_deadline = True
                except Exception as exc:
                    db.execute("INSERT OR REPLACE INTO windows VALUES (?,?,'failed',?,?)", (
                        source["id"], year, datetime.now(timezone.utc).isoformat(), str(exc)))
                    checkpoint.save(force=True)
                    logger.error("Archive window failed: %s", exc)
                    stopped = True
                if stopped:
                    break
                if task_index == 0 and use_parallel_discovery and not prefetched_windows:
                    # First window succeeded cleanly: prefetch remaining window discoveries in parallel.
                    prefetched_windows = {
                        offset + 1: future
                        for offset, (_s, _y, future) in enumerate(
                            _discover_windows(
                                discovery_stack,
                                active_tasks[1:],
                                collector,
                                current_year,
                                deadline_monotonic,
                                parallel=True,
                            )
                        )
                    }
            discovery_stack.close()
            summary = {"checked_at": datetime.now(timezone.utc).isoformat(), "pid": os.getpid(),
                       "requested": {"since_year": base_since_year,
                                     "source_since_years": effective_since_by_source,
                                     "until_year": end,
                                     "kinds": list(kinds), "sources": list(source_filter)},
                       "excluded_formats": ["p7m"],
                       "excluded_sources": [
                           {
                               "source": source_id,
                               "series": series,
                               "reason": "excluded from normative legal corpus",
                           }
                           for source_id, series in EXCLUDED_NON_NORMATIVE_SOURCES.items()
                       ],
                       "pdf_workers": pdf_workers, "text_workers": text_workers, "pdf_first": True,
                       "requested_source_years": len(tasks),
                       "downloaded_this_run": downloaded,
                       "bounded_or_interrupted": stopped,
                       "stopped_by_deadline": stopped_by_deadline,
                       "publications": [dict(row) for row in db.execute(
                           "SELECT kind,status,count(*) AS count,sum(bytes) AS bytes FROM publications GROUP BY kind,status")],
                       "windows": [dict(row) for row in db.execute("""
                           SELECT source,status,count(*) AS count, sum((
                               SELECT count(*) FROM window_items w JOIN publications p ON p.url=w.url
                               WHERE w.source=windows.source AND w.year=windows.year
                                   AND p.status='non_textual'
                           )) AS non_textual FROM windows GROUP BY source,status
                       """)],
                       "acts": [dict(row) for row in db.execute("SELECT status,count(*) AS count FROM acts GROUP BY status")],
                       "published": False, "pdf_text_extraction": "not performed", "historical_revalidation": "explicit only"}
            write_json(destination / "archive-status.json", summary)
            final_phase = "paused" if stopped else "complete"
            return summary
        finally:
            discovery_stack.close()
            try:
                db.commit()
            finally:
                db.close()
            progress(final_phase, **window)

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
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from html.parser import HTMLParser
from itertools import groupby
from pathlib import Path
from urllib.parse import parse_qs, urljoin, urlparse, urlunparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import InvalidHeader

from .dataset import write_json
from .gazzetta import BASE, SERIES, Collector, Page, official_url, reject_error_page

logger = logging.getLogger(__name__)

DEFAULT_SINCE_YEAR = 2000

NORMATIVE_TEXT_SOURCES = (
    "atto-serie_generale-originario",
    "testuale-serie_generale",
    "testuale-corte_costituzionale",
    "testuale-unione_europea",
    "testuale-regioni",
)


class MissingPublication(ValueError):
    """The official site reports that an individual publication or act is unavailable."""


class NonTextualPublication(ValueError):
    """The official fascicle is available in graphical form only."""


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


def result_links(html: str, kind: str, year: int) -> dict[str, str]:
    links = {}
    page = Page(html)
    for raw, label in page.links:
        path = urlparse(raw).path
        query = parse_qs(urlparse(raw).query)
        if kind == "pdf" and path in {"/do/gazzetta/downloadPdf", "/do/ruan/downloadPdf"}:
            if query.get("estensione") == ["pdf.p7m"]:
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


def _file_checksum(destination: Path, relative: str | None) -> str | None:
    if not relative or not (path := destination / relative).is_file():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_archive(db: sqlite3.Connection, destination: Path) -> int:
    """Audit the archived PDF and XML files and reopen windows that need repair."""
    damaged = 0
    error = "disk verification failed"
    for row in db.execute("""
        SELECT url,path,sha256 FROM publications p WHERE status='complete' AND
            (kind='pdf' OR (kind='act' AND NOT EXISTS (SELECT 1 FROM acts a WHERE a.url=p.url)))
    """).fetchall():
        digest = _file_checksum(destination, row["path"])
        if digest is None or digest != row["sha256"]:
            damaged += 1
            db.execute("UPDATE publications SET status='pending',error=? WHERE url=?", (error, row["url"]))
    rows = db.execute("""
        SELECT url,series,json_extract(record,'$.path') AS path,
            json_extract(record,'$.xml_sha256') AS sha256,
            json_extract(record,'$.publication_date') AS published
        FROM acts WHERE status='complete' ORDER BY path
    """).fetchall()
    for path, group in groupby(rows, key=lambda row: row["path"]):
        records = list(group)
        digest = _file_checksum(destination, path)
        # Alternate official URLs can share the same XML destination.
        if digest is not None and any(digest == row["sha256"] for row in records):
            continue
        damaged += 1
        for row in records:
            db.execute("UPDATE acts SET status='pending',error=? WHERE url=?", (error, row["url"]))
            db.execute("""
                UPDATE publications SET status='pending',error=?
                WHERE url=? OR url IN (SELECT issue_url FROM issue_acts WHERE act_url=?)
            """, (error, row["url"], row["url"]))
            # Legacy issue checkpoints did not store their act URLs. Reopen
            # fascicles with the act's verified series and publication date.
            if SERIES.get(row["series"]) and row["published"]:
                db.execute("""
                    UPDATE publications SET status='pending',error=?
                    WHERE kind='issue' AND status='complete' AND url GLOB ?
                        AND instr(url || '&', ?) > 0
                        AND NOT EXISTS (SELECT 1 FROM issue_acts WHERE act_url=?)
                """, (error, f"{BASE}/gazzetta/{SERIES[row['series']]}/caricaDettaglio?*",
                      f"dataPubblicazioneGazzetta={row['published']}&", row["url"]))
    # Keep the invalidations and their windows in the same transaction.
    db.execute("""UPDATE windows SET status='pending' WHERE EXISTS (
        SELECT 1 FROM window_items w JOIN publications p ON p.url=w.url
        WHERE w.source=windows.source AND w.year=windows.year AND p.kind<>'p7m'
            AND p.status NOT IN ('complete','non_textual'))""")
    db.commit()
    return damaged


class PDFRequestPacer:
    """Share request spacing and server backoff across both download threads."""
    def __init__(self, interval: float = 1.0):
        self.interval = interval
        self.next_request = 0.0
        self.lock = threading.Lock()

    def wait(self) -> None:
        while True:
            with self.lock:
                now = time.monotonic()
                delay = self.next_request - now
                if delay <= 0:
                    self.next_request = now + self.interval
                    return
            time.sleep(delay)

    def backoff(self, retry_after: str | None = None) -> None:
        delay = 0.0
        if retry_after:
            try:
                delay = Retry().parse_retry_after(retry_after)
            except InvalidHeader:
                pass
        with self.lock:
            self.interval = min(30.0, self.interval * 2)
            self.next_request = max(self.next_request, time.monotonic() + max(delay, self.interval))


def download_publication(collector: Collector, url: str, kind: str,
                         *, pacer: PDFRequestPacer | None = None) -> dict:
    if kind != "pdf" or parse_qs(urlparse(url).query).get("estensione") == ["pdf.p7m"]:
        raise ValueError("only unsigned PDF publications are downloaded")
    url = official_url(url)
    target = collector.destination / "publications" / (hashlib.sha256(url.encode()).hexdigest() + "." + kind)
    target.parent.mkdir(exist_ok=True)
    # A stopped process may have completed the atomic file write before its SQLite commit.
    if target.is_file():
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


def pdf_download_results(destination: Path, rows: list, workers: int,
                         pacer: PDFRequestPacer):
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
                drained = not pending and (position == len(rows) or failures >= 3)
                yield row, info, error, drained


def _acquire_archived_act(collector: Collector, db: sqlite3.Connection, url: str, series: str,
                          source_id: str | None = None) -> dict:
    previous = db.execute("SELECT record,source_id FROM acts WHERE url=? AND status='complete'", (url,)).fetchone()
    if previous:
        record: dict = json.loads(previous[0])
        path = collector.destination / record["path"]
        size = record.get("xml_bytes")
        if path.is_file() and (size is None or path.stat().st_size == size):
            if source_id is not None and previous["source_id"] is None:
                db.execute("UPDATE acts SET source_id=? WHERE url=?", (source_id, url))
            return record
    try:
        try:
            record = collector.acquire_act(url, series)
        except requests.HTTPError as exc:
            response = exc.response
            if response is None or response.status_code != 400:
                raise
            reject_error_page(response.content, response.url or url, status_code=response.status_code)
            raise MissingPublication(f"HTTP 400 acquiring act {url}: {exc}") from exc
    except Exception as exc:
        status = "missing" if isinstance(exc, MissingPublication) else "failed"
        db.execute("INSERT OR REPLACE INTO acts(url,status,error,series,source_id) VALUES (?,?,?,?,?)",
                   (url, status, str(exc), series, source_id))
        raise
    db.execute("""
        INSERT OR REPLACE INTO acts(url,status,record,series,urn,articles,source_id)
        VALUES (?,'complete',?,?,?,?,?)
    """, (url, json.dumps(record), series, record.get("urn"), record.get("articles"), source_id))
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


def acquire_issue(collector: Collector, db: sqlite3.Connection, url: str, series: str,
                  *, source_id: str | None = None) -> dict:
    pending = [url]
    visited: set[str] = set()
    acts: set[str] = set()
    identity = parse_qs(urlparse(url).query)
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        raw = collector.get(current)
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
    ordered_acts = sorted(acts)
    db.executemany("INSERT OR IGNORE INTO issue_acts(issue_url,act_url) VALUES (?,?)",
                   ((url, act) for act in ordered_acts))
    checkpoint = ArchiveCheckpoint(db)
    missing = []
    try:
        for act in ordered_acts:
            try:
                _acquire_archived_act(collector, db, act, series, source_id)
            except MissingPublication as exc:
                missing.append(str(exc))
            except Exception as exc:
                raise ValueError(f"Act failed in {url}: {exc}") from exc
            checkpoint.save()
    finally:
        checkpoint.save(force=True)
    if missing:
        raise MissingPublication(f"{len(missing)} acts missing in {url}: {missing[0]}")
    return {"acts": len(acts), "issue_pages": sorted(visited)}


def archive(destination: Path, *, since_year: int = DEFAULT_SINCE_YEAR, until_year: int | None = None,
            kinds: tuple[str, ...] = ("text",), source_filter: tuple[str, ...] = (),
            max_downloads: int | None = None, verify: bool = False, pdf_workers: int = 2,
            on_progress: Callable[[], None] | None = None) -> dict:
    """A one-shot run; complete historical years stay cached, current years are rediscovered."""
    import fcntl

    current_year = datetime.now(timezone.utc).year
    end = until_year if until_year is not None else current_year
    if since_year < 1861 or end < since_year or not kinds or set(kinds) - {"pdf", "text"}:
        raise ValueError("invalid archive years or kinds")
    if max_downloads is not None and max_downloads < 1:
        raise ValueError("max_downloads must be positive")
    if pdf_workers not in {1, 2, 4}:
        raise ValueError("pdf_workers must be 1, 2 or 4")
    if kinds == ("text",) and not source_filter:
        source_filter = NORMATIVE_TEXT_SOURCES
    destination.mkdir(parents=True, exist_ok=True)
    with (destination / ".archive.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        from importlib.resources import files
        (destination / "SOURCE_CONDITIONS.md").write_text(
            files("italia_corpus").joinpath("SOURCE_CONDITIONS.md").read_text(encoding="utf-8"), encoding="utf-8")
        downloaded = 0

        def progress(phase: str, **window: str | int) -> float:
            write_json(destination / "archive-progress.json", {
                "pid": os.getpid(), "phase": phase, **window, "downloaded_this_run": downloaded,
                "updated_at": datetime.now(timezone.utc).isoformat()})
            if on_progress is not None:
                on_progress()
            return time.monotonic()

        progress("initializing")
        collector = Collector(destination)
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
        final_phase = "interrupted"
        window: dict[str, str | int] = {}
        try:
            db.execute("UPDATE publications SET status='excluded',error='signed copies excluded by user' WHERE kind='p7m' AND status<>'complete'")
            db.commit()
            if verify:
                verify_archive(db, destination)
            tasks = [(source, year) for source in sources for year in source["years"]
                     if source["kind"] in kinds and since_year <= year <= end
                     and (not source_filter or source["id"] in source_filter)]
            # Preserve all historical fascicles before extracting individual acts.
            tasks.sort(key=lambda task: (task[0]["kind"] != "pdf", -task[1],
                                         task[0].get("series") != "sg", task[0]["id"]))
            db.executemany("INSERT OR IGNORE INTO windows VALUES (?,?,'queued',NULL,NULL)",
                           [(source["id"], year) for source, year in tasks])
            db.commit()
            for source, year in tasks:
                prior = db.execute("SELECT status FROM windows WHERE source=? AND year=?",
                                   (source["id"], year)).fetchone()
                if year < current_year and prior and prior[0] in {"complete", "non_textual"}:
                    continue
                logger.info("Archive %s %s: discovery", source["id"], year)
                window = {"source": source["id"], "year": year}
                progress("discovery", **window)
                try:
                    data = {"annoPubblicazione": str(year), "cerca": "Cerca"}
                    if source.get("mode") == "acts":
                        links = normative_links(collector, source, year)
                    else:
                        raw = collector.request(source["action"], data=data, refresh=year == current_year)
                        links = result_links(raw.decode("utf-8"), source["kind"], year)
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
                        if row["status"] == "non_textual":
                            continue
                        if row["status"] == "complete":
                            if row["kind"] == "issue":
                                continue
                            path = destination / row["path"]
                            if path.is_file() and path.stat().st_size == row["bytes"]:
                                continue
                        pending_rows.append(row)
                    limited = False
                    if max_downloads is not None:
                        remaining = max_downloads - downloaded
                        limited = len(pending_rows) > remaining
                        pending_rows = pending_rows[:remaining]
                    if source["kind"] == "pdf":
                        results = pdf_download_results(destination, pending_rows, pdf_workers, pacer)
                    else:
                        results = ((row, None, None, True) for row in pending_rows)
                    progress_at = progress("acquiring", **window) if pending_rows else time.monotonic()
                    progress_items = 0
                    for row, prepared, error, downloads_drained in results:
                        if source["kind"] != "pdf" and shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                            raise OSError("less than 20 GiB free; archive paused without deleting data")
                        try:
                            if error:
                                raise error
                            if row["kind"] == "issue":
                                info = metadata = acquire_issue(collector, db, row["url"], source["series"],
                                                                source_id=source["id"])
                            elif row["kind"] == "act":
                                record = _acquire_archived_act(collector, db, row["url"],
                                                               source["series"], source["id"])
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
                        except (MissingPublication, NonTextualPublication) as exc:
                            if isinstance(exc, NonTextualPublication):
                                status = "non_textual"
                                logger.info("Archive fascicle has graphical text only: %s", exc)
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
                    stopped = limited
                    if not limited or first_error:
                        unfinished, non_textual, total = db.execute("""
                            SELECT sum(p.status NOT IN ('complete','non_textual')),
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
                except Exception as exc:
                    db.execute("INSERT OR REPLACE INTO windows VALUES (?,?,'failed',?,?)", (
                        source["id"], year, datetime.now(timezone.utc).isoformat(), str(exc)))
                    checkpoint.save(force=True)
                    logger.error("Archive window failed: %s", exc)
                    stopped = True
                if stopped:
                    break
            summary = {"checked_at": datetime.now(timezone.utc).isoformat(), "pid": os.getpid(),
                       "requested": {"since_year": since_year, "until_year": end,
                                     "kinds": list(kinds), "sources": list(source_filter)},
                       "excluded_formats": ["p7m"],
                       "pdf_workers": pdf_workers, "pdf_first": True,
                       "requested_source_years": len(tasks),
                       "downloaded_this_run": downloaded, "bounded_or_interrupted": stopped,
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
            try:
                db.commit()
            finally:
                db.close()
            progress(final_phase, **window)

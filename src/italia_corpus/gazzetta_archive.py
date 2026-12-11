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
from datetime import date, datetime, timedelta, timezone
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qs, urljoin, urlparse, urlunparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import InvalidHeader

from .dataset import write_json
from .gazzetta import BASE, SERIES, Collector, Page, official_url, reject_error_page

logger = logging.getLogger(__name__)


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


def discover_sources(collector: Collector) -> list[dict]:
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
        form = SearchForm(daily_page(seed).decode("utf-8"))
        normative = parse_qs(urlparse(seed).query).get("normativi") == ["true"]
        if normative and form.action:
            form.years = list(range(1861, datetime.now(timezone.utc).year + 1))
        if not form.action or not form.years:
            raise ValueError(f"unrecognized archive search form: {seed}")
        path = urlparse(seed).path
        series = next((key for key, name in SERIES.items() if name in path.split("/")), None)
        sources.append({"id": path.removeprefix("/ricerca/").replace("/", "-"),
                        "url": seed, "action": form.action, "years": sorted(set(form.years)),
                        "kind": "pdf" if path.startswith("/ricerca/pdf/") else "text",
                        "series": series, "mode": "acts" if normative else "issues"})
    return sources


def rss_updates(collector: Collector) -> dict:
    feeds = {}
    for series in SERIES:
        url = f"{BASE}/rss/{series.upper()}"
        try:
            root = ET.fromstring(collector.get(url, refresh=True))
            channel = root.find("channel")
            if root.tag != "rss" or channel is None or not channel.findtext("link"):
                raise ValueError("unrecognized RSS feed")
            feeds[series] = {"url": url, "issue": canonical_url(channel.findtext("link", "")),
                             "acts": [canonical_url(item.findtext("link", ""))
                                      for item in channel.findall("item") if item.findtext("link")],
                             "checked_at": datetime.now(timezone.utc).isoformat()}
        except (ValueError, ET.ParseError, OSError) as exc:
            feeds[series] = {"url": url, "error": str(exc)}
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
    """)
    return db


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


def verify_archive(db: sqlite3.Connection, destination: Path) -> int:
    """Explicit disk audit; daily updates do not reread every archived PDF."""
    damaged = 0
    for row in db.execute("SELECT url,path,sha256 FROM publications WHERE status='complete' AND kind IN ('pdf','act')").fetchall():
        path = destination / row["path"]
        digest = hashlib.sha256()
        if path.is_file():
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
        if not path.is_file() or digest.hexdigest() != row["sha256"]:
            damaged += 1
            db.execute("UPDATE publications SET status='pending',error='disk verification failed' WHERE url=?", (row["url"],))
    db.execute("""UPDATE windows SET status='pending' WHERE EXISTS (
        SELECT 1 FROM window_items w JOIN publications p ON p.url=w.url
        WHERE w.source=windows.source AND w.year=windows.year AND p.kind<>'p7m' AND p.status<>'complete')""")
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


def _acquire_archived_act(collector: Collector, db: sqlite3.Connection, url: str, series: str) -> dict:
    previous = db.execute("SELECT record FROM acts WHERE url=? AND status='complete'", (url,)).fetchone()
    if previous:
        record: dict = json.loads(previous[0])
        path = collector.destination / record["path"]
        if path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == record["xml_sha256"]:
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
        db.execute("INSERT OR REPLACE INTO acts VALUES (?,?,NULL,?)", (url, status, str(exc)))
        db.commit()
        raise
    db.execute("INSERT OR REPLACE INTO acts VALUES (?,'complete',?,NULL)", (url, json.dumps(record)))
    db.commit()
    return record


def acquire_issue(collector: Collector, db: sqlite3.Connection, url: str, series: str) -> dict:
    pending = [url]
    visited: set[str] = set()
    acts: set[str] = set()
    identity = parse_qs(urlparse(url).query)
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        page = Page(collector.get(current).decode("utf-8"))
        acts.update(canonical_url(u) for u, _ in page.links if "caricaDettaglioAtto/" in u)
        for link, _ in page.links:
            query = parse_qs(urlparse(link).query)
            if (urlparse(link).path.startswith("/gazzetta/") and "caricaDettaglio" in link
                    and all(query.get(k) == identity.get(k) for k in (
                        "dataPubblicazioneGazzetta", "numeroGazzetta"))):
                linked = canonical_url(link)
                if linked not in visited:
                    pending.append(linked)
    if not acts:
        raise ValueError(f"issue has no recognizable acts: {url}")
    missing = []
    for act in sorted(acts):
        try:
            _acquire_archived_act(collector, db, act, series)
        except MissingPublication as exc:
            missing.append(str(exc))
        except Exception as exc:
            raise ValueError(f"Act failed in {url}: {exc}") from exc
    if missing:
        raise MissingPublication(f"{len(missing)} acts missing in {url}: {missing[0]}")
    return {"acts": len(acts), "issue_pages": sorted(visited)}


def archive(destination: Path, *, since_year: int = 1861, until_year: int | None = None,
            kinds: tuple[str, ...] = ("pdf", "text"), source_filter: tuple[str, ...] = (),
            max_downloads: int | None = None, verify: bool = False, pdf_workers: int = 2) -> dict:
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
    destination.mkdir(parents=True, exist_ok=True)
    with (destination / ".archive.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        from importlib.resources import files
        (destination / "SOURCE_CONDITIONS.md").write_text(
            files("italia_corpus").joinpath("SOURCE_CONDITIONS.md").read_text(encoding="utf-8"), encoding="utf-8")
        write_json(destination / "archive-progress.json", {
            "pid": os.getpid(), "phase": "initializing", "updated_at": datetime.now(timezone.utc).isoformat()})
        collector = Collector(destination)
        sources = discover_sources(collector)
        write_json(destination / "sources.json", sources)
        if set(source_filter) - {s["id"] for s in sources}:
            raise ValueError("unknown archive source; see sources.json")
        rss_updates(collector)
        db = _database(destination)
        db.execute("UPDATE publications SET status='excluded',error='signed copies excluded by user' WHERE kind='p7m' AND status<>'complete'")
        db.commit()
        if verify:
            verify_archive(db, destination)
        downloaded = 0
        pacer = PDFRequestPacer()
        stopped = False
        try:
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
                if year < current_year and prior and prior[0] == "complete":
                    continue
                logger.info("Archive %s %s: discovery", source["id"], year)
                write_json(destination / "archive-progress.json", {
                    "pid": os.getpid(), "phase": "discovery", "source": source["id"], "year": year,
                    "updated_at": datetime.now(timezone.utc).isoformat(), "downloaded_this_run": downloaded})
                try:
                    data = {"annoPubblicazione": str(year), "cerca": "Cerca"}
                    if source.get("mode") == "acts":
                        links = normative_links(collector, source, year)
                    else:
                        raw = collector.request(source["action"], data=data, refresh=year == current_year)
                        links = result_links(raw.decode("utf-8"), source["kind"], year)
                    for url, kind in links.items():
                        db.execute("INSERT OR IGNORE INTO publications(url,kind) VALUES (?,?)", (url, kind))
                        db.execute("INSERT OR IGNORE INTO window_items VALUES (?,?,?)", (source["id"], year, url))
                    db.execute("INSERT OR REPLACE INTO windows VALUES (?,?,'pending',?,NULL)",
                               (source["id"], year, datetime.now(timezone.utc).isoformat()))
                    db.commit()
                    rows = db.execute("""SELECT p.* FROM publications p JOIN window_items w ON p.url=w.url
                        WHERE w.source=? AND w.year=? AND p.kind<>'p7m' ORDER BY p.url""", (source["id"], year)).fetchall()
                    failures = 0
                    first_error = None
                    pending_rows = []
                    for row in rows:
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
                    for row, prepared, error, downloads_drained in results:
                        if source["kind"] != "pdf" and shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                            raise OSError("less than 20 GiB free; archive paused without deleting data")
                        try:
                            if error:
                                raise error
                            if row["kind"] == "issue":
                                info = acquire_issue(collector, db, row["url"], source["series"])
                            elif row["kind"] == "act":
                                record = _acquire_archived_act(collector, db, row["url"], source["series"])
                                path = destination / record["path"]
                                info = {"path": record["path"], "sha256": record["xml_sha256"],
                                        "bytes": path.stat().st_size, "act": record}
                            else:
                                assert prepared is not None
                                info = prepared
                            db.execute("""UPDATE publications SET status='complete',path=?,sha256=?,bytes=?,
                                metadata=?,error=NULL WHERE url=?""", (
                                info.get("path"), info.get("sha256"), info.get("bytes"), json.dumps(info), row["url"]))
                            downloaded += 1
                            logger.info("Archived %s %s (%s)", source["id"], year, downloaded)
                            write_json(destination / "archive-progress.json", {
                                "pid": os.getpid(), "phase": "acquiring", "source": source["id"], "year": year,
                                "updated_at": datetime.now(timezone.utc).isoformat(), "downloaded_this_run": downloaded})
                        except MissingPublication as exc:
                            first_error = first_error or str(exc)
                            status = "partial" if row["kind"] == "issue" else "missing"
                            db.execute("""UPDATE publications SET status=?,path=NULL,sha256=NULL,
                                bytes=NULL,metadata=NULL,error=? WHERE url=?""",
                                (status, str(exc), row["url"]))
                            logger.warning("Archive publication incomplete: %s", exc)
                        except Exception as exc:
                            if not failures:
                                first_error = str(exc)
                            failures += 1
                            db.execute("UPDATE publications SET status='failed',error=? WHERE url=?", (str(exc), row["url"]))
                            logger.error("Archive publication failed: %s", exc)
                        db.commit()
                        if failures >= 3 and downloads_drained:
                            break
                    stopped = limited
                    if not limited or first_error:
                        missing = db.execute("""SELECT count(*) FROM window_items w JOIN publications p ON p.url=w.url
                            WHERE w.source=? AND w.year=? AND p.kind<>'p7m' AND p.status<>'complete'""", (source["id"], year)).fetchone()[0]
                        db.execute("UPDATE windows SET status=?,error=? WHERE source=? AND year=?", (
                            "partial" if missing else "complete", first_error, source["id"], year))
                        db.commit()
                    if failures:
                        # Stop instead of retrying a blocked or unavailable site across centuries.
                        stopped = True
                except Exception as exc:
                    db.execute("INSERT OR REPLACE INTO windows VALUES (?,?,'failed',?,?)", (
                        source["id"], year, datetime.now(timezone.utc).isoformat(), str(exc)))
                    db.commit()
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
                       "windows": [dict(row) for row in db.execute(
                           "SELECT source,status,count(*) AS count FROM windows GROUP BY source,status")],
                       "acts": [dict(row) for row in db.execute("SELECT status,count(*) AS count FROM acts GROUP BY status")],
                       "published": False, "pdf_text_extraction": "not performed", "historical_revalidation": "explicit only"}
            write_json(destination / "archive-status.json", summary)
            return summary
        finally:
            db.close()

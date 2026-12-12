"""Resumable archive of in-force EU legislation in Italian from EUR-Lex CELLAR."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from importlib.resources import files
from pathlib import Path
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .akn import AKN_NS, ELI_NS, _iso_date
from .dataset import write_json

logger = logging.getLogger(__name__)

SPARQL_URL = "https://publications.europa.eu/webapi/rdf/sparql"
CELLAR_CELEX_BASE = "https://publications.europa.eu/resource/celex"
EURLEX_WEB_BASE = "https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:"

DEFAULT_TYPES = ("R", "L", "D")
TYPE_LABELS = {
    "R": "REGOLAMENTO UE",
    "L": "DIRETTIVA UE",
    "D": "DECISIONE UE",
}
MIN_YEAR = 1952
DEFAULT_SINCE_YEAR = 1952
CONSOLIDATION_REFRESH_DAYS = 7
SPARQL_PAGE_SIZE = 5000

_CELEX_RE = re.compile(r"^[0-9]{5}[A-Z][0-9A-Za-z()_-]+$")
_LEGACY_ARTICLE_RE = re.compile(
    r"^Articolo\s+(\d+(?:\s+[a-z]+)?)\b(?:\s*[-–—:.]?\s*(.*))?$",
    re.IGNORECASE,
)
_ART_ID_RE = re.compile(r"^art_([0-9]+[a-z0-9_-]*)$", re.IGNORECASE)


class NonTextualEurlexAct(ValueError):
    """CELLAR does not expose an Italian XHTML/HTML manifestation for this act."""


def _safe_celex(celex: str) -> str:
    value = celex.strip()
    if not _CELEX_RE.fullmatch(value):
        raise ValueError(f"invalid CELEX identifier: {celex!r}")
    return value


def _clean_text(value: str) -> str:
    return " ".join(value.replace("\xa0", " ").split())


def _normalize_article_slug(value: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", "_", value.casefold()).strip("_")
    return cleaned or "x"


class _EliXhtmlParser(HTMLParser):
    """Extract articles from EUR-Lex ELI XHTML (both modern OJ and consolidated acts)."""

    def __init__(self, html: str) -> None:
        super().__init__(convert_charrefs=True)
        self.articles: list[tuple[str, str]] = []
        self._in_ignored = 0
        self._art_depth = 0
        self._art_number: str = ""
        self._art_parts: list[str] = []
        self._body_parts: list[str] = []
        self._in_body = False
        self.feed(html)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag in {"script", "style", "head"}:
            self._in_ignored += 1
            return
        if self._in_ignored:
            return
        if tag == "body":
            self._in_body = True
        if tag == "div":
            classes = set((values.get("class") or "").split())
            element_id = (values.get("id") or "").strip()
            if self._art_depth:
                self._art_depth += 1
            elif "eli-subdivision" in classes and (match := _ART_ID_RE.match(element_id)):
                self._art_depth = 1
                self._art_number = match.group(1)
                self._art_parts = []
                return
        if self._art_depth:
            if tag in {"p", "br", "li", "tr", "div"}:
                self._art_parts.append("\n")
            elif tag in {"td", "th"}:
                self._art_parts.append(" | ")
        elif self._in_body:
            if tag in {"p", "br", "li", "tr", "div", "h1", "h2", "h3", "h4"}:
                self._body_parts.append("\n")
            elif tag in {"td", "th"}:
                self._body_parts.append(" | ")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style", "head"} and self._in_ignored:
            self._in_ignored -= 1
            return
        if self._in_ignored:
            return
        if tag == "body":
            self._in_body = False
        if self._art_depth and tag == "div":
            self._art_depth -= 1
            if self._art_depth == 0:
                lines = [
                    _clean_text(line)
                    for line in "".join(self._art_parts).splitlines()
                    if _clean_text(line)
                ]
                if lines and re.fullmatch(r"Articolo\s+\S+", lines[0], re.IGNORECASE):
                    lines = lines[1:]
                text = "\n".join(lines).strip()
                if text:
                    self.articles.append((self._art_number, text))
                self._art_number = ""
                self._art_parts = []

    def handle_data(self, data: str) -> None:
        if self._in_ignored:
            return
        if self._art_depth:
            self._art_parts.append(data)
        elif self._in_body:
            self._body_parts.append(data)

    def body_lines(self) -> list[str]:
        return [
            _clean_text(line)
            for line in "".join(self._body_parts).splitlines()
            if _clean_text(line)
        ]


def parse_eurlex_html(html: str) -> list[tuple[str, str]]:
    """Parse an EUR-Lex Italian XHTML/HTML payload into (article_number, text) pairs."""
    head = html[:4096].casefold()
    if not html.strip():
        raise ValueError("empty EUR-Lex HTML payload")
    if "<rdf:rdf" in head or "request rejected" in head or "<title>access denied" in head:
        raise ValueError("EUR-Lex payload is not an HTML act")
    parser = _EliXhtmlParser(html)
    if parser.articles:
        return parser.articles
    lines = parser.body_lines()
    if not lines:
        raise ValueError("EUR-Lex HTML contains no extractable text")
    articles: list[tuple[str, str]] = []
    current_num: str | None = None
    current_lines: list[str] = []
    for line in lines:
        match = _LEGACY_ARTICLE_RE.match(line)
        if match:
            if current_num is not None and current_lines:
                articles.append((current_num, "\n".join(current_lines)))
            current_num = _clean_text(match.group(1))
            rest = _clean_text(match.group(2) or "")
            current_lines = [rest] if rest else []
        elif current_num is not None:
            current_lines.append(line)
    if current_num is not None and current_lines:
        articles.append((current_num, "\n".join(current_lines)))
    if articles:
        return articles
    return [("testo", "\n".join(lines))]


def _build_eurlex_akn(metadata: dict[str, str], articles: list[tuple[str, str]]) -> ET.Element:
    ET.register_namespace("", AKN_NS)
    ET.register_namespace("eli", ELI_NS)
    root = ET.Element(f"{{{AKN_NS}}}akomaNtoso")
    act = ET.SubElement(root, f"{{{AKN_NS}}}act")
    meta = ET.SubElement(act, f"{{{AKN_NS}}}meta")
    identification = ET.SubElement(meta, f"{{{AKN_NS}}}identification")
    work = ET.SubElement(identification, f"{{{AKN_NS}}}FRBRWork")
    ET.SubElement(work, f"{{{AKN_NS}}}FRBRalias", {"name": "urn:nir", "value": metadata["urn"]})
    if consolidated_date := _iso_date(metadata.get("consolidated_date")):
        expr = ET.SubElement(identification, f"{{{AKN_NS}}}FRBRExpression")
        ET.SubElement(
            expr, f"{{{AKN_NS}}}FRBRdate", {"date": consolidated_date, "name": "consolidation"},
        )
    if entry_date := _iso_date(metadata.get("entry_into_force")):
        lifecycle = ET.SubElement(meta, f"{{{AKN_NS}}}lifecycle")
        ET.SubElement(
            lifecycle, f"{{{AKN_NS}}}eventRef", {"type": "entryIntoForce", "date": entry_date},
        )
    proprietary = ET.SubElement(meta, f"{{{AKN_NS}}}proprietary")
    ET.SubElement(proprietary, f"{{{ELI_NS}}}id_local").text = metadata["celex"]
    for name, value in (
        ("date_publication", _iso_date(metadata.get("publication_date"))),
        ("publisher", "EUR-Lex"),
        ("source_url", metadata.get("url")),
        ("date_acquired", metadata.get("acquired_at")),
    ):
        if value:
            ET.SubElement(proprietary, f"{{{ELI_NS}}}{name}").text = value
    preface = ET.SubElement(act, f"{{{AKN_NS}}}preface")
    ET.SubElement(preface, f"{{{AKN_NS}}}docType").text = metadata["type"]
    if metadata.get("number"):
        ET.SubElement(preface, f"{{{AKN_NS}}}docNumber").text = metadata["number"]
    if doc_date := _iso_date(metadata.get("doc_date")):
        ET.SubElement(preface, f"{{{AKN_NS}}}docDate", {"date": doc_date})
    ET.SubElement(preface, f"{{{AKN_NS}}}docTitle").text = metadata["title"]
    body = ET.SubElement(act, f"{{{AKN_NS}}}body")
    occurrences: dict[str, int] = {}
    for number, text in articles:
        slug = _normalize_article_slug(number)
        occurrences[slug] = occurrences.get(slug, 0) + 1
        suffix = f"_{occurrences[slug]}" if occurrences[slug] > 1 else ""
        article = ET.SubElement(body, f"{{{AKN_NS}}}article", {"eId": f"art_{slug}{suffix}"})
        ET.SubElement(article, f"{{{AKN_NS}}}num").text = f"Art. {number}"
        paragraph = ET.SubElement(article, f"{{{AKN_NS}}}paragraph")
        content = ET.SubElement(paragraph, f"{{{AKN_NS}}}content")
        for line in text.splitlines():
            ET.SubElement(content, f"{{{AKN_NS}}}p").text = line
    return root


def _sparql_year_query(doc_type: str, year: int, limit: int, offset: int) -> str:
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?entry_date) AS ?entry_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (MAX(?cons_pair) AS ?latest_cons)
WHERE {{
  ?work cdm:resource_legal_year "{year}"^^xsd:gYear ;
        cdm:resource_legal_type "{doc_type}"^^xsd:string ;
        cdm:resource_legal_in-force "true"^^xsd:boolean ;
        cdm:resource_legal_id_celex ?celex .
  FILTER(STRSTARTS(STR(?celex), "3"))
  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> ;
        cdm:expression_title ?title .
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_entry-into-force ?entry_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{
    ?cons cdm:act_consolidated_based_on_resource_legal ?work ;
          cdm:resource_legal_id_celex ?cons_celex ;
          cdm:act_consolidated_date ?cons_date .
    ?cons_expr cdm:expression_belongs_to_work ?cons ;
               cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
    BIND(CONCAT(STR(?cons_date), "|", STR(?cons_celex)) AS ?cons_pair)
  }}
}}
GROUP BY ?celex
ORDER BY ?celex
LIMIT {limit}
OFFSET {offset}
"""


class EurlexClient:
    """CELLAR SPARQL + REST client for Italian EU secondary legislation."""

    def __init__(self, destination: Path) -> None:
        self.destination = destination
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "ItaliaCorpus/2 (public legal research; EUR-Lex CELLAR)"
        self.session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        )))

    def discover_year(self, doc_type: str, year: int) -> list[dict]:
        if doc_type not in TYPE_LABELS:
            raise ValueError(f"unsupported EUR-Lex document type: {doc_type!r}")
        entries: list[dict] = []
        offset = 0
        while True:
            query = _sparql_year_query(doc_type, year, SPARQL_PAGE_SIZE, offset)
            response = self.session.post(
                SPARQL_URL,
                data={"query": query},
                headers={"Accept": "application/sparql-results+json"},
                timeout=(15, 90),
            )
            response.raise_for_status()
            payload = response.json()
            bindings = payload.get("results", {}).get("bindings")
            if not isinstance(bindings, list):
                raise ValueError("unexpected SPARQL response from EUR-Lex CELLAR")
            for row in bindings:
                celex = _safe_celex(row["celex"]["value"])
                latest_cons = (row.get("latest_cons") or {}).get("value", "")
                cons_date = None
                cons_celex = None
                if "|" in latest_cons:
                    raw_date, raw_celex = latest_cons.split("|", 1)
                    if _iso_date(raw_date) and _CELEX_RE.fullmatch(raw_celex.strip()):
                        cons_date = _iso_date(raw_date)
                        cons_celex = raw_celex.strip()
                target_celex = cons_celex or celex
                entries.append({
                    "celex": celex,
                    "doc_type": doc_type,
                    "year": year,
                    "doc_date": _iso_date((row.get("doc_date") or {}).get("value")),
                    "publication_date": _iso_date((row.get("pub_date") or {}).get("value")),
                    "entry_into_force": _iso_date((row.get("entry_date") or {}).get("value")),
                    "eli": (row.get("eli") or {}).get("value") or None,
                    "number": (row.get("number") or {}).get("value") or None,
                    "title": _clean_text((row.get("title") or {}).get("value", "")) or celex,
                    "consolidated_celex": cons_celex,
                    "consolidated_date": cons_date,
                    "target_celex": target_celex,
                    "source_format": "V" if cons_celex else "O",
                })
            if len(bindings) < SPARQL_PAGE_SIZE:
                break
            offset += SPARQL_PAGE_SIZE
        return entries

    def fetch_xhtml(self, celex: str) -> bytes:
        safe = _safe_celex(celex)
        url = f"{CELLAR_CELEX_BASE}/{quote(safe, safe='')}"
        response = self.session.get(
            url,
            headers={
                "Accept": "application/xhtml+xml, text/html",
                "Accept-Language": "ita",
            },
            timeout=(15, 60),
        )
        if response.status_code in {404, 406}:
            raise NonTextualEurlexAct(f"no Italian HTML/XHTML manifestation for {safe}")
        response.raise_for_status()
        content_type = (response.headers.get("Content-Type") or "").casefold()
        if content_type and not any(
            token in content_type for token in ("xhtml", "html", "xml")
        ):
            raise NonTextualEurlexAct(f"non-HTML manifestation ({content_type}) for {safe}")
        if "rdf+xml" in content_type or response.content.lstrip().startswith(b"%PDF-"):
            raise NonTextualEurlexAct(f"non-textual manifestation for {safe}")
        time.sleep(0.1)
        return response.content

    def acquire_act(self, entry: dict) -> dict:
        celex = _safe_celex(entry["celex"])
        target_celex = _safe_celex(entry["target_celex"])
        source_format = entry["source_format"]
        consolidated_date = entry.get("consolidated_date")
        try:
            raw = self.fetch_xhtml(target_celex)
        except NonTextualEurlexAct:
            if target_celex == celex:
                raise
            target_celex = celex
            source_format = "O"
            consolidated_date = None
            raw = self.fetch_xhtml(celex)
        articles = parse_eurlex_html(raw.decode("utf-8", errors="replace"))
        urn = f"urn:eurlex:celex:{celex}"
        acquired_at = datetime.now(timezone.utc).isoformat()
        metadata = {
            "celex": celex,
            "urn": urn,
            "type": TYPE_LABELS[entry["doc_type"]],
            "number": entry.get("number") or "",
            "doc_date": entry.get("doc_date") or "",
            "publication_date": entry.get("publication_date") or "",
            "entry_into_force": entry.get("entry_into_force") or "",
            "consolidated_date": consolidated_date or "",
            "title": entry["title"],
            "url": entry.get("eli") or f"{EURLEX_WEB_BASE}{celex}",
            "acquired_at": acquired_at,
        }
        root = _build_eurlex_akn(metadata, articles)
        target = self.destination / "xml" / entry["doc_type"] / str(entry["year"]) / f"{celex}.xml"
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(".tmp")
        ET.ElementTree(root).write(temporary, encoding="utf-8", xml_declaration=True)
        temporary.replace(target)
        xml_bytes = target.read_bytes()
        return {
            "celex": celex,
            "urn": urn,
            "doc_type": entry["doc_type"],
            "year": entry["year"],
            "target_celex": target_celex,
            "source_format": source_format,
            "consolidated_date": consolidated_date,
            "doc_date": entry.get("doc_date"),
            "publication_date": entry.get("publication_date"),
            "entry_into_force": entry.get("entry_into_force"),
            "title": entry["title"],
            "url": metadata["url"],
            "acquired_at": acquired_at,
            "articles": len(articles),
            "path": target.relative_to(self.destination).as_posix(),
            "xml_bytes": len(xml_bytes),
            "xml_sha256": hashlib.sha256(xml_bytes).hexdigest(),
        }


def _database(destination: Path) -> sqlite3.Connection:
    db = sqlite3.connect(destination / "archive.sqlite")
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS windows (
            doc_type TEXT NOT NULL,
            year INTEGER NOT NULL,
            status TEXT NOT NULL,
            checked_at TEXT,
            error TEXT,
            PRIMARY KEY (doc_type, year)
        );
        CREATE TABLE IF NOT EXISTS acts (
            celex TEXT PRIMARY KEY,
            doc_type TEXT NOT NULL,
            year INTEGER NOT NULL,
            target_celex TEXT,
            consolidated_date TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            record TEXT,
            error TEXT
        );
        CREATE INDEX IF NOT EXISTS eurlex_acts_export
            ON acts(status, doc_type, celex);
    """)
    return db


def _file_checksum(destination: Path, relative: str | None) -> str | None:
    if not relative or not (path := destination / relative).is_file():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_archive(db: sqlite3.Connection, destination: Path) -> int:
    """Audit archived EUR-Lex XML checksums and reopen damaged acts/windows."""
    damaged = 0
    for row in db.execute(
        "SELECT celex, doc_type, year, record FROM acts WHERE status='complete'"
    ).fetchall():
        record = json.loads(row["record"]) if row["record"] else {}
        digest = _file_checksum(destination, record.get("path"))
        if digest is None or digest != record.get("xml_sha256"):
            damaged += 1
            db.execute(
                "UPDATE acts SET status='pending', error='disk verification failed' WHERE celex=?",
                (row["celex"],),
            )
            db.execute(
                "UPDATE windows SET status='pending' WHERE doc_type=? AND year=?",
                (row["doc_type"], row["year"]),
            )
    db.commit()
    return damaged


def _window_is_fresh(prior: sqlite3.Row | None, year: int, current_year: int) -> bool:
    if prior is None or year >= current_year or prior["status"] != "complete":
        return False
    checked_at = prior["checked_at"]
    if not checked_at:
        return False
    try:
        checked = datetime.fromisoformat(checked_at)
    except ValueError:
        return False
    return datetime.now(timezone.utc) - checked < timedelta(days=CONSOLIDATION_REFRESH_DAYS)


def archive(
    destination: Path,
    *,
    since_year: int = DEFAULT_SINCE_YEAR,
    until_year: int | None = None,
    doc_types: tuple[str, ...] = DEFAULT_TYPES,
    max_downloads: int | None = None,
    verify: bool = False,
    on_progress: Callable[[], None] | None = None,
) -> dict:
    """Resumable acquisition of in-force EU secondary legislation in Italian."""
    import fcntl

    current_year = datetime.now(timezone.utc).year
    end = until_year if until_year is not None else current_year
    if since_year < MIN_YEAR or end < since_year or not doc_types or set(doc_types) - set(TYPE_LABELS):
        raise ValueError("invalid EUR-Lex archive years or document types")
    if max_downloads is not None and max_downloads < 1:
        raise ValueError("max_downloads must be positive")

    destination.mkdir(parents=True, exist_ok=True)
    with (destination / ".archive.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (destination / "SOURCE_CONDITIONS.md").write_text(
            files("italia_corpus").joinpath("SOURCE_CONDITIONS.md").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        downloaded = 0

        def progress(phase: str, **window: str | int) -> float:
            write_json(destination / "archive-progress.json", {
                "pid": os.getpid(),
                "phase": phase,
                **window,
                "downloaded_this_run": downloaded,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            })
            if on_progress is not None:
                on_progress()
            return time.monotonic()

        progress("initializing")
        client = EurlexClient(destination)
        db = _database(destination)
        stopped = False
        final_phase = "interrupted"
        window: dict[str, str | int] = {}
        try:
            if verify:
                verify_archive(db, destination)
            type_order = {code: idx for idx, code in enumerate(DEFAULT_TYPES)}
            tasks = [
                (doc_type, year)
                for year in range(end, since_year - 1, -1)
                for doc_type in sorted(set(doc_types), key=lambda code: type_order[code])
            ]
            db.executemany(
                "INSERT OR IGNORE INTO windows VALUES (?,?,'queued',NULL,NULL)", tasks,
            )
            db.commit()

            for doc_type, year in tasks:
                prior = db.execute(
                    "SELECT status, checked_at FROM windows WHERE doc_type=? AND year=?",
                    (doc_type, year),
                ).fetchone()
                if _window_is_fresh(prior, year, current_year):
                    continue
                window = {"doc_type": doc_type, "year": year}
                progress("discovery", **window)
                try:
                    entries = client.discover_year(doc_type, year)
                    db.execute(
                        "INSERT OR REPLACE INTO windows VALUES (?,?,'pending',?,NULL)",
                        (doc_type, year, datetime.now(timezone.utc).isoformat()),
                    )
                    db.commit()
                    pending_entries: list[dict] = []
                    for entry in entries:
                        existing = db.execute(
                            "SELECT status, target_celex, record FROM acts WHERE celex=?",
                            (entry["celex"],),
                        ).fetchone()
                        if existing is not None:
                            if existing["status"] == "non_textual" and existing["target_celex"] == entry["target_celex"]:
                                continue
                            if existing["status"] == "complete" and existing["target_celex"] == entry["target_celex"]:
                                rec = json.loads(existing["record"]) if existing["record"] else {}
                                rel = rec.get("path")
                                size = rec.get("xml_bytes")
                                if rel and (destination / rel).is_file() and (
                                    size is None or (destination / rel).stat().st_size == size
                                ):
                                    continue
                        pending_entries.append(entry)

                    limited = False
                    if max_downloads is not None:
                        remaining = max_downloads - downloaded
                        limited = len(pending_entries) > remaining
                        pending_entries = pending_entries[:remaining]

                    progress_at = progress("acquiring", **window) if pending_entries else time.monotonic()
                    progress_items = 0
                    failures = 0
                    first_error: str | None = None
                    uncommitted = 0

                    for entry in pending_entries:
                        if shutil.disk_usage(destination).free < 20 * 1024 ** 3:
                            raise OSError("less than 20 GiB free; archive paused without deleting data")
                        try:
                            record = client.acquire_act(entry)
                            db.execute(
                                """INSERT OR REPLACE INTO acts
                                   (celex, doc_type, year, target_celex, consolidated_date, status, record, error)
                                   VALUES (?,?,?,?,?,'complete',?,NULL)""",
                                (
                                    record["celex"], doc_type, year, record["target_celex"],
                                    record["consolidated_date"], json.dumps(record, ensure_ascii=False),
                                ),
                            )
                            downloaded += 1
                            uncommitted += 1
                        except NonTextualEurlexAct as exc:
                            db.execute(
                                """INSERT OR REPLACE INTO acts
                                   (celex, doc_type, year, target_celex, consolidated_date, status, record, error)
                                   VALUES (?,?,?,?,?,'non_textual',NULL,?)""",
                                (
                                    entry["celex"], doc_type, year, entry["target_celex"],
                                    entry.get("consolidated_date"), str(exc),
                                ),
                            )
                            uncommitted += 1
                        except Exception as exc:
                            if not failures:
                                first_error = str(exc)
                            failures += 1
                            db.execute(
                                """INSERT OR REPLACE INTO acts
                                   (celex, doc_type, year, target_celex, consolidated_date, status, record, error)
                                   VALUES (?,?,?,?,?,'failed',NULL,?)""",
                                (
                                    entry["celex"], doc_type, year, entry["target_celex"],
                                    entry.get("consolidated_date"), str(exc),
                                ),
                            )
                            db.commit()
                            uncommitted = 0
                            logger.error("EUR-Lex act %s failed: %s", entry["celex"], exc)
                        if uncommitted >= 25:
                            db.commit()
                            uncommitted = 0
                        progress_items += 1
                        if progress_items >= 25 or time.monotonic() - progress_at >= 5:
                            progress_at = progress("acquiring", **window)
                            progress_items = 0
                        if failures >= 3:
                            break
                    if uncommitted:
                        db.commit()
                    stopped = limited
                    if not limited or first_error:
                        status = "partial" if failures else "complete"
                        db.execute(
                            "UPDATE windows SET status=?, checked_at=?, error=? WHERE doc_type=? AND year=?",
                            (status, datetime.now(timezone.utc).isoformat(), first_error, doc_type, year),
                        )
                        db.commit()
                    if failures:
                        stopped = True
                except Exception as exc:
                    db.execute(
                        "INSERT OR REPLACE INTO windows VALUES (?,?,'failed',?,?)",
                        (doc_type, year, datetime.now(timezone.utc).isoformat(), str(exc)),
                    )
                    db.commit()
                    logger.error("EUR-Lex window %s %s failed: %s", doc_type, year, exc)
                    stopped = True
                if stopped:
                    break

            summary = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "pid": os.getpid(),
                "requested": {
                    "since_year": since_year,
                    "until_year": end,
                    "doc_types": list(doc_types),
                },
                "requested_type_years": len(tasks),
                "downloaded_this_run": downloaded,
                "bounded_or_interrupted": stopped,
                "windows": [
                    dict(row) for row in db.execute(
                        "SELECT doc_type, status, count(*) AS count FROM windows GROUP BY doc_type, status"
                    )
                ],
                "acts": [
                    dict(row) for row in db.execute(
                        "SELECT doc_type, status, count(*) AS count FROM acts GROUP BY doc_type, status"
                    )
                ],
            }
            write_json(destination / "archive-status.json", summary)
            final_phase = "paused" if stopped else "complete"
            return summary
        finally:
            try:
                db.commit()
            finally:
                db.close()
            progress(final_phase, **window)

"""Resumable archive of in-force EU legislation in Italian from EUR-Lex CELLAR."""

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
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from importlib.resources import files
from pathlib import Path
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import InvalidHeader
from urllib3.util.retry import Retry

from .akn import AKN_NS, ELI_NS, _iso_date
from .archive_files import archive_sha256, matches_archive_size
from .dataset import write_json

logger = logging.getLogger(__name__)

SPARQL_URL = "https://publications.europa.eu/webapi/rdf/sparql"
CELLAR_CELEX_BASE = "https://publications.europa.eu/resource/celex"
EURLEX_WEB_BASE = "https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:"

DEFAULT_TYPES = ("R", "L")
TYPE_LABELS = {
    "R": "REGOLAMENTO UE",
    "L": "DIRETTIVA UE",
    "D": "DECISIONE UE",
}
DEFAULT_WORKERS = 10
DEFAULT_PACER_INTERVAL = 0.01
MIN_YEAR = 1952
DEFAULT_SINCE_YEAR = 1952
CONSOLIDATION_REFRESH_DAYS = 7
SPARQL_PAGE_SIZE = 5000
SPARQL_DISCOVERY_WORKERS = 3
SPARQL_CHUNK_RECENT_YEARS = 4
SPARQL_CHUNK_HISTORICAL_YEARS = 15
SPARQL_CHUNK_DIRECTIVE_YEARS = 25
SPARQL_RECENT_CUTOFF_YEAR = 2005
COMMIT_BATCH_SIZE = 100
DISK_USAGE_CHECK_INTERVAL = 25
PARSER_VERSION = 3

ET.register_namespace("", AKN_NS)
ET.register_namespace("eli", ELI_NS)

_CELEX_RE = re.compile(r"^[0-9]{5}[A-Z][0-9A-Za-z()_-]+$")
_LEGACY_ARTICLE_RE = re.compile(
    r"^(?:Articolo|Art\.)\s+(\d+(?:\s+[a-z]+)?|unico)\b(?:\s*[-–—:.]?\s*(.*))?$",
    re.IGNORECASE,
)
_ARTICLE_HEADING_RE = re.compile(r"Articolo\s+\S+", re.IGNORECASE)
_ART_ID_RE = re.compile(r"^art_([0-9]+[a-z0-9_-]*)$", re.IGNORECASE)
_RCT_ID_RE = re.compile(r"^rct_([0-9]+[a-z0-9_-]*)$", re.IGNORECASE)
_ANX_ID_RE = re.compile(r"^anx(?:_([a-z0-9_-]+))?$", re.IGNORECASE)
_CONSOLIDATION_MARKER_RE = re.compile(r"[▼►]\s*[A-Z]\d+\s*|[◄▼►]")
_IGNORED_TAGS = frozenset({"script", "style", "head"})
_ART_BLOCK_TAGS = frozenset({"p", "br", "li", "tr", "div"})
_BODY_BLOCK_TAGS = frozenset({"p", "br", "li", "tr", "div", "h1", "h2", "h3", "h4"})
_TABLE_CELL_TAGS = frozenset({"td", "th"})


class NonTextualEurlexAct(ValueError):
    """CELLAR does not expose an Italian XHTML/HTML manifestation for this act."""


class _DeadlineReached(Exception):
    """Internal signal that a worker stopped waiting because deadline_monotonic expired."""


def _safe_celex(celex: str) -> str:
    value = celex.strip()
    if not _CELEX_RE.fullmatch(value):
        raise ValueError(f"invalid CELEX identifier: {celex!r}")
    return value


def _clean_text(value: str) -> str:
    cleaned = _CONSOLIDATION_MARKER_RE.sub(" ", value.replace("\xa0", " "))
    return " ".join(cleaned.split())


def _normalize_article_slug(value: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", "_", value.casefold()).strip("_")
    return cleaned or "x"


class _EliXhtmlParser(HTMLParser):
    """Extract articles, recitals and annexes from EUR-Lex ELI XHTML."""

    def __init__(self, html: str) -> None:
        super().__init__(convert_charrefs=True)
        self.articles: list[tuple[str, str]] = []
        self.recitals: list[str] = []
        self.annexes: list[tuple[str, str]] = []
        self._in_ignored = 0
        self._block_kind: str = ""
        self._block_depth = 0
        self._block_id: str = ""
        self._block_parts: list[str] = []
        self._body_parts: list[str] = []
        self._in_body = False
        self._collect_body = True
        self.feed(html)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _IGNORED_TAGS:
            self._in_ignored += 1
            return
        if self._in_ignored:
            return
        if tag == "body":
            self._in_body = True
            return
        if tag == "div":
            if self._block_depth:
                self._block_depth += 1
                self._block_parts.append("\n")
                return
            cls = ""
            element_id = ""
            for name, value in attrs:
                if name == "class" and value:
                    cls = value
                elif name == "id" and value:
                    element_id = value
            classes = cls.split() if cls else []
            stripped_id = element_id.strip()
            if "eli-subdivision" in classes:
                if match := _ART_ID_RE.match(stripped_id):
                    self._block_kind = "art"
                    self._block_depth = 1
                    self._block_id = match.group(1)
                    self._block_parts = []
                    return
                if match := _RCT_ID_RE.match(stripped_id):
                    self._block_kind = "rct"
                    self._block_depth = 1
                    self._block_id = match.group(1)
                    self._block_parts = []
                    return
            if match := _ANX_ID_RE.match(stripped_id):
                self._block_kind = "anx"
                self._block_depth = 1
                self._block_id = match.group(1) or "unico"
                self._block_parts = []
                return
            if self._in_body and self._collect_body:
                self._body_parts.append("\n")
            return
        if self._block_depth:
            if tag in _ART_BLOCK_TAGS:
                self._block_parts.append("\n")
            elif tag in _TABLE_CELL_TAGS:
                self._block_parts.append(" | ")
        elif self._in_body and self._collect_body:
            if tag in _BODY_BLOCK_TAGS:
                self._body_parts.append("\n")
            elif tag in _TABLE_CELL_TAGS:
                self._body_parts.append(" | ")

    def handle_endtag(self, tag: str) -> None:
        if tag in _IGNORED_TAGS and self._in_ignored:
            self._in_ignored -= 1
            return
        if self._in_ignored:
            return
        if tag == "body":
            self._in_body = False
            return
        if self._block_depth and tag == "div":
            self._block_depth -= 1
            if self._block_depth == 0:
                lines = [
                    cleaned
                    for line in "".join(self._block_parts).splitlines()
                    if (cleaned := _clean_text(line))
                ]
                if self._block_kind == "art":
                    if lines and _ARTICLE_HEADING_RE.fullmatch(lines[0]):
                        lines = lines[1:]
                    text = "\n".join(lines).strip()
                    if text:
                        self.articles.append((self._block_id, text))
                        if self._collect_body:
                            self._collect_body = False
                            self._body_parts.clear()
                elif self._block_kind == "rct":
                    text = " ".join(lines).strip()
                    if text:
                        self.recitals.append(text)
                elif self._block_kind == "anx":
                    text = "\n".join(lines).strip()
                    if text:
                        self.annexes.append((self._block_id, text))
                self._block_kind = ""
                self._block_id = ""
                self._block_parts = []

    def handle_data(self, data: str) -> None:
        if self._in_ignored:
            return
        if self._block_depth:
            self._block_parts.append(data)
        elif self._in_body and self._collect_body:
            self._body_parts.append(data)

    def body_lines(self) -> list[str]:
        return [
            cleaned
            for line in "".join(self._body_parts).splitlines()
            if (cleaned := _clean_text(line))
        ]


def parse_eurlex_document(
    html: str,
) -> tuple[list[tuple[str, str]], list[str], list[tuple[str, str]]]:
    """Parse an EUR-Lex Italian XHTML/HTML payload into (articles, recitals, annexes)."""
    head = html[:4096].casefold()
    if not html.strip():
        raise ValueError("empty EUR-Lex HTML payload")
    if "<rdf:rdf" in head or "request rejected" in head or "<title>access denied" in head:
        raise ValueError("EUR-Lex payload is not an HTML act")
    parser = _EliXhtmlParser(html)
    if parser.articles:
        return parser.articles, parser.recitals, parser.annexes
    lines = parser.body_lines()
    if not lines:
        if parser.annexes:
            return parser.annexes, parser.recitals, []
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
        return articles, parser.recitals, parser.annexes
    return [("testo", "\n".join(lines))], parser.recitals, parser.annexes


def parse_eurlex_html(html: str) -> list[tuple[str, str]]:
    """Parse an EUR-Lex Italian XHTML/HTML payload into (article_number, text) pairs."""
    articles, _, _ = parse_eurlex_document(html)
    return articles


def _build_eurlex_akn(
    metadata: dict[str, str],
    articles: list[tuple[str, str]],
    *,
    recitals: list[str] | tuple[str, ...] = (),
    annexes: list[tuple[str, str]] | tuple[tuple[str, str], ...] = (),
) -> ET.Element:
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
    if recitals:
        preamble = ET.SubElement(act, f"{{{AKN_NS}}}preamble")
        recitals_el = ET.SubElement(preamble, f"{{{AKN_NS}}}recitals")
        for recital_text in recitals:
            recital = ET.SubElement(recitals_el, f"{{{AKN_NS}}}recital")
            ET.SubElement(recital, f"{{{AKN_NS}}}p").text = recital_text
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
    if annexes:
        attachments = ET.SubElement(act, f"{{{AKN_NS}}}attachments")
        anx_occurrences: dict[str, int] = {}
        for anx_id, text in annexes:
            slug = _normalize_article_slug(anx_id)
            anx_occurrences[slug] = anx_occurrences.get(slug, 0) + 1
            suffix = f"_{anx_occurrences[slug]}" if anx_occurrences[slug] > 1 else ""
            attachment = ET.SubElement(attachments, f"{{{AKN_NS}}}attachment")
            doc = ET.SubElement(attachment, f"{{{AKN_NS}}}doc", {"name": f"Allegato {anx_id}"})
            main_body = ET.SubElement(doc, f"{{{AKN_NS}}}mainBody")
            article = ET.SubElement(
                main_body, f"{{{AKN_NS}}}article", {"eId": f"anx_{slug}{suffix}"}
            )
            ET.SubElement(article, f"{{{AKN_NS}}}num").text = f"Allegato {anx_id}"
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


def _sparql_year_range_query(
    doc_type: str,
    start_year: int,
    end_year: int,
    limit: int,
    offset: int,
) -> str:
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex ?year
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?entry_date) AS ?entry_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (MAX(?cons_pair) AS ?latest_cons)
WHERE {{
  ?work cdm:resource_legal_year ?year ;
        cdm:resource_legal_type "{doc_type}"^^xsd:string ;
        cdm:resource_legal_in-force "true"^^xsd:boolean ;
        cdm:resource_legal_id_celex ?celex .
  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)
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
GROUP BY ?celex ?year
ORDER BY ?year ?celex
LIMIT {limit}
OFFSET {offset}
"""


def _parse_sparql_binding(row: dict, doc_type: str, year: int) -> dict:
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
    return {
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
    }


def _stale_year_chunks(
    stale_windows: list[tuple[str, int]],
    type_order: dict[str, int],
) -> list[tuple[str, list[int]]]:
    """Group contiguous stale years per document type into bounded SPARQL range chunks."""
    by_type: dict[str, list[int]] = {}
    for doc_type, year in stale_windows:
        by_type.setdefault(doc_type, []).append(year)
    chunks: list[tuple[str, list[int]]] = []
    for doc_type, years in by_type.items():
        years_desc = sorted(set(years), reverse=True)
        index = 0
        while index < len(years_desc):
            start_high = years_desc[index]
            if doc_type == "L":
                max_span = SPARQL_CHUNK_DIRECTIVE_YEARS
            elif start_high >= SPARQL_RECENT_CUTOFF_YEAR:
                max_span = SPARQL_CHUNK_RECENT_YEARS
            else:
                max_span = SPARQL_CHUNK_HISTORICAL_YEARS
            chunk = [start_high]
            index += 1
            while (
                index < len(years_desc)
                and len(chunk) < max_span
                and years_desc[index] == chunk[-1] - 1
            ):
                chunk.append(years_desc[index])
                index += 1
            chunks.append((doc_type, chunk))
    chunks.sort(key=lambda item: (-item[1][0], type_order[item[0]]))
    return chunks


class EurlexRequestPacer:
    """Share request spacing, AIMD backoff recovery, and deadline cutoff across threads."""

    def __init__(
        self,
        interval: float = DEFAULT_PACER_INTERVAL,
        *,
        min_backoff: float = 1.0,
        max_backoff: float = 30.0,
        recovery_streak: int = 10,
        recovery_factor: float = 0.5,
        deadline_monotonic: float | None = None,
    ) -> None:
        if recovery_streak < 1:
            raise ValueError("recovery_streak must be positive")
        if not 0.0 < recovery_factor < 1.0:
            raise ValueError("recovery_factor must be strictly between 0 and 1")
        self.base_interval = max(0.0, interval)
        self.interval = self.base_interval
        self.min_backoff = min_backoff
        self.max_backoff = max_backoff
        self.recovery_streak = recovery_streak
        self.recovery_factor = recovery_factor
        self.deadline_monotonic = deadline_monotonic
        self.next_request = 0.0
        self._success_streak = 0
        self.lock = threading.Lock()

    def wait(self) -> None:
        while True:
            with self.lock:
                now = time.monotonic()
                if self.deadline_monotonic is not None and now >= self.deadline_monotonic:
                    raise _DeadlineReached()
                delay = self.next_request - now
                if delay <= 0:
                    self.next_request = now + self.interval
                    return
                if self.deadline_monotonic is not None and now + delay > self.deadline_monotonic:
                    raise _DeadlineReached()
            time.sleep(delay)

    def backoff(self, retry_after: str | None = None) -> None:
        delay = 0.0
        if retry_after:
            try:
                parsed = Retry().parse_retry_after(retry_after)
                if parsed is not None:
                    delay = max(0.0, float(parsed))
            except InvalidHeader:
                pass
        with self.lock:
            self._success_streak = 0
            self.interval = min(self.max_backoff, max(self.min_backoff, self.interval * 2))
            self.next_request = max(self.next_request, time.monotonic() + max(delay, self.interval))

    def record_success(self) -> None:
        """Gradually decay backoff interval back toward base_interval after clean responses."""
        with self.lock:
            if self.interval <= self.base_interval:
                self._success_streak = 0
                return
            self._success_streak += 1
            if self._success_streak >= self.recovery_streak:
                self._success_streak = 0
                reduced = self.interval * self.recovery_factor
                if reduced <= max(self.base_interval, 0.05):
                    self.interval = self.base_interval
                else:
                    self.interval = reduced


class EurlexClient:
    """CELLAR SPARQL + REST client for Italian EU secondary legislation."""

    def __init__(self, destination: Path, *, pacer: EurlexRequestPacer | None = None) -> None:
        self.destination = destination
        self.pacer = pacer
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "ItaliaCorpus/2 (public legal research; EUR-Lex CELLAR)"
        retry = Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        )
        # CELLAR HTTPS CELEX endpoints redirect (303) to HTTP cellar manifestation URLs.
        self.session.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=retry))
        self.session.mount("http://", HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=retry))

        # Retry SPARQL at the window level so a slow query can be split.
        self.session.mount(SPARQL_URL, HTTPAdapter(max_retries=0))

    def _sparql_bindings(self, query: str) -> list[dict]:
        timeout = (15.0, 90.0)
        if self.pacer is not None:
            self.pacer.wait()
            if self.pacer.deadline_monotonic is not None:
                remaining = self.pacer.deadline_monotonic - time.monotonic()
                if remaining <= 0:
                    raise _DeadlineReached()
                timeout = (min(15.0, remaining), min(90.0, remaining))
        response = self.session.post(
            SPARQL_URL,
            data={"query": query},
            headers={"Accept": "application/sparql-results+json"},
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
        bindings = payload.get("results", {}).get("bindings")
        if not isinstance(bindings, list):
            raise ValueError("unexpected SPARQL response from EUR-Lex CELLAR")
        if self.pacer is not None:
            self.pacer.record_success()
        return bindings

    def discover_year(self, doc_type: str, year: int) -> list[dict]:
        if doc_type not in TYPE_LABELS:
            raise ValueError(f"unsupported EUR-Lex document type: {doc_type!r}")
        entries: list[dict] = []
        offset = 0
        while True:
            query = _sparql_year_query(doc_type, year, SPARQL_PAGE_SIZE, offset)
            bindings = self._sparql_bindings(query)
            for row in bindings:
                entries.append(_parse_sparql_binding(row, doc_type, year))
            if len(bindings) < SPARQL_PAGE_SIZE:
                break
            offset += SPARQL_PAGE_SIZE
        return entries

    def discover_year_range(
        self,
        doc_type: str,
        start_year: int,
        end_year: int,
    ) -> dict[int, list[dict]]:
        if doc_type not in TYPE_LABELS:
            raise ValueError(f"unsupported EUR-Lex document type: {doc_type!r}")
        if end_year < start_year:
            raise ValueError("end_year must be >= start_year")
        if start_year == end_year or type(self).discover_year is not _DEFAULT_DISCOVER_YEAR:
            return {
                year: self.discover_year(doc_type, year)
                for year in range(end_year, start_year - 1, -1)
            }
        grouped: dict[int, list[dict]] = {
            year: [] for year in range(end_year, start_year - 1, -1)
        }
        offset = 0
        while True:
            query = _sparql_year_range_query(
                doc_type, start_year, end_year, SPARQL_PAGE_SIZE, offset,
            )
            bindings = self._sparql_bindings(query)
            for row in bindings:
                raw_year = (row.get("year") or {}).get("value", "")
                if not raw_year[:4].isdigit() or int(raw_year[:4]) not in grouped:
                    raise ValueError(f"Unexpected EUR-Lex year in SPARQL result: {raw_year!r}")
                row_year = int(raw_year[:4])
                grouped[row_year].append(_parse_sparql_binding(row, doc_type, row_year))
            if len(bindings) < SPARQL_PAGE_SIZE:
                break
            offset += SPARQL_PAGE_SIZE
        return grouped

    def _discover_windows(
        self, doc_type: str, start_year: int, end_year: int,
    ) -> dict[int, list[dict] | str]:
        """Return complete year inventories or explicit errors, never partial pages."""
        for attempt in range(2):
            try:
                grouped = self.discover_year_range(doc_type, start_year, end_year)
                return {year: grouped[year] for year in range(start_year, end_year + 1)}
            except (requests.RequestException, ValueError, KeyError) as exc:
                response = exc.response if isinstance(exc, requests.HTTPError) else None
                status = response.status_code if response is not None else None
                timed_out = isinstance(exc, requests.Timeout) or status in (408, 504)
                transient = timed_out or isinstance(exc, requests.ConnectionError) or status in (
                    429, 500, 502, 503,
                )
                if transient and self.pacer is not None:
                    retry_after = response.headers.get("Retry-After") if response is not None else None
                    self.pacer.backoff(retry_after)
                if timed_out and start_year < end_year:
                    # Restart each half from offset zero. Pages from the larger
                    # query may contain only part of a year's results.
                    middle = (start_year + end_year) // 2
                    logger.warning(
                        "Splitting slow EUR-Lex query %s %s-%s", doc_type, start_year, end_year,
                    )
                    recent = self._discover_windows(doc_type, middle + 1, end_year)
                    recent.update(self._discover_windows(doc_type, start_year, middle))
                    return recent
                if not transient or attempt:
                    return {year: str(exc) for year in range(start_year, end_year + 1)}
        raise AssertionError("EUR-Lex discovery retries exhausted without a result")

    def fetch_xhtml(
        self,
        celex: str,
        *,
        pacer: EurlexRequestPacer | None = None,
    ) -> bytes:
        safe = _safe_celex(celex)
        url = f"{CELLAR_CELEX_BASE}/{quote(safe, safe='')}"
        active_pacer = pacer if pacer is not None else self.pacer
        max_attempts = 3 if active_pacer is not None else 1
        for attempt in range(max_attempts):
            if active_pacer is not None:
                active_pacer.wait()
            try:
                response = self.session.get(
                    url,
                    headers={
                        "Accept": "application/xhtml+xml, text/html",
                        "Accept-Language": "ita",
                    },
                    timeout=(15, 60),
                )
            except requests.RequestException:
                if active_pacer is not None:
                    active_pacer.backoff()
                if attempt + 1 < max_attempts:
                    continue
                raise
            if active_pacer is not None and (
                response.status_code == 429 or 500 <= response.status_code < 600
            ):
                active_pacer.backoff(response.headers.get("Retry-After"))
                if attempt + 1 < max_attempts:
                    continue
            if active_pacer is not None and response.status_code != 429 and response.status_code < 500:
                active_pacer.record_success()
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
            return response.content
        raise AssertionError("EUR-Lex fetch retries exhausted without a result")

    def acquire_act(
        self,
        entry: dict,
        *,
        pacer: EurlexRequestPacer | None = None,
    ) -> dict:
        celex = _safe_celex(entry["celex"])
        target_celex = _safe_celex(entry["target_celex"])
        source_format = entry["source_format"]
        consolidated_date = entry.get("consolidated_date")
        try:
            raw = (
                self.fetch_xhtml(target_celex)
                if pacer is None
                else self.fetch_xhtml(target_celex, pacer=pacer)
            )
        except NonTextualEurlexAct:
            if target_celex == celex:
                raise
            target_celex = celex
            source_format = "O"
            consolidated_date = None
            raw = (
                self.fetch_xhtml(celex)
                if pacer is None
                else self.fetch_xhtml(celex, pacer=pacer)
            )
        articles, recitals, annexes = parse_eurlex_document(raw.decode("utf-8", errors="replace"))
        if source_format == "V" and not recitals and target_celex != celex:
            try:
                base_raw = (
                    self.fetch_xhtml(celex)
                    if pacer is None
                    else self.fetch_xhtml(celex, pacer=pacer)
                )
                _, base_recitals, _ = parse_eurlex_document(
                    base_raw.decode("utf-8", errors="replace")
                )
                recitals = base_recitals
            except (NonTextualEurlexAct, requests.RequestException, ValueError):
                pass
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
        root = _build_eurlex_akn(metadata, articles, recitals=recitals, annexes=annexes)
        xml_bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
        target = self.destination / "xml" / entry["doc_type"] / str(entry["year"]) / f"{celex}.xml"
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f"{target.name}.{threading.get_ident()}.tmp")
        try:
            temporary.write_bytes(xml_bytes)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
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
            "articles": len(articles) + len(annexes),
            "recitals": len(recitals),
            "annexes": len(annexes),
            "parser_version": PARSER_VERSION,
            "path": target.relative_to(self.destination).as_posix(),
            "xml_bytes": len(xml_bytes),
            "xml_sha256": hashlib.sha256(xml_bytes).hexdigest(),
        }


_DEFAULT_DISCOVER_YEAR = EurlexClient.discover_year
_DEFAULT_DISCOVER_YEAR_RANGE = EurlexClient.discover_year_range


def eurlex_act_results(
    destination: Path,
    entries: list[dict],
    workers: int,
    pacer: EurlexRequestPacer,
    *,
    deadline_monotonic: float | None = None,
) -> Iterator[tuple[dict, dict | None, Exception | None, bool]]:
    sessions = threading.local()
    created_clients: list[EurlexClient] = []
    clients_lock = threading.Lock()

    def download(entry: dict) -> tuple[dict | None, Exception | None]:
        if not hasattr(sessions, "client"):
            worker_client = EurlexClient(destination, pacer=pacer)
            # Retries must pass through the shared pacer, not happen inside urllib3.
            worker_client.session.mount(
                "https://", HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=0),
            )
            worker_client.session.mount(
                "http://", HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=0),
            )
            sessions.client = worker_client
            with clients_lock:
                created_clients.append(worker_client)
        try:
            return sessions.client.acquire_act(entry), None
        except Exception as exc:
            return None, exc

    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending: dict[Future[tuple[dict | None, Exception | None]], dict] = {}
            position = 0
            failures = 0
            deadline_reached = False
            disk_low = False
            while position < len(entries) or pending:
                while (
                    failures < 3
                    and not deadline_reached
                    and not disk_low
                    and position < len(entries)
                    and len(pending) < workers
                ):
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        deadline_reached = True
                        break
                    if (
                        position % DISK_USAGE_CHECK_INTERVAL == 0
                        and shutil.disk_usage(destination).free < 20 * 1024 ** 3
                    ):
                        if not pending:
                            raise OSError("less than 20 GiB free; archive paused without deleting data")
                        disk_low = True
                        break
                    entry = entries[position]
                    pending[pool.submit(download, entry)] = entry
                    position += 1
                if not pending:
                    if disk_low:
                        raise OSError("less than 20 GiB free; archive paused without deleting data")
                    break
                completed, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in completed:
                    entry = pending.pop(future)
                    record, error = future.result()
                    if isinstance(error, _DeadlineReached):
                        deadline_reached = True
                        continue
                    if error is not None and not isinstance(error, NonTextualEurlexAct):
                        failures += 1
                    drained = not pending and (
                        position == len(entries) or failures >= 3 or deadline_reached or disk_low
                    )
                    yield entry, record, error, drained
    finally:
        for worker_client in created_clients:
            worker_client.session.close()


def _database(destination: Path) -> sqlite3.Connection:
    db = sqlite3.connect(destination / "archive.sqlite")
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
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


def verify_archive(db: sqlite3.Connection, destination: Path) -> int:
    """Audit archived EUR-Lex XML checksums and reopen damaged acts/windows."""
    damaged = 0
    # Finish each page before changing status, which affects the export index.
    last_rowid = None
    hash_workers = min(4, max(1, os.cpu_count() or 1))
    with ThreadPoolExecutor(max_workers=hash_workers) as hash_pool:
        while True:
            where = "WHERE status='complete'" if last_rowid is None else "WHERE status='complete' AND rowid>?"
            rows = db.execute(
                f"SELECT rowid,doc_type,year,record FROM acts NOT INDEXED {where} "
                "ORDER BY rowid LIMIT 512",
                () if last_rowid is None else (last_rowid,),
            ).fetchall()
            if not rows:
                break
            last_rowid = rows[-1]["rowid"]
            records = [json.loads(row["record"]) if row["record"] else {} for row in rows]
            paths = [record.get("path") for record in records]
            if len(paths) > 16 and hash_workers > 1:
                digests = list(hash_pool.map(lambda rel: archive_sha256(destination, rel), paths))
            else:
                digests = [archive_sha256(destination, rel) for rel in paths]
            invalid = []
            reopened: set[tuple[str, int]] = set()
            for row, record, digest in zip(rows, records, digests, strict=True):
                if digest is None or digest != record.get("xml_sha256"):
                    invalid.append((row["rowid"],))
                    reopened.add((row["doc_type"], row["year"]))
            if invalid:
                # The runner commits on interruption. Reopen each affected window before
                # marking its acts pending so no repair is hidden behind a complete window.
                db.executemany(
                    "UPDATE windows SET status='pending' WHERE doc_type=? AND year=?", reopened
                )
                db.executemany(
                    "UPDATE acts SET status='pending', error='disk verification failed' WHERE rowid=?",
                    invalid,
                )
                damaged += len(invalid)
    db.commit()
    return damaged


def _load_existing_acts(db: sqlite3.Connection, celexes: list[str]) -> dict[str, sqlite3.Row]:
    existing: dict[str, sqlite3.Row] = {}
    for start in range(0, len(celexes), 500):
        batch = celexes[start : start + 500]
        placeholders = ",".join("?" for _ in batch)
        for row in db.execute(
            f"SELECT celex, status, target_celex, record FROM acts WHERE celex IN ({placeholders})",
            batch,
        ):
            existing[row["celex"]] = row
    return existing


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
    workers: int = DEFAULT_WORKERS,
    deadline_monotonic: float | None = None,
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
    if isinstance(workers, bool) or not 1 <= workers <= 16:
        raise ValueError("workers must be between 1 and 16")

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
        discovery_pacer = EurlexRequestPacer(interval=0, deadline_monotonic=deadline_monotonic)
        client = EurlexClient(destination, pacer=discovery_pacer)
        pacer = EurlexRequestPacer(deadline_monotonic=deadline_monotonic)
        db = _database(destination)
        stopped = False
        discovery_failed = False
        stopped_by_deadline = False
        final_phase = "interrupted"
        window: dict[str, str | int] = {}
        discovery_clients: list[EurlexClient] = []
        discovery_clients_lock = threading.Lock()
        try:
            if verify:
                verify_archive(db, destination)
            type_order = {code: idx for idx, code in enumerate(TYPE_LABELS)}
            tasks = [
                (doc_type, year)
                for year in range(end, since_year - 1, -1)
                for doc_type in sorted(set(doc_types), key=lambda code: type_order[code])
            ]
            db.executemany(
                "INSERT OR IGNORE INTO windows VALUES (?,?,'queued',NULL,NULL)", tasks,
            )
            db.commit()

            prior_windows = {
                (row["doc_type"], row["year"]): row
                for row in db.execute("SELECT doc_type, year, status, checked_at FROM windows")
            }
            stale_windows = [
                (doc_type, year)
                for doc_type, year in tasks
                if not _window_is_fresh(prior_windows.get((doc_type, year)), year, current_year)
            ]
            chunks = _stale_year_chunks(stale_windows, type_order)

            def _deadline_expired() -> bool:
                return deadline_monotonic is not None and time.monotonic() >= deadline_monotonic

            use_prefetch = (
                len(chunks) > 1
                and max_downloads is None
                and type(client).discover_year is _DEFAULT_DISCOVER_YEAR
                and type(client).discover_year_range is _DEFAULT_DISCOVER_YEAR_RANGE
            )
            discovery_local = threading.local()

            def _discover_chunk_worker(
                doc_type: str, start_year: int, end_year: int,
            ) -> dict[int, list[dict] | str]:
                if not hasattr(discovery_local, "client"):
                    worker_client = EurlexClient(destination, pacer=discovery_pacer)
                    discovery_local.client = worker_client
                    with discovery_clients_lock:
                        discovery_clients.append(worker_client)
                return discovery_local.client._discover_windows(doc_type, start_year, end_year)

            prefetch_pool: ThreadPoolExecutor | None = (
                ThreadPoolExecutor(max_workers=min(SPARQL_DISCOVERY_WORKERS, len(chunks)))
                if use_prefetch
                else None
            )
            prefetched: deque[Future[dict[int, list[dict] | str]]] = deque()
            next_chunk_idx = 0

            def _fill_prefetch() -> None:
                nonlocal next_chunk_idx
                if prefetch_pool is None:
                    return
                while (
                    next_chunk_idx < len(chunks)
                    and len(prefetched) < SPARQL_DISCOVERY_WORKERS
                    and not _deadline_expired()
                ):
                    c_type, c_years = chunks[next_chunk_idx]
                    next_chunk_idx += 1
                    fut = prefetch_pool.submit(_discover_chunk_worker, c_type, c_years[-1], c_years[0])
                    prefetched.append(fut)

            try:
                chunk_idx = 0
                while chunk_idx < len(chunks):
                    if _deadline_expired():
                        stopped = True
                        stopped_by_deadline = True
                        break
                    doc_type, chunk_years = chunks[chunk_idx]
                    window = {"doc_type": doc_type, "year": chunk_years[0]}
                    progress("discovery", **window)
                    try:
                        if prefetch_pool is not None:
                            _fill_prefetch()
                            if not prefetched:
                                raise _DeadlineReached()
                            future = prefetched.popleft()
                            _fill_prefetch()
                            grouped_entries = future.result()
                        else:
                            grouped_entries = client._discover_windows(
                                doc_type, chunk_years[-1], chunk_years[0],
                            )
                    except _DeadlineReached:
                        stopped = True
                        stopped_by_deadline = True
                        break
                    chunk_idx += 1

                    for year in chunk_years:
                        if _deadline_expired():
                            stopped = True
                            stopped_by_deadline = True
                            break
                        window = {"doc_type": doc_type, "year": year}
                        try:
                            entries = grouped_entries[year]
                            if isinstance(entries, str):
                                discovery_failed = True
                                db.execute(
                                    "INSERT OR REPLACE INTO windows VALUES (?,?,'failed',?,?)",
                                    (doc_type, year, datetime.now(timezone.utc).isoformat(), entries),
                                )
                                db.commit()
                                logger.error("EUR-Lex discovery %s %s failed: %s", doc_type, year, entries)
                                continue
                            db.execute(
                                "INSERT OR REPLACE INTO windows VALUES (?,?,'pending',?,NULL)",
                                (doc_type, year, datetime.now(timezone.utc).isoformat()),
                            )
                            db.commit()
                            existing_map = _load_existing_acts(
                                db, [entry["celex"] for entry in entries],
                            )
                            pending_entries: list[dict] = []
                            for entry in entries:
                                existing = existing_map.get(entry["celex"])
                                if existing is not None:
                                    if (
                                        existing["status"] == "non_textual"
                                        and existing["target_celex"] == entry["target_celex"]
                                    ):
                                        continue
                                    if (
                                        existing["status"] == "complete"
                                        and existing["target_celex"] == entry["target_celex"]
                                    ):
                                        rec = json.loads(existing["record"]) if existing["record"] else {}
                                        rel = rec.get("path")
                                        size = rec.get("xml_bytes")
                                        if (
                                            rel
                                            and matches_archive_size(destination / rel, size)
                                            and int(rec.get("parser_version") or 1) >= PARSER_VERSION
                                        ):
                                            continue
                                pending_entries.append(entry)

                            limited = False
                            if max_downloads is not None:
                                remaining = max_downloads - downloaded
                                limited = len(pending_entries) > remaining
                                pending_entries = pending_entries[:remaining]

                            progress_at = (
                                progress("acquiring", **window)
                                if pending_entries
                                else time.monotonic()
                            )
                            progress_items = 0
                            failures = 0
                            first_error: str | None = None
                            uncommitted = 0
                            processed = 0

                            for entry, record, error, drained in eurlex_act_results(
                                destination,
                                pending_entries,
                                workers,
                                pacer,
                                deadline_monotonic=deadline_monotonic,
                            ):
                                processed += 1
                                try:
                                    if error is not None:
                                        raise error
                                    assert record is not None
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
                                if uncommitted >= COMMIT_BATCH_SIZE:
                                    db.commit()
                                    uncommitted = 0
                                progress_items += 1
                                if progress_items >= 25 or time.monotonic() - progress_at >= 5:
                                    progress_at = progress("acquiring", **window)
                                    progress_items = 0
                                if failures >= 3 and drained:
                                    break
                            if uncommitted:
                                db.commit()
                            deadline_stopped = processed < len(pending_entries) and failures < 3
                            if deadline_stopped:
                                stopped_by_deadline = True
                            stopped = limited or deadline_stopped
                            if (not limited and not deadline_stopped) or first_error:
                                status = "partial" if (failures or deadline_stopped) else "complete"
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
                    if stopped:
                        break
            finally:
                if prefetch_pool is not None:
                    for fut in prefetched:
                        fut.cancel()
                    prefetch_pool.shutdown(wait=True, cancel_futures=True)

            stopped = stopped or discovery_failed
            summary = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "pid": os.getpid(),
                "requested": {
                    "since_year": since_year,
                    "until_year": end,
                    "doc_types": list(doc_types),
                },
                "workers": workers,
                "requested_type_years": len(tasks),
                "downloaded_this_run": downloaded,
                "bounded_or_interrupted": stopped,
                "stopped_by_deadline": stopped_by_deadline,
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
            client.session.close()
            for discovery_client in discovery_clients:
                discovery_client.session.close()
            try:
                db.commit()
            finally:
                db.close()
            progress(final_phase, **window)

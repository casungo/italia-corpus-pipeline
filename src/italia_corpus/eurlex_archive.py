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
from pathlib import Path
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import InvalidHeader
from urllib3.util.retry import Retry

from .source_conditions import SOURCE_CONDITIONS_BYTES
from .akn import AKN_NS, ELI_NS, _iso_date
from .archive_files import archive_sha256, matches_archive_size
from .dataset import write_json

logger = logging.getLogger(__name__)

SPARQL_URL = "https://publications.europa.eu/webapi/rdf/sparql"
CELLAR_CELEX_BASE = "https://publications.europa.eu/resource/celex"
EURLEX_WEB_BASE = "https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:"

DEFAULT_TYPES = ("R", "L")
SECTOR3_TYPES = ("R", "L", "D")
SECTOR5_TYPES = ("PC", "DC", "SC")
SECTOR6_TYPES = ("CJ", "CO", "CC")
TYPE_LABELS = {
    "R": "REGOLAMENTO UE",
    "L": "DIRETTIVA UE",
    "D": "DECISIONE UE",
    "T": "TRATTATO UE",
    "COR": "RETTIFICA UE",
    "PC": "PROPOSTA LEGISLATIVA UE",
    "DC": "ATTO PREPARATORIO UE",
    "SC": "DOCUMENTO DI LAVORO UE",
    "CJ": "SENTENZA CGUE",
    "CO": "ORDINANZA CGUE",
    "CC": "CONCLUSIONI AG CGUE",
}
TYPE_SECTORS = {
    "R": "3",
    "L": "3",
    "D": "3",
    "COR": "3",
    "T": "1",
    "PC": "5",
    "DC": "5",
    "SC": "5",
    "CJ": "6",
    "CO": "6",
    "CC": "6",
}
REPEAL_CONFIRM_BATCH_SIZE = 100
_ACTS_MIGRATIONS = (
    ("in_force", "INTEGER"),
    ("end_of_validity", "TEXT"),
    ("sector", "TEXT"),
    ("base_celex", "TEXT"),
    ("ecli", "TEXT"),
    ("retry_at", "TEXT"),
)
TREATY_YEAR = 2016
TREATY_CELEXES = (
    "12016M/TXT",
    "12016E/TXT",
    "12016P/TXT",
)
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
PARSER_VERSION = 4

ET.register_namespace("", AKN_NS)
ET.register_namespace("eli", ELI_NS)

_CELEX_RE = re.compile(r"^[0-9]{5}[A-Z][0-9A-Za-z()/._-]+$")
_CORRIGENDUM_SUFFIX_RE = re.compile(r"R\(\d+\)$")
_CELLAR_CHOICE_HREF_RE = re.compile(
    r'href="(https?://publications\.europa\.eu/resource/cellar/[^"]+)"',
    re.IGNORECASE,
)
_LEGACY_ARTICLE_RE = re.compile(
    r"^(?:Articolo|Art\.)\s+(\d+(?:\s+[a-z]+)?|unico)\b(?:\s*[-–—:.]?\s*(.*))?$",
    re.IGNORECASE,
)
_ARTICLE_HEADING_RE = re.compile(r"Articolo\s+\S+", re.IGNORECASE)
_PREAMBLE_START_RE = re.compile(r"considerando\s+quanto\s+segue", re.IGNORECASE)
_PREAMBLE_END_RE = re.compile(
    r"\b(?:ha(?:nno)?\s+adottato\s+(?:il|la|i|le)\s+present[ei]|ha(?:nno)?\s+deciso\s+quanto\s+segue)\b",
    re.IGNORECASE,
)
_NUMBERED_RECITAL_RE = re.compile(r"^\(\d+\)(?:\s|$)")
_RECITAL_PIPE_RE = re.compile(r"^(\(\d+\))\s*\|\s*")
_RECITAL_WORD_RE = re.compile(r"[A-Za-zÀ-ÖØ-öø-ÿ]{3,}")
_CLASSIC_RECITAL_RE = re.compile(r"^considerando\s+che\b", re.IGNORECASE)
_CLX_ANNEX_RE = re.compile(r"^ALLEGAT[OI](?:\s+([A-Za-z0-9]+))?\b", re.IGNORECASE)
_ANNEX_TOKEN_RE = re.compile(r"^(?:\d+[a-z]?|[IVXLCDM]+|[A-Z])$")
_DOC_TI_ANNEX_RE = re.compile(
    r"^(?:ALLEGAT[OI]|DICHIARAZION[EI]|TAVOL[AE])\b",
    re.IGNORECASE,
)
_DOC_TI_BREAK_RE = re.compile(r"^PROTOCOLL[OI]\b", re.IGNORECASE)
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
    if (
        ".." in value
        or value.startswith("/")
        or value.endswith("/")
        or not _CELEX_RE.fullmatch(value)
    ):
        raise ValueError(f"invalid CELEX identifier: {celex!r}")
    return value


def _today_iso() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _parse_bool_int(raw: str | None) -> int | None:
    if raw is None:
        return None
    normalized = raw.strip().casefold()
    if normalized in {"true", "1"}:
        return 1
    if normalized in {"false", "0"}:
        return 0
    return None


def _clean_end_of_validity(raw: str | None) -> str | None:
    iso = _iso_date(raw)
    if not iso or iso == "9999-12-31":
        return None
    return iso


def _base_celex_for_corrigendum(celex: str, explicit: str | None = None) -> str | None:
    if explicit:
        try:
            return _safe_celex(explicit)
        except ValueError:
            pass
    if _CORRIGENDUM_SUFFIX_RE.search(celex):
        candidate = _CORRIGENDUM_SUFFIX_RE.sub("", celex)
        try:
            return _safe_celex(candidate)
        except ValueError:
            return None
    return None


def _extract_clx_article_num(heading: str) -> str:
    if match := _LEGACY_ARTICLE_RE.match(heading):
        return _clean_text(match.group(1))
    stripped = re.sub(r"^(?:Articolo|Art\.)\s*", "", heading, flags=re.IGNORECASE).strip()
    return _clean_text(stripped) or "testo"


def _extract_clx_annex_id(heading: str) -> str:
    match = _CLX_ANNEX_RE.match(heading)
    if match:
        if match.group(1):
            candidate = _clean_text(match.group(1))
            if _ANNEX_TOKEN_RE.fullmatch(candidate):
                return candidate
        return "unico"
    cleaned = _clean_text(re.sub(r"\s*\([^)]*\)\s*$", "", heading))
    return cleaned or "unico"


def _extract_legacy_recitals(lines: list[str]) -> list[str]:
    """Extract numbered or 'considerando che' recitals from pre-2014 OJ preamble lines."""
    preamble: list[str] = []
    for line in lines:
        if _LEGACY_ARTICLE_RE.match(line):
            break
        preamble.append(line)
    if not preamble:
        return []

    def _flush_recital(parts: list[str], out: list[str]) -> None:
        if not parts:
            return
        text = " ".join(parts).strip()
        if _RECITAL_WORD_RE.search(text):
            out.append(text)

    start_idx: int | None = None
    for idx, line in enumerate(preamble):
        if _PREAMBLE_START_RE.search(line):
            start_idx = idx + 1
            break

    if start_idx is not None:
        recitals: list[str] = []
        current: list[str] = []
        for line in preamble[start_idx:]:
            if _PREAMBLE_END_RE.search(line):
                break
            stripped = line.strip(" |").strip()
            if not stripped:
                continue
            if _NUMBERED_RECITAL_RE.match(stripped):
                _flush_recital(current, recitals)
                cleaned = _RECITAL_PIPE_RE.sub(r"\1 ", stripped).strip()
                current = [cleaned]
            elif current:
                current.append(stripped)
        _flush_recital(current, recitals)
        return recitals

    recitals = []
    current = []
    for line in preamble:
        if _PREAMBLE_END_RE.search(line):
            break
        stripped = line.strip(" |").strip()
        if not stripped:
            continue
        if _CLASSIC_RECITAL_RE.match(stripped):
            _flush_recital(current, recitals)
            current = [stripped]
        elif current:
            current.append(stripped)
    _flush_recital(current, recitals)
    return recitals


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
        self.clx_articles: list[tuple[str, str]] = []
        self.clx_annexes: list[tuple[str, str]] = []
        self._in_ignored = 0
        self._block_kind: str = ""
        self._block_depth = 0
        self._block_id: str = ""
        self._block_parts: list[str] = []
        self._clx_mode: str = ""
        self._clx_id: str = ""
        self._clx_parts: list[str] = []
        self._in_clx_heading: str = ""
        self._clx_heading_parts: list[str] = []
        self._body_parts: list[str] = []
        self._in_body = False
        self._collect_body = True
        self.feed(html)
        self._flush_clx_block()

    def _flush_clx_block(self) -> None:
        if not self._clx_mode:
            return
        lines = [
            cleaned
            for line in "".join(self._clx_parts).splitlines()
            if (cleaned := _clean_text(line))
        ]
        text = "\n".join(lines).strip()
        if text:
            if self._clx_mode == "art":
                self.clx_articles.append((self._clx_id, text))
            elif self._clx_mode == "anx":
                self.clx_annexes.append((self._clx_id, text))
        self._clx_mode = ""
        self._clx_id = ""
        self._clx_parts = []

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
                    self._flush_clx_block()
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
                self._flush_clx_block()
                self._block_kind = "anx"
                self._block_depth = 1
                self._block_id = match.group(1) or "unico"
                self._block_parts = []
                return
            if self._clx_mode:
                self._clx_parts.append("\n")
            if self._in_body and self._collect_body:
                self._body_parts.append("\n")
            return
        if self._block_depth:
            if tag in _ART_BLOCK_TAGS:
                self._block_parts.append("\n")
            elif tag in _TABLE_CELL_TAGS:
                self._block_parts.append(" | ")
        else:
            if tag == "p":
                cls = ""
                for name, value in attrs:
                    if name == "class" and value:
                        cls = value
                        break
                classes = cls.split() if cls else []
                if "title-article-norm" in classes or "ti-art" in classes:
                    self._flush_clx_block()
                    self._in_clx_heading = "art"
                    self._clx_heading_parts = []
                    if self._in_body and self._collect_body:
                        self._body_parts.append("\n")
                    return
                if "title-annex-1" in classes:
                    self._flush_clx_block()
                    self._in_clx_heading = "anx"
                    self._clx_heading_parts = []
                    if self._in_body and self._collect_body:
                        self._body_parts.append("\n")
                    return
                if "doc-ti" in classes and (self._clx_mode or self.clx_articles):
                    self._in_clx_heading = "doc_ti"
                    self._clx_heading_parts = []
                    if self._in_body and self._collect_body:
                        self._body_parts.append("\n")
                    return
            if self._clx_mode:
                if tag in _ART_BLOCK_TAGS:
                    self._clx_parts.append("\n")
                elif tag in _TABLE_CELL_TAGS:
                    self._clx_parts.append(" | ")
            if self._in_body and self._collect_body:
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
            self._flush_clx_block()
            self._in_body = False
            return
        if self._in_clx_heading and tag == "p" and not self._block_depth:
            heading_text = _clean_text("".join(self._clx_heading_parts))
            kind = self._in_clx_heading
            self._in_clx_heading = ""
            self._clx_heading_parts = []
            if kind == "art":
                self._clx_mode = "art"
                self._clx_id = _extract_clx_article_num(heading_text)
                self._clx_parts = []
            elif kind == "anx":
                self._clx_mode = "anx"
                self._clx_id = _extract_clx_annex_id(heading_text)
                self._clx_parts = []
            elif kind == "doc_ti":
                if _DOC_TI_ANNEX_RE.match(heading_text):
                    self._flush_clx_block()
                    self._clx_mode = "anx"
                    self._clx_id = _extract_clx_annex_id(heading_text)
                    self._clx_parts = []
                elif _DOC_TI_BREAK_RE.match(heading_text):
                    self._flush_clx_block()
                elif self._clx_mode and heading_text:
                    self._clx_parts.append("\n" + heading_text)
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
        else:
            if self._in_clx_heading:
                self._clx_heading_parts.append(data)
            elif self._clx_mode:
                self._clx_parts.append(data)
            if self._in_body and self._collect_body:
                self._body_parts.append(data)

    def body_lines(self) -> list[str]:
        return [
            cleaned
            for line in "".join(self._body_parts).splitlines()
            if (cleaned := _clean_text(line))
        ]


def parse_eurlex_document(
    html: str,
    *,
    allow_legacy_articles: bool = True,
) -> tuple[list[tuple[str, str]], list[str], list[tuple[str, str]]]:
    """Parse an EUR-Lex Italian XHTML/HTML payload into (articles, recitals, annexes)."""
    head = html[:4096].casefold()
    if not html.strip():
        raise ValueError("empty EUR-Lex HTML payload")
    if (
        "<rdf:rdf" in head
        or "request rejected" in head
        or "<title>access denied" in head
        or "300 multiple-choice response" in head
    ):
        raise ValueError("EUR-Lex payload is not an HTML act")
    parser = _EliXhtmlParser(html)
    if parser.articles:
        return parser.articles, parser.recitals, parser.annexes
    lines = parser.body_lines()
    recitals = parser.recitals or _extract_legacy_recitals(lines)
    if parser.clx_articles:
        return parser.clx_articles, recitals, parser.annexes or parser.clx_annexes
    if not lines:
        annexes = parser.annexes or parser.clx_annexes
        if annexes:
            return annexes, recitals, []
        raise ValueError("EUR-Lex HTML contains no extractable text")
    if not allow_legacy_articles:
        return [("testo", "\n".join(lines))], recitals, parser.annexes or parser.clx_annexes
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
        return articles, recitals, parser.annexes or parser.clx_annexes
    return [("testo", "\n".join(lines))], recitals, parser.annexes or parser.clx_annexes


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
    entry_date = _iso_date(metadata.get("entry_into_force"))
    repeal_date = _clean_end_of_validity(metadata.get("end_of_validity"))
    if entry_date or repeal_date:
        lifecycle = ET.SubElement(meta, f"{{{AKN_NS}}}lifecycle")
        if entry_date:
            ET.SubElement(
                lifecycle, f"{{{AKN_NS}}}eventRef", {"type": "entryIntoForce", "date": entry_date},
            )
        if repeal_date:
            ET.SubElement(
                lifecycle, f"{{{AKN_NS}}}eventRef", {"type": "repeal", "date": repeal_date},
            )
    proprietary = ET.SubElement(meta, f"{{{AKN_NS}}}proprietary")
    ET.SubElement(proprietary, f"{{{ELI_NS}}}id_local").text = metadata["celex"]
    for name, value in (
        ("date_publication", _iso_date(metadata.get("publication_date"))),
        ("publisher", "EUR-Lex"),
        ("source_url", metadata.get("url")),
        ("date_acquired", metadata.get("acquired_at")),
        ("ecli", metadata.get("ecli")),
        ("base_celex", metadata.get("base_celex")),
        ("interpreted_celex", metadata.get("interpreted_celex")),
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


def _sparql_treaties_query() -> str:
    values = " ".join(f'"{celex}"^^xsd:string' for celex in TREATY_CELEXES)
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex ?work
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?entry_date) AS ?entry_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?title) AS ?title)
WHERE {{
  VALUES ?celex {{ {values} }}
  ?work cdm:resource_legal_id_celex ?celex .
  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_entry-into-force ?entry_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
}}
GROUP BY ?celex ?work
ORDER BY ?celex
"""


def _sparql_year_query(
    doc_type: str,
    year: int,
    limit: int,
    offset: int,
    *,
    as_of: str | None = None,
    include_repealed: bool = False,
) -> str:
    cutoff = as_of or _today_iso()
    in_force_clause = (
        ""
        if include_repealed
        else '        cdm:resource_legal_in-force "true"^^xsd:boolean ;\n'
    )
    extra_select = (
        "       (SAMPLE(?inf) AS ?in_force)\n"
        "       (SAMPLE(?end_date) AS ?end_of_validity)\n"
    )
    corrigenda_filter = '  FILTER(!CONTAINS(STR(?celex), "R("))\n' if include_repealed else ""
    in_force_opt = "  OPTIONAL { ?work cdm:resource_legal_in-force ?inf . }\n" if include_repealed else ""
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?entry_date) AS ?entry_date)
{extra_select}       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (MAX(?cons_pair) AS ?latest_cons)
WHERE {{
  VALUES ?ltype {{ "{doc_type}" "{doc_type}"^^xsd:string }}
  ?work cdm:resource_legal_year "{year}"^^xsd:gYear ;
        cdm:resource_legal_type ?ltype ;
{in_force_clause}        cdm:resource_legal_id_celex ?celex .
  FILTER(STRSTARTS(STR(?celex), "3"))
{corrigenda_filter}  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_entry-into-force ?entry_date . }}
{in_force_opt}  OPTIONAL {{ ?work cdm:resource_legal_date_end-of-validity ?end_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{
    ?cons cdm:act_consolidated_based_on_resource_legal ?work ;
          cdm:resource_legal_id_celex ?cons_celex ;
          cdm:act_consolidated_date ?cons_date .
    FILTER(?cons_date <= "{cutoff}"^^xsd:date)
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
    *,
    as_of: str | None = None,
    include_repealed: bool = False,
) -> str:
    cutoff = as_of or _today_iso()
    in_force_clause = (
        ""
        if include_repealed
        else '        cdm:resource_legal_in-force "true"^^xsd:boolean ;\n'
    )
    corrigenda_filter = '  FILTER(!CONTAINS(STR(?celex), "R("))\n' if include_repealed else ""
    in_force_opt = "  OPTIONAL { ?work cdm:resource_legal_in-force ?inf . }\n" if include_repealed else ""
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex ?year
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?entry_date) AS ?entry_date)
       (SAMPLE(?inf) AS ?in_force)
       (SAMPLE(?end_date) AS ?end_of_validity)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (MAX(?cons_pair) AS ?latest_cons)
WHERE {{
  VALUES ?ltype {{ "{doc_type}" "{doc_type}"^^xsd:string }}
  ?work cdm:resource_legal_year ?year ;
        cdm:resource_legal_type ?ltype ;
{in_force_clause}        cdm:resource_legal_id_celex ?celex .
  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)
  FILTER(STRSTARTS(STR(?celex), "3"))
{corrigenda_filter}  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_entry-into-force ?entry_date . }}
{in_force_opt}  OPTIONAL {{ ?work cdm:resource_legal_date_end-of-validity ?end_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{
    ?cons cdm:act_consolidated_based_on_resource_legal ?work ;
          cdm:resource_legal_id_celex ?cons_celex ;
          cdm:act_consolidated_date ?cons_date .
    FILTER(?cons_date <= "{cutoff}"^^xsd:date)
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


def _sparql_corrigenda_query(
    start_year: int,
    end_year: int,
    limit: int,
    offset: int,
) -> str:
    year_clause = (
        f'  ?work cdm:resource_legal_year "{start_year}"^^xsd:gYear ;\n'
        if start_year == end_year
        else "  ?work cdm:resource_legal_year ?year ;\n"
    )
    year_filter = (
        ""
        if start_year == end_year
        else f'  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)\n'
    )
    select_year = "" if start_year == end_year else " ?year"
    group_year = "" if start_year == end_year else " ?year"
    order_year = "?celex" if start_year == end_year else "?year ?celex"
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex{select_year}
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (SAMPLE(?base_celex) AS ?base_celex)
WHERE {{
  VALUES ?sec {{ "3" "3"^^xsd:string }}
{year_clause}        cdm:resource_legal_id_sector ?sec ;
        cdm:work_has_resource-type <http://publications.europa.eu/resource/authority/resource-type/CORRIGENDUM> ;
        cdm:resource_legal_id_celex ?celex .
{year_filter}  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{
    ?work cdm:resource_legal_corrects_resource_legal ?base .
    ?base cdm:resource_legal_id_celex ?base_celex .
  }}
}}
GROUP BY ?celex{group_year}
ORDER BY {order_year}
LIMIT {limit}
OFFSET {offset}
"""


def _sparql_sector5_query(
    doc_type: str,
    start_year: int,
    end_year: int,
    limit: int,
    offset: int,
) -> str:
    year_clause = (
        f'  ?work cdm:resource_legal_year "{start_year}"^^xsd:gYear ;\n'
        if start_year == end_year
        else "  ?work cdm:resource_legal_year ?year ;\n"
    )
    year_filter = (
        ""
        if start_year == end_year
        else f'  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)\n'
    )
    select_year = "" if start_year == end_year else " ?year"
    group_year = "" if start_year == end_year else " ?year"
    order_year = "?celex" if start_year == end_year else "?year ?celex"
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex{select_year}
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
WHERE {{
  VALUES ?sec {{ "5" "5"^^xsd:string }}
  VALUES ?ltype {{ "{doc_type}" "{doc_type}"^^xsd:string }}
{year_clause}        cdm:resource_legal_id_sector ?sec ;
        cdm:resource_legal_type ?ltype ;
        cdm:resource_legal_id_celex ?celex .
{year_filter}  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
}}
GROUP BY ?celex{group_year}
ORDER BY {order_year}
LIMIT {limit}
OFFSET {offset}
"""


def _sparql_sector6_query(
    doc_type: str,
    start_year: int,
    end_year: int,
    limit: int,
    offset: int,
) -> str:
    year_clause = (
        f'  ?work cdm:resource_legal_year "{start_year}"^^xsd:gYear ;\n'
        if start_year == end_year
        else "  ?work cdm:resource_legal_year ?year ;\n"
    )
    year_filter = (
        ""
        if start_year == end_year
        else f'  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)\n'
    )
    select_year = "" if start_year == end_year else " ?year"
    group_year = "" if start_year == end_year else " ?year"
    order_year = "?celex" if start_year == end_year else "?year ?celex"
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex{select_year}
       (SAMPLE(?date) AS ?doc_date)
       (SAMPLE(?pub_date) AS ?pub_date)
       (SAMPLE(?eli) AS ?eli)
       (SAMPLE(?num) AS ?number)
       (SAMPLE(?title) AS ?title)
       (SAMPLE(?ecli) AS ?ecli)
       (GROUP_CONCAT(DISTINCT ?interp_celex; SEPARATOR=",") AS ?interpreted_celexes)
WHERE {{
  VALUES ?sec {{ "6" "6"^^xsd:string }}
  VALUES ?ltype {{ "{doc_type}" "{doc_type}"^^xsd:string }}
{year_clause}        cdm:resource_legal_id_sector ?sec ;
        cdm:resource_legal_type ?ltype ;
        cdm:resource_legal_id_celex ?celex .
{year_filter}  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{ ?work cdm:case-law_ecli ?ecli . }}
  OPTIONAL {{
    ?work cdm:case-law_interpretes_resource_legal ?interp .
    ?interp cdm:resource_legal_id_celex ?interp_celex .
  }}
}}
GROUP BY ?celex{group_year}
ORDER BY {order_year}
LIMIT {limit}
OFFSET {offset}
"""


def _sparql_confirm_in_force_query(celexes: list[str]) -> str:
    values = " ".join(
        f'"{safe}" "{safe}"^^xsd:string'
        for celex in celexes
        if (safe := _safe_celex(celex))
    )
    return f"""
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?celex
       (SAMPLE(?inf) AS ?in_force)
       (SAMPLE(?end_date) AS ?end_of_validity)
WHERE {{
  VALUES ?celex {{ {values} }}
  ?work cdm:resource_legal_id_celex ?celex .
  OPTIONAL {{ ?work cdm:resource_legal_in-force ?inf . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_end-of-validity ?end_date . }}
}}
GROUP BY ?celex
"""


def _sparql_recent_unbound_inforce_query(
    doc_type: str,
    start_year: int,
    end_year: int,
    as_of: str,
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
  VALUES ?ltype {{ "{doc_type}" "{doc_type}"^^xsd:string }}
  ?work cdm:resource_legal_year ?year ;
        cdm:resource_legal_type ?ltype ;
        cdm:resource_legal_id_celex ?celex .
  FILTER(?year >= "{start_year}"^^xsd:gYear && ?year <= "{end_year}"^^xsd:gYear)
  FILTER(STRSTARTS(STR(?celex), "3"))
  FILTER(!CONTAINS(STR(?celex), "R("))
  FILTER NOT EXISTS {{ ?work cdm:resource_legal_in-force ?any_inf . }}
  FILTER NOT EXISTS {{ ?work cdm:resource_legal_date_end-of-validity ?end . FILTER(?end < "{as_of}"^^xsd:date) }}
  ?expr cdm:expression_belongs_to_work ?work ;
        cdm:expression_uses_language <http://publications.europa.eu/resource/authority/language/ITA> .
  OPTIONAL {{ ?expr cdm:expression_title ?title . }}
  OPTIONAL {{ ?work cdm:work_date_document ?date . }}
  OPTIONAL {{ ?work cdm:work_date_creation_legacy ?pub_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_date_entry-into-force ?entry_date . }}
  OPTIONAL {{ ?work cdm:resource_legal_eli ?eli . }}
  OPTIONAL {{ ?work cdm:resource_legal_number_natural_celex ?num . }}
  OPTIONAL {{
    ?cons cdm:act_consolidated_based_on_resource_legal ?work ;
          cdm:resource_legal_id_celex ?cons_celex ;
          cdm:act_consolidated_date ?cons_date .
    FILTER(?cons_date <= "{as_of}"^^xsd:date)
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


def _parse_sparql_binding(
    row: dict,
    doc_type: str,
    year: int,
    *,
    default_in_force: int | None = None,
) -> dict:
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
    in_force = _parse_bool_int((row.get("in_force") or {}).get("value"))
    if in_force is None:
        in_force = default_in_force
    end_of_validity = _clean_end_of_validity((row.get("end_of_validity") or {}).get("value"))
    base_celex = (
        _base_celex_for_corrigendum(celex, (row.get("base_celex") or {}).get("value"))
        if doc_type == "COR"
        else None
    )
    ecli = ((row.get("ecli") or {}).get("value") or "").strip() or None
    raw_interpreted = ((row.get("interpreted_celexes") or {}).get("value") or "").strip()
    interpreted_celexes = [
        item.strip() for item in raw_interpreted.split(",") if item.strip()
    ] if raw_interpreted else []
    entry: dict = {
        "celex": celex,
        "doc_type": doc_type,
        "sector": TYPE_SECTORS[doc_type],
        "year": year,
        "doc_date": _iso_date((row.get("doc_date") or {}).get("value")),
        "publication_date": _iso_date((row.get("pub_date") or {}).get("value")),
        "entry_into_force": _iso_date((row.get("entry_date") or {}).get("value")),
        "in_force": in_force,
        "end_of_validity": end_of_validity,
        "base_celex": base_celex,
        "ecli": ecli,
        "eli": (row.get("eli") or {}).get("value") or None,
        "number": (row.get("number") or {}).get("value") or None,
        "title": _clean_text((row.get("title") or {}).get("value", "")) or celex,
        "consolidated_celex": cons_celex,
        "consolidated_date": cons_date,
        "target_celex": target_celex,
        "source_format": "V" if cons_celex else "O",
    }
    if interpreted_celexes:
        entry["interpreted_celexes"] = interpreted_celexes
    if work_uri := (row.get("work") or {}).get("value"):
        entry["work_uri"] = work_uri
    return entry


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

    def _build_discovery_query(
        self,
        doc_type: str,
        start_year: int,
        end_year: int,
        limit: int,
        offset: int,
        *,
        as_of: str,
        include_repealed: bool = False,
    ) -> str:
        if doc_type == "COR":
            return _sparql_corrigenda_query(start_year, end_year, limit, offset)
        if doc_type in SECTOR5_TYPES:
            return _sparql_sector5_query(doc_type, start_year, end_year, limit, offset)
        if doc_type in SECTOR6_TYPES:
            return _sparql_sector6_query(doc_type, start_year, end_year, limit, offset)
        if start_year == end_year:
            return _sparql_year_query(
                doc_type, start_year, limit, offset,
                as_of=as_of, include_repealed=include_repealed,
            )
        return _sparql_year_range_query(
            doc_type, start_year, end_year, limit, offset,
            as_of=as_of, include_repealed=include_repealed,
        )

    def discover_year(
        self,
        doc_type: str,
        year: int,
        *,
        as_of: str | None = None,
        include_repealed: bool = False,
    ) -> list[dict]:
        if doc_type not in TYPE_LABELS:
            raise ValueError(f"unsupported EUR-Lex document type: {doc_type!r}")
        if doc_type == "T":
            if year != TREATY_YEAR:
                return []
            bindings = self._sparql_bindings(_sparql_treaties_query())
            return [_parse_sparql_binding(row, doc_type, year, default_in_force=1) for row in bindings]
        cutoff = as_of or _today_iso()
        current_year = int(cutoff[:4])
        default_in_force = 1 if (doc_type in SECTOR3_TYPES and not include_repealed) else None
        entries: list[dict] = []
        seen: set[str] = set()
        offset = 0
        while True:
            query = self._build_discovery_query(
                doc_type, year, year, SPARQL_PAGE_SIZE, offset,
                as_of=cutoff, include_repealed=include_repealed,
            )
            bindings = self._sparql_bindings(query)
            for row in bindings:
                entry = _parse_sparql_binding(row, doc_type, year, default_in_force=default_in_force)
                seen.add(entry["celex"])
                entries.append(entry)
            if len(bindings) < SPARQL_PAGE_SIZE:
                break
            offset += SPARQL_PAGE_SIZE
        if doc_type in SECTOR3_TYPES and not include_repealed and year >= current_year - 1:
            offset = 0
            while True:
                query = _sparql_recent_unbound_inforce_query(
                    doc_type, year, year, cutoff, SPARQL_PAGE_SIZE, offset,
                )
                bindings = self._sparql_bindings(query)
                for row in bindings:
                    entry = _parse_sparql_binding(row, doc_type, year, default_in_force=None)
                    if entry["celex"] not in seen:
                        seen.add(entry["celex"])
                        entries.append(entry)
                if len(bindings) < SPARQL_PAGE_SIZE:
                    break
                offset += SPARQL_PAGE_SIZE
        return entries

    def discover_year_range(
        self,
        doc_type: str,
        start_year: int,
        end_year: int,
        *,
        as_of: str | None = None,
        include_repealed: bool = False,
    ) -> dict[int, list[dict]]:
        if doc_type not in TYPE_LABELS:
            raise ValueError(f"unsupported EUR-Lex document type: {doc_type!r}")
        if end_year < start_year:
            raise ValueError("end_year must be >= start_year")
        if doc_type == "T":
            return {
                year: self.discover_year(doc_type, year, as_of=as_of)
                for year in range(end_year, start_year - 1, -1)
            }
        if start_year == end_year or type(self).discover_year is not _DEFAULT_DISCOVER_YEAR:
            def _call_year(y: int) -> list[dict]:
                if as_of is None and not include_repealed:
                    return self.discover_year(doc_type, y)
                if as_of is None:
                    return self.discover_year(doc_type, y, include_repealed=include_repealed)
                if not include_repealed:
                    return self.discover_year(doc_type, y, as_of=as_of)
                return self.discover_year(doc_type, y, as_of=as_of, include_repealed=include_repealed)

            return {
                year: _call_year(year)
                for year in range(end_year, start_year - 1, -1)
            }
        cutoff = as_of or _today_iso()
        current_year = int(cutoff[:4])
        default_in_force = 1 if (doc_type in SECTOR3_TYPES and not include_repealed) else None
        grouped: dict[int, list[dict]] = {
            year: [] for year in range(end_year, start_year - 1, -1)
        }
        seen_by_year: dict[int, set[str]] = {year: set() for year in grouped}
        offset = 0
        while True:
            query = self._build_discovery_query(
                doc_type, start_year, end_year, SPARQL_PAGE_SIZE, offset,
                as_of=cutoff, include_repealed=include_repealed,
            )
            bindings = self._sparql_bindings(query)
            for row in bindings:
                raw_year = (row.get("year") or {}).get("value", "")
                if not raw_year[:4].isdigit() or int(raw_year[:4]) not in grouped:
                    raise ValueError(f"Unexpected EUR-Lex year in SPARQL result: {raw_year!r}")
                row_year = int(raw_year[:4])
                entry = _parse_sparql_binding(
                    row, doc_type, row_year, default_in_force=default_in_force,
                )
                seen_by_year[row_year].add(entry["celex"])
                grouped[row_year].append(entry)
            if len(bindings) < SPARQL_PAGE_SIZE:
                break
            offset += SPARQL_PAGE_SIZE
        if doc_type in SECTOR3_TYPES and not include_repealed and end_year >= current_year - 1:
            recent_start = max(start_year, current_year - 1)
            offset = 0
            while True:
                query = _sparql_recent_unbound_inforce_query(
                    doc_type, recent_start, end_year, cutoff, SPARQL_PAGE_SIZE, offset,
                )
                bindings = self._sparql_bindings(query)
                for row in bindings:
                    raw_year = (row.get("year") or {}).get("value", "")
                    if not raw_year[:4].isdigit() or int(raw_year[:4]) not in grouped:
                        raise ValueError(f"Unexpected EUR-Lex year in SPARQL result: {raw_year!r}")
                    row_year = int(raw_year[:4])
                    entry = _parse_sparql_binding(row, doc_type, row_year, default_in_force=None)
                    if entry["celex"] not in seen_by_year[row_year]:
                        seen_by_year[row_year].add(entry["celex"])
                        grouped[row_year].append(entry)
                if len(bindings) < SPARQL_PAGE_SIZE:
                    break
                offset += SPARQL_PAGE_SIZE
        return grouped

    def confirm_repealed(
        self,
        celexes: list[str],
        *,
        as_of: str | None = None,
    ) -> dict[str, str | None]:
        """Confirm via CELLAR SPARQL which candidate CELEXes are genuinely no longer in force.

        Returns ``{celex: end_of_validity}`` only for acts explicitly confirmed repealed
        (``in-force = false``, or unbound ``in-force`` with ``end-of-validity < as_of``).
        Acts still ``in-force = true``, missing from the SPARQL response, or affected by a
        transient query error are never returned as repealed.
        """
        if not celexes:
            return {}
        cutoff = as_of or _today_iso()
        confirmed: dict[str, str | None] = {}
        for start in range(0, len(celexes), REPEAL_CONFIRM_BATCH_SIZE):
            batch = celexes[start : start + REPEAL_CONFIRM_BATCH_SIZE]
            try:
                bindings = self._sparql_bindings(_sparql_confirm_in_force_query(batch))
            except (requests.RequestException, ValueError, KeyError) as exc:
                logger.warning(
                    "EUR-Lex repeal confirmation batch failed (%d acts skipped): %s",
                    len(batch), exc,
                )
                continue
            for row in bindings:
                raw_celex = (row.get("celex") or {}).get("value")
                if not raw_celex:
                    continue
                try:
                    celex = _safe_celex(raw_celex)
                except ValueError:
                    continue
                in_force = _parse_bool_int((row.get("in_force") or {}).get("value"))
                end_date = _clean_end_of_validity((row.get("end_of_validity") or {}).get("value"))
                if in_force == 0 or (in_force is None and end_date is not None and end_date < cutoff):
                    confirmed[celex] = end_date
        return confirmed

    def _discover_windows(
        self,
        doc_type: str,
        start_year: int,
        end_year: int,
        *,
        include_repealed: bool = False,
    ) -> dict[int, list[dict] | str]:
        """Return complete year inventories or explicit errors, never partial pages."""
        for attempt in range(2):
            try:
                if include_repealed:
                    grouped = self.discover_year_range(
                        doc_type, start_year, end_year, include_repealed=True,
                    )
                else:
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
                    recent = self._discover_windows(
                        doc_type, middle + 1, end_year, include_repealed=include_repealed,
                    )
                    recent.update(
                        self._discover_windows(
                            doc_type, start_year, middle, include_repealed=include_repealed,
                        )
                    )
                    return recent
                if not transient or attempt:
                    return {year: str(exc) for year in range(start_year, end_year + 1)}
        raise AssertionError("EUR-Lex discovery retries exhausted without a result")

    def fetch_xhtml(
        self,
        celex: str,
        *,
        work_uri: str | None = None,
        pacer: EurlexRequestPacer | None = None,
    ) -> bytes:
        safe = _safe_celex(celex)
        url = work_uri if work_uri else f"{CELLAR_CELEX_BASE}/{quote(safe, safe='')}"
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
            if response.status_code == 300:
                choices = _CELLAR_CHOICE_HREF_RE.findall(response.text)
                if not choices:
                    raise NonTextualEurlexAct(f"empty 300 Multiple-Choice response for {safe}")
                chosen = next((href for href in choices if href.endswith("/DOC_1")), choices[0])
                if active_pacer is not None:
                    active_pacer.wait()
                response = self.session.get(
                    chosen,
                    headers={
                        "Accept": "application/xhtml+xml, text/html",
                        "Accept-Language": "ita",
                    },
                    timeout=(15, 60),
                )
                if response.status_code == 300:
                    raise NonTextualEurlexAct(f"nested 300 Multiple-Choice response for {safe}")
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

    def _call_fetch(
        self,
        celex: str,
        *,
        pacer: EurlexRequestPacer | None = None,
        work_uri: str | None = None,
    ) -> bytes:
        if work_uri is not None and pacer is not None:
            return self.fetch_xhtml(celex, work_uri=work_uri, pacer=pacer)
        if work_uri is not None:
            return self.fetch_xhtml(celex, work_uri=work_uri)
        if pacer is not None:
            return self.fetch_xhtml(celex, pacer=pacer)
        return self.fetch_xhtml(celex)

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
        work_uri = entry.get("work_uri")
        try:
            raw = self._call_fetch(target_celex, pacer=pacer, work_uri=work_uri)
        except NonTextualEurlexAct:
            if target_celex == celex:
                raise
            target_celex = celex
            source_format = "O"
            consolidated_date = None
            raw = self._call_fetch(celex, pacer=pacer, work_uri=work_uri)
        allow_legacy_articles = entry["doc_type"] not in (*SECTOR6_TYPES, "COR")
        articles, recitals, annexes = parse_eurlex_document(
            raw.decode("utf-8", errors="replace"),
            allow_legacy_articles=allow_legacy_articles,
        )
        is_stub = len(articles) == 1 and articles[0][0] == "testo" and not annexes
        if source_format == "V" and target_celex != celex and (is_stub or not recitals):
            try:
                base_raw = self._call_fetch(celex, pacer=pacer)
                base_articles, base_recitals, base_annexes = parse_eurlex_document(
                    base_raw.decode("utf-8", errors="replace"),
                    allow_legacy_articles=allow_legacy_articles,
                )
                base_is_stub = (
                    len(base_articles) == 1
                    and base_articles[0][0] == "testo"
                    and not base_annexes
                )
                if is_stub and not base_is_stub:
                    target_celex = celex
                    source_format = "O"
                    consolidated_date = None
                    articles = base_articles
                    recitals = base_recitals
                    annexes = base_annexes
                elif not recitals and base_recitals:
                    recitals = base_recitals
            except (NonTextualEurlexAct, requests.RequestException, ValueError):
                pass
        urn = f"urn:eurlex:celex:{celex}"
        acquired_at = datetime.now(timezone.utc).isoformat()
        sector = entry.get("sector") or TYPE_SECTORS[entry["doc_type"]]
        in_force = entry.get("in_force")
        end_of_validity = _clean_end_of_validity(entry.get("end_of_validity"))
        base_celex = entry.get("base_celex")
        ecli = entry.get("ecli")
        interpreted_celexes = entry.get("interpreted_celexes") or []
        metadata = {
            "celex": celex,
            "urn": urn,
            "type": TYPE_LABELS[entry["doc_type"]],
            "number": entry.get("number") or "",
            "doc_date": entry.get("doc_date") or "",
            "publication_date": entry.get("publication_date") or "",
            "entry_into_force": entry.get("entry_into_force") or "",
            "end_of_validity": end_of_validity or "",
            "consolidated_date": consolidated_date or "",
            "title": entry["title"],
            "url": entry.get("eli") or f"{EURLEX_WEB_BASE}{celex}",
            "acquired_at": acquired_at,
            "ecli": ecli or "",
            "base_celex": base_celex or "",
            "interpreted_celex": ",".join(interpreted_celexes),
        }
        root = _build_eurlex_akn(metadata, articles, recitals=recitals, annexes=annexes)
        xml_bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
        filename = f"{celex.replace('/', '_')}.xml"
        target = self.destination / "xml" / entry["doc_type"] / str(entry["year"]) / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f"{target.name}.{threading.get_ident()}.tmp")
        try:
            temporary.write_bytes(xml_bytes)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
        result: dict = {
            "celex": celex,
            "urn": urn,
            "doc_type": entry["doc_type"],
            "sector": sector,
            "year": entry["year"],
            "target_celex": target_celex,
            "source_format": source_format,
            "consolidated_date": consolidated_date,
            "doc_date": entry.get("doc_date"),
            "publication_date": entry.get("publication_date"),
            "entry_into_force": entry.get("entry_into_force"),
            "in_force": in_force,
            "end_of_validity": end_of_validity,
            "base_celex": base_celex,
            "ecli": ecli,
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
        if interpreted_celexes:
            result["interpreted_celexes"] = interpreted_celexes
        return result


_DEFAULT_DISCOVER_YEAR = EurlexClient.discover_year
_DEFAULT_DISCOVER_YEAR_RANGE = EurlexClient.discover_year_range


def eurlex_act_results(
    destination: Path,
    entries: list[dict],
    workers: int,
    pacer: EurlexRequestPacer,
    *,
    deadline_monotonic: float | None = None,
    failure_streak: list[str] | None = None,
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
            if failure_streak is None:
                failure_streak = []
            deadline_reached = False
            disk_low = False
            while position < len(entries) or pending:
                while (
                    len(failure_streak) < 3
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
                    # Once tripped, drain in-flight results without resetting the breaker.
                    if error is not None and not isinstance(error, NonTextualEurlexAct):
                        failure_streak.append(entry["celex"])
                    elif len(failure_streak) < 3:
                        failure_streak.clear()
                    drained = not pending and (
                        position == len(entries) or len(failure_streak) >= 3 or deadline_reached or disk_low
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
            include_repealed INTEGER DEFAULT 0,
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
            error TEXT,
            in_force INTEGER,
            end_of_validity TEXT,
            sector TEXT,
            base_celex TEXT,
            ecli TEXT
        );
        CREATE INDEX IF NOT EXISTS eurlex_acts_export
            ON acts(status, doc_type, celex);
    """)
    act_cols = {row["name"] for row in db.execute("PRAGMA table_info(acts)")}
    for col_name, col_type in _ACTS_MIGRATIONS:
        if col_name not in act_cols:
            db.execute(f"ALTER TABLE acts ADD COLUMN {col_name} {col_type}")
    window_cols = {row["name"] for row in db.execute("PRAGMA table_info(windows)")}
    if "include_repealed" not in window_cols:
        db.execute("ALTER TABLE windows ADD COLUMN include_repealed INTEGER DEFAULT 0")
    for doc_type, sector in TYPE_SECTORS.items():
        db.execute(
            "UPDATE acts SET sector=?, record=CASE WHEN json_valid(record) "
            "THEN json_set(record, '$.sector', ?) ELSE record END "
            "WHERE doc_type=? AND sector IS NULL",
            (sector, sector, doc_type),
        )
    db.commit()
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
            f"SELECT celex, status, target_celex, record, retry_at, in_force, end_of_validity FROM acts WHERE celex IN ({placeholders})",
            batch,
        ):
            existing[row["celex"]] = row
    return existing


def _window_is_fresh(
    prior: sqlite3.Row | None,
    year: int,
    current_year: int,
    *,
    include_repealed: bool = False,
) -> bool:
    if prior is None or year >= current_year or prior["status"] != "complete":
        return False
    if include_repealed and prior["doc_type"] in SECTOR3_TYPES and not prior["include_repealed"]:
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
    include_repealed: bool = False,
    include_corrigenda: bool = False,
    max_downloads: int | None = None,
    verify: bool = False,
    workers: int = DEFAULT_WORKERS,
    deadline_monotonic: float | None = None,
    on_progress: Callable[[], None] | None = None,
) -> dict:
    """Resumable acquisition of EU legislation, corrigenda, preparatory acts and CJEU case-law in Italian."""
    import fcntl

    if include_corrigenda and "COR" not in doc_types:
        doc_types = (*doc_types, "COR")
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
        (destination / "SOURCE_CONDITIONS.md").write_bytes(SOURCE_CONDITIONS_BYTES)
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
        incomplete_windows = False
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
                "INSERT OR IGNORE INTO windows (doc_type, year, status, checked_at, error, include_repealed) "
                "VALUES (?,?,'queued',NULL,NULL,0)",
                tasks,
            )
            db.commit()

            prior_windows = {
                (row["doc_type"], row["year"]): row
                for row in db.execute(
                    "SELECT doc_type, year, status, checked_at, include_repealed FROM windows"
                )
            }
            failure_streak: list[str] = []
            retry_cutoff = datetime.now(timezone.utc).isoformat()
            retry_windows = {
                (row["doc_type"], row["year"])
                for row in db.execute(
                    "SELECT DISTINCT doc_type, year FROM acts WHERE status='failed' "
                    "AND (retry_at IS NULL OR retry_at <= ? OR ?)",
                    (retry_cutoff, verify),
                )
            }
            stale_windows = [
                (doc_type, year)
                for doc_type, year in tasks
                if (doc_type, year) in retry_windows or not _window_is_fresh(
                    prior_windows.get((doc_type, year)),
                    year,
                    current_year,
                    include_repealed=include_repealed,
                )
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
                return discovery_local.client._discover_windows(
                    doc_type, start_year, end_year, include_repealed=include_repealed,
                )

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
                                include_repealed=include_repealed,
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
                                incomplete_windows = True
                                db.execute(
                                    "INSERT OR REPLACE INTO windows "
                                    "(doc_type, year, status, checked_at, error, include_repealed) "
                                    "VALUES (?,?,'failed',?,?,?)",
                                    (
                                        doc_type, year, datetime.now(timezone.utc).isoformat(),
                                        entries, int(include_repealed),
                                    ),
                                )
                                db.commit()
                                logger.error("EUR-Lex discovery %s %s failed: %s", doc_type, year, entries)
                                continue
                            db.execute(
                                "INSERT OR REPLACE INTO windows "
                                "(doc_type, year, status, checked_at, error, include_repealed) "
                                "VALUES (?,?,'pending',?,NULL,?)",
                                (
                                    doc_type, year, datetime.now(timezone.utc).isoformat(),
                                    int(include_repealed),
                                ),
                            )
                            db.commit()
                            live_celexes = {entry["celex"] for entry in entries}
                            if doc_type in SECTOR3_TYPES and not include_repealed:
                                existing_window_rows = db.execute(
                                    "SELECT celex FROM acts WHERE doc_type=? AND year=? "
                                    "AND status IN ('complete', 'non_textual')",
                                    (doc_type, year),
                                ).fetchall()
                                missing_celexes = [
                                    row["celex"]
                                    for row in existing_window_rows
                                    if row["celex"] not in live_celexes
                                ]
                                if missing_celexes:
                                    if not live_celexes and len(existing_window_rows) >= 20:
                                        logger.warning(
                                            "EUR-Lex discovery %s %s returned 0 acts vs %d archived; "
                                            "skipping mass repeal marking",
                                            doc_type, year, len(existing_window_rows),
                                        )
                                    else:
                                        confirmed = client.confirm_repealed(missing_celexes)
                                        if confirmed:
                                            db.executemany(
                                                "UPDATE acts SET status='repealed', in_force=0, "
                                                "end_of_validity=COALESCE(?, end_of_validity), "
                                                "error='no longer in force in CELLAR' WHERE celex=?",
                                                [(end_date, celex) for celex, end_date in confirmed.items()],
                                            )
                                            db.commit()
                                        unconfirmed = len(missing_celexes) - len(confirmed)
                                        if unconfirmed:
                                            logger.info(
                                                "EUR-Lex %s %s: %d missing acts not confirmed repealed "
                                                "(still in force or transient discovery gap)",
                                                doc_type, year, unconfirmed,
                                            )
                            existing_map = _load_existing_acts(
                                db, [entry["celex"] for entry in entries],
                            )
                            pending_entries: list[dict] = []
                            for entry in entries:
                                existing = existing_map.get(entry["celex"])
                                if existing is not None:
                                    if (
                                        existing["status"] == "failed"
                                        and existing["target_celex"] == entry["target_celex"]
                                        and not verify
                                        and (existing["retry_at"] or "") > retry_cutoff
                                    ):
                                        continue
                                    in_force = entry.get("in_force")
                                    if in_force is None:
                                        entry["in_force"] = existing["in_force"]
                                    if not entry.get("end_of_validity"):
                                        entry["end_of_validity"] = existing["end_of_validity"]
                                    if (
                                        existing["status"] == "non_textual"
                                        and existing["target_celex"] == entry["target_celex"]
                                    ):
                                        db.execute(
                                            "UPDATE acts SET in_force=COALESCE(?,in_force), "
                                            "end_of_validity=COALESCE(?,end_of_validity) WHERE celex=?",
                                            (in_force, entry.get("end_of_validity"), entry["celex"]),
                                        )
                                        continue
                                    if (
                                        existing["status"] == "complete"
                                        and existing["target_celex"] == entry["target_celex"]
                                    ):
                                        rec = json.loads(existing["record"]) if existing["record"] else {}
                                        rel = rec.get("path")
                                        size = rec.get("xml_bytes")
                                        validity = entry.get("end_of_validity")
                                        if (
                                            rel
                                            and matches_archive_size(destination / rel, size)
                                            and int(rec.get("parser_version") or 1) >= PARSER_VERSION
                                            and (not validity or validity == rec.get("end_of_validity"))
                                        ):
                                            if in_force is not None and (
                                                in_force != existing["in_force"] or in_force != rec.get("in_force")
                                            ):
                                                db.execute(
                                                    "UPDATE acts SET in_force=?, "
                                                    "record=json_set(record, '$.in_force', ?) WHERE celex=?",
                                                    (in_force, in_force, entry["celex"]),
                                                )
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
                            blocking_error = False
                            first_error: str | None = None
                            uncommitted = 0
                            processed = 0

                            for entry, record, error, drained in eurlex_act_results(
                                destination,
                                pending_entries,
                                workers,
                                pacer,
                                failure_streak=failure_streak,
                                deadline_monotonic=deadline_monotonic,
                            ):
                                processed += 1
                                try:
                                    if error is not None:
                                        raise error
                                    assert record is not None
                                    db.execute(
                                        """INSERT OR REPLACE INTO acts
                                           (celex, doc_type, year, target_celex, consolidated_date,
                                            status, record, error, in_force, end_of_validity,
                                            sector, base_celex, ecli)
                                           VALUES (?,?,?,?,?,'complete',?,NULL,?,?,?,?,?)""",
                                        (
                                            record["celex"], doc_type, year, record["target_celex"],
                                            record["consolidated_date"], json.dumps(record, ensure_ascii=False),
                                            record.get("in_force"), record.get("end_of_validity"),
                                            record.get("sector"), record.get("base_celex"),
                                            record.get("ecli"),
                                        ),
                                    )
                                    downloaded += 1
                                    uncommitted += 1
                                except NonTextualEurlexAct as exc:
                                    db.execute(
                                        """INSERT OR REPLACE INTO acts
                                           (celex, doc_type, year, target_celex, consolidated_date,
                                            status, record, error, in_force, end_of_validity,
                                            sector, base_celex, ecli)
                                           VALUES (?,?,?,?,?,'non_textual',NULL,?,?,?,?,?,?)""",
                                        (
                                            entry["celex"], doc_type, year, entry["target_celex"],
                                            entry.get("consolidated_date"), str(exc),
                                            entry.get("in_force"), entry.get("end_of_validity"),
                                            entry.get("sector") or TYPE_SECTORS[doc_type],
                                            entry.get("base_celex"), entry.get("ecli"),
                                        ),
                                    )
                                    uncommitted += 1
                                except Exception as exc:
                                    isolated_500 = (
                                        isinstance(exc, requests.HTTPError)
                                        and exc.response is not None and exc.response.status_code == 500
                                    )
                                    if not isolated_500:
                                        blocking_error = True
                                    if first_error is None:
                                        first_error = str(exc)
                                    retry_at = (
                                        (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
                                        if isolated_500 else None
                                    )
                                    db.execute(
                                        """INSERT OR REPLACE INTO acts
                                           (celex, doc_type, year, target_celex, consolidated_date,
                                            status, record, error, in_force, end_of_validity,
                                            sector, base_celex, ecli, retry_at)
                                           VALUES (?,?,?,?,?,'failed',NULL,?,?,?,?,?,?,?)""",
                                        (
                                            entry["celex"], doc_type, year, entry["target_celex"],
                                            entry.get("consolidated_date"), str(exc),
                                            entry.get("in_force"), entry.get("end_of_validity"),
                                            entry.get("sector") or TYPE_SECTORS[doc_type],
                                            entry.get("base_celex"), entry.get("ecli"), retry_at,
                                        ),
                                    )
                                    if len(failure_streak) >= 3:
                                        # Persist the outage with the failure, before draining workers.
                                        db.executemany(
                                            "UPDATE acts SET retry_at=NULL WHERE celex=?",
                                            [(celex,) for celex in failure_streak],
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
                                if len(failure_streak) >= 3 and drained:
                                    break
                            if uncommitted:
                                db.commit()
                            outage = len(failure_streak) >= 3
                            deadline_stopped = processed < len(pending_entries) and not outage
                            if deadline_stopped:
                                stopped_by_deadline = True
                            stopped = limited or deadline_stopped or outage
                            if not stopped or first_error is not None:
                                status = "partial" if blocking_error or stopped else "complete"
                                db.execute(
                                    "UPDATE windows SET status=?, checked_at=?, error=?, "
                                    "include_repealed=CASE WHEN ? THEN 1 ELSE include_repealed END "
                                    "WHERE doc_type=? AND year=?",
                                    (
                                        status, datetime.now(timezone.utc).isoformat(), first_error,
                                        int(include_repealed), doc_type, year,
                                    ),
                                )
                                db.commit()
                            if blocking_error:
                                incomplete_windows = True
                        except Exception as exc:
                            db.execute(
                                "INSERT OR REPLACE INTO windows "
                                "(doc_type, year, status, checked_at, error, include_repealed) "
                                "VALUES (?,?,'failed',?,?,?)",
                                (
                                    doc_type, year, datetime.now(timezone.utc).isoformat(),
                                    str(exc), int(include_repealed),
                                ),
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

            stopped = stopped or incomplete_windows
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

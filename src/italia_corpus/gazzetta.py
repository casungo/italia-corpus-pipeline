"""Incremental acquisition of original Gazzetta publications, kept apart from consolidations."""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from functools import cache
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urldefrag, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.util.ssl_ import create_urllib3_context

from .converter import _ILLEGAL_XML10_BYTES
from .dataset import load_json, write_json
from .supplemental import _akn_document

BASE = "https://www.gazzettaufficiale.it"
_XML_CONTROL_SPACES = bytes.maketrans(_ILLEGAL_XML10_BYTES, b" " * len(_ILLEGAL_XML10_BYTES))
SERIES = {"sg": "serie_generale", "s1": "corte_costituzionale",
          "s2": "unione_europea", "s3": "regioni", "s4": "concorsi",
          "s5": "contratti", "p2": "parte_seconda"}

_ELI_ACT_PATH = re.compile(r"^/eli/id/(\d{4})/(\d{2})/(\d{2})/([^/]+)/")
_ITALIAN_MONTHS = {
    "gennaio": 1, "febbraio": 2, "marzo": 3, "aprile": 4,
    "maggio": 5, "giugno": 6, "luglio": 7, "agosto": 8,
    "settembre": 9, "ottobre": 10, "novembre": 11, "dicembre": 12,
}
_MONTH_PATTERN = "|".join(_ITALIAN_MONTHS)
_LATIN_ORDINAL_PATTERN = (
    r"bis|ter|quater|quinquies|sexies|septies|octies|novies|decies|undecies|duodecies"
)
_NUMBER_PATTERN = rf"(?P<number>\S+(?:\s+(?:{_LATIN_ORDINAL_PATTERN})\b)?)"
_HEADER_DATE_RE = re.compile(
    rf"^(?P<kind>.+?)\s+(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})"
    rf"(?:\s*,\s*n\.\s*{_NUMBER_PATTERN})?(?:\s*\([^)]*\))?$",
    re.IGNORECASE,
)
_HEADER_RANGE_RE = re.compile(
    rf"^(?P<kind>.+?)\s+\d{{1,2}}[°º]?(?:\s+(?:{_MONTH_PATTERN}))?\s*-\s*"
    rf"(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})"
    rf"(?:\s*,\s*n\.\s*{_NUMBER_PATTERN})?(?:\s*\([^)]*\))?$",
    re.IGNORECASE,
)
_HEADER_TRUNCATED_DATE_RE = re.compile(
    rf"\s+\d{{1,2}}[°º]?\s+(?:{_MONTH_PATTERN})\s+\d{{1,3}}$",
    re.IGNORECASE,
)
_INLINE_DATE_RE = re.compile(
    rf"\b(?:del\s+|il\s+)?(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})\b"
    rf"(?:\s*,?\s*n\.\s*(?P<number>[0-9A-Za-z/-]+(?:\s+(?:{_LATIN_ORDINAL_PATTERN})\b)?))?",
    re.IGNORECASE,
)
_NON_NORMATIVE_TYPE_PREFIXES = (
    "COMUNICATO", "ERRATA-CORRIGE", "AVVISO", "CONCORSO", "DIARIO", "CONVOCAZIONE", "ESTRATTO",
)
_LEADING_NUMBER_RE = re.compile(r"^N\.\s*(?P<number>\S+)\s+(?P<rest>.+)$", re.IGNORECASE)
_REFERENCE_DATE_RE = re.compile(r"\bdel\s+(\d{1,2})-(\d{1,2})-(\d{4})\b")
_ARTICLE_HEADING_RE = re.compile(
    r"^\s*Art(?:icolo|\.)\s+([0-9]+(?:-[A-Za-z0-9]+)?)\s*\.?\s*$",
    re.IGNORECASE,
)
_LOADING_PLACEHOLDER = re.compile(
    r"<h2\b[^>]*>\s*Gazzetta\s+in\s+fase\s+di\s+caricamento\s*</h2>",
    re.IGNORECASE,
)

# Canonical Italian regions and autonomous provinces for s3 metadata normalization.
_S3_REGIONS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("Abruzzo", "abruzzo", (r"abruzzo",)),
    ("Basilicata", "basilicata", (r"basilicata",)),
    ("Calabria", "calabria", (r"calabria",)),
    ("Campania", "campania", (r"campania",)),
    ("Emilia-Romagna", "emilia.romagna", (r"emilia[\s-]+romagna",)),
    (
        "Friuli-Venezia Giulia",
        "friuli.venezia.giulia",
        (r"friuli[\s-]+venezia\s+giulia",),
    ),
    ("Lazio", "lazio", (r"lazio",)),
    ("Liguria", "liguria", (r"liguria",)),
    ("Lombardia", "lombardia", (r"lombardia",)),
    ("Marche", "marche", (r"marche",)),
    ("Molise", "molise", (r"molise",)),
    ("Piemonte", "piemonte", (r"piemonte",)),
    ("Puglia", "puglia", (r"puglia",)),
    ("Sardegna", "sardegna", (r"sardegna",)),
    ("Sicilia", "sicilia", (r"sicilia(?:na)?",)),
    ("Toscana", "toscana", (r"toscana",)),
    (
        "Trentino-Alto Adige",
        "trentino.alto.adige",
        (r"trentino[\s-]+alto[\s-]*adige(?:/s[uü]dtirol)?", r"trento[\s-]+alto\s*adige"),
    ),
    ("Umbria", "umbria", (r"umbria",)),
    (
        "Valle d'Aosta",
        "valle.aosta",
        (r"valle\s+d['’]aosta(?:/vall[eé]e\s+d['’]aoste)?",),
    ),
    ("Veneto", "veneto", (r"veneto",)),
)

_S3_PROVINCES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("Bolzano", "bolzano", (r"bolzano(?:\s*-\s*alto\s+adige)?",)),
    ("Trento", "trento", (r"trento",)),
)

_S3_CAPITAL_TO_ENTE: tuple[tuple[str, str, str, str], ...] = (
    (r"l['’]aquila", "regione", "Abruzzo", "abruzzo"),
    (r"potenza", "regione", "Basilicata", "basilicata"),
    (r"catanzaro", "regione", "Calabria", "calabria"),
    (r"napoli", "regione", "Campania", "campania"),
    (r"bologna", "regione", "Emilia-Romagna", "emilia.romagna"),
    (r"trieste", "regione", "Friuli-Venezia Giulia", "friuli.venezia.giulia"),
    (r"genova", "regione", "Liguria", "liguria"),
    (r"milano", "regione", "Lombardia", "lombardia"),
    (r"ancona", "regione", "Marche", "marche"),
    (r"campobasso", "regione", "Molise", "molise"),
    (r"torino", "regione", "Piemonte", "piemonte"),
    (r"bari", "regione", "Puglia", "puglia"),
    (r"cagliari", "regione", "Sardegna", "sardegna"),
    (r"palermo", "regione", "Sicilia", "sicilia"),
    (r"firenze", "regione", "Toscana", "toscana"),
    (r"perugia", "regione", "Umbria", "umbria"),
    (r"aosta", "regione", "Valle d'Aosta", "valle.aosta"),
    (r"venezia", "regione", "Veneto", "veneto"),
)

_S3_REGION_PATTERNS: tuple[tuple[str, str, re.Pattern[str]], ...] = tuple(
    (
        nome,
        slug,
        re.compile(
            r"\b(?:" + "|".join(patterns) + r")\b",
            re.IGNORECASE,
        ),
    )
    for nome, slug, patterns in _S3_REGIONS
)

_S3_PROVINCE_PATTERNS: tuple[tuple[str, str, re.Pattern[str]], ...] = tuple(
    (
        nome,
        slug,
        re.compile(
            r"\b(?:" + "|".join(patterns) + r")\b",
            re.IGNORECASE,
        ),
    )
    for nome, slug, patterns in _S3_PROVINCES
)

_S3_BUR_PAREN_RE = re.compile(
    r"\((?:Pubblicat[ao]|Ripubblicat[ao])[^)]{5,320}\)",
    re.IGNORECASE,
)
_S3_BUR_NUM_DATE_RE = re.compile(
    rf"\bn\.?\s*(?P<num>[0-9][0-9A-Za-z/-]*)\s+del(?:l['’])?\s*"
    rf"(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})\b",
    re.IGNORECASE,
)
_S3_BUR_DATE_NUM_RE = re.compile(
    rf"\bdel(?:l['’])?\s*(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})"
    rf"\s*,?\s*n\.?\s*(?P<num>[0-9][0-9A-Za-z/-]*)\b",
    re.IGNORECASE,
)
_S3_BUR_NUM_SLASH_DATE_RE = re.compile(
    r"\bn\.?\s*(?P<num>[0-9][0-9A-Za-z/-]*)\s+del\s+(?P<day>\d{1,2})[-/](?P<month>\d{1,2})[-/](?P<year>\d{4})\b",
    re.IGNORECASE,
)
_S3_BUR_DATE_ONLY_RE = re.compile(
    rf"\bdel(?:l['’])?\s*(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})\b",
    re.IGNORECASE,
)
_S3_BUR_NUM_ONLY_RE = re.compile(r"\bn\.?\s*(?P<num>[0-9]+[A-Za-z0-9/-]*)\b", re.IGNORECASE)

_S3_PROVINCIA_MENTION_RE = re.compile(
    r"\bprovincia\s+autonoma\s+di\s+(bolzano|trento)\b"
    r"|\b(?:giunta|consiglio|presidente\s+della)\s+provinciale\s+di\s+(bolzano|trento)\b",
    re.IGNORECASE,
)
_S3_REGIONE_MENTION_RE = re.compile(
    r"\bregione\s+(?:autonoma\s+)?(?:della\s+|del\s+|dello\s+|dell['’]\s*)?"
    r"([A-Za-zÀ-ÿ'’\-]+(?:\s+[A-Za-zÀ-ÿ'’\-]+){0,3})",
    re.IGNORECASE,
)
_S3_CLOSING_DATE_RE = re.compile(
    rf"\b(?P<city>L['’]Aquila|Potenza|Catanzaro|Napoli|Bologna|Trieste|Roma|Genova|Milano|"
    rf"Ancona|Campobasso|Torino|Bari|Cagliari|Palermo|Firenze|Trento|Bolzano|Perugia|Aosta|Venezia)"
    rf"(?:\s*,\s*(?:add[iì]['’]?\s+)?|\s+add[iì]['’]?\s+)"
    rf"(?P<day>\d{{1,2}})[°º]?\s+(?P<month>{_MONTH_PATTERN})\s+(?P<year>\d{{4}})\b",
    re.IGNORECASE,
)
_S3_XML_DOC_DATE_RE = re.compile(r'<docDate\b[^>]*\bdate="(\d{4}-\d{2}-\d{2})"')
_S3_XML_DOC_NUMBER_RE = re.compile(r"<docNumber\b[^>]*>([^<]+)</docNumber>")
_S3_SELF_NUMBER_RE = re.compile(
    r"\b(?:parte\s+integrante\s+del\s+decreto|presente\s+(?:legge|decreto|regolamento))\b[^.;\n]{0,80}"
    r"\bn\.?\s*(?P<num>[0-9][0-9A-Za-z/-]*)",
    re.IGNORECASE,
)

_S3_NIR_TYPE_MAP: dict[str, str] = {
    "LEGGE REGIONALE": "legge",
    "LEGGE PROVINCIALE": "legge",
    "LEGGE": "legge",
    "LEGGE STATUTARIA REGIONALE": "legge.statutaria",
    "LEGGE STATUTARIA": "legge.statutaria",
    "STATUTO DELLA REGIONE": "statuto",
    "REGOLAMENTO REGIONALE": "regolamento",
    "REGOLAMENTO": "regolamento",
    "DECRETO DEL PRESIDENTE DELLA GIUNTA REGIONALE": "decreto.presidente.giunta.regionale",
    "DECRETO DEL PRESIDENTE DELLA REGIONE": "decreto.presidente.regione",
    "DECRETO DEL PRESIDENTE DELLA GIUNTA PROVINCIALE": "decreto.presidente.giunta.provinciale",
    "DECRETO DEL PRESIDENTE DELLA PROVINCIA": "decreto.presidente.provincia",
    "DECRETO PRESIDENZIALE": "decreto.presidenziale",
    "DECRETO": "decreto",
    "DELIBERAZIONE DELLA GIUNTA PROVINCIALE": "deliberazione.giunta.provinciale",
    "DELIBERAZIONE DEL CONSIGLIO REGIONALE": "deliberazione.consiglio.regionale",
}


def _strip_xml_body_text(xml_text: str) -> str:
    body_idx = xml_text.find("<body")
    fragment = xml_text[body_idx:] if body_idx != -1 else xml_text
    cleaned = re.sub(r"<[^>]+>", " ", fragment)
    return " ".join(cleaned.split())


def _match_region_name(text: str) -> tuple[str, str] | None:
    for nome, slug, pattern in _S3_REGION_PATTERNS:
        if pattern.search(text):
            return nome, slug
    return None


def _match_province_name(text: str) -> tuple[str, str] | None:
    for nome, slug, pattern in _S3_PROVINCE_PATTERNS:
        if pattern.search(text):
            return nome, slug
    return None


def _is_iso_date(value: str | None) -> bool:
    if not value or len(value) != 10:
        return False
    try:
        date.fromisoformat(value)
        return True
    except ValueError:
        return False


def _extract_bur_reference(head: str) -> tuple[str | None, str | None, str | None]:
    match = _S3_BUR_PAREN_RE.search(head)
    if not match:
        return None, None, None
    paren = match.group(0)
    bur_date: str | None = None
    bur_number: str | None = None
    if m := _S3_BUR_NUM_DATE_RE.search(paren):
        bur_number = m.group("num").strip().rstrip(",.")
        bur_date = _parse_italian_date(m.group("day"), m.group("month"), m.group("year")) or None
    elif m := _S3_BUR_DATE_NUM_RE.search(paren):
        bur_number = m.group("num").strip().rstrip(",.")
        bur_date = _parse_italian_date(m.group("day"), m.group("month"), m.group("year")) or None
    elif m := _S3_BUR_NUM_SLASH_DATE_RE.search(paren):
        bur_number = m.group("num").strip().rstrip(",.")
        try:
            bur_date = date(int(m.group("year")), int(m.group("month")), int(m.group("day"))).isoformat()
        except ValueError:
            bur_date = None
    else:
        if m := _S3_BUR_DATE_ONLY_RE.search(paren):
            bur_date = _parse_italian_date(m.group("day"), m.group("month"), m.group("year")) or None
        if m := _S3_BUR_NUM_ONLY_RE.search(paren):
            bur_number = m.group("num").strip().rstrip(",.")
    # A supplement has its own number. Use the issue after "Bollettino
    # Ufficiale", without the section suffix (e.g. "n. 24/Sez. Gen.").
    if issue := re.search(r"\bBollettino Ufficiale\b(.*)", paren, re.IGNORECASE):
        if m := _S3_BUR_NUM_ONLY_RE.search(issue[1]):
            bur_number = re.sub(r"/Sez$", "", m["num"], flags=re.IGNORECASE)
            if bur_date:
                bur_number = bur_number.removesuffix("/" + bur_date[:4])
    return bur_date, bur_number, paren


def s3_has_trentino_bur(xml_text: str) -> bool:
    """Check the publication reference, ignoring mentions elsewhere in the act."""
    _, _, paren = _extract_bur_reference(_strip_xml_body_text(xml_text)[:600])
    return bool(paren and (region := _match_region_name(paren)) and region[1] == "trentino.alto.adige")


def _normalize_s3_nir_type(act_type: str | None) -> str | None:
    normalized = " ".join((act_type or "").split()).upper()
    if not normalized:
        return None
    if normalized in _S3_NIR_TYPE_MAP:
        return _S3_NIR_TYPE_MAP[normalized]
    # Handle occasional trailing ", n. X" artifacts in legacy headers.
    stripped = re.sub(r"\s*,\s*N\.?\s*\S+.*$", "", normalized).strip()
    return _S3_NIR_TYPE_MAP.get(stripped)


def extract_s3_metadata(
    record: Mapping[str, Any],
    xml_text: str | None = None,
) -> dict[str, Any]:
    """Extract normalized regional/provincial metadata from a Gazzetta s3 record and XML.

    Pure function: never mutates `record` and never alters the primary `urn:gu:s3:...` URN.
    """
    act_type = " ".join(str(record.get("type") or "").split())
    title = " ".join(str(record.get("title") or "").split())
    is_provincial_type = "PROVINCI" in act_type.upper()

    body = _strip_xml_body_text(xml_text) if xml_text else ""
    head = body[:600]
    tail = body[-600:] if len(body) > 600 else body

    bur_date, bur_number, bur_paren = _extract_bur_reference(head)

    ente_tipo: str | None = None
    ente_nome: str | None = None
    ente_slug: str | None = None

    # 1. Provincial acts: resolve Bolzano vs Trento without letting Trentino-Alto Adige BUR win.
    # Some regional laws are labelled LEGGE PROVINCIALE in the GU index.
    # Require both a regional assembly and a BUR outside the shared Trentino BUR.
    if (
        act_type.upper() == "LEGGE PROVINCIALE"
        and bur_paren
        and (region := _match_region_name(bur_paren))
        and region[1] != "trentino.alto.adige"
        and re.search(r"\b(?:consiglio|assemblea legislativa) regionale\b", head, re.IGNORECASE)
    ):
        ente_tipo, ente_nome, ente_slug = "regione", region[0], region[1]
    elif is_provincial_type:
        for source_text in (title, head, tail, body[:2000]):
            if not source_text:
                continue
            if m := _S3_PROVINCIA_MENTION_RE.search(source_text):
                prov = (m.group(1) or m.group(2) or "").strip()
                if matched := _match_province_name(prov):
                    ente_tipo, ente_nome, ente_slug = "provincia_autonoma", matched[0], matched[1]
                    break
        if ente_tipo is None:
            for source_text in (tail, title, head):
                if not source_text:
                    continue
                if matched := _match_province_name(source_text):
                    ente_tipo, ente_nome, ente_slug = "provincia_autonoma", matched[0], matched[1]
                    break
    else:
        # 2. Explicit provincial mention even on generic types (e.g. AVVISO DI RETTIFICA).
        for source_text in (title, head):
            if m := _S3_PROVINCIA_MENTION_RE.search(source_text):
                prov = (m.group(1) or m.group(2) or "").strip()
                if matched := _match_province_name(prov):
                    ente_tipo, ente_nome, ente_slug = "provincia_autonoma", matched[0], matched[1]
                    break
        # 3. BUR / GURS header parenthetical is the highest-signal source for regions.
        if ente_tipo is None and bur_paren:
            if matched := _match_region_name(bur_paren):
                ente_tipo, ente_nome, ente_slug = "regione", matched[0], matched[1]
        # 4. Explicit "Regione <X>" mention in tail (promulgation formula), title, or head.
        if ente_tipo is None:
            for source_text in (tail, title, head, body[:2500]):
                if not source_text:
                    continue
                for m in _S3_REGIONE_MENTION_RE.finditer(source_text):
                    if matched := _match_region_name(m.group(1)):
                        ente_tipo, ente_nome, ente_slug = "regione", matched[0], matched[1]
                        break
                if ente_tipo is not None:
                    break
        # 5. Closing promulgation city fallback (e.g. "Firenze, 7 agosto 2020").
        if ente_tipo is None and tail:
            if m := _S3_CLOSING_DATE_RE.search(tail):
                city_lower = m.group("city").casefold()
                if city_lower == "roma":
                    ente_tipo, ente_nome, ente_slug = "regione", "Lazio", "lazio"
                else:
                    for pattern, kind, nome, slug in _S3_CAPITAL_TO_ENTE:
                        if re.fullmatch(pattern, city_lower):
                            ente_tipo, ente_nome, ente_slug = kind, nome, slug
                            break

    # Fallback doc_date and doc_number when missing in record header.
    raw_date = str(record.get("date") or "").strip()
    doc_date: str | None = raw_date if _is_iso_date(raw_date) else None
    if doc_date is None and xml_text:
        if m := _S3_XML_DOC_DATE_RE.search(xml_text):
            if _is_iso_date(m.group(1)):
                doc_date = m.group(1)
    if doc_date is None and tail and is_normative_act_type(act_type):
        m = _S3_CLOSING_DATE_RE.search(tail)
        if not m and ente_tipo == "regione":
            # Annexes can push the promulgation formula far outside the last 600 characters.
            closing = re.search(r"come legge della Regione [^.;]{1,60}\. ", body, re.I)
            if closing:
                m = _S3_CLOSING_DATE_RE.match(body, closing.end())
        if m:
            parsed = _parse_italian_date(m.group("day"), m.group("month"), m.group("year"))
            if parsed:
                doc_date = parsed

    raw_number = str(record.get("number") or "").strip()
    doc_number: str | None = raw_number or None
    if doc_number is None and xml_text:
        if m := _S3_XML_DOC_NUMBER_RE.search(xml_text):
            candidate = " ".join(m.group(1).split())
            if candidate:
                doc_number = candidate
    if doc_number is None and tail and is_normative_act_type(act_type):
        if m := _S3_SELF_NUMBER_RE.search(tail):
            doc_number = m.group("num").strip().rstrip(",.")

    # Best-effort NIR URN candidate (never replaces primary urn:gu:s3:<pub_date>;<code>).
    nir_urn_candidate: str | None = None
    nir_type = _normalize_s3_nir_type(act_type)
    if (
        is_normative_act_type(act_type)
        and ente_tipo
        and ente_slug
        and nir_type
        and doc_date
        and doc_number
    ):
        authority_prefix = "provincia.autonoma" if ente_tipo == "provincia_autonoma" else "regione"
        clean_num = re.sub(r"\s+", "", doc_number).lower()
        nir_urn_candidate = f"urn:nir:{authority_prefix}.{ente_slug}:{nir_type}:{doc_date};{clean_num}"

    return {
        "ente_tipo": ente_tipo,
        "ente_nome": ente_nome,
        "ente_slug": ente_slug,
        "bur_date": bur_date,
        "bur_number": bur_number,
        "doc_date": doc_date,
        "doc_number": doc_number,
        "nir_urn_candidate": nir_urn_candidate,
    }


def normalize_gazzetta_xml(content: bytes) -> bytes:
    """Keep adjacent numbers separate when a GU table uses XML-forbidden controls."""
    return content.translate(_XML_CONTROL_SPACES)


class DeadlineReached(RuntimeError):
    """Raised when an operation reaches the configured monotonic deadline."""


class NonTextualPublication(ValueError):
    """The official page exposes no extractable act text (graphical-only or loading stub)."""


def act_url_identity(url: str) -> tuple[str, str] | None:
    """Extract (codice_redazionale, publication_date) directly from an official act URL."""
    parsed = urlparse(url)
    query = parse_qs(parsed.query)
    code = query.get("atto.codiceRedazionale", [""])[0].strip()
    published = query.get("atto.dataPubblicazioneGazzetta", [""])[0].strip()
    if code and len(published) == 10 and published[4:5] == "-" and published[7:8] == "-":
        return code, published
    if match := _ELI_ACT_PATH.match(parsed.path):
        year, month, day, eli_code = match.groups()
        return eli_code, f"{year}-{month}-{day}"
    return None


class Page(HTMLParser):
    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self.frames: list[str] = []
        self.metadata: dict[str, str] = {}
        self._link: str | None = None
        self._label: list[str] = []
        self._title = False
        self.title: list[str] = []
        self.headings: dict[str, list[str]] = {"h2": [], "h3": []}
        self._heading: str | None = None
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and attrs.get("href"):
            self._link, self._label = attrs["href"], []
        if tag == "iframe" and attrs.get("src"):
            self.frames.append(attrs["src"])
        if tag == "meta" and attrs.get("property"):
            self.metadata[attrs["property"]] = attrs.get("content") or attrs.get("resource", "")
        if attrs.get("property") == "eli:title":
            self._title = True
        if tag in self.headings and "consultazione" in attrs.get("class", ""):
            self._heading = tag

    def handle_data(self, data):
        if self._link:
            self._label.append(data)
        if self._title:
            self.title.append(data)
        if self._heading:
            self.headings[self._heading].append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self._link:
            self.links.append((self._link, " ".join("".join(self._label).split())))
            self._link = None
        if tag == "span":
            self._title = False
        if tag == self._heading:
            self._heading = None


class Body(HTMLParser):
    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.parts: list[str] = []
        self.pdf_links: set[str] = set()
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and (href := attrs.get("href")):
            path = urlparse(href).path.lower()
            if path.endswith(("/caricapdf", ".pdf")):
                self.pdf_links.add(official_url(href))
        if tag in {"pre", "div"} and (tag == "pre" or "bodyTesto" in attrs.get("class", "")):
            self.depth += 1
        elif self.depth and tag == "div":
            self.depth += 1
        if self.depth and tag in {"br", "p", "tr", "li"}:
            self.parts.append("\n")
        elif self.depth and tag in {"td", "th"}:
            self.parts.append(" | ")

    def handle_endtag(self, tag):
        if self.depth and tag in {"pre", "div"}:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.parts.append(data)

    def text(self):
        return "\n".join(line.rstrip() for line in "".join(self.parts).splitlines()).strip()


def _normalize_block_text(parts: list[str]) -> str:
    return "\n".join(line.rstrip() for line in "".join(parts).splitlines()).strip()


def _parse_italian_date(day: str, month: str, year: str) -> str:
    month_num = _ITALIAN_MONTHS.get(month.casefold())
    if month_num is None:
        return ""
    try:
        return date(int(year), month_num, int(day)).isoformat()
    except ValueError:
        return ""


def _extract_article_label(text: str, index: int) -> str:
    for line in text.splitlines()[:15]:
        if match := _ARTICLE_HEADING_RE.match(line):
            return match.group(1)
    return str(index)


def is_normative_act_type(act_type: str | None) -> bool:
    """Return False for non-normative notices, errata and public competitions."""
    normalized = " ".join((act_type or "").split()).upper()
    if not normalized:
        return False
    return not normalized.startswith(_NON_NORMATIVE_TYPE_PREFIXES)


def parse_gazzetta_header(raw_header: str) -> tuple[str, str, str]:
    """Return (type, iso_date, number) parsed from a Gazzetta header string."""
    header = " ".join(raw_header.replace("\xa0", " ").split())
    if not header:
        return "ATTO", "", ""
    number = ""
    if lead := _LEADING_NUMBER_RE.match(header):
        number = lead.group("number").strip().rstrip(",")
        header = lead.group("rest").strip()
    if match := _HEADER_RANGE_RE.match(header):
        kind = match.group("kind").strip()
        iso = _parse_italian_date(match.group("day"), match.group("month"), match.group("year"))
        if match.group("number"):
            number = match.group("number").strip().rstrip(",")
        return kind or "ATTO", iso, number
    if match := _HEADER_DATE_RE.match(header):
        kind = match.group("kind").strip()
        iso = _parse_italian_date(match.group("day"), match.group("month"), match.group("year"))
        if match.group("number"):
            number = match.group("number").strip().rstrip(",")
        return kind or "ATTO", iso, number
    cleaned = _HEADER_TRUNCATED_DATE_RE.sub("", header).strip()
    return cleaned or header, "", number
def _looks_like_article_start(text: str) -> bool:
    return any(_ARTICLE_HEADING_RE.match(line) for line in text.splitlines()[:5])


class FullAct(HTMLParser):
    """Parse Gazzetta Ufficiale's single-request full-act HTML (stampa / vediMenuHTML)."""

    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.has_header = False
        self.has_wrapper = False
        self._head_depth = 0
        self._wrapper_depth = 0
        self._in_grassetto = False
        self._in_h1 = False
        self._in_head_pre = False
        self._in_ref = False
        self._block_depth = 0
        self._current_block: list[str] = []
        self._current_graphical = False
        self._head_parts: list[str] = []
        self._title_parts: list[str] = []
        self._ref_parts: list[str] = []
        self.blocks: list[tuple[str, bool]] = []
        self.pdf_links: set[str] = set()
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        classes = (values.get("class") or "").split()
        if tag == "a" and (href := values.get("href")):
            path = urlparse(href).path.lower()
            if path.endswith(("/caricapdf", ".pdf")):
                self.pdf_links.add(official_url(href))

        if tag == "div":
            if values.get("id") == "testa_atto_preview":
                self.has_header = True
                self._head_depth = 1
                return
            if self._head_depth:
                self._head_depth += 1
            if "wrapper_pre" in classes:
                self.has_wrapper = True
                self._wrapper_depth = 1
                return
            if self._wrapper_depth:
                self._wrapper_depth += 1
                if self._block_depth:
                    self._block_depth += 1
                elif "bodyTesto" in classes:
                    self._block_depth = 1
                    self._current_block = []
                    self._current_graphical = False
                return

        if self._head_depth:
            if tag == "p" and "grassetto" in classes:
                self._in_grassetto = True
                self._head_parts.append(" ")
            elif tag == "h1":
                self._in_h1 = True
            elif tag == "pre":
                self._in_head_pre = True
            elif tag == "span" and "riferimento" in classes:
                self._in_ref = True
            return

        if self._wrapper_depth:
            if tag == "pre":
                if not self._block_depth:
                    self._current_block = []
                    self._current_graphical = False
                self._block_depth += 1
            elif self._block_depth and tag in {"br", "p", "tr", "li"}:
                self._current_block.append("\n")
            elif self._block_depth and tag in {"td", "th"}:
                self._current_block.append(" | ")

    def handle_endtag(self, tag):
        if self._head_depth:
            if tag == "div":
                self._head_depth -= 1
                if not self._head_depth:
                    self._in_grassetto = self._in_h1 = self._in_head_pre = self._in_ref = False
            elif tag == "p" and self._in_grassetto:
                self._in_grassetto = False
            elif tag == "h1" and self._in_h1:
                self._in_h1 = False
            elif tag == "pre" and self._in_head_pre:
                self._in_head_pre = False
            elif tag == "span" and self._in_ref:
                self._in_ref = False
            return

        if self._wrapper_depth:
            if self._block_depth and tag in {"pre", "div"}:
                self._block_depth -= 1
                if not self._block_depth:
                    text = _normalize_block_text(self._current_block)
                    self.blocks.append((text, self._current_graphical))
                    self._current_block = []
                    self._current_graphical = False
            if tag == "div":
                self._wrapper_depth -= 1

    def handle_data(self, data):
        if self._head_depth:
            if self._in_grassetto and not self._in_h1:
                self._head_parts.append(data)
            elif self._in_head_pre:
                self._title_parts.append(data)
            elif self._in_ref:
                self._ref_parts.append(data)
            return
        if self._block_depth:
            if "formato grafico" in data.casefold():
                self._current_graphical = True
            self._current_block.append(data)

    @property
    def title(self) -> str:
        return " ".join("".join(self._title_parts).split())

    @property
    def reference(self) -> str:
        return " ".join("".join(self._ref_parts).split())

    def verify_publication_date(self, publication: str) -> bool:
        match = _REFERENCE_DATE_RE.search(self.reference)
        if not match:
            return True
        day, month, year = match.groups()
        try:
            return date(int(year), int(month), int(day)).isoformat() == publication
        except ValueError:
            return False

    def parse_header(self) -> tuple[str, str, str]:
        """Return (type, iso_date, number) parsed from testa_atto_preview."""
        return parse_gazzetta_header("".join(self._head_parts))

    def extract_articles(self, *, paired_notes: bool) -> tuple[list[tuple[str, str]], bool]:
        """Return ([(label, text), ...], text_complete) from wrapper_pre blocks."""
        has_graphical = bool(self.pdf_links) or any(flag for _, flag in self.blocks)
        merged: list[str] = []
        if paired_notes and len(self.blocks) % 2 == 0:
            for idx in range(0, len(self.blocks), 2):
                body_text = self.blocks[idx][0]
                note_text = self.blocks[idx + 1][0]
                if body_text and note_text and not _looks_like_article_start(note_text):
                    merged.append(f"{body_text}\n\n{note_text}")
                elif body_text and note_text:
                    merged.append(body_text)
                    merged.append(note_text)
                elif body_text:
                    merged.append(body_text)
                elif note_text:
                    merged.append(note_text)
        else:
            merged = [text for text, _ in self.blocks if text]

        articles = [
            (_extract_article_label(text, index), text)
            for index, text in enumerate(merged, 1)
        ]
        return articles, not has_graphical


def official_url(url: str) -> str:
    url = urldefrag(urljoin(BASE, url))[0]
    parts = urlparse(url)
    if parts.scheme != "https" or parts.netloc != "www.gazzettaufficiale.it":
        raise ValueError(f"non-official Gazzetta URL: {url}")
    return url


def reject_error_page(data: bytes, url: str, *, status_code: int = 200) -> None:
    if re.search(
        rb"request rejected|<title[^>]*>\s*(?:access denied|just a moment|captcha)"
        rb"|/cdn-cgi/challenge-platform/", data[:4096], re.IGNORECASE,
    ):
        raise ValueError(f"Gazzetta rejected the request (HTTP {status_code} error page): {url}")


@cache
def _archive_tls_context():
    context = create_urllib3_context()
    context.load_verify_locations(requests.certs.where())
    return context


class _ArchiveAdapter(HTTPAdapter):
    """Reuse the verified CA store even when the origin closes each connection."""

    def build_connection_pool_key_attributes(self, request, verify, cert=None):
        host, pool = super().build_connection_pool_key_attributes(request, verify, cert)
        if verify is True and not cert:
            pool["ssl_context"] = _archive_tls_context()
        return host, pool

    def cert_verify(self, conn, url, verify, cert):
        if verify is True and not cert and conn.conn_kw.get("ssl_context") is not None:
            # Supplying ca_certs as well would reload every CA on every handshake.
            conn.cert_reqs = "CERT_REQUIRED"
            return
        super().cert_verify(conn, url, verify, cert)


class Collector:
    def __init__(
        self,
        destination: Path,
        *,
        pacer: Any | None = None,
        cache_http: bool = True,
        fast_full_act: bool = False,
    ):
        self.destination = destination
        self.pacer = pacer
        self.cache_http = cache_http
        self.fast_full_act = fast_full_act
        self.cache = destination / "http"
        if cache_http:
            self.cache.mkdir(parents=True, exist_ok=True)
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "ItaliaCorpus/2 (public legal research; cached requests)"
        self.session.headers["Accept-Encoding"] = "gzip, deflate"
        retries = 0 if pacer is not None else Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = _ArchiveAdapter if fast_full_act else HTTPAdapter
        self.session.mount(
            "https://",
            adapter(pool_connections=32, pool_maxsize=32, max_retries=retries),
        )

    def _pacer_wait(self, deadline_monotonic: float | None = None) -> None:
        if self.pacer is None:
            return
        if deadline_monotonic is not None:
            try:
                self.pacer.wait(deadline_monotonic=deadline_monotonic)
                return
            except TypeError:
                pass
        self.pacer.wait()

    def _pacer_success(self) -> None:
        if self.pacer is not None:
            callback = getattr(self.pacer, "on_success", None)
            if callback is not None:
                callback()

    def get(self, url: str, *, refresh: bool = False) -> bytes:
        return self.request(url, refresh=refresh)

    def request(
        self,
        url: str,
        *,
        data: dict | None = None,
        refresh: bool = False,
        deadline_monotonic: float | None = None,
    ) -> bytes:
        url = official_url(url)
        path: Path | None = None
        if self.cache_http:
            key = url if data is None else url + json.dumps(data, sort_keys=True)
            path = self.cache / hashlib.sha256(key.encode()).hexdigest()
            if path.is_file() and not refresh:
                cached = path.read_bytes()
                reject_error_page(cached, url)
                return cached
        retries = 0
        for _ in range(8):
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise DeadlineReached("Gazzetta request reached deadline")
            self._pacer_wait(deadline_monotonic)
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise DeadlineReached("Gazzetta request reached deadline")
            try:
                response = (self.session.get(url, timeout=(10, 45), allow_redirects=False) if data is None else
                            self.session.post(url, data=data, timeout=(10, 45), allow_redirects=False))
            except requests.RequestException:
                if self.pacer is not None and retries < 3:
                    self.pacer.backoff()
                    retries += 1
                    continue
                raise
            try:
                reject_error_page(
                    response.content, url, status_code=getattr(response, "status_code", 200),
                )
            except ValueError:
                if self.pacer is not None:
                    self.pacer.backoff(response.headers.get("Retry-After"), blocked=True)
                raise
            if response.is_redirect:
                url = official_url(urljoin(url, response.headers["Location"]))
                if response.status_code in {301, 302, 303}:
                    data = None
                continue
            if self.pacer is not None and (
                response.status_code in {403, 429} or 500 <= response.status_code < 600
            ):
                retries += 1
                blocked = response.status_code == 403 or retries >= 3
                self.pacer.backoff(response.headers.get("Retry-After"), blocked=blocked)
                if not blocked:
                    continue
            response.raise_for_status()
            self._pacer_success()
            if path is not None:
                temporary = path.with_suffix(f".{threading.get_ident()}.tmp")
                temporary.write_bytes(response.content)
                temporary.replace(path)
            if self.pacer is None:
                time.sleep(0.15)
            return response.content
        raise ValueError("too many Gazzetta redirects")

    def _write_act_record(
        self,
        source: dict[str, str],
        articles: list[tuple[str, str]],
        series: str,
        *,
        resources: list[dict],
        text_complete: bool,
        empty_sections: list[dict],
        identity_source: str,
    ) -> dict:
        root = _akn_document(source, articles)
        xml_data = normalize_gazzetta_xml(ET.tostring(root, encoding="utf-8", xml_declaration=True))
        target = self.destination / "xml" / series / f"{source['publication_date']}-{source['code']}.xml"
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(f".{threading.get_ident()}.tmp")
        temporary.write_bytes(xml_data)
        temporary.replace(target)
        return source | {
            "path": str(target.relative_to(self.destination)),
            "resources": resources,
            "articles": len(articles),
            "series": series,
            "is_normative": is_normative_act_type(source.get("type")),
            "text_complete": text_complete,
            "empty_sections": empty_sections,
            "identity_source": identity_source,
            "xml_bytes": len(xml_data),
            "xml_sha256": hashlib.sha256(xml_data).hexdigest(),
        }

    def _acquire_act_fast(
        self,
        url: str,
        series: str,
        *,
        deadline_monotonic: float | None = None,
    ) -> dict | None:
        identity = act_url_identity(url)
        if identity is None or series not in SERIES:
            return None
        code, publication = identity
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", code):
            return None
        try:
            pub_date = date.fromisoformat(publication)
        except ValueError:
            return None

        serie_name = SERIES[series]
        if series == "s1":
            endpoint = (
                f"{BASE}/atto/vediMenuHTML?atto.dataPubblicazioneGazzetta={publication}"
                f"&atto.codiceRedazionale={code}&tipoSerie={serie_name}&tipoVigenza=originario"
            )
            post_data = None
            paired_notes = False
        else:
            endpoint = f"{BASE}/atto/stampa/{serie_name}/originario"
            post_data = {
                "dataPubblicazioneGazzetta": publication,
                "codiceRedazionale": code,
                "creaHTML": "Visualizza",
                "annoVigenza": str(pub_date.year),
                "meseVigenza": str(pub_date.month),
                "giornoVigenza": str(pub_date.day),
                "noteSelected": "1",
            }
            paired_notes = True

        try:
            raw = self.request(endpoint, data=post_data, deadline_monotonic=deadline_monotonic)
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status == 404 or (status == 500 and self.pacer is None):
                return None
            raise

        parsed = FullAct(raw.decode("utf-8"))
        if not (parsed.has_header and parsed.has_wrapper and parsed.verify_publication_date(publication)):
            return None
        articles, text_complete = parsed.extract_articles(paired_notes=paired_notes)
        if not articles:
            return None
        kind, doc_date, doc_number = parsed.parse_header()
        resources: list[dict] = [
            {"url": endpoint, "sha256": hashlib.sha256(raw).hexdigest()},
        ]
        if parsed.pdf_links:
            resources.extend(
                {"url": pdf_url, "format": "pdf", "text_status": "not_extracted"}
                for pdf_url in sorted(parsed.pdf_links)
            )
        source = {
            "code": code,
            "date": doc_date,
            "publication_date": publication,
            "number": doc_number,
            "type": kind,
            "title": parsed.title,
            "urn": f"urn:gu:{series}:{publication};{code}",
            "publisher": "Gazzetta Ufficiale",
            "url": url,
            "acquired_at": datetime.now(timezone.utc).isoformat(),
        }
        return self._write_act_record(
            source,
            articles,
            series,
            resources=resources,
            text_complete=text_complete,
            empty_sections=[],
            identity_source="official URL and full-act print view",
        )

    def acquire_act(
        self,
        url: str,
        series: str,
        *,
        deadline_monotonic: float | None = None,
        fast_full_act: bool | None = None,
    ) -> dict:
        url = official_url(url)
        use_fast = self.fast_full_act if fast_full_act is None else fast_full_act
        if use_fast:
            fast_record = self._acquire_act_fast(url, series, deadline_monotonic=deadline_monotonic)
            if fast_record is not None:
                return fast_record
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise DeadlineReached("Gazzetta act acquisition reached deadline")
        raw = (
            self.request(url, deadline_monotonic=deadline_monotonic)
            if deadline_monotonic is not None
            else self.get(url)
        )
        html_text = raw.decode("utf-8")
        page = Page(html_text)
        metadata = page.metadata
        code = metadata.get("eli:id_local")
        publication = metadata.get("eli:date_publication")
        identity_source = "ELI"
        if not code or not publication:
            params = parse_qs(urlparse(url).query)
            code = params.get("atto.codiceRedazionale", [""])[0]
            publication = params.get("atto.dataPubblicazioneGazzetta", [""])[0]
            frames_agree = any(
                parse_qs(urlparse(frame).query).get("atto.codiceRedazionale") == [code]
                and parse_qs(urlparse(frame).query).get("atto.dataPubblicazioneGazzetta") == [publication]
                for frame in page.frames
            )
            if not (urlparse(url).path.startswith(f"/atto/{SERIES[series]}/caricaDettaglioAtto/")
                    and frames_agree and page.headings["h3"]):
                if (
                    not page.frames
                    and not page.headings["h2"]
                    and not page.headings["h3"]
                    and _LOADING_PLACEHOLDER.search(html_text)
                ):
                    raise NonTextualPublication(f"official act page is a loading placeholder: {url}")
                raise ValueError(f"missing verifiable Gazzetta identity: {url}")
            identity_source = "official URL and article frames"
        if not code or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", code) or not publication:
            raise ValueError(f"missing Gazzetta ELI identity: {url}")
        date.fromisoformat(publication)
        body_urls: list[tuple[str, str]] = []
        tree_urls = [u for u in page.frames if "caricaAlberoArticoli" in u]
        for tree_url in tree_urls:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise DeadlineReached("Gazzetta act acquisition reached deadline")
            tree_raw = (
                self.request(tree_url, deadline_monotonic=deadline_monotonic)
                if deadline_monotonic is not None
                else self.get(tree_url)
            )
            tree = Page(tree_raw.decode("utf-8"))
            body_urls.extend((u, label) for u, label in tree.links if "caricaArticolo?" in u)
        if not body_urls:
            body_urls = [(u, "testo") for u in page.frames if "caricaArticoloDefault" in u]
        if not body_urls:
            raise ValueError(f"no article tree or body: {url}")
        articles = []
        empty_sections = []
        text_complete = True
        resources = [{"url": url, "sha256": hashlib.sha256(raw).hexdigest()}]
        seen_pdfs: set[str] = set()
        for index, (body_url, label) in enumerate(dict.fromkeys(body_urls), 1):
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise DeadlineReached("Gazzetta act acquisition reached deadline")
            data = (
                self.request(body_url, deadline_monotonic=deadline_monotonic)
                if deadline_monotonic is not None
                else self.get(body_url)
            )
            body = Body(data.decode("utf-8"))
            text = body.text()
            resources.append({"url": official_url(body_url), "sha256": hashlib.sha256(data).hexdigest()})
            if body.pdf_links:
                text_complete = False
                resources.extend({"url": pdf_url, "format": "pdf", "text_status": "not_extracted"}
                                 for pdf_url in sorted(body.pdf_links - seen_pdfs))
                seen_pdfs.update(body.pdf_links)
            if text:
                articles.append((label or str(index), text))
            else:
                empty_sections.append({"label": label, "url": official_url(body_url)})
                if label.casefold() != "allegati":
                    text_complete = False
        if not articles and not seen_pdfs:
            raise ValueError(f"Gazzetta act has no text or source attachment: {url}")
        identifier = f"urn:gu:{series}:{publication};{code}"
        kind = metadata.get("eli:type_document", "").split("#")[-1].replace("_", " ")
        if not kind:
            kind = next((parse_qs(urlparse(frame).query).get("atto.tipoProvvedimento", [""])[0]
                         for frame in page.frames if "caricaArticoloDefault" in frame), "ATTO")
        doc_date = metadata.get("eli:date_document", "")
        doc_number = metadata.get("eli:number", "")
        if not doc_date or not doc_number or not kind or kind == "ATTO":
            for heading_parts in (page.headings["h2"], page.headings["h3"]):
                if not heading_parts:
                    continue
                heading_text = " ".join(heading_parts)
                parsed_kind, parsed_date, parsed_number = parse_gazzetta_header(heading_text)
                if parsed_date:
                    if not doc_date:
                        doc_date = parsed_date
                    if not doc_number and parsed_number:
                        doc_number = parsed_number
                    if (not kind or kind == "ATTO") and parsed_kind:
                        kind = parsed_kind
                    break
                if match := _INLINE_DATE_RE.search(heading_text):
                    inline_date = _parse_italian_date(
                        match.group("day"), match.group("month"), match.group("year")
                    )
                    if not doc_date:
                        doc_date = inline_date
                    if not doc_number and match.group("number") and inline_date == doc_date:
                        doc_number = match.group("number").strip().rstrip(",")
                    if inline_date == doc_date:
                        break
        cached_detail = self.cache / hashlib.sha256(url.encode()).hexdigest() if self.cache_http else None
        acquired = datetime.fromtimestamp(cached_detail.stat().st_mtime, timezone.utc).isoformat() \
            if cached_detail and cached_detail.is_file() else datetime.now(timezone.utc).isoformat()
        source = {
            "code": code, "date": doc_date,
            "publication_date": publication, "number": doc_number,
            "type": kind, "title": " ".join("".join(page.title or page.headings["h3"]).split()),
            "urn": identifier, "publisher": "Gazzetta Ufficiale", "url": url,
            "acquired_at": acquired,
        }
        return self._write_act_record(
            source,
            articles,
            series,
            resources=resources,
            text_complete=text_complete,
            empty_sections=empty_sections,
            identity_source=identity_source,
        )


def collect(destination: Path, since: str | None = None, until: str | None = None,
            series: tuple[str, ...] = ("sg",)) -> dict:
    end = date.fromisoformat(until) if until else date.today()
    start = date.fromisoformat(since) if since else end - timedelta(days=29)
    if start > end or not series or any(value not in SERIES for value in series):
        raise ValueError("invalid Gazzetta date interval or series")
    if start < date.today() - timedelta(days=29):
        raise ValueError("30-day discovery cannot backfill older dates; supply archived issue URLs with gazzetta-act")
    collector = Collector(destination)
    inventory_path = destination / "inventory.json"
    inventory = load_json(inventory_path, {"schema_version": 1, "acts": {}})
    completed = []
    unflushed = 0
    try:
        for value in series:
            index = Page(collector.get(f"/30giorni/{SERIES[value]}", refresh=True).decode("utf-8"))
            issues = set()
            recognized = 0
            for url, _ in index.links:
                if "/gazzetta/" not in url or "caricaDettaglio?" not in url:
                    continue
                recognized += 1
                published = parse_qs(urlparse(url).query).get("dataPubblicazioneGazzetta", [""])[0]
                if start.isoformat() <= published <= end.isoformat():
                    issues.add(official_url(url))
            if not recognized:
                raise ValueError(f"unrecognized Gazzetta index for {value}; checkpoint unchanged")
            for issue in sorted(issues):
                page = Page(collector.get(issue).decode("utf-8"))
                acts = sorted({official_url(u) for u, _ in page.links if "caricaDettaglioAtto/" in u})
                if not acts:
                    raise ValueError(f"empty Gazzetta issue: {issue}")
                for url in acts:
                    previous = inventory["acts"].get(url)
                    cached = destination / previous["path"] if previous else None
                    if (cached and cached.is_file()
                            and hashlib.sha256(cached.read_bytes()).hexdigest() == previous["xml_sha256"]):
                        continue
                    inventory["acts"][url] = collector.acquire_act(url, value)
                    unflushed += 1
                    if unflushed >= 25:
                        write_json(inventory_path, inventory)
                        unflushed = 0
                completed.append(issue)
        inventory["coverage"] = {"since": start.isoformat(), "until": end.isoformat(),
                                 "series": list(series), "issues": completed,
                                 "checked_at": datetime.now(timezone.utc).isoformat()}
        unflushed += 1
    finally:
        if unflushed:
            write_json(inventory_path, inventory)
    return inventory


def reconcile(inventory: dict, candidates) -> tuple[dict[str, str], list[dict]]:
    """Only exact code+publication-date matches may share a canonical act identity."""
    identities: dict[tuple[str, str], set[str]] = {}
    for candidate in candidates:
        fm = candidate.metadata
        if (fm.data_pubblicazione and fm.urn and fm.urn.startswith("urn:nir:")
                and getattr(fm, "fonte", "Normattiva") == "Normattiva"):
            identities.setdefault((fm.codice_redazionale, fm.data_pubblicazione), set()).add(fm.urn)
    aliases, unresolved = {}, []
    for source in inventory.get("acts", {}).values():
        matches = identities.get((source["code"], source["publication_date"]), set())
        if len(matches) == 1:
            aliases[source["urn"]] = next(iter(matches))
        else:
            unresolved.append({"urn": source["urn"], "reason": "ambiguous" if matches else "unmatched"})
    return aliases, unresolved


def add_to_snapshot(snapshot: Path, destination: Path, inventory: dict, candidates) -> dict:
    from .akn import akn_xml_to_markdown

    aliases, unresolved = reconcile(inventory, candidates)
    index = {candidate.metadata.urn: candidate.repo_path for candidate in candidates}
    files = []
    for source in inventory.get("acts", {}).values():
        xml = destination / source["path"]
        content = xml.read_bytes()
        if hashlib.sha256(content).hexdigest() != source["xml_sha256"]:
            raise ValueError(f"Gazzetta XML checksum mismatch: {xml}")
        path = f"originals/{source['series']}/{source['publication_date']}-{source['code']}.md"
        _, markdown, _ = akn_xml_to_markdown(
            normalize_gazzetta_xml(content).decode("utf-8"), index, path, "O"
        )
        target = snapshot / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(markdown, encoding="utf-8")
        files.append(path)
        for resource in source.get("resources", []):
            if resource.get("format") != "pdf" or not resource.get("path"):
                continue
            original = destination / resource["path"]
            if not original.is_file():
                continue
            if hashlib.sha256(original.read_bytes()).hexdigest() != resource["sha256"]:
                raise ValueError(f"Gazzetta attachment checksum mismatch: {original}")
            import shutil
            asset = snapshot / "originals" / "assets" / original.name
            asset.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(original, asset)
    write_json(snapshot / "source-aliases.json", aliases)
    write_json(snapshot / "gazzetta-provenance.json", inventory)
    return {"originals": len(files), "matched": len(aliases), "unresolved": unresolved,
            "coverage": inventory.get("coverage"), "files": files}

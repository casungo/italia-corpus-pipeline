"""Resumable archive of open Italian & ECHR case law (giurisprudenza aperta).

Verified official structured endpoints:
- Corte costituzionale Open Data (https://dati.cortecostituzionale.it/):
  Official bulk ZIP distributions (Pronunce JSON 1956-oggi, Massime XML 1956-oggi,
  Norme Impugnate JSON: Registro Ordinanze, Ricorsi, Conflitti Enti/Poteri).
  (Note: https://dati.cortecostituzionale.it/sparql/endpoint returned HTTP 500 during
  live verification; bulk ZIP endpoints are authoritative and complete.)
- Giustizia Amministrativa OpenGA (https://openga.giustizia-amministrativa.it/api/3/action/):
  Official CKAN v3 API exposing structured metadata datasets (CSV/JSON/ODS) for
  Consiglio di Stato, CGA Sicilia, and TAR. Metadata-only connector; PDFs are excluded
  and no scraping of giustizia-amministrativa.it is performed.
- CEDU / ECHR HUDOC (https://hudoc.echr.coe.int/app/query/results):
  Public JSON search API + structured HTML body conversion endpoint for Italy cases.
  When HTML body is unavailable (HTTP 204), metadata + official URL are saved with
  ``text_complete=False``; PDF/DOC binaries are never downloaded.
- Giustizia Tributaria (giustiziatributaria.gov.it / bancadatigiurisprudenza.giustiziatributaria.gov.it):
  BLOCKED by Akamai EdgeSuite WAF (HTTP 403 Access Denied even on /robots.txt).
  Not scraped or bypassed.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import sqlite3
import time
import zipfile
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .dataset import write_json
from .parlamento_archive import load_normattiva_urns
from .source_conditions import SOURCE_CONDITIONS_TEXT

logger = logging.getLogger(__name__)

CORTE_COST_PRONUNCE_ZIPS: dict[str, str] = {
    "2001_oggi": "https://dati.cortecostituzionale.it/opendata/distribuzione/pronunce/P_json2001_oggi.zip",
    "1981_2000": "https://dati.cortecostituzionale.it/opendata/distribuzione/pronunce/P_json1981_2000.zip",
    "1956_1980": "https://dati.cortecostituzionale.it/opendata/distribuzione/pronunce/P_json1956_1980.zip",
}
CORTE_COST_MASSIME_ZIPS: dict[str, str] = {
    "2001_oggi": "https://dati.cortecostituzionale.it/opendata/distribuzione/CC_OpenMassime_2001_oggi.zip",
    "1981_2000": "https://dati.cortecostituzionale.it/opendata/distribuzione/CC_OpenMassime_1981_2000.zip",
    "1956_1980": "https://dati.cortecostituzionale.it/opendata/distribuzione/CC_OpenMassime_1956_1980.zip",
}
CORTE_COST_IMPUGNATE_ZIPS: dict[str, str] = {
    "ordinanze": "https://dati.cortecostituzionale.it/opendata/Norme_impugnate/Cc_Opendata_NormeImpugnate_RegistroOrdinanze_json.zip",
    "ricorsi": "https://dati.cortecostituzionale.it/opendata/Norme_impugnate/Cc_Opendata_NormeImpugnate_RegistroRicorsi_json.zip",
    "conflitti_enti": "https://dati.cortecostituzionale.it/opendata/Norme_impugnate/Cc_Opendata_NormeImpugnate_RegistroConflittiEnti_json.zip",
    "conflitti_poteri": "https://dati.cortecostituzionale.it/opendata/Norme_impugnate/Cc_Opendata_NormeImpugnate_RegistroConflittiPoteri_json.zip",
}

OPENGA_API_BASE = "https://openga.giustizia-amministrativa.it/api/3/action"
HUDOC_QUERY_URL = "https://hudoc.echr.coe.int/app/query/results"
HUDOC_HTML_BODY_URL = "https://hudoc.echr.coe.int/app/conversion/docx/html/body"
HUDOC_ITEM_URL_TEMPLATE = "https://hudoc.echr.coe.int/eng?i={itemid}"

ALL_SOURCES = ("corte-costituzionale", "openga", "hudoc")
DEFAULT_SOURCES = ("corte-costituzionale", "openga", "hudoc")
DEFAULT_TIMEOUT = 45.0
DEFAULT_REQUEST_INTERVAL = 0.2

_DD_MM_YYYY_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_ISO_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
_ITALIAN_MONTHS: dict[str, str] = {
    "gennaio": "01",
    "febbraio": "02",
    "marzo": "03",
    "aprile": "04",
    "maggio": "05",
    "giugno": "06",
    "luglio": "07",
    "agosto": "08",
    "settembre": "09",
    "ottobre": "10",
    "novembre": "11",
    "dicembre": "12",
}
_ACT_TYPE_MAP: dict[str, str] = {
    "legge": "legge",
    "l.": "legge",
    "decreto legislativo": "decreto.legislativo",
    "d.lgs.": "decreto.legislativo",
    "decreto-legge": "decreto.legge",
    "decreto legge": "decreto.legge",
    "d.l.": "decreto.legge",
    "d.p.r.": "decreto.del.presidente.della.repubblica",
    "decreto del presidente della repubblica": "decreto.del.presidente.della.repubblica",
    "r.d.": "regio.decreto",
    "regio decreto": "regio.decreto",
    "legge costituzionale": "legge.costituzionale",
    "codice civile": "codice.civile",
    "codice penale": "codice.penale",
    "codice di procedura civile": "codice.di.procedura.civile",
    "codice di procedura penale": "codice.di.procedura.penale",
}
_DISPOSITIVO_ILLEGITTIMA_RE = re.compile(
    r"dichiara\s+l['’]illegittimit[aà]\s+costituzionale\s+(.+?)(?:;|\n|\.(?:\s+[A-Z]|$))",
    re.IGNORECASE | re.DOTALL,
)
_INLINE_NORM_RE = re.compile(
    r"(?:art(?:icolo|\.)\s*(\d+(?:\s*-\s*[a-z]+)?)\s*(?:,\s*comma\s*(\d+(?:\s*-\s*[a-z]+)?)\s*,?)?\s*(?:del(?:la|lo)?\s+)?)?"
    r"(legge\s+costituzionale|legge|decreto\s+legislativo|decreto[-\s]legge|regio\s+decreto|d\.lgs\.|d\.l\.|d\.p\.r\.|r\.d\.)\s+"
    r"(\d{1,2})\s+([a-zà]+)\s+(\d{4})\s*,?\s*n\.\s*(\d+)",
    re.IGNORECASE,
)

GIURISPRUDENZA_SOURCE_CONDITIONS = (
    SOURCE_CONDITIONS_TEXT.rstrip()
    + "\n\n## Giurisprudenza aperta\n\n"
    "- Corte costituzionale — Open Data: https://dati.cortecostituzionale.it/ "
    "(riuso gratuito e non autentico con citazione della fonte)\n"
    "- Giustizia Amministrativa — OpenGA (Consiglio di Stato, CGA Sicilia, TAR): "
    "https://openga.giustizia-amministrativa.it/ (solo metadati strutturati CSV/JSON, nessun PDF)\n"
    "- Corte europea dei diritti dell'uomo (CEDU) — HUDOC: https://hudoc.echr.coe.int/ "
    "(Council of Europe / ECHR; testi e metadati non ufficiali)\n"
    "- Giustizia Tributaria (giustiziatributaria.gov.it): esclusa — HTTP 403 Akamai EdgeSuite WAF.\n"
    "- Cassazione / ItalgiureWeb / Corte dei Conti BDU: escluse per barriere anti-bot/TDM.\n"
)


class _HtmlTextExtractor(HTMLParser):
    """Strip HTML tags from HUDOC document bodies into clean paragraphs."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip = 0
        self._parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        if lower in {"script", "style", "head"}:
            self._skip += 1
        elif lower in {"p", "br", "div", "li", "h1", "h2", "h3", "h4", "tr"}:
            self._parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in {"script", "style", "head"} and self._skip > 0:
            self._skip -= 1

    def handle_data(self, data: str) -> None:
        if self._skip == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        lines = [" ".join(line.split()) for line in "".join(self._parts).splitlines()]
        return "\n".join(line for line in lines if line)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_date(value: str | None) -> str | None:
    if not value:
        return None
    raw = str(value).strip()
    if match := _ISO_DATE_RE.search(raw):
        return match.group(1)
    if match := _DD_MM_YYYY_RE.match(raw):
        day, month, year = match.groups()
        return f"{year}-{month}-{day}"
    return None


def _decode_json_bytes(raw: bytes) -> Any:
    """Decode Corte Costituzionale JSON files (some historical files use cp1252)."""
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return json.loads(raw.decode(enc))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
    raise ValueError("unable to decode JSON payload with UTF-8 or cp1252")


def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.6,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD"),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "italia-corpus-giurisprudenza/1.0"})
    return session


def _init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS sync_state (
            source TEXT NOT NULL,
            partition TEXT NOT NULL,
            status TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            items_count INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            PRIMARY KEY (source, partition)
        );

        CREATE TABLE IF NOT EXISTS decisions (
            decision_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            court TEXT NOT NULL,
            ecli TEXT,
            year INTEGER,
            number TEXT,
            decision_type TEXT,
            decision_date TEXT,
            deposit_date TEXT,
            language TEXT,
            title TEXT,
            epigrafe TEXT,
            dispositivo TEXT,
            text TEXT,
            text_complete INTEGER NOT NULL DEFAULT 0,
            format TEXT NOT NULL,
            official_url TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS massime (
            massima_id TEXT PRIMARY KEY,
            decision_id TEXT NOT NULL,
            year INTEGER,
            number TEXT,
            title TEXT,
            text TEXT,
            parametri_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS norm_links (
            link_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            decision_id TEXT,
            pending_register TEXT,
            pending_year INTEGER,
            pending_number TEXT,
            impact_status TEXT NOT NULL,
            norm_description TEXT,
            norm_date TEXT,
            norm_number TEXT,
            article TEXT,
            comma TEXT,
            normattiva_urn TEXT,
            normattiva_in_corpus INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_decisions_source ON decisions (source, year);
        CREATE INDEX IF NOT EXISTS idx_decisions_ecli ON decisions (ecli);
        CREATE INDEX IF NOT EXISTS idx_massime_decision ON massime (decision_id);
        CREATE INDEX IF NOT EXISTS idx_norm_links_urn ON norm_links (normattiva_urn, impact_status);
        """
    )
    db.commit()
    return db


def norm_struct_to_urn(
    descrizione: str | None, data: str | None, numero: str | None
) -> str | None:
    """Convert a structured Corte Costituzionale norm reference to a urn:nir:stato:... string."""
    if not descrizione or not numero:
        return None
    desc_clean = " ".join(descrizione.casefold().split())
    act_type = _ACT_TYPE_MAP.get(desc_clean)
    if not act_type:
        return None
    iso = _normalize_date(data)
    num = re.sub(r"\s+", "", str(numero)).strip()
    if not iso or not num or not re.fullmatch(r"\d+[a-zA-Z0-9-]*", num):
        return None
    return f"urn:nir:stato:{act_type}:{iso};{num}"


def extract_unconstitutional_norms(dispositivo: str | None) -> list[dict[str, str | None]]:
    """Best-effort extraction of norms declared unconstitutional from a Corte Costituzionale dispositivo."""
    if not dispositivo:
        return []
    found: list[dict[str, str | None]] = []
    seen: set[tuple[str | None, str | None, str | None]] = set()
    for clause_match in _DISPOSITIVO_ILLEGITTIMA_RE.finditer(dispositivo):
        clause = clause_match.group(1)
        for m in _INLINE_NORM_RE.finditer(clause):
            art, comma, raw_type, day, month_it, year, number = m.groups()
            month = _ITALIAN_MONTHS.get(month_it.casefold())
            if not month:
                continue
            iso_date = f"{year}-{month}-{int(day):02d}"
            act_type = _ACT_TYPE_MAP.get(" ".join(raw_type.casefold().split()))
            if not act_type:
                continue
            urn = f"urn:nir:stato:{act_type}:{iso_date};{number}"
            key = (urn, art, comma)
            if key in seen:
                continue
            seen.add(key)
            found.append(
                {
                    "norm_description": raw_type,
                    "norm_date": iso_date,
                    "norm_number": number,
                    "article": art.strip() if art else None,
                    "comma": comma.strip() if comma else None,
                    "normattiva_urn": urn,
                }
            )
    return found


def _iter_nested_zip_files(zip_bytes: bytes) -> Iterator[tuple[str, bytes]]:
    """Yield (filename, bytes) from either a flat ZIP or a nested-per-year ZIP."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as outer:
        for name in sorted(outer.namelist()):
            content = outer.read(name)
            if name.lower().endswith(".zip"):
                with zipfile.ZipFile(io.BytesIO(content)) as inner:
                    for inner_name in sorted(inner.namelist()):
                        yield inner_name, inner.read(inner_name)
            else:
                yield name, content


def parse_corte_cost_massime_xml(xml_bytes: bytes) -> list[dict[str, Any]]:
    """Parse a Corte Costituzionale Massime XML file into structured dicts."""
    root = ET.fromstring(xml_bytes)
    rows: list[dict[str, Any]] = []
    for pronuncia in root.findall("pronuncia"):
        head = pronuncia.find("pronuncia_testata")
        if head is None:
            continue
        anno = (head.findtext("anno_pronuncia") or "").strip()
        numero = (head.findtext("numero_pronuncia") or "").strip()
        tipo = (head.findtext("tipologia_pronuncia") or "").strip()
        if not anno or not numero:
            continue
        decision_id = f"cortecost:{anno}:{tipo or 'P'}:{numero}"
        massime_parent = pronuncia.find("massime")
        if massime_parent is None:
            continue
        for m in massime_parent.findall("massima"):
            m_num = (m.findtext("numero") or "").strip()
            if not m_num:
                continue
            parametri: list[dict[str, str]] = []
            for p_elem in m.findall(".//parametro"):
                parametri.append(
                    {child.tag: (child.text or "").strip() for child in p_elem}
                )
            rows.append(
                {
                    "massima_id": f"cortecost:massima:{m_num}",
                    "decision_id": decision_id,
                    "year": int(anno) if anno.isdigit() else None,
                    "number": m_num,
                    "title": (m.findtext("titolo") or "").strip() or None,
                    "text": (m.findtext("testo") or "").strip() or None,
                    "parametri": parametri,
                }
            )
    return rows


class GiurisprudenzaClient:
    """HTTP client for Corte Costituzionale, OpenGA CKAN, and CEDU HUDOC."""

    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
    ) -> None:
        self.session = session or _build_session()
        self.timeout = timeout
        self.request_interval = request_interval
        self._last_request = 0.0

    def _pace(self) -> None:
        if self.request_interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.request_interval:
            time.sleep(self.request_interval - elapsed)
        self._last_request = time.monotonic()

    def download_bytes(self, url: str) -> bytes:
        self._pace()
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.content

    def openga_search_packages(self, *, rows: int = 20, start: int = 0) -> list[dict[str, Any]]:
        self._pace()
        resp = self.session.get(
            f"{OPENGA_API_BASE}/package_search",
            params={"rows": rows, "start": start},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
        if not payload.get("success"):
            raise ValueError(f"OpenGA CKAN error: {payload}")
        return list(payload.get("result", {}).get("results", []))

    def hudoc_search(
        self,
        *,
        respondent: str = "ITA",
        doctype: str | None = "HEJUD",
        language: str | None = None,
        start: int = 0,
        length: int = 20,
    ) -> tuple[int, list[dict[str, Any]]]:
        self._pace()
        clauses = ['contentsitename:ECHR', f'respondent:"{respondent}"']
        if doctype:
            clauses.append(f'doctype:"{doctype}"')
        if language:
            clauses.append(f'languageisocode:"{language}"')
        params: dict[str, str | int] = {
            "query": " AND ".join(clauses),
            "select": (
                "itemid,docname,doctype,appno,conclusion,importance,originatingbody,"
                "kpdate,ecli,languageisocode,respondent,article"
            ),
            "sort": "kpdate Descending",
            "start": start,
            "length": length,
        }
        resp = self.session.get(
            HUDOC_QUERY_URL,
            params=params,
            headers={"Accept": "application/json"},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
        total = int(payload.get("resultcount", 0))
        items = [entry.get("columns", {}) for entry in payload.get("results", [])]
        return total, items

    def hudoc_fetch_html_text(self, itemid: str) -> str | None:
        self._pace()
        resp = self.session.get(
            HUDOC_HTML_BODY_URL,
            params={"library": "ECHR", "id": itemid},
            timeout=self.timeout,
        )
        if resp.status_code == 204 or not resp.content.strip():
            return None
        resp.raise_for_status()
        extractor = _HtmlTextExtractor()
        extractor.feed(resp.text)
        text = extractor.get_text()
        return text or None


def _sync_corte_costituzionale(
    db: sqlite3.Connection,
    client: GiurisprudenzaClient,
    known_urns: set[str],
    *,
    max_items: int | None,
    partitions: tuple[str, ...] = ("2001_oggi",),
    include_massime: bool = True,
    include_impugnate: bool = True,
) -> dict[str, int]:
    counts = {"decisions": 0, "massime": 0, "norm_links": 0}

    # 1. Norme impugnate (pendenti) — very lightweight JSON ZIPs
    if include_impugnate:
        for reg_name, url in CORTE_COST_IMPUGNATE_ZIPS.items():
            if max_items is not None and counts["norm_links"] >= max_items:
                break
            zip_bytes = client.download_bytes(url)
            saved_reg = 0
            for _fname, content in _iter_nested_zip_files(zip_bytes):
                data = _decode_json_bytes(content)
                if not isinstance(data, dict):
                    continue
                for list_val in data.values():
                    if not isinstance(list_val, list):
                        continue
                    for entry in list_val:
                        if max_items is not None and counts["norm_links"] >= max_items:
                            break
                        if not isinstance(entry, dict):
                            continue
                        anno = entry.get("anno")
                        numero = entry.get("numero")
                        norm_groups: list[dict[str, Any]] = []
                        if isinstance(entry.get("norme"), list):
                            norm_groups.extend(entry["norme"])
                        parti = entry.get("parti")
                        if isinstance(parti, dict) and isinstance(parti.get("norme"), list):
                            norm_groups.extend(parti["norme"])
                        elif isinstance(parti, list):
                            for part in parti:
                                if isinstance(part, dict) and isinstance(part.get("norme"), list):
                                    norm_groups.extend(part["norme"])
                        for idx, norm in enumerate(norm_groups):
                            if max_items is not None and counts["norm_links"] >= max_items:
                                break
                            if not isinstance(norm, dict):
                                continue
                            urn = norm_struct_to_urn(
                                norm.get("descrizione"), norm.get("data"), norm.get("numero")
                            )
                            in_corpus = 1 if (urn and urn.casefold() in known_urns) else 0
                            link_id = f"cortecost:pendente:{reg_name}:{anno}:{numero}:{idx}"
                            db.execute(
                                """
                                INSERT OR REPLACE INTO norm_links (
                                    link_id, source, decision_id, pending_register,
                                    pending_year, pending_number, impact_status,
                                    norm_description, norm_date, norm_number,
                                    article, comma, normattiva_urn, normattiva_in_corpus,
                                    updated_at
                                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                                """,
                                (
                                    link_id,
                                    "corte-costituzionale",
                                    None,
                                    reg_name,
                                    int(str(anno)) if anno is not None and str(anno).isdigit() else None,
                                    str(numero) if numero is not None else None,
                                    "pendente",
                                    norm.get("descrizione"),
                                    _normalize_date(norm.get("data")),
                                    str(norm.get("numero") or "") or None,
                                    str(norm.get("articolo") or "") or None,
                                    str(norm.get("comma") or "") or None,
                                    urn,
                                    in_corpus,
                                    _utc_now(),
                                ),
                            )
                            saved_reg += 1
                            counts["norm_links"] += 1
            db.execute(
                "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
                ("corte-costituzionale", f"impugnate:{reg_name}", "complete", _utc_now(), saved_reg),
            )
            db.commit()

    # 2. Pronunce JSON
    for part in partitions:
        part_url = CORTE_COST_PRONUNCE_ZIPS.get(part)
        if not part_url:
            continue
        if max_items is not None and counts["decisions"] >= max_items:
            break
        zip_bytes = client.download_bytes(part_url)
        saved_part = 0
        for _fname, content in _iter_nested_zip_files(zip_bytes):
            if max_items is not None and counts["decisions"] >= max_items:
                break
            data = _decode_json_bytes(content)
            pronunce = data.get("elenco_pronunce", []) if isinstance(data, dict) else []
            for p in pronunce:
                if max_items is not None and counts["decisions"] >= max_items:
                    break
                anno = str(p.get("anno_pronuncia") or "").strip()
                num = str(p.get("numero_pronuncia") or "").strip()
                tipo = str(p.get("tipologia_pronuncia") or "").strip() or "P"
                if not anno or not num:
                    continue
                decision_id = f"cortecost:{anno}:{tipo}:{num}"
                dispositivo = p.get("dispositivo")
                testo = p.get("testo")
                official_url = (
                    f"https://www.cortecostituzionale.it/actionSchedaPronuncia.do"
                    f"?anno={anno}&numero={num}"
                )
                db.execute(
                    """
                    INSERT OR REPLACE INTO decisions (
                        decision_id, source, court, ecli, year, number, decision_type,
                        decision_date, deposit_date, language, title, epigrafe,
                        dispositivo, text, text_complete, format, official_url,
                        metadata_json, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        decision_id,
                        "corte-costituzionale",
                        "Corte costituzionale",
                        p.get("ecli") or None,
                        int(anno) if anno.isdigit() else None,
                        num,
                        tipo,
                        _normalize_date(p.get("data_decisione")),
                        _normalize_date(p.get("data_deposito")),
                        "it",
                        f"{tipo} {num}/{anno}",
                        p.get("epigrafe") or None,
                        dispositivo or None,
                        testo or None,
                        1 if testo else 0,
                        "json",
                        official_url,
                        json.dumps(
                            {
                                "presidente": p.get("presidente"),
                                "relatore": p.get("relatore_pronuncia"),
                                "redattore": p.get("redattore_pronuncia"),
                            },
                            ensure_ascii=False,
                        ),
                        _utc_now(),
                    ),
                )
                for idx, norm in enumerate(extract_unconstitutional_norms(dispositivo)):
                    urn = norm["normattiva_urn"]
                    in_corpus = 1 if (urn and urn.casefold() in known_urns) else 0
                    db.execute(
                        """
                        INSERT OR REPLACE INTO norm_links (
                            link_id, source, decision_id, pending_register,
                            pending_year, pending_number, impact_status,
                            norm_description, norm_date, norm_number,
                            article, comma, normattiva_urn, normattiva_in_corpus,
                            updated_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        """,
                        (
                            f"cortecost:illegittima:{decision_id}:{idx}",
                            "corte-costituzionale",
                            decision_id,
                            None,
                            None,
                            None,
                            "illegittima",
                            norm["norm_description"],
                            norm["norm_date"],
                            norm["norm_number"],
                            norm["article"],
                            norm["comma"],
                            urn,
                            in_corpus,
                            _utc_now(),
                        ),
                    )
                    counts["norm_links"] += 1
                saved_part += 1
                counts["decisions"] += 1
        db.execute(
            "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
            ("corte-costituzionale", f"pronunce:{part}", "complete", _utc_now(), saved_part),
        )
        db.commit()

    # 3. Massime XML
    if include_massime:
        for part in partitions:
            massime_url = CORTE_COST_MASSIME_ZIPS.get(part)
            if not massime_url:
                continue
            if max_items is not None and counts["massime"] >= max_items:
                break
            zip_bytes = client.download_bytes(massime_url)
            saved_massime = 0
            for _fname, content in _iter_nested_zip_files(zip_bytes):
                if max_items is not None and counts["massime"] >= max_items:
                    break
                for m in parse_corte_cost_massime_xml(content):
                    if max_items is not None and counts["massime"] >= max_items:
                        break
                    db.execute(
                        """
                        INSERT OR REPLACE INTO massime (
                            massima_id, decision_id, year, number, title, text,
                            parametri_json, updated_at
                        ) VALUES (?,?,?,?,?,?,?,?)
                        """,
                        (
                            m["massima_id"],
                            m["decision_id"],
                            m["year"],
                            m["number"],
                            m["title"],
                            m["text"],
                            json.dumps(m["parametri"], ensure_ascii=False),
                            _utc_now(),
                        ),
                    )
                    saved_massime += 1
                    counts["massime"] += 1
            db.execute(
                "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
                ("corte-costituzionale", f"massime:{part}", "complete", _utc_now(), saved_massime),
            )
            db.commit()

    return counts


def _sync_openga(
    db: sqlite3.Connection,
    client: GiurisprudenzaClient,
    *,
    max_items: int | None,
) -> int:
    """Acquire metadata-only administrative court records from OpenGA CKAN (JSON/CSV, never PDF)."""
    packages = client.openga_search_packages(rows=20 if max_items is None else min(20, max_items + 5))
    saved = 0
    for pkg in packages:
        if max_items is not None and saved >= max_items:
            break
        pkg_name = str(pkg.get("name") or "")
        # Prioritize sentenze/ordinanze/decreti packages; skip PDF resources strictly.
        resources = [
            r
            for r in pkg.get("resources", [])
            if str(r.get("format") or "").upper() in {"JSON", "CSV"} and r.get("url")
        ]
        if not resources:
            continue
        # Prefer JSON over CSV for the most recent resource in each package
        resources.sort(key=lambda r: (0 if str(r.get("format")).upper() == "JSON" else 1, str(r.get("name") or "")))
        res = resources[0]
        fmt = str(res.get("format") or "").upper()
        url = str(res["url"])
        try:
            raw = client.download_bytes(url)
        except Exception as exc:
            logger.warning("OpenGA resource %s failed: %s", url, exc)
            continue

        records: list[dict[str, Any]] = []
        if fmt == "JSON":
            parsed = _decode_json_bytes(raw)
            if isinstance(parsed, list):
                records = [r for r in parsed if isinstance(r, dict)]
        elif fmt == "CSV":
            reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig", errors="replace")))
            records = list(reader)

        for idx, rec in enumerate(records):
            if max_items is not None and saved >= max_items:
                break
            prov_num = str(
                rec.get("NUMERO_PROVVEDIMENTO")
                or rec.get("NUMERO_RICORSO")
                or f"row-{idx}"
            )
            year_raw = str(rec.get("ANNO_PUBBLICAZIONE") or "")
            decision_id = f"openga:{pkg_name}:{prov_num}"
            db.execute(
                """
                INSERT OR REPLACE INTO decisions (
                    decision_id, source, court, ecli, year, number, decision_type,
                    decision_date, deposit_date, language, title, epigrafe,
                    dispositivo, text, text_complete, format, official_url,
                    metadata_json, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    decision_id,
                    "openga",
                    str(rec.get("NOME_SEDE") or pkg.get("title") or "Giustizia Amministrativa"),
                    None,
                    int(year_raw) if year_raw.isdigit() else None,
                    prov_num,
                    str(rec.get("TIPO_PROVVEDIMENTO") or rec.get("TIPO_RICORSO") or pkg_name),
                    _normalize_date(rec.get("DATA_PUBBLICAZIONE")),
                    _normalize_date(rec.get("DATA_DEPOSITO_RICORSO")),
                    "it",
                    str(rec.get("OGGETTO_RICORSO") or pkg.get("title") or "")[:500] or None,
                    None,
                    str(rec.get("ESITO_PROVVEDIMENTO") or "") or None,
                    None,
                    0,
                    fmt.lower(),
                    url,
                    json.dumps(rec, ensure_ascii=False),
                    _utc_now(),
                ),
            )
            saved += 1
    db.execute(
        "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
        ("openga", "ckan-metadata", "complete", _utc_now(), saved),
    )
    db.commit()
    return saved


def _sync_hudoc(
    db: sqlite3.Connection,
    client: GiurisprudenzaClient,
    *,
    max_items: int | None,
    respondent: str = "ITA",
    doctype: str | None = "HEJUD",
    language: str | None = None,
) -> int:
    """Acquire CEDU / ECHR decisions for Italy from HUDOC JSON + HTML body."""
    page_size = min(50, max_items) if max_items is not None else 50
    _total, items = client.hudoc_search(
        respondent=respondent, doctype=doctype, language=language, start=0, length=page_size
    )
    saved = 0
    for cols in items:
        if max_items is not None and saved >= max_items:
            break
        itemid = str(cols.get("itemid") or "").strip()
        if not itemid:
            continue
        decision_id = f"hudoc:{itemid}"
        kpdate = _normalize_date(cols.get("kpdate"))
        year = int(kpdate[:4]) if kpdate and kpdate[:4].isdigit() else None
        html_text = client.hudoc_fetch_html_text(itemid)
        official_url = HUDOC_ITEM_URL_TEMPLATE.format(itemid=itemid)
        db.execute(
            """
            INSERT OR REPLACE INTO decisions (
                decision_id, source, court, ecli, year, number, decision_type,
                decision_date, deposit_date, language, title, epigrafe,
                dispositivo, text, text_complete, format, official_url,
                metadata_json, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                decision_id,
                "hudoc",
                "CEDU",
                cols.get("ecli") or None,
                year,
                cols.get("appno") or itemid,
                cols.get("doctype") or None,
                kpdate,
                None,
                (cols.get("languageisocode") or "").lower() or None,
                cols.get("docname") or None,
                None,
                cols.get("conclusion") or None,
                html_text,
                1 if html_text else 0,
                "html" if html_text else "metadata",
                official_url,
                json.dumps(cols, ensure_ascii=False),
                _utc_now(),
            ),
        )
        saved += 1
    db.execute(
        "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
        ("hudoc", f"{respondent}:{doctype or 'all'}", "complete", _utc_now(), saved),
    )
    db.commit()
    return saved


def query_constitutional_impacts(
    destination: Path, *, urn: str | None = None, impact_status: str | None = None
) -> list[dict[str, Any]]:
    """Return Normattiva-linked articles declared unconstitutional or pending before the Court."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return []
    uri = f"file:{db_path.as_posix()}?mode=ro"
    sql = "SELECT * FROM norm_links WHERE normattiva_urn IS NOT NULL"
    params: list[Any] = []
    if urn:
        sql += " AND LOWER(normattiva_urn) = LOWER(?)"
        params.append(urn)
    if impact_status:
        sql += " AND impact_status = ?"
        params.append(impact_status)
    sql += " ORDER BY normattiva_urn, article, impact_status"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(sql, params)]


def archive(
    destination: Path,
    *,
    sources: tuple[str, ...] = DEFAULT_SOURCES,
    corte_partitions: tuple[str, ...] = ("2001_oggi",),
    max_items: int | None = None,
    verify: bool = False,
    normattiva_reference: Path | None = None,
    hudoc_language: str | None = None,
    client: GiurisprudenzaClient | None = None,
) -> dict[str, Any]:
    """Run or resume open case-law acquisition into ``destination/archive.sqlite``."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "SOURCE_CONDITIONS.md").write_text(
        GIURISPRUDENZA_SOURCE_CONDITIONS, encoding="utf-8"
    )

    invalid_sources = [s for s in sources if s not in ALL_SOURCES]
    if invalid_sources:
        raise ValueError(f"unknown giurisprudenza sources: {invalid_sources}")

    known_urns = load_normattiva_urns(normattiva_reference)
    active_client = client or GiurisprudenzaClient()
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")
    errors: list[dict[str, Any]] = []
    acquired: dict[str, Any] = {}

    try:
        if "corte-costituzionale" in sources:
            try:
                acquired["corte-costituzionale"] = _sync_corte_costituzionale(
                    db,
                    active_client,
                    known_urns,
                    max_items=max_items,
                    partitions=corte_partitions,
                )
            except Exception as exc:
                logger.error("Corte Costituzionale sync failed: %s", exc)
                errors.append({"source": "corte-costituzionale", "error": str(exc)})
                db.execute(
                    "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,0,?)",
                    ("corte-costituzionale", "all", "failed", _utc_now(), str(exc)),
                )
                db.commit()

        if "openga" in sources:
            try:
                acquired["openga"] = _sync_openga(db, active_client, max_items=max_items)
            except Exception as exc:
                logger.error("OpenGA sync failed: %s", exc)
                errors.append({"source": "openga", "error": str(exc)})
                db.execute(
                    "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,0,?)",
                    ("openga", "ckan-metadata", "failed", _utc_now(), str(exc)),
                )
                db.commit()

        if "hudoc" in sources:
            try:
                acquired["hudoc"] = _sync_hudoc(
                    db, active_client, max_items=max_items, language=hudoc_language
                )
            except Exception as exc:
                logger.error("HUDOC sync failed: %s", exc)
                errors.append({"source": "hudoc", "error": str(exc)})
                db.execute(
                    "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,0,?)",
                    ("hudoc", "ITA:HEJUD", "failed", _utc_now(), str(exc)),
                )
                db.commit()

        integrity = db.execute("PRAGMA integrity_check").fetchone()[0] if verify else None
        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {
                "sources": list(sources),
                "corte_partitions": list(corte_partitions),
                "max_items": max_items,
            },
            "acquired_this_run": acquired,
            "integrity_check": integrity,
            "errors": errors,
            "sync_state": [
                dict(row)
                for row in db.execute(
                    "SELECT source, partition, status, items_count, error FROM sync_state "
                    "ORDER BY source, partition"
                )
            ],
            "totals": {
                "decisions": db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0],
                "massime": db.execute("SELECT COUNT(*) FROM massime").fetchone()[0],
                "norm_links": db.execute("SELECT COUNT(*) FROM norm_links").fetchone()[0],
                "norm_links_with_urn": db.execute(
                    "SELECT COUNT(*) FROM norm_links WHERE normattiva_urn IS NOT NULL"
                ).fetchone()[0],
            },
        }
        write_json(destination / "archive-status.json", summary)
        return summary
    finally:
        if owns_client:
            active_client.session.close()
        db.close()


def iter_records(destination: Path) -> Iterator[dict[str, Any]]:
    """Yield normalized case-law records from archive.sqlite (ready for Phase 2 Parquet export)."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute("SELECT * FROM decisions ORDER BY source, year, decision_id"):
            yield {
                "record_type": "decision",
                "record_id": row["decision_id"],
                "source": row["source"],
                "court": row["court"],
                "ecli": row["ecli"],
                "year": row["year"],
                "number": row["number"],
                "decision_type": row["decision_type"],
                "decision_date": row["decision_date"],
                "language": row["language"],
                "title": row["title"],
                "dispositivo": row["dispositivo"],
                "text": row["text"],
                "text_complete": bool(row["text_complete"]),
                "format": row["format"],
                "official_url": row["official_url"],
            }

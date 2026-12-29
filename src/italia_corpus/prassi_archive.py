"""Resumable archive of Italian administrative guidance and independent authorities.

Verified official structured endpoints and live probe findings:

Fascia 1 (API / structured open data):
- AGCM Open Data (``agcm-opendata``): ``opendata.agcm.it`` does not resolve in DNS;
  the official portal is ``https://dati.agcm.it/`` (CKAN 2.9.9, CC BY 4.0).
  Because ``https://dati.agcm.it/robots.txt`` sets ``Disallow: /api/`` and
  ``Crawl-Delay: 10``, this connector never calls ``/api/`` and instead ingests
  the official DCAT-AP_IT RDF catalog (``https://dati.agcm.it/catalog.rdf``) plus
  the public news/decisions feed (``https://www.agcm.it/rss/atom-feed``).
- Banca d'Italia BDS Open Data (``bancaditalia-bds``): official DCAT-AP_IT catalog
  (``https://www.bancaditalia.it/footer/open-data/Open_Data_BdI.rdf``, CC BY 4.0)
  indexing statistical cubes and direct A2A export URLs
  (``https://a2a.bancaditalia.it/infostat/dataservices/export/...``).
- Banca d'Italia Provvedimenti Sanzionatori (``bancaditalia-provvedimenti``):
  official HTML index
  (``https://www.bancaditalia.it/compiti/vigilanza/provvedimenti-sanzionatori/index.html``)
  permitted by ``robots.txt``. Saves structured metadata + official PDF URL
  (``format="pdf"``, ``text_complete=False``); PDFs are never downloaded or parsed.
- ANAC (``dati.anticorruzione.it``): BLOCKED by Volterra/F5 WAF (``Server: volt-adc``,
  "Request Rejected" even on ``/robots.txt`` and CKAN API). Not bypassed.
- MEF / Dipartimento delle Finanze (``def.finanze.it``, ``www.finanze.gov.it``):
  ``www.finanze.gov.it`` is BLOCKED by AkamaiGHost WAF (HTTP 403 even on ``/robots.txt``);
  ``def.finanze.it/robots.txt`` returns HTTP 403 and the legacy JSP portal exposes no
  public REST/JSON/RSS open-data feed. Not bypassed.

Fascia 2 (lightweight HTML metadata connectors where clean, structured and permitted):
- ARERA (``arera-atti``): ``https://www.arera.it/atti-e-provvedimenti`` (``robots.txt``
  allows ``/``). Extracts act metadata + official detail/PDF links (no PDF parsing).
- AGCOM (``agcom-provvedimenti``): ``https://www.agcom.it/provvedimenti`` (``robots.txt``
  allows public pages). Extracts resolution/communication metadata + official URLs.
- Conferenza Stato-Regioni (``statoregioni-sedute``):
  ``https://www.statoregioni.it/it/conferenza-stato-regioni/sedute-2025/`` (``robots.txt``
  allows ``/``). Extracts session metadata + official URLs.
- Excluded Fascia 2 portals (documented, not bypassed):
  - Agenzia delle Entrate (``www.agenziaentrate.gov.it``): HTTP 403 AkamaiGHost WAF on
    ``/robots.txt``; PDF-heavy portal.
  - Garante Privacy (``www.garanteprivacy.it``): HTTP 403 WAF on provvedimenti listing
    and RSS feed.
  - CONSOB (``www.consob.it``): ``Crawl-delay: 3``, Liferay dynamic portlet, PDF-only.
  - IVASS (``www.ivass.it``): static nested HTML indices linking to PDFs, no open API/feed.
  - INPS / INAIL: INPS atti page is a JS-rendered AEM shell without public API; INAIL
    resets connections (``ConnectionResetError 104``) on ``/robots.txt``.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime, timezone
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .dataset import write_json
from .source_conditions import SOURCE_CONDITIONS_TEXT

logger = logging.getLogger(__name__)

AGCM_CATALOG_RDF_URL = "https://dati.agcm.it/catalog.rdf"
AGCM_RSS_FEED_URL = "https://www.agcm.it/rss/atom-feed"
BDI_CATALOG_RDF_URL = "https://www.bancaditalia.it/footer/open-data/Open_Data_BdI.rdf"
BDI_PROVVEDIMENTI_URL = (
    "https://www.bancaditalia.it/compiti/vigilanza/provvedimenti-sanzionatori/index.html"
)
ARERA_ATTI_URL = "https://www.arera.it/atti-e-provvedimenti"
AGCOM_PROVVEDIMENTI_URL = "https://www.agcom.it/provvedimenti"
STATOREGIONI_SEDUTE_URL = "https://www.statoregioni.it/it/conferenza-stato-regioni/sedute-2025/"

ALL_SOURCES = (
    "agcm-opendata",
    "agcm-rss",
    "bancaditalia-bds",
    "bancaditalia-provvedimenti",
    "arera-atti",
    "agcom-provvedimenti",
    "statoregioni-sedute",
)
DEFAULT_SOURCES = ALL_SOURCES
DEFAULT_TIMEOUT = 30.0
DEFAULT_REQUEST_INTERVAL = 0.25

_NS_DCAT = "http://www.w3.org/ns/dcat#"
_NS_DCATAPIT = "http://dati.gov.it/onto/dcatapit#"
_NS_DCT = "http://purl.org/dc/terms/"
_NS_RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
_NS_FOAF = "http://xmlns.com/foaf/0.1/"

_ITALIAN_MONTHS: dict[str, str] = {
    "gen": "01",
    "gennaio": "01",
    "feb": "02",
    "febbraio": "02",
    "mar": "03",
    "marzo": "03",
    "apr": "04",
    "aprile": "04",
    "mag": "05",
    "maggio": "05",
    "giu": "06",
    "giugno": "06",
    "lug": "07",
    "luglio": "07",
    "ago": "08",
    "agosto": "08",
    "set": "09",
    "settembre": "09",
    "ott": "10",
    "ottobre": "10",
    "nov": "11",
    "novembre": "11",
    "dic": "12",
    "dicembre": "12",
}
_ISO_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
_DD_MM_YYYY_RE = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4})")
_IT_TEXT_DATE_RE = re.compile(
    r"(\d{1,2})\s+(gen(?:naio)?|feb(?:braio)?|mar(?:zo)?|apr(?:ile)?|mag(?:gio)?|"
    r"giu(?:gno)?|lug(?:lio)?|ago(?:sto)?|set(?:tembre)?|ott(?:obre)?|nov(?:embre)?|"
    r"dic(?:embre)?)\s+(\d{4})",
    re.IGNORECASE,
)
_PROV_NUM_RE = re.compile(r"provvedimento\s+n\.?\s*(\d+)", re.IGNORECASE)

PRASSI_SOURCE_CONDITIONS = (
    SOURCE_CONDITIONS_TEXT.rstrip()
    + "\n\n## Prassi amministrativa e Autorità indipendenti\n\n"
    "- AGCM — Open Data (catalogo DCAT-AP_IT): https://dati.agcm.it/catalog.rdf "
    "(CC BY 4.0; rispetta robots.txt Disallow: /api/)\n"
    "- AGCM — Feed RSS: https://www.agcm.it/rss/atom-feed (attribuzione alla fonte)\n"
    "- Banca d'Italia — Open Data BDS (catalogo DCAT-AP_IT + export A2A): "
    "https://www.bancaditalia.it/footer/open-data/Open_Data_BdI.rdf (CC BY 4.0)\n"
    "- Banca d'Italia — Provvedimenti sanzionatori: "
    "https://www.bancaditalia.it/compiti/vigilanza/provvedimenti-sanzionatori/index.html "
    "(solo metadati e link PDF ufficiale, nessun download/parsing PDF)\n"
    "- ARERA — Atti e provvedimenti: https://www.arera.it/atti-e-provvedimenti "
    "(solo metadati e link ufficiale, nessun parsing PDF)\n"
    "- AGCOM — Provvedimenti: https://www.agcom.it/provvedimenti "
    "(solo metadati e link ufficiale, nessun parsing PDF)\n"
    "- Conferenza Stato-Regioni: https://www.statoregioni.it/ "
    "(solo metadati sedute/atti e link ufficiale, nessun parsing PDF)\n"
    "- Fonti escluse per blocchi tecnici/WAF o assenza di feed strutturati:\n"
    "  - ANAC (dati.anticorruzione.it): bloccato da WAF volt-adc (Request Rejected).\n"
    "  - MEF/DEF (finanze.gov.it / def.finanze.it): Akamai 403 / robots.txt 403, JSP legacy.\n"
    "  - Agenzia delle Entrate (agenziaentrate.gov.it): Akamai 403 su robots.txt.\n"
    "  - Garante Privacy (garanteprivacy.it): HTTP 403 WAF su elenco provvedimenti e RSS.\n"
    "  - CONSOB / IVASS / INPS / INAIL: solo PDF o portlet JS/connessione resettata.\n"
)


class _TextStripper(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self._parts.append(data)

    def get_text(self) -> str:
        return " ".join("".join(self._parts).split())


def _strip_html(raw: str) -> str:
    parser = _TextStripper()
    parser.feed(raw)
    return parser.get_text()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_date(value: str | None) -> str | None:
    if not value:
        return None
    raw = str(value).strip()
    if match := _ISO_DATE_RE.search(raw):
        return match.group(1)
    if match := _DD_MM_YYYY_RE.search(raw):
        day, month, year = match.groups()
        return f"{year}-{int(month):02d}-{int(day):02d}"
    if match := _IT_TEXT_DATE_RE.search(raw):
        day, month_name, year = match.groups()
        month_num = _ITALIAN_MONTHS.get(month_name.lower())
        if month_num:
            return f"{year}-{month_num}-{int(day):02d}"
    return None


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
    session.headers.update({"User-Agent": "italia-corpus-prassi/1.0"})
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

        CREATE TABLE IF NOT EXISTS records (
            record_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            authority TEXT NOT NULL,
            record_type TEXT NOT NULL,
            identifier TEXT,
            title TEXT,
            description TEXT,
            published_date TEXT,
            license TEXT,
            format TEXT NOT NULL,
            text TEXT,
            text_complete INTEGER NOT NULL DEFAULT 0,
            official_url TEXT,
            download_urls_json TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_prassi_source ON records (source, published_date);
        CREATE INDEX IF NOT EXISTS idx_prassi_authority ON records (authority);
        """
    )
    db.commit()
    return db


class PrassiClient:
    """Thin HTTP client for prassi & independent authority sources (injectable for tests)."""

    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
    ) -> None:
        self.session = session or _build_session()
        self.timeout = timeout
        self.request_interval = request_interval
        self._last_request = 0.0

    def _pace(self) -> None:
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.request_interval:
            time.sleep(self.request_interval - elapsed)
        self._last_request = time.monotonic()

    def fetch_bytes(self, url: str) -> bytes:
        self._pace()
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.content

    def fetch_text(self, url: str) -> str:
        self._pace()
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.text


def _rdf_resource_attr(elem: ET.Element | None) -> str | None:
    if elem is None:
        return None
    val = elem.attrib.get(f"{{{_NS_RDF}}}resource") or elem.attrib.get(f"{{{_NS_RDF}}}about")
    if val:
        return val.strip()
    if elem.text and elem.text.strip():
        return elem.text.strip()
    for child in elem:
        nested = child.attrib.get(f"{{{_NS_RDF}}}about") or child.attrib.get(
            f"{{{_NS_RDF}}}resource"
        )
        if nested:
            return nested.strip()
    return None


def _pick_it_text(parent: ET.Element, tag: str) -> str | None:
    fallback: str | None = None
    for child in parent.findall(tag):
        txt = (child.text or "").strip()
        if not txt:
            continue
        lang = child.attrib.get("{http://www.w3.org/XML/1998/namespace}lang", "").lower()
        if lang == "it":
            return txt
        if fallback is None:
            fallback = txt
    return fallback


def parse_dcat_catalog(
    xml_bytes: bytes,
    *,
    source: str,
    authority: str,
    default_license: str | None = None,
) -> list[dict[str, Any]]:
    """Parse DCAT / DCAT-AP_IT RDF/XML catalog into normalized dataset records."""
    root = ET.fromstring(xml_bytes)

    # Index standalone distributions by rdf:about / rdf:nodeID for linking.
    dist_index: dict[str, dict[str, Any]] = {}
    for elem in root.iter():
        if elem.tag not in (f"{{{_NS_DCAT}}}Distribution", f"{{{_NS_DCATAPIT}}}Distribution"):
            continue
        key = elem.attrib.get(f"{{{_NS_RDF}}}about") or elem.attrib.get(f"{{{_NS_RDF}}}nodeID")
        dist_info = _extract_distribution(elem)
        if key:
            dist_index[key] = dist_info

    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for elem in root.iter():
        if elem.tag not in (f"{{{_NS_DCAT}}}Dataset", f"{{{_NS_DCATAPIT}}}Dataset"):
            continue
        about = elem.attrib.get(f"{{{_NS_RDF}}}about") or ""
        identifier = _pick_it_text(elem, f"{{{_NS_DCT}}}identifier") or about
        title = _pick_it_text(elem, f"{{{_NS_DCT}}}title")
        if not identifier and not title:
            continue
        record_id = f"{source}:{identifier or title}"
        if record_id in seen_ids:
            continue
        seen_ids.add(record_id)

        description = _pick_it_text(elem, f"{{{_NS_DCT}}}description")
        modified = _normalize_date(_pick_it_text(elem, f"{{{_NS_DCT}}}modified"))
        issued = _normalize_date(_pick_it_text(elem, f"{{{_NS_DCT}}}issued"))
        landing = _rdf_resource_attr(elem.find(f"{{{_NS_DCAT}}}landingPage"))
        frequency = _rdf_resource_attr(elem.find(f"{{{_NS_DCT}}}accrualPeriodicity"))
        themes = [
            ref
            for t in elem.findall(f"{{{_NS_DCAT}}}theme")
            if (ref := _rdf_resource_attr(t)) is not None
        ]

        distributions: list[dict[str, Any]] = []
        license_uri = _rdf_resource_attr(elem.find(f"{{{_NS_DCT}}}license"))
        for d_rel in elem.findall(f"{{{_NS_DCAT}}}distribution"):
            ref = d_rel.attrib.get(f"{{{_NS_RDF}}}resource") or d_rel.attrib.get(
                f"{{{_NS_RDF}}}nodeID"
            )
            if ref and ref in dist_index:
                distributions.append(dist_index[ref])
            else:
                for nested in d_rel:
                    if nested.tag in (
                        f"{{{_NS_DCAT}}}Distribution",
                        f"{{{_NS_DCATAPIT}}}Distribution",
                    ):
                        distributions.append(_extract_distribution(nested))
        if not license_uri:
            for d in distributions:
                if d.get("license"):
                    license_uri = str(d["license"])
                    break
        license_uri = license_uri or default_license

        download_urls = [
            u
            for d in distributions
            for u in (d.get("download_url"), d.get("access_url"))
            if isinstance(u, str) and u
        ]
        # Deduplicate while preserving order
        download_urls = list(dict.fromkeys(download_urls))
        official_url = landing or (about if about.startswith("http") else None) or (
            download_urls[0] if download_urls else None
        )
        records.append(
            {
                "record_id": record_id,
                "source": source,
                "authority": authority,
                "record_type": "dataset",
                "identifier": identifier or None,
                "title": title,
                "description": description,
                "published_date": modified or issued,
                "license": license_uri,
                "format": "dcat-rdf",
                "text": description,
                "text_complete": True,
                "official_url": official_url,
                "download_urls": download_urls,
                "metadata": {
                    "about": about or None,
                    "issued": issued,
                    "modified": modified,
                    "frequency": frequency,
                    "themes": themes,
                    "distributions": distributions,
                },
            }
        )
    return records


def _extract_distribution(elem: ET.Element) -> dict[str, Any]:
    return {
        "title": _pick_it_text(elem, f"{{{_NS_DCT}}}title"),
        "format": _rdf_resource_attr(elem.find(f"{{{_NS_DCT}}}format")),
        "media_type": _pick_it_text(elem, f"{{{_NS_DCAT}}}mediaType"),
        "download_url": _rdf_resource_attr(elem.find(f"{{{_NS_DCAT}}}downloadURL")),
        "access_url": _rdf_resource_attr(elem.find(f"{{{_NS_DCAT}}}accessURL")),
        "license": _rdf_resource_attr(elem.find(f"{{{_NS_DCT}}}license")),
    }


def parse_agcm_rss(xml_bytes: bytes) -> list[dict[str, Any]]:
    """Parse AGCM public RSS/Atom feed into normalized announcement/decision metadata."""
    root = ET.fromstring(xml_bytes)
    records: list[dict[str, Any]] = []
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        guid = (item.findtext("guid") or link or title).strip()
        if not guid:
            continue
        desc = _strip_html(item.findtext("description") or "")
        pub_raw = (item.findtext("pubDate") or "").strip()
        pub_date = _normalize_date(pub_raw)
        if not pub_date and pub_raw:
            try:
                from email.utils import parsedate_to_datetime

                pub_date = parsedate_to_datetime(pub_raw).date().isoformat()
            except (TypeError, ValueError):
                pub_date = None
        is_pdf = link.lower().endswith(".pdf")
        records.append(
            {
                "record_id": f"agcm-rss:{guid}",
                "source": "agcm-rss",
                "authority": "AGCM",
                "record_type": "rss-item",
                "identifier": guid,
                "title": title or None,
                "description": desc or None,
                "published_date": pub_date,
                "license": "https://creativecommons.org/licenses/by/4.0/",
                "format": "pdf" if is_pdf else "html",
                "text": None if is_pdf else (desc or None),
                "text_complete": False,
                "official_url": link or None,
                "download_urls": [link] if link else [],
                "metadata": {"pub_date_raw": pub_raw or None},
            }
        )
    return records


def parse_bdi_provvedimenti_html(
    html: str, *, base_url: str = BDI_PROVVEDIMENTI_URL
) -> list[dict[str, Any]]:
    """Parse Banca d'Italia provvedimenti sanzionatori HTML index (metadata + PDF links)."""
    records: list[dict[str, Any]] = []
    pattern = re.compile(
        r"<li[^>]*>(?P<body>.*?)</li>",
        re.IGNORECASE | re.DOTALL,
    )
    link_re = re.compile(
        r'<a[^>]+class="[^"]*bdi-result-title[^"]*"[^>]+href="([^"]+)"[^>]*>(.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )
    date_re = re.compile(
        r'<div[^>]+class="[^"]*bdi-result-date[^"]*"[^>]*>(?:<div[^>]*>.*?</div>)?(.*?)</div>',
        re.IGNORECASE | re.DOTALL,
    )
    cat_re = re.compile(
        r'<div[^>]+class="[^"]*bdi-result-category[^"]*"[^>]*>(.*?)</div>',
        re.IGNORECASE | re.DOTALL,
    )
    seen: set[str] = set()
    for match in pattern.finditer(html):
        body = match.group("body")
        link_m = link_re.search(body)
        if not link_m:
            continue
        href = " ".join(unescape(link_m.group(1)).split())
        title = _strip_html(link_m.group(2))
        full_url = urljoin(base_url, href)
        if full_url in seen:
            continue
        seen.add(full_url)
        date_m = date_re.search(body)
        pub_date = _normalize_date(_strip_html(date_m.group(1))) if date_m else None
        act_date = _normalize_date(title)
        cat_m = cat_re.search(body)
        category_info = _strip_html(cat_m.group(1)) if cat_m else None
        num_m = _PROV_NUM_RE.search(title)
        prov_num = num_m.group(1) if num_m else None
        records.append(
            {
                "record_id": f"bancaditalia-provvedimenti:{href.rsplit('/', 1)[-1]}",
                "source": "bancaditalia-provvedimenti",
                "authority": "Banca d'Italia",
                "record_type": "provvedimento-sanzionatorio",
                "identifier": prov_num or href.rsplit("/", 1)[-1],
                "title": title or None,
                "description": category_info,
                "published_date": pub_date or act_date,
                "license": "Banca d'Italia — riproduzione non autentica con citazione della fonte",
                "format": "pdf",
                "text": None,
                "text_complete": False,
                "official_url": full_url,
                "download_urls": [full_url],
                "metadata": {
                    "act_date": act_date,
                    "publication_date": pub_date,
                    "category_info": category_info,
                },
            }
        )
    return records


def parse_arera_atti_html(
    html: str, *, base_url: str = ARERA_ATTI_URL
) -> list[dict[str, Any]]:
    """Parse ARERA atti-e-provvedimenti listing HTML (metadata + official detail links)."""
    records: list[dict[str, Any]] = []
    anchor_re = re.compile(
        r'<a[^>]+href="(/atti-e-provvedimenti/dettaglio/[^"]+)"[^>]*>(.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )
    seen: set[str] = set()
    for match in anchor_re.finditer(html):
        rel = unescape(match.group(1)).strip()
        if rel in seen:
            continue
        seen.add(rel)
        text_block = _strip_html(match.group(2))
        slug = rel.rsplit("/", 1)[-1]
        full_url = urljoin(base_url, rel)
        pub_date = _normalize_date(text_block)
        records.append(
            {
                "record_id": f"arera-atti:{slug}",
                "source": "arera-atti",
                "authority": "ARERA",
                "record_type": "provvedimento",
                "identifier": slug,
                "title": text_block[:300] if text_block else slug,
                "description": text_block or None,
                "published_date": pub_date,
                "license": "ARERA — riproduzione informativa non ufficiale",
                "format": "pdf",
                "text": None,
                "text_complete": False,
                "official_url": full_url,
                "download_urls": [full_url],
                "metadata": {"slug": slug},
            }
        )
    return records


def parse_agcom_provvedimenti_html(
    html: str, *, base_url: str = AGCOM_PROVVEDIMENTI_URL
) -> list[dict[str, Any]]:
    """Parse AGCOM provvedimenti card listing HTML (metadata + official detail links)."""
    records: list[dict[str, Any]] = []
    card_re = re.compile(
        r'<div[^>]+class="[^"]*card-body[^"]*"[^>]*>(?P<body>.*?)</div>\s*</div>',
        re.IGNORECASE | re.DOTALL,
    )
    cat_re = re.compile(r'<span[^>]+class="[^"]*category[^"]*"[^>]*>(.*?)</span>', re.I | re.S)
    date_re = re.compile(r'<span[^>]+class="[^"]*data[^"]*"[^>]*>(.*?)</span>', re.I | re.S)
    title_re = re.compile(
        r'<h3[^>]+class="[^"]*card-title[^"]*"[^>]*>.*?<a[^>]+href="(/provvedimenti/[^"]+)"[^>]*>(.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )
    sub_re = re.compile(r'<p[^>]+class="[^"]*card-subtitle[^"]*"[^>]*>(.*?)</p>', re.I | re.S)

    seen: set[str] = set()
    for match in card_re.finditer(html):
        body = match.group("body")
        tm = title_re.search(body)
        if not tm:
            continue
        rel = unescape(tm.group(1)).strip()
        if rel in seen:
            continue
        seen.add(rel)
        title = _strip_html(tm.group(2))
        cat_m = cat_re.search(body)
        date_m = date_re.search(body)
        sub_m = sub_re.search(body)
        category = _strip_html(cat_m.group(1)) if cat_m else None
        pub_date = _normalize_date(_strip_html(date_m.group(1))) if date_m else None
        subtitle = _strip_html(sub_m.group(1)) if sub_m else None
        slug = rel.rsplit("/", 1)[-1]
        full_url = urljoin(base_url, rel)
        records.append(
            {
                "record_id": f"agcom-provvedimenti:{slug}",
                "source": "agcom-provvedimenti",
                "authority": "AGCOM",
                "record_type": (category or "provvedimento").lower(),
                "identifier": slug,
                "title": title or slug,
                "description": subtitle,
                "published_date": pub_date,
                "license": "AGCOM — riproduzione informativa non ufficiale",
                "format": "pdf",
                "text": None,
                "text_complete": False,
                "official_url": full_url,
                "download_urls": [full_url],
                "metadata": {"category": category, "slug": slug},
            }
        )
    return records


def parse_statoregioni_sedute_html(
    html: str, *, base_url: str = STATOREGIONI_SEDUTE_URL
) -> list[dict[str, Any]]:
    """Parse Conferenza Stato-Regioni sedute listing HTML (metadata + official session URLs)."""
    records: list[dict[str, Any]] = []
    link_re = re.compile(
        r'<a[^>]+href="(/it/conferenza-[^"]+/sedute-\d{4}/seduta-del-[^"]+)"[^>]*>(.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )
    seen: set[str] = set()
    for match in link_re.finditer(html):
        rel = unescape(match.group(1)).strip()
        if rel in seen:
            continue
        seen.add(rel)
        label = _strip_html(match.group(2))
        full_url = urljoin(base_url, rel)
        parts = [p for p in rel.strip("/").split("/") if p]
        conf_type = parts[1] if len(parts) > 1 else "conferenza-stato-regioni"
        slug = "/".join(parts[1:])
        pub_date = _normalize_date(label) or _normalize_date(slug.replace("-", " "))
        records.append(
            {
                "record_id": f"statoregioni-sedute:{slug}",
                "source": "statoregioni-sedute",
                "authority": "Conferenza Stato-Regioni",
                "record_type": "seduta-atti",
                "identifier": slug,
                "title": label or slug,
                "description": f"{conf_type}: {label}" if label else conf_type,
                "published_date": pub_date,
                "license": "Presidenza del Consiglio dei Ministri — Conferenza Stato-Regioni",
                "format": "pdf",
                "text": None,
                "text_complete": False,
                "official_url": full_url,
                "download_urls": [full_url],
                "metadata": {"conference": conf_type, "path": rel},
            }
        )
    return records


def _upsert_records(
    db: sqlite3.Connection,
    records: list[dict[str, Any]],
    *,
    source: str,
    partition: str,
    max_items: int | None = None,
) -> int:
    selected = records[:max_items] if max_items is not None else records
    now = _utc_now()
    for rec in selected:
        db.execute(
            """
            INSERT OR REPLACE INTO records (
                record_id, source, authority, record_type, identifier, title, description,
                published_date, license, format, text, text_complete, official_url,
                download_urls_json, metadata_json, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                rec["record_id"],
                rec["source"],
                rec["authority"],
                rec["record_type"],
                rec.get("identifier"),
                rec.get("title"),
                rec.get("description"),
                rec.get("published_date"),
                rec.get("license"),
                rec["format"],
                rec.get("text"),
                1 if rec.get("text_complete") else 0,
                rec.get("official_url"),
                json.dumps(rec.get("download_urls") or [], ensure_ascii=False),
                json.dumps(rec.get("metadata") or {}, ensure_ascii=False),
                now,
            ),
        )
    db.execute(
        "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,NULL)",
        (source, partition, "complete", now, len(selected)),
    )
    db.commit()
    return len(selected)


def verify_archive(destination: Path) -> dict[str, Any]:
    """Run SQLite integrity check and summarize record counts by source."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return {"ok": False, "integrity_check": "missing", "counts": {}}
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        counts = {
            row[0]: row[1]
            for row in db.execute(
                "SELECT source, COUNT(*) FROM records GROUP BY source ORDER BY source"
            )
        }
    return {"ok": integrity == "ok", "integrity_check": integrity, "counts": counts}


def archive(
    destination: Path,
    *,
    sources: tuple[str, ...] = DEFAULT_SOURCES,
    max_items: int | None = None,
    verify: bool = False,
    client: PrassiClient | None = None,
) -> dict[str, Any]:
    """Run or resume prassi & independent authority acquisition into ``destination/archive.sqlite``."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "SOURCE_CONDITIONS.md").write_text(
        PRASSI_SOURCE_CONDITIONS, encoding="utf-8"
    )

    invalid = [s for s in sources if s not in ALL_SOURCES]
    if invalid:
        raise ValueError(f"unknown prassi sources: {invalid}")

    active_client = client or PrassiClient()
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")
    acquired: dict[str, int] = {}
    errors: list[dict[str, Any]] = []

    fetchers: dict[str, tuple[str, Any]] = {
        "agcm-opendata": (
            "catalog-rdf",
            lambda: parse_dcat_catalog(
                active_client.fetch_bytes(AGCM_CATALOG_RDF_URL),
                source="agcm-opendata",
                authority="AGCM",
                default_license="https://creativecommons.org/licenses/by/4.0/",
            ),
        ),
        "agcm-rss": (
            "atom-feed",
            lambda: parse_agcm_rss(active_client.fetch_bytes(AGCM_RSS_FEED_URL)),
        ),
        "bancaditalia-bds": (
            "catalog-rdf",
            lambda: parse_dcat_catalog(
                active_client.fetch_bytes(BDI_CATALOG_RDF_URL),
                source="bancaditalia-bds",
                authority="Banca d'Italia",
                default_license="https://creativecommons.org/licenses/by/4.0/",
            ),
        ),
        "bancaditalia-provvedimenti": (
            "provvedimenti-html",
            lambda: parse_bdi_provvedimenti_html(
                active_client.fetch_text(BDI_PROVVEDIMENTI_URL)
            ),
        ),
        "arera-atti": (
            "atti-html",
            lambda: parse_arera_atti_html(active_client.fetch_text(ARERA_ATTI_URL)),
        ),
        "agcom-provvedimenti": (
            "provvedimenti-html",
            lambda: parse_agcom_provvedimenti_html(
                active_client.fetch_text(AGCOM_PROVVEDIMENTI_URL)
            ),
        ),
        "statoregioni-sedute": (
            "sedute-2025",
            lambda: parse_statoregioni_sedute_html(
                active_client.fetch_text(STATOREGIONI_SEDUTE_URL)
            ),
        ),
    }

    try:
        for src in sources:
            partition, fn = fetchers[src]
            try:
                recs = fn()
                acquired[src] = _upsert_records(
                    db, recs, source=src, partition=partition, max_items=max_items
                )
            except Exception as exc:
                logger.error("Prassi source %s failed: %s", src, exc)
                errors.append({"source": src, "error": str(exc)})
                db.execute(
                    "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,0,?)",
                    (src, partition, "failed", _utc_now(), str(exc)),
                )
                db.commit()

        verification = verify_archive(destination) if verify else None
        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {"sources": list(sources), "max_items": max_items},
            "acquired_this_run": acquired,
            "verification": verification,
            "errors": errors,
            "sync_state": [
                dict(row)
                for row in db.execute(
                    "SELECT source, partition, status, items_count, error FROM sync_state "
                    "ORDER BY source, partition"
                )
            ],
            "totals": {
                "records": db.execute("SELECT COUNT(*) FROM records").fetchone()[0],
                "by_source": {
                    row[0]: row[1]
                    for row in db.execute(
                        "SELECT source, COUNT(*) FROM records GROUP BY source ORDER BY source"
                    )
                },
            },
        }
        write_json(destination / "archive-status.json", summary)
        return summary
    finally:
        if owns_client:
            active_client.session.close()
        db.close()


def iter_records(destination: Path) -> Iterator[dict[str, Any]]:
    """Yield normalized prassi & authority records from archive.sqlite."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute("SELECT * FROM records ORDER BY source, published_date, record_id"):
            yield {
                "record_id": row["record_id"],
                "source": row["source"],
                "authority": row["authority"],
                "record_type": row["record_type"],
                "identifier": row["identifier"],
                "title": row["title"],
                "description": row["description"],
                "published_date": row["published_date"],
                "license": row["license"],
                "format": row["format"],
                "text": row["text"],
                "text_complete": bool(row["text_complete"]),
                "official_url": row["official_url"],
                "download_urls": json.loads(row["download_urls_json"] or "[]"),
                "metadata": json.loads(row["metadata_json"] or "{}"),
            }

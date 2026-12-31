"""Resumable archive of Italian administrative guidance and independent authorities.

Only structured catalogs, source documents and public listing metadata are fetched.
Publication conditions and endpoints are listed in PRASSI_SOURCE_CONDITIONS.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime, timezone
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import requests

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
STATOREGIONI_SEDUTE_URL = "https://www.statoregioni.it/it/conferenza-stato-regioni/"
UNIFICATA_URL = "https://www.statoregioni.it/it/conferenza-unificata/"
CITTA_URL = "https://www.conferenzastatocitta.gov.it/home/sedute-e-atti/sedute/"
CITTA_ARCHIVE = CITTA_URL + "archivio-sedute-per-governi/"
AGID_URL = "https://www.agid.gov.it/it/linee-guida"
DOCS_URL = "https://docs.italia.it/AgID/documenti-in-consultazione/"
DEVELOPERS_URL = "https://developers.italia.it/it/guide/"

ALL_SOURCES = (
    "agcm-opendata",
    "agcm-rss",
    "bancaditalia-bds",
    "bancaditalia-provvedimenti",
    "arera-atti",
    "agcom-provvedimenti",
    "statoregioni-sedute",
    "agid-linee-guida",
    "docs-italia-agid",
    "developers-italia-guide",
    "italia-regole-tecniche",
)
DEFAULT_SOURCES = ALL_SOURCES
DEFAULT_TIMEOUT = 30.0
DEFAULT_REQUEST_INTERVAL = 1.0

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
_DD_MM_YYYY_RE = re.compile(r"(\d{1,2})\s*/\s*(\d{1,2})\s*/\s*(\d{4})")
_IT_TEXT_DATE_RE = re.compile(
    r"(\d{1,2})\s*(gen(?:naio)?|feb(?:braio)?|mar(?:zo)?|apr(?:ile)?|mag(?:gio)?|"
    r"giu(?:gno)?|lug(?:lio)?|ago(?:sto)?|set(?:tembre)?|ott(?:obre)?|nov(?:embre)?|"
    r"dic(?:embre)?)\s+(\d{4})",
    re.IGNORECASE,
)
_PROV_NUM_RE = re.compile(r"provvedimento\s+n\.?\s*(\d+)", re.IGNORECASE)

PRASSI_SOURCE_CONDITIONS = (
    SOURCE_CONDITIONS_TEXT.rstrip() + "\n\n## Prassi amministrativa e Autorità indipendenti\n\n"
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
    "- Conferenza Unificata e Stato-Città (https://www.conferenzastatocitta.gov.it/): "
    "metadati delle sedute, CC BY 3.0 come per Stato-Regioni, salvo diversa indicazione.\n"
    f"- AgID {AGID_URL} e Docs Italia {DOCS_URL}: metadati CC BY 4.0 salvo eccezioni. "
    "Le bozze in consultazione non sono testi definitivi.\n"
    f"- Developers Italia {DEVELOPERS_URL}: metadati delle guide, CC BY-SA 4.0.\n"
    "- https://github.com/italia/: CAD, SPID/CIE e pagoPA, sorgenti RST e Markdown "
    "CC0 1.0, anche storici. Verificare sempre la versione vigente.\n"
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
    if "cursor" not in {row[1] for row in db.execute("PRAGMA table_info(sync_state)")}:
        db.execute("ALTER TABLE sync_state ADD COLUMN cursor TEXT")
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
        self._last_request: dict[str, float] = {}
        self._robots: dict[str, RobotFileParser] = {}

    def _get(self, url: str, delay: float) -> requests.Response:
        host = urlsplit(url).netloc
        if host in self._last_request:
            wait = self._last_request[host] + max(delay, self.request_interval) - time.monotonic()
            if wait > 0:
                time.sleep(wait)
        self._last_request[host] = time.monotonic()
        return self.session.get(url, timeout=self.timeout, allow_redirects=False, stream=True)

    def _fetch(self, url: str) -> bytes:
        parts = urlsplit(url)
        if parts.scheme != "https" or ".pdf" in parts.path.lower():
            raise ValueError(f"Unsupported URL: {url}")
        host = parts.netloc
        if host not in self._robots:
            robots_url = f"https://{host}/robots.txt"
            policy = RobotFileParser()
            for _ in range(5):
                with self._get(robots_url, 1) as response:
                    if response.is_redirect:
                        target = urljoin(robots_url, response.headers["Location"])
                        if not target.startswith(f"https://{host}/") or not target.endswith(
                            "/robots.txt"
                        ):
                            raise ValueError(f"Unexpected robots redirect: {target}")
                        robots_url = target
                        continue
                    if response.status_code == 404:
                        policy.parse([])
                    else:
                        response.raise_for_status()
                        if response.text.lstrip().startswith("<"):
                            raise ValueError(f"Invalid robots response: {robots_url}")
                        policy.parse(response.text.splitlines())
                    self._robots[host] = policy
                    break
            else:
                raise ValueError(f"Too many robots redirects: {host}")
        policy = self._robots[host]
        if not policy.can_fetch("italia-corpus-prassi", url):
            raise PermissionError(f"robots.txt disallows {url}")
        with self._get(url, float(policy.crawl_delay("italia-corpus-prassi") or 0)) as response:
            response.raise_for_status()
            if (
                response.status_code != 200
                or "pdf" in response.headers.get("Content-Type", "").lower()
            ):
                raise ValueError(f"Unexpected response for {url}")
            return response.content

    def technical_tree(self, repo: str) -> tuple[str, list[tuple[str, str]]]:
        if repo not in _REPOSITORIES:
            raise ValueError(f"Unknown technical repository: {repo}")
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(
                ["git", "clone", "--quiet", "--bare", "--depth=1", "--filter=blob:none",
                 f"https://github.com/italia/{repo}.git", directory],
                check=True, timeout=120,
            )
            revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=directory).decode().strip()
            listing = subprocess.check_output(["git", "ls-tree", "-rz", "HEAD"], cwd=directory)
        blobs = []
        for entry in listing.decode().split("\0"):
            if entry:
                info, path = entry.split("\t", 1)
                _, kind, sha = info.split()
                if kind == "blob":
                    blobs.append((path, sha))
        return revision, blobs

    def fetch_bytes(self, url: str) -> bytes:
        return self._fetch(url)

    def fetch_text(self, url: str) -> str:
        return self._fetch(url).decode("utf-8-sig")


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
            raise ValueError(f"Duplicate DCAT dataset identifier: {record_id}")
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

        download_urls = [u for d in distributions for u in d["urls"] if isinstance(u, str) and u]
        # Deduplicate while preserving order
        download_urls = list(dict.fromkeys(download_urls))
        official_url = (
            landing
            or (about if about.startswith("http") else None)
            or (download_urls[0] if download_urls else None)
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
                # The record describes the dataset; distributions are kept as links.
                "text_complete": bool(description),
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
        "media_type": _rdf_resource_attr(elem.find(f"{{{_NS_DCAT}}}mediaType")),
        "urls": [
            url
            for tag in ("downloadURL", "accessURL")
            for link in elem.findall(f"{{{_NS_DCAT}}}{tag}")
            if (url := _rdf_resource_attr(link))
        ],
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


def parse_arera_atti_html(html: str, *, base_url: str = ARERA_ATTI_URL) -> list[dict[str, Any]]:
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
                "title": text_block if text_block else slug,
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
        r'<a[^>]+href="(/it/conferenza-(?:stato-regioni|unificata)/sedut[ae]-\d{4}/[^/"?#]+/?|/home/sedute-e-atti/sedute/(?:\d{4}|archivio-sedute-per-governi/[^/"]+)/[^/"?#]+/?)"[^>]*>(.*?)</a>',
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
        conf_type = parts[1] if parts[0] == "it" else "conferenza-stato-citta"
        authority = {
            "conferenza-stato-regioni": "Conferenza Stato-Regioni",
            "conferenza-unificata": "Conferenza Unificata",
            "conferenza-stato-citta": "Conferenza Stato-Città ed autonomie locali",
        }[conf_type]
        slug = "/".join(parts[1:])
        pub_date = _normalize_date(label) or _normalize_date(slug.replace("-", " "))
        if not pub_date and (match_date := re.search(r"(?<!\d)(\d{2})(\d{2})(\d{4})(?!\d)", slug)):
            pub_date = _normalize_date("/".join(match_date.groups()))
        records.append(
            {
                "record_id": f"statoregioni-sedute:{slug}",
                "source": "statoregioni-sedute",
                "authority": authority,
                "record_type": "seduta-atti",
                "identifier": slug,
                "title": label or slug,
                "description": f"{conf_type}: {label}" if label else conf_type,
                "published_date": pub_date,
                "license": "https://creativecommons.org/licenses/by/3.0/it/",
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
) -> None:
    now = _utc_now()
    for rec in records:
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
    max_pages: int | None = None,
    full_backfill: bool = False,
    verify: bool = False,
    client: PrassiClient | None = None,
) -> dict[str, Any]:
    """Resume each source independently, committing records and cursor together per page.

    Limits apply per source. A Git tree counts as one page. After a successful
    backfill, chronological listings stop at the first wholly known page unless
    full_backfill is set. Unordered DCAT catalogs always follow all continuations.
    """
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "SOURCE_CONDITIONS.md").write_text(PRASSI_SOURCE_CONDITIONS, encoding="utf-8")

    invalid = [s for s in sources if s not in ALL_SOURCES]
    if invalid:
        raise ValueError(f"unknown prassi sources: {invalid}")

    if any(n is not None and n < 1 for n in (max_items, max_pages)):
        raise ValueError("max_items and max_pages must be positive")
    active_client = client or PrassiClient()
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")
    acquired: dict[str, int] = {}
    errors: list[dict[str, Any]] = []

    try:
        for src in sources:
            try:
                acquired[src] = _sync_source(
                    db, active_client, src, max_pages, max_items, full_backfill
                )
            except Exception as exc:
                db.rollback()
                logger.error("Prassi source %s failed: %s", src, exc)
                errors.append({"source": src, "error": str(exc)})
                db.execute(
                    """INSERT INTO sync_state(source,partition,status,checked_at,error)
                    VALUES (?, 'sync-v2', 'failed', ?, ?)
                    ON CONFLICT(source,partition) DO UPDATE SET status='failed',
                    checked_at=excluded.checked_at,error=excluded.error""",
                    (src, _utc_now(), str(exc)),
                )
                db.commit()

        verification = verify_archive(destination) if verify else None
        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {
                "sources": list(sources),
                "max_items": max_items,
                "max_pages": max_pages,
                "full_backfill": full_backfill,
            },
            "acquired_this_run": acquired,
            "verification": verification,
            "errors": errors,
            "sync_state": [
                dict(row)
                for row in db.execute(
                    "SELECT source, partition, status, items_count, error, cursor FROM sync_state "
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


_LISTINGS = {
    "arera-atti": (ARERA_ATTI_URL, "pagina", 1, parse_arera_atti_html),
    "agcom-provvedimenti": (AGCOM_PROVVEDIMENTI_URL, "page", 0, parse_agcom_provvedimenti_html),
    "bancaditalia-provvedimenti": (BDI_PROVVEDIMENTI_URL, "page", 1, parse_bdi_provvedimenti_html),
}
_REPOSITORIES = (
    "cad-docs",
    "spid-cie-oidc-docs",
    "pagopa-docs-specattuative",
    "pagopa-docs-specWS",
    "pagopa-docs-formatoXML",
    "pagopa-docs-architettura",
    "pagopa-docs-overview",
)
_START = {
    **{source: [info[0]] for source, info in _LISTINGS.items()},
    "agcm-opendata": [AGCM_CATALOG_RDF_URL],
    "agcm-rss": [AGCM_RSS_FEED_URL],
    "bancaditalia-bds": [BDI_CATALOG_RDF_URL],
    "statoregioni-sedute": [STATOREGIONI_SEDUTE_URL, UNIFICATA_URL, CITTA_URL, CITTA_ARCHIVE],
    "agid-linee-guida": [AGID_URL],
    "docs-italia-agid": [DOCS_URL],
    "developers-italia-guide": [DEVELOPERS_URL],
    "italia-regole-tecniche": [f"https://github.com/italia/{repo}" for repo in _REPOSITORIES],
}
_ANCHORS = re.compile(r"""<a\b[^>]*?\bhref=["']([^"']+)["'][^>]*>(.*?)</a>""", re.I | re.S)


def _guides(source: str, url: str, html: str) -> list[dict[str, Any]]:
    records = {}
    for href, body in _ANCHORS.findall(html):
        link = urljoin(url, unescape(href))
        parts = urlsplit(link)
        if parts.netloc != urlsplit(url).netloc or parts.scheme != "https":
            continue
        path = parts.path
        title = _strip_html(
            re.sub(r"<(?:script|style)\b.*?</(?:script|style)>", "", body, flags=re.S | re.I)
        )
        license_id = "by"
        metadata = {}
        if source == "agid-linee-guida":
            if not path.startswith(("/documents/", "/sites/agid/")):
                continue
            title = title.removeprefix("SCARICA ").strip()
            authority = "AgID"
            identifier = path.rstrip("/").split("/")[-1]
            metadata["field"] = parse_qs(parts.query).get(
                "objectFieldExternalReferenceCode", [None]
            )[0]
        elif source == "docs-italia-agid":
            if not re.fullmatch(
                r"/(?:AgID/documenti-in-consultazione|docs)/[^/]+/it/[^/]+/?", path
            ):
                continue
            authority = "AgID"
            identifier = path.strip("/")
            metadata["version"] = identifier.split("/")[-1]
        else:
            if not re.fullmatch(r"/it/guide/[^/]+/?", path):
                continue
            authority = "Developers Italia"
            license_id = "by-sa"
            identifier = path.strip("/")
            title = title.removeprefix("Vai alla pagina").removesuffix("Vai alla pagina").strip()
        if not title:
            continue
        records[identifier] = {
            "source": source,
            "record_id": f"{source}:{identifier}",
            "identifier": identifier,
            "authority": authority,
            "record_type": "guida" if source == "developers-italia-guide" else "linea-guida",
            "title": title,
            "official_url": link,
            "download_urls": [link] if source == "agid-linee-guida" else [],
            "license": f"https://creativecommons.org/licenses/{license_id}/4.0/",
            "format": "pdf" if ".pdf" in path.lower() else "html",
            "text_complete": False,
            "metadata": metadata,
        }
    return list(records.values())


def _technical_files(client: PrassiClient, url: str) -> list[dict[str, Any]]:
    # Saved cursors may still contain the former api.github.com tree URLs.
    repo = urlsplit(url).path.split("/italia/", 1)[1].split("/", 1)[0]
    commit, blobs = client.technical_tree(repo)
    records = []
    for path, sha in blobs:
        if (
            not path.endswith((".rst", ".md"))
            or not path.startswith(("_rst/", "rst/", "docs/it/", "docs/common/"))
        ):
            continue
        identifier = f"{repo}/{path}"
        revision = f"italia/{repo}/{commit}/{quote(path)}"
        records.append(
            {
                "source": "italia-regole-tecniche",
                "record_id": f"italia-regole-tecniche:{identifier}",
                "identifier": identifier,
                "authority": "italia",
                "record_type": "documentazione-tecnica",
                "title": path,
                "official_url": f"https://github.com/italia/{repo}/blob/{commit}/{quote(path)}",
                "download_urls": [f"https://raw.githubusercontent.com/{revision}"],
                "license": "https://creativecommons.org/publicdomain/zero/1.0/",
                "format": "rst" if path.endswith(".rst") else "markdown",
                "metadata": {
                    "repository": repo,
                    "path": path,
                    "blob": sha,
                    "revision": commit,
                },
            }
        )
    return records


def _next_page(url: str, root: str, key: str, first: int, links: list[str]) -> list[str]:
    current = int(parse_qs(urlsplit(url).query).get(key, [str(first)])[0])
    for link in links:
        parts = urlsplit(urljoin(url, unescape(link)))
        if parts.netloc != urlsplit(root).netloc or parts.path.lstrip("/") != urlsplit(
            root
        ).path.lstrip("/"):
            continue
        if parse_qs(parts.query).get(key) == [str(current + 1)]:
            return [f"{root}?{key}={current + 1}"]
    return []


def _page(client: PrassiClient, source: str, url: str) -> tuple[list[dict[str, Any]], list[str]]:
    if source == "agcm-rss":
        return parse_agcm_rss(client.fetch_bytes(url)), []
    if source == "italia-regole-tecniche":
        return _technical_files(client, url), []
    if source in ("agcm-opendata", "bancaditalia-bds"):
        xml = client.fetch_bytes(url)
        records = parse_dcat_catalog(
            xml,
            source=source,
            authority="AGCM" if source == "agcm-opendata" else "Banca d'Italia",
            default_license="https://creativecommons.org/licenses/by/4.0/",
        )
        catalog = ET.fromstring(xml)
        links = [
            _rdf_resource_attr(node) or ""
            for node in catalog.iter()
            if node.tag
            in (
                "{http://www.w3.org/ns/hydra/core#}nextPage",
                "{http://www.w3.org/ns/hydra/core#}next",
            )
        ]
        following = _next_page(url, _START[source][0], "page", 1, links)
        last = catalog.find(".//{http://www.w3.org/ns/hydra/core#}lastPage")
        last_url = _rdf_resource_attr(last)
        current_number = parse_qs(urlsplit(url).query).get("page", ["1"])[0]
        if (
            last_url
            and not links
            and parse_qs(urlsplit(last_url).query).get("page") != [current_number]
        ):
            raise ValueError(f"Missing DCAT continuation at {url}")
        if links and not following:
            raise ValueError(f"Invalid DCAT continuation at {url}")
        return records, following
    html = client.fetch_text(url)
    if source in _LISTINGS:
        root, key, first, parser = _LISTINGS[source]
        return parser(html), _next_page(
            url, root, key, first, [href for href, _ in _ANCHORS.findall(html)]
        )
    if source == "statoregioni-sedute":
        records = parse_statoregioni_sedute_html(html, base_url=url)
        # Both conference menus normally embed all sessions. Fetch any year listed only as a link.
        years = []
        for href, _ in _ANCHORS.findall(html):
            link = urljoin(url, href)
            if (
                url in (STATOREGIONI_SEDUTE_URL, UNIFICATA_URL, CITTA_URL)
                and link.startswith(url)
                and re.fullmatch(r"(?:sedut[ae]-)?\d{4}/", link[len(url) :])
            ):
                if not any(rec["official_url"].startswith(link) for rec in records):
                    years.append(link)
        return records, list(dict.fromkeys(years))
    return _guides(source, url, html), []


def _sync_source(
    db: sqlite3.Connection,
    client: PrassiClient,
    source: str,
    max_pages: int | None,
    max_items: int | None,
    full_backfill: bool,
) -> int:
    state = db.execute(
        "SELECT status,cursor FROM sync_state WHERE source=? AND partition='sync-v2'", (source,)
    ).fetchone()
    pending = _START[source].copy()
    offset = 0
    incremental = bool(state and state["status"] == "complete" and not full_backfill)
    if state and state["cursor"]:
        pending, offset, incremental = json.loads(state["cursor"])
        incremental = incremental and not full_backfill
    count = pages = 0
    while pending and (max_pages is None or pages < max_pages):
        url = pending[0]
        records, following = _page(client, source, url)
        pages += 1
        if not records and not following:
            raise ValueError(f"No records found at {url}")
        if (
            incremental
            and source in _LISTINGS
            and all(
                db.execute(
                    "SELECT 1 FROM records WHERE record_id=?", (rec["record_id"],)
                ).fetchone()
                for rec in records
            )
        ):
            following = []
        selected = records[offset : None if max_items is None else offset + max_items - count]
        if source == "italia-regole-tecniche":
            for rec in selected:
                old = db.execute(
                    "SELECT text,metadata_json FROM records WHERE record_id=?", (rec["record_id"],)
                ).fetchone()
                if old and json.loads(old["metadata_json"])["blob"] == rec["metadata"]["blob"]:
                    rec["text"] = old["text"]
                else:
                    rec["text"] = client.fetch_text(rec["download_urls"][0])
                rec["text_complete"] = True
        _upsert_records(db, selected)
        count += len(selected)
        offset += len(selected)
        if offset >= len(records):
            pending = following + pending[1:]
            offset = 0
        cursor = json.dumps([pending, offset, incremental]) if pending else None
        db.execute(
            """INSERT OR REPLACE INTO sync_state
          (source,partition,status,checked_at,items_count,error,cursor)
          VALUES (?,'sync-v2',?,?,?,NULL,?)""",
            (source, "partial" if cursor else "complete", _utc_now(), count, cursor),
        )
        db.commit()
        if count == max_items:
            break
    return count

"""Resumable archive of Italian regional and autonomous provincial legislation.

Supported jurisdictions (verified structured sources, no PDF/OCR):
- P.A. Trento (``trento``): MFR ``<LEGGI>`` XML catalog + ``text/plain`` (CC BY 4.0)
- Calabria (``calabria``): MFR ``<LEGGI>`` XML catalogs (Leg. I-XIII) + ``text/plain`` (CC BY 4.0)
- Toscana (``toscana``): Raccolta Normativa search + native Akoma Ntoso 2.0 (``.akm``)
- Liguria (``liguria``): Raccolta Normativa search + native Akoma Ntoso 2.0 (``.akm``)
- Emilia-Romagna (``emilia-romagna``): Demetra search + structured NIR HTML
- Annual regional law catalogs: Umbria, Friuli-Venezia Giulia, Lazio, Sardegna,
  Puglia, Campania, Abruzzo and Basilicata (structured HTML or rendered AKN).
- Piemonte (``piemonte``): Arianna CSV catalog + structured NIR HTML / REST ``text/plain`` (CC BY 4.0)
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import html
import io
import json
import logging
import re
import sqlite3
import time
import unicodedata
import xml.etree.ElementTree as ET
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .akn import AKN_NS, ELI_NS
from .archive_files import archive_sha256, matches_archive_size
from .converter import _ILLEGAL_XML10_BYTES
from .dataset import write_json
from .gazzetta import extract_s3_metadata, is_normative_act_type, s3_has_trentino_bur
from .source_conditions import SOURCE_CONDITIONS_TEXT

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = (20.0, 60.0)
DEFAULT_REQUEST_INTERVAL = 0.5
SOURCE_PRIORITY_ORDER: tuple[str, ...] = (
    "regional_consolidated",
    "regional_original",
    "s3_original",
)

_XML_CONTROL_SPACES = bytes.maketrans(_ILLEGAL_XML10_BYTES, b" " * len(_ILLEGAL_XML10_BYTES))
_ISO_DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
_DMY_DATE_RE = re.compile(r"\b(\d{1,2})[/-](\d{1,2})[/-](\d{4})\b")
_ITALIAN_MONTHS: dict[str, int] = {
    "gennaio": 1,
    "febbraio": 2,
    "marzo": 3,
    "aprile": 4,
    "maggio": 5,
    "giugno": 6,
    "luglio": 7,
    "agosto": 8,
    "settembre": 9,
    "ottobre": 10,
    "novembre": 11,
    "dicembre": 12,
}
_ITALIAN_DATE_RE = re.compile(
    rf"\b(\d{{1,2}})[°º]?\s+({'|'.join(_ITALIAN_MONTHS)}),?\s+(\d{{4}})\b",
    re.IGNORECASE,
)
_DEMETRA_URN_RE = re.compile(
    r"er:assemblealegislativa:([a-z0-9._-]+):(\d{4});([0-9A-Za-z-]+)$",
    re.IGNORECASE,
)
_DEMETRA_NUM_RE = re.compile(r"\bn\s*\.?\s*([0-9][0-9A-Za-z/-]*)\b", re.IGNORECASE)
_ARTICLE_LINE_RE = re.compile(
    r"^\s*Art(?:icolo|\.)\s+([0-9]+(?:\s*(?:[-/]\s*[A-Za-z0-9]+|\s+(?:bis|ter|quater|quinquies|sexies|septies|octies|novies|decies)))?)\b\.?\s*(.*)$",
    re.IGNORECASE,
)
_AKM_DOWNLOAD_RE = re.compile(
    r"""(?:class/)?download_doc\.php\?[^"'<>\s]+ext=akm""",
    re.IGNORECASE,
)
_URN_NIR_RE = re.compile(
    r"urn:nir:([a-z0-9._-]+):([a-z0-9._-]+):(\d{4}(?:-\d{2}-\d{2})?);([^\s&#?\"'<>]+)",
    re.IGNORECASE,
)
_ORIGINAL_HREF_RE = re.compile(
    r"/it/([^/]+)/([^/]+)/(\d{4}-\d{2}-\d{2})/([^/]+)",
    re.IGNORECASE,
)
_FRBR_URI_RE = re.compile(
    r"/it/([^/]+)/(\d{4}-\d{2}-\d{2})/([^/]+)",
    re.IGNORECASE,
)

_MFR_TYPE_MAP: dict[str, tuple[str, str]] = {
    "legger": ("LEGGE REGIONALE", "legge"),
    "leggep": ("LEGGE PROVINCIALE", "legge"),
    "legge": ("LEGGE REGIONALE", "legge"),
    "rego": ("REGOLAMENTO", "regolamento"),
    "regol": ("REGOLAMENTO", "regolamento"),
    "regolamento": ("REGOLAMENTO", "regolamento"),
    "regolamento.consiglio": ("REGOLAMENTO DEL CONSIGLIO", "regolamento.consiglio"),
    "regolamento.giunta": ("REGOLAMENTO DELLA GIUNTA", "regolamento.giunta"),
    "statuto": ("STATUTO", "statuto"),
    "dpg": ("DECRETO DEL PRESIDENTE DELLA GIUNTA", "decreto.presidente.giunta"),
    "dpp": ("DECRETO DEL PRESIDENTE DELLA PROVINCIA", "decreto.presidente.provincia"),
}


@dataclass(frozen=True)
class MfrXmlConfig:
    """Declarative config for Normattiva MFR ``<LEGGI>`` XML + plain-text feeds."""

    catalog_urls: tuple[str, ...]
    host_rewrites: tuple[tuple[str, str], ...] = ()
    default_act_label: str = "LEGGE REGIONALE"
    provinces_use_lp_label: bool = False


@dataclass(frozen=True)
class AkmPortalConfig:
    """Declarative config for native Akoma Ntoso 2.0 portals (Toscana, Liguria, Demetra)."""

    base_url: str
    search_path: str
    article_path_template: str
    download_path_prefix: str
    min_year: int = 1971
    search_year_param: str = "anno"
    search_extra_params: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class AriannaCsvConfig:
    """Declarative config for Arianna CSV catalog + NIR HTML / REST plain-text."""

    catalog_url: str
    html_base_url: str
    rest_text_url: str
    host_rewrites: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class DemetraHtmlConfig:
    """Declarative config for Emilia-Romagna Demetra search + structured NIR HTML."""

    base_url: str
    warm_path: str
    search_path: str
    min_year: int = 1971
    search_extra_params: tuple[tuple[str, str], ...] = (
        ("id_wgt", "query_lr"),
        ("area", "lr"),
        ("src", "0"),
        ("ricerca", "1"),
    )


@dataclass(frozen=True)
class JurisdictionConfig:
    """Top-level descriptor for a regional or autonomous provincial legislative source."""

    slug: str
    name: str
    ente_tipo: str
    ente_slug: str
    nir_authority: str
    adapter: str
    license_name: str
    license_notes: str
    portal_url: str
    source_priority: str = "regional_consolidated"
    mfr_xml: MfrXmlConfig | None = None
    akm_portal: AkmPortalConfig | None = None
    arianna_csv: AriannaCsvConfig | None = None
    demetra_html: DemetraHtmlConfig | None = None
    min_year: int | None = None


JURISDICTIONS: dict[str, JurisdictionConfig] = {
    "trento": JurisdictionConfig(
        slug="trento",
        name="Provincia autonoma di Trento",
        ente_tipo="provincia_autonoma",
        ente_slug="trento",
        nir_authority="provincia.autonoma.trento",
        adapter="mfr_xml",
        license_name="CC BY 4.0",
        license_notes=(
            "Catalogo open data normattiva.xml e testi in /doc-txt/CLEX_*.TXT "
            "(Consiglio della Provincia autonoma di Trento, CC BY 4.0; PDF /doc/clex_*.pdf esclusi per robots.txt)."
        ),
        portal_url="https://www.consiglio.provincia.tn.it/normattiva/normattiva.xml",
        mfr_xml=MfrXmlConfig(
            catalog_urls=("https://www.consiglio.provincia.tn.it/normattiva/normattiva.xml",),
            default_act_label="LEGGE PROVINCIALE",
            provinces_use_lp_label=True,
        ),
    ),
    "calabria": JurisdictionConfig(
        slug="calabria",
        name="Regione Calabria",
        ente_tipo="regione",
        ente_slug="calabria",
        nir_authority="regione.calabria",
        adapter="mfr_xml",
        license_name="CC BY 4.0",
        license_notes=(
            "API BDF XML (Legislature I-XIII) e testi plain-text "
            "(Consiglio regionale della Calabria, dati.gov.it, CC BY 4.0)."
        ),
        portal_url="https://www.consiglioregionale.calabria.it/portale",
        mfr_xml=MfrXmlConfig(
            catalog_urls=tuple(
                f"https://www.consiglioregionale.calabria.it/bdf/api/CTG?Legislatura={leg}"
                for leg in range(1, 14)
            ),
            host_rewrites=(
                ("http://www.consrc.it/", "https://www.consiglioregionale.calabria.it/"),
                ("https://www.consrc.it/", "https://www.consiglioregionale.calabria.it/"),
            ),
            default_act_label="LEGGE REGIONALE",
        ),
    ),
    "toscana": JurisdictionConfig(
        slug="toscana",
        name="Regione Toscana",
        ente_tipo="regione",
        ente_slug="toscana",
        nir_authority="regione.toscana",
        adapter="akm_portal",
        license_name="Riproduzione libera con attribuzione (uso informativo; art. 5 L. 633/1941)",
        license_notes=(
            "Raccolta Normativa del Consiglio regionale della Toscana; "
            "esportazione nativa Akoma Ntoso 2.0 (.akm) con conservazione dell'originale e SHA-256."
        ),
        portal_url="https://raccoltanormativa.consiglio.regione.toscana.it/",
        akm_portal=AkmPortalConfig(
            base_url="https://raccoltanormativa.consiglio.regione.toscana.it/",
            search_path="home/getSearch?id_wgt=rcn",
            article_path_template="articolo?urndoc={urn}",
            download_path_prefix="class/",
            min_year=1971,
        ),
    ),
    "liguria": JurisdictionConfig(
        slug="liguria",
        name="Regione Liguria",
        ente_tipo="regione",
        ente_slug="liguria",
        nir_authority="regione.liguria",
        adapter="akm_portal",
        license_name="Atti normativi ufficiali (art. 5 L. 633/1941; uso informativo con attribuzione)",
        license_notes=(
            "Raccolta Normativa della Regione Liguria (lrv.regione.liguria.it); "
            "esportazione nativa Akoma Ntoso 2.0 (.akm) con conservazione dell'originale e SHA-256. "
            "Nota: /robots.txt restituisce HTTP 403; applicare rate limit conservativo."
        ),
        portal_url="https://lrv.regione.liguria.it/liguriass_prod/",
        akm_portal=AkmPortalConfig(
            base_url="https://lrv.regione.liguria.it/liguriass_prod/",
            search_path="home/getSearch?id_wgt=rcn",
            article_path_template="articolo?urndoc={urn}",
            download_path_prefix="class/",
            min_year=1971,
        ),
    ),
    "emilia-romagna": JurisdictionConfig(
        slug="emilia-romagna",
        name="Regione Emilia-Romagna",
        ente_tipo="regione",
        ente_slug="emilia.romagna",
        nir_authority="regione.emilia.romagna",
        adapter="demetra_html",
        license_name="Atti normativi ufficiali (art. 5 L. 633/1941; attribuzione Assemblea Legislativa E-R)",
        license_notes=(
            "Banca dati Demetra dell'Assemblea Legislativa della Regione Emilia-Romagna "
            "(demetra.regione.emilia-romagna.it/al/); HTML strutturato NIR/XHTML senza PDF/OCR. "
            "Nota: il portale non espone export .akm per singolo atto né licenza CC BY."
        ),
        portal_url="https://demetra.regione.emilia-romagna.it/al/",
        demetra_html=DemetraHtmlConfig(
            base_url="https://demetra.regione.emilia-romagna.it/al/",
            warm_path="form/?urn=er:assemblealegislativa:arealeggi",
            search_path="home/getSearch.php",
            min_year=1971,
        ),
    ),
    "piemonte": JurisdictionConfig(
        slug="piemonte",
        name="Regione Piemonte",
        ente_tipo="regione",
        ente_slug="piemonte",
        nir_authority="regione.piemonte",
        adapter="arianna_csv",
        license_name="CC BY 4.0",
        license_notes=(
            "Catalogo open data Arianna CSV (api.smartdatanet.it, CC BY 4.0) "
            "e testi strutturati da arianna.cr.piemonte.it (HTTPS, consentito da robots.txt)."
        ),
        portal_url="https://arianna.cr.piemonte.it/",
        arianna_csv=AriannaCsvConfig(
            catalog_url="https://api.smartdatanet.it/api/Arianna_17116/download/17116/all",
            html_base_url="https://arianna.cr.piemonte.it/iterlegcoordweb/dettaglioLegge.do",
            rest_text_url="http://serviziweb.csi.it/normacatsrvrest/rest/normacat/testo",
            host_rewrites=(
                ("http://arianna.cr.piemonte.it/", "https://arianna.cr.piemonte.it/"),
            ),
        ),
    ),
    "umbria": JurisdictionConfig(
        slug="umbria", name="Regione Umbria", ente_tipo="regione",
        ente_slug="umbria", nir_authority="regione.umbria",
        adapter="alumbria_html", min_year=1971,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://leggi.alumbria.it/leggi_01.php",
    ),
    "friuli-venezia-giulia": JurisdictionConfig(
        slug="friuli-venezia-giulia", name="Regione Friuli-Venezia Giulia", ente_tipo="regione",
        ente_slug="friuli.venezia.giulia", nir_authority="regione.friuli.venezia.giulia",
        adapter="lexview_html", min_year=1964,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://lexview-int.regione.fvg.it/fontinormative/",
    ),
    "lazio": JurisdictionConfig(
        slug="lazio", name="Regione Lazio", ente_tipo="regione",
        ente_slug="lazio", nir_authority="regione.lazio",
        adapter="lazio_html", min_year=1971,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://www.consiglio.regione.lazio.it/?vw=leggiregionali&sv=vigente",
    ),
    "sardegna": JurisdictionConfig(
        slug="sardegna", name="Regione Sardegna", ente_tipo="regione",
        ente_slug="sardegna", nir_authority="regione.sardegna",
        adapter="sardegna_akn", min_year=1949,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://leggiregionali.regione.sardegna.it/regional-laws/front-office/",
    ),
    "puglia": JurisdictionConfig(
        slug="puglia", name="Regione Puglia", ente_tipo="regione",
        ente_slug="puglia", nir_authority="regione.puglia",
        adapter="bussola_html", min_year=1972,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. La licenza CC BY 4.0 del CSV non si estende al testo HTML.",
        portal_url="https://bussolanormativa.consiglio.puglia.it/public/Leges/RicercaSemplice.aspx",
    ),
    "campania": JurisdictionConfig(
        slug="campania", name="Regione Campania", ente_tipo="regione",
        ente_slug="campania", nir_authority="regione.campania",
        adapter="campania_html", min_year=1971,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://www.regione.campania.it/normativa/",
    ),
    "abruzzo": JurisdictionConfig(
        slug="abruzzo", name="Regione Abruzzo", ente_tipo="regione",
        ente_slug="abruzzo", nir_authority="regione.abruzzo",
        adapter="affassweb_html", min_year=1972,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="http://www2.consiglio.regione.abruzzo.it/leggi_tv/testi_vigenti/",
    ),
    "basilicata": JurisdictionConfig(
        slug="basilicata", name="Regione Basilicata", ente_tipo="regione",
        ente_slug="basilicata", nir_authority="regione.basilicata",
        adapter="atticonsiglio_html", min_year=1971,
        license_name="Licenza non dichiarata",
        license_notes="Attribuire la fonte regionale. Verificare il riuso delle note redazionali.",
        portal_url="https://atticonsiglio.consiglio.basilicata.it/AD_Elenco_Leggi",
    ),
}

ALL_JURISDICTIONS: tuple[str, ...] = tuple(JURISDICTIONS.keys())
DEFAULT_JURISDICTIONS: tuple[str, ...] = ALL_JURISDICTIONS


@dataclass(frozen=True)
class CatalogEntry:
    """Normalized catalog entry returned by any regional adapter before full-text fetch."""

    jurisdiction: str
    item_id: str
    urn: str
    act_type: str
    act_type_nir: str
    doc_date: str | None
    doc_number: str | None
    title: str
    vigenza_status: str
    pub_date: str | None
    source_page_url: str | None
    source_text_url: str | None
    source_format: str
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ParsedAct:
    """Fully parsed regional act ready to be written as Akoma Ntoso 3.0 XML."""

    entry: CatalogEntry
    articles: list[tuple[str, str]]
    akn_xml: bytes
    raw_payload: bytes | None = None
    raw_ext: str | None = None
    raw_sha256: str | None = None
    bur_date: str | None = None
    bur_number: str | None = None
    vigenza_status: str = "vigente"
    text_complete: bool = True


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _clean_whitespace(value: str | None) -> str:
    return " ".join((value or "").split())


def _normalize_iso_date(value: str | None) -> str | None:
    if not value:
        return None
    raw = value.strip()
    if match := _ISO_DATE_RE.search(raw):
        return match.group(1)
    if match := _DMY_DATE_RE.search(raw):
        day, month, year = match.groups()
        return f"{year}-{int(month):02d}-{int(day):02d}"
    if match := _ITALIAN_DATE_RE.search(raw):
        day, month_name, year = match.groups()
        month_num = _ITALIAN_MONTHS.get(month_name.casefold())
        if month_num:
            return f"{year}-{month_num:02d}-{int(day):02d}"
    return None


def _clean_doc_number(value: str | None) -> str | None:
    cleaned = _clean_whitespace(value)
    if not cleaned:
        return None
    cleaned = cleaned.rstrip(".,;")
    return cleaned or None


def _urn_number_token(number: str | None) -> str:
    cleaned = _clean_doc_number(number) or "sn"
    return re.sub(r"\s+", "", cleaned).lower()


def _safe_filename(value: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("_")
    if len(slug) <= 120:
        return slug or "act"
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
    return f"{slug[:100]}_{digest}"


def _rewrite_url(url: str | None, rewrites: Sequence[tuple[str, str]]) -> str | None:
    if not url:
        return None
    value = url.strip()
    for old_prefix, new_prefix in rewrites:
        if value.startswith(old_prefix):
            return new_prefix + value[len(old_prefix):]
    return value


def _normalize_vigenza(value: str | None) -> str:
    low = _clean_whitespace(value).casefold()
    if not low:
        return "vigente"
    if "abrogat" in low or "cessat" in low or "non vigente" in low:
        return "abrogato"
    if "vigent" in low or "coordinat" in low or "singleversion" in low:
        return "vigente"
    if "storico" in low or "original" in low:
        return "storico"
    return low


def _map_mfr_type(raw_type: str | None, config: JurisdictionConfig) -> tuple[str, str]:
    key = _clean_whitespace(raw_type).casefold()
    if key in _MFR_TYPE_MAP:
        label, nir_type = _MFR_TYPE_MAP[key]
        if (
            key == "legger"
            and config.mfr_xml
            and config.mfr_xml.provinces_use_lp_label
        ):
            label = "LEGGE PROVINCIALE"
        return label, nir_type
    if "regol" in key:
        return "REGOLAMENTO", "regolamento"
    if "statut" in key:
        return "STATUTO", "statuto"
    default_label = (
        config.mfr_xml.default_act_label if config.mfr_xml else "LEGGE REGIONALE"
    )
    return default_label, "legge"


def _build_nir_urn(
    nir_authority: str,
    nir_type: str,
    doc_date: str | None,
    doc_number: str | None,
    fallback_id: str,
) -> str:
    if doc_date and doc_number:
        return f"urn:nir:{nir_authority}:{nir_type}:{doc_date};{_urn_number_token(doc_number)}"
    if doc_date:
        return f"urn:nir:{nir_authority}:{nir_type}:{doc_date};{_safe_filename(fallback_id)}"
    return f"urn:nir:{nir_authority}:{nir_type}:{_safe_filename(fallback_id)}"


def _decode_text_bytes(raw: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def render_source_conditions(jurisdictions: Sequence[str] = ALL_JURISDICTIONS) -> str:
    """Render ``SOURCE_CONDITIONS.md`` with per-region licensing and provenance."""
    lines = [
        SOURCE_CONDITIONS_TEXT.rstrip(),
        "",
        "## Legislazione regionale e delle Province autonome",
        "",
        "Archivio strutturato (XML, Akoma Ntoso, CSV, HTML, text/plain). Nessun PDF/OCR.",
        "Priorità di riconciliazione con Gazzetta Ufficiale s3: "
        "`regional_consolidated` > `regional_original` > `s3_original`.",
        "",
    ]
    for slug in jurisdictions:
        cfg = JURISDICTIONS.get(slug)
        if not cfg:
            continue
        lines.extend(
            [
                f"### {cfg.name} (`{cfg.slug}`)",
                f"- **Portale**: {cfg.portal_url}",
                f"- **Licenza / condizioni**: {cfg.license_name}",
                f"- **Dettagli**: {cfg.license_notes}",
                "",
            ]
        )
    return "\n".join(lines).rstrip() + "\n"


# ---------------------------------------------------------------------------
# Pure Parsers
# ---------------------------------------------------------------------------


def parse_mfr_leggi_xml(xml_bytes: bytes, config: JurisdictionConfig) -> list[CatalogEntry]:
    """Parse Normattiva MFR ``<LEGGI><LEGGE>...</LEGGE></LEGGI>`` catalog XML.

    Shared by P.A. Trento and Regione Calabria (and any other MFR XML feed).
    """
    mfr = config.mfr_xml
    rewrites = mfr.host_rewrites if mfr else ()
    root = ET.fromstring(xml_bytes.translate(_XML_CONTROL_SPACES))
    entries: list[CatalogEntry] = []
    seen_ids: set[str] = set()

    for idx, node in enumerate(root.findall(".//LEGGE")):
        raw_type = _clean_whitespace(node.findtext("TIPO"))
        act_label, nir_type = _map_mfr_type(raw_type, config)
        doc_date = _normalize_iso_date(node.findtext("DATA"))
        pub_date = _normalize_iso_date(node.findtext("DATAPUB") or node.findtext("DATAINS"))
        doc_number = _clean_doc_number(node.findtext("NUMERO"))
        title = _clean_whitespace(node.findtext("TITOLO"))
        vigenza = _normalize_vigenza(node.findtext("TESTO"))
        page_url = _rewrite_url(node.findtext("URNPAGINA"), rewrites)
        text_url = _rewrite_url(node.findtext("URNTESTO"), rewrites)

        fallback_id = f"{config.slug}_{idx}"
        urn = _build_nir_urn(config.nir_authority, nir_type, doc_date, doc_number, fallback_id)
        item_id = f"{config.slug}:{nir_type}:{doc_date or 'nodate'}:{_urn_number_token(doc_number)}"
        if item_id in seen_ids:
            suffix = hashlib.sha256(f"{urn}|{text_url}|{idx}".encode("utf-8")).hexdigest()[:8]
            item_id = f"{item_id}:{suffix}"
        seen_ids.add(item_id)

        entries.append(
            CatalogEntry(
                jurisdiction=config.slug,
                item_id=item_id,
                urn=urn,
                act_type=act_label,
                act_type_nir=nir_type,
                doc_date=doc_date,
                doc_number=doc_number,
                title=title or f"{act_label} {doc_date or ''} n. {doc_number or ''}".strip(),
                vigenza_status=vigenza,
                pub_date=pub_date,
                source_page_url=page_url,
                source_text_url=text_url,
                source_format="txt",
                extra={"raw_type": raw_type, "datains": _normalize_iso_date(node.findtext("DATAINS"))},
            )
        )
    return entries


def _trento_bur(text: str) -> tuple[str | None, str | None]:
    match = re.search(r"\(b\.?\s*u\.?\s+(\d{1,2}°? \w+ \d{4}),\s*n\.\s*(\d+)\b", text[:2000], re.I)
    return (_normalize_iso_date(match[1]), match[2]) if match else (None, None)


def parse_plain_text_articles(text: str) -> list[tuple[str, str]]:
    """Split a plain-text legislative act into ``(article_number, article_text)`` pairs."""
    cleaned_lines = [line.rstrip() for line in text.replace("\r\n", "\n").replace("\r", "\n").splitlines()]
    articles: list[tuple[str, str]] = []
    current_num: str | None = None
    current_lines: list[str] = []

    for line in cleaned_lines:
        stripped = line.strip()
        if not stripped:
            continue
        match = _ARTICLE_LINE_RE.match(stripped)
        if match:
            if current_num is not None and current_lines:
                articles.append((current_num, "\n".join(current_lines).strip()))
            current_num = re.sub(r"\s+", "-", match.group(1).strip()).lower()
            rest = match.group(2).strip()
            current_lines = [rest] if rest else []
        elif current_num is not None:
            current_lines.append(stripped)

    if current_num is not None and current_lines:
        articles.append((current_num, "\n".join(current_lines).strip()))

    if not articles:
        body = "\n".join(line.strip() for line in cleaned_lines if line.strip())
        if body:
            return [("unico", body)]
    return articles


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def parse_akm_search_results(
    html_text: str,
    base_url: str,
    config: JurisdictionConfig,
) -> tuple[list[CatalogEntry], str | None]:
    """Parse Toscana/Liguria ``hit-page`` search HTML and return entries + next page URL."""
    entries: list[CatalogEntry] = []
    seen_urns: set[str] = set()

    class _HitTableParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__(convert_charrefs=True)
            self.in_tr = False
            self.in_td = False
            self.cells: list[str] = []
            self.current_cell: list[str] = []
            self.row_href: str | None = None
            self.rows: list[tuple[list[str], str | None]] = []
            self.next_href: str | None = None
            self._a_href: str | None = None
            self._a_text: list[str] = []

        def _flush_row(self) -> None:
            if self.in_td:
                self.cells.append(_clean_whitespace("".join(self.current_cell)))
                self.in_td = False
            if self.in_tr and self.row_href:
                self.rows.append((self.cells, self.row_href))
            self.in_tr = False
            self.cells = []
            self.row_href = None

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attr_map = dict(attrs)
            if tag == "tr":
                # Toscana emits unclosed <tr> tags (<tr> where </tr> belongs).
                if self.in_tr:
                    self._flush_row()
                self.in_tr = True
                self.cells = []
                self.row_href = None
            elif tag == "td" and self.in_tr:
                if self.in_td:
                    self.cells.append(_clean_whitespace("".join(self.current_cell)))
                self.in_td = True
                self.current_cell = []
            elif tag == "a" and attr_map.get("href"):
                href = attr_map["href"] or ""
                self._a_href = href
                self._a_text = []
                if self.in_td and "urndoc=" in href:
                    self.row_href = href

        def handle_endtag(self, tag: str) -> None:
            if tag == "a":
                label = _clean_whitespace("".join(self._a_text)).casefold()
                if self._a_href and ("hlist=next" in self._a_href or "successiva" in label):
                    self.next_href = self._a_href
                self._a_href = None
                self._a_text = []
            elif tag == "td" and self.in_td:
                self.cells.append(_clean_whitespace("".join(self.current_cell)))
                self.in_td = False
            elif tag == "tr" and self.in_tr:
                self._flush_row()
            elif tag == "table" and self.in_tr:
                self._flush_row()

        def handle_data(self, data: str) -> None:
            if self.in_td:
                self.current_cell.append(data)
            if self._a_href is not None:
                self._a_text.append(data)

    parser = _HitTableParser()
    parser.feed(html_text)
    parser._flush_row()

    for cells, href in parser.rows:
        page_url = urljoin(base_url, href)
        query = parse_qs(urlparse(page_url).query)
        raw_urn = (query.get("urndoc") or [""])[0].strip()
        if not raw_urn or raw_urn in seen_urns:
            continue
        seen_urns.add(raw_urn)

        urn_match = _URN_NIR_RE.search(raw_urn)
        nir_type = urn_match.group(2).lower() if urn_match else "legge"
        doc_date = _normalize_iso_date(urn_match.group(3)) if urn_match else None
        doc_number = _clean_doc_number(urn_match.group(4)) if urn_match else None
        act_label, _ = _map_mfr_type(nir_type, config)

        # Columns in Toscana hit_table are typically: [#, Tipo, Anno, N., TITOLO, (Data pub.), Stato]
        # or [Tipo, Anno, N., TITOLO, Stato].
        title = ""
        vigenza = "vigente"
        if len(cells) >= 5:
            # Longest cell is reliably the title; last cell is status.
            title = max(cells, key=len)
            vigenza = _normalize_vigenza(cells[-1])
        elif cells:
            title = max(cells, key=len)

        item_id = f"{config.slug}:{raw_urn.lower()}"
        entries.append(
            CatalogEntry(
                jurisdiction=config.slug,
                item_id=item_id,
                urn=raw_urn.lower(),
                act_type=act_label,
                act_type_nir=nir_type,
                doc_date=doc_date,
                doc_number=doc_number,
                title=title or raw_urn,
                vigenza_status=vigenza,
                pub_date=None,
                source_page_url=page_url,
                source_text_url=None,
                source_format="akm",
            )
        )

    next_url = urljoin(base_url, parser.next_href) if parser.next_href else None
    return entries, next_url


def extract_akm_download_url(article_html: str, base_url: str, download_prefix: str = "class/") -> str | None:
    """Extract the native Akoma Ntoso (``.akm``) download URL from an act page."""
    match = _AKM_DOWNLOAD_RE.search(article_html)
    if not match:
        return None
    raw_link = html.unescape(match.group(0))
    if not raw_link.startswith(("http://", "https://", "/", download_prefix)):
        raw_link = download_prefix + raw_link
    return urljoin(base_url, raw_link)


def parse_akm_document(
    akm_bytes: bytes,
    *,
    config: JurisdictionConfig,
    entry: CatalogEntry | None = None,
    source_url: str | None = None,
) -> ParsedAct:
    """Parse a native Akoma Ntoso 2.0 (``.akm``) document (Toscana, Liguria, Demetra).

    Handles both standard nested ``<act><body>`` and Toscana/Liguria's sibling
    ``<act .../><meta>...<body>`` layout. Preserves the raw ``.akm`` bytes and
    SHA-256 while emitting normalized Akoma Ntoso 3.0 XML.
    """
    raw_sha = hashlib.sha256(akm_bytes).hexdigest()
    root = ET.fromstring(akm_bytes.translate(_XML_CONTROL_SPACES))

    act_el = next((el for el in root.iter() if _local_tag(el.tag) == "act"), None)
    meta_el = next((el for el in root.iter() if _local_tag(el.tag) == "meta"), None)
    preface_el = next((el for el in root.iter() if _local_tag(el.tag) == "preface"), None)
    body_el = next((el for el in root.iter() if _local_tag(el.tag) == "body"), None)

    contains_attr = act_el.get("contains", "") if act_el is not None else ""
    act_name_attr = act_el.get("name", "") if act_el is not None else ""

    bur_date: str | None = None
    bur_number: str | None = None
    doc_date: str | None = entry.doc_date if entry else None
    doc_number: str | None = entry.doc_number if entry else None
    nir_type: str = entry.act_type_nir if entry else (act_name_attr.lower() or "legge")
    urn: str | None = entry.urn if entry else None

    if meta_el is not None:
        for el in meta_el.iter():
            tag = _local_tag(el.tag)
            if tag == "publication":
                bur_date = _normalize_iso_date(el.get("date")) or bur_date
                bur_number = _clean_doc_number(el.get("number")) or bur_number
            elif tag == "FRBRalias" and (el.get("name") or "").lower() == "urn:nir":
                val = _clean_whitespace(el.get("value"))
                if val:
                    urn = val.lower()
            elif tag == "FRBRuri" and not doc_date:
                val = el.get("value") or ""
                if m := _FRBR_URI_RE.search(val):
                    nir_type = m.group(1).lower()
                    doc_date = _normalize_iso_date(m.group(2))
                    doc_number = _clean_doc_number(m.group(3)) or doc_number
            elif tag == "FRBRdate" and not doc_date:
                doc_date = _normalize_iso_date(el.get("date"))
            elif tag == "original" and el.get("href"):
                href = el.get("href") or ""
                if m := _ORIGINAL_HREF_RE.search(href):
                    nir_type = m.group(1).lower()
                    auth = m.group(2).lower()
                    d = _normalize_iso_date(m.group(3))
                    num = _clean_doc_number(m.group(4))
                    doc_date = doc_date or d
                    doc_number = doc_number or num
                    if not urn and d and num:
                        urn = f"urn:nir:{auth}:{nir_type}:{d};{_urn_number_token(num)}"

    if not urn:
        urn = _build_nir_urn(
            config.nir_authority,
            nir_type,
            doc_date,
            doc_number,
            raw_sha[:12],
        )

    title = entry.title if entry and entry.title else ""
    if preface_el is not None:
        doc_title_el = next((el for el in preface_el.iter() if _local_tag(el.tag) == "docTitle"), None)
        if doc_title_el is not None:
            extracted_title = _clean_whitespace("".join(doc_title_el.itertext()))
            if extracted_title:
                title = extracted_title
        elif not title:
            title = _clean_whitespace("".join(preface_el.itertext()))
        if not doc_number:
            doc_num_el = next((el for el in preface_el.iter() if _local_tag(el.tag) == "docNumber"), None)
            if doc_num_el is not None:
                doc_number = _clean_doc_number("".join(doc_num_el.itertext()))

    articles: list[tuple[str, str]] = []
    if body_el is not None:
        for idx, art in enumerate(el for el in body_el.iter() if _local_tag(el.tag) == "article"):
            num_el = next((c for c in art if _local_tag(c.tag) == "num"), None)
            heading_el = next((c for c in art if _local_tag(c.tag) == "heading"), None)
            raw_num = _clean_whitespace("".join(num_el.itertext())) if num_el is not None else ""
            if m := re.search(r"([0-9]+(?:[-/][A-Za-z0-9]+|\s+(?:bis|ter|quater|quinquies|sexies|septies|octies|novies|decies))?)", raw_num, re.I):
                art_num = re.sub(r"\s+", "-", m.group(1)).lower()
            else:
                art_id = art.get("eId") or art.get("id") or f"{idx + 1}"
                art_num = re.sub(r"^art_?", "", art_id, flags=re.I) or str(idx + 1)

            parts: list[str] = []
            if heading_el is not None:
                heading_text = _clean_whitespace("".join(heading_el.itertext()))
                if heading_text:
                    parts.append(heading_text)
            for child in art:
                ctag = _local_tag(child.tag)
                if ctag in {"num", "heading"}:
                    continue
                ctext = _clean_whitespace("".join(child.itertext()))
                if ctext:
                    parts.append(ctext)
            if parts:
                articles.append((art_num, "\n".join(parts)))

    if not articles and body_el is not None:
        fallback_text = _clean_whitespace("".join(body_el.itertext()))
        if fallback_text:
            articles.append(("unico", fallback_text))

    act_label, canonical_nir_type = _map_mfr_type(nir_type, config)
    vigenza = entry.vigenza_status if entry else _normalize_vigenza(contains_attr)
    resolved_entry = CatalogEntry(
        jurisdiction=config.slug,
        item_id=entry.item_id if entry else f"{config.slug}:{urn}",
        urn=urn,
        act_type=entry.act_type if entry else act_label,
        act_type_nir=canonical_nir_type,
        doc_date=doc_date,
        doc_number=doc_number,
        title=title or urn,
        vigenza_status=vigenza,
        pub_date=bur_date or (entry.pub_date if entry else None),
        source_page_url=entry.source_page_url if entry else None,
        source_text_url=source_url or (entry.source_text_url if entry else None),
        source_format="akm",
        extra=dict(entry.extra) if entry else {},
    )

    akn_xml = build_akn3_xml(
        resolved_entry,
        articles,
        config=config,
        bur_date=bur_date,
        bur_number=bur_number,
        raw_sha256=raw_sha,
    )
    return ParsedAct(
        entry=resolved_entry,
        articles=articles,
        akn_xml=akn_xml,
        raw_payload=akm_bytes,
        raw_ext="akm",
        raw_sha256=raw_sha,
        bur_date=bur_date,
        bur_number=bur_number,
        vigenza_status=vigenza,
        text_complete=bool(articles),
    )


def parse_arianna_csv(csv_bytes: bytes, config: JurisdictionConfig) -> list[CatalogEntry]:
    """Parse Piemonte Arianna semicolon-delimited open-data CSV catalog."""
    arianna = config.arianna_csv
    rewrites = arianna.host_rewrites if arianna else ()
    text = _decode_text_bytes(csv_bytes)
    reader = csv.DictReader(io.StringIO(text), delimiter=";")
    entries: list[CatalogEntry] = []
    seen_ids: set[str] = set()

    for idx, row in enumerate(reader):
        raw_type = _clean_whitespace(row.get("TIPO"))
        act_label, nir_type = _map_mfr_type(raw_type, config)
        doc_date = _normalize_iso_date(row.get("DATA"))
        pub_date = _normalize_iso_date(row.get("DATAPUB") or row.get("DATAINS"))
        doc_number = _clean_doc_number(row.get("NUMERO"))
        title = _clean_whitespace(row.get("TITOLO"))
        vigenza = _normalize_vigenza(row.get("TESTO"))
        page_url = _rewrite_url(row.get("URNPAGINA"), rewrites)
        rest_url = _rewrite_url(row.get("URNTESTO"), rewrites)

        # Build canonical NIR URN with full ISO date for reconciliation; keep Arianna page URL for HTML fetch.
        urn = _build_nir_urn(config.nir_authority, nir_type, doc_date, doc_number, f"{config.slug}_{idx}")
        item_id = f"{config.slug}:{nir_type}:{doc_date or 'nodate'}:{_urn_number_token(doc_number)}"
        if item_id in seen_ids:
            suffix = hashlib.sha256(f"{urn}|{page_url}|{idx}".encode("utf-8")).hexdigest()[:8]
            item_id = f"{item_id}:{suffix}"
        seen_ids.add(item_id)

        entries.append(
            CatalogEntry(
                jurisdiction=config.slug,
                item_id=item_id,
                urn=urn,
                act_type=act_label,
                act_type_nir=nir_type,
                doc_date=doc_date,
                doc_number=doc_number,
                title=title or urn,
                vigenza_status=vigenza,
                pub_date=pub_date,
                source_page_url=page_url,
                source_text_url=page_url or rest_url,
                source_format="html" if page_url else "txt",
                extra={"raw_type": raw_type, "rest_text_url": rest_url},
            )
        )
    return entries


def parse_arianna_html(html_bytes: bytes) -> list[tuple[str, str]]:
    """Extract articles from Arianna NIR-structured HTML (``<div class="articolato">``)."""
    text = _decode_text_bytes(html_bytes)

    class _AriannaParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__(convert_charrefs=True)
            self.art_depth = 0
            self.in_num = False
            self.num_depth = 0
            self.articles: list[tuple[str, str]] = []
            self.cur_num: list[str] = []
            self.cur_parts: list[str] = []

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attr_map = dict(attrs)
            classes = set((attr_map.get("class") or "").split())
            if tag == "div" and "articolo" in classes and self.art_depth == 0:
                self.art_depth = 1
                self.cur_num = []
                self.cur_parts = []
                return
            if self.art_depth > 0:
                if tag == "div":
                    self.art_depth += 1
                    if "num" in classes and self.art_depth == 2:
                        self.in_num = True
                        self.num_depth = 1
                    elif self.in_num:
                        self.num_depth += 1
                    elif classes & {"comma", "rubrica", "el", "en", "corpo", "alinea"}:
                        self.cur_parts.append("\n")
                elif tag in {"p", "br", "li"}:
                    self.cur_parts.append("\n")

        def handle_endtag(self, tag: str) -> None:
            if self.art_depth > 0 and tag == "div":
                if self.in_num:
                    self.num_depth -= 1
                    if self.num_depth == 0:
                        self.in_num = False
                self.art_depth -= 1
                if self.art_depth == 0:
                    raw_num = _clean_whitespace("".join(self.cur_num))
                    if m := re.search(
                        r"([0-9]+(?:[-/][A-Za-z0-9]+|\s+(?:bis|ter|quater|quinquies|sexies|septies|octies|novies|decies))?)",
                        raw_num,
                        re.I,
                    ):
                        art_num = re.sub(r"\s+", "-", m.group(1)).lower()
                    else:
                        art_num = str(len(self.articles) + 1)
                    lines = [
                        _clean_whitespace(line)
                        for line in "".join(self.cur_parts).splitlines()
                        if _clean_whitespace(line)
                    ]
                    if lines:
                        self.articles.append((art_num, "\n".join(lines)))

        def handle_data(self, data: str) -> None:
            if self.art_depth > 0:
                if self.in_num:
                    self.cur_num.append(data)
                else:
                    self.cur_parts.append(data)

    parser = _AriannaParser()
    parser.feed(text)
    return parser.articles


def clean_arianna_rest_text(raw_text: str) -> str:
    """Strip sporadic trailing ``null`` artifacts from Arianna REST plain-text responses."""
    lines = []
    for line in raw_text.replace("\r\n", "\n").splitlines():
        cleaned = re.sub(r"null\s*$", "", line).strip()
        if cleaned:
            lines.append(cleaned)
    return "\n".join(lines)


def parse_demetra_search_results(
    html_text: str,
    base_url: str,
    config: JurisdictionConfig,
) -> tuple[list[CatalogEntry], str | None]:
    """Parse Emilia-Romagna Demetra ``hit-page`` HTML cards and return entries + next page URL."""
    entries: list[CatalogEntry] = []
    seen_urns: set[str] = set()

    class _DemetraHitParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__(convert_charrefs=True)
            self.card_depth = 0
            self.field_name: str | None = None
            self.field_depth = 0
            self.cur_top: list[str] = []
            self.cur_min: list[str] = []
            self.cur_abs: list[str] = []
            self.cur_href: str | None = None
            self.cards: list[tuple[str, str, str, str]] = []
            self.next_href: str | None = None
            self._a_href: str | None = None
            self._a_text: list[str] = []

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attr_map = dict(attrs)
            classes = set((attr_map.get("class") or "").split())
            if tag == "div":
                if self.card_depth == 0 and "tabledivhitlement" in classes:
                    self.card_depth = 1
                    self.field_name = None
                    self.field_depth = 0
                    self.cur_top = []
                    self.cur_min = []
                    self.cur_abs = []
                    self.cur_href = None
                    return
                if self.card_depth > 0:
                    self.card_depth += 1
                    if self.field_name is None:
                        if "hitelement_top" in classes:
                            self.field_name = "top"
                            self.field_depth = 1
                        elif "hitelement_min" in classes:
                            self.field_name = "min"
                            self.field_depth = 1
                        elif "hitelement_abs" in classes:
                            self.field_name = "abs"
                            self.field_depth = 1
                    else:
                        self.field_depth += 1
            elif tag == "a" and attr_map.get("href"):
                href = attr_map["href"] or ""
                self._a_href = href
                self._a_text = []
                if (
                    self.card_depth > 0
                    and "hitelement_button" in classes
                    and "articolo?urn=" in href
                    and "dl_t=pdf" not in href.lower()
                ):
                    self.cur_href = href

        def handle_endtag(self, tag: str) -> None:
            if tag == "a":
                label = _clean_whitespace("".join(self._a_text)).casefold()
                if self._a_href and ("hlist=next" in self._a_href or "successiva" in label):
                    self.next_href = self._a_href
                self._a_href = None
                self._a_text = []
            elif tag == "div" and self.card_depth > 0:
                if self.field_name is not None:
                    self.field_depth -= 1
                    if self.field_depth == 0:
                        self.field_name = None
                self.card_depth -= 1
                if self.card_depth == 0 and self.cur_href:
                    self.cards.append(
                        (
                            _clean_whitespace("".join(self.cur_top)),
                            _clean_whitespace("".join(self.cur_min)),
                            _clean_whitespace("".join(self.cur_abs)),
                            self.cur_href,
                        )
                    )

        def handle_data(self, data: str) -> None:
            if self.card_depth > 0 and self.field_name is not None:
                if self.field_name == "top":
                    self.cur_top.append(data)
                elif self.field_name == "min":
                    self.cur_min.append(data)
                elif self.field_name == "abs":
                    self.cur_abs.append(data)
            if self._a_href is not None:
                self._a_text.append(data)

    parser = _DemetraHitParser()
    parser.feed(html_text)

    for top_text, min_text, abs_text, href in parser.cards:
        page_url = urljoin(base_url, href)
        query = parse_qs(urlparse(page_url).query)
        demetra_urn = (query.get("urn") or [""])[0].strip()
        urn_match = _DEMETRA_URN_RE.search(demetra_urn)
        if not urn_match:
            continue
        raw_type, urn_year, urn_num = urn_match.groups()
        act_label, nir_type = _map_mfr_type(raw_type, config)
        doc_date = _normalize_iso_date(top_text)
        num_match = _DEMETRA_NUM_RE.search(top_text)
        doc_number = _clean_doc_number(num_match.group(1) if num_match else urn_num)
        nir_urn = _build_nir_urn(
            config.nir_authority,
            nir_type,
            doc_date,
            doc_number,
            f"{urn_year}_{urn_num}",
        )
        if nir_urn in seen_urns:
            continue
        seen_urns.add(nir_urn)

        vigenza = _normalize_vigenza(min_text)
        item_id = f"{config.slug}:{demetra_urn.lower()}"
        entries.append(
            CatalogEntry(
                jurisdiction=config.slug,
                item_id=item_id,
                urn=nir_urn,
                act_type=act_label,
                act_type_nir=nir_type,
                doc_date=doc_date,
                doc_number=doc_number,
                title=abs_text or top_text or nir_urn,
                vigenza_status=vigenza,
                pub_date=None,
                source_page_url=page_url,
                source_text_url=page_url,
                source_format="html",
                extra={"demetra_urn": demetra_urn, "header": top_text, "status_line": min_text},
            )
        )

    next_url = urljoin(base_url, parser.next_href) if parser.next_href else None
    return entries, next_url


def parse_demetra_html(
    html_bytes: bytes,
    *,
    config: JurisdictionConfig,
    entry: CatalogEntry | None = None,
    source_url: str | None = None,
) -> ParsedAct:
    """Parse an Emilia-Romagna Demetra structured NIR HTML act page."""
    raw_sha = hashlib.sha256(html_bytes).hexdigest()
    text = _decode_text_bytes(html_bytes)

    _STRUCTURAL_DIV_CLASSES = frozenset(
        {
            "titolo",
            "titolo_rubrica",
            "capo",
            "capo_rubrica",
            "sezione",
            "sezione_rubrica",
            "parte",
            "parte_rubrica",
        }
    )

    class _DemetraActParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__(convert_charrefs=True)
            self.intestazione: list[str] = []
            self.titolo_doc: list[str] = []
            self.pubblicazione: list[str] = []
            self.vigenza_parts: list[str] = []
            self._in_intestazione = False
            self._titolo_depth = 0
            self._in_pubblicazione = False
            self._vigenza_depth = 0

            self.body_depth = 0
            self._in_art_num = False
            self._art_num_depth = 0
            self._skip_depth = 0
            self._cur_num: list[str] = []
            self._cur_parts: list[str] = []
            self._has_cur_article = False
            self._fallback_body: list[str] = []
            self.articles: list[tuple[str, str]] = []

        def _flush_article(self) -> None:
            if not self._has_cur_article:
                return
            raw_num = _clean_whitespace("".join(self._cur_num))
            if m := re.search(
                r"([0-9]+(?:[-/][A-Za-z0-9]+|\s+(?:bis|ter|quater|quinquies|sexies|septies|octies|novies|decies))?)",
                raw_num,
                re.I,
            ):
                art_num = re.sub(r"\s+", "-", m.group(1)).lower()
            else:
                art_num = str(len(self.articles) + 1)
            lines = [
                _clean_whitespace(line)
                for line in "".join(self._cur_parts).splitlines()
                if _clean_whitespace(line)
            ]
            if lines:
                self.articles.append((art_num, "\n".join(lines)))
            self._cur_num = []
            self._cur_parts = []
            self._has_cur_article = False

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attr_map = dict(attrs)
            el_id = attr_map.get("id") or ""
            classes = set((attr_map.get("class") or "").split())

            if tag == "h4" and "intestazione" in classes:
                self._in_intestazione = True
            elif tag == "div" and "titoloDoc" in classes and self._titolo_depth == 0:
                self._titolo_depth = 1
            elif tag == "div" and self._titolo_depth > 0:
                self._titolo_depth += 1
            elif tag == "p" and "pubblicazione" in classes:
                self._in_pubblicazione = True
            elif tag == "div" and el_id == "NIR_tes_tipo" and self._vigenza_depth == 0:
                self._vigenza_depth = 1
            elif tag == "div" and self._vigenza_depth > 0:
                self._vigenza_depth += 1

            if tag == "div" and el_id == "doc_tes_contenuto" and self.body_depth == 0:
                self.body_depth = 1
                return

            if self.body_depth > 0:
                if tag == "div":
                    self.body_depth += 1
                    if self._skip_depth > 0:
                        self._skip_depth += 1
                        return
                    if "articolo" in classes:
                        self._flush_article()
                        self._has_cur_article = True
                        self._in_art_num = True
                        self._art_num_depth = 1
                        return
                    if classes & _STRUCTURAL_DIV_CLASSES:
                        self._skip_depth = 1
                        return
                    if self._in_art_num:
                        self._art_num_depth += 1
                    elif self._has_cur_article:
                        self._cur_parts.append("\n")
                    self._fallback_body.append("\n")
                elif self._skip_depth == 0 and tag in {"p", "br", "li", "tr"}:
                    if self._has_cur_article and not self._in_art_num:
                        self._cur_parts.append("\n")
                    self._fallback_body.append("\n")

        def handle_endtag(self, tag: str) -> None:
            if tag == "h4" and self._in_intestazione:
                self._in_intestazione = False
            elif tag == "div" and self._titolo_depth > 0:
                self._titolo_depth -= 1
            elif tag == "p" and self._in_pubblicazione:
                self._in_pubblicazione = False
            elif tag == "div" and self._vigenza_depth > 0:
                self._vigenza_depth -= 1

            if self.body_depth > 0 and tag == "div":
                if self._skip_depth > 0:
                    self._skip_depth -= 1
                elif self._in_art_num:
                    self._art_num_depth -= 1
                    if self._art_num_depth == 0:
                        self._in_art_num = False
                self.body_depth -= 1
                if self.body_depth == 0:
                    self._flush_article()

        def handle_data(self, data: str) -> None:
            if self._in_intestazione:
                self.intestazione.append(data)
            if self._titolo_depth > 0:
                self.titolo_doc.append(data)
            if self._in_pubblicazione:
                self.pubblicazione.append(data)
            if self._vigenza_depth > 0:
                self.vigenza_parts.append(data)
            if self.body_depth > 0 and self._skip_depth == 0:
                if self._in_art_num:
                    self._cur_num.append(data)
                elif self._has_cur_article:
                    self._cur_parts.append(data)
                self._fallback_body.append(data)

    parser = _DemetraActParser()
    parser.feed(text)
    parser._flush_article()

    intestazione_text = _clean_whitespace("".join(parser.intestazione))
    titolo_text = _clean_whitespace("".join(parser.titolo_doc))
    pub_text = _clean_whitespace("".join(parser.pubblicazione))
    vigenza_text = _clean_whitespace("".join(parser.vigenza_parts))

    doc_date = _normalize_iso_date(intestazione_text) or (entry.doc_date if entry else None)
    num_match = _DEMETRA_NUM_RE.search(intestazione_text)
    doc_number = _clean_doc_number(num_match.group(1)) if num_match else (entry.doc_number if entry else None)
    bur_date = _normalize_iso_date(pub_text)
    bur_num_match = _DEMETRA_NUM_RE.search(pub_text)
    bur_number = _clean_doc_number(bur_num_match.group(1)) if bur_num_match else None

    nir_type = entry.act_type_nir if entry else "legge"
    if "regolamento" in intestazione_text.casefold():
        nir_type = "regolamento"
    act_label, canonical_nir_type = _map_mfr_type(nir_type, config)
    urn = _build_nir_urn(
        config.nir_authority,
        canonical_nir_type,
        doc_date,
        doc_number,
        raw_sha[:12],
    )
    if entry and not doc_date and entry.urn:
        urn = entry.urn

    vigenza = _normalize_vigenza(vigenza_text) if vigenza_text else (
        entry.vigenza_status if entry else "vigente"
    )
    articles = parser.articles
    if not articles:
        fallback_plain = "\n".join(
            _clean_whitespace(line)
            for line in "".join(parser._fallback_body).splitlines()
            if _clean_whitespace(line)
        )
        if fallback_plain:
            articles = parse_plain_text_articles(fallback_plain)

    resolved_entry = CatalogEntry(
        jurisdiction=config.slug,
        item_id=entry.item_id if entry else f"{config.slug}:{urn}",
        urn=urn,
        act_type=entry.act_type if entry else act_label,
        act_type_nir=canonical_nir_type,
        doc_date=doc_date,
        doc_number=doc_number,
        title=titolo_text or (entry.title if entry else urn),
        vigenza_status=vigenza,
        pub_date=bur_date or (entry.pub_date if entry else None),
        source_page_url=entry.source_page_url if entry else source_url,
        source_text_url=source_url or (entry.source_text_url if entry else None),
        source_format="html",
        extra=dict(entry.extra) if entry else {},
    )

    akn_xml = build_akn3_xml(
        resolved_entry,
        articles,
        config=config,
        bur_date=bur_date,
        bur_number=bur_number,
        raw_sha256=raw_sha,
    )
    return ParsedAct(
        entry=resolved_entry,
        articles=articles,
        akn_xml=akn_xml,
        raw_payload=html_bytes,
        raw_ext="html",
        raw_sha256=raw_sha,
        bur_date=bur_date,
        bur_number=bur_number,
        vigenza_status=vigenza,
        text_complete=bool(articles),
    )


def _source_priority(config: JurisdictionConfig, entry: CatalogEntry) -> str:
    if entry.extra.get("version") == "originale" or (config.min_year is not None and entry.vigenza_status == "storico"):
        return "regional_original"
    return config.source_priority


def build_akn3_xml(
    entry: CatalogEntry,
    articles: Sequence[tuple[str, str]],
    *,
    config: JurisdictionConfig,
    bur_date: str | None = None,
    bur_number: str | None = None,
    raw_sha256: str | None = None,
) -> bytes:
    """Serialize a regional act into normalized Akoma Ntoso 3.0 XML."""
    ET.register_namespace("", AKN_NS)
    ET.register_namespace("eli", ELI_NS)
    root = ET.Element(f"{{{AKN_NS}}}akomaNtoso")
    act = ET.SubElement(root, f"{{{AKN_NS}}}act", {"name": entry.act_type_nir})
    meta = ET.SubElement(act, f"{{{AKN_NS}}}meta")
    identification = ET.SubElement(meta, f"{{{AKN_NS}}}identification", {"source": f"#{config.slug}"})
    work = ET.SubElement(identification, f"{{{AKN_NS}}}FRBRWork")
    ET.SubElement(work, f"{{{AKN_NS}}}FRBRalias", {"name": "urn:nir", "value": entry.urn})
    if entry.doc_date:
        ET.SubElement(work, f"{{{AKN_NS}}}FRBRdate", {"date": entry.doc_date, "name": "generation"})
    ET.SubElement(work, f"{{{AKN_NS}}}FRBRcountry", {"value": "it"})

    proprietary = ET.SubElement(meta, f"{{{AKN_NS}}}proprietary", {"source": f"#{config.slug}"})
    ET.SubElement(proprietary, f"{{{ELI_NS}}}id_local").text = entry.item_id
    for tag_name, value in (
        ("jurisdiction", config.slug),
        ("ente_tipo", config.ente_tipo),
        ("ente_slug", config.ente_slug),
        ("vigenza_status", entry.vigenza_status),
        ("source_priority", _source_priority(config, entry)),
        ("license", config.license_name),
        ("date_publication", bur_date or entry.pub_date),
        ("bur_number", bur_number),
        ("publisher", config.name),
        ("source_url", entry.source_text_url or entry.source_page_url),
        ("raw_sha256", raw_sha256),
        ("date_acquired", _utc_now()),
    ):
        if value:
            ET.SubElement(proprietary, f"{{{ELI_NS}}}{tag_name}").text = value

    preface = ET.SubElement(act, f"{{{AKN_NS}}}preface")
    ET.SubElement(preface, f"{{{AKN_NS}}}docType").text = entry.act_type
    if entry.doc_number:
        ET.SubElement(preface, f"{{{AKN_NS}}}docNumber").text = entry.doc_number
    if entry.doc_date:
        ET.SubElement(preface, f"{{{AKN_NS}}}docDate", {"date": entry.doc_date}).text = entry.doc_date
    ET.SubElement(preface, f"{{{AKN_NS}}}docTitle").text = entry.title

    body = ET.SubElement(act, f"{{{AKN_NS}}}body")
    occurrences: dict[str, int] = {}
    for number, text in articles:
        norm_num = re.sub(r"[^A-Za-z0-9_-]+", "_", number).strip("_") or "unico"
        occurrences[norm_num] = occurrences.get(norm_num, 0) + 1
        suffix = f"_{occurrences[norm_num]}" if occurrences[norm_num] > 1 else ""
        article_el = ET.SubElement(body, f"{{{AKN_NS}}}article", {"eId": f"art_{norm_num}{suffix}"})
        ET.SubElement(article_el, f"{{{AKN_NS}}}num").text = f"Art. {number}"
        paragraph = ET.SubElement(article_el, f"{{{AKN_NS}}}paragraph")
        content = ET.SubElement(paragraph, f"{{{AKN_NS}}}content")
        for line in text.splitlines():
            stripped = line.strip()
            if stripped:
                ET.SubElement(content, f"{{{AKN_NS}}}p").text = stripped

    xml_bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
    return xml_bytes.translate(_XML_CONTROL_SPACES)


# ---------------------------------------------------------------------------
# HTTP Client & Adapters
# ---------------------------------------------------------------------------



class _NoArticles(ValueError):
    """The act container has no recognizable article headings."""


class _MetadataOnly(ValueError):
    """The portal explicitly has no machine-readable text for this catalog record."""


def _html_label(fragment: str) -> str:
    return _clean_whitespace(html.unescape(re.sub(r"<[^>]*>", " ", fragment)))


def _law(config: JurisdictionConfig, date: str, number: str, title: str, page: str,
         text_url: str | None = None, status: str = "vigente", **extra: Any) -> CatalogEntry:
    iso = _normalize_iso_date(date)
    if not iso or not number.isdigit():
        raise ValueError(f"invalid {config.slug} law: {date} / {number}")
    urn = _build_nir_urn(config.nir_authority, "legge", iso, number, "")
    return CatalogEntry(
        jurisdiction=config.slug, item_id=f"{config.slug}:{urn}", urn=urn,
        act_type="LEGGE REGIONALE", act_type_nir="legge", doc_date=iso,
        doc_number=number, title=_html_label(title), vigenza_status=status, pub_date=None,
        source_page_url=page, source_text_url=text_url or page, source_format="html", extra=extra,
    )


def _form_state(page: str, target: str = "", argument: str = "") -> dict[str, str]:
    fields = {
        name: html.unescape(value)
        for name, value in re.findall(
            r'<input type="hidden" name="(__\w+)"[^>]*?value="([^"]*)"', page, re.I
        )
    }
    if "__VIEWSTATE" not in fields:
        raise ValueError("missing WebForms state")
    if target:
        fields.update(__EVENTTARGET=target, __EVENTARGUMENT=argument)
    return fields


def _table_rows(page: str) -> Iterator[tuple[str, list[str]]]:
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", page, re.I | re.S):
        yield row, [_html_label(cell) for cell in re.findall(r"<td\b[^>]*>(.*?)</td>", row, re.I | re.S)]


class _LawBody(HTMLParser):
    """Read only the act container, keeping block boundaries but joining inline markup."""

    def __init__(self, slug: str) -> None:
        super().__init__()
        self.slug = slug
        self.container = ""
        self.depth = 0
        self.parts: list[str] = []
        self.blocks: list[str] = []
        self.skip = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr = dict(attrs)
        ident = attr.get("id")
        classes = (attr.get("class") or "").lower().split()
        if not self.depth:
            if (
                (self.slug in {"umbria", "friuli-venezia-giulia"} and tag == "div" and "articolo" in classes)
                or (self.slug == "sardegna" and tag == "article")
                or (self.slug == "lazio" and ident == "contenuto_legge")
                or (self.slug == "campania" and ident == "document")
                or (self.slug == "abruzzo" and tag == "body")
                or (self.slug == "puglia" and ident == "ContentPlaceHolder1_lblTesto")
                or (self.slug == "basilicata" and ident == "MainContent_LblLegge")
            ):
                self.container = tag
                self.depth = 1
            return
        if tag == self.container:
            self.depth += 1
        if tag in {"script", "style", "head", "noscript"} or ident == "firma_legge":
            if not self.skip:
                self.skip = tag
        if self.skip:
            return
        if tag in {"br", "p", "div", "li", "tr", "heading", "aknp", "paragraph", "center"}:
            self.parts.append("\n")
        if tag == "td":
            self.parts.append(" ")
        if self.slug == "abruzzo" and tag == "p" and "articolo" in classes:
            self.parts.append("\n\x00")
        if self.slug == "puglia" and tag == "a" and "articolo" in classes:
            self.parts.append("\n\x00")

    def handle_endtag(self, tag: str) -> None:
        if not self.depth:
            return
        if tag == self.skip:
            self.skip = ""
        if tag == self.container:
            self.depth -= 1
            if not self.depth:
                self.blocks.append("".join(self.parts))
                self.parts.clear()

    def handle_data(self, data: str) -> None:
        if self.depth and not self.skip:
            self.parts.append(re.sub(r"\s+", " ", data))


def _law_articles(slug: str, page: str) -> list[tuple[str, str]]:
    parser = _LawBody(slug)
    parser.feed(page)
    parser.close()
    if parser.depth:
        raise ValueError(f"unclosed act container for {slug}")
    articles: list[tuple[str, str]] = []
    for block in parser.blocks:
        lines = [line.strip() for line in block.splitlines() if line.strip()]
        if slug in {"abruzzo", "puglia"}:
            # Only marked headings count. The legacy Word export also has a linked contents list.
            for section in "\n".join(lines).split("\x00")[1:]:
                if match := _ARTICLE_LINE_RE.match(section.lstrip(" [").split("\n")[0]):
                    body = section.lstrip(" [")[match.start(2):].strip()
                    if body:
                        articles.append((match[1], body))
            continue
        if slug == "basilicata":
            # The coordinated text encloses repealed provisions in square brackets.
            lines = [re.sub(r"^\[\s*(?=Art(?:icolo|\.)\s)", "", line, flags=re.I) for line in lines]
        # Only an explicit heading can establish a single unnumbered article.
        structured = slug in {"umbria", "friuli-venezia-giulia", "sardegna"}
        single = next((i for i, line in enumerate(lines[:1] if structured else lines)
                       if re.fullmatch(r"Art(?:icolo|\.)\s+unico\.?", line, re.I)), None)
        if single is not None and not any(_ARTICLE_LINE_RE.match(line) for line in lines[:single]):
            if lines[single + 1:]:
                articles.append(("unico", "\n".join(lines[single + 1:])))
            continue
        if structured:
            # A quoted amendment inside an article may itself start with "Art.".
            if lines and (match := _ARTICLE_LINE_RE.match(lines[0])):
                body = "\n".join([match[2], *lines[1:]]).strip()
                if body:
                    articles.append((match[1], body))
            continue
        # Lazio and Basilicata may repeat the article headings in a summary.
        starts = [i for i, line in enumerate(lines) if _ARTICLE_LINE_RE.match(line)]
        if starts:
            first = starts[0]
            # Some Word exports separate their unlabelled index with horizontal rules.
            if any(line.casefold() == "sommario" or re.fullmatch(r"_{5,}", line) for line in lines[:first]):
                first = next((i for i in starts[1:] if re.fullmatch(
                    r"Art(?:icolo|\.)\s+1\.?", lines[i], re.I
                )), first)
            articles.extend((num, body) for num, body in parse_plain_text_articles("\n".join(lines[first:]))
                            if num != "unico")
    if not articles:
        content = _clean_whitespace(" ".join(parser.blocks)).casefold()
        if slug == "basilicata" and "il testo della legge è allegato in formato pdf" in content:
            raise _MetadataOnly("Basilicata: testo allegato solo in PDF")
        if slug == "lazio" and ("omissis" in content or "abrogata da" in content or "legge abrogata" in content):
            raise _MetadataOnly("Lazio: testo omesso o abrogato")
        if slug == "campania" and "è stata abrogata" in content and 'class="pdf"' in page:
            raise _MetadataOnly("Campania: avviso di abrogazione e allegato PDF")
        raise _NoArticles(f"no structured articles for {slug}")
    return articles


def _html_act(config: JurisdictionConfig, entry: CatalogEntry, raw: bytes,
              articles: list[tuple[str, str]]) -> ParsedAct:
    digest = hashlib.sha256(raw).hexdigest()
    xml = build_akn3_xml(entry, articles, config=config, raw_sha256=digest)
    return ParsedAct(entry, articles, xml, raw_payload=raw, raw_ext="html", raw_sha256=digest,
                     vigenza_status=entry.vigenza_status)


def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.6,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD", "POST"),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "italia-corpus-regioni/1.0"})
    return session


class RegioniClient:
    """Rate-limited HTTP client for regional legislative portals."""

    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
        timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    ) -> None:
        self.session = session or _build_session()
        self.request_interval = max(0.0, request_interval)
        self.timeout = timeout
        self._last_request = 0.0
        self._lazio_history: dict[int, dict[str, CatalogEntry]] = {}
        self._basilicata_results: tuple[tuple[str, int, int], str] | None = None

    def _pace(self) -> None:
        if self.request_interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.request_interval:
            time.sleep(self.request_interval - elapsed)
        self._last_request = time.monotonic()

    def get_bytes(self, url: str, *, timeout: tuple[float, float] | None = None) -> bytes:
        self._pace()
        resp = self.session.get(url, timeout=self.timeout if timeout is None else timeout)
        resp.raise_for_status()
        return resp.content

    def post_bytes(self, url: str, data: Mapping[str, str]) -> bytes:
        self._pace()
        resp = self.session.post(url, data=data, timeout=self.timeout)
        resp.raise_for_status()
        return resp.content

    def discover_catalog(
        self,
        config: JurisdictionConfig,
        *,
        since_year: int | None = None,
        until_year: int | None = None,
        max_items: int | None = None,
    ) -> list[CatalogEntry]:
        if config.adapter == "mfr_xml":
            assert config.mfr_xml is not None
            entries: list[CatalogEntry] = []
            # Iterate newest catalogs first (e.g. Calabria Leg. 13 -> 1) when max_items is set.
            urls = (
                tuple(reversed(config.mfr_xml.catalog_urls))
                if max_items is not None
                else config.mfr_xml.catalog_urls
            )
            for url in urls:
                raw = self.get_bytes(url)
                entries.extend(parse_mfr_leggi_xml(raw, config))
                if max_items is not None and len(entries) >= max_items:
                    break
            entries = _filter_entries_by_year(entries, since_year=since_year, until_year=until_year)
            return entries[:max_items] if max_items is not None else entries

        if config.adapter == "arianna_csv":
            assert config.arianna_csv is not None
            raw = self.get_bytes(config.arianna_csv.catalog_url)
            entries = parse_arianna_csv(raw, config)
            entries = _filter_entries_by_year(entries, since_year=since_year, until_year=until_year)
            return entries[:max_items] if max_items is not None else entries

        if config.adapter == "akm_portal":
            return self._discover_akm_portal(
                config,
                since_year=since_year,
                until_year=until_year,
                max_items=max_items,
            )

        if config.adapter == "demetra_html":
            return self._discover_demetra_html(
                config,
                since_year=since_year,
                until_year=until_year,
                max_items=max_items,
            )

        if config.min_year is not None:
            start = max(config.min_year, since_year or config.min_year)
            current = datetime.now(timezone.utc).year
            end = min(current, until_year or current)
            laws: dict[str, CatalogEntry] = {}
            for year in range(end, start - 1, -1):
                for law in self._annual_laws(config, year):
                    if not law.doc_date or not law.doc_date.startswith(str(year)):
                        raise ValueError(f"unexpected year for {law.item_id}")
                    laws.setdefault(law.item_id, law)
                    if max_items is not None and len(laws) >= max_items:
                        return list(laws.values())[:max_items]
            return list(laws.values())

        raise ValueError(f"unsupported regional adapter: {config.adapter}")

    def _annual_laws(self, config: JurisdictionConfig, year: int) -> Iterator[CatalogEntry]:
        base = config.portal_url
        if config.adapter == "alumbria_html":
            page = _decode_text_bytes(self.post_bytes(urljoin(base, "leggi_02.php"), {
                "anno": str(year), "nLegge": "", "materia": "",
            }))
            count = 0
            for row, cells in _table_rows(page):
                link = re.search(r'href=["\']?(atto\.php\?id=\d+[^"\' >]*|mostra_atto_stampabile\.php\?file=lr\d+-\d+\.xml)', row)
                if link and len(cells) >= 3:
                    count += 1
                    yield _law(config, cells[1], cells[0], cells[2].removesuffix(" Visualizza"),
                               urljoin(base, html.unescape(link[1])))
            total = re.search(r"Trovate\s+(\d+)", _html_label(page))
            if total and int(total[1]) != count:
                raise ValueError(f"incomplete Umbria catalog for {year}")

        elif config.adapter == "lexview_html":
            url = urljoin(base, f"Lista.aspx?ANN={year}&TIP=1&fx=1")
            page = _decode_text_bytes(self.get_bytes(url))
            total = re.search(r"Documenti trovati\s+(\d+)", _html_label(page))
            count = 0
            for number in range(1, 101):
                # LexView remembers the last results page even when the year changes.
                target = re.search(
                    rf"title=\"Vai a pagina {number}\"[^>]*__doPostBack\('([^']+)'",
                    html.unescape(page),
                )
                if target:
                    page = _decode_text_bytes(self.post_bytes(url, _form_state(page, target[1])))
                elif number != 1:
                    break
                for link, date, num, title in re.findall(
                    r'href="(DettLegge\.aspx\?Id=\d+)"[^>]*>Legge regionale.*?'
                    r'lblData_\d+">([^<]+)</span>\s*<span[^>]+>,\s*n\.\s*(\d+)</span>'
                    r'.*?lblOggetto_\d+">(.*?)</span>', page, re.S | re.I,
                ):
                    count += 1
                    text = f"/FontiNormative/xml/xmlLex.aspx?anno={year}&legge={num}&fx=lex&db=DBC"
                    yield _law(config, date, num, title, urljoin(base, link), urljoin(base, text))

            if total and int(total[1]) != count:
                raise ValueError(f"incomplete LexView catalog for {year}")

        elif config.adapter == "lazio_html":
            version = parse_qs(urlparse(base).query)["sv"][0]
            url = base + f"&annoLegge={year}"
            for number in range(1, 101):
                suffix = "&invia=+Cerca+" if number == 1 else f"&pg={number}"
                page = _decode_text_bytes(self.get_bytes(url + suffix))
                for num, date, link, title in re.findall(
                    r"Legge n(?:&deg;|°)\s*(\d+) del ([^<]+)<br\s*/?>\s*"
                    rf"<a href='(\?vw=leggiregionalidettaglio&amp;id=\d+&amp;sv={version})'[^>]*>(.*?)</a>",
                    page, re.S | re.I,
                ):
                    yield _law(config, date, num, title, urljoin(base, html.unescape(link)))
                if "Pagina avanti" not in page:
                    break

        elif config.adapter == "sardegna_akn":
            for number in range(100):
                url = base + f"search?page={number}&size=100&year={year}&actType=LEGGE_REGIONALE"
                result = json.loads(self.get_bytes(url))
                if result["number"] != number:
                    raise ValueError("unexpected Sardegna result page")
                for law in result["content"]:
                    if law["actType"] != "LEGGE_REGIONALE":
                        continue
                    if not re.fullmatch(r"[a-f0-9-]{36}", law["id"]):
                        raise ValueError("invalid Sardegna law identifier")
                    date = datetime(*law["date"]).date().isoformat()
                    detail = base + law["id"]
                    yield _law(config, date, str(law["number"]), law["title"], detail,
                               detail + "/rendering", "abrogato" if law["abrogated"] else "vigente",
                               file_type=law["fileType"])
                if result["last"]:
                    break

        elif config.adapter == "bussola_html":
            form = _decode_text_bytes(self.get_bytes(base))
            prefix = "ctl00$ContentPlaceHolder1$"
            page = _decode_text_bytes(self.post_bytes(base, {
                **_form_state(form), prefix + "cmbAnno": str(year), prefix + "btnInvia": "Avvia la Ricerca",
            }))
            for number in range(1, 101):
                for row, cells in _table_rows(page):
                    link = re.search(r'href="(LeggeNavscroll.aspx\?id=\d+)">(.*?)</a>', row, re.S)
                    if link and len(cells) >= 6 and cells[3] == "Legge":
                        date = _normalize_iso_date(cells[1])
                        if date and not date.startswith(str(year)):
                            # Bussola lists LR 32 and 33/2022 with a date of 01/01/2023.
                            logger.warning("Skipping inconsistent Puglia law %s/%s dated %s (%s)",
                                           cells[0], year, date, link[1])
                            continue
                        yield _law(config, cells[1], cells[0], link[2], urljoin(base, link[1]),
                                   status="abrogato" if cells[5] else "vigente")
                link_target = f"Link{number + 1}"
                if f'id="ContentPlaceHolder1_{link_target}"' not in page:
                    break
                page = _decode_text_bytes(self.post_bytes(
                    urljoin(base, "RisultatiRicerca.aspx"), _form_state(page, prefix + link_target)
                ))

        elif config.adapter == "campania_html":
            self.get_bytes(base)  # The first visit sets the search session cookie.
            page = _decode_text_bytes(self.post_bytes(urljoin(base, "_searchCompute.php"), {
                "src_year": str(year), "limit": "99", "pgCode": "G19I231",
                "src_index_type": "Leggi_Regionali", "searchInPage": "ricerca-avanzata.php",
                "order_by": "desc", "search_testo": "all",
            }))
            total = re.search(r"Totale documenti\s+(\d+)", _html_label(page))
            count = 0
            for number in range(1, 101):
                for link, label, title in re.findall(
                    r'<h3><a href="([^"]+)"[^>]*>(.*?)</a></h3>\s*<blockquote>\s*<p>(.*?)</p>',
                    page, re.S | re.I,
                ):
                    if not link.startswith(base + "item.php?") or "id_doc_type=1&" not in link:
                        continue
                    if match := _DEMETRA_NUM_RE.search(label):
                        count += 1
                        yield _law(config, label, match[1], title.split("<a ")[0], html.unescape(link),
                                   status="abrogato" if "abrogat" in label.lower() else "vigente")
                next_page = re.search(r'href="([^"]+)"[^>]+title="Vai alla pagina successiva"', page)
                if not next_page:
                    break
                url = urljoin(base, html.unescape(next_page[1]))
                if not url.startswith(base) or f"n_pagina={number + 1}" not in url:
                    raise ValueError("unexpected Campania pagination")
                page = _decode_text_bytes(self.get_bytes(url))

            if total and int(total[1]) != count:
                raise ValueError(f"incomplete Campania catalog for {year}")

        elif config.adapter == "affassweb_html":
            page = _decode_text_bytes(self.get_bytes(base + f"Cronologico/{year}.asp"))
            for link, label, title in re.findall(
                r'href="([^"]*insieme\.asp\?[^"]+)">([^<]+)</a></b><br\s*/?>(.*?)</p>',
                page, re.S | re.I,
            ):
                query = parse_qs(urlparse(html.unescape(link)).query)
                path = query["passo"][0]
                if not re.fullmatch(rf"\.\./abruzzo_lr/{year}/lr\d+\.htm", path, re.I):
                    continue
                yield _law(config, label, query["numero"][0], title.split("&nbsp;")[0],
                           urljoin(base, path), status="abrogato" if "abrogata" in title.lower() else "vigente")

        elif config.adapter == "atticonsiglio_html":
            page = self._basilicata_year(base, year)
            for number in range(1, 101):
                for row, cells in _table_rows(page):
                    select = re.search(r"Select\$(\d+)", row)
                    if select and len(cells) == 6 and cells[3] == "Legger":
                        yield _law(config, cells[2], cells[1], cells[5], base,
                                   status=_normalize_vigenza(cells[4]), results_page=number, row=int(select[1]))
                page_target = "Page$" + str(number + 1)
                if page_target + "&#39;" not in page:
                    break
                page = _decode_text_bytes(self._basilicata_post(base, page, year, page_target))

    def _basilicata_year(self, url: str, year: int) -> str:
        form = _decode_text_bytes(self.get_bytes(url))
        return _decode_text_bytes(self.post_bytes(url, {
            **_form_state(form), "ctl00$MainContent$DDLAnno": str(year),
            "ctl00$MainContent$DDLRisultati": "30",
            "ctl00$MainContent$BtnEseguiRicercaLeggi": "Esegui ricerca leggi »",
        }))

    def _basilicata_post(self, url: str, page: str, year: int, argument: str) -> bytes:
        return self.post_bytes(url, {
            **_form_state(page, "ctl00$MainContent$GVElenco", argument),
            "ctl00$MainContent$DDLAnno": str(year), "ctl00$MainContent$DDLRisultati": "30",
        })

    def _fetch_law(self, config: JurisdictionConfig, entry: CatalogEntry) -> ParsedAct:
        url = entry.source_text_url
        doc_date = entry.doc_date
        if not url or not doc_date:
            raise ValueError(f"incomplete law metadata: {entry.item_id}")
        if config.adapter == "atticonsiglio_html":
            year = int(doc_date[:4])
            key = (url, year, entry.extra["results_page"])
            if self._basilicata_results is None or self._basilicata_results[0] != key:
                page = self._basilicata_year(url, year)
                for number in range(2, entry.extra["results_page"] + 1):
                    page = _decode_text_bytes(self._basilicata_post(url, page, year, "Page$" + str(number)))
                self._basilicata_results = (key, page)
            page = self._basilicata_results[1]
            raw = self._basilicata_post(url, page, year, "Select$" + str(entry.extra["row"]))
            # A new row on the portal can change the selection between discovery and fetch.
            detail = _decode_text_bytes(raw).split('id="MainContent_LblLegge"')[-1]
            header = _html_label(detail.split("<body")[-1])[:250]
            match = _DEMETRA_NUM_RE.search(header.replace("n.,", "n. "))
            # The title may cite an older law with a numeric date.
            date = _normalize_iso_date(header[:match.start()]) if match else None
            if not match or match[1] != entry.doc_number or date != entry.doc_date:
                raise ValueError(f"unexpected Basilicata selection for {entry.item_id}")
        elif config.adapter == "sardegna_akn" and entry.extra["file_type"] != "AKN":
            raise _MetadataOnly("Sardegna: rendering AKN non disponibile")
        else:
            raw = self.get_bytes(url)
        page = _decode_text_bytes(raw)
        if config.adapter == "affassweb_html":
            frame = re.search(r'<iframe name="articolo" src="([^"]+)"', page, re.I)
            if frame:
                detail = url.removesuffix(".htm") + "/Articolato.asp"
                if urljoin(url, frame[1]).lower() != detail.lower():
                    raise ValueError("unexpected Abruzzo article frame")
                raw = self.get_bytes(detail)
                page = _decode_text_bytes(raw)
                entry = replace(entry, source_text_url=detail)
        try:
            articles = _law_articles(config.slug, page)
        except (_NoArticles, _MetadataOnly) as exc:
            if config.slug == "lazio" and "contenuto_legge" in page:
                # The historical search assigns different IDs to the same laws.
                year = int(doc_date[:4])
                if year not in self._lazio_history:
                    historical = replace(config, portal_url=config.portal_url.replace("sv=vigente", "sv=storico"))
                    self._lazio_history[year] = {law.urn: law for law in self._annual_laws(historical, year)}
                law = self._lazio_history[year].get(entry.urn)
                if not law or not law.source_text_url:
                    raise
                original = law.source_text_url
                notice = _html_label(page).lower()
                status = "abrogato" if "legge abrogata" in notice or "abrogata da" in notice else "storico"
            elif config.slug == "umbria" and "abrogazione" in page.lower():
                # Both the print and interactive views link to the earliest version.
                links = re.findall(r'href="(\?[^"]*datafine=\d{8})"', html.unescape(page))
                params = parse_qs(urlparse(url).query)
                if not links or not (params.keys() & {"id", "file"}):
                    raise
                original = urljoin(url, min(links, key=lambda link: link[-8:]))
                query = parse_qs(urlparse(original).query)
                query.pop("datafine", None)
                if query != params:
                    raise ValueError("unexpected Umbria historical link") from exc
                status = "abrogato"
            else:
                raise
            raw = self.get_bytes(original)
            articles = _law_articles(config.slug, _decode_text_bytes(raw))
            entry = replace(entry, source_text_url=original, vigenza_status=status,
                            extra={**entry.extra, "version": "originale"})
        if config.slug == "friuli-venezia-giulia" and len(articles) == 1 and articles[0][0] == "unico":
            if re.match(r"\(\s*ABROGATO\s*\)", articles[0][1], re.I):
                target = re.search(r"""title="TESTO STORICO" href="javascript:__doPostBack\('([^']+)'""",
                                   html.unescape(page))
                if not target:
                    raise _MetadataOnly("LexView: articolo unico abrogato senza testo storico")
                raw = self.post_bytes(url, _form_state(page, target[1]))
                articles = _law_articles(config.slug, _decode_text_bytes(raw))
                if re.match(r"\(\s*ABROGATO\s*\)", articles[0][1], re.I):
                    raise ValueError("LexView did not return the historical text")
                entry = replace(entry, vigenza_status="abrogato", extra={**entry.extra, "version": "originale"})
        return _html_act(config, entry, raw, articles)

    def _discover_demetra_html(
        self,
        config: JurisdictionConfig,
        *,
        since_year: int | None = None,
        until_year: int | None = None,
        max_items: int | None = None,
    ) -> list[CatalogEntry]:
        assert config.demetra_html is not None
        demetra = config.demetra_html
        current_year = datetime.now(timezone.utc).year
        start_year = max(demetra.min_year, since_year or demetra.min_year)
        end_year = min(current_year, until_year or current_year)

        # Warm session cookie on Demetra leggi area page.
        self.get_bytes(urljoin(demetra.base_url, demetra.warm_path))

        entries: list[CatalogEntry] = []
        seen_urns: set[str] = set()
        search_url = urljoin(demetra.base_url, demetra.search_path)

        for year in range(end_year, start_year - 1, -1):
            payload = dict(demetra.search_extra_params)
            payload["anno_da"] = str(year)
            payload["anno_a"] = str(year)
            html_bytes = self.post_bytes(search_url, payload)
            page_entries, next_url = parse_demetra_search_results(
                _decode_text_bytes(html_bytes), demetra.base_url, config
            )
            page_num = 1
            max_pages = 200
            while True:
                added_this_page = 0
                for item in page_entries:
                    if item.urn not in seen_urns:
                        seen_urns.add(item.urn)
                        entries.append(item)
                        added_this_page += 1
                        if max_items is not None and len(entries) >= max_items:
                            return entries
                if not next_url or added_this_page == 0 or page_num >= max_pages:
                    break
                page_num += 1
                next_bytes = self.get_bytes(next_url)
                page_entries, next_url = parse_demetra_search_results(
                    _decode_text_bytes(next_bytes), demetra.base_url, config
                )
        return entries

    def _discover_akm_portal(
        self,
        config: JurisdictionConfig,
        *,
        since_year: int | None = None,
        until_year: int | None = None,
        max_items: int | None = None,
    ) -> list[CatalogEntry]:
        assert config.akm_portal is not None
        portal = config.akm_portal
        current_year = datetime.now(timezone.utc).year
        start_year = max(portal.min_year, since_year or portal.min_year)
        end_year = min(current_year, until_year or current_year)

        entries: list[CatalogEntry] = []
        seen_urns: set[str] = set()
        search_url = urljoin(portal.base_url, portal.search_path)

        for year in range(end_year, start_year - 1, -1):
            # The portal retains the hit-page offset across searches in the same session.
            self.session.cookies.clear()
            self.get_bytes(portal.base_url)
            payload = dict(portal.search_extra_params)
            payload[portal.search_year_param] = str(year)
            page = _decode_text_bytes(self.post_bytes(search_url, payload))
            total = re.search(r"La ricerca ha prodotto\s+(\d+)", page)
            before = len(entries)
            for _ in range(200):
                page_entries, next_url = parse_akm_search_results(page, portal.base_url, config)
                added = False
                for item in page_entries:
                    if item.doc_date and int(item.doc_date[:4]) != year:
                        raise ValueError(f"unexpected {config.name} catalog entry for {year}: {item.urn}")
                    if item.urn not in seen_urns:
                        seen_urns.add(item.urn)
                        entries.append(item)
                        added = True
                        if max_items is not None and len(entries) >= max_items:
                            return entries
                if not next_url or not added:
                    break
                page = _decode_text_bytes(self.get_bytes(next_url))
            if total and int(total[1]) != len(entries) - before:
                raise ValueError(f"incomplete {config.name} catalog for {year}")
            if not total and (next_url or len(entries) == before):
                if not re.search(r"Nessun[oa]? (?:risultat[oi]|document[oi])", _html_label(page), re.I):
                    raise ValueError(f"unverified {config.name} catalog for {year}")
        return entries

    def fetch_and_parse(self, entry: CatalogEntry, config: JurisdictionConfig) -> ParsedAct:
        if config.min_year is not None:
            return self._fetch_law(config, entry)

        if config.adapter == "mfr_xml":
            if not entry.source_text_url:
                raise ValueError(f"missing URNTESTO for {entry.item_id}")
            raw_bytes = self.get_bytes(entry.source_text_url)
            text = _decode_text_bytes(raw_bytes)
            articles = parse_plain_text_articles(text)
            raw_sha = hashlib.sha256(raw_bytes).hexdigest()
            bur_date, bur_number = _trento_bur(text) if config.slug == "trento" else (None, None)
            akn_xml = build_akn3_xml(
                entry, articles, config=config, raw_sha256=raw_sha,
                bur_date=bur_date, bur_number=bur_number,
            )
            return ParsedAct(
                entry=entry,
                bur_date=bur_date,
                bur_number=bur_number,
                articles=articles,
                akn_xml=akn_xml,
                raw_payload=raw_bytes,
                raw_ext="txt",
                raw_sha256=raw_sha,
                vigenza_status=entry.vigenza_status,
                text_complete=bool(articles),
            )

        if config.adapter == "akm_portal":
            assert config.akm_portal is not None
            page_url = entry.source_page_url or urljoin(
                config.akm_portal.base_url,
                config.akm_portal.article_path_template.format(urn=entry.urn),
            )
            article_html = _decode_text_bytes(self.get_bytes(page_url))
            akm_url = extract_akm_download_url(
                article_html,
                config.akm_portal.base_url,
                download_prefix=config.akm_portal.download_path_prefix,
            )
            if not akm_url and config.slug in {"toscana", "liguria"}:
                if "caricamento del documento fallito" in article_html or (
                    entry.urn.startswith("urn:rt:regione.toscana:altrefonti:") and 'id="NIR"' in article_html
                ):
                    raise _MetadataOnly(f"{config.name}: scheda senza testo strutturato")
            if not akm_url:
                raise ValueError(f"no .akm download link found on {page_url}")
            akm_bytes = self.get_bytes(akm_url)
            return parse_akm_document(akm_bytes, config=config, entry=entry, source_url=akm_url)

        if config.adapter == "demetra_html":
            demetra_url = entry.source_page_url or entry.source_text_url
            if not demetra_url:
                raise ValueError(f"missing Demetra article URL for {entry.item_id}")
            html_bytes = self.get_bytes(demetra_url)
            parsed = parse_demetra_html(html_bytes, config=config, entry=entry, source_url=demetra_url)
            if parsed.articles:
                return parsed
            page = _decode_text_bytes(html_bytes)
            # Some repeals are recorded only in the editorial note under a "vigente" banner.
            repealed = parsed.vigenza_status == "abrogato" or bool(
                re.search(r'class="ndr_mod"[^>]*>\s*\(Legge abrogata da', page, re.I)
            )
            if repealed:
                link = re.search(r'href="(articolo\?[^"]+)"[^>]*>\s*Testo orig\.', page)
                if link:
                    original = urljoin(demetra_url, html.unescape(link[1]))
                    params = parse_qs(urlparse(original).query)
                    if params.get("urn") != parse_qs(urlparse(demetra_url).query).get("urn"):
                        raise ValueError("Demetra historical link belongs to another act")
                    if not params.get("dl"):
                        raise _MetadataOnly("Demetra: testo abrogato, percorso originale vuoto")
                    if not params["dl"][0].lower().endswith(".xml"):
                        raise ValueError("unexpected Demetra historical document format")
                    raw = self.get_bytes(original)
                    historic = parse_demetra_html(raw, config=config, entry=parsed.entry, source_url=original)
                    if not historic.articles and b"Documento non trovato" in raw:
                        raise _MetadataOnly("Demetra: testo abrogato, originale non trovato")
                    if historic.articles and historic.entry.urn == parsed.entry.urn:
                        resolved = replace(historic.entry, vigenza_status="abrogato",
                                           extra={**entry.extra, "version": "originale"})
                        xml = build_akn3_xml(resolved, historic.articles, config=config,
                                             bur_date=historic.bur_date, bur_number=historic.bur_number,
                                             raw_sha256=historic.raw_sha256)
                        return replace(historic, entry=resolved, akn_xml=xml, vigenza_status="abrogato")
                elif re.search(r'id="doc_tes_contenuto">\s*</div>', page):
                    raise _MetadataOnly("Demetra: testo abrogato senza originale")
            if "Documento Finanziario:" in page and re.search(r'id="doc_tes_contenuto">\s*</div>', page):
                raise _MetadataOnly("Demetra: documento finanziario senza articolato")
            raise ValueError(f"no extractable articles for {entry.item_id}")

        if config.adapter == "arianna_csv":
            arianna_articles: list[tuple[str, str]] = []
            raw_bytes = b""
            raw_ext = "html"
            resolved_entry = entry
            rest_url = str(entry.extra["rest_text_url"]) if entry.extra.get("rest_text_url") else ""
            if entry.source_page_url:
                try:
                    raw_bytes = self.get_bytes(
                        entry.source_page_url,
                        timeout=(5.0, 10.0) if rest_url else None,
                    )
                    arianna_articles = parse_arianna_html(raw_bytes)
                except requests.RequestException as exc:
                    if not rest_url:
                        raise
                    logger.warning(
                        "Arianna HTML fetch failed for %s (%s); falling back to REST plain text",
                        entry.item_id,
                        exc,
                    )
            if not arianna_articles and rest_url:
                raw_bytes = self.get_bytes(rest_url)
                raw_ext = "txt"
                resolved_entry = replace(entry, source_format="txt", source_text_url=rest_url)
                cleaned = clean_arianna_rest_text(_decode_text_bytes(raw_bytes))
                arianna_articles = parse_plain_text_articles(cleaned)
            if not arianna_articles:
                raise ValueError(f"no extractable articles for {entry.item_id}")
            arianna_sha: str | None = (
                hashlib.sha256(raw_bytes).hexdigest() if raw_bytes else None
            )
            akn_xml = build_akn3_xml(
                resolved_entry, arianna_articles, config=config, raw_sha256=arianna_sha
            )
            return ParsedAct(
                entry=resolved_entry,
                articles=arianna_articles,
                akn_xml=akn_xml,
                raw_payload=raw_bytes or None,
                raw_ext=raw_ext,
                raw_sha256=arianna_sha,
                vigenza_status=resolved_entry.vigenza_status,
                text_complete=bool(arianna_articles),
            )

        raise ValueError(f"unsupported regional adapter: {config.adapter}")


def _filter_entries_by_year(
    entries: list[CatalogEntry],
    *,
    since_year: int | None,
    until_year: int | None,
) -> list[CatalogEntry]:
    if since_year is None and until_year is None:
        return entries
    filtered: list[CatalogEntry] = []
    for item in entries:
        year = int(item.doc_date[:4]) if item.doc_date and item.doc_date[:4].isdigit() else None
        if year is None:
            filtered.append(item)
            continue
        if since_year is not None and year < since_year:
            continue
        if until_year is not None and year > until_year:
            continue
        filtered.append(item)
    return filtered


# ---------------------------------------------------------------------------
# SQLite WAL Resumable Archive
# ---------------------------------------------------------------------------


def _init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS sync_state (
            jurisdiction TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            checked_at TEXT,
            catalog_count INTEGER NOT NULL DEFAULT 0,
            complete_count INTEGER NOT NULL DEFAULT 0,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS acts (
            item_id TEXT PRIMARY KEY,
            jurisdiction TEXT NOT NULL,
            ente_tipo TEXT NOT NULL,
            ente_slug TEXT NOT NULL,
            urn TEXT NOT NULL,
            act_type TEXT,
            doc_date TEXT,
            doc_number TEXT,
            pub_date TEXT,
            bur_date TEXT,
            bur_number TEXT,
            title TEXT,
            vigenza_status TEXT,
            source_priority TEXT NOT NULL,
            license TEXT NOT NULL,
            source_page_url TEXT,
            source_text_url TEXT,
            source_format TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            relative_path TEXT,
            sha256 TEXT,
            size_bytes INTEGER,
            raw_relative_path TEXT,
            raw_sha256 TEXT,
            articles INTEGER,
            text_complete INTEGER NOT NULL DEFAULT 0,
            s3_urn TEXT,
            s3_match_method TEXT,
            metadata_json TEXT,
            error TEXT,
            updated_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_regioni_acts_jur_status ON acts(jurisdiction, status);
        CREATE INDEX IF NOT EXISTS idx_regioni_acts_urn ON acts(urn);
        CREATE INDEX IF NOT EXISTS idx_regioni_acts_reconcile ON acts(ente_slug, doc_date, doc_number);
        """
    )
    return db


def _write_bytes_atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(payload)
            stream.flush()
            stream.close()
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)


def verify_archive(destination: Path) -> dict[str, Any]:
    """Verify SHA-256 checksums of all archived XML (and raw) files on disk."""
    destination = Path(destination)
    db_path = destination / "archive.sqlite"
    if not db_path.is_file():
        return {"checked": 0, "damaged": 0, "requeued": []}
    checked = 0
    requeued: list[str] = []
    with _init_db(db_path) as db:
        rows = db.execute(
            "SELECT item_id, relative_path, sha256, raw_relative_path, raw_sha256 "
            "FROM acts WHERE status='complete'"
        ).fetchall()
        for row in rows:
            checked += 1
            xml_ok = archive_sha256(destination, row["relative_path"]) == row["sha256"]
            raw_ok = (
                True
                if not row["raw_relative_path"]
                else archive_sha256(destination, row["raw_relative_path"]) == row["raw_sha256"]
            )
            if not (xml_ok and raw_ok):
                requeued.append(row["item_id"])
                db.execute(
                    "UPDATE acts SET status='pending', error='checksum mismatch', updated_at=? WHERE item_id=?",
                    (_utc_now(), row["item_id"]),
                )
        if requeued:
            db.commit()
    return {"checked": checked, "damaged": len(requeued), "requeued": requeued}


def archive(
    destination: Path,
    *,
    jurisdictions: Sequence[str] = DEFAULT_JURISDICTIONS,
    since_year: int | None = None,
    until_year: int | None = None,
    max_items: int | None = None,
    verify: bool = False,
    request_interval: float = DEFAULT_REQUEST_INTERVAL,
    client: RegioniClient | None = None,
) -> dict[str, Any]:
    """Run or resume regional legislation acquisition into ``destination/archive.sqlite``."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)

    invalid = [j for j in jurisdictions if j not in JURISDICTIONS]
    if invalid:
        raise ValueError(f"unknown regional jurisdictions: {invalid}")

    (destination / "SOURCE_CONDITIONS.md").write_text(
        render_source_conditions(jurisdictions), encoding="utf-8"
    )
    verification_report = verify_archive(destination) if verify else None
    active_client = client or RegioniClient(request_interval=request_interval)
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")

    acquired_this_run: dict[str, int] = {j: 0 for j in jurisdictions}
    errors: list[dict[str, Any]] = []

    try:
        reclassified = db.execute(
            "UPDATE acts SET status='metadata_only', text_complete=0, error='No article text', updated_at=? "
            "WHERE status='complete' AND (COALESCE(articles,0)=0 OR text_complete=0) "
            "RETURNING jurisdiction",
            (_utc_now(),),
        ).fetchall()
        for slug in {row["jurisdiction"] for row in reclassified}:
            db.execute(
                "UPDATE sync_state SET status=CASE WHEN status='complete' THEN 'partial' ELSE status END, "
                "complete_count=(SELECT COUNT(*) FROM acts WHERE jurisdiction=? AND status='complete') "
                "WHERE jurisdiction=?",
                (slug, slug),
            )
        db.commit()
        for slug in jurisdictions:
            config = JURISDICTIONS[slug]
            try:
                entries = active_client.discover_catalog(
                    config,
                    since_year=since_year,
                    until_year=until_year,
                    max_items=max_items,
                )
            except Exception as exc:
                logger.error("Regional discovery failed for %s: %s", slug, exc)
                errors.append({"jurisdiction": slug, "stage": "discovery", "error": str(exc)})
                db.execute(
                    "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,?)",
                    (
                        slug, "failed", _utc_now(), 0,
                        db.execute(
                            "SELECT COUNT(*) FROM acts WHERE jurisdiction=? AND status='complete'", (slug,)
                        ).fetchone()[0],
                        str(exc),
                    ),
                )
                db.commit()
                continue

            for entry in entries:
                db.execute(
                    """
                    INSERT OR IGNORE INTO acts (
                        item_id, jurisdiction, ente_tipo, ente_slug, urn, act_type,
                        doc_date, doc_number, pub_date, title, vigenza_status,
                        source_priority, license, source_page_url, source_text_url,
                        source_format, status, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                    """,
                    (
                        entry.item_id,
                        config.slug,
                        config.ente_tipo,
                        config.ente_slug,
                        entry.urn,
                        entry.act_type,
                        entry.doc_date,
                        entry.doc_number,
                        entry.pub_date,
                        entry.title,
                        entry.vigenza_status,
                        config.source_priority,
                        config.license_name,
                        entry.source_page_url,
                        entry.source_text_url,
                        entry.source_format,
                        _utc_now(),
                    ),
                )
            db.commit()

            for entry in entries:
                existing = db.execute(
                    "SELECT status, relative_path, size_bytes, raw_relative_path FROM acts WHERE item_id=?",
                    (entry.item_id,),
                ).fetchone()
                if (
                    existing
                    and existing["status"] == "complete"
                    and existing["relative_path"]
                    and matches_archive_size(destination / existing["relative_path"], existing["size_bytes"])
                    and (
                        not existing["raw_relative_path"]
                        or (destination / existing["raw_relative_path"]).is_file()
                    )
                ):
                    continue

                try:
                    parsed = active_client.fetch_and_parse(entry, config)
                    stem = _safe_filename(parsed.entry.item_id)
                    rel_xml = f"xml/{config.slug}/{stem}.xml"
                    xml_path = destination / rel_xml
                    _write_bytes_atomic(xml_path, parsed.akn_xml)
                    xml_sha = hashlib.sha256(parsed.akn_xml).hexdigest()

                    rel_raw: str | None = None
                    raw_sha: str | None = parsed.raw_sha256
                    if parsed.raw_payload is not None and parsed.raw_ext:
                        rel_raw = f"raw/{config.slug}/{stem}.{parsed.raw_ext}"
                        _write_bytes_atomic(destination / rel_raw, parsed.raw_payload)
                        raw_sha = raw_sha or hashlib.sha256(parsed.raw_payload).hexdigest()

                    text_complete = bool(parsed.articles) and parsed.text_complete
                    db.execute(
                        """
                        UPDATE acts SET
                            urn=?, act_type=?, doc_date=?, doc_number=?, pub_date=?,
                            bur_date=?, bur_number=?, title=?, vigenza_status=?,
                            source_text_url=?, source_format=?, source_priority=?, status=?,
                            relative_path=?, sha256=?, size_bytes=?,
                            raw_relative_path=?, raw_sha256=?, articles=?,
                            text_complete=?, metadata_json=?, error=?,
                            updated_at=?
                        WHERE item_id=?
                        """,
                        (
                            parsed.entry.urn,
                            parsed.entry.act_type,
                            parsed.entry.doc_date,
                            parsed.entry.doc_number,
                            parsed.entry.pub_date,
                            parsed.bur_date,
                            parsed.bur_number,
                            parsed.entry.title,
                            parsed.vigenza_status,
                            parsed.entry.source_text_url,
                            parsed.entry.source_format,
                            _source_priority(config, parsed.entry),
                            "complete" if text_complete else "metadata_only",
                            rel_xml,
                            xml_sha,
                            len(parsed.akn_xml),
                            rel_raw,
                            raw_sha,
                            len(parsed.articles),
                            int(text_complete),
                            json.dumps(parsed.entry.extra, ensure_ascii=False),
                            None if text_complete else "No article text",
                            _utc_now(),
                            entry.item_id,
                        ),
                    )
                    acquired_this_run[slug] += int(text_complete)
                    db.commit()
                except _MetadataOnly as exc:
                    db.execute(
                        "UPDATE acts SET status='metadata_only', text_complete=0, error=?, updated_at=? WHERE item_id=?",
                        (str(exc), _utc_now(), entry.item_id),
                    )
                    db.commit()
                except Exception as exc:
                    logger.warning("Regional act %s failed: %s", entry.item_id, exc)
                    errors.append(
                        {"jurisdiction": slug, "item_id": entry.item_id, "stage": "fetch", "error": str(exc)}
                    )
                    db.execute(
                        "UPDATE acts SET status='failed', error=?, updated_at=? WHERE item_id=?",
                        (str(exc), _utc_now(), entry.item_id),
                    )
                    db.commit()

            counts = dict(db.execute(
                "SELECT status, COUNT(*) FROM acts WHERE jurisdiction=? GROUP BY status",
                (slug,),
            ))
            complete_count = counts.get("complete", 0)
            incomplete_count = sum(counts.values()) - complete_count
            bounded = since_year is not None or until_year is not None or max_items is not None
            sync_status = "partial" if bounded or incomplete_count or not entries else "complete"
            status_detail = (
                f"{incomplete_count} archived acts without complete text"
                if incomplete_count else None
            )
            db.execute(
                "INSERT OR REPLACE INTO sync_state VALUES (?,?,?,?,?,?)",
                (
                    slug,
                    sync_status,
                    _utc_now(),
                    len(entries),
                    complete_count,
                    status_detail,
                ),
            )
            db.commit()

        totals_by_jur = [
            dict(row)
            for row in db.execute(
                "SELECT jurisdiction, status, COUNT(*) AS count, SUM(articles) AS articles "
                "FROM acts GROUP BY jurisdiction, status ORDER BY jurisdiction, status"
            )
        ]
        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {
                "jurisdictions": list(jurisdictions),
                "since_year": since_year,
                "until_year": until_year,
                "max_items": max_items,
            },
            "source_priority_order": list(SOURCE_PRIORITY_ORDER),
            "acquired_this_run": acquired_this_run,
            "verification": verification_report,
            "errors": errors,
            "sync_state": [
                dict(row)
                for row in db.execute(
                    "SELECT jurisdiction, status, checked_at, catalog_count, complete_count, error "
                    "FROM sync_state ORDER BY jurisdiction"
                )
            ],
            "totals_by_jurisdiction": totals_by_jur,
            "totals": {
                "acts_complete": db.execute(
                    "SELECT COUNT(*) FROM acts WHERE status='complete'"
                ).fetchone()[0],
                "acts_reconciled_s3": db.execute(
                    "SELECT COUNT(*) FROM acts WHERE s3_urn IS NOT NULL"
                ).fetchone()[0],
            },
        }
        write_json(destination / "archive-status.json", summary)
        return summary
    finally:
        if owns_client:
            active_client.session.close()
        db.close()


# ---------------------------------------------------------------------------
# Read-Only Reconciliation with Gazzetta s3
# ---------------------------------------------------------------------------


def _resolve_sqlite_path(path: Path) -> tuple[Path, Path]:
    path = Path(path)
    if path.is_dir():
        return path / "archive.sqlite", path
    return path, path.parent


def _s3_title(title: str) -> str:
    """Compare the original titles without GU references or Demetra amendment lists."""
    title = re.split(r"\(GU 3a Serie Speciale\b", title, maxsplit=1, flags=re.I)[0]
    title = re.split(r"\s+(?:\(1\)\s+)?Testo coordinato con le\b", title, maxsplit=1, flags=re.I)[0]
    title = re.sub(r"^Regolamento (?:regionale recante|concernente)[: ]+[\"«“]", "", title, flags=re.I)
    title = re.sub(r"\blegge regionale n\.\s*(?=\d+/\d{4})", "l.r. ", title, flags=re.I)
    title = re.sub(r"\barticolo\b", "art", title, flags=re.I)
    title = unicodedata.normalize("NFD", title.casefold().replace("º", ""))
    # Ignore broken word spacing, but keep 1/23 distinct from 12/3.
    title = re.sub(r"(?<=\d)\W+(?=\d)", "/", title)
    return re.sub(r"[^\w/]", "", title)


def _s3_type_matches(row: sqlite3.Row, kind: str) -> bool:
    # A decree promulgating a regulation can share its date and number with a law.
    if kind == row["act_type"]:
        return True
    if kind in {
        "DECRETO DEL PRESIDENTE DELLA PROVINCIA",
        "DECRETO DEL PRESIDENTE DELLA GIUNTA PROVINCIALE",
    }:
        return row["jurisdiction"] == "trento" and row["act_type"] == "REGOLAMENTO"
    if kind == "DECRETO DEL PRESIDENTE DELLA GIUNTA REGIONALE":
        return row["act_type"] in ("REGOLAMENTO DELLA GIUNTA", "REGOLAMENTO")
    return False


def _s3_title_method(
    row: sqlite3.Row, meta: Mapping[str, Any], kind: str, reg_root: Path, xml_text: str | None,
) -> str | None:
    """A title alone is insufficient, even when unique in the current archive."""
    slug = meta["ente_slug"]
    if slug and slug != row["ente_slug"]:
        return None
    if not _s3_type_matches(row, kind):
        return None

    if meta["doc_number"]:
        number = _urn_number_token(row["doc_number"])
        if row["act_type"] == "REGOLAMENTO DELLA GIUNTA":
            number = number.removesuffix("/r")
        if number != _urn_number_token(meta["doc_number"]):
            return None
    if slug and meta["doc_date"] and meta["doc_date"] == row["doc_date"]:
        return "ente_date_title"

    if not meta["bur_date"] or not meta["bur_number"]:
        return None
    if not slug:
        # Some provincial decrees name only the shared Trentino-Alto Adige BUR.
        # Require the complete issue and title, never infer Trento from the BUR alone.
        if kind != "DECRETO DEL PRESIDENTE DELLA PROVINCIA" or not s3_has_trentino_bur(xml_text or ""):
            return None
    bur = row["bur_date"], row["bur_number"]
    if row["jurisdiction"] == "trento" and not bur[0] and row["raw_relative_path"]:
        # Older MFR imports retained the BUR only in the original text.
        path = reg_root / row["raw_relative_path"]
        if path.is_file():
            with path.open("rb") as source:
                bur = _trento_bur(_decode_text_bytes(source.read(4096)))
    if bur == (meta["bur_date"], meta["bur_number"]):
        return "bur_title"
    return None


def reconcile_with_s3(
    archive_path: Path,
    gazzetta_archive_path: Path,
    *,
    apply: bool = True,
) -> dict[str, Any]:
    """Associate regional acts with matching Gazzetta ``s3`` acts (read-only on Gazzetta DB).

    Matches by ``nir_urn_candidate`` first, then by ``(ente_slug, doc_date, doc_number)``,
    then by unique title with matching document date or BUR. Never modifies the Gazzetta DB.
    """
    reg_db_path, reg_root = _resolve_sqlite_path(archive_path)
    gaz_db_path, gaz_root = _resolve_sqlite_path(gazzetta_archive_path)
    if not reg_db_path.is_file():
        raise FileNotFoundError(f"regional archive not found: {reg_db_path}")
    if not gaz_db_path.is_file():
        raise FileNotFoundError(f"gazzetta archive not found: {gaz_db_path}")

    reg_uri = f"file:{reg_db_path.as_posix()}?mode=ro" if not apply else None
    reg_db = (
        sqlite3.connect(reg_uri, uri=True)
        if reg_uri is not None
        else _init_db(reg_db_path)
    )
    reg_db.row_factory = sqlite3.Row

    gaz_uri = f"file:{gaz_db_path.as_posix()}?mode=ro"
    gaz_db = sqlite3.connect(gaz_uri, uri=True)
    gaz_db.row_factory = sqlite3.Row

    try:
        reg_rows = reg_db.execute(
            "SELECT item_id, jurisdiction, ente_slug, urn, doc_date, doc_number, "
            "title, act_type, bur_date, bur_number, raw_relative_path "
            "FROM acts WHERE status='complete'"
        ).fetchall()

        by_urn: dict[str, list[sqlite3.Row]] = {}
        by_key: dict[tuple[str, str, str], list[sqlite3.Row]] = {}
        by_title: dict[str, list[sqlite3.Row]] = {}
        target_dates: set[str] = set()
        for row in reg_rows:
            if title := _s3_title(row["title"] or ""):
                by_title.setdefault(title, []).append(row)
            if row["urn"]:
                by_urn.setdefault(row["urn"].casefold(), []).append(row)
            if row["ente_slug"] and row["doc_date"] and row["doc_number"]:
                key = (row["ente_slug"].casefold(), row["doc_date"], _urn_number_token(row["doc_number"]))
                by_key.setdefault(key, []).append(row)
                target_dates.add(row["doc_date"])

        matched: dict[str, tuple[str, str, str]] = {}  # item_id -> (s3_urn, method, jurisdiction)
        title_matches: dict[str, list[tuple[str, str, str]]] = {}
        s3_scanned = 0

        if reg_rows:
            cursor = gaz_db.execute(
                "SELECT url, urn, record FROM acts WHERE series='s3' AND status='complete'"
            )
            for row in cursor:
                s3_scanned += 1
                raw_record = row["record"]
                if not raw_record:
                    continue
                try:
                    rec = json.loads(raw_record)
                except json.JSONDecodeError:
                    continue
                s3_urn = str(row["urn"] or rec.get("urn") or "").strip()
                if not s3_urn:
                    continue

                # A matching title can still identify the BUR when the GU date differs.
                kind = _clean_whitespace(rec.get("type")).upper()
                if not is_normative_act_type(kind):
                    continue
                rec_date = _normalize_iso_date(str(rec.get("date") or ""))
                title_rows = by_title.get(_s3_title(rec.get("title") or ""), [])
                if target_dates and rec_date and rec_date not in target_dates and not title_rows:
                    continue

                xml_text: str | None = None
                rel_path = rec.get("path")
                if rel_path:
                    candidate_xml = gaz_root / str(rel_path)
                    if candidate_xml.is_file():
                        xml_text = candidate_xml.read_text(encoding="utf-8", errors="replace")

                meta = extract_s3_metadata(rec, xml_text)
                candidate_urn = meta.get("nir_urn_candidate")
                if candidate_urn and candidate_urn.casefold() in by_urn:
                    for reg_row in by_urn[candidate_urn.casefold()]:
                        matched.setdefault(
                            reg_row["item_id"],
                            (s3_urn, "nir_urn_candidate", reg_row["jurisdiction"]),
                        )
                    continue

                ente_slug = meta.get("ente_slug")
                if kind == "LEGGE PROVINCIALE" and meta["ente_tipo"] == "regione":
                    kind = "LEGGE REGIONALE"
                doc_date = meta.get("doc_date")
                doc_number = meta.get("doc_number")
                if ente_slug and doc_date and doc_number:
                    key = (ente_slug.casefold(), doc_date, _urn_number_token(doc_number))
                    key_rows = by_key.get(key, [])
                    if kind in {"LEGGE REGIONALE", "LEGGE PROVINCIALE"} or kind.startswith(
                        "DECRETO DEL PRESIDENTE DELLA"
                    ):
                        key_rows = [r for r in key_rows if _s3_type_matches(r, kind)]
                    if len(key_rows) == 1:
                        reg_row = key_rows[0]
                        matched.setdefault(
                            reg_row["item_id"],
                            (s3_urn, "ente_date_number", reg_row["jurisdiction"]),
                        )
                        continue

                candidates = [
                    (reg_row, method) for reg_row in title_rows
                    if (method := _s3_title_method(reg_row, meta, kind, reg_root, xml_text))
                ]
                if len(candidates) == 1:
                    reg_row, method = candidates[0]
                    title_matches.setdefault(reg_row["item_id"], []).append(
                        (s3_urn, method, reg_row["jurisdiction"])
                    )

        # A partial regional backfill can hide competing acts. Never resolve a
        # collision by scan order or replace an exact match with a title match.
        for item_id, options in title_matches.items():
            if len(options) == 1:
                matched.setdefault(item_id, options[0])

        if apply and matched:
            now = _utc_now()
            reg_db.executemany(
                "UPDATE acts SET s3_urn=?, s3_match_method=?, updated_at=? WHERE item_id=?",
                [(s3_urn, method, now, item_id) for item_id, (s3_urn, method, _) in matched.items()],
            )
            reg_db.commit()

        by_jurisdiction: dict[str, int] = {}
        by_method: dict[str, int] = {}
        for _item_id, (_s3_urn, method, jur) in matched.items():
            by_jurisdiction[jur] = by_jurisdiction.get(jur, 0) + 1
            by_method[method] = by_method.get(method, 0) + 1
        matched_by_urn = by_method.get("nir_urn_candidate", 0)

        return {
            "regional_acts_checked": len(reg_rows),
            "s3_acts_scanned": s3_scanned,
            "matched_total": len(matched),
            "reconciled_total": reg_db.execute(
                "SELECT COUNT(*) FROM acts WHERE s3_urn IS NOT NULL"
            ).fetchone()[0],
            "matched_by_urn": matched_by_urn,
            "matched_by_key": len(matched) - matched_by_urn,
            "by_method": by_method,
            "by_jurisdiction": by_jurisdiction,
            "source_priority_order": list(SOURCE_PRIORITY_ORDER),
            "applied": apply,
            "matches": [
                {"item_id": item_id, "s3_urn": s3_urn, "method": method, "jurisdiction": jur}
                for item_id, (s3_urn, method, jur) in sorted(matched.items())[:50]
            ],
        }
    finally:
        gaz_db.close()
        reg_db.close()


# ---------------------------------------------------------------------------
# Record Iterator & CLI Hook
# ---------------------------------------------------------------------------


def iter_records(destination: Path) -> Iterator[dict[str, Any]]:
    """Yield normalized regional legislative records from ``archive.sqlite`` (read-only)."""
    destination = Path(destination)
    db_path = destination / "archive.sqlite"
    if not db_path.is_file():
        return
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute(
            "SELECT * FROM acts WHERE status='complete' ORDER BY jurisdiction, doc_date, item_id"
        ):
            xml_path = destination / row["relative_path"] if row["relative_path"] else None
            xml_text = (
                xml_path.read_text(encoding="utf-8", errors="replace")
                if xml_path and xml_path.is_file()
                else None
            )
            yield {
                "record_type": "regional_act",
                "record_id": row["item_id"],
                "jurisdiction": row["jurisdiction"],
                "ente_tipo": row["ente_tipo"],
                "ente_slug": row["ente_slug"],
                "urn": row["urn"],
                "act_type": row["act_type"],
                "doc_date": row["doc_date"],
                "doc_number": row["doc_number"],
                "pub_date": row["pub_date"],
                "bur_date": row["bur_date"],
                "bur_number": row["bur_number"],
                "title": row["title"],
                "vigenza_status": row["vigenza_status"],
                "source_priority": row["source_priority"],
                "s3_urn": row["s3_urn"],
                "s3_match_method": row["s3_match_method"],
                "license": row["license"],
                "official_url": row["source_page_url"] or row["source_text_url"],
                "source_format": row["source_format"],
                "relative_path": row["relative_path"],
                "raw_relative_path": row["raw_relative_path"],
                "sha256": row["sha256"],
                "raw_sha256": row["raw_sha256"],
                "articles": row["articles"],
                "text_complete": bool(row["text_complete"]),
                "format": "akn-xml",
                "text": xml_text,
            }


def _cli_handler(args: argparse.Namespace) -> int:
    result = archive(
        args.destination,
        jurisdictions=tuple(args.jurisdictions),
        since_year=args.since_year,
        until_year=args.until_year,
        max_items=args.max_items,
        verify=args.verify,
        request_interval=args.request_interval,
    )
    if args.reconcile_s3:
        result["reconcile_s3"] = reconcile_with_s3(
            args.destination,
            args.reconcile_s3,
            apply=True,
        )
        write_json(Path(args.destination) / "archive-status.json", result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 1 if result["errors"] else 0


def configure_cli(subparser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    """Attach regional archive flags and handler to a ``cli.py`` subparser."""
    subparser.add_argument(
        "--destination",
        type=Path,
        default=Path("regioni-archive"),
        help="Destination directory for archive.sqlite, XML files, and status",
    )
    subparser.add_argument(
        "--jurisdictions",
        nargs="+",
        choices=ALL_JURISDICTIONS,
        default=list(DEFAULT_JURISDICTIONS),
        help="Regional/provincial jurisdictions to acquire",
    )
    subparser.add_argument("--since-year", type=int, default=None, help="Earliest act year")
    subparser.add_argument("--until-year", type=int, default=None, help="Latest act year")
    subparser.add_argument(
        "--max-items",
        type=int,
        default=None,
        help="Maximum acts per jurisdiction (useful for smoke tests)",
    )
    subparser.add_argument(
        "--verify",
        action="store_true",
        help="Verify SHA-256 checksums of existing archived files before acquiring",
    )
    subparser.add_argument(
        "--reconcile-s3",
        type=Path,
        default=None,
        help="Optional Gazzetta archive path (read-only) for s3 URN reconciliation",
    )
    subparser.add_argument(
        "--request-interval",
        type=float,
        default=DEFAULT_REQUEST_INTERVAL,
        help="Minimum interval in seconds between HTTP requests",
    )
    subparser.set_defaults(handler=_cli_handler)
    return subparser

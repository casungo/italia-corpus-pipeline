"""Fail-closed imports for important acts missing from predefined collections."""

from __future__ import annotations

import hashlib
import html
import json
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from html.parser import HTMLParser
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock, local

import requests

from .akn import AKN_NS, ELI_NS
from .config import logger

NORMATTIVA = "https://www.normattiva.it"
GAZZETTA_PDF = "https://www.gazzettaufficiale.it/eli/gu/2018/02/20/42/so/8/sg/pdf"
NTC_AMENDMENT_URL = "https://www.gazzettaufficiale.it/eli/id/2023/03/22/23A01847/sg"
NORMATTIVA_COLLECTION = "Fonti supplementari Normattiva"
GAZZETTA_COLLECTION = "Fonti supplementari Gazzetta"
OPENDATA_COLLECTION = "Catalogo integrativo Normattiva"
_CATALOG_CACHE_MAX_AGE_SECONDS = 86_400
_OPENDATA_COMMIT_BATCH = 50
_MAX_CONSECUTIVE_NETWORK_ERRORS = 5

SOURCES = (
    {"code": "047U0001", "date": "1947-12-27", "publication_date": "1947-12-27", "number": "Costituzione", "min_articles": "139", "type": "COSTITUZIONE", "title": "Costituzione della Repubblica italiana", "urn": "urn:nir:stato:costituzione"},
    {"code": "030U1398", "date": "1930-10-19", "publication_date": "1930-10-26", "number": "1398", "min_articles": "100", "type": "REGIO DECRETO", "title": "Codice penale", "urn": "urn:nir:stato:regio.decreto:1930-10-19;1398"},
    {"code": "031U0889", "date": "1931-06-15", "publication_date": "1931-07-17", "number": "889", "min_articles": "25", "type": "LEGGE", "title": "Riordinamento dell'istruzione media tecnica", "urn": "urn:nir:stato:legge:1931-06-15;889"},
    {"code": "035U1071", "date": "1935-06-20", "publication_date": "1935-07-02", "number": "1071", "min_articles": "10", "type": "REGIO DECRETO-LEGGE", "title": "Modifiche ed aggiornamenti al testo unico delle leggi sull'istruzione", "urn": "urn:nir:stato:regio.decreto.legge:1935-06-20;1071"},
    {"code": "042U0262", "date": "1942-03-16", "publication_date": "1942-04-04", "number": "262", "min_articles": "100", "type": "REGIO DECRETO", "title": "Codice civile", "urn": "urn:nir:stato:regio.decreto:1942-03-16;262"},
    {"code": "062U1643", "date": "1962-12-06", "publication_date": "1962-12-12", "number": "1643", "min_articles": "8", "type": "LEGGE", "title": "Istituzione dell'Ente nazionale per l'energia elettrica", "urn": "urn:nir:stato:legge:1962-12-06;1643"},
    {"code": "081U0689", "date": "1981-11-24", "publication_date": "1981-11-30", "number": "689", "min_articles": "60", "type": "LEGGE", "title": "Modifiche al sistema penale", "urn": "urn:nir:stato:legge:1981-11-24;689"},
    {"code": "088G0458", "date": "1988-08-23", "publication_date": "1988-09-12", "number": "400", "min_articles": "20", "type": "LEGGE", "title": "Disciplina dell'attività di Governo", "urn": "urn:nir:stato:legge:1988-08-23;400"},
    {"code": "090G0294", "date": "1990-08-07", "publication_date": "1990-08-18", "number": "241", "min_articles": "20", "type": "LEGGE", "title": "Nuove norme sul procedimento amministrativo", "urn": "urn:nir:stato:legge:1990-08-07;241"},
    {"code": "009G0201", "date": "2009-12-31", "publication_date": "2009-12-31", "number": "196", "min_articles": "30", "type": "LEGGE", "title": "Legge di contabilità e finanza pubblica", "urn": "urn:nir:stato:legge:2009-12-31;196"},
    {"code": "001G0429", "date": "2001-06-06", "publication_date": "2001-10-20", "number": "380", "min_articles": "1", "type": "DECRETO DEL PRESIDENTE DELLA REPUBBLICA", "title": "Testo unico delle disposizioni legislative e regolamentari in materia edilizia", "urn": "urn:nir:stato:decreto.del.presidente.della.repubblica:2001-06-06;380"},
    {"code": "011G0193", "date": "2011-08-01", "publication_date": "2011-09-22", "number": "151", "min_articles": "1", "type": "DECRETO DEL PRESIDENTE DELLA REPUBBLICA", "title": "Regolamento recante semplificazione della disciplina dei procedimenti relativi alla prevenzione degli incendi", "urn": "urn:nir:stato:decreto.del.presidente.della.repubblica:2011-08-01;151"},
    {"code": "006G0171", "date": "2006-04-03", "publication_date": "2006-04-14", "number": "152", "min_articles": "1", "type": "DECRETO LEGISLATIVO", "title": "Norme in materia ambientale", "urn": "urn:nir:stato:decreto.legislativo:2006-04-03;152"},
    {"code": "005G0271", "date": "2005-11-28", "publication_date": "2005-12-01", "number": "246", "min_articles": "10", "type": "LEGGE", "title": "Semplificazione e riassetto normativo per l'anno 2005", "urn": "urn:nir:stato:legge:2005-11-28;246"},
    {"code": "008G0135", "date": "2008-06-25", "publication_date": "2008-06-25", "number": "112", "min_articles": "20", "type": "DECRETO-LEGGE", "title": "Disposizioni urgenti per lo sviluppo economico, la semplificazione, la competitività, la stabilizzazione della finanza pubblica e la perequazione tributaria", "urn": "urn:nir:stato:decreto.legge:2008-06-25;112"},
    {"code": "008G0211", "date": "2008-11-29", "publication_date": "2008-11-29", "number": "185", "min_articles": "15", "type": "DECRETO-LEGGE", "title": "Misure urgenti per il sostegno a famiglie, lavoro, occupazione e impresa e per ridisegnare in funzione anti-crisi il quadro strategico nazionale", "urn": "urn:nir:stato:decreto.legge:2008-11-29;185"},
    {"code": "010G0101", "date": "2010-05-31", "publication_date": "2010-05-31", "number": "78", "min_articles": "20", "type": "DECRETO-LEGGE", "title": "Misure urgenti in materia di stabilizzazione finanziaria e di competitività economica", "urn": "urn:nir:stato:decreto.legge:2010-05-31;78"},
    {"code": "011G0247", "date": "2011-12-06", "publication_date": "2011-12-06", "number": "201", "min_articles": "20", "type": "DECRETO-LEGGE", "title": "Disposizioni urgenti per la crescita, l'equità e il consolidamento dei conti pubblici", "urn": "urn:nir:stato:decreto.legge:2011-12-06;201"},
    {"code": "012G0117", "date": "2012-07-06", "publication_date": "2012-07-06", "number": "95", "min_articles": "10", "type": "DECRETO-LEGGE", "title": "Disposizioni urgenti per la revisione della spesa pubblica con invarianza dei servizi ai cittadini", "urn": "urn:nir:stato:decreto.legge:2012-07-06;95"},
)


class _BodyParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.depth = 0
        self.parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag == "div" and "bodyTesto" in (values.get("class") or "").split():
            self.depth = 1
        elif self.depth:
            self.depth += tag == "div"
            if tag in {"p", "br", "li", "h1", "h2", "h3"}:
                self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if self.depth and tag == "div":
            self.depth -= 1

    def handle_data(self, data: str) -> None:
        if self.depth:
            self.parts.append(data)

    def text(self) -> str:
        return "\n".join(
            line.strip() for line in "".join(self.parts).splitlines() if line.strip()
        )


def _akn_document(source: dict[str, str], articles: list[tuple[str, str]]) -> ET.Element:
    ET.register_namespace("", AKN_NS)
    ET.register_namespace("eli", ELI_NS)
    root = ET.Element(f"{{{AKN_NS}}}akomaNtoso")
    act = ET.SubElement(root, f"{{{AKN_NS}}}act")
    meta = ET.SubElement(act, f"{{{AKN_NS}}}meta")
    identification = ET.SubElement(meta, f"{{{AKN_NS}}}identification")
    work = ET.SubElement(identification, f"{{{AKN_NS}}}FRBRWork")
    ET.SubElement(work, f"{{{AKN_NS}}}FRBRalias", {"name": "urn:nir", "value": source["urn"]})
    proprietary = ET.SubElement(meta, f"{{{AKN_NS}}}proprietary")
    ET.SubElement(proprietary, f"{{{ELI_NS}}}id_local").text = source["code"]
    for name, value in {
        "date_publication": source.get("publication_date"),
        "publisher": source.get("publisher", "Normattiva"),
        "source_url": source.get("url"),
        "date_acquired": source.get("acquired_at"),
    }.items():
        if value:
            ET.SubElement(proprietary, f"{{{ELI_NS}}}{name}").text = value
    preface = ET.SubElement(act, f"{{{AKN_NS}}}preface")
    ET.SubElement(preface, f"{{{AKN_NS}}}docType").text = source["type"]
    ET.SubElement(preface, f"{{{AKN_NS}}}docNumber").text = source["number"]
    ET.SubElement(preface, f"{{{AKN_NS}}}docDate", {"date": source["date"]})
    ET.SubElement(preface, f"{{{AKN_NS}}}docTitle").text = source["title"]
    body = ET.SubElement(act, f"{{{AKN_NS}}}body")
    occurrences: dict[str, int] = {}
    for number, text in articles:
        occurrences[number] = occurrences.get(number, 0) + 1
        suffix = f"_{occurrences[number]}" if occurrences[number] > 1 else ""
        article = ET.SubElement(
            body, f"{{{AKN_NS}}}article", {"eId": f"art_{number}{suffix}"}
        )
        ET.SubElement(article, f"{{{AKN_NS}}}num").text = f"Art. {number}"
        paragraph = ET.SubElement(article, f"{{{AKN_NS}}}paragraph")
        content = ET.SubElement(paragraph, f"{{{AKN_NS}}}content")
        for value in text.splitlines():
            ET.SubElement(content, f"{{{AKN_NS}}}p").text = value
    return root


def _fetch_normattiva_direct_akn(source: dict[str, str]) -> ET.Element:
    from .akn import count_akn_articles, extract_frontmatter
    from .converter import _source_xml_text
    from .normattiva_pipeline import _fetch_direct_akn

    with requests.Session() as session:
        raw = _fetch_direct_akn(
            session,
            f"{source['publication_date']}_{source['code']}_V.xml",
            date.today().isoformat(),
        )
    root = ET.fromstring(_source_xml_text(raw))
    fm = extract_frontmatter(root, "V")
    min_articles = int(source["min_articles"])
    if (
        fm.urn != source["urn"]
        or fm.codice_redazionale != source["code"]
        or count_akn_articles(root) < min_articles
    ):
        raise ValueError(
            f"Direct AKN export for {source['code']} has wrong identity or incomplete articles"
        )
    proprietary = root.find(f".//{{{AKN_NS}}}meta/{{{AKN_NS}}}proprietary")
    if proprietary is not None:
        if proprietary.find(f"{{{ELI_NS}}}source_url") is None:
            ET.SubElement(proprietary, f"{{{ELI_NS}}}source_url").text = (
                f"{NORMATTIVA}/uri-res/N2Ls?{source['urn']}"
            )
        if proprietary.find(f"{{{ELI_NS}}}date_acquired") is None:
            ET.SubElement(proprietary, f"{{{ELI_NS}}}date_acquired").text = (
                datetime.now(timezone.utc).isoformat()
            )
    return root


_ITALIAN_MONTHS = {
    "gennaio": "01", "febbraio": "02", "marzo": "03", "aprile": "04",
    "maggio": "05", "giugno": "06", "luglio": "07", "agosto": "08",
    "settembre": "09", "ottobre": "10", "novembre": "11", "dicembre": "12",
}
_HTML_TITLE_RE = re.compile(
    r"<title[^>]*>\s*(.+?)\s+(\d{1,2})\s+("
    + "|".join(_ITALIAN_MONTHS)
    + r")\s+(\d{4})\s*,\s*n\.?\s*([^\s<]+?)\s*-\s*Normattiva\s*</title>",
    re.IGNORECASE | re.DOTALL,
)
_HTML_META_DESC_RE = re.compile(
    r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE,
)


def _normattiva_type_slug(act_type: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", ".", act_type.lower().strip()).strip(".")
    return cleaned or "atto"


def _parse_normattiva_html_source(
    html_text: str,
    *,
    code: str,
    publication_date: str,
    act_type: str,
    url: str,
) -> dict[str, str]:
    title_match = _HTML_TITLE_RE.search(html_text)
    if not title_match:
        raise ValueError(f"cannot parse act identity from Normattiva HTML title for {code}")
    parsed_type, day_raw, month_raw, year_raw, number = (
        part.strip() for part in title_match.groups()
    )
    resolved_type = parsed_type or act_type or "ATTO"
    iso_date = f"{year_raw}-{_ITALIAN_MONTHS[month_raw.lower()]}-{int(day_raw):02d}"
    desc_match = _HTML_META_DESC_RE.search(html_text)
    title = (
        " ".join(html.unescape(desc_match.group(1)).split())
        if desc_match
        else f"{resolved_type} {iso_date}, n. {number}"
    )
    title = re.sub(rf"\s*\({re.escape(code)}\)\s*$", "", title, flags=re.IGNORECASE).strip()
    urn = f"urn:nir:stato:{_normattiva_type_slug(resolved_type)}:{iso_date};{number}"
    return {
        "code": code,
        "date": iso_date,
        "publication_date": publication_date,
        "number": number,
        "type": resolved_type.upper(),
        "title": title,
        "urn": urn,
        "url": url,
        "acquired_at": datetime.now(timezone.utc).isoformat(),
    }


def _fetch_normattiva_html(
    source: dict[str, str] | None = None,
    *,
    code: str | None = None,
    publication_date: str | None = None,
    act_type: str = "",
) -> ET.Element:
    target_code = code or (source["code"] if source else "")
    target_pub = publication_date or (source["publication_date"] if source else "")
    if not target_code or not target_pub:
        raise ValueError("Normattiva HTML fetch requires code and publication_date")
    with requests.Session() as session:
        detail = session.get(
            f"{NORMATTIVA}/atto/caricaDettaglioAtto",
            params={
                "atto.dataPubblicazioneGazzetta": target_pub,
                "atto.codiceRedazionale": target_code,
            },
            timeout=(30, 120),
        )
        detail.raise_for_status()
        cookies = session.cookies.get_dict()
        detail_text = detail.text
        detail_url = detail.url
    resolved = (
        {**source, "url": detail_url, "acquired_at": datetime.now(timezone.utc).isoformat()}
        if source is not None
        else _parse_normattiva_html_source(
            detail_text,
            code=target_code,
            publication_date=target_pub,
            act_type=act_type,
            url=detail_url,
        )
    )
    matches = re.findall(
        r"showArticle\('([^']+)'[^>]*class=\"numero_articolo\"[^>]*>([^<]+)", detail_text
    )
    unique = list(dict.fromkeys((html.unescape(path), number.strip()) for path, number in matches))
    if not unique:
        raise RuntimeError(f"no current articles found for {target_code}")

    worker = local()
    session_lock = Lock()

    def init_worker() -> None:
        with session_lock:
            worker.session = sessions.enter_context(requests.Session())
        worker.session.cookies.update(cookies)

    def fetch(item: tuple[str, str]) -> tuple[str, str]:
        path, number = item
        response = worker.session.get(
            NORMATTIVA + path, headers={"X-Requested-With": "XMLHttpRequest"}, timeout=(30, 120),
        )
        response.raise_for_status()
        parser = _BodyParser()
        parser.feed(response.text)
        text = parser.text()
        if not text:
            raise RuntimeError(f"empty article {number} for {target_code}")
        return number, text

    with (
        ExitStack() as sessions,
        ThreadPoolExecutor(max_workers=6, initializer=init_worker) as executor,
    ):
        articles = list(executor.map(fetch, unique))
    return _akn_document(resolved, articles)


def _fetch_normattiva(source: dict[str, str]) -> ET.Element:
    if source["code"] == "047U0001":
        return _fetch_normattiva_direct_akn(source)
    try:
        return _fetch_normattiva_direct_akn(source)
    except (requests.RequestException, ET.ParseError, ValueError) as exc:
        logger.warning(
            "Direct AKN unavailable for supplemental %s (%s); falling back to HTML article fetch",
            source["code"], exc,
        )
    return _fetch_normattiva_html(source)


def _fetch_ntc() -> ET.Element:
    from pypdf import PdfReader

    response = requests.get(GAZZETTA_PDF, timeout=(30, 300))
    response.raise_for_status()
    from io import BytesIO
    pages = [page.extract_text() or "" for page in PdfReader(BytesIO(response.content)).pages]
    text = "\n".join(pages)
    marker = "NORME TECNICHE PER LE COSTRUZIONI"
    if marker not in text or len(text) < 100_000:
        raise RuntimeError("Gazzetta NTC PDF is missing or not text-extractable")
    source = {
        "code": "18A00716", "date": "2018-01-17", "number": "NTC 2018",
        "type": "DECRETO MINISTERIALE", "title": "Aggiornamento delle Norme tecniche per le costruzioni",
        "urn": "urn:nir:ministero.infrastrutture.trasporti:decreto:2018-01-17;ntc",
        "publisher": "Gazzetta Ufficiale", "publication_date": "2018-02-20",
        "url": GAZZETTA_PDF, "acquired_at": datetime.now(timezone.utc).isoformat(),
    }
    return _akn_document(source, [("allegato", text[text.index(marker):])])


def fetch_missing_sources(
    article_counts: dict[str, int], destination: Path, known_urns: set[str] | None = None,
) -> list[tuple[str, str, Path]]:
    missing = [
        source for source in SOURCES
        if (source["code"] == "047U0001" and source["urn"] not in (known_urns or set()))
        or (source["code"] != "047U0001"
            and article_counts.get(source["code"], 0) < int(source["min_articles"]))
    ]
    if article_counts.get("18A00716", 0) < 1:
        missing.append({"code": "18A00716"})
    if article_counts.get("23A01847", 0) < 1:
        missing.append({"code": "23A01847"})
    vigente = destination / "vigente"
    originale = destination / "originale"
    vigente.mkdir(parents=True, exist_ok=True)
    originale.mkdir(parents=True, exist_ok=True)
    expected = {f"{source['code']}.xml" for source in SOURCES} | {"18A00716.xml", "23A01847.xml"}
    for directory in (vigente, originale):
        for stale in directory.glob("*.xml"):
            if stale.name not in expected:
                stale.unlink()
                logger.info("Removed stale supplemental %s", stale.name)
    if not missing:
        return []
    for source in missing:
        code = source["code"]
        if code == "23A01847":
            from .gazzetta import Collector

            gazette = destination / "gazzetta"
            acquired = Collector(gazette).acquire_act(NTC_AMENDMENT_URL, "sg")
            if acquired["code"] != code or acquired["articles"] < 1:
                raise ValueError("wrong identity or incomplete NTC 2023 amendment")
            root = ET.parse(gazette / acquired["path"]).getroot()
        else:
            root = _fetch_ntc() if code == "18A00716" else _fetch_normattiva(source)
        articles = sum(1 for _ in root.iter() if _.tag.endswith("}article"))
        logger.info("Supplemental %s: %d articles fetched", code, articles)
        target = originale if code in {"18A00716", "23A01847"} else vigente
        with NamedTemporaryFile(dir=target, suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                ET.ElementTree(root).write(stream, encoding="utf-8", xml_declaration=True)
                stream.close()
                temporary.replace(target / f"{code}.xml")
            finally:
                temporary.unlink(missing_ok=True)
    output = []
    if any(vigente.iterdir()):
        output.append((NORMATTIVA_COLLECTION, "V", vigente))
    if any(originale.iterdir()):
        output.append((GAZZETTA_COLLECTION, "O", originale))
    return output


def _write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        dir=path.parent, suffix=".tmp", mode="w", encoding="utf-8", delete=False,
    ) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(payload, stream, ensure_ascii=False)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def _write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def _load_or_fetch_catalog(
    destination: Path,
    since_year: int,
    deadline_monotonic: float | None,
) -> list[dict]:
    from .normattiva import fetch_opendata_catalog

    cache_path = destination / "catalog.json"
    now = datetime.now(timezone.utc)
    if cache_path.is_file():
        try:
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            fetched_at = datetime.fromisoformat(str(cached["fetched_at"]))
            cached_since = int(cached["since_year"])
            acts = cached["acts"]
            if (
                isinstance(acts, list)
                and cached_since <= since_year
                and (now - fetched_at).total_seconds() < _CATALOG_CACHE_MAX_AGE_SECONDS
            ):
                logger.info("Reusing cached OpenData catalog (%d acts)", len(acts))
                return [entry for entry in acts if int(entry.get("year", 0)) >= since_year]
        except (OSError, ValueError, KeyError, TypeError):
            logger.warning("Discarding invalid OpenData catalog cache %s", cache_path)
    acts = fetch_opendata_catalog(since_year=since_year, deadline_monotonic=deadline_monotonic)
    _write_json_atomic(cache_path, {
        "fetched_at": now.isoformat(),
        "since_year": since_year,
        "acts": acts,
    })
    return acts


def _init_opendata_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db_path)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS acts (
            code TEXT NOT NULL,
            publication_date TEXT NOT NULL,
            year INTEGER NOT NULL,
            act_type TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            xml_path TEXT,
            xml_sha256 TEXT,
            error TEXT,
            PRIMARY KEY (code, publication_date)
        )
        """
    )
    connection.commit()
    return connection


def _sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _parse_checked_at(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)


def _write_opendata_status(
    destination: Path, *, complete: bool, pending: int | None = None, acts: int | None = None,
) -> None:
    payload: dict[str, object] = {
        "complete": complete,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    if pending is not None:
        payload["pending"] = pending
    if acts is not None:
        payload["acts"] = acts
    _write_json_atomic(destination / "status.json", payload)


def fetch_opendata_missing(
    covered_v_pairs: set[tuple[str, str]],
    covered_all_pairs: set[tuple[str, str]],
    destination: Path,
    coverage_date: str,
    *,
    since_year: int = 1861,
    upgrade_abrogati_since_year: int = 2020,
    refresh_days: int = 7,
    workers: int = 4,
    deadline_monotonic: float | None = None,
) -> list[tuple[str, str, Path]]:
    """Acquire acts missing from predefined collections or trapped in Abrogati (in originale)."""
    from .akn import count_akn_articles, extract_frontmatter, parse_akn_xml
    from .converter import SnapshotDeadlineReached, _source_xml_text
    from .normattiva_pipeline import _fetch_direct_akn

    destination.mkdir(parents=True, exist_ok=True)
    vigente = destination / "vigente"
    vigente.mkdir(parents=True, exist_ok=True)

    catalog = _load_or_fetch_catalog(destination, since_year, deadline_monotonic)

    targets: dict[tuple[str, str], tuple[dict, bool]] = {}
    for entry in catalog:
        code = str(entry.get("code") or "").strip()
        pub = str(entry.get("publication_date") or "").strip()
        year = int(entry.get("year") or 0)
        if not code or not pub:
            continue
        key = (code, pub)
        if key not in covered_all_pairs:
            targets[key] = (entry, False)
        elif year >= upgrade_abrogati_since_year and key not in covered_v_pairs:
            targets[key] = (entry, True)

    now = datetime.now(timezone.utc)
    current_year = date.today().year
    pending: list[tuple[dict, bool]] = []
    complete_xml_names: set[str] = set()

    with closing(_init_opendata_db(destination / "opendata.sqlite")) as db:
        existing_rows = {
            (row[0], row[1]): row
            for row in db.execute(
                "SELECT code, publication_date, status, checked_at, xml_path, xml_sha256, error FROM acts"
            ).fetchall()
        }
        for key, (entry, is_abrogati_only) in targets.items():
            code, pub = key
            xml_name = f"{pub}_{code}.xml"
            target_xml = vigente / xml_name
            row = existing_rows.get(key)
            if row is not None:
                _, _, status, checked_at_raw, _, xml_sha256, error = row
                checked_at = _parse_checked_at(checked_at_raw)
                age_days = (now - checked_at).total_seconds() / 86_400 if checked_at else float("inf")
                if status == "complete":
                    max_age = 1 if int(entry.get("year") or 0) >= current_year - 1 else refresh_days
                    if (
                        age_days < max_age
                        and xml_sha256
                        and target_xml.is_file()
                        and _sha256_file(target_xml) == xml_sha256
                    ):
                        complete_xml_names.add(xml_name)
                        continue
                elif age_days < refresh_days and (
                    status == "repealed_only" or (status == "non_akn" and "html_fallback=" in (error or ""))
                ):
                    continue
            pending.append((entry, is_abrogati_only))

        logger.info(
            "OpenData catalog targets=%d cached_complete=%d pending=%d",
            len(targets), len(complete_xml_names), len(pending),
        )

        worker_local = local()
        session_lock = Lock()
        session_stack = ExitStack()

        def init_worker() -> None:
            with session_lock:
                worker_local.session = session_stack.enter_context(requests.Session())

        def fetch_one(item: tuple[dict, bool]) -> tuple[dict, str, str | None, str | None, str | None]:
            entry, is_abrogati_only = item
            code = str(entry["code"])
            pub = str(entry["publication_date"])
            session = worker_local.session
            raw: bytes | None = None
            for attempt in range(1, 3):
                try:
                    raw = _fetch_direct_akn(session, f"{pub}_{code}_V.xml", coverage_date)
                    break
                except requests.HTTPError as exc:
                    status_code = exc.response.status_code if exc.response is not None else None
                    if status_code in {400, 404, 410}:
                        return entry, "non_akn", None, None, f"HTTP {status_code}"
                    if attempt == 2:
                        return entry, "network_error", None, None, str(exc)
                    time.sleep(1.0 * attempt)
                except requests.RequestException as exc:
                    if attempt == 2:
                        return entry, "network_error", None, None, str(exc)
                    time.sleep(1.0 * attempt)
            assert raw is not None
            text: str | None = None
            root: ET.Element | None = None
            akn_error: str | None = None
            try:
                candidate_text = _source_xml_text(raw)
                candidate_root = parse_akn_xml(candidate_text)
                if candidate_root.tag.split("}")[-1] != "akomaNtoso":
                    akn_error = f"unexpected root tag: {candidate_root.tag}"
                else:
                    text = candidate_text
                    root = candidate_root
            except (ET.ParseError, ValueError) as exc:
                akn_error = str(exc)
            if root is None or text is None:
                try:
                    html_root = _fetch_normattiva_html(
                        code=code,
                        publication_date=pub,
                        act_type=str(entry.get("type") or ""),
                    )
                    text = ET.tostring(html_root, encoding="unicode", xml_declaration=True)
                    root = parse_akn_xml(text)
                    logger.info(
                        "Recovered OpenData %s/%s via HTML fallback after AKN error (%s)",
                        pub, code, akn_error,
                    )
                except (requests.RequestException, ET.ParseError, RuntimeError, ValueError) as fb_exc:
                    return entry, "non_akn", None, None, f"{akn_error}; html_fallback={fb_exc}"
            if root.tag.split("}")[-1] != "akomaNtoso":
                return entry, "non_akn", None, None, f"unexpected root tag: {root.tag}"
            fm = extract_frontmatter(root, "V")
            if not fm.urn:
                return entry, "non_akn", None, None, "missing URN"
            if fm.codice_redazionale != code:
                return entry, "non_akn", None, None, f"code mismatch: {fm.codice_redazionale}"
            if count_akn_articles(root) < 1:
                return entry, "non_akn", None, None, "no articles"
            if is_abrogati_only and fm.stato_atto == "abrogato":
                return (
                    entry,
                    "repealed_only",
                    None,
                    None,
                    "repealed in V export; keeping Abrogati original",
                )
            encoded = text.encode("utf-8")
            xml_name = f"{pub}_{code}.xml"
            target_path = vigente / xml_name
            _write_bytes_atomic(target_path, encoded)
            digest = hashlib.sha256(encoded).hexdigest()
            return entry, "complete", str(target_path), digest, None

        consecutive_network_errors = 0
        network_errors = 0
        uncommitted = 0
        processed = 0
        batch_size = max(workers * 4, 20)

        with session_stack, ThreadPoolExecutor(
            max_workers=max(1, workers), initializer=init_worker,
        ) as executor:
            for offset in range(0, len(pending), batch_size):
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    db.commit()
                    _write_opendata_status(
                        destination, complete=False, pending=len(pending) - processed + network_errors,
                    )
                    raise SnapshotDeadlineReached("opendata")
                chunk = pending[offset:offset + batch_size]
                for entry, status, xml_path, xml_sha256, error in executor.map(fetch_one, chunk):
                    processed += 1
                    if status == "network_error":
                        consecutive_network_errors += 1
                        network_errors += 1
                        key = (str(entry["code"]), str(entry["publication_date"]))
                        xml_name = f"{key[1]}_{key[0]}.xml"
                        prior = existing_rows.get(key)
                        if (
                            prior is not None
                            and prior[2] == "complete"
                            and prior[5]
                            and (vigente / xml_name).is_file()
                            and _sha256_file(vigente / xml_name) == prior[5]
                        ):
                            complete_xml_names.add(xml_name)
                        logger.warning(
                            "OpenData fetch network error for %s/%s: %s (%d/%d consecutive)",
                            entry["publication_date"], entry["code"], error,
                            consecutive_network_errors, _MAX_CONSECUTIVE_NETWORK_ERRORS,
                        )
                        if consecutive_network_errors >= _MAX_CONSECUTIVE_NETWORK_ERRORS:
                            db.commit()
                            _write_opendata_status(
                                destination,
                                complete=False,
                                pending=len(pending) - processed + network_errors,
                            )
                            raise RuntimeError(
                                f"OpenData fetch aborted after {consecutive_network_errors} "
                                f"consecutive network errors: {error}"
                            )
                        continue
                    consecutive_network_errors = 0
                    code = str(entry["code"])
                    pub = str(entry["publication_date"])
                    checked_at_iso = datetime.now(timezone.utc).isoformat()
                    db.execute(
                        """
                        INSERT INTO acts(code, publication_date, year, act_type, status, checked_at,
                                         xml_path, xml_sha256, error)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(code, publication_date) DO UPDATE SET
                            year=excluded.year,
                            act_type=excluded.act_type,
                            status=excluded.status,
                            checked_at=excluded.checked_at,
                            xml_path=excluded.xml_path,
                            xml_sha256=excluded.xml_sha256,
                            error=excluded.error
                        """,
                        (
                            code, pub, int(entry.get("year") or 0),
                            str(entry.get("type") or ""),
                            status, checked_at_iso, xml_path, xml_sha256, error,
                        ),
                    )
                    uncommitted += 1
                    if status == "complete":
                        complete_xml_names.add(f"{pub}_{code}.xml")
                    if uncommitted >= _OPENDATA_COMMIT_BATCH:
                        db.commit()
                        uncommitted = 0
            if uncommitted:
                db.commit()

    for stale in vigente.glob("*.xml"):
        if stale.name not in complete_xml_names:
            stale.unlink()
            logger.info("Removed stale OpenData XML %s", stale.name)

    _write_opendata_status(
        destination,
        complete=(network_errors == 0),
        pending=network_errors or None,
        acts=len(complete_xml_names),
    )
    if any(vigente.glob("*.xml")):
        return [(OPENDATA_COLLECTION, "V", vigente)]
    return []

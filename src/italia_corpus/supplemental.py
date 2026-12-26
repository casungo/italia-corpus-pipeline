"""Fail-closed imports for important acts missing from predefined collections."""

from __future__ import annotations

import html
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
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
    {"code": "001G0429", "date": "2001-06-06", "publication_date": "2001-10-20", "number": "380", "min_articles": "1", "type": "DECRETO DEL PRESIDENTE DELLA REPUBBLICA", "title": "Testo unico delle disposizioni legislative e regolamentari in materia edilizia", "urn": "urn:nir:stato:decreto.presidente.repubblica:2001-06-06;380"},
    {"code": "011G0193", "date": "2011-08-01", "publication_date": "2011-09-22", "number": "151", "min_articles": "1", "type": "DECRETO DEL PRESIDENTE DELLA REPUBBLICA", "title": "Regolamento recante semplificazione della disciplina dei procedimenti relativi alla prevenzione degli incendi", "urn": "urn:nir:stato:decreto.presidente.repubblica:2011-08-01;151"},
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
    with requests.Session() as session:
        detail = session.get(
            f"{NORMATTIVA}/atto/caricaDettaglioAtto",
            params={
                "atto.dataPubblicazioneGazzetta": source["publication_date"],
                "atto.codiceRedazionale": source["code"],
            },
            timeout=(30, 120),
        )
        detail.raise_for_status()
        cookies = session.cookies.get_dict()
    matches = re.findall(
        r"showArticle\('([^']+)'[^>]*class=\"numero_articolo\"[^>]*>([^<]+)", detail.text
    )
    unique = list(dict.fromkeys((html.unescape(path), number.strip()) for path, number in matches))
    if not unique:
        raise RuntimeError(f"no current articles found for {source['code']}")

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
            raise RuntimeError(f"empty article {number} for {source['code']}")
        return number, text

    with (
        ExitStack() as sessions,
        ThreadPoolExecutor(max_workers=6, initializer=init_worker) as executor,
    ):
        articles = list(executor.map(fetch, unique))
    return _akn_document({**source, "url": detail.url,
                          "acquired_at": datetime.now(timezone.utc).isoformat()}, articles)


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

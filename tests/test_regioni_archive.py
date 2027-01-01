"""Unit tests for the regional legislation archive (Phase 3 pilot connectors)."""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
import xml.etree.ElementTree as ET
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from italia_corpus.akn import AKN_NS
from italia_corpus.regioni_archive import (
    ALL_JURISDICTIONS,
    DEFAULT_JURISDICTIONS,
    JURISDICTIONS,
    SOURCE_PRIORITY_ORDER,
    CatalogEntry,
    JurisdictionConfig,
    ParsedAct,
    RegioniClient,
    _MetadataOnly,
    archive,
    build_akn3_xml,
    clean_arianna_rest_text,
    configure_cli,
    extract_akm_download_url,
    iter_records,
    parse_akm_document,
    parse_akm_search_results,
    parse_arianna_csv,
    parse_arianna_html,
    parse_ars_act,
    parse_demetra_html,
    parse_demetra_search_results,
    parse_mfr_leggi_xml,
    parse_plain_text_articles,
    reconcile_with_s3,
    render_source_conditions,
    verify_archive,
)

TRENTO_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<LEGGI REGIONE="PROVINCIA TRENTO" VIGENTE="SI" ABROGATO="sitesto">
  <LEGGE>
    <DATAINS>2026-12-20</DATAINS>
    <TIPO>legger</TIPO>
    <TESTO>vigente</TESTO>
    <NUMERO>12</NUMERO>
    <DATA>2026-12-10</DATA>
    <TITOLO>Legge provinciale di bilancio 2027</TITOLO>
    <URNPAGINA>https://www.consiglio.provincia.tn.it/doc/12</URNPAGINA>
    <URNTESTO>https://www.consiglio.provincia.tn.it/doc-txt/CLEX_1001.TXT</URNTESTO>
  </LEGGE>
  <LEGGE>
    <DATAINS>2026-12-22</DATAINS>
    <TIPO>rego</TIPO>
    <TESTO>abrogato</TESTO>
    <NUMERO>68</NUMERO>
    <DATA>2026-12-15</DATA>
    <TITOLO>Regolamento previdenza complementare</TITOLO>
    <URNPAGINA>https://www.consiglio.provincia.tn.it/doc/68</URNPAGINA>
    <URNTESTO>https://www.consiglio.provincia.tn.it/doc-txt/CLEX_41114.TXT</URNTESTO>
  </LEGGE>
</LEGGI>
"""

TRENTO_TXT = (
    "LEGGE PROVINCIALE 10 dicembre 2026, n. 12\r\n"
    "Legge provinciale di bilancio 2027\r\n"
    "Art. 1 Oggetto\r\n"
    "1. La Provincia approva il bilancio.\r\n"
    "Art. 2 bis Disposizioni finanziarie\r\n"
    "1. Gli stanziamenti sono definiti in allegato.\r\n"
)

CALABRIA_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<LEGGI REGIONE="REGIONE CALABRIA" VIGENTE="SI">
  <LEGGE>
    <DATAINS>2026-12-15</DATAINS>
    <DATAPUB>2026-12-03</DATAPUB>
    <TIPO>legger</TIPO>
    <TESTO>vigente</TESTO>
    <NUMERO>41</NUMERO>
    <DATA>2026-12-03</DATA>
    <TITOLO>Disposizioni per la diffusione delle tecniche salvavita</TITOLO>
    <URNPAGINA>http://www.consrc.it/bdf/api/BDF?numero=41&amp;anno=2026</URNPAGINA>
    <URNTESTO>http://www.consrc.it/bdf/api/BDF?numero=41&amp;anno=2026&amp;tipo=TXT</URNTESTO>
  </LEGGE>
</LEGGI>
"""

TOSCANA_SEARCH_HTML = """
<html><body>
<table class="hit_table">
  <tr class="hit_header"><td>Tipo</td><td>Anno</td><td>N.</td><td>TITOLO</td><td>Stato</td></tr>
  <tr>
    <td>Leggi regionali</td><td>2026</td><td>39</td>
    <td><a href="articolo?urndoc=urn:nir:regione.toscana:legge:2026-12-21;39">Agricoltura e sviluppo rurale in Toscana</a></td>
    <td>Vigente</td>
  </tr>
</table>
<a href="hit-page?id_wgt=query_rcn&amp;hlist=next"> Successiva &gt;&gt;</a>
</body></html>
"""

TOSCANA_ARTICLE_HTML = """
<html><body>
  <a href="class/download_doc.php?id=a6d4837f-02a5-11f2-a8f4-005056959b60&amp;ext=akm">Scarica Akoma Ntoso</a>
</body></html>
"""

TOSCANA_AKM = b"""<?xml version="1.0" encoding="UTF-8" standalone="no"?>
<akomaNtoso xmlns="http://www.akomantoso.org/2.0">
  <act xmlns="" contains="originalVersion" name="legge"/>
  <meta xmlns="">
    <publication date="2026-12-28" name="Bollettino Ufficiale" showAs="BUR" number="72"/>
    <identification source="#somebody">
      <FRBRWork>
        <FRBRthis value="/it/legge/2026-12-21/39/main"/>
        <FRBRuri value="/it/legge/2026-12-21/39"/>
        <FRBRdate date="2026-12-21" name="generation"/>
      </FRBRWork>
    </identification>
    <references source="#somebody">
      <original id="ro1" href="/it/legge/regione.toscana/2026-12-21/39/ita@/main" showAs="Original"/>
    </references>
  </meta>
  <preface xmlns="">
    <block name="preface"><docTitle>Agricoltura e sviluppo rurale in Toscana</docTitle></block>
  </preface>
  <body xmlns="">
    <title id="t1">
      <article id="art1">
        <num>Art. 1</num>
        <heading>Consulta permanente</heading>
        <clause>1. E' istituita la Consulta permanente.</clause>
        <clause>2. La Consulta opera presso la Giunta.</clause>
      </article>
      <article id="art2">
        <num>Art. 2</num>
        <heading>Entrata in vigore</heading>
        <clause>1. La presente legge entra in vigore il giorno successivo alla pubblicazione.</clause>
      </article>
    </title>
  </body>
</akomaNtoso>
"""

PIEMONTE_CSV = (
    '"DATAINS";"DATAPUB";"TIPO";"TESTO";"NUMERO";"DATA";"TITOLO";"URNPAGINA";"URNTESTO"\n'
    '"2026-02-02";"2026-01-30";"legger";"vigente";"1";"2026-01-29";'
    '"Sviluppo della ricerca applicata nel comparto sanitario.";'
    '"http://arianna.cr.piemonte.it/iterlegcoordweb/dettaglioLegge.do?urnLegge=urn:nir:regione.piemonte:legge:2026;1";'
    '"http://serviziweb.csi.it/normacatsrvrest/rest/normacat/testo?anno=2026&numero=1&tipo=legge"\n'
).encode("utf-8")

PIEMONTE_HTML = """
<html><body>
<div class="NIR"><div class="LeggeRegionale"><div class="articolato" id="articolato">
  <div class="articolo">
    <div class="num">Art. 1.&nbsp;</div>
    <div class="rubrica">(Finalit\u00e0)</div>
    <div class="comma"><div class="num">1.&nbsp;</div><div class="corpo">La Regione favorisce la ricerca applicata.</div></div>
    <div class="comma"><div class="num">2.&nbsp;</div><div class="corpo">La Regione partecipa al CAD.</div></div>
  </div>
  <div class="articolo">
    <div class="num">Art. 2.&nbsp;</div>
    <div class="rubrica">(Attivit\u00e0)</div>
    <div class="comma"><div class="num">1.&nbsp;</div><div class="corpo">Il CAD svolge attivit\u00e0 diagnostiche.</div></div>
  </div>
</div></div></div>
</body></html>
""".encode("utf-8")

LIGURIA_SEARCH_HTML = """
<html><body>
<table class="hit_table">
  <tr class="hit_header"><td>Tipo</td><td>Anno</td><td>N.</td><td>TITOLO</td><td>Stato</td></tr>
  <tr><td class="hit-row">Leggi regionali</td><td class="hit-row">2025</td><td class="hit-row">20</td>
    <td class="hit-row"><a href="articolo?urndoc=urn:nir:regione.liguria:legge:2025-12-24;20">Disposizioni collegate alla legge di stabilit\u00e0 2026</a></td>
    <td class="hit-row">testo originale</td><tr>
  <tr><td class="hit-row">Leggi regionali</td><td class="hit-row">2025</td><td class="hit-row">19</td>
    <td class="hit-row"><a href="articolo?urndoc=urn:nir:regione.liguria:legge:2025-12-24;19">Legge di stabilit\u00e0 della Regione Liguria 2026</a></td>
    <td class="hit-row">testo vigente</td><tr>
</table>
<a href="hit-page?id_wgt=query_rcn&amp;hlist=next">Successiva &gt;&gt;</a>
</body></html>
"""

LIGURIA_ARTICLE_HTML = """
<html><body>
  <a href="class/download_doc.php?id=bef9a92c-9239-11f1-87ea-005056a610e1&amp;ext=akm">Akoma Ntoso</a>
</body></html>
"""

LIGURIA_AKM = b"""<?xml version="1.0" encoding="UTF-8" standalone="no"?>
<akomaNtoso xmlns="http://www.akomantoso.org/2.0">
  <act contains="originalVersion" name="legge"/>
  <meta>
    <publication date="2025-12-31" name="Bollettino Ufficiale" showAs="BUR" number="18"/>
    <identification source="#somebody">
      <FRBRWork>
        <FRBRthis value="/it/legge/2025-12-24/20/main"/>
        <FRBRuri value="/it/legge/2025-12-24/20"/>
        <FRBRdate date="2025-12-24" name="generation"/>
      </FRBRWork>
    </identification>
    <references source="#somebody">
      <original id="ro1" href="/it/legge/regione.liguria/2025-12-24/20/ita@/main" showAs="Original"/>
    </references>
  </meta>
  <preface>
    <block name="preface"><docTitle>Disposizioni collegate alla legge di stabilit\xc3\xa0 2026</docTitle></block>
  </preface>
  <body>
    <article id="art1">
      <num>Art. 1</num>
      <heading>Finalit\xc3\xa0</heading>
      <clause>1. La Regione Liguria adotta misure finanziarie.</clause>
    </article>
  </body>
</akomaNtoso>
"""

DEMETRA_SEARCH_HTML = """
<html><body>
<div class="tabledivhitlement" id="param_1">
  <div class="hitelement_top"><h3>Legge regionale 29 dicembre 2025, n.12</h3></div>
  <div class="hitelement_min">XII legislatura - Testo Originale</div>
  <div class="hitelement_abs">DISPOSIZIONI PER LA FORMAZIONE DEL BILANCIO DI PREVISIONE 2026-2028</div>
  <div class="hitelement_bottom">
    <a href="articolo?urn=er:assemblealegislativa:legge:2025;12:A1&amp;dl_a=n&amp;dl_t=pdf" class="hitelement_button">Allegato PDF</a>
    <a href="articolo?urn=er:assemblealegislativa:legge:2025;12" class="hitelement_button">Documento</a>
  </div>
</div>
<a href="hit-page?id_wgt=query_lr&amp;hlist=next&amp;src=1&amp;src_f=1">Successiva</a>
</body></html>
"""

DEMETRA_ARTICLE_HTML = """
<html><body>
<div id="NIR_tes_tipo" class="NIR_Vigente">Documento vigente: Testo Originale</div>
<div id="doc_tes_intestazione">
  <div class="NIR_VigenteI">
    <h4 class="intestazione">LEGGE REGIONALE 29 dicembre 2025 , n. 12</h4>
    <div class="titoloDoc">DISPOSIZIONI PER LA FORMAZIONE DEL BILANCIO DI PREVISIONE 2026-2028 (LEGGE DI STABILIT&Agrave; REGIONALE 2026)</div>
    <p class="pubblicazione">BOLLETTINO UFFICIALE <a href="http://bur.regione.emilia-romagna.it/nir?urn=regione.emilia.romagna:bur:2025;326">n. 326 del 29 dicembre 2025</a></p>
  </div>
</div>
<div id="doc_cor_contenuto">
  <div id="doc_tes_contenuto">
    <div class="articolo">Art. 1</div>
    <div class="articolo_rubrica">Finalit&agrave; e obiettivi</div>
    <div class="lex_p_corpo_alinea corpo"><span class="Comma">1.</span> La Regione promuove misure di riorganizzazione.</div>
    <div class="titolo">TITOLO I</div>
    <div class="titolo_rubrica">DISPOSIZIONI FINANZIARIE</div>
    <div class="articolo">Art. 2 bis</div>
    <div class="articolo_rubrica">Entrata in vigore</div>
    <div class="lex_p_corpo_alinea corpo"><span class="Comma">1.</span> La presente legge entra in vigore il giorno successivo.</div>
  </div>
  <div id="doc_tes_formulaFinale"><div class="formulafinale">Pubblicata nel BURERT.</div></div>
</div>
</body></html>
""".encode("utf-8")


def test_parse_mfr_leggi_xml_trento_and_calabria() -> None:
    tn_entries = parse_mfr_leggi_xml(TRENTO_XML, JURISDICTIONS["trento"])
    assert len(tn_entries) == 2
    assert tn_entries[0].act_type == "LEGGE PROVINCIALE"
    assert tn_entries[0].urn == "urn:nir:provincia.autonoma.trento:legge:2026-12-10;12"
    assert tn_entries[0].vigenza_status == "vigente"
    assert tn_entries[1].act_type == "REGOLAMENTO"
    assert tn_entries[1].urn == "urn:nir:provincia.autonoma.trento:regolamento:2026-12-15;68"
    assert tn_entries[1].vigenza_status == "abrogato"

    cal_entries = parse_mfr_leggi_xml(CALABRIA_XML, JURISDICTIONS["calabria"])
    assert len(cal_entries) == 1
    assert cal_entries[0].urn == "urn:nir:regione.calabria:legge:2026-12-03;41"
    assert cal_entries[0].source_text_url == (
        "https://www.consiglioregionale.calabria.it/bdf/api/BDF?numero=41&anno=2026&tipo=TXT"
    )
    assert cal_entries[0].source_page_url == (
        "https://www.consiglioregionale.calabria.it/bdf/api/BDF?numero=41&anno=2026"
    )


def test_parse_plain_text_articles() -> None:
    articles = parse_plain_text_articles(TRENTO_TXT)
    assert [num for num, _ in articles] == ["1", "2-bis"]
    assert "La Provincia approva il bilancio." in articles[0][1]
    assert "Disposizioni finanziarie" in articles[1][1]

    fallback = parse_plain_text_articles("Testo breve senza articoli numerati.")
    assert fallback == [("unico", "Testo breve senza articoli numerati.")]


def test_toscana_akm_search_and_document_parser() -> None:
    cfg = JURISDICTIONS["toscana"]
    assert cfg.akm_portal is not None
    entries, next_url = parse_akm_search_results(
        TOSCANA_SEARCH_HTML, cfg.akm_portal.base_url, cfg
    )
    assert len(entries) == 1
    assert entries[0].urn == "urn:nir:regione.toscana:legge:2026-12-21;39"
    assert entries[0].doc_date == "2026-12-21"
    assert entries[0].doc_number == "39"
    assert next_url == "https://raccoltanormativa.consiglio.regione.toscana.it/hit-page?id_wgt=query_rcn&hlist=next"

    akm_url = extract_akm_download_url(TOSCANA_ARTICLE_HTML, cfg.akm_portal.base_url)
    assert akm_url == (
        "https://raccoltanormativa.consiglio.regione.toscana.it/class/download_doc.php"
        "?id=a6d4837f-02a5-11f2-a8f4-005056959b60&ext=akm"
    )

    parsed = parse_akm_document(TOSCANA_AKM, config=cfg, entry=entries[0], source_url=akm_url)
    assert parsed.entry.urn == "urn:nir:regione.toscana:legge:2026-12-21;39"
    assert parsed.bur_date == "2026-12-28"
    assert parsed.bur_number == "72"
    assert len(parsed.articles) == 2
    assert parsed.articles[0][0] == "1"
    assert "Consulta permanente" in parsed.articles[0][1]
    assert parsed.raw_payload == TOSCANA_AKM
    assert parsed.raw_ext == "akm"
    assert parsed.raw_sha256 is not None

    root = ET.fromstring(parsed.akn_xml)
    assert root.tag == f"{{{AKN_NS}}}akomaNtoso"
    assert len(root.findall(f".//{{{AKN_NS}}}article")) == 2


def test_piemonte_arianna_csv_html_and_rest_cleaner() -> None:
    cfg = JURISDICTIONS["piemonte"]
    entries = parse_arianna_csv(PIEMONTE_CSV, cfg)
    assert len(entries) == 1
    assert entries[0].urn == "urn:nir:regione.piemonte:legge:2026-01-29;1"
    assert entries[0].source_page_url is not None
    assert entries[0].source_page_url.startswith("https://arianna.cr.piemonte.it/")
    assert entries[0].source_format == "html"

    articles = parse_arianna_html(PIEMONTE_HTML)
    assert len(articles) == 2
    assert articles[0][0] == "1"
    assert "La Regione favorisce la ricerca applicata." in articles[0][1]
    assert articles[1][0] == "2"

    cleaned = clean_arianna_rest_text("Titolo legge.null\n\nArt. 1. (Finalità)null\n\n1. Testo.\n")
    assert "null" not in cleaned
    assert "Art. 1. (Finalità)" in cleaned


_VIEWSTATE = '<input type="hidden" name="__VIEWSTATE" value="view&amp;state">'
_BASILICATA_RESULTS = _VIEWSTATE + """
<tr><td><input onclick="__doPostBack('grid','Select$0')"></td><td>1</td><td>17/02/2025</td>
<td>Legger</td><td>Originale</td><td>Misure regionali</td></tr>"""
_WAVE_TWO = {
    "umbria": [
        """Trovate 1 leggi<tr><td>1</td><td>17/02/2025</td>
        <td>Misure regionali<br><a href=atto.php?id=42&v=FI&m=5>Visualizza</a></td></tr>""",
        '<div class="articolo">Art. 1<p class="comma">1. Testo <b>regionale</b>.</p></div>',
    ],
    "friuli-venezia-giulia": [
        """<a href="DettLegge.aspx?Id=1">Legge regionale&nbsp;<span id="lblData_0">17 febbraio 2025</span>
        <span id="lblNumero_0">, n. 1</span></a><span id="lblOggetto_0">Misure regionali</span>""",
        """<a href="#art1">Art. 1</a><div class="articolo"><strong>Art. 1</strong>
        <div class="comma">1. Testo regionale.</div></div>""",
    ],
    "lazio": [
        """Legge n&deg; 1 del 17 febbraio 2025<br><a href='?vw=leggiregionalidettaglio&amp;id=5&amp;sv=vigente'
        title="Titolo">Misure regionali</a>""",
        """<div id='contenuto_legge'><p>SOMMARIO</p><p>Art. 1 Rubrica</p>
        <p><strong>Art. 1</strong><br>Rubrica</p><p>1. Testo regionale.</p><p id='firma_legge'>Footer</p></div>""",
    ],
    "sardegna": [
        json.dumps({"number": 0, "last": True, "content": [{
            "id": "8ca70707-11d6-49a3-86a9-098f9b1426fd", "actType": "LEGGE_REGIONALE",
            "fileType": "AKN", "date": [2025, 2, 17], "number": "1", "title": "Misure regionali",
            "abrogated": False,
        }]}),
        """<akomaNtoso><bill><article><num>Art. 1</num><heading>Rubrica</heading>
        <paragraph><num>1.</num><aknP>Testo regionale.</aknP></paragraph></article></bill></akomaNtoso>""",
    ],
    "puglia": [
        _VIEWSTATE,
        """<tr><th>2025</th><td>1</td><td>17/02/2025</td><td>18/02/2025</td><td>Legge</td>
        <td><a href="LeggeNavscroll.aspx?id=1">Misure regionali</a></td><td></td></tr>""",
        """<span id="ContentPlaceHolder1_lblTesto"><center><a class="articolo">Art. 1</a></center>
        <p>1. Testo regionale.</p></span>""",
    ],
    "campania": [
        "<html>Home</html>",
        """<h3><a href="https://www.regione.campania.it/normativa/item.php?pgCode=G19&amp;id_doc_type=1&amp;id_tema=1">
        Legge Regionale 17 febbraio 2025, n. 1.</a></h3><blockquote><p>Misure regionali <a href="#">[...]</a></p>""",
        '<div id="document"><p><span>Art. 1</span></p><p>1. Testo regionale.</p></div>',
    ],
    "abruzzo": [
        """<p><b><a href="insieme.asp?numero=1&anno=2025&passo=../abruzzo_lr/2025/lr25001.htm">
        L.R. 17 febbraio 2025, n. 1</a></b><br>Misure regionali&nbsp;<a href="#Capo">^</a></p>""",
        '<iframe name="articolo" src="lr25001/Articolato.asp"></iframe>',
        '<body><p class="ARTICOLO">Art.&nbsp;1<br>Rubrica</p><p class="COMMA">1. Testo regionale.</p></body>',
    ],
    "basilicata": [
        _VIEWSTATE, _BASILICATA_RESULTS, _VIEWSTATE, _BASILICATA_RESULTS,
        """<span id="MainContent_LblLegge"><body><p class=Legge>Legge regionale 17 febbraio 2025, n. 1</p>
        <p>Articolo 1</p><p>1. Testo regionale.</p></body></span>""",
    ],
}


class _PortalClient(RegioniClient):
    def __init__(self, pages: list[str]) -> None:
        super().__init__(request_interval=0)
        self.pages = iter(pages)
        self.urls: list[str] = []

    def get_bytes(self, url: str, **kwargs: Any) -> bytes:
        self.urls.append(url)
        return next(self.pages).encode()

    def post_bytes(self, url: str, data: Any) -> bytes:
        if "__VIEWSTATE" in data:
            assert data["__VIEWSTATE"] == "view&state"
        return self.get_bytes(url)


@pytest.mark.parametrize("slug", _WAVE_TWO)
def test_regional_law_catalog_and_text(slug: str) -> None:
    config = JURISDICTIONS[slug]
    client = _PortalClient(_WAVE_TWO[slug])
    entry, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert entry.title == "Misure regionali"
    assert entry.urn == f"urn:nir:{config.nir_authority}:legge:2025-02-17;1"
    act = client.fetch_and_parse(entry, config)
    assert [num for num, _ in act.articles] == ["1"]
    assert "Testo regionale." in act.articles[0][1]
    assert b"Footer" not in act.akn_xml
    assert b"SOMMARIO" not in act.akn_xml
    assert ET.fromstring(act.akn_xml).tag == f"{{{AKN_NS}}}akomaNtoso"
    assert all(".pdf" not in url for url in client.urls)


class _FakeRegioniClient(RegioniClient):
    """Offline deterministic client for archive resume & verification tests."""

    def __init__(self) -> None:
        super().__init__(request_interval=0.0)
        self.fetch_calls: list[str] = []

    def discover_catalog(
        self,
        config: JurisdictionConfig,
        *,
        since_year: int | None = None,
        until_year: int | None = None,
        max_items: int | None = None,
    ) -> list[CatalogEntry]:
        if config.slug == "trento":
            items = parse_mfr_leggi_xml(TRENTO_XML, config)
        elif config.slug == "calabria":
            items = parse_mfr_leggi_xml(CALABRIA_XML, config)
        elif config.slug == "toscana":
            assert config.akm_portal is not None
            items, _ = parse_akm_search_results(TOSCANA_SEARCH_HTML, config.akm_portal.base_url, config)
        elif config.slug == "liguria":
            assert config.akm_portal is not None
            items, _ = parse_akm_search_results(LIGURIA_SEARCH_HTML, config.akm_portal.base_url, config)
        elif config.slug == "emilia-romagna":
            assert config.demetra_html is not None
            items, _ = parse_demetra_search_results(DEMETRA_SEARCH_HTML, config.demetra_html.base_url, config)
        elif config.slug == "piemonte":
            items = parse_arianna_csv(PIEMONTE_CSV, config)
        elif config.slug in _WAVE_TWO:
            items = _PortalClient(_WAVE_TWO[config.slug]).discover_catalog(config, since_year=2025, until_year=2025)
        else:
            items = []
        return items[:max_items] if max_items is not None else items

    def fetch_and_parse(self, entry: CatalogEntry, config: JurisdictionConfig) -> ParsedAct:
        self.fetch_calls.append(entry.item_id)
        if config.slug == "toscana":
            return parse_akm_document(TOSCANA_AKM, config=config, entry=entry)
        if config.slug == "liguria":
            return parse_akm_document(LIGURIA_AKM, config=config, entry=entry)
        if config.slug == "emilia-romagna":
            return parse_demetra_html(DEMETRA_ARTICLE_HTML, config=config, entry=entry)
        if config.slug == "piemonte":
            articles = parse_arianna_html(PIEMONTE_HTML)
            akn_xml = build_akn3_xml(entry, articles, config=config)
            return ParsedAct(entry=entry, articles=articles, akn_xml=akn_xml, raw_payload=PIEMONTE_HTML, raw_ext="html")
        articles = parse_plain_text_articles(TRENTO_TXT)
        akn_xml = build_akn3_xml(entry, articles, config=config)
        return ParsedAct(entry=entry, articles=articles, akn_xml=akn_xml, raw_payload=TRENTO_TXT.encode(), raw_ext="txt")


def test_archive_resume_verify_and_iter_records(tmp_path: Path) -> None:
    client = _FakeRegioniClient()
    expected = sum(bool(client.discover_catalog(config, max_items=1)) for config in JURISDICTIONS.values())
    summary1 = archive(tmp_path, jurisdictions=ALL_JURISDICTIONS, max_items=1, client=client)

    assert summary1["errors"] == []
    assert summary1["totals"]["acts_complete"] == expected
    assert len(client.fetch_calls) == expected
    assert (tmp_path / "archive-status.json").is_file()

    conditions = (tmp_path / "SOURCE_CONDITIONS.md").read_text(encoding="utf-8")
    assert "CC BY 4.0" in conditions
    assert "Provincia autonoma di Trento" in conditions
    assert "Regione Toscana" in conditions
    assert "Regione Liguria" in conditions
    assert "Regione Emilia-Romagna" in conditions

    # Resume: second run performs 0 fetches.
    client.fetch_calls.clear()
    summary2 = archive(tmp_path, jurisdictions=ALL_JURISDICTIONS, max_items=1, client=client)
    assert summary2["totals"]["acts_complete"] == expected
    assert client.fetch_calls == []

    # Verify clean archive passes.
    v_ok = verify_archive(tmp_path)
    assert v_ok["checked"] == expected
    assert v_ok["damaged"] == 0

    # Corrupt one XML file -> verify detects it and requeues it; next archive re-fetches only 1 item.
    records = list(iter_records(tmp_path))
    assert len(records) == expected
    target_rel = records[0]["relative_path"]
    (tmp_path / target_rel).write_bytes(b"corrupted xml")

    v_bad = verify_archive(tmp_path)
    assert v_bad["damaged"] == 1
    assert len(v_bad["requeued"]) == 1

    summary3 = archive(tmp_path, jurisdictions=ALL_JURISDICTIONS, max_items=1, client=client)
    assert summary3["totals"]["acts_complete"] == expected
    assert len(client.fetch_calls) == 1


def test_reconcile_with_s3_readonly(tmp_path: Path) -> None:
    reg_dir = tmp_path / "regioni"
    gaz_dir = tmp_path / "gazzetta"
    gaz_dir.mkdir(parents=True)

    # Populate regional archive with 4 acts via fake client.
    client = _FakeRegioniClient()
    archive(reg_dir, jurisdictions=ALL_JURISDICTIONS, max_items=1, client=client)

    # Build a synthetic Gazzetta s3 archive DB with 2 matching acts:
    # 1) Exact nir_urn_candidate match for Toscana 2026-12-21;39
    # 2) Fallback (ente_slug, doc_date, doc_number) match for Trento 2026-12-10;12 (type="DECRETO" so URN differs)
    gaz_db_path = gaz_dir / "archive.sqlite"
    toscana_xml_rel = "acts/s3/toscana_39.xml"
    (gaz_dir / toscana_xml_rel).parent.mkdir(parents=True, exist_ok=True)
    (gaz_dir / toscana_xml_rel).write_text(
        "<akomaNtoso><body><p>(Pubblicata nel Bollettino Ufficiale della Regione Toscana n. 72 del 28 dicembre 2026)</p></body></akomaNtoso>",
        encoding="utf-8",
    )
    trento_xml_rel = "acts/s3/trento_12.xml"
    (gaz_dir / trento_xml_rel).write_text(
        "<akomaNtoso><body><p>Provincia autonoma di Trento. Legge provinciale di bilancio 2027.</p></body></akomaNtoso>",
        encoding="utf-8",
    )

    rec_toscana: dict[str, Any] = {
        "urn": "urn:gu:s3:2026-12-29;26R00039",
        "type": "LEGGE REGIONALE",
        "date": "2026-12-21",
        "number": "39",
        "title": "Agricoltura e sviluppo rurale in Toscana",
        "path": toscana_xml_rel,
    }
    rec_trento: dict[str, Any] = {
        "urn": "urn:gu:s3:2026-12-20;26R00012",
        "type": "PROVVEDIMENTO PROVINCIALE",
        "date": "2026-12-10",
        "number": "12",
        "title": "Provincia autonoma di Trento - Bilancio",
        "path": trento_xml_rel,
    }
    with sqlite3.connect(gaz_db_path) as gdb:
        gdb.execute("CREATE TABLE acts (url TEXT PRIMARY KEY, status TEXT, series TEXT, urn TEXT, record TEXT)")
        gdb.execute(
            "INSERT INTO acts VALUES (?, 'complete', 's3', ?, ?)",
            ("https://www.gazzettaufficiale.it/eli/id/2026/12/29/26R00039/s3", rec_toscana["urn"], json.dumps(rec_toscana)),
        )
        gdb.execute(
            "INSERT INTO acts VALUES (?, 'complete', 's3', ?, ?)",
            ("https://www.gazzettaufficiale.it/eli/id/2026/12/20/26R00012/s3", rec_trento["urn"], json.dumps(rec_trento)),
        )
        gdb.commit()

    gaz_before = gaz_db_path.read_bytes()
    report = reconcile_with_s3(reg_dir, gaz_dir, apply=True)

    assert gaz_db_path.read_bytes() == gaz_before
    assert report["matched_total"] == 2
    assert report["reconciled_total"] == 2
    assert report["matched_by_urn"] == 1
    assert report["matched_by_key"] == 1
    assert report["source_priority_order"] == list(SOURCE_PRIORITY_ORDER)

    reconciled_records = {r["jurisdiction"]: r for r in iter_records(reg_dir)}
    assert reconciled_records["toscana"]["s3_urn"] == "urn:gu:s3:2026-12-29;26R00039"
    assert reconciled_records["toscana"]["s3_match_method"] == "nir_urn_candidate"
    assert reconciled_records["toscana"]["source_priority"] == "regional_consolidated"
    assert reconciled_records["trento"]["s3_urn"] == "urn:gu:s3:2026-12-20;26R00012"
    assert reconciled_records["trento"]["s3_match_method"] == "ente_date_number"


def test_source_conditions_and_configure_cli() -> None:
    md = render_source_conditions(ALL_JURISDICTIONS)
    for jur in ALL_JURISDICTIONS:
        assert f"`{jur}`" in md

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    configure_cli(sub.add_parser("regioni-archive"))
    ns = parser.parse_args(
        ["regioni-archive", "--destination", "/tmp/reg", "--jurisdictions", "trento", "toscana", "--max-items", "2", "--verify"]
    )
    assert ns.destination == Path("/tmp/reg")
    assert ns.jurisdictions == ["trento", "toscana"]
    assert ns.max_items == 2
    assert ns.verify is True
    assert callable(ns.handler)


def test_parse_akm_search_results_handles_unclosed_tr_and_stops_on_repeat() -> None:
    from italia_corpus.regioni_archive import parse_akm_search_results

    broken_html = """
    <table>
      <tr><td class="hit-row">Leggi regionali</td><td class="hit-row">2025</td><td class="hit-row">63</td>
          <td class="hit-row"><a href="articolo?urndoc=urn:nir:regione.toscana:legge:2025-12-29;63">Bilancio 2026-2028</a></td>
          <td class="hit-row">testo storico</td><tr>
      <tr><td class="hit-row">Leggi regionali</td><td class="hit-row">2025</td><td class="hit-row">62</td>
          <td class="hit-row"><a href="articolo?urndoc=urn:nir:regione.toscana:legge:2025-12-29;62">Disposizioni finanziarie</a></td>
          <td class="hit-row">testo vigente</td><tr>
    </table>
    <a href="hit-page?id_wgt=query_rcn&amp;hlist=next">Successiva</a>
    """
    entries, next_url = parse_akm_search_results(
        broken_html,
        "https://raccoltanormativa.consiglio.regione.toscana.it/",
        JURISDICTIONS["toscana"],
    )
    assert [e.urn for e in entries] == [
        "urn:nir:regione.toscana:legge:2025-12-29;63",
        "urn:nir:regione.toscana:legge:2025-12-29;62",
    ]
    assert next_url == "https://raccoltanormativa.consiglio.regione.toscana.it/hit-page?id_wgt=query_rcn&hlist=next"


def test_arianna_fetch_falls_back_to_rest_on_html_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    import requests
    from italia_corpus.regioni_archive import CatalogEntry, RegioniClient

    cfg = JURISDICTIONS["piemonte"]
    entry = CatalogEntry(
        jurisdiction="piemonte",
        item_id="piemonte:legge:2025-02-27:1",
        urn="urn:nir:regione.piemonte:legge:2025-02-27;1",
        act_type="LEGGE REGIONALE",
        act_type_nir="legge",
        doc_date="2025-02-27",
        doc_number="1",
        title="Legge di stabilità regionale 2025",
        vigenza_status="vigente",
        pub_date="2025-02-27",
        source_page_url="https://arianna.cr.piemonte.it/iterlegcoordweb/dettaglioLegge.do?urnLegge=urn:nir:regione.piemonte:legge:2025;1",
        source_text_url="https://arianna.cr.piemonte.it/iterlegcoordweb/dettaglioLegge.do?urnLegge=urn:nir:regione.piemonte:legge:2025;1",
        source_format="html",
        extra={
            "rest_text_url": "http://serviziweb.csi.it/normacatsrvrest/rest/normacat/testo?anno=2025&numero=1&tipo=legge"
        },
    )
    client = RegioniClient(request_interval=0.0)
    calls: list[str] = []

    def fake_get(url: str, *, timeout: tuple[float, float] | None = None) -> bytes:
        calls.append(url)
        if "arianna.cr.piemonte.it" in url:
            assert timeout == (5.0, 10.0)
            raise requests.ReadTimeout("timeout")
        return b"Titolo.null\n\nArt. 1. (Oggetto)\n1. Testo dell'articolo.\n"

    monkeypatch.setattr(client, "get_bytes", fake_get)
    parsed = client.fetch_and_parse(entry, cfg)
    assert len(calls) == 2
    assert parsed.raw_ext == "txt"
    assert parsed.entry.source_format == "txt"
    assert parsed.entry.source_text_url == entry.extra["rest_text_url"]
    assert len(parsed.articles) == 1
    assert parsed.text_complete is True


def test_arianna_rest_fallback_persists_source_format_txt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import requests

    client = RegioniClient(request_interval=0.0)

    def fake_get(url: str, *, timeout: tuple[float, float] | None = None) -> bytes:
        if "smartdatanet.it" in url:
            return PIEMONTE_CSV
        if "arianna.cr.piemonte.it" in url:
            raise requests.ReadTimeout("timeout")
        return b"Titolo.null\n\nArt. 1. (Finalita)\n1. Testo REST.\n"

    monkeypatch.setattr(client, "get_bytes", fake_get)
    summary = archive(tmp_path, jurisdictions=("piemonte",), max_items=1, client=client)
    assert summary["errors"] == []
    records = list(iter_records(tmp_path))
    assert len(records) == 1
    assert records[0]["source_format"] == "txt"
    assert records[0]["raw_relative_path"].endswith(".txt")


def test_liguria_akm_search_and_document_parser() -> None:
    cfg = JURISDICTIONS["liguria"]
    assert cfg.akm_portal is not None
    entries, next_url = parse_akm_search_results(
        LIGURIA_SEARCH_HTML, cfg.akm_portal.base_url, cfg
    )
    assert [e.urn for e in entries] == [
        "urn:nir:regione.liguria:legge:2025-12-24;20",
        "urn:nir:regione.liguria:legge:2025-12-24;19",
    ]
    assert entries[0].vigenza_status == "storico"
    assert entries[1].vigenza_status == "vigente"
    assert next_url == "https://lrv.regione.liguria.it/liguriass_prod/hit-page?id_wgt=query_rcn&hlist=next"

    akm_url = extract_akm_download_url(LIGURIA_ARTICLE_HTML, cfg.akm_portal.base_url)
    assert akm_url == (
        "https://lrv.regione.liguria.it/liguriass_prod/class/download_doc.php"
        "?id=bef9a92c-9239-11f1-87ea-005056a610e1&ext=akm"
    )

    parsed = parse_akm_document(LIGURIA_AKM, config=cfg, entry=entries[0], source_url=akm_url)
    assert parsed.entry.urn == "urn:nir:regione.liguria:legge:2025-12-24;20"
    assert parsed.bur_date == "2025-12-31"
    assert parsed.bur_number == "18"
    assert parsed.raw_ext == "akm"
    assert len(parsed.articles) == 1
    assert parsed.articles[0][0] == "1"


def test_emilia_romagna_demetra_search_and_html_parser() -> None:
    cfg = JURISDICTIONS["emilia-romagna"]
    assert cfg.demetra_html is not None
    assert cfg.ente_slug == "emilia.romagna"
    assert cfg.nir_authority == "regione.emilia.romagna"

    entries, next_url = parse_demetra_search_results(
        DEMETRA_SEARCH_HTML, cfg.demetra_html.base_url, cfg
    )
    assert len(entries) == 1
    assert entries[0].urn == "urn:nir:regione.emilia.romagna:legge:2025-12-29;12"
    assert entries[0].doc_date == "2025-12-29"
    assert entries[0].doc_number == "12"
    assert entries[0].source_page_url == (
        "https://demetra.regione.emilia-romagna.it/al/articolo?urn=er:assemblealegislativa:legge:2025;12"
    )
    assert next_url == (
        "https://demetra.regione.emilia-romagna.it/al/hit-page?id_wgt=query_lr&hlist=next&src=1&src_f=1"
    )

    parsed = parse_demetra_html(
        DEMETRA_ARTICLE_HTML,
        config=cfg,
        entry=entries[0],
        source_url=entries[0].source_page_url,
    )
    assert parsed.entry.urn == "urn:nir:regione.emilia.romagna:legge:2025-12-29;12"
    assert parsed.bur_date == "2025-12-29"
    assert parsed.bur_number == "326"
    assert parsed.vigenza_status == "vigente"
    assert parsed.raw_ext == "html"
    assert [num for num, _ in parsed.articles] == ["1", "2-bis"]
    assert "TITOLO I" not in parsed.articles[0][1]
    assert "La Regione promuove misure di riorganizzazione." in parsed.articles[0][1]
    root = ET.fromstring(parsed.akn_xml)
    assert root.tag == f"{{{AKN_NS}}}akomaNtoso"
    assert len(root.findall(f".//{{{AKN_NS}}}article")) == 2




def test_demetra_novembre_is_not_an_act_number() -> None:
    config = JURISDICTIONS["emilia-romagna"]
    entries, _ = parse_demetra_search_results(
        DEMETRA_SEARCH_HTML.replace("dicembre", "novembre"), "https://example.org/", config
    )
    parsed = parse_demetra_html(
        DEMETRA_ARTICLE_HTML.replace(b"dicembre", b"novembre"), config=config, entry=entries[0]
    )
    assert entries[0].doc_number == parsed.entry.doc_number == "12"
    assert parsed.entry.urn == "urn:nir:regione.emilia.romagna:legge:2025-11-29;12"


def test_reconcile_s3_titles_and_bur(tmp_path: Path) -> None:
    reg = tmp_path / "regioni"
    gaz = tmp_path / "gazzetta"
    gaz.mkdir()
    archive(reg, jurisdictions=ALL_JURISDICTIONS, max_items=1, client=_FakeRegioniClient())
    with sqlite3.connect(reg / "archive.sqlite") as db:
        db.execute(
            "UPDATE acts SET title=?, doc_date='2025-03-31' WHERE jurisdiction='emilia-romagna'",
            ("DISPOSIZIONI IN MATERIA TRIBUTARIA (1) Testo coordinato con le modifiche apportate da: L.R. 9",),
        )
        db.execute(
            "UPDATE acts SET title='Modifiche alla l.r. 61/2024', doc_date='2025-01-21', "
            "bur_date='2025-01-22', bur_number='7' WHERE jurisdiction='toscana'"
        )
        db.execute(
            "UPDATE acts SET title='Attività di acconciatore', act_type='REGOLAMENTO', "
            "urn='urn:nir:provincia.autonoma.trento:regolamento:2026-12-10;12', "
            "raw_relative_path='trento.txt' WHERE jurisdiction='trento'"
        )
        db.execute(
            "INSERT INTO acts (item_id, jurisdiction, ente_tipo, ente_slug, urn, act_type, "
            "doc_date, doc_number, title, source_priority, license, status) "
            "VALUES ('to-reg', 'toscana', 'regione', 'toscana', "
            "'urn:nir:regione.toscana:regolamento.giunta:2026-06-23;10/r', "
            "'REGOLAMENTO DELLA GIUNTA', '2026-06-23', '10/R', "
            "'Regolamento in materia di persone giuridiche private', "
            "'regional_consolidated', 'CC BY', 'complete')"
        )
    (reg / "trento.txt").write_text("Attività di acconciatore\n(b.u. 26 agosto 2021, n. 34)")
    with sqlite3.connect(gaz / "archive.sqlite") as db:
        db.execute("CREATE TABLE acts (url TEXT PRIMARY KEY, status TEXT, series TEXT, urn TEXT, record TEXT)")

        def insert(code: str, kind: str, date: str, title: str, bur: str, number: str = "") -> None:
            record = {"type": kind, "date": date, "title": title, "number": number, "path": code}
            (gaz / code).write_text(f"<body>(Pubblicata nel Bollettino Ufficiale della Regione {bur})</body>")
            db.execute("INSERT INTO acts VALUES (?, 'complete', 's3', ?, ?)", (code, code, json.dumps(record)))

        regional = "LEGGE REGIONALE"
        insert("er", regional, "2025-03-31", "Disposizioni in materia tributaria. "
               "(GU 3a Serie Speciale - Regioni n. 20)", "Emilia-Romagna n. 74 del 31 marzo 2025")
        title = "Modifiche alla legge regionale n. 61/2024."
        insert("to", regional, "2025-01-17", title, "Toscana n. 7 del 22 gennaio 2025")
        insert("tn", "DECRETO DEL PRESIDENTE DELLA PROVINCIA", "", "Attivita' di acconciatore.",
               "Trentino-Alto Adige n. 34/Sez. Gen. del 26 agosto 2021")
        insert("to-reg", "DECRETO DEL PRESIDENTE DELLA GIUNTA REGIONALE", "2026-06-23",
               "Regolamento in materia di persone giuridiche private.", "Toscana n. 37 del 7 luglio 2026", "10")
        insert("wrong-law", "LEGGE PROVINCIALE", "2026-12-10",
               "Bilancio della Provincia autonoma di Trento", "Trentino-Alto Adige", "12")
        insert("wrong-decree", "DECRETO DEL PRESIDENTE DELLA GIUNTA REGIONALE", "2025-01-21",
               "Disciplina di altri interventi", "Toscana n. 7 del 22 gennaio 2025", "39")
        insert("wrong-issue", regional, "", title, "Toscana n. 8 del 22 gennaio 2025")
        insert("wrong-number", regional, "2025-01-21", title, "Toscana n. 7 del 22 gennaio 2025", "99")
        insert("wrong-ente", regional, "2025-01-21", title, "Liguria n. 7 del 22 gennaio 2025")
        insert("wrong-type", "AVVISO DI RETTIFICA", "2025-01-21", title, "Toscana n. 7 del 22 gennaio 2025")
        insert("different-act", regional, "", "Modifiche alla l.r. 6/12024", "Toscana n. 7 del 22 gennaio 2025")
        db.commit()
        dry = reconcile_with_s3(reg, gaz, apply=False)
        assert dry["by_method"] == {"ente_date_title": 2, "bur_title": 2}
        assert {x["s3_urn"]: x["method"] for x in dry["matches"]} == {
            "er": "ente_date_title", "to": "bur_title", "tn": "bur_title", "to-reg": "ente_date_title",
        }
        assert all(not x["s3_urn"] for x in iter_records(reg))
        insert("duplicate", regional, "", title, "Toscana n. 7 del 22 gennaio 2025")
        db.commit()
    report = reconcile_with_s3(reg, gaz, apply=True)
    assert {x["s3_urn"] for x in report["matches"]} == {"er", "tn", "to-reg"}

    # Older issues call the same office "Presidente della Giunta provinciale".
    with sqlite3.connect(gaz / "archive.sqlite") as db:
        insert("tn-number", "DECRETO DEL PRESIDENTE DELLA GIUNTA PROVINCIALE", "2026-12-10",
               "Regolamento della Provincia autonoma di Trento", "Trentino-Alto Adige", "12")
    report = reconcile_with_s3(reg, gaz, apply=False)
    assert {x["s3_urn"] for x in report["matches"]} == {"er", "tn-number", "to-reg"}


def test_trento_mfr_retains_bur_from_original_text(monkeypatch: pytest.MonkeyPatch) -> None:
    config = JURISDICTIONS["trento"]
    entry = parse_mfr_leggi_xml(TRENTO_XML, config)[0]
    client = RegioniClient(request_interval=0.0)
    text = TRENTO_TXT.replace("Art. 1", "(b. u. 15 dicembre 2026, n. 50, suppl. n. 2)\r\nArt. 1")
    monkeypatch.setattr(client, "get_bytes", lambda url: text.encode())
    parsed = client.fetch_and_parse(entry, config)
    assert (parsed.bur_date, parsed.bur_number) == ("2026-12-15", "50")


def test_demetra_abrogated_uses_linked_original_and_preserves_status() -> None:
    config = JURISDICTIONS["emilia-romagna"]
    entries, _ = parse_demetra_search_results(DEMETRA_SEARCH_HTML, config.portal_url, config)
    notice = """
    <div id="NIR_tes_tipo" class="NIR_Abrogato">Documento abrogato</div>
    <a class="lex_testo lex_navTab" href="articolo?urn=er:assemblealegislativa:legge:2025;12&amp;dl=LR/12.xml&amp;dl_t=text/xml">
    Testo orig.</a><div id="doc_tes_contenuto"></div>"""
    original = DEMETRA_ARTICLE_HTML.decode().replace("Documento vigente", "Documento storico")
    client = _PortalClient([notice, original])
    parsed = client.fetch_and_parse(entries[0], config)
    assert parsed.entry.source_page_url == client.urls[0]
    assert parsed.entry.source_text_url == client.urls[1]
    assert client.urls[1].endswith("&dl=LR/12.xml&dl_t=text/xml")
    assert parsed.vigenza_status == parsed.entry.vigenza_status == "abrogato"
    assert b"regional_original" in parsed.akn_xml
    assert parsed.raw_payload == original.encode()
    assert len(parsed.articles) == 2
    with pytest.raises(ValueError, match="another act"):
        _PortalClient([notice.replace("2025;12", "2025;13")]).fetch_and_parse(entries[0], config)
    with pytest.raises(ValueError, match="percorso originale vuoto"):
        _PortalClient([notice.replace("LR/12.xml", "")]).fetch_and_parse(entries[0], config)
    with pytest.raises(ValueError, match="originale non trovato"):
        _PortalClient([notice, "<title>Documento non trovato</title>"]).fetch_and_parse(entries[0], config)


@pytest.mark.parametrize(("urn", "page"), [
    ("urn:nir:regione.toscana:legge:2019-07-24;45", "1 caricamento del documento fallito: verificare il percorso"),
    ("urn:rt:regione.toscana:altrefonti:2010-09-27;66", '<div id="NIR"><a href="x.pdf">Testo Storico</a></div>'),
])
def test_toscana_unavailable_text_retains_retryable_metadata(tmp_path: Path, urn: str, page: str) -> None:
    search = TOSCANA_SEARCH_HTML.replace("urn:nir:regione.toscana:legge:2026-12-21;39", urn)
    client = _PortalClient(["Home", search, page])
    year = int(urn.split(":")[-1][:4])
    result = archive(
        tmp_path, jurisdictions=["toscana"], client=client, since_year=year, until_year=year, max_items=1,
    )
    assert result["errors"] == []
    assert result["sync_state"][0]["status"] == "partial"
    assert not list(iter_records(tmp_path))
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT urn,status,text_complete,relative_path FROM acts").fetchall() == [
            (urn, "metadata_only", 0, None)
        ]
    assert len(client.urls) == 3


def test_lazio_pagination_and_missing_text() -> None:
    page = _WAVE_TWO["lazio"][0]
    client = _PortalClient([page + "Pagina avanti", page.replace(" 1 del", " 2 del").replace("id=5", "id=6"),
                            "<p>Art. 1</p><p>Menu</p>"])
    config = JURISDICTIONS["lazio"]
    laws = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert [law.doc_number for law in laws] == ["1", "2"]
    assert client.urls[1].endswith("&pg=2")
    with pytest.raises(ValueError, match="no structured articles"):
        client.fetch_and_parse(laws[0], config)


def test_puglia_result_postback() -> None:
    page = _WAVE_TWO["puglia"][1]
    client = _PortalClient([_VIEWSTATE, _VIEWSTATE + page + '<a id="ContentPlaceHolder1_Link2">2</a>',
                            page.replace("<td>1</td>", "<td>2</td>").replace("id=1", "id=2")])
    laws = client.discover_catalog(JURISDICTIONS["puglia"], since_year=2025, until_year=2025)
    assert [law.doc_number for law in laws] == ["1", "2"]
    assert client.urls[-1].endswith("/RisultatiRicerca.aspx")


def test_umbria_historical_print_view() -> None:
    pages = _WAVE_TWO["umbria"]
    client = _PortalClient([pages[0].replace("atto.php?id=42&v=FI&m=5", "mostra_atto_stampabile.php?file=lr2025-01.xml"),
                            pages[1].replace("Art. 1", "ARTICOLO 1")])
    config = JURISDICTIONS["umbria"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).articles == [("1", "1. Testo regionale.")]


def test_basilicata_rejects_wrong_detail_header() -> None:
    pages = _WAVE_TWO["basilicata"]
    client = _PortalClient([*pages[:-1], pages[-1].replace("n. 1", "n. 2")])
    config = JURISDICTIONS["basilicata"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    with pytest.raises(ValueError, match="unexpected Basilicata selection"):
        client.fetch_and_parse(law, config)


def test_basilicata_selects_matching_row_from_current_grid() -> None:
    pages = _WAVE_TWO["basilicata"]
    moved = pages[3].replace("Select$0", "Select$12")

    class GridClient(_PortalClient):
        def post_bytes(self, url: str, data: Any) -> bytes:
            if data.get("__EVENTARGUMENT", "").startswith("Select$"):
                assert data["__EVENTARGUMENT"] == "Select$12"
            return super().post_bytes(url, data)

    client = GridClient([*pages[:3], moved, pages[4]])
    config = JURISDICTIONS["basilicata"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).articles == [("1", "1. Testo regionale.")]


def test_lexview_pagination_retains_nir_and_resets_year() -> None:
    page = _WAVE_TWO["friuli-venezia-giulia"][0]
    page2 = page.replace("Id=1", "Id=2").replace("n. 1", "n. 2")
    client = _PortalClient([
        _VIEWSTATE + page2 + """<a title="Vai a pagina 1" href="javascript:__doPostBack('first','')">1</a>""",
        _VIEWSTATE + page + """<a title="Vai a pagina 2" href="javascript:__doPostBack('second','')">2</a>""",
        page2,
    ])
    laws = client.discover_catalog(JURISDICTIONS["friuli-venezia-giulia"], since_year=2025, until_year=2025)
    assert [law.doc_number for law in laws] == ["1", "2"]
    assert laws[1].source_text_url and "legge=2&fx=lex&db=DBC" in laws[1].source_text_url


def test_basilicata_word_index_without_summary_heading() -> None:
    pages = _WAVE_TWO["basilicata"]
    detail = pages[-1].replace("<p>Articolo 1</p>", """
        <p>________________</p><p>Articolo 1 Rubrica</p><p>Articolo 2 Altra rubrica</p>
        <p>________________</p><p>Articolo 1</p>""").replace("</body>", "<p>Articolo 2</p><p>Altro.</p></body>")
    client = _PortalClient([*pages[:-1], detail])
    config = JURISDICTIONS["basilicata"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).articles == [("1", "1. Testo regionale."), ("2", "Altro.")]


def test_historical_catalog_punctuation_and_count() -> None:
    page = _WAVE_TWO["abruzzo"][0].replace("17 febbraio 2025", "28 settembre, 2001").replace("/2025/", "/2001/")
    law, = _PortalClient([page]).discover_catalog(JURISDICTIONS["abruzzo"], since_year=2001, until_year=2001)
    assert law.doc_date == "2001-09-28"
    page = _WAVE_TWO["campania"][1].replace("17 febbraio 2025, n. 1", "27 febbario 1975, n . 7")
    config = JURISDICTIONS["campania"]
    client = _PortalClient(["Home", "Totale documenti 1" + page])
    law, = client.discover_catalog(config, since_year=1975, until_year=1975)
    assert (law.doc_date, law.doc_number) == ("1975-02-27", "7")
    with pytest.raises(ValueError, match="incomplete Campania"):
        _PortalClient(["Home", "Totale documenti 2" + page]).discover_catalog(config, since_year=1975, until_year=1975)


def test_abruzzo_skips_catalog_entry_with_inconsistent_year(caplog: pytest.LogCaptureFixture) -> None:
    page = _WAVE_TWO["abruzzo"][0].replace("2025", "1978")
    mismatch = page.replace("17 febbraio 1978, n. 1", "11 agosto 1977, n. 89").replace("lr25001", "lr78089")
    law, = _PortalClient([mismatch + page]).discover_catalog(
        JURISDICTIONS["abruzzo"], since_year=1978, until_year=1978,
    )
    assert law.doc_date == "1978-02-17"
    assert "1978: L.R. 11 agosto 1977, n. 89 (passo=../abruzzo_lr/1978/lr78089.htm)" in caplog.text


@pytest.mark.parametrize("year,raw_label,expected_date,extra_pages", [
    (1987, "L.R. 26 novembre 987, n. 78", "1987-11-26", []),
    (1982, "L.R. 23 luglio l982, n. 50", "1982-07-23", []),
    (1978, "L.R. l agosto 1978, n. 41", "1978-08-01", []),
    (1978, "L.R. 28 aprile L978, n. 22", "1978-04-28", []),
    (1976, "L.R. 15 dicembre I 976, n. 65", "1976-12-15", []),
    (1979, "L.R. dicembre 1979, n. 63", "1979-12-05", ["<p>L.R. 5 dicembre 1979, n. 63.</p>"]),
])
def test_abruzzo_normalizes_historical_ocr_dates(
    year: int, raw_label: str, expected_date: str, extra_pages: list[str],
) -> None:
    number = raw_label.rsplit("n. ", 1)[1]
    page = (
        f'<p><b><a href="insieme.asp?numero={number}&anno={year}&passo=../abruzzo_lr/{year}/lr{year % 100:02d}{int(number):03d}.htm">'
        f'{raw_label}</a></b><br>Titolo di prova</p>'
    )
    law, = _PortalClient([page, *extra_pages]).discover_catalog(
        JURISDICTIONS["abruzzo"], since_year=year, until_year=year,
    )
    assert (law.doc_date, law.doc_number) == (expected_date, number)


def test_puglia_inconsistent_year_keeps_other_laws(caplog: pytest.LogCaptureFixture) -> None:
    page = _WAVE_TWO["puglia"][1]
    mismatch = page.replace("17/02/2025", "01/01/2026").replace("<td>1</td>", "<td>33</td>")
    client = _PortalClient([_VIEWSTATE, mismatch + page])
    law, = client.discover_catalog(JURISDICTIONS["puglia"], since_year=2025, until_year=2025)
    assert law.doc_number == "1"
    assert "33/2025" in caplog.text


def test_puglia_bounds_act_with_unclosed_inline_span() -> None:
    pages = _WAVE_TWO["puglia"]
    detail = """<span id="ContentPlaceHolder1_lblTesto">
        <center><a class="articolo">Articolo unico</a></center><p>1. <span>Testo regionale.</p>
        </span></div></td></tr></tbody></table>
        <a class="articolo">Art. 99</a><p>Navigation</p>"""
    config = JURISDICTIONS["puglia"]
    client = _PortalClient([*pages[:2], detail])
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).articles == [("unico", "1. Testo regionale.")]

    only_header = """<span id="ContentPlaceHolder1_lblTesto"><div class='corpo'>
        <strong><p>Legge Regionale 21 settembre 2021, n. 34</p></strong>
        <strong><p>Titolo con <em>formattazione</em></p></strong></div><br />
        </span></div></td></tr></tbody></table>"""
    with pytest.raises(_MetadataOnly, match="sola data e titolo"):
        _PortalClient([only_header]).fetch_and_parse(law, config)


@pytest.mark.parametrize("slug", ["sardegna", "friuli-venezia-giulia", "basilicata"])
def test_explicit_single_article(slug: str) -> None:
    pages = _WAVE_TWO[slug]
    detail = pages[-1].replace("Art. 1", "Articolo unico").replace("Articolo 1", "Articolo Unico")
    if slug == "basilicata":
        detail = detail.replace("n. 1</p>", "n. 1</p><p>Modifiche alla L.R. 7-8-1986, n. 14</p>")
    client = _PortalClient([*pages[:-1], detail])
    config = JURISDICTIONS[slug]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    act = client.fetch_and_parse(law, config)
    assert act.articles[0][0] == "unico"
    assert "Testo regionale." in act.articles[0][1]


@pytest.mark.parametrize(("slug", "detail"), [
    ("basilicata", '<span id="MainContent_LblLegge"><body><p>Legge regionale 17 febbraio 2025, n. 1</p>'
                   '<p>Il testo della legge è allegato in formato PDF.</p></body></span>'),
    ("campania", '<div id="document">La presente legge è stata abrogata</div><li class="pdf">Testo PDF</li>'),
])
def test_pdf_without_articles(slug: str, detail: str) -> None:
    client = _PortalClient([*_WAVE_TWO[slug][:-1], detail])
    config = JURISDICTIONS[slug]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    with pytest.raises(_MetadataOnly, match="PDF"):
        client.fetch_and_parse(law, config)


def test_lazio_history_matches_urn_and_uses_historical_id() -> None:
    catalog, text = _WAVE_TWO["lazio"]
    historical = catalog.replace("vigente", "storico").replace("id=5", "id=39")
    notice = "<div id='contenuto_legge'>Note: Legge abrogata</div>"
    config = JURISDICTIONS["lazio"]
    client = _PortalClient([catalog, notice, historical, text, notice, text])
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    for _ in range(2):
        act = client.fetch_and_parse(law, config)
        assert act.entry.source_page_url == law.source_page_url
        assert client.urls[-1].endswith("id=39&sv=storico")
        assert act.vigenza_status == "abrogato"
        assert b"regional_original" in act.akn_xml
    assert len(client.urls) == 6
    with pytest.raises(_MetadataOnly):
        _PortalClient([notice, historical.replace("17 febbraio", "18 febbraio")]).fetch_and_parse(law, config)


def test_umbria_repeal_follows_earliest_version_only_for_same_law() -> None:
    catalog, text = _WAVE_TWO["umbria"]
    notice = """Abrogazione <a href="?id=42&amp;v=FI&amp;m=5&amp;datafine=20260412"></a>
        <a href="?id=42&amp;v=FI&amp;m=5&amp;datafine=20250303"></a>"""
    client = _PortalClient([catalog, notice, text])
    config = JURISDICTIONS["umbria"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    act = client.fetch_and_parse(replace(law, vigenza_status="abrogato"), config)
    assert client.urls[-1].endswith("&datafine=20250303")
    assert act.vigenza_status == "abrogato"
    assert b"regional_original" in act.akn_xml
    latest = _PortalClient([notice.removeprefix("Abrogazione "), text])
    act = latest.fetch_and_parse(law, config)
    assert latest.urls[-1].endswith("&datafine=20260412")
    assert act.vigenza_status == "vigente"
    assert b"regional_consolidated" in act.akn_xml
    repeal_marker = '<a id="LeggeRegionale1"></a><div><span title="In vigore al 20/11/2025 (abrogato)">[...]</span></div>'
    explicitly_repealed = _PortalClient([notice + repeal_marker, text])
    assert explicitly_repealed.fetch_and_parse(law, config).vigenza_status == "abrogato"
    assert explicitly_repealed.urls[-1].endswith("&datafine=20250303")
    with pytest.raises(ValueError, match="unexpected Umbria"):
        _PortalClient([notice.replace("id=42", "id=43")]).fetch_and_parse(law, config)


def test_lexview_repealed_single_article_uses_historical_postback() -> None:
    catalog, text = _WAVE_TWO["friuli-venezia-giulia"]
    notice = _VIEWSTATE + """<div class="articolo">Articolo unico<p>( ABROGATO )</p></div>
        <a title="TESTO STORICO" href="javascript:__doPostBack('history','')"></a>"""
    client = _PortalClient([catalog, notice, text.replace("Art. 1", "Articolo unico")])
    config = JURISDICTIONS["friuli-venezia-giulia"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    act = client.fetch_and_parse(law, config)
    assert act.articles == [("unico", "1. Testo regionale.")]
    assert act.vigenza_status == "abrogato"
    with pytest.raises(ValueError, match="did not return"):
        _PortalClient([notice, notice]).fetch_and_parse(law, config)


def test_demetra_editorial_repeal_and_empty_financial_acts() -> None:
    config = JURISDICTIONS["emilia-romagna"]
    entries, _ = parse_demetra_search_results(DEMETRA_SEARCH_HTML, config.portal_url, config)
    empty = '<div id="doc_tes_contenuto">  </div>'
    notice = '<div id="NIR_tes_tipo">Documento vigente</div><p class="ndr_mod">(Legge abrogata da ...)</p>' + empty
    link = '<a href="articolo?urn=er:assemblealegislativa:legge:2025;12&amp;dl=LR/12.xml">Testo orig.</a>'
    client = _PortalClient([notice + link, DEMETRA_ARTICLE_HTML.decode()])
    assert client.fetch_and_parse(entries[0], config).vigenza_status == "abrogato"
    for page in [notice, "Documento Finanziario: Testo Coordinato" + empty]:
        with pytest.raises(_MetadataOnly):
            _PortalClient([page]).fetch_and_parse(entries[0], config)
    annex = '<div id="doc_tes_annessi"><a href="download.php?pg=a.doc&amp;pg_t=application/msword">Allegato</a></div>'
    with pytest.raises(_MetadataOnly, match="allegato DOC/PDF"):
        _PortalClient([empty + annex]).fetch_and_parse(entries[0], config)
    with pytest.raises(ValueError, match="no extractable articles"):
        _PortalClient([empty + '<a href="privacy.pdf">Privacy</a>']).fetch_and_parse(entries[0], config)


def test_liguria_failed_document_load_only() -> None:
    config = JURISDICTIONS["liguria"]
    assert config.akm_portal
    entries, _ = parse_akm_search_results(LIGURIA_SEARCH_HTML, config.akm_portal.base_url, config)
    with pytest.raises(_MetadataOnly):
        _PortalClient(["1 caricamento del documento fallito: verificare il percorso"]).fetch_and_parse(entries[0], config)
    with pytest.raises(ValueError, match="no .akm download"):
        _PortalClient(["<html>Unexpected</html>"]).fetch_and_parse(entries[0], config)


def test_basilicata_header_punctuation_and_bracketed_repeal() -> None:
    pages = _WAVE_TWO["basilicata"]
    detail = pages[-1].replace("n. 1", "n., 1").replace("Articolo 1", "[Articolo 1")
    client = _PortalClient([*pages[:-1], detail])
    config = JURISDICTIONS["basilicata"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).articles == [("1", "1. Testo regionale.")]


def test_lazio_abrogata_dall_article_note() -> None:
    catalog, text = _WAVE_TWO["lazio"]
    historical = catalog.replace("vigente", "storico").replace("id=5", "id=39")
    notice = "<div id='contenuto_legge'>Pubblicata sul BUR e abrogata dall'art. 30</div>"
    client = _PortalClient([catalog, notice, historical, text])
    config = JURISDICTIONS["lazio"]
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert client.fetch_and_parse(law, config).vigenza_status == "abrogato"


def test_lazio_bracketed_inline_heading_stops_before_notes() -> None:
    catalog, _ = _WAVE_TWO["lazio"]
    detail = """<div id="contenuto_legge"><p style="text-align: center">
        <b>[</b><em><b> Art.</b><b> </b><b>1</b></em></p><p>Testo regionale.]</p>
        <p>Note:</p><p>Legge abrogata dal numero 16 dell’allegato D.</p></div>"""
    config = JURISDICTIONS["lazio"]
    client = _PortalClient([catalog, detail])
    law, = client.discover_catalog(config, since_year=2025, until_year=2025)
    act = client.fetch_and_parse(law, config)
    assert act.articles == [("1", "Testo regionale.]")]
    assert act.vigenza_status == "abrogato"


def test_akm_discovery_restarts_hit_page_for_each_year() -> None:
    config = JURISDICTIONS["toscana"]

    class StatefulPortal(RegioniClient):
        def get_bytes(self, url: str, **kwargs: Any) -> bytes:
            self.session.cookies.set("page", "last")
            return b"La ricerca ha prodotto 1 risultati"

        def post_bytes(self, url: str, data: Any) -> bytes:
            assert self.session.cookies.get("year") is None
            self.session.cookies.set("year", data["anno"])
            html = TOSCANA_SEARCH_HTML.replace("2026", data["anno"])
            return ("La ricerca ha prodotto 1 risultati" + html).encode()

    rows = StatefulPortal(request_interval=0).discover_catalog(config, since_year=2021, until_year=2023)
    assert [row.doc_date for row in rows] == ["2023-12-21", "2022-12-21", "2021-12-21"]


def test_akm_discovery_rejects_truncated_year() -> None:
    last = TOSCANA_SEARCH_HTML.replace("hlist=next", "hlist=next#").replace("Successiva", "Menu")
    client = _PortalClient(["Home", "La ricerca ha prodotto 2 risultati" + last])
    with pytest.raises(ValueError, match=r"incomplete Regione Toscana catalog for 2026: "
                       r"declared=2, unique URNs=1, last page=1"):
        client.discover_catalog(JURISDICTIONS["toscana"], since_year=2026, until_year=2026)


def test_akm_discovery_allows_duplicate_urn_on_same_page(caplog: pytest.LogCaptureFixture) -> None:
    row = (
        '<tr><td>Leggi regionali</td><td>1984</td><td>10</td>'
        '<td><a href="articolo?urndoc=urn:nir:regione.toscana:legge:1984-02-06;10">Legge 10</a></td>'
        '<td>testo storico</td></tr>'
    )
    page = f"La ricerca ha prodotto 2 risultati<table>{row}{row}</table>"
    rows = _PortalClient(["Home", page]).discover_catalog(
        JURISDICTIONS["toscana"], since_year=1984, until_year=1984,
    )
    assert [r.urn for r in rows] == ["urn:nir:regione.toscana:legge:1984-02-06;10"]
    assert "duplicate URNs: declared=2, rows=2, unique=1" in caplog.text


def test_welex_empty_number_falls_back_to_work_uri() -> None:
    from italia_corpus.regioni_archive import _welex_entries

    uri = "/akn/it-bz/act/lp/pab/1998-01-21/nn"
    entries = _welex_entries({"workFRBRuri": uri, "info": [{
        "workFRBRuri": uri, "workFRBRdate": "1998-01-21", "workFRBRnumber": "",
        "documentSubtype": "lp", "expressionFRBRuri": f"{uri}/deu@1998-02-03",
        "expressionFRBRlanguage": "deu", "expressionFRBRdate": "1998-02-03",
        "docType": "Landesgesetz", "docTitle": "Test", "publicationDate": "1998-02-03",
    }]}, JURISDICTIONS["bolzano"])
    assert len(entries) == 1
    assert entries[0].doc_number == "nn"
    assert entries[0].urn == "urn:nir:provincia.autonoma.bolzano:legge:1998-01-21;nn"


def test_welex_bolzano_partitions_by_year() -> None:
    seen: list[tuple[str, str]] = []

    class RecordingWelex(RegioniClient):
        def get_bytes(self, url: str, **kwargs: Any) -> bytes:
            query = parse_qs(urlparse(url).query)
            seen.append((query["documentSubtype"][0], query["workDate"][0]))
            return b'{"value": [], "count": 0}'

    assert RecordingWelex(request_interval=0).discover_catalog(
        JURISDICTIONS["bolzano"], since_year=2024, until_year=2025,
    ) == []
    assert seen == [
        ("lp", "2025-01-01,2025-12-31"),
        ("lp", "2024-01-01,2024-12-31"),
        ("reg", "2025-01-01,2025-12-31"),
        ("reg", "2024-01-01,2024-12-31"),
    ]


def test_welex_pagination_and_native_multilingual_archive(tmp_path: Path) -> None:
    config = JURISDICTIONS["bolzano"]
    assert {"bolzano", "trentino-alto-adige"}.issubset(DEFAULT_JURISDICTIONS)

    def work(number: int) -> dict[str, Any]:
        uri = f"/akn/it-bz/act/lp/pab/2025-02-17/{number}"
        return {"workFRBRuri": uri, "info": [
            {"workFRBRuri": uri, "workFRBRdate": "2025-02-17", "workFRBRnumber": str(number),
             "documentSubtype": "lp", "expressionFRBRuri": f"{uri}/{language}@{version}",
             "expressionFRBRlanguage": language, "expressionFRBRdate": version,
             "docType": "Legge provinciale", "docTitle": f"Titolo {language}", "publicationDate": "2025-02-18"}
            for language, version in (("ita", "2025-02-18"), ("deu", "2025-02-18"), ("ita", "2025-02-17"),
                                      ("lld-badiot", "2025-02-18"))
        ]}

    class WelexClient(RegioniClient):
        def get_bytes(self, url: str, **kwargs: Any) -> bytes:
            parts = urlparse(url)
            query = parse_qs(parts.query)
            if parts.path.endswith("/search"):
                assert query["workAuthor"] == ["pab"]
                assert query["workDate"] == ["2025-01-01,2025-12-31"]
                if query["documentSubtype"] == ["reg"]:
                    return b'{"value": [], "count": 0}'
                assert query["documentSubtype"] == ["lp"]
                offset = int(query["offset"][0])
                return json.dumps({"value": [work(2 - offset)], "count": 2}).encode()
            assert parts.path.endswith("/document")
            expression = query["uri"][0]
            assert expression.endswith("@2025-02-18")
            uri, variant = expression.rsplit("/", 1)
            language = variant.split("@", 1)[0]
            articles = "" if uri.endswith("/1") else (
                "<article><num>Art. 1</num><paragraph><content><p>Testo.</p></content></paragraph></article>"
            )
            return f"""<akomaNtoso xmlns="{AKN_NS}"><act><meta><identification>
                <FRBRWork><FRBRuri value="{uri}"/></FRBRWork>
                <FRBRExpression><FRBRuri value="{expression}"/><FRBRlanguage language="{language}"/></FRBRExpression>
                </identification></meta><body>{articles}</body></act></akomaNtoso>""".encode()

    client = WelexClient()
    sample = client.discover_catalog(config, since_year=2025, until_year=2025, max_items=1)
    assert {entry.doc_number for entry in sample} == {"2"}
    assert [entry.extra["language"] for entry in sample] == ["ita", "deu", "lld-badiot"]
    with pytest.raises(ValueError, match="identità del documento"):
        wrong = replace(sample[0], extra={**sample[0].extra, "language": "deu"})
        client.fetch_and_parse(wrong, config)
    entries = client.discover_catalog(config, since_year=2025, until_year=2025)
    urls = {entry.item_id: entry.source_text_url or "" for entry in entries}
    archive(tmp_path, jurisdictions=["bolzano"], since_year=2025, until_year=2025, client=client)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        rows = db.execute(
            "SELECT doc_number, item_id, source_format, status, text_complete, articles, relative_path "
            "FROM acts ORDER BY doc_number, item_id"
        ).fetchall()
    assert len(rows) == len({row[1] for row in rows}) == len({row[6] for row in rows}) == 6
    for number, item_id, source_format, status, complete, articles, path in rows:
        assert source_format == "akn"
        assert (status, complete, articles) == (("complete", 1, 1) if number == "2" else ("metadata_only", 0, 0))
        assert (tmp_path / path).read_bytes() == client.get_bytes(urls[item_id])


def test_welex_regional_statute_uses_exact_work_uri() -> None:
    uri = "/akn/it-bz/act/decreto_del_presidente_della_repubblica/stato/1972-08-31/670"
    response = {"count": 1, "value": [{"workFRBRuri": uri, "info": [{
        "workFRBRuri": uri, "workFRBRdate": "1972-08-31", "workFRBRnumber": "670",
        "documentSubtype": "decreto_del_presidente_della_repubblica",
        "expressionFRBRuri": f"{uri}/{lang}@1972-11-10", "expressionFRBRlanguage": lang,
        "expressionFRBRdate": "1972-11-10", "docType": "Statuto speciale", "docTitle": "Statuto",
    } for lang in ("ita", "deu", "lld-badiot", "lld-gherd")]}]}
    client = _PortalClient(['{"count": 0, "value": []}', json.dumps(response)])
    entries = client.discover_catalog(JURISDICTIONS["trentino-alto-adige"], since_year=1972, until_year=1972)
    assert parse_qs(urlparse(client.urls[0]).query)["workAuthor"] == ["taa"]
    assert parse_qs(urlparse(client.urls[1]).query)["workFRBRuri"] == [uri]
    assert [entry.extra["language"] for entry in entries] == ["ita", "deu", "lld-badiot", "lld-gherd"]
    assert {entry.act_type_nir for entry in entries} == {"statuto"}


def test_empty_regional_akn_retains_raw_and_retries_legacy_rows(tmp_path: Path) -> None:
    root = ET.fromstring(TOSCANA_AKM)
    body = root.find("body")
    assert body is not None
    body.clear()
    empty_akm = ET.tostring(root, encoding="unicode")
    search = "La ricerca ha prodotto 1 risultati" + TOSCANA_SEARCH_HTML
    pages = ["Home", search, TOSCANA_ARTICLE_HTML, empty_akm]
    options = dict(jurisdictions=("toscana",), since_year=2026, until_year=2026, max_items=1)
    first = archive(tmp_path, client=_PortalClient(pages), **options)
    assert first["totals"]["acts_complete"] == 0
    assert first["sync_state"][0]["status"] == "partial"
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        raw_path, status = db.execute("SELECT raw_relative_path,status FROM acts").fetchone()
        assert status == "metadata_only"
        assert (tmp_path / raw_path).is_file()
        db.execute("UPDATE acts SET status='complete'")
        db.execute("UPDATE sync_state SET status='complete', complete_count=1")
    second = archive(tmp_path, client=_PortalClient([*pages[:3], TOSCANA_AKM.decode()]), **options)
    assert second["totals"]["acts_complete"] == 1
    assert second["sync_state"][0]["status"] == "partial"
    assert list(iter_records(tmp_path))[0]["articles"] > 0


@pytest.mark.parametrize("detail,status", [
    ('<p>Art.1</p><p>Art. 1</p><p>1. Testo.</p>', "complete"),
    ('<a href="/files/testo.pdf">Testo PDF</a>', "metadata_only"),
])
def test_molise_archive_laws_and_regulations(tmp_path: Path, detail: str, status: str) -> None:
    law = """<table class="views-table"><tr><td class="views-field-title">
        <a href="/node/1">Legge regionale 14 dicembre 1971, n. 1</a></td>
        <td>14/12/71</td><td>Bilancio</td><td>BUR n. 1 del 14 dicembre 1971</td></tr></table>
        <li class="pager-next"><a href="?field_data_value%5Bvalue%5D%5Byear%5D=1971&amp;page=1">Segue</a></li>"""
    regulation = """<table class="views-table"><tr><td class="views-field-title">
        <a href="/node/2">Regolamento regionale 20 dicembre 1971, n. 1</a></td>
        <td>20/12/71</td><td>Regolamento</td></tr></table>"""
    client = _PortalClient([
        law, '<table class="views-table"></table>', regulation,
        f'<article id="node-1">{detail}</article><p>Footer</p>',
        '<article id="node-2"><p>Articolo unico</p><p>1. Disciplina.</p></article>',
    ])
    archive(tmp_path, jurisdictions=["molise"], since_year=1971, until_year=1971, client=client)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute(
            "SELECT urn, status, text_complete, bur_number FROM acts ORDER BY urn"
        ).fetchall() == [
            ("urn:nir:regione.molise:legge:1971-12-14;1", status, int(status == "complete"), "1"),
            ("urn:nir:regione.molise:regolamento:1971-12-20;1", "complete", 1, None),
        ]
    assert "page=1" in client.urls[1]
    assert all(".pdf" not in url for url in client.urls)


def test_veneto_normative_filters_pagination_and_original_text() -> None:
    def results(index: int, total: int, document: str, number: int) -> str:
        return f'''<input name="navigazione1$ctl04" value="{index}" />
        <span class="allPageNum">di {total}</span><dl><dt>
        <a href="{document}.aspx?id={number}" title="Atto regionale n. {number} del 15/01/2025
        (bur n. 10 del 18/01/2025)">Atto</a></dt><dd>Misure regionali</dd></dl>'''

    config = JURISDICTIONS["veneto"]
    statute = '''<input name="navigazione1$ctl04" value="1" />
        <span class="allPageNum">di 1</span><dl><dt>
        <a href="?id=419869" title="legge regionale statutaria n. 1 del 12/05/2025
        (bur n. 67 del 12/05/2025)">Statuto</a></dt><dd>Modifiche allo statuto</dd></dl>'''
    client = _PortalClient([
        results(1, 2, "DettaglioLegge", 1), results(2, 2, "DettaglioLegge", 2),
        results(1, 1, "DettaglioRegolamento", 1), statute,
        """<h2 class='cust-dettaglio-tipo-atto'>Legge regionale</h2>
        <p class='cust-dettaglio-articoli'><p>Art. 1<br>Rubrica</p><p>1. Testo.</p></p>
        <p class='cust-dettaglio-indice'><p>Art. 2 - Indice</p></p></form>""",
    ])
    entries = client.discover_catalog(config, since_year=2025, until_year=2025)
    assert [entry.urn for entry in entries] == [
        "urn:nir:regione.veneto:legge:2025-01-15;1", "urn:nir:regione.veneto:legge:2025-01-15;2",
        "urn:nir:regione.veneto:regolamento:2025-01-15;1",
        "urn:nir:regione.veneto:statuto:2025-05-12;1",
    ]
    assert entries[-1].source_page_url == (
        "https://bur.regione.veneto.it/BurvServices/pubblica/DettaglioLeggeStatutaria.aspx?id=419869"
    )
    assert [("tipo=11" in url, "index=2" in url) for url in client.urls[:2]] == [(True, False), (True, True)]
    assert "tipo=14" in client.urls[2] and "tipo=16" in client.urls[3]
    assert config.source_priority == "regional_original"
    act = client.fetch_and_parse(entries[0], config)
    assert act.articles == [("1", "Rubrica\n1. Testo.")]
    assert (act.bur_number, act.bur_date) == ("10", "2025-01-18")


def test_sicilia_public_act_and_blocked_catalog() -> None:
    url = "https://w3.ars.sicilia.it/lex/L_1947_001.htm"
    raw = """<body><p>Legge Regionale n. 1 del 01 07 1947</p><p>-°-</p>
        <p>Titolo.</p><p>(Gazzetta Ufficiale Regione Siciliana 01 07 1947 n. 3)</p>
        <p>Art. 1.</p><p>1. La disposizione citata recita:</p>
        <p>Art. 2.</p><p>Testo della norma citata.</p>
        <p><center>Art. 2.</center></p><p>Termine.</p></body>""".encode("cp1252")
    act = parse_ars_act(raw, url)
    assert act.entry.urn == "urn:nir:regione.sicilia:legge:1947-07-01;1"
    assert act.entry.title == "Titolo."
    assert act.bur_number == "3"
    assert act.articles == [("1", "1. La disposizione citata recita:\nArt. 2.\nTesto della norma citata."), ("2", "Termine.")]
    client = _PortalClient([])
    with pytest.raises(ValueError, match=r"/icaro/.*robots.txt"):
        client.discover_catalog(JURISDICTIONS["sicilia"], since_year=1947, until_year=1947)
    assert client.urls == []


def test_open_regional_catalogs_keep_metadata_for_s3(tmp_path: Path) -> None:
    client = _PortalClient([
        '{"licenseId":"CC0_10"}',
        '''[{"ids":"lr01","tipo_doc":"legger","data_legge":"2025-06-03T00:00:00.000",
        "numero_legge":"1","titolo":"Bilancio","data_burl":"2025-06-04","numero_burl":"24, suppl.",
        "link_testo_html":{"url":"https://normelombardia.consiglio.regione.lombardia.it/atto"}}]''',
        '''<LEGGIRM><LEGGE><TIPO>regolamento</TIPO><TESTO>abrogato</TESTO><NUMERO>2</NUMERO>
        <DATA_LEGGE>2025-01-02</DATA_LEGGE><TITOLO>Commercio</TITOLO><DATA_BUR>2025-01-10</DATA_BUR>
        <NUMERO_BUR>3</NUMERO_BUR><URL_TESTO>https://www.consiglio.marche.it/atto</URL_TESTO></LEGGE></LEGGIRM>''',
    ])
    reg = tmp_path / "regioni"
    gaz = tmp_path / "gazzetta"
    gaz.mkdir()
    report = archive(reg, jurisdictions=["lombardia", "marche"], since_year=2025, until_year=2025, client=client)
    assert report["totals"]["acts_complete"] == 0
    assert len(client.urls) == 3 and client.urls[-1].endswith("/download/catalogorm.xml")
    assert "data_legge" in client.urls[1] and "2025-01-01" in client.urls[1]
    with sqlite3.connect(reg / "archive.sqlite") as db:
        assert db.execute("SELECT urn,status,text_complete,license,bur_date,bur_number,error FROM acts ORDER BY urn").fetchall() == [
            ("urn:nir:regione.lombardia:legge:2025-06-03;1", "metadata_only", 0, "CC0 1.0", "2025-06-04", "24",
             "NormeLombardia WAF Request Rejected; solo metadati catalogo CC0"),
            ("urn:nir:regione.marche:regolamento:2025-01-02;2", "metadata_only", 0, "CC BY 4.0", "2025-01-10", "3",
             "NormeMarche/Consiglio TLS rotto e BUR CAPTCHA; solo metadati catalogo CC BY 4.0"),
        ]
    with sqlite3.connect(gaz / "archive.sqlite") as db:
        db.execute("CREATE TABLE acts (url TEXT PRIMARY KEY, status TEXT, series TEXT, urn TEXT, record TEXT)")
        (gaz / "atto.xml").write_text(
            "<body>(Pubblicata nel Bollettino Ufficiale della Regione Lombardia n. 24 del 4 giugno 2025)</body>",
            encoding="utf-8",
        )
        record = {"type": "LEGGE REGIONALE", "date": "2025-06-03", "number": "1", "title": "Bilancio", "path": "atto.xml"}
        db.execute("INSERT INTO acts VALUES ('atto','complete','s3','s3-test',?)", (json.dumps(record),))
    assert reconcile_with_s3(reg, gaz)["by_jurisdiction"] == {"lombardia": 1}
    with sqlite3.connect(reg / "archive.sqlite") as db:
        assert db.execute("SELECT status,s3_urn FROM acts WHERE jurisdiction='lombardia'").fetchone() == (
            "metadata_only", "s3-test",
        )


def test_new_source_respects_robots_and_crawl_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    session = requests.Session()
    client = RegioniClient(session=session, request_interval=0)
    calls: list[tuple[str, float]] = []
    current = 100.0

    def sleep(seconds: float) -> None:
        nonlocal current
        current += seconds

    def get(url: str, *, timeout: Any, verify: bool, allow_redirects: bool) -> requests.Response:
        assert verify is True and allow_redirects is False
        calls.append((url, current))
        response = requests.Response()
        response.status_code = 200
        response._content = (b"User-agent: *\nDisallow: /api/\nCrawl-delay: 10\n"
                             if url.endswith("/robots.txt") else b"catalog")
        return response

    monkeypatch.setattr(time, "monotonic", lambda: current)
    monkeypatch.setattr(time, "sleep", sleep)
    monkeypatch.setattr(session, "get", get)
    base = "https://dati.regione.marche.it"
    with pytest.raises(ValueError, match="robots.txt"):
        client.get_bytes(f"{base}/api/3/action/package_show")
    assert client.get_bytes(f"{base}/dataset/leggiregionali") == b"catalog"
    assert client.get_bytes(f"{base}/dataset/leggiregionali/resource/123") == b"catalog"
    assert calls == [
        (f"{base}/robots.txt", 100), (f"{base}/dataset/leggiregionali", 110),
        (f"{base}/dataset/leggiregionali/resource/123", 120),
    ]


def test_new_source_retries_transient_504_with_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    session = requests.Session()
    client = RegioniClient(session=session, request_interval=0)
    statuses = iter([200, 504, 200])
    calls: list[float] = []
    current = 100.0

    def sleep(seconds: float) -> None:
        nonlocal current
        current += seconds

    def get(url: str, *, timeout: Any, verify: bool, allow_redirects: bool) -> requests.Response:
        assert verify is True and allow_redirects is False
        calls.append(current)
        response = requests.Response()
        response.status_code = next(statuses)
        response._content = b"User-agent: *\nAllow: /\n" if url.endswith("/robots.txt") else b'{"value":[]}'
        return response

    monkeypatch.setattr(time, "monotonic", lambda: current)
    monkeypatch.setattr(time, "sleep", sleep)
    monkeypatch.setattr(session, "get", get)
    assert client.get_bytes("https://welex.provinz.bz.it/dbe/core/v2/search") == b'{"value":[]}'
    assert calls == [100.0, 101.0, 106.0]


def test_new_source_retries_timeout_with_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    session = requests.Session()
    client = RegioniClient(session=session, request_interval=0)
    calls: list[float] = []
    current = 100.0

    def sleep(seconds: float) -> None:
        nonlocal current
        current += seconds

    def get(url: str, *, timeout: Any, verify: bool, allow_redirects: bool) -> requests.Response:
        calls.append(current)
        if len(calls) == 2:
            raise requests.ReadTimeout("slow")
        response = requests.Response()
        response.status_code = 200
        response._content = b"User-agent: *\nAllow: /\n" if url.endswith("/robots.txt") else b'{"value":[]}'
        return response

    monkeypatch.setattr(time, "monotonic", lambda: current)
    monkeypatch.setattr(time, "sleep", sleep)
    monkeypatch.setattr(session, "get", get)
    assert client.get_bytes("https://welex.provinz.bz.it/dbe/core/v2/search") == b'{"value":[]}'
    assert calls == [100.0, 101.0, 106.0]

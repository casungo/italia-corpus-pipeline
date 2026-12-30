"""Unit tests for the regional legislation archive (Phase 3 pilot connectors)."""

from __future__ import annotations

import argparse
import json
import sqlite3
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest

from italia_corpus.akn import AKN_NS
from italia_corpus.regioni_archive import (
    ALL_JURISDICTIONS,
    JURISDICTIONS,
    SOURCE_PRIORITY_ORDER,
    CatalogEntry,
    JurisdictionConfig,
    ParsedAct,
    RegioniClient,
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
    expected = len(ALL_JURISDICTIONS)
    client = _FakeRegioniClient()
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

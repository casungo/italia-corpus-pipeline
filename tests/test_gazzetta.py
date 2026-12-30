import hashlib
import json
import xml.etree.ElementTree as ET
from datetime import date
from html.parser import HTMLParser

import pytest

from italia_corpus import gazzetta
from italia_corpus.akn import extract_frontmatter, parse_akn_xml
from italia_corpus.gazzetta import Collector, add_to_snapshot, official_url, reconcile

ACT = '''<meta property="eli:id_local" content="26A00001">
<meta property="eli:date_publication" content="2026-10-22">
<meta property="eli:date_document" content="2026-10-10">
<meta property="eli:type_document" resource="gu:tables/resource-type#DECRETO">
<span property="eli:title">Un decreto di prova</span>
<iframe src="/atto/serie_generale/caricaAlberoArticoli/originario?code=26A00001"></iframe>'''
TREE = '<a href="/atto/serie_generale/caricaArticolo?art.idArticolo=1">1</a>'


def test_acquisition_keeps_original_identity_provenance_and_cached_checksum(tmp_path, monkeypatch):
    collector = Collector(tmp_path)
    def fetch(url, **kwargs):
        if "caricaAlbero" in url:
            return TREE.encode()
        if "caricaArticolo?" in url:
            return '<pre>Art. 1\nTesto originale con <b>parole</b> separate.</pre>'.encode()
        return ACT.encode()
    monkeypatch.setattr(collector, "get", fetch)
    source = collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg")
    xml = tmp_path / source["path"]
    fm = extract_frontmatter(parse_akn_xml(xml.read_text()), "O")
    assert fm.fonte == "Gazzetta Ufficiale" and fm.fonte_versione == "originale"
    assert fm.data_pubblicazione == "2026-10-22" and fm.stato_atto == "ignoto"
    assert hashlib.sha256(xml.read_bytes()).hexdigest() == source["xml_sha256"]
    info = add_to_snapshot(tmp_path / "snapshot", tmp_path, {"acts": {source["url"]: source}}, [])
    assert info["originals"] == 1 and info["matched"] == 0
    assert "parole separate" in next((tmp_path / "snapshot" / "originals").rglob("*.md")).read_text()


@pytest.mark.parametrize("url", ["https://evil.test/atto", "//evil.test/a", "http://www.gazzettaufficiale.it/a",
                                "https://www.gazzettaufficiale.it@evil.test/a"])
def test_external_urls_are_rejected(url):
    with pytest.raises(ValueError, match="non-official"):
        official_url(url)


def test_reconciliation_requires_publication_date_as_well_as_code():
    from types import SimpleNamespace
    source = {"code": "047U0001", "publication_date": "1947-12-27", "urn": "urn:gu:test"}
    candidate = SimpleNamespace(metadata=SimpleNamespace(
        codice_redazionale="047U0001", data_pubblicazione="1947-01-01", urn="urn:nir:other"))
    aliases, unresolved = reconcile({"acts": {"url": source}}, [candidate])
    assert not aliases and unresolved[0]["reason"] == "unmatched"
    candidate.metadata.data_pubblicazione = "1947-12-27"
    aliases, _ = reconcile({"acts": {"url": source}}, [candidate])
    assert aliases == {"urn:gu:test": "urn:nir:other"}
    candidate.metadata.urn = "urn:gu:test"
    assert reconcile({"acts": {"url": source}}, [candidate])[0] == {}


def test_constitutional_series_identity_uses_verified_frames_and_allows_hyphens(tmp_path, monkeypatch):
    collector = Collector(tmp_path)
    detail = '''<h3 class="consultazione">Sentenza della Corte costituzionale</h3>
    <iframe src="/atto/corte_costituzionale/caricaArticoloDefault/originario?atto.codiceRedazionale=T-260171&amp;atto.dataPubblicazioneGazzetta=2026-10-21&amp;atto.tipoProvvedimento=SENTENZA"></iframe>'''
    monkeypatch.setattr(collector, "get", lambda url: (
        '<pre>Testo della sentenza.</pre>'.encode() if "caricaArticoloDefault" in url else detail.encode()
    ))
    source = collector.acquire_act('/atto/corte_costituzionale/caricaDettaglioAtto/originario?atto.codiceRedazionale=T-260171&atto.dataPubblicazioneGazzetta=2026-10-21', 's1')
    fm = extract_frontmatter(parse_akn_xml((tmp_path / source["path"]).read_text()), "O")
    assert source["code"] == "T-260171" and fm.data is None
    assert fm.data_pubblicazione == "2026-10-21" and fm.tipo == "SENTENZA"


def test_article_text_and_pdf_links_use_one_html_pass_without_pdf_downloads(tmp_path, monkeypatch):
    collector = Collector(tmp_path)
    act_url = official_url("/eli/id/2026/10/22/26A00001/sg")
    tree_url = "/atto/serie_generale/caricaAlberoArticoli/originario?code=26A00001"
    article_url = "/atto/serie_generale/caricaArticolo?art.idArticolo=1"
    body = ('<div class="bodyTesto">Testo disponibile.<br>Seconda riga.</div>'
            '<a href="/do/atto/serie_generale/caricaPdf?id=1"><span>Allegato</span></a>'
            '<a href="/atti/allegato.PDF?versione=2#pagina">PDF</a>'
            '<a href="/do/atto/serie_generale/caricaPdf?id=1">Duplicato</a>')
    decodes = []
    parses = []
    requests = []

    class ArticleBytes(bytes):
        def decode(self, encoding):
            decodes.append(encoding)
            return super().decode(encoding)

    def feed(parser, html):
        if html == body:
            parses.append(html)
        return original_feed(parser, html)

    def fetch(url):
        requests.append(url)
        return payloads[url]

    original_feed = HTMLParser.feed
    payloads = {act_url: ACT.encode(), tree_url: TREE.encode(), article_url: ArticleBytes(body.encode())}
    monkeypatch.setattr(HTMLParser, "feed", feed)
    monkeypatch.setattr(collector, "get", fetch)
    result = collector.acquire_act(act_url, "sg")

    assert requests == [act_url, tree_url, article_url]
    assert decodes == ["utf-8"] and len(parses) == 1
    assert result["text_complete"] is False
    assert [r for r in result["resources"] if r.get("format") == "pdf"] == [
        {"url": official_url(link), "format": "pdf", "text_status": "not_extracted"}
        for link in ("/atti/allegato.PDF?versione=2", "/do/atto/serie_generale/caricaPdf?id=1")
    ]
    assert not (tmp_path / "assets").exists()
    xml = tmp_path / result["path"]
    assert "<p>Testo disponibile.</p><p>Seconda riga.</p>" in xml.read_text()
    assert result["xml_bytes"] == xml.stat().st_size
    inventory = {"acts": {act_url: result}}
    snapshot = tmp_path / "snapshot"
    assert add_to_snapshot(snapshot, tmp_path, inventory, [])["originals"] == 1
    assert not (snapshot / "originals" / "assets").exists()

    # Legacy inventory entries can still carry checksummed local attachments.
    attachment = tmp_path / "legacy.pdf"
    data = b"%PDF-1.7\nlegacy\n%%EOF"
    attachment.write_bytes(data)
    result["resources"].extend([
        {"format": "pdf", "path": attachment.name, "sha256": hashlib.sha256(data).hexdigest()},
        {"format": "pdf", "path": "missing.pdf"},
    ])
    add_to_snapshot(snapshot, tmp_path, inventory, [])
    assert list((snapshot / "originals" / "assets").iterdir()) == [
        snapshot / "originals" / "assets" / "legacy.pdf"
    ]
    assert (snapshot / "originals" / "assets" / "legacy.pdf").read_bytes() == data


def test_collect_batches_checkpoints_and_flushes_completed_acts_on_interrupt(tmp_path, monkeypatch):
    today = date.today().isoformat()
    issue = f"/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta={today}"
    acts = [f"/atto/serie_generale/caricaDettaglioAtto/originario?id={n:02}" for n in range(28)]
    saved_counts = []
    original_write = gazzetta.write_json

    def write(path, inventory):
        saved_counts.append(len(inventory["acts"]))
        original_write(path, inventory)

    def fetch(self, url, **kwargs):
        links = [issue] if url.startswith("/30giorni/") else acts
        return "".join(f'<a href="{link}">link</a>' for link in links).encode()

    def acquire(self, url, series):
        if url.endswith("27"):
            raise KeyboardInterrupt
        return {"path": "act.xml"}

    monkeypatch.setattr(gazzetta, "write_json", write)
    monkeypatch.setattr(Collector, "get", fetch)
    monkeypatch.setattr(Collector, "acquire_act", acquire)
    with pytest.raises(KeyboardInterrupt):
        gazzetta.collect(tmp_path, today, today)
    assert saved_counts == [25, 27]
    assert set(json.loads((tmp_path / "inventory.json").read_text())["acts"]) == {
        official_url(act) for act in acts[:-1]
    }


def test_fast_full_act_stampa_parses_header_paired_notes_and_graphical_marker(tmp_path, monkeypatch):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=True)
    calls = []
    stampa_html = (
        '<div id="testa_atto_preview">'
        '<p class="grassetto"><h1 class="consultazione">MINISTERO DELL\'INTERNO</h1>'
        'LEGGE 27 novembre 2026, n. 228&nbsp;</p>'
        '<pre>Misure di prova. (26G00246)</pre>'
        '<span class="riferimento">(GU n.286 del 9-12-2026)</span>'
        '</div>'
        '<div class="wrapper_pre">'
        '<PRE>                               Art. 1\nTesto primo articolo.</PRE>'
        '<PRE>Note all\'art. 1:\nNota esplicativa.</PRE>'
        '<PRE>                               Art. 2-bis\nTesto secondo articolo.\n'
        '<span>Parte di provvedimento in formato grafico</span></PRE>'
        '<PRE></PRE>'
        '</div>'
    ).encode("utf-8")

    def fake_request(url, *, data=None, refresh=False, deadline_monotonic=None):
        calls.append((url, data))
        return stampa_html

    monkeypatch.setattr(collector, "request", fake_request)
    url = "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2026-12-09&atto.codiceRedazionale=26G00246"
    source = collector.acquire_act(url, "sg")

    assert len(calls) == 1
    assert calls[0][0] == f"{gazzetta.BASE}/atto/stampa/serie_generale/originario"
    assert calls[0][1]["noteSelected"] == "1"
    assert calls[0][1]["codiceRedazionale"] == "26G00246"
    assert source["type"] == "LEGGE"
    assert source["date"] == "2026-11-27"
    assert source["number"] == "228"
    assert source["title"] == "Misure di prova. (26G00246)"
    assert source["articles"] == 2
    assert source["text_complete"] is False
    assert not (tmp_path / "http").exists()
    xml_path = tmp_path / source["path"]
    xml_text = xml_path.read_text(encoding="utf-8")
    assert "Nota esplicativa." in xml_text
    assert 'eId="art_2-bis"' in xml_text
    fm = extract_frontmatter(parse_akn_xml(xml_text), "O")
    assert fm.tipo == "LEGGE" and fm.numero == "228" and fm.data == "2026-11-27"
    assert fm.data_pubblicazione == "2026-12-09" and fm.fonte == "Gazzetta Ufficiale"
    assert hashlib.sha256(xml_path.read_bytes()).hexdigest() == source["xml_sha256"]


def test_fast_full_act_corte_costituzionale_uses_vedi_menu_html(tmp_path, monkeypatch):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=True)
    calls = []
    menu_html = (
        '<div id="testa_atto_preview" style="padding:2em;">'
        '<p class="grassetto">N. 154 ORDINANZA 8 - 20 luglio 2020</p>'
        '<pre>Giudizio di prova.</pre>'
        '<span class="riferimento">(GU n.30 del 22-7-2020 )</span>'
        '</div>'
        '<div class="wrapper_pre">'
        '<PRE>Composizione del collegio.</PRE>'
        '<PRE>Motivazione della Corte.</PRE>'
        '<PRE>PER QUESTI MOTIVI</PRE>'
        '</div>'
    ).encode("utf-8")

    def fake_request(url, *, data=None, refresh=False, deadline_monotonic=None):
        calls.append((url, data))
        return menu_html

    monkeypatch.setattr(collector, "request", fake_request)
    url = "/atto/corte_costituzionale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2020-07-22&atto.codiceRedazionale=T-200154"
    source = collector.acquire_act(url, "s1")

    assert len(calls) == 1
    assert "/atto/vediMenuHTML?" in calls[0][0] and calls[0][1] is None
    assert source["type"] == "ORDINANZA"
    assert source["number"] == "154"
    assert source["date"] == "2020-07-20"
    assert source["articles"] == 3
    assert source["text_complete"] is True


def test_fast_full_act_falls_back_on_date_mismatch_or_http_500(tmp_path, monkeypatch):
    import requests as req

    collector = Collector(tmp_path, cache_http=False, fast_full_act=True)
    mismatched = (
        '<div id="testa_atto_preview">'
        '<p class="grassetto">DECRETO 10 ottobre 2026</p>'
        '<pre>Titolo sbagliato</pre>'
        '<span class="riferimento">(GU n.1 del 1-1-2020)</span>'
        '</div><div class="wrapper_pre"><PRE>Testo.</PRE></div>'
    ).encode("utf-8")
    seen = []

    def fake_request(url, *, data=None, refresh=False, deadline_monotonic=None):
        seen.append((url, data is not None))
        if "/atto/stampa/" in url:
            if len(seen) == 1:
                return mismatched
            resp = req.Response()
            resp.status_code = 500
            raise req.HTTPError("server error", response=resp)
        if "caricaAlbero" in url:
            return TREE.encode()
        if "caricaArticolo?" in url:
            return b"<pre>Art. 1\nTesto di fallback.</pre>"
        return ACT.encode()

    monkeypatch.setattr(collector, "request", fake_request)
    source1 = collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg")
    assert source1["identity_source"] == "ELI"
    assert seen[0][1] is True and len(seen) == 4

    seen.clear()
    # Second call triggers HTTP 500 on stampa -> clean fallback.
    seen.append(("marker", False))
    source2 = collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg")
    assert source2["identity_source"] == "ELI"


def test_acquire_act_checks_deadline_between_fallback_articles(tmp_path, monkeypatch):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    tree_two = (
        '<a href="/atto/serie_generale/caricaArticolo?art.idArticolo=1">1</a>'
        '<a href="/atto/serie_generale/caricaArticolo?art.idArticolo=2">2</a>'
    ).encode()
    clock = [0.0]
    monkeypatch.setattr(gazzetta.time, "monotonic", lambda: clock[0])

    def fake_request(url, *, data=None, refresh=False, deadline_monotonic=None):
        if "caricaAlbero" in url:
            return tree_two
        if "idArticolo=1" in url:
            clock[0] = 10.0  # Exhaust deadline after article 1.
            return b"<pre>Art. 1</pre>"
        if "idArticolo=2" in url:
            pytest.fail("article 2 should not be fetched after deadline")
        return ACT.encode()

    monkeypatch.setattr(collector, "request", fake_request)
    with pytest.raises(gazzetta.DeadlineReached):
        collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg", deadline_monotonic=5.0)


def test_control_bytes_in_gu_tables_do_not_join_numbers_or_change_archived_xml(
    tmp_path, monkeypatch,
):
    from italia_corpus.hf_publish import _build_gazzetta_record

    collector = Collector(tmp_path)

    def fetch(url):
        if "caricaAlbero" in url:
            return TREE.encode()
        if "caricaArticolo?" in url:
            return b"<pre>Art. 1\nImporto 105,00\x0f2</pre>"
        return ACT.encode()

    monkeypatch.setattr(collector, "get", fetch)
    source = collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg")
    xml = tmp_path / source["path"]
    clean = xml.read_bytes()
    assert b"105,00 2" in clean and source["xml_sha256"] == hashlib.sha256(clean).hexdigest()
    parse_akn_xml(clean.decode())

    # Older exports include the raw shift-in byte from the Gazzetta print view.
    original = clean.replace(b"105,00 2", b"105,00\x0f2")
    xml.write_bytes(original)
    item = (str(tmp_path), source["urn"], [source])
    with pytest.raises(ValueError, match="archived checksum"):
        _build_gazzetta_record(item)
    source["xml_sha256"] = hashlib.sha256(original).hexdigest()
    record, _, _ = _build_gazzetta_record(item)
    assert "105,00 2" in record["text"]
    snapshot = tmp_path / "snapshot"
    info = add_to_snapshot(snapshot, tmp_path, {"acts": {source["url"]: source}}, [])
    assert "105,00 2" in (snapshot / info["files"][0]).read_text()
    assert xml.read_bytes() == original

    broken = original[:-10]
    xml.write_bytes(broken)
    source["xml_sha256"] = hashlib.sha256(broken).hexdigest()
    with pytest.raises(ET.ParseError):
        _build_gazzetta_record(item)


def test_parse_gazzetta_header_normative_classification_and_frames_date_fallback(
    tmp_path, monkeypatch,
):
    # Date range with number and truncated tail cleanup.
    assert gazzetta.parse_gazzetta_header("ORDINANZA 8 - 20 luglio 2020, n. 154") == (
        "ORDINANZA", "2020-07-20", "154",
    )
    assert gazzetta.parse_gazzetta_header("DECRETO 15 marzo 2024, n. 42") == (
        "DECRETO", "2024-03-15", "42",
    )
    act_type, act_date, act_num = gazzetta.parse_gazzetta_header("DECRETO 15 marzo 202")
    assert act_type == "DECRETO" and act_date == "" and act_num == ""

    assert gazzetta.is_normative_act_type("LEGGE") is True
    assert gazzetta.is_normative_act_type("DECRETO LEGISLATIVO") is True
    assert gazzetta.is_normative_act_type("SENTENZA") is True
    assert gazzetta.is_normative_act_type("COMUNICATO") is False
    assert gazzetta.is_normative_act_type("AVVISO DI RETTIFICA") is False
    assert gazzetta.is_normative_act_type("ERRATA-CORRIGE") is False

    # Frames fallback extracts act date and number from detail h2/h3 headings.
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    detail = (
        '<h2 class="consultazione">DECRETO 14 febbraio 2025, n. 19</h2>'
        '<h3 class="consultazione">Disposizioni attuative</h3>'
        '<iframe src="/atto/serie_generale/caricaArticoloDefault/originario'
        '?atto.codiceRedazionale=25A00999&amp;atto.dataPubblicazioneGazzetta=2025-02-20'
        '&amp;atto.tipoProvvedimento=DECRETO"></iframe>'
    )
    monkeypatch.setattr(collector, "get", lambda url: (
        b"<pre>Art. 1\nTesto del decreto.</pre>" if "caricaArticoloDefault" in url
        else detail.encode("utf-8")
    ))
    source = collector.acquire_act(
        "/atto/serie_generale/caricaDettaglioAtto/originario"
        "?atto.codiceRedazionale=25A00999&atto.dataPubblicazioneGazzetta=2025-02-20",
        "sg",
    )
    assert source["date"] == "2025-02-14"
    assert source["number"] == "19"
    assert source["is_normative"] is True


def test_loading_placeholder_raises_non_textual_while_other_empty_pages_fail(tmp_path, monkeypatch):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    url = (
        "/atto/serie_generale/caricaDettaglioAtto/originario"
        "?atto.codiceRedazionale=039U2245&atto.dataPubblicazioneGazzetta=1940-06-15"
    )
    placeholder = (
        '<div id="elenco_hp"><div class="colonna_ultima intestazione">Serie Generale</div>'
        '<h2>Gazzetta in fase di caricamento</h2></div>'
    ).encode("utf-8")
    monkeypatch.setattr(collector, "get", lambda _url: placeholder)
    with pytest.raises(gazzetta.NonTextualPublication, match="loading placeholder"):
        collector.acquire_act(url, "sg")

    monkeypatch.setattr(collector, "get", lambda _url: b"<html><body><div>Vuoto</div></body></html>")
    with pytest.raises(ValueError, match="missing verifiable Gazzetta identity"):
        collector.acquire_act(url, "sg")


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("LEGGE 7 gennaio 2014, n. 1 (Raccolta 2014)", ("LEGGE", "2014-01-07", "1")),
        (
            "DECRETO-LEGGE 24 gennaio 2012, n. 1 (Raccolta 2012)",
            ("DECRETO-LEGGE", "2012-01-24", "1"),
        ),
        (
            "REGIO DECRETO 29 dicembre 1861, n. 408 sexies",
            ("REGIO DECRETO", "1861-12-29", "408 sexies"),
        ),
        (
            "REGIO DECRETO 23 dicembre 1865, n. 2753 quinquies",
            ("REGIO DECRETO", "1865-12-23", "2753 quinquies"),
        ),
        (
            "REGIO DECRETO 30 dicembre 1872, n. 1210 ter",
            ("REGIO DECRETO", "1872-12-30", "1210 ter"),
        ),
        (
            "REGIO DECRETO 30 dicembre 1888, n. 5888 octies",
            ("REGIO DECRETO", "1888-12-30", "5888 octies"),
        ),
        (
            "REGIO DECRETO 1 gennaio 1900, n. 1177 bis",
            ("REGIO DECRETO", "1900-01-01", "1177 bis"),
        ),
        (
            "REGIO DECRETO 2 gennaio 1900, n. 5888 quater",
            ("REGIO DECRETO", "1900-01-02", "5888 quater"),
        ),
        (
            "REGIO DECRETO 3 gennaio 1900, n. 639 decies",
            ("REGIO DECRETO", "1900-01-03", "639 decies"),
        ),
    ],
)
def test_parse_gazzetta_header_raccolta_and_latin_ordinals(header, expected):
    assert gazzetta.parse_gazzetta_header(header) == expected


def test_acquire_act_extracts_missing_number_from_heading_when_eli_date_present(
    tmp_path, monkeypatch,
):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    detail = (
        '<meta property="eli:id_local" content="24G00001">'
        '<meta property="eli:date_publication" content="2024-01-10">'
        '<meta property="eli:date_document" content="2024-01-07">'
        '<meta property="eli:type_document" resource="gu:tables/resource-type#LEGGE">'
        '<h2 class="consultazione">LEGGE 6 gennaio 2024, n. 1 (Raccolta 2024)</h2>'
        '<h3 class="consultazione">Disposizioni di prova</h3>'
        '<iframe src="/atto/serie_generale/caricaAlberoArticoli/originario?code=24G00001"></iframe>'
    ).encode("utf-8")

    def fetch(url):
        if "caricaAlbero" in url:
            return TREE.encode("utf-8")
        if "caricaArticolo?" in url:
            return b"<pre>Art. 1\nTesto della legge.</pre>"
        return detail

    monkeypatch.setattr(collector, "get", fetch)
    source = collector.acquire_act("/eli/id/2024/01/10/24G00001/sg", "sg")
    assert source["date"] == "2024-01-07"
    assert source["type"] == "LEGGE"
    assert source["number"] == "1"


def test_acquire_act_checks_h3_for_missing_number_when_h2_has_no_header(tmp_path, monkeypatch):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    detail = (
        '<meta property="eli:id_local" content="24G00002">'
        '<meta property="eli:date_publication" content="2024-01-10">'
        '<meta property="eli:date_document" content="2024-01-07">'
        '<meta property="eli:type_document" resource="gu:tables/resource-type#DECRETO">'
        '<h2 class="consultazione">MINISTERO DELL\'INTERNO</h2>'
        '<h3 class="consultazione">DECRETO 7 gennaio 2024, n. 42 bis</h3>'
        '<iframe src="/atto/serie_generale/caricaAlberoArticoli/originario?code=24G00002"></iframe>'
    ).encode("utf-8")

    def fetch(url):
        if "caricaAlbero" in url:
            return TREE.encode("utf-8")
        if "caricaArticolo?" in url:
            return b"<pre>Art. 1\nTesto del decreto.</pre>"
        return detail

    monkeypatch.setattr(collector, "get", fetch)
    source = collector.acquire_act("/eli/id/2024/01/10/24G00002/sg", "sg")
    assert source["date"] == "2024-01-07"
    assert source["type"] == "DECRETO"
    assert source["number"] == "42 bis"


def test_acquire_act_does_not_steal_cited_law_number_from_h3_for_numberless_decree(
    tmp_path, monkeypatch,
):
    collector = Collector(tmp_path, cache_http=False, fast_full_act=False)
    detail = (
        '<meta property="eli:id_local" content="99A11263">'
        '<meta property="eli:date_publication" content="2000-01-05">'
        '<meta property="eli:date_document" content="1999-12-16">'
        '<meta property="eli:type_document" resource="gu:tables/resource-type#DECRETO">'
        '<h2 class="consultazione">DECRETO 16 dicembre 1999</h2>'
        '<h3 class="consultazione">Autorizzazione di cui alla legge 4 gennaio 1968, n. 15.</h3>'
        '<iframe src="/atto/serie_generale/caricaAlberoArticoli/originario?code=99A11263"></iframe>'
    ).encode("utf-8")

    def fetch(url):
        if "caricaAlbero" in url:
            return TREE.encode("utf-8")
        if "caricaArticolo?" in url:
            return b"<pre>Art. 1\nTesto del decreto.</pre>"
        return detail

    monkeypatch.setattr(collector, "get", fetch)
    source = collector.acquire_act("/eli/id/2000/01/05/99A11263/sg", "sg")
    assert source["date"] == "1999-12-16"
    assert source["type"] == "DECRETO"
    assert source["number"] == ""


def test_extract_s3_metadata_regions_provinces_bur_and_fallbacks():
    toscana_rec = {
        "urn": "urn:gu:s3:2008-03-08;008R0066",
        "type": "LEGGE REGIONALE",
        "date": "2007-12-11",
        "number": "65",
        "title": "Modifiche alla legge regionale 3 aprile 2006, n. 12.",
    }
    toscana_xml = (
        "<akomaNtoso><act><body><article><p>"
        "(Pubblicata nel Bollettino ufficiale della Regione Toscana n. 41 del 14 dicembre 2007)"
        " IL CONSIGLIO REGIONALE Ha approvato</p></article></body></act></akomaNtoso>"
    )
    meta = gazzetta.extract_s3_metadata(toscana_rec, toscana_xml)
    assert meta == {
        "ente_tipo": "regione",
        "ente_nome": "Toscana",
        "ente_slug": "toscana",
        "bur_date": "2007-12-14",
        "bur_number": "41",
        "doc_date": "2007-12-11",
        "doc_number": "65",
        "nir_urn_candidate": "urn:nir:regione.toscana:legge:2007-12-11;65",
    }
    assert toscana_rec["urn"] == "urn:gu:s3:2008-03-08;008R0066"

    fvg_rec = {
        "urn": "urn:gu:s3:2024-08-03;23R00549",
        "type": "DECRETO DEL PRESIDENTE DELLA REGIONE",
        "date": "",
        "number": "",
        "title": "Regolamento contributi.",
    }
    fvg_xml = (
        "<akomaNtoso><act><body><article><p>"
        "(Pubblicato nel Bollettino Ufficiale della Regione autonoma Friuli Venezia Giulia "
        "dell'11 ottobre 2023, n. 41) ... Trieste, 2 ottobre 2023</p></article></body></act></akomaNtoso>"
    )
    fvg_meta = gazzetta.extract_s3_metadata(fvg_rec, fvg_xml)
    assert fvg_meta["ente_tipo"] == "regione"
    assert fvg_meta["ente_nome"] == "Friuli-Venezia Giulia"
    assert fvg_meta["ente_slug"] == "friuli.venezia.giulia"
    assert fvg_meta["bur_date"] == "2023-10-11"
    assert fvg_meta["bur_number"] == "41"
    assert fvg_meta["doc_date"] == "2023-10-02"
    assert fvg_meta["nir_urn_candidate"] is None  # missing doc_number

    trento_rec = {
        "urn": "urn:gu:s3:1988-08-20;088R0426",
        "type": "LEGGE PROVINCIALE",
        "date": "1988-03-08",
        "number": "12",
        "title": "Norme della provincia autonoma di Trento.",
    }
    trento_xml = (
        "<akomaNtoso><act><body><article><p>"
        "(Pubblicata nel Bollettino ufficiale della Regione Trentino-Alto Adige n. 16 del 5 aprile 1988)"
        " ... Trento, addi' 8 marzo 1988</p></article></body></act></akomaNtoso>"
    )
    trento_meta = gazzetta.extract_s3_metadata(trento_rec, trento_xml)
    assert trento_meta["ente_tipo"] == "provincia_autonoma"
    assert trento_meta["ente_nome"] == "Trento"
    assert trento_meta["ente_slug"] == "trento"
    assert trento_meta["bur_date"] == "1988-04-05"
    assert trento_meta["bur_number"] == "16"
    assert trento_meta["nir_urn_candidate"] == "urn:nir:provincia.autonoma.trento:legge:1988-03-08;12"

    notice_rec = {
        "urn": "urn:gu:s3:1994-05-01;094R0539",
        "type": "AVVISO DI RETTIFICA",
        "date": "",
        "number": "",
        "title": "Avviso di rettifica alla legge regionale della Toscana 12 gennaio 1994, n. 4.",
    }
    notice_meta = gazzetta.extract_s3_metadata(notice_rec, "<akomaNtoso><act><body></body></act></akomaNtoso>")
    assert notice_meta["nir_urn_candidate"] is None



def test_s3_bur_issue_not_supplement_or_section():
    rec = {"type": "DECRETO DEL PRESIDENTE DELLA PROVINCIA"}
    for reference, number in [
        ("Supplemento n. 2 al Bollettino Ufficiale della Regione Trentino-Alto Adige "
         "n. 15/Sez. gen. del 13 aprile 2023", "15"),
        ("Bollettino Ufficiale della Regione Trentino Alto-Adige n. 24/Sez. Gen. "
         "del 15 giugno 2020, Numero Straordinario n. 2", "24"),
        ("Numero straordinario n. 1 del 21 marzo 2025, al Bollettino Ufficiale "
         "della Regione Trentino-Alto Adige n. 12/2025 - Sez. Gen.", "12"),
    ]:
        xml = f"<body>(Pubblicato nel {reference})</body>"
        meta = gazzetta.extract_s3_metadata(rec, xml)
        assert meta["bur_number"] == number
        assert meta["ente_slug"] is None
        assert gazzetta.s3_has_trentino_bur(xml)


def test_s3_regional_promulgation_despite_provincial_label():
    xml = (
        "<body>(Pubblicata nel Bollettino Ufficiale della Regione Liguria "
        "- Parte I - n. 12 Supplemento II del 3 agosto 2022) "
        "Il Consiglio regionale ha approvato. Data a Genova addi' 1° agosto 2022</body>"
    )
    meta = gazzetta.extract_s3_metadata({"type": "LEGGE PROVINCIALE"}, xml)
    assert (meta["ente_tipo"], meta["ente_slug"]) == ("regione", "liguria")
    assert meta["doc_date"] == "2022-08-01"
    assert meta["doc_number"] is None


def test_s3_promulgation_before_annex():
    xml = (
        "<body>(Pubblicata nel Bollettino Ufficiale della Regione Emilia-Romagna "
        "n. 198 del 25 luglio 2025) ... come legge della Regione Emilia-Romagna. "
        "Bologna, 25 luglio 2025 DE PASCALE Allegato A " + "..." * 300 + "</body>"
    )
    assert gazzetta.extract_s3_metadata({"type": "LEGGE REGIONALE"}, xml)["doc_date"] == "2025-07-25"

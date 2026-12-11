import hashlib
import json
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

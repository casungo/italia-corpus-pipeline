import hashlib

import pytest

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


def test_unreadable_upstream_pdf_is_preserved_and_text_marked_incomplete(tmp_path, monkeypatch):
    collector = Collector(tmp_path)
    broken = b'%PDF-1.7\ntruncated upstream file'
    def fetch(url, **kwargs):
        if 'caricaPdf?' in url:
            return broken
        if 'caricaAlbero' in url:
            return TREE.encode()
        if 'caricaArticolo?' in url:
            return b'<pre>Testo disponibile.</pre><a href="/do/atto/serie_generale/caricaPdf?id=1">allegato</a>'
        return ACT.encode()
    monkeypatch.setattr(collector, 'get', fetch)
    result = collector.acquire_act('/eli/id/2026/10/22/26A00001/sg', 'sg')
    assert result['text_complete'] is False
    attachment = next(r for r in result['resources'] if r.get('format') == 'pdf')
    assert attachment['text_status'] == 'unreadable_pdf' and attachment['extraction_error']
    assert (tmp_path/attachment['path']).read_bytes() == broken
    assert 'Testo disponibile.' in (tmp_path/result['path']).read_text()

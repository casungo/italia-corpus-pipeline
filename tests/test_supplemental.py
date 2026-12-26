from italia_corpus.supplemental import _BodyParser, _akn_document
from italia_corpus.akn import akn_xml_to_markdown
import xml.etree.ElementTree as ET


def test_normattiva_body_and_supplemental_akn() -> None:
    parser = _BodyParser()
    parser.feed('<nav>noise</nav><div class="bodyTesto"><h2>Titolo</h2><p>Testo <b>vigente</b>.</p></div>')
    source = {
        "code": "001G0429", "date": "2001-10-20", "number": "380",
        "type": "DPR", "title": "Edilizia",
        "urn": "urn:nir:stato:decreto.presidente.repubblica:2001-06-06;380",
    }
    root = _akn_document(source, [("1", parser.text())])
    _, markdown, stats = akn_xml_to_markdown(
        ET.tostring(root, encoding="unicode"), {source["urn"]: "atti/001G0429.md"},
        "atti/001G0429.md", "O",
    )
    assert "Titolo" in markdown and "Testo vigente" in markdown
    assert stats.articles == 1


def test_recurring_external_targets_are_supplemental_sources() -> None:
    from italia_corpus.supplemental import SOURCES

    by_code = {source["code"]: source for source in SOURCES}
    # i target esterni piu' ricorrenti fuori collezione (censimento sui render del corpus)
    for code, urn in {
        "088G0458": "urn:nir:stato:legge:1988-08-23;400",
        "090G0294": "urn:nir:stato:legge:1990-08-07;241",
        "031U0889": "urn:nir:stato:legge:1931-06-15;889",
        "035U1071": "urn:nir:stato:regio.decreto.legge:1935-06-20;1071",
        "062U1643": "urn:nir:stato:legge:1962-12-06;1643",
        "081U0689": "urn:nir:stato:legge:1981-11-24;689",
        "009G0201": "urn:nir:stato:legge:2009-12-31;196",
    }.items():
        assert by_code[code]["urn"] == urn
    assert by_code["047U0001"]["urn"] == "urn:nir:stato:costituzione"


def test_supplemental_write_failure_keeps_previous_xml(tmp_path, monkeypatch) -> None:
    import pytest
    from italia_corpus import supplemental

    source = next(source for source in supplemental.SOURCES if source["code"] == "001G0429")
    monkeypatch.setattr(supplemental, "SOURCES", (source,))
    monkeypatch.setattr(supplemental, "_fetch_normattiva", lambda item: ET.Element("new"))
    previous = tmp_path / "vigente" / "001G0429.xml"
    previous.parent.mkdir()
    previous.write_bytes(b"<previous/>")

    def fail_write(self, stream, **kwargs):
        stream.write(b"<incomplete")
        raise OSError("write failed")

    monkeypatch.setattr(ET.ElementTree, "write", fail_write)
    with pytest.raises(OSError, match="write failed"):
        supplemental.fetch_missing_sources({"18A00716": 1, "23A01847": 1}, tmp_path)

    assert previous.read_bytes() == b"<previous/>"
    assert list(previous.parent.iterdir()) == [previous]


def test_supplemental_type_and_added_missing_laws() -> None:
    from italia_corpus.supplemental import SOURCES

    by_code = {source["code"]: source for source in SOURCES}
    assert by_code["035U1071"]["type"] == "REGIO DECRETO-LEGGE"
    for code in ("005G0271", "008G0135", "008G0211", "010G0101", "011G0247", "012G0117"):
        assert code in by_code
        assert by_code[code]["urn"].startswith("urn:nir:stato:")


def test_fetch_normattiva_prefers_direct_akn_and_constitution_fails_closed(monkeypatch) -> None:
    import pytest
    import requests
    from italia_corpus import supplemental

    akn_root = ET.Element("{http://docs.oasis-open.org/legaldocml/ns/akn/3.0}akomaNtoso")
    regular = next(s for s in supplemental.SOURCES if s["code"] == "090G0294")
    const = next(s for s in supplemental.SOURCES if s["code"] == "047U0001")

    # Direct AKN succeeds -> no HTML scraper needed.
    monkeypatch.setattr(supplemental, "_fetch_normattiva_direct_akn", lambda item: akn_root)
    monkeypatch.setattr(
        requests.Session, "get", lambda *a, **kw: pytest.fail("HTML fallback should not run")
    )
    assert supplemental._fetch_normattiva(regular) is akn_root

    # Direct AKN fails -> regular act falls back to HTML scraper, Constitution fails closed.
    monkeypatch.setattr(
        supplemental, "_fetch_normattiva_direct_akn",
        lambda item: (_ for _ in ()).throw(ValueError("AKN unavailable")),
    )
    with pytest.raises(ValueError, match="AKN unavailable"):
        supplemental._fetch_normattiva(const)

    def fake_session_get(self, url: str, **kwargs) -> requests.Response:
        resp = requests.Response()
        resp.url = url
        resp.status_code = 200
        if "caricaDettaglioAtto" in url:
            body = """<a onclick="showArticle('/atto/caricaArticolo?art=1')" class="numero_articolo">1</a>"""
        else:
            body = '<div class="bodyTesto"><p>Testo di fallback.</p></div>'
        resp._content = body.encode("utf-8")
        resp._content_consumed = True
        return resp

    monkeypatch.setattr(requests.Session, "get", fake_session_get)
    fallback_root = supplemental._fetch_normattiva(regular)
    assert "Testo di fallback." in ET.tostring(fallback_root, encoding="unicode")

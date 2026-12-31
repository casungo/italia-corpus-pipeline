from italia_corpus.supplemental import _BodyParser, _akn_document
from italia_corpus.akn import akn_xml_to_markdown
import xml.etree.ElementTree as ET


def test_normattiva_body_and_supplemental_akn() -> None:
    parser = _BodyParser()
    parser.feed('<nav>noise</nav><div class="bodyTesto"><h2>Titolo</h2><p>Testo <b>vigente</b>.</p></div>')
    source = {
        "code": "001G0429", "date": "2001-10-20", "number": "380",
        "type": "DPR", "title": "Edilizia",
        "urn": "urn:nir:stato:decreto.del.presidente.della.repubblica:2001-06-06;380",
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


def test_supplemental_dpr_urns_use_canonical_form() -> None:
    from italia_corpus.supplemental import SOURCES

    by_code = {source["code"]: source for source in SOURCES}
    assert by_code["001G0429"]["urn"] == (
        "urn:nir:stato:decreto.del.presidente.della.repubblica:2001-06-06;380"
    )
    assert by_code["011G0193"]["urn"] == (
        "urn:nir:stato:decreto.del.presidente.della.repubblica:2011-08-01;151"
    )


def _sample_akn_xml(code: str, urn: str, *, repealed: bool = False) -> bytes:
    notice = (
        "<p>((PROVVEDIMENTO ABROGATO DALLA L. 1 GENNAIO 2025, N. 1))</p>"
        if repealed
        else "<p>Testo vigente.</p>"
    )
    return (
        '<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0" '
        'xmlns:eli="http://data.europa.eu/eli/ontology#">'
        '<act name="monovigente"><meta><identification source="#src">'
        f'<FRBRWork><FRBRalias name="urn:nir" value="{urn}"/></FRBRWork>'
        "</identification>"
        f"<proprietary><eli:id_local>{code}</eli:id_local></proprietary>"
        "</meta>"
        '<body><article eId="art_1"><num>Art. 1</num>'
        f"<paragraph><content>{notice}</content></paragraph></article></body>"
        "</act></akomaNtoso>"
    ).encode("utf-8")


def test_fetch_opendata_catalog_paginates_and_normalizes(monkeypatch) -> None:
    import requests
    from italia_corpus import normattiva

    calls: list[dict] = []

    class FakeResponse:
        def __init__(self, payload: dict) -> None:
            self._payload = payload

        def raise_for_status(self) -> None:
            pass

        def json(self) -> dict:
            return self._payload

    class FakeSession:
        def post(self, url: str, *, json: dict, headers: dict, timeout: object) -> FakeResponse:
            assert url == normattiva.OPENDATA_SEARCH_URL
            calls.append(json)
            year = int(json["annoProvvedimento"])
            page = int(json["paginazione"]["paginaCorrente"])
            if year == 2025 and page == 1:
                return FakeResponse({
                    "numeroAttiTrovati": 3,
                    "listaAtti": [
                        {
                            "codiceRedazionale": "25G00143",
                            "dataGU": "2025-09-25T00:00:00",
                            "denominazioneAtto": "LEGGE",
                            "annoProvvedimento": "2025",
                            "dataUltimaModifica": "2025-09-26",
                        },
                        {"codiceRedazionale": "", "dataGU": "2025-01-01"},
                    ],
                })
            if year == 2025 and page == 2:
                return FakeResponse({
                    "numeroAttiTrovati": 2,
                    "listaAtti": [
                        {
                            "codiceRedazionale": "25G00143",
                            "dataGU": "2025-09-25",
                            "denominazioneAtto": "LEGGE",
                            "annoProvvedimento": "2025",
                        },
                        {
                            "codiceRedazionale": "25G00099",
                            "dataGU": "invalid-date",
                            "denominazioneAtto": "LEGGE",
                        },
                    ],
                })
            return FakeResponse({"numeroAttiTrovati": 0, "listaAtti": []})

    monkeypatch.setattr(requests, "Session", FakeSession)
    rows = normattiva.fetch_opendata_catalog(since_year=2024, until_year=2025, session=FakeSession())
    assert rows == [{
        "code": "25G00143",
        "publication_date": "2025-09-25",
        "type": "LEGGE",
        "year": 2025,
        "last_modified": "2025-09-26",
    }]
    assert [int(c["paginazione"]["paginaCorrente"]) for c in calls if c["annoProvvedimento"] == "2025"] == [1, 2]


def test_fetch_opendata_missing_acquires_upgrades_skips_repealed_and_caches(
    tmp_path, monkeypatch,
) -> None:
    import json
    import sqlite3
    import pytest
    from italia_corpus import normattiva, normattiva_pipeline, supplemental
    from italia_corpus.converter import SnapshotDeadlineReached

    catalog = [
        {"code": "20G00001", "publication_date": "2020-01-10", "type": "LEGGE", "year": 2020},
        {"code": "25G00143", "publication_date": "2025-09-25", "type": "LEGGE", "year": 2025},
        {"code": "24G00050", "publication_date": "2024-05-05", "type": "DECRETO-LEGGE", "year": 2024},
        {"code": "26G00223", "publication_date": "2026-03-01", "type": "DPCM", "year": 2026},
    ]
    monkeypatch.setattr(normattiva, "fetch_opendata_catalog", lambda **kw: catalog)

    fetched: list[str] = []
    payloads = {
        "2020-01-10_20G00001_V.xml": _sample_akn_xml("20G00001", "urn:nir:stato:legge:2020-01-01;1"),
        "2025-09-25_25G00143_V.xml": _sample_akn_xml("25G00143", "urn:nir:stato:legge:2025-09-23;132"),
        "2024-05-05_24G00050_V.xml": _sample_akn_xml(
            "24G00050", "urn:nir:stato:decreto.legge:2024-05-01;50", repealed=True,
        ),
        "2026-03-01_26G00223_V.xml": b"<html><body>stub</body></html>",
    }

    def fake_fetch(session, source: str, coverage_date: str) -> bytes:
        fetched.append(source)
        return payloads[source]

    def fail_html_fallback(**kw):
        raise ValueError("no html title")

    monkeypatch.setattr(normattiva_pipeline, "_fetch_direct_akn", fake_fetch)
    monkeypatch.setattr(supplemental, "_fetch_normattiva_html", fail_html_fallback)

    covered_v: set[tuple[str, str]] = set()
    covered_all = {("25G00143", "2025-09-25"), ("24G00050", "2024-05-05")}
    dest = tmp_path / "opendata"

    sources = supplemental.fetch_opendata_missing(
        covered_v, covered_all, dest, "2026-12-28", since_year=2020, workers=1,
    )
    assert sources == [(supplemental.OPENDATA_COLLECTION, "V", dest / "vigente")]
    written = sorted(p.name for p in (dest / "vigente").glob("*.xml"))
    assert written == ["2020-01-10_20G00001.xml", "2025-09-25_25G00143.xml"]
    assert set(fetched) == set(payloads.keys())
    assert json.loads((dest / "status.json").read_text())["complete"] is True

    with sqlite3.connect(dest / "opendata.sqlite") as db:
        statuses = dict(db.execute("SELECT code, status FROM acts").fetchall())
    assert statuses == {
        "20G00001": "complete",
        "25G00143": "complete",
        "24G00050": "repealed_only",
        "26G00223": "non_akn",
    }

    # Second run reuses cache with zero HTTP fetches.
    fetched.clear()
    sources_cached = supplemental.fetch_opendata_missing(
        covered_v, covered_all, dest, "2026-12-28", since_year=2020, workers=1,
    )
    assert sources_cached == sources
    assert fetched == []

    # Legacy parse failures predate the HTML fallback and must bypass the cooldown once.
    with sqlite3.connect(dest / "opendata.sqlite") as db:
        db.execute("UPDATE acts SET error='mismatched tag: line 54, column 3' WHERE status='non_akn'")
    for _ in range(2):
        supplemental.fetch_opendata_missing(
            covered_v, covered_all, dest, "2026-12-30", since_year=2020, workers=1,
        )
    assert fetched == ["2026-03-01_26G00223_V.xml"]

    # Deadline reached writes status.json complete=False and raises SnapshotDeadlineReached.
    dest_deadline = tmp_path / "opendata-deadline"
    with pytest.raises(SnapshotDeadlineReached, match="opendata"):
        supplemental.fetch_opendata_missing(
            covered_v, covered_all, dest_deadline, "2026-12-28",
            since_year=2020, workers=1, deadline_monotonic=0.0,
        )
    status_deadline = json.loads((dest_deadline / "status.json").read_text())
    assert status_deadline["complete"] is False


def test_fetch_opendata_missing_preserves_cached_xml_on_transient_network_error(
    tmp_path, monkeypatch,
) -> None:
    import json
    import sqlite3
    import requests
    from italia_corpus import normattiva, normattiva_pipeline, supplemental

    xml_20 = _sample_akn_xml("20G00001", "urn:nir:stato:legge:2020-01-01;1")
    monkeypatch.setattr(
        normattiva,
        "fetch_opendata_catalog",
        lambda **kw: [{"code": "20G00001", "publication_date": "2020-01-10", "type": "LEGGE", "year": 2020}],
    )
    monkeypatch.setattr(
        normattiva_pipeline,
        "_fetch_direct_akn",
        lambda session, source, cov: xml_20,
    )
    dest = tmp_path / "opendata-net"
    assert supplemental.fetch_opendata_missing(set(), set(), dest, "2026-12-28", since_year=2020, workers=1)
    assert (dest / "vigente" / "2020-01-10_20G00001.xml").is_file()

    # Age the cached record past refresh_days so the next run tries to refresh it.
    with sqlite3.connect(dest / "opendata.sqlite") as db:
        db.execute("UPDATE acts SET checked_at='2020-01-01T00:00:00+00:00'")
        db.commit()

    def transient_error(session, source, cov):
        raise requests.ConnectionError("temporary reset")

    monkeypatch.setattr(normattiva_pipeline, "_fetch_direct_akn", transient_error)
    monkeypatch.setattr(supplemental.time, "sleep", lambda _: None)
    sources = supplemental.fetch_opendata_missing(set(), set(), dest, "2026-12-28", since_year=2020, workers=1)
    assert sources == [(supplemental.OPENDATA_COLLECTION, "V", dest / "vigente")]
    assert (dest / "vigente" / "2020-01-10_20G00001.xml").is_file()
    status = json.loads((dest / "status.json").read_text())
    assert status["complete"] is False
    assert status["pending"] == 1


def test_parse_normattiva_html_source_and_opendata_html_fallback(tmp_path, monkeypatch) -> None:
    import sqlite3
    from italia_corpus import normattiva, normattiva_pipeline, supplemental

    html_page = (
        '<html><head>'
        '<title>LEGGE 29 dicembre 2026, n. 239 - Normattiva</title>'
        '<meta name="description" content="Tutela dei caregiver. (26G00255)">'
        '</head><body><a href="/uri-res/N2Ls?urn:nir:stato:legge:2009-03-03;18">rif</a></body></html>'
    )
    meta = supplemental._parse_normattiva_html_source(
        html_page,
        code="26G00255",
        publication_date="2026-12-29",
        act_type="LEGGE",
        url="https://www.normattiva.it/atto/caricaDettaglioAtto?atto.codiceRedazionale=26G00255",
    )
    assert meta["urn"] == "urn:nir:stato:legge:2026-12-29;239"
    assert meta["date"] == "2026-12-29"
    assert meta["number"] == "239"
    assert meta["title"] == "Tutela dei caregiver."

    monkeypatch.setattr(
        normattiva,
        "fetch_opendata_catalog",
        lambda **kw: [{"code": "26G00255", "publication_date": "2026-12-29", "type": "LEGGE", "year": 2026}],
    )
    monkeypatch.setattr(
        normattiva_pipeline,
        "_fetch_direct_akn",
        lambda session, source, cov: b"<html><body>error page</body></html>",
    )
    monkeypatch.setattr(
        supplemental,
        "_fetch_normattiva_html",
        lambda **kw: supplemental._akn_document(meta, [("1", "Contenuto art. 1.")]),
    )
    dest = tmp_path / "opendata-fb"
    sources = supplemental.fetch_opendata_missing(set(), set(), dest, "2026-12-30", since_year=2026, workers=1)
    assert sources == [(supplemental.OPENDATA_COLLECTION, "V", dest / "vigente")]
    assert (dest / "vigente" / "2026-12-29_26G00255.xml").is_file()
    with sqlite3.connect(dest / "opendata.sqlite") as db:
        status = db.execute("SELECT status FROM acts WHERE code='26G00255'").fetchone()[0]
    assert status == "complete"

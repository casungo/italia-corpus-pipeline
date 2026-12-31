"""Unit tests for prassi_archive (Fascia 1 & Fascia 2 independent authorities)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import italia_corpus.prassi_archive as prassi
from italia_corpus.cli import build_parser
from italia_corpus.prassi_archive import (
    AGCM_CATALOG_RDF_URL,
    AGCM_RSS_FEED_URL,
    AGCOM_PROVVEDIMENTI_URL,
    ARERA_ATTI_URL,
    BDI_CATALOG_RDF_URL,
    BDI_PROVVEDIMENTI_URL,
    STATOREGIONI_SEDUTE_URL,
    PrassiClient,
    archive,
    iter_records,
    parse_agcm_rss,
    parse_agcom_provvedimenti_html,
    parse_arera_atti_html,
    parse_bdi_provvedimenti_html,
    parse_dcat_catalog,
    parse_statoregioni_sedute_html,
    verify_archive,
)

AGCM_RDF_FIXTURE = b"""<?xml version="1.0" encoding="utf-8"?>
<rdf:RDF
  xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
  xmlns:dcat="http://www.w3.org/ns/dcat#"
  xmlns:dct="http://purl.org/dc/terms/">
  <dcat:Dataset rdf:about="https://dati.agcm.it/dataset/istruttorie-concorrenza-2021-2025">
    <dct:identifier>Istruttorie_concorrenza_2021-2025</dct:identifier>
    <dct:title xml:lang="it">Istruttorie concorrenza - dati di sintesi 2021-2025</dct:title>
    <dct:description xml:lang="it">Sintesi dei procedimenti istruttori in materia di concorrenza.</dct:description>
    <dct:modified>2026-03-15</dct:modified>
    <dcat:distribution rdf:resource="https://dati.agcm.it/dist/csv-1"/>
  </dcat:Dataset>
  <dcat:Distribution rdf:about="https://dati.agcm.it/dist/csv-1">
    <dct:title xml:lang="it">Istruttorie_2021_2025.csv</dct:title>
    <dcat:mediaType>text/csv</dcat:mediaType>
    <dcat:accessURL rdf:resource="https://dati.agcm.it/dataset/1/resource/1/download/istruttorie.csv"/>
    <dct:license rdf:resource="https://creativecommons.org/licenses/by/4.0/"/>
  </dcat:Distribution>
</rdf:RDF>
"""

BDI_RDF_FIXTURE = b"""<?xml version="1.0" encoding="utf-8"?>
<rdf:RDF
  xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
  xmlns:dcat="http://www.w3.org/ns/dcat#"
  xmlns:dcatapit="http://dati.gov.it/onto/dcatapit#"
  xmlns:dct="http://purl.org/dc/terms/">
  <dcatapit:Dataset rdf:about="https://www.bancaditalia.it/dataset/TFR20232">
    <dct:identifier>bdi-rm-prestiti-provincia</dct:identifier>
    <dct:title xml:lang="it">Prestiti per provincia e settore</dct:title>
    <dct:description xml:lang="it">Tavola statistica BDS sui prestiti bancari.</dct:description>
    <dct:issued>2026-01-10</dct:issued>
    <dcat:distribution>
      <dcatapit:Distribution>
        <dct:title xml:lang="it">CSV ZIP</dct:title>
        <dcat:downloadURL rdf:resource="https://a2a.bancaditalia.it/infostat/dataservices/export/IT/CSV/ALL/CUBE/BANKITALIA/DIFF/TFR20232"/>
        <dct:license><dct:LicenseDocument rdf:about="https://creativecommons.org/licenses/by/4.0/"/></dct:license>
      </dcatapit:Distribution>
    </dcat:distribution>
  </dcatapit:Dataset>
</rdf:RDF>
"""

AGCM_RSS_FIXTURE = b"""<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0">
  <channel>
    <title>News Feed</title>
    <item>
      <title>C12836 - Provvedimento finale</title>
      <link>https://www.agcm.it/dotcmsdoc/allegati-news/C12836.pdf</link>
      <guid>agcm-c12836</guid>
      <pubDate>Tue, 29 Dec 2026 10:00:00 +0100</pubDate>
      <description>&lt;p&gt;Provvedimento di chiusura istruttoria.&lt;/p&gt;</description>
    </item>
  </channel>
</rss>
"""

BDI_PROVV_HTML = """
<ul>
  <li>
    <div class="bdi-result-date"><div class="sr-only">Data Pubblicazione:</div>15 Dic 2026</div>
    <div class="bdi-title-and-category">
      <a class="bdi-result-title" href="/compiti/vigilanza/provvedimenti-sanzionatori/documenti/2026/Banca_Profilo_Spa_provv_356_del_18_11_2026.pdf">Banca Profilo Spa - Provvedimento n. 356 del 18 novembre 2026</a>
      <div class="bdi-result-category">PDF 160 KB</div>
    </div>
  </li>
</ul>
"""

ARERA_HTML = """
<div class="lista">
  <a id="atto" href="/atti-e-provvedimenti/dettaglio/3-26-sge">
    <h3 class="title-lista-atti">Determina 3/2026/SGE</h3>
    <span>12/11/2026 - Disposizioni operative</span>
  </a>
</div>
"""

AGCOM_HTML = """
<div class="card">
  <div class="card-body">
    <div class="category-top"><span class="category">Delibera</span><span class="data"> Roma,&nbsp; 29/12/2026</span></div>
    <h3 class="card-title h5"><a href="/provvedimenti/delibera-277-26-cons"><span>Delibera 277/26/CONS</span></a></h3>
    <p class="card-subtitle">Archiviazione del procedimento sanzionatorio.</p>
  </div>
</div>
"""

CSR_HTML = """
<ul>
  <li>
    <a href="/it/conferenza-stato-regioni/sedute-2025/seduta-del-10-luglio-2025/">
      <span>Seduta del 10 luglio 2025</span>
    </a>
  </li>
</ul>
"""


class _FakePrassiClient(PrassiClient):
    def __init__(self, payloads: dict[str, bytes | str], failing: set[str] | None = None) -> None:
        self.payloads = payloads
        self.failing = failing or set()
        self.session = None  # type: ignore[assignment]

    def fetch_bytes(self, url: str) -> bytes:
        if url in self.failing:
            raise RuntimeError(f"simulated error for {url}")
        val = self.payloads[url]
        return val if isinstance(val, bytes) else val.encode("utf-8")

    def fetch_text(self, url: str) -> str:
        if url in self.failing:
            raise RuntimeError(f"simulated error for {url}")
        val = self.payloads[url]
        return val.decode("utf-8") if isinstance(val, bytes) else val


def test_parsers_extract_structured_metadata() -> None:
    agcm_ds = parse_dcat_catalog(AGCM_RDF_FIXTURE, source="agcm-opendata", authority="AGCM")
    assert len(agcm_ds) == 1
    assert agcm_ds[0]["identifier"] == "Istruttorie_concorrenza_2021-2025"
    assert agcm_ds[0]["license"] == "https://creativecommons.org/licenses/by/4.0/"
    assert agcm_ds[0]["download_urls"] == [
        "https://dati.agcm.it/dataset/1/resource/1/download/istruttorie.csv"
    ]

    bdi_ds = parse_dcat_catalog(
        BDI_RDF_FIXTURE, source="bancaditalia-bds", authority="Banca d'Italia"
    )
    assert len(bdi_ds) == 1
    assert bdi_ds[0]["identifier"] == "bdi-rm-prestiti-provincia"
    assert "a2a.bancaditalia.it" in bdi_ds[0]["download_urls"][0]

    rss_items = parse_agcm_rss(AGCM_RSS_FIXTURE)
    assert len(rss_items) == 1
    assert rss_items[0]["format"] == "pdf"
    assert rss_items[0]["text_complete"] is False
    assert rss_items[0]["published_date"] == "2026-12-29"

    bdi_provv = parse_bdi_provvedimenti_html(BDI_PROVV_HTML)
    assert len(bdi_provv) == 1
    assert bdi_provv[0]["identifier"] == "356"
    assert bdi_provv[0]["published_date"] == "2026-12-15"
    assert bdi_provv[0]["format"] == "pdf"
    assert bdi_provv[0]["text_complete"] is False

    arera = parse_arera_atti_html(ARERA_HTML)
    assert len(arera) == 1
    assert arera[0]["identifier"] == "3-26-sge"
    assert arera[0]["published_date"] == "2026-11-12"

    agcom = parse_agcom_provvedimenti_html(AGCOM_HTML)
    assert len(agcom) == 1
    assert agcom[0]["title"] == "Delibera 277/26/CONS"
    assert agcom[0]["published_date"] == "2026-12-29"

    csr = parse_statoregioni_sedute_html(CSR_HTML)
    assert len(csr) == 1
    assert csr[0]["published_date"] == "2025-07-10"


def test_archive_full_lifecycle_and_verify(tmp_path: Path) -> None:
    client = _FakePrassiClient(
        {
            AGCM_CATALOG_RDF_URL: AGCM_RDF_FIXTURE,
            AGCM_RSS_FEED_URL: AGCM_RSS_FIXTURE,
            BDI_CATALOG_RDF_URL: BDI_RDF_FIXTURE,
            BDI_PROVVEDIMENTI_URL: BDI_PROVV_HTML,
            ARERA_ATTI_URL: ARERA_HTML,
            AGCOM_PROVVEDIMENTI_URL: AGCOM_HTML,
            STATOREGIONI_SEDUTE_URL: CSR_HTML,
        }
    )
    client.payloads.update(
        {
            prassi.UNIFICATA_URL: CSR_HTML.replace("stato-regioni", "unificata"),
            prassi.CITTA_URL: CITY_HTML,
            prassi.CITTA_ARCHIVE: CITY_ARCHIVE_HTML,
        }
    )
    summary = archive(tmp_path, sources=prassi.ALL_SOURCES[:7], verify=True, client=client)
    assert summary["errors"] == []
    assert summary["totals"]["records"] == 10
    assert summary["verification"]["ok"] is True
    assert (tmp_path / "SOURCE_CONDITIONS.md").is_file()
    assert (tmp_path / "archive-status.json").is_file()
    status_data: dict[str, Any] = json.loads(
        (tmp_path / "archive-status.json").read_text(encoding="utf-8")
    )
    assert status_data["totals"]["records"] == 10

    records = list(iter_records(tmp_path))
    assert len(records) == 10
    assert verify_archive(tmp_path)["ok"] is True


def test_archive_isolates_source_failure_and_validates_sources(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown prassi sources"):
        archive(tmp_path, sources=("nonexistent",))

    client = _FakePrassiClient(
        {AGCM_CATALOG_RDF_URL: AGCM_RDF_FIXTURE},
        failing={ARERA_ATTI_URL},
    )
    summary = archive(tmp_path, sources=("agcm-opendata", "arera-atti"), client=client)
    assert summary["totals"]["records"] == 1
    assert len(summary["errors"]) == 1
    assert summary["errors"][0]["source"] == "arera-atti"


def test_cli_prassi_parser() -> None:
    args = build_parser().parse_args(
        [
            "prassi",
            "/tmp/out",
            "--sources",
            "agcm-opendata",
            "arera-atti",
            "--max-items",
            "3",
            "--verify",
        ]
    )
    assert args.command == "prassi"
    assert args.sources == ["agcm-opendata", "arera-atti"]
    assert args.max_items == 3
    assert args.verify is True


CITY_HTML = (
    '<a href="/home/sedute-e-atti/sedute/2026/seduta-del-21-gennaio-2026/">21 gennaio 2026</a>'
)
CITY_ARCHIVE_HTML = '<a href="/home/sedute-e-atti/sedute/archivio-sedute-per-governi/governo-meloni/seduta-del-18-dicembre-2025/">18 dicembre 2025</a>'


def test_conference_menus_and_year_discovery(tmp_path: Path) -> None:
    client = _FakePrassiClient(
        {
            STATOREGIONI_SEDUTE_URL: CSR_HTML
            + '<a href="sedute-2026/">Anno corrente</a><a href="sedute-2019/">Archivio</a>',
            STATOREGIONI_SEDUTE_URL + "sedute-2026/": CSR_HTML.replace("2025", "2026"),
            STATOREGIONI_SEDUTE_URL + "sedute-2019/": CSR_HTML.replace("2025", "2019"),
            prassi.UNIFICATA_URL: '<a href="/it/conferenza-unificata/seduta-2020/seduta-del-23122020/">Seduta</a>',
            prassi.CITTA_URL: CITY_HTML,
            prassi.CITTA_ARCHIVE: CITY_ARCHIVE_HTML,
        }
    )
    for page in range(6):
        result = archive(tmp_path, sources=("statoregioni-sedute",), client=client, max_pages=1)
        assert not result["errors"]
        assert bool(result["sync_state"][0]["cursor"]) == (page < 5)
    items = list(iter_records(tmp_path))
    assert len({i["authority"] for i in items}) == 3
    assert {i["published_date"] for i in items} == {
        "2026-07-10",
        "2025-07-10",
        "2019-07-10",
        "2020-12-23",
        "2026-01-21",
        "2025-12-18",
    }


@pytest.mark.parametrize(
    "source,url,query,html,slug",
    [
        ("arera-atti", ARERA_ATTI_URL, "?pagina=2", ARERA_HTML, "3-26-sge"),
        (
            "agcom-provvedimenti",
            AGCOM_PROVVEDIMENTI_URL,
            "?page=1",
            AGCOM_HTML,
            "delibera-277-26-cons",
        ),
        ("bancaditalia-provvedimenti", BDI_PROVVEDIMENTI_URL, "?page=2", BDI_PROVV_HTML, "Profilo"),
    ],
)
def test_incremental_listing(
    tmp_path: Path, source: str, url: str, query: str, html: str, slug: str
) -> None:
    page2 = url + query
    client = _FakePrassiClient(
        {url: html + f'<a href="{query}">Avanti</a>', page2: html.replace(slug, "second")}
    )
    first = archive(tmp_path, sources=(source,), client=client, max_pages=1)
    assert first["sync_state"][0]["status"] == "partial"
    client.failing = {page2}
    assert archive(tmp_path, sources=(source,), client=client)["errors"]
    client.failing = {url}
    resumed = archive(tmp_path, sources=(source,), client=client)
    assert not resumed["errors"] and resumed["totals"]["records"] == 2
    client.failing = {page2}
    assert not archive(tmp_path, sources=(source,), client=client)["errors"]
    assert archive(tmp_path, sources=(source,), client=client, full_backfill=True)["errors"]
    client.failing.clear()
    client.payloads[page2] = html.replace(slug, "third")
    assert archive(tmp_path, sources=(source,), client=client)["totals"]["records"] == 3
    client.payloads[url] = html.replace(slug, "new") + f'<a href="{query}">Avanti</a>'
    assert archive(tmp_path, sources=(source,), client=client)["totals"]["records"] == 4


def test_dcat_hydra_and_item_resume(tmp_path: Path) -> None:
    rdf = AGCM_RDF_FIXTURE.decode()
    dataset = rdf[rdf.index("<dcat:Dataset") : rdf.index("</dcat:Dataset>") + 15]
    rdf = rdf.replace(
        "</rdf:RDF>",
        dataset.replace("Istruttorie_concorrenza", "altro")
        + """
    <hydra:nextPage xmlns:hydra="http://www.w3.org/ns/hydra/core#">https://dati.agcm.it//catalog.rdf?page=2</hydra:nextPage></rdf:RDF>""",
    )
    client = _FakePrassiClient(
        {
            AGCM_CATALOG_RDF_URL: rdf,
            AGCM_CATALOG_RDF_URL + "?page=2": AGCM_RDF_FIXTURE.replace(
                b"Istruttorie_concorrenza", b"third"
            ),
        }
    )
    for n in range(1, 4):
        result = archive(tmp_path, sources=("agcm-opendata",), client=client, max_items=1)
        assert not result["errors"]
        assert result["totals"]["records"] == n
        assert bool(result["sync_state"][0]["cursor"]) == (n < 3)
    assert archive(tmp_path, sources=("agcm-opendata",), client=client)["acquired_this_run"] == {
        "agcm-opendata": 3
    }


def test_dcat_multiple_urls_and_long_description() -> None:
    xml = BDI_RDF_FIXTURE.replace(
        b"</dcatapit:Distribution>",
        b'<dcat:downloadURL rdf:resource="https://example.org/2"/><dcat:accessURL>https://example.org/3</dcat:accessURL></dcatapit:Distribution>',
    ).replace(b"Tavola", b"x" * 10000)
    item = parse_dcat_catalog(xml, source="bancaditalia-bds", authority="Banca")[0]
    assert len(item["download_urls"]) == 3
    assert item["description"].startswith("x" * 10000)


@pytest.mark.parametrize(
    "source,url,link,body,title,fmt",
    [
        (
            "agid-linee-guida",
            prassi.AGID_URL,
            "/documents/1/accessibilita.pdf/uuid?version=1.0&amp;t=1",
            "SCARICA <b>Accessibilità</b><style>.x{}</style>",
            "Accessibilità",
            "pdf",
        ),
        (
            "docs-italia-agid",
            prassi.DOCS_URL,
            "/AgID/documenti-in-consultazione/spid/it/bozza/",
            "<h5>SPID</h5>",
            "SPID",
            "html",
        ),
        (
            "developers-italia-guide",
            prassi.DEVELOPERS_URL,
            "/it/guide/riuso",
            "Riuso <span>Vai alla pagina</span>",
            "Riuso",
            "html",
        ),
    ],
)
def test_guidance_indexes(
    tmp_path: Path, source: str, url: str, link: str, body: str, title: str, fmt: str
) -> None:
    client = _FakePrassiClient(
        {
            url: f'<a href="{link}">{body}</a>' * 2
            + '<a href="https://other.invalid/documents/test.pdf">Foreign</a>'
        }
    )
    result = archive(tmp_path, sources=(source,), client=client)
    assert not result["errors"]
    (item,) = iter_records(tmp_path)
    assert item["title"] == title and item["format"] == fmt and not item["text_complete"]
    assert "creativecommons.org" in item["license"]
    if source == "docs-italia-agid":
        assert item["metadata"]["version"] == "bozza"


def test_technical_files_cache_and_failed_refresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import requests

    source = "italia-regole-tecniche"
    url = prassi._START[source][0]
    monkeypatch.setitem(prassi._START, source, [url])
    raw = "https://raw.githubusercontent.com/italia/cad-docs/rev/_rst/art1.rst"
    client = _FakePrassiClient({raw: "Articolo 1"})
    blobs = [("_rst/art1.rst", "first"), ("_rst/a.pdf", "ignore")]
    monkeypatch.setattr(client, "technical_tree", lambda repo: ("rev", blobs))
    assert not archive(tmp_path, sources=(source,), client=client)["errors"]
    client.failing = {raw}
    assert not archive(tmp_path, sources=(source,), client=client)["errors"]
    (item,) = iter_records(tmp_path)
    assert item["text_complete"] and item["text"] == "Articolo 1"

    def forbidden(url):
        raise requests.HTTPError("403 rate limit exceeded")

    blobs[0] = ("_rst/art1.rst", "changed")
    monkeypatch.setattr(client, "fetch_text", forbidden)
    assert archive(tmp_path, sources=(source,), client=client)["errors"]
    assert list(iter_records(tmp_path)) == [item]


def test_technical_tree_uses_git_for_saved_api_cursor(monkeypatch):
    commands = []
    client = PrassiClient()
    monkeypatch.setattr(prassi.subprocess, "run", lambda args, **kw: commands.append(args))
    outputs = iter([b"rev\n", b"100644 blob abc\t_rst/art1.rst\0"])
    monkeypatch.setattr(prassi.subprocess, "check_output", lambda *a, **kw: next(outputs))
    url = "https://api.github.com/repos/italia/cad-docs/git/trees/HEAD?recursive=1"
    (record,) = prassi._technical_files(client, url)
    assert "https://github.com/italia/cad-docs.git" in commands[0]
    assert record["metadata"]["blob"] == "abc"
    assert record["download_urls"] == ["https://raw.githubusercontent.com/italia/cad-docs/rev/_rst/art1.rst"]


@pytest.mark.parametrize(
    "title,expected",
    [("Seduta del 27ottobre 2026", "2026-10-27"), ("Seduta del 08 /09/2022", "2022-09-08")],
)
def test_unificata_dates(title: str, expected: str) -> None:
    html = f'<a href="/it/conferenza-unificata/sedute-2026/seduta-del-xyz/">{title}</a>'
    assert parse_statoregioni_sedute_html(html)[0]["published_date"] == expected


def test_http_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import Mock
    from requests import Response

    def response(status: int, body: bytes = b"", **headers: str) -> Response:
        r = Response()
        r.status_code = status
        r._content = body
        r._content_consumed = True
        r.headers.update(headers)
        return r

    session = Mock()
    session.get.side_effect = [
        response(200, b"User-agent: *\nDisallow: /api/\nCrawl-delay: 10\n"),
        response(200, b"index"),
        response(302, Location="https://other.invalid/b"),
        response(200, **{"Content-Type": "application/pdf"}),
    ]
    client = PrassiClient(session)
    sleep = Mock()
    monkeypatch.setattr(prassi.time, "sleep", sleep)
    with pytest.raises(PermissionError):
        client.fetch_text("https://example.org/api/data")
    with pytest.raises(ValueError):
        client.fetch_bytes("https://example.org/file.pdf")
    assert client.fetch_text("https://example.org/index") == "index"
    assert 9 < sleep.call_args.args[0] <= 10
    for _ in range(2):
        with pytest.raises(ValueError):
            client.fetch_bytes("https://example.org/index")
    assert session.get.call_count == 4
    for call in session.get.call_args_list:
        assert not call.kwargs["allow_redirects"] and call.kwargs["stream"]
        assert call.kwargs.get("verify", True)


def test_dcat_incomplete_pagination_is_an_error(tmp_path: Path) -> None:
    client = _FakePrassiClient(
        {
            AGCM_CATALOG_RDF_URL: AGCM_RDF_FIXTURE.replace(
                b"</rdf:RDF>",
                b'<hydra:lastPage xmlns:hydra="http://www.w3.org/ns/hydra/core#">https://dati.agcm.it/catalog.rdf?page=3</hydra:lastPage></rdf:RDF>',
            )
        }
    )
    result = archive(tmp_path, sources=("agcm-opendata",), client=client)
    assert "Missing DCAT" in result["errors"][0]["error"]
    assert result["sync_state"][0]["status"] == "failed"


def test_dcat_text_completeness_requires_dataset_description():
    described = parse_dcat_catalog(AGCM_RDF_FIXTURE, source="agcm-opendata", authority="AGCM")[0]
    assert described["text_complete"] and described["text"] == described["description"]

    import re
    xml = re.sub(rb"<dct:description[^>]*>.*?</dct:description>", b"", AGCM_RDF_FIXTURE, flags=re.S)
    undescribed = parse_dcat_catalog(xml, source="agcm-opendata", authority="AGCM")[0]
    assert not undescribed["text_complete"]
    assert undescribed["text"] is None

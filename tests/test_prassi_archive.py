"""Unit tests for prassi_archive (Fascia 1 & Fascia 2 independent authorities)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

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
    agcm_ds = parse_dcat_catalog(
        AGCM_RDF_FIXTURE, source="agcm-opendata", authority="AGCM"
    )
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
    summary = archive(tmp_path, max_items=2, verify=True, client=client)
    assert summary["errors"] == []
    assert summary["totals"]["records"] == 7
    assert summary["verification"]["ok"] is True
    assert (tmp_path / "SOURCE_CONDITIONS.md").is_file()
    assert (tmp_path / "archive-status.json").is_file()
    status_data: dict[str, Any] = json.loads(
        (tmp_path / "archive-status.json").read_text(encoding="utf-8")
    )
    assert status_data["totals"]["records"] == 7

    records = list(iter_records(tmp_path))
    assert len(records) == 7
    assert verify_archive(tmp_path)["ok"] is True


def test_archive_isolates_source_failure_and_validates_sources(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown prassi sources"):
        archive(tmp_path, sources=("nonexistent",))

    client = _FakePrassiClient(
        {AGCM_CATALOG_RDF_URL: AGCM_RDF_FIXTURE},
        failing={ARERA_ATTI_URL},
    )
    summary = archive(
        tmp_path, sources=("agcm-opendata", "arera-atti"), client=client
    )
    assert summary["totals"]["records"] == 1
    assert len(summary["errors"]) == 1
    assert summary["errors"][0]["source"] == "arera-atti"


def test_cli_prassi_parser() -> None:
    args = build_parser().parse_args(
        ["prassi", "/tmp/out", "--sources", "agcm-opendata", "arera-atti", "--max-items", "3", "--verify"]
    )
    assert args.command == "prassi"
    assert args.sources == ["agcm-opendata", "arera-atti"]
    assert args.max_items == 3
    assert args.verify is True

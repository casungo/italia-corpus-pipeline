from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from italia_corpus import cli, eurlex_archive as el
from italia_corpus.akn import akn_xml_to_markdown, extract_frontmatter, parse_akn_xml

pytest.importorskip("fcntl", reason="the archive requires POSIX file locking")

ELI_XHTML = """<?xml version="1.0" encoding="UTF-8"?>
<html xmlns="http://www.w3.org/1999/xhtml">
<head><title>L_2016119IT.xml</title><style>.x{color:red}</style></head>
<body>
  <div class="eli-container">
    <div class="eli-subdivision" id="art_1">
      <p class="oj-ti-art">Articolo 1</p>
      <div class="eli-title" id="art_1.tit_1">
        <p class="oj-sti-art">Oggetto e finalità</p>
      </div>
      <div id="001.001"><p class="oj-normal">1. Il presente regolamento stabilisce norme.</p></div>
    </div>
    <div class="eli-subdivision" id="art_1a">
      <p class="title-article-norm">Articolo 1 bis</p>
      <div class="norm"><p>Testo consolidato aggiunto.</p></div>
    </div>
  </div>
</body>
</html>
"""

LEGACY_HTML = """<html><body>
<p>HA ADOTTATO IL PRESENTE REGOLAMENTO:</p>
<p>Articolo 1</p>
<p>Campo d'applicazione</p>
<p>1. Primo comma del regolamento storico.</p>
<p>Articolo 2</p>
<p>Definizioni generali.</p>
</body></html>"""


def test_parse_eurlex_html_supports_eli_legacy_and_single_body_and_rejects_errors():
    eli_articles = el.parse_eurlex_html(ELI_XHTML)
    assert [num for num, _ in eli_articles] == ["1", "1a"]
    assert "Oggetto e finalità" in eli_articles[0][1]
    assert "Il presente regolamento stabilisce norme." in eli_articles[0][1]
    assert "Testo consolidato aggiunto." in eli_articles[1][1]

    legacy_articles = el.parse_eurlex_html(LEGACY_HTML)
    assert [num for num, _ in legacy_articles] == ["1", "2"]
    assert "Primo comma del regolamento storico." in legacy_articles[0][1]

    single = el.parse_eurlex_html("<html><body><p>Decisione sintetica senza articoli.</p></body></html>")
    assert single == [("testo", "Decisione sintetica senza articoli.")]

    for bad in ("", "<rdf:RDF></rdf:RDF>", "<html><title>Access Denied</title></html>"):
        with pytest.raises(ValueError):
            el.parse_eurlex_html(bad)


def test_acquire_act_prefers_consolidated_falls_back_to_base_and_renders_valid_akn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    client = el.EurlexClient(tmp_path)
    requested: list[str] = []

    def fake_fetch(celex: str) -> bytes:
        requested.append(celex)
        if celex == "02016R0679-20240101":
            return ELI_XHTML.encode("utf-8")
        if celex == "02024R0001-20240601":
            raise el.NonTextualEurlexAct("missing consolidated")
        if celex == "32024R0001":
            return LEGACY_HTML.encode("utf-8")
        raise el.NonTextualEurlexAct("missing")

    monkeypatch.setattr(client, "fetch_xhtml", fake_fetch)

    entry_cons = {
        "celex": "32016R0679", "doc_type": "R", "year": 2016,
        "doc_date": "2016-04-27", "publication_date": "2016-05-04",
        "entry_into_force": "2016-05-24",
        "eli": "http://data.europa.eu/eli/reg/2016/679/oj",
        "number": "679", "title": "Regolamento (UE) 2016/679",
        "consolidated_celex": "02016R0679-20240101", "consolidated_date": "2024-01-01",
        "target_celex": "02016R0679-20240101", "source_format": "V",
    }
    rec = client.acquire_act(entry_cons)
    assert rec["source_format"] == "V"
    assert rec["target_celex"] == "02016R0679-20240101"
    assert rec["articles"] == 2
    xml_path = tmp_path / rec["path"]
    assert hashlib.sha256(xml_path.read_bytes()).hexdigest() == rec["xml_sha256"]
    fm, markdown, stats = akn_xml_to_markdown(xml_path.read_text(encoding="utf-8"), {}, rec["path"], "V")
    assert fm.urn == "urn:eurlex:celex:32016R0679"
    assert fm.codice_redazionale == "32016R0679"
    assert fm.fonte == "EUR-Lex"
    assert fm.fonte_versione == "vigente"
    assert fm.stato_atto == "vigente"
    assert fm.versione_data == "2024-01-01"
    assert fm.entrata_in_vigore == "2016-05-24"
    assert fm.data_pubblicazione == "2016-05-04"
    assert stats.articles == 2
    assert '<a id="art-1" data-akn-name="article"></a>' in markdown
    assert '<a id="art-1a" data-akn-name="article"></a>' in markdown

    # Consolidated 404 falls back cleanly to base CELEX in format "O".
    entry_fallback = {
        **entry_cons,
        "celex": "32024R0001", "year": 2024,
        "consolidated_celex": "02024R0001-20240601", "consolidated_date": "2024-06-01",
        "target_celex": "02024R0001-20240601", "source_format": "V",
    }
    rec2 = client.acquire_act(entry_fallback)
    assert rec2["source_format"] == "O"
    assert rec2["target_celex"] == "32024R0001"
    assert rec2["consolidated_date"] is None
    fm2 = extract_frontmatter(parse_akn_xml((tmp_path / rec2["path"]).read_text(encoding="utf-8")), "O")
    assert fm2.fonte_versione == "originale"
    assert requested == ["02016R0679-20240101", "02024R0001-20240601", "32024R0001"]


def test_archive_resumes_handles_non_textual_verifies_and_refreshes_consolidations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    discovered = {
        ("R", year): [
            {
                "celex": f"3{year}R0001", "doc_type": "R", "year": year,
                "doc_date": f"{year}-01-10", "publication_date": f"{year}-01-11",
                "entry_into_force": f"{year}-01-31", "eli": None, "number": "1",
                "title": "Regolamento uno", "consolidated_celex": None, "consolidated_date": None,
                "target_celex": f"3{year}R0001", "source_format": "O",
            },
            {
                "celex": f"3{year}R0002", "doc_type": "R", "year": year,
                "doc_date": f"{year}-02-10", "publication_date": f"{year}-02-11",
                "entry_into_force": None, "eli": None, "number": "2",
                "title": "Regolamento grafico", "consolidated_celex": None, "consolidated_date": None,
                "target_celex": f"3{year}R0002", "source_format": "O",
            },
        ]
    }
    fetches: list[str] = []

    def fake_discover(self, doc_type: str, y: int) -> list[dict]:
        return discovered.get((doc_type, y), [])

    def fake_fetch(self, celex: str) -> bytes:
        fetches.append(celex)
        if celex.endswith("R0002"):
            raise el.NonTextualEurlexAct("pdf only")
        return ELI_XHTML.encode("utf-8")

    monkeypatch.setattr(el.EurlexClient, "discover_year", fake_discover)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fake_fetch)
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    progress_ticks = 0

    def tick() -> None:
        nonlocal progress_ticks
        progress_ticks += 1

    # Bounded run stops after 1 download.
    first = el.archive(
        tmp_path, since_year=year, until_year=year, doc_types=("R",),
        max_downloads=1, on_progress=tick,
    )
    assert first["downloaded_this_run"] == 1
    assert first["bounded_or_interrupted"] is True
    assert progress_ticks >= 3

    # Second run skips already-complete act and marks second as non_textual.
    second = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert second["downloaded_this_run"] == 0
    assert second["bounded_or_interrupted"] is False
    assert fetches == [f"3{year}R0001", f"3{year}R0002"]

    # New consolidation triggers re-download of updated act only.
    new_cons = f"0{year}R0001-{year}0601"
    discovered[("R", year)][0] = {
        **discovered[("R", year)][0],
        "consolidated_celex": new_cons, "consolidated_date": f"{year}-06-01",
        "target_celex": new_cons, "source_format": "V",
    }
    third = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert third["downloaded_this_run"] == 1
    assert fetches[-1] == new_cons

    # Corrupt XML on disk is detected and repaired by --verify.
    xml_file = tmp_path / "xml" / "R" / str(year) / f"3{year}R0001.xml"
    xml_file.write_text("corrupted", encoding="utf-8")
    repaired = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",), verify=True)
    assert repaired["downloaded_this_run"] == 1
    assert "akomaNtoso" in xml_file.read_text(encoding="utf-8")

    # Verify CLI returns 0 on clean run.
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        statuses = dict(db.execute("SELECT celex, status FROM acts").fetchall())
    assert statuses == {f"3{year}R0001": "complete", f"3{year}R0002": "non_textual"}
    assert cli.main(["eurlex", str(tmp_path), "--since-year", str(year), "--types", "R"]) == 0
    status_file = json.loads((tmp_path / "archive-status.json").read_text(encoding="utf-8"))
    assert status_file["bounded_or_interrupted"] is False

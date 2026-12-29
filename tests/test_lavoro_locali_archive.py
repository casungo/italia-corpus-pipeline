"""Unit tests for lavoro_locali_archive (CNEL/ARAN and DAIT local sources)."""

from __future__ import annotations

import io
import json
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from italia_corpus.cli import build_parser
from italia_corpus.lavoro_locali_archive import (
    CNEL_OPENDATA_BASE_URL,
    DAIT_AMMINISTRATORI_CSVS,
    DAIT_STATUTI_BASE_URL,
    LavoroLocaliClient,
    archive,
    iter_records,
    parse_cnel_payload,
    parse_dait_csv_lines,
    parse_dait_statuti_list_html,
    parse_dait_statuto_detail_html,
    parse_xlsx_rows,
    verify_archive,
)

CNEL_JSON_FIXTURE = json.dumps(
    {
        "data": [
            {
                "ambito": "Contratti quadro",
                "codiceAmbito": "8",
                "codiceCcnl": "H011",
                "comparto": "Funzioni Centrali",
                "titolo": "CCNL Quadro Comparto Funzioni Centrali",
                "dataStipula": "2026-10-14",
                "dataDecorrenza": "2025-01-01",
                "dataScadenzaContrattuale": "2027-12-31",
                "dataPubblicazione": "2026-10-28",
                "identificativoAccordo": "2026-10001",
                "urlPdf": "https://www.cnel.it/docs/ccnl-h011.pdf",
            }
        ]
    }
).encode("utf-8")

CNEL_ARAN_FIXTURE = json.dumps(
    {
        "data": [
            {
                "ambito": "Aran nazionali",
                "codiceAmbito": "3",
                "codiceCcnl": None,
                "comparto": "EPNE",
                "dataStipula": "2026-03-05",
                "dataDecorrenza": "2025-01-01",
                "dataScadenzaContrattuale": "2025-12-31",
                "dataPubblicazione": "2026-04-15",
                "identificativoAccordo": "2026-241166",
            }
        ]
    }
).encode("utf-8")

DAIT_CSV_LINES = [
    '"Amministratori Comunali - elenco completo Italia"',
    '"Aggiornato al 24/08/2026"',
    '"codice_regione";"codice_provincia";"codice_comune";"denominazione_comune";"sigla_provincia";"cognome";"nome";"descrizione_carica";"data_elezione";"data_entrata_in_carica"',
    '"01";"002";"0010";"ACQUI TERME";"AL";"RAPETTI";"DANILO";"Sindaco";"12/06/2022";"26/06/2022"',
    '"01";"002";"0020";"ALBERA LIGURE";"AL";"ROSSI";"MARIO";"Sindaco";"12/06/2022";"26/06/2022"',
]

DAIT_STATUTI_LIST_HTML = """
<div class="view-content">
  <a href="https://dait.interno.gov.it/territorio-e-autonomie-locali/statuti/abano-terme">ABANO TERME</a>
  <a href="/territorio-e-autonomie-locali/statuti/abbiategrasso">ABBIATEGRASSO</a>
</div>
"""

DAIT_STATUTO_DETAIL_HTML = """
<main>
  <h1>ABANO TERME</h1>
  <p>Tipo ente territoriale: Comune (PADOVA)</p>
  <p>Anno delibera 2012</p>
  <a href="/documenti/statuti/statuto-comune-pd-abano-terme.pdf">statuto-comune-pd-abano-terme.pdf</a>
</main>
"""


def _build_minimal_xlsx() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "xl/sharedStrings.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            "<si><t>codiceCcnl</t></si>"
            "<si><t>titolo</t></si>"
            "<si><t>A010</t></si>"
            "<si><t>CCNL Industria Metalmeccanica</t></si>"
            "</sst>",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            "<sheetData>"
            '<row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>'
            '<row r="2"><c r="A2" t="s"><v>2</v></c><c r="B2" t="s"><v>3</v></c></row>'
            "</sheetData></worksheet>",
        )
    return buf.getvalue()


class _FakeLavoroClient(LavoroLocaliClient):
    def __init__(self) -> None:
        self.session = None  # type: ignore[assignment]
        self.pdf_requested = False

    def fetch_bytes(self, url: str, *, params: dict[str, Any] | None = None) -> bytes:
        if url.endswith(".pdf"):
            self.pdf_requested = True
            raise AssertionError("PDF must never be downloaded")
        if url == CNEL_OPENDATA_BASE_URL:
            dtype = (params or {}).get("type")
            if dtype and dtype.startswith("ARAN_"):
                return CNEL_ARAN_FIXTURE
            return CNEL_JSON_FIXTURE
        raise KeyError(url)

    def fetch_text(self, url: str, *, params: dict[str, Any] | None = None) -> str:
        if url.endswith(".pdf"):
            self.pdf_requested = True
            raise AssertionError("PDF must never be downloaded")
        if url == DAIT_STATUTI_BASE_URL:
            page = (params or {}).get("page", 0)
            return DAIT_STATUTI_LIST_HTML if page == 0 else ""
        if "/statuti/" in url:
            return DAIT_STATUTO_DETAIL_HTML
        raise KeyError(url)

    def stream_lines(self, url: str, *, encoding: str = "cp1252") -> Iterator[str]:
        assert url in DAIT_AMMINISTRATORI_CSVS.values()
        yield from DAIT_CSV_LINES


def test_parse_xlsx_rows_stdlib() -> None:
    xlsx_bytes = _build_minimal_xlsx()
    rows = parse_xlsx_rows(xlsx_bytes)
    assert rows == [{"codiceCcnl": "A010", "titolo": "CCNL Industria Metalmeccanica"}]
    parsed = parse_cnel_payload(xlsx_bytes, source="cnel-ccnl", dataset_type="ARCHIVIO_CORRENTE")
    assert len(parsed) == 1
    assert parsed[0]["codice_ccnl"] == "A010"
    assert parsed[0]["text_complete"] is False


def test_parse_dait_csv_and_statuti() -> None:
    rows = parse_dait_csv_lines(
        iter(DAIT_CSV_LINES),
        dataset_name="ammcom",
        official_url=DAIT_AMMINISTRATORI_CSVS["ammcom"],
        max_items=1,
    )
    assert len(rows) == 1
    assert rows[0]["entity_name"] == "ACQUI TERME"
    assert rows[0]["person_name"] == "RAPETTI DANILO"
    assert rows[0]["effective_date"] == "2022-06-26"

    entries = parse_dait_statuti_list_html(DAIT_STATUTI_LIST_HTML)
    assert len(entries) == 2
    detail = parse_dait_statuto_detail_html(
        DAIT_STATUTO_DETAIL_HTML,
        detail_url=entries[0][1],
        fallback_name=entries[0][0],
    )
    assert detail["entity_type"] == "Comune"
    assert detail["province"] == "PADOVA"
    assert detail["delibera_year"] == 2012
    assert detail["format"] == "pdf"
    assert detail["text_complete"] is False
    assert detail["pdf_url"] == "https://dait.interno.gov.it/documenti/statuti/statuto-comune-pd-abano-terme.pdf"


def test_archive_end_to_end_no_pdf_download(tmp_path: Path) -> None:
    client = _FakeLavoroClient()
    summary = archive(
        tmp_path,
        cnel_types=("CONTRATTI_QUADRO",),
        dait_datasets=("ammcom",),
        statuti_max_pages=2,
        max_items=2,
        verify=True,
        client=client,
    )
    assert summary["errors"] == []
    assert client.pdf_requested is False
    assert summary["verification"]["ok"] is True
    assert summary["totals"]["contracts"] == 2
    assert summary["totals"]["local_entities"] == 2
    assert summary["totals"]["statutes"] == 2
    assert (tmp_path / "SOURCE_CONDITIONS.md").is_file()
    assert (tmp_path / "archive-status.json").is_file()

    records = list(iter_records(tmp_path))
    assert len(records) == 6
    statutes = [r for r in records if r["record_type"] == "statute"]
    assert all(s["format"] == "pdf" and s["text_complete"] is False for s in statutes)
    assert verify_archive(tmp_path)["ok"] is True


def test_archive_rejects_unknown_sources_and_types(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown lavoro-locali sources"):
        archive(tmp_path, sources=("bad-source",))
    with pytest.raises(ValueError, match="unknown CNEL dataset types"):
        archive(tmp_path, sources=("cnel-ccnl",), cnel_types=("INVALID_TYPE",))


def test_cli_lavoro_locali_parser() -> None:
    args = build_parser().parse_args(
        [
            "lavoro-locali",
            "/tmp/out",
            "--sources",
            "cnel-ccnl",
            "dait-statuti",
            "--cnel-types",
            "CONTRATTI_QUADRO",
            "--dait-datasets",
            "ammreg",
            "--max-items",
            "2",
            "--verify",
        ]
    )
    assert args.command == "lavoro-locali"
    assert args.sources == ["cnel-ccnl", "dait-statuti"]
    assert args.cnel_types == ["CONTRATTI_QUADRO"]
    assert args.dait_datasets == ["ammreg"]
    assert args.max_items == 2
    assert args.verify is True

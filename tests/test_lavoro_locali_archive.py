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
            "--statuti-max-pages",
            "3",
            "--reset-statuti-cursor",
            "--cnel-timeout",
            "240",
            "--max-items",
            "2",
            "--verify",
        ]
    )
    assert args.command == "lavoro-locali"
    assert args.sources == ["cnel-ccnl", "dait-statuti"]
    assert args.cnel_types == ["CONTRATTI_QUADRO"]
    assert args.dait_datasets == ["ammreg"]
    assert args.statuti_max_pages == 3
    assert args.reset_statuti_cursor is True
    assert args.cnel_timeout == 240.0
    assert args.max_items == 2
    assert args.verify is True


def test_dait_statuti_page_persistence_legacy_and_reset(tmp_path: Path) -> None:
    import sqlite3

    pages = {
        0: '<a href="/territorio-e-autonomie-locali/statuti/comune-0">COMUNE 0</a>',
        1: '<a href="/territorio-e-autonomie-locali/statuti/comune-1">COMUNE 1</a>',
        2: '<a href="/territorio-e-autonomie-locali/statuti/comune-2">COMUNE 2</a>',
        3: "",
    }

    class _PagedStatutiClient(LavoroLocaliClient):
        def __init__(self) -> None:
            super().__init__(request_interval=0.0)
            self.pages_requested: list[int] = []

        def fetch_text(self, url: str, *, params: dict[str, Any] | None = None) -> str:
            if url == DAIT_STATUTI_BASE_URL:
                page = int((params or {}).get("page", 0))
                self.pages_requested.append(page)
                return pages.get(page, "")
            return DAIT_STATUTO_DETAIL_HTML

    client = _PagedStatutiClient()
    dest = tmp_path / "statuti"

    # Run 1: max_pages=2 fetches pages 0 and 1, persists next_page=2 (status='partial').
    s1 = archive(dest, sources=("dait-statuti",), statuti_max_pages=2, client=client)
    assert s1["errors"] == []
    assert client.pages_requested == [0, 1]
    state1 = next(r for r in s1["sync_state"] if r["partition"] == "pages")
    assert state1["status"] == "partial"
    assert json.loads(state1["cursor"])["next_page"] == 2

    # Run 2: resumes automatically at page 2, sees empty page 3, marks complete.
    client.pages_requested.clear()
    s2 = archive(dest, sources=("dait-statuti",), statuti_max_pages=2, client=client)
    assert client.pages_requested == [2, 3]
    assert s2["totals"]["statutes"] == 3
    state2 = next(r for r in s2["sync_state"] if r["partition"] == "pages")
    assert state2["status"] == "complete"
    assert json.loads(state2["cursor"])["exhausted"] is True

    # Reset cursor restarts at page 0 even when a partial cursor is stored.
    with sqlite3.connect(dest / "archive.sqlite") as db:
        db.execute(
            "UPDATE sync_state SET status='partial', cursor=? WHERE source='dait-statuti' AND partition='pages'",
            (json.dumps({"next_page": 2, "exhausted": False}),),
        )
        db.commit()
    client.pages_requested.clear()
    archive(
        dest,
        sources=("dait-statuti",),
        statuti_max_pages=1,
        reset_statuti_cursor=True,
        client=client,
    )
    assert client.pages_requested == [0]

    # Legacy DB without cursor column and with "pages-0..49" resumes at page 50.
    legacy_dir = tmp_path / "legacy-statuti"
    legacy_dir.mkdir()
    with sqlite3.connect(legacy_dir / "archive.sqlite") as db:
        db.execute(
            """
            CREATE TABLE sync_state (
                source TEXT NOT NULL,
                partition TEXT NOT NULL,
                status TEXT NOT NULL,
                checked_at TEXT NOT NULL,
                items_count INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                PRIMARY KEY (source, partition)
            )
            """
        )
        db.execute(
            "INSERT INTO sync_state VALUES ('dait-statuti', 'pages-0..49', 'complete', '2026-12-29T00:00:00Z', 1000, NULL)"
        )
        db.commit()
    client.pages_requested.clear()
    archive(legacy_dir, sources=("dait-statuti",), statuti_max_pages=1, client=client)
    assert client.pages_requested == [50]


def test_cnel_timeout_and_transient_retry() -> None:
    import requests
    from italia_corpus.lavoro_locali_archive import DEFAULT_CNEL_TIMEOUT

    timeouts_seen: list[Any] = []
    slept: list[float] = []
    calls = 0

    class _FlakyCnelSession:
        def get(self, url, *, params=None, timeout=None):
            nonlocal calls
            calls += 1
            timeouts_seen.append(timeout)
            if calls == 1:
                raise requests.exceptions.ReadTimeout("read timed out")
            resp = requests.Response()
            resp.status_code = 200
            resp.url = url
            resp._content = CNEL_ARAN_FIXTURE
            return resp

    client = LavoroLocaliClient(
        session=_FlakyCnelSession(),  # type: ignore[arg-type]
        request_interval=0.0,
        cnel_max_retries=2,
        sleep_fn=slept.append,
    )
    payload = client.fetch_bytes(CNEL_OPENDATA_BASE_URL, params={"type": "ARAN_DECENTRATI_PUBBLICO"})
    assert payload == CNEL_ARAN_FIXTURE
    assert calls == 2
    assert timeouts_seen == [DEFAULT_CNEL_TIMEOUT, DEFAULT_CNEL_TIMEOUT]
    assert DEFAULT_CNEL_TIMEOUT == (15.0, 180.0)
    assert slept == [2.0]


def test_default_cnel_and_dait_coverage_and_unbounded_statuti(tmp_path: Path) -> None:
    from italia_corpus.lavoro_locali_archive import (
        ALL_CNEL_TYPES,
        CNEL_ARAN_PA_TYPES,
        CNEL_PRIVATE_TYPES,
        DAIT_AMMINISTRATORI_CSVS,
        DEFAULT_DAIT_DATASETS,
        _init_db,
        _sync_dait_statuti,
    )

    assert set(CNEL_PRIVATE_TYPES) | set(CNEL_ARAN_PA_TYPES) == set(ALL_CNEL_TYPES)
    assert set(DEFAULT_DAIT_DATASETS) == set(DAIT_AMMINISTRATORI_CSVS.keys())

    class _TwoPageStatutiClient:
        def __init__(self) -> None:
            self.pages: list[int] = []

        def fetch_text(self, url: str, *, params: dict[str, Any] | None = None) -> str:
            if params and "page" in params:
                page = int(params["page"])
                self.pages.append(page)
                if page == 0:
                    return '<a href="/territorio-e-autonomie-locali/statuti/comune-a">Comune A</a>'
                if page == 1:
                    return '<a href="/territorio-e-autonomie-locali/statuti/comune-b">Comune B</a>'
                return "<html><body>Nessun risultato</body></html>"
            return '<h1>Comune</h1><a href="https://dait.interno.gov.it/statuto.pdf">Statuto</a>'

    db = _init_db(tmp_path / "archive.sqlite")
    try:
        client = _TwoPageStatutiClient()
        saved = _sync_dait_statuti(db, client, max_pages=0)  # type: ignore[arg-type]
        assert saved == 2
        assert client.pages == [0, 1, 2]
        state = db.execute(
            "SELECT status, cursor FROM sync_state WHERE source='dait-statuti' AND partition='pages'"
        ).fetchone()
        assert state["status"] == "complete"
        assert json.loads(state["cursor"])["exhausted"] is True
    finally:
        db.close()


def test_lavoro_locali_rejects_corrupt_dates_and_clears_legacy_values(tmp_path: Path):
    import sqlite3

    from italia_corpus.lavoro_locali_archive import _normalize_date

    assert _normalize_date("0201-12-13") is None
    assert _normalize_date("2023-02-29") is None
    assert _normalize_date("29/02/2024") == "2024-02-29"
    detail_url = DAIT_STATUTI_BASE_URL + "/aritzo"
    detail = parse_dait_statuto_detail_html("Anno delibera 0141", detail_url=detail_url, fallback_name="ARITZO")
    assert detail["delibera_year"] is None

    client = _FakeLavoroClient()
    archive(tmp_path, sources=("dait-statuti",), client=client)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        db.execute("UPDATE statutes SET delibera_year=141")
    archive(tmp_path, sources=(), client=client)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT COUNT(*) FROM statutes WHERE delibera_year IS NOT NULL").fetchone() == (0,)


def test_dait_statuti_resumes_after_failure_and_bounded_page(tmp_path: Path):
    import sqlite3

    class PagedClient(_FakeLavoroClient):
        failed = True

        def __init__(self):
            super().__init__()
            self.pages = []
            self.details = []

        def fetch_text(self, url, *, params=None):
            if url == DAIT_STATUTI_BASE_URL:
                page = params["page"]
                self.pages.append(page)
                if page > 62:
                    return ""
                return "".join(
                    f'<a href="/territorio-e-autonomie-locali/statuti/p{page}-{item}">Comune</a>'
                    for item in (1, 2)
                )
            self.details.append(url)
            if self.failed and url.endswith("p62-2"):
                raise RuntimeError("Pagina 62 non disponibile")
            return "Anno delibera 2014"

    client = PagedClient()
    archive(tmp_path, sources=(), client=client)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        db.executemany(
            "INSERT INTO sync_state (source, partition, status, checked_at, error) "
            "VALUES (?, ?, ?, '2026-12-30', ?)",
            [
                ("dait-statuti", "pages-0..49", "complete", None),
                ("dait-statuti", "all", "failed", "budget prima della pagina 62"),
                ("cnel-aran-pa", "all", "failed", "timeout"),
            ],
        )
    failed = archive(tmp_path, sources=("dait-statuti",), statuti_max_pages=20, client=client)
    assert client.pages == list(range(50, 63))
    assert failed["totals"]["statutes"] == 24
    assert {(e["source"], e["partition"]) for e in failed["errors"]} == {
        ("dait-statuti", "all"), ("dait-statuti", "pages"), ("cnel-aran-pa", "all"),
    }
    client.failed = False
    client.pages.clear()
    client.details.clear()
    archive(tmp_path, sources=("dait-statuti",), max_items=1, client=client)
    assert client.pages == [62]
    assert client.details[-1].endswith("p62-1")
    client.pages.clear()
    client.details.clear()
    finished = archive(tmp_path, sources=("dait-statuti",), statuti_max_pages=20, client=client)
    assert client.pages == [62, 63]
    assert len(client.details) == 1 and client.details[0].endswith("p62-2")
    assert finished["totals"]["statutes"] == 26
    assert finished["errors_this_run"] == []
    assert finished["errors"] == [{"source": "cnel-aran-pa", "partition": "all", "error": "timeout"}]

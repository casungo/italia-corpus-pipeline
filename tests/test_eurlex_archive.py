from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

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
        if celex == "32016R0679":
            return (
                '<html xmlns="http://www.w3.org/1999/xhtml"><body>'
                '<div class="eli-subdivision" id="rct_1"><p>(1) Considerando del GDPR.</p></div>'
                '<div class="eli-subdivision" id="art_1"><p>Base.</p></div>'
                "</body></html>"
            ).encode("utf-8")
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
    assert rec["recitals"] == 1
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
    assert requested == ["02016R0679-20240101", "32016R0679", "02024R0001-20240601", "32024R0001"]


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
    assert (tmp_path / "SOURCE_CONDITIONS.md").read_bytes() == el.SOURCE_CONDITIONS_BYTES
    assert first["downloaded_this_run"] == 1
    assert first["bounded_or_interrupted"] is True
    assert first["stopped_by_deadline"] is False
    assert progress_ticks >= 3

    # Second run skips already-complete act and marks second as non_textual.
    second = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert second["downloaded_this_run"] == 0
    assert second["bounded_or_interrupted"] is False
    assert second["stopped_by_deadline"] is False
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
    assert fetches[-2:] == [new_cons, f"3{year}R0001"]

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


def _make_entry(doc_type: str, year: int, seq: int) -> dict:
    celex = f"3{year}{doc_type}{seq:04d}"
    return {
        "celex": celex,
        "doc_type": doc_type,
        "year": year,
        "doc_date": f"{year}-01-10",
        "publication_date": f"{year}-01-11",
        "entry_into_force": f"{year}-01-31",
        "eli": None,
        "number": str(seq),
        "title": f"Atto {celex}",
        "consolidated_celex": None,
        "consolidated_date": None,
        "target_celex": celex,
        "source_format": "O",
    }


def _http_response(
    url: str,
    status: int = 200,
    body: bytes = b"",
    *,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    response = requests.Response()
    response.url = url
    response.status_code = status
    response._content = body
    response._content_consumed = True
    if headers:
        response.headers.update(headers)
    return response


def test_default_types_are_regulations_and_directives_while_decisions_stay_supported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    assert el.DEFAULT_TYPES == ("R", "L")
    assert el.DEFAULT_WORKERS == 10
    assert "D" in el.TYPE_LABELS

    year = datetime.now(timezone.utc).year
    discovered_calls: list[tuple[str, int]] = []

    def fake_discover(self, doc_type: str, y: int) -> list[dict]:
        discovered_calls.append((doc_type, y))
        return [_make_entry(doc_type, y, 1)]

    monkeypatch.setattr(el.EurlexClient, "discover_year", fake_discover)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", lambda self, celex: ELI_XHTML.encode("utf-8"))
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    default_dir = tmp_path / "default"
    default_summary = el.archive(default_dir, since_year=year, until_year=year)
    assert default_summary["requested"]["doc_types"] == ["R", "L"]
    assert default_summary["workers"] == el.DEFAULT_WORKERS
    assert default_summary["downloaded_this_run"] == 2
    assert default_summary["bounded_or_interrupted"] is False
    assert discovered_calls == [("R", year), ("L", year)]

    discovered_calls.clear()
    all_dir = tmp_path / "all"
    all_summary = el.archive(
        all_dir, since_year=year, until_year=year, doc_types=("D", "L", "R"),
    )
    assert all_summary["requested"]["doc_types"] == ["D", "L", "R"]
    assert all_summary["downloaded_this_run"] == 3
    assert all_summary["bounded_or_interrupted"] is False
    assert discovered_calls == [("R", year), ("L", year), ("D", year)]

    for bad_workers in (0, -1, 17, True, False):
        with pytest.raises(ValueError, match="workers"):
            el.archive(tmp_path / "bad", since_year=year, until_year=year, workers=bad_workers)


def test_parallel_workers_acquire_multiple_acts_and_circuit_breaker_drains_inflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entries = [_make_entry("R", year, i) for i in range(1, 9)]
    barrier = threading.Barrier(4)
    seen_sessions: set[int] = set()
    lock = threading.Lock()
    adapter_retries: list[int] = []

    def fake_fetch(self, celex: str) -> bytes:
        https_adapter = self.session.get_adapter("https://publications.europa.eu")
        http_adapter = self.session.get_adapter("http://publications.europa.eu")
        with lock:
            seen_sessions.add(id(self.session))
            adapter_retries.append(https_adapter.max_retries.total)
            adapter_retries.append(http_adapter.max_retries.total)
        if celex in {e["celex"] for e in entries[:4]}:
            barrier.wait(timeout=5)
        return ELI_XHTML.encode("utf-8")

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: entries)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fake_fetch)
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    ok_dir = tmp_path / "parallel"
    summary = el.archive(ok_dir, since_year=year, until_year=year, doc_types=("R",), workers=4)
    assert summary["workers"] == 4
    assert summary["downloaded_this_run"] == 8
    assert summary["bounded_or_interrupted"] is False
    assert len(seen_sessions) == 4
    assert all(total == 0 for total in adapter_retries)

    with sqlite3.connect(ok_dir / "archive.sqlite") as db:
        rows = db.execute("SELECT celex, status, record FROM acts ORDER BY celex").fetchall()
    assert [(r[0], r[1]) for r in rows] == [(e["celex"], "complete") for e in entries]
    for _, _, raw_rec in rows:
        rec = json.loads(raw_rec)
        xml_path = ok_dir / rec["path"]
        assert xml_path.is_file()
        assert hashlib.sha256(xml_path.read_bytes()).hexdigest() == rec["xml_sha256"]

    # Circuit breaker drains in-flight work when the 3rd failure arrives.
    cb_entries = [_make_entry("R", year, i) for i in range(1, 5)]
    attempted: list[str] = []
    inflight_started = threading.Event()
    failing_celexes = {cb_entries[0]["celex"], cb_entries[1]["celex"], cb_entries[2]["celex"]}
    slow_ok_celex = cb_entries[3]["celex"]

    def cb_fetch(self, celex: str) -> bytes:
        with lock:
            attempted.append(celex)
        if celex == cb_entries[2]["celex"]:
            assert inflight_started.wait(timeout=5)
        if celex in failing_celexes:
            raise ValueError("upstream error")
        if celex == slow_ok_celex:
            inflight_started.set()
        return ELI_XHTML.encode("utf-8")

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: cb_entries)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", cb_fetch)

    cb_dir = tmp_path / "circuit_breaker"
    cb_summary = el.archive(cb_dir, since_year=year, until_year=year, doc_types=("R",), workers=2)
    assert cb_summary["bounded_or_interrupted"] is True
    assert cb_summary["downloaded_this_run"] == 1
    assert sorted(attempted) == sorted(e["celex"] for e in cb_entries)
    with sqlite3.connect(cb_dir / "archive.sqlite") as db:
        statuses = dict(db.execute("SELECT celex, status FROM acts").fetchall())
        win_status = db.execute(
            "SELECT status FROM windows WHERE doc_type='R' AND year=?", (year,)
        ).fetchone()[0]
    assert statuses[slow_ok_celex] == "complete"
    assert sum(1 for st in statuses.values() if st == "failed") == 3
    assert win_status == "partial"

    # Circuit breaker stops submitting further entries once failures reach 3.
    attempted.clear()
    cb_stop_dir = tmp_path / "circuit_breaker_stop"
    cb_stop_entries = [_make_entry("R", year, i) for i in range(1, 6)]

    def always_fail(self, celex: str) -> bytes:
        with lock:
            attempted.append(celex)
        raise ValueError("upstream error")

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: cb_stop_entries)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", always_fail)
    cb_stop_summary = el.archive(
        cb_stop_dir, since_year=year, until_year=year, doc_types=("R",), workers=1,
    )
    assert cb_stop_summary["bounded_or_interrupted"] is True
    assert cb_stop_summary["downloaded_this_run"] == 0
    assert attempted == [e["celex"] for e in cb_stop_entries[:3]]


def test_pacer_backoff_and_fetch_xhtml_retries_on_429_503_and_network_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    clock = [0.0]
    monkeypatch.setattr(el.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(el.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))

    pacer = el.EurlexRequestPacer(interval=0.02)
    pacer.wait()
    pacer.wait()
    assert clock[0] == pytest.approx(0.02)

    pacer.backoff("10")
    assert pacer.interval == 1.0
    pacer.wait()
    assert clock[0] == pytest.approx(10.02)

    # Exponential backoff up to 30.0s cap, ignoring invalid Retry-After headers.
    pacer.backoff("not-valid")
    assert pacer.interval == 2.0
    for expected in (4.0, 8.0, 16.0, 30.0, 30.0):
        pacer.backoff()
        assert pacer.interval == expected

    # fetch_xhtml retries 429 (with Retry-After) and 503 through the shared pacer.
    client = el.EurlexClient(tmp_path)
    client.session.mount("https://", el.HTTPAdapter(max_retries=0))
    pacer_events: list[tuple[str, str | None]] = []
    tracked_pacer = el.EurlexRequestPacer(interval=0.0)
    monkeypatch.setattr(tracked_pacer, "wait", lambda: pacer_events.append(("wait", None)))
    monkeypatch.setattr(tracked_pacer, "backoff", lambda header=None: pacer_events.append(("backoff", header)))

    url = f"{el.CELLAR_CELEX_BASE}/32016R0679"
    responses = iter([
        _http_response(url, 429, headers={"Retry-After": "3"}),
        _http_response(url, 503),
        _http_response(
            url, 200, ELI_XHTML.encode("utf-8"), headers={"Content-Type": "application/xhtml+xml"},
        ),
    ])
    monkeypatch.setattr(client.session, "get", lambda *a, **kw: next(responses))
    body = client.fetch_xhtml("32016R0679", pacer=tracked_pacer)
    assert b"Articolo 1" in body
    assert pacer_events == [
        ("wait", None),
        ("backoff", "3"),
        ("wait", None),
        ("backoff", None),
        ("wait", None),
    ]

    # Network RequestException backs off and retries up to 3 attempts.
    pacer_events.clear()
    net_calls = 0

    def flaky_get(*args, **kwargs):
        nonlocal net_calls
        net_calls += 1
        if net_calls == 1:
            raise requests.ConnectionError("transient reset")
        return _http_response(
            url, 200, ELI_XHTML.encode("utf-8"), headers={"Content-Type": "text/html"},
        )

    monkeypatch.setattr(client.session, "get", flaky_get)
    assert b"Articolo 1" in client.fetch_xhtml("32016R0679", pacer=tracked_pacer)
    assert net_calls == 2
    assert pacer_events == [("wait", None), ("backoff", None), ("wait", None)]

    # Exhausting 3 attempts on 503 raises HTTPError.
    pacer_events.clear()
    monkeypatch.setattr(client.session, "get", lambda *a, **kw: _http_response(url, 503))
    with pytest.raises(requests.HTTPError):
        client.fetch_xhtml("32016R0679", pacer=tracked_pacer)
    assert pacer_events == [
        ("wait", None),
        ("backoff", None),
        ("wait", None),
        ("backoff", None),
        ("wait", None),
        ("backoff", None),
    ]


def test_deadline_monotonic_pauses_cleanly_before_window_and_mid_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entries = [_make_entry("R", year, i) for i in range(1, 4)]
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    # Case 1: deadline already expired before starting any window.
    clock = [100.0]
    monkeypatch.setattr(el.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda *a, **kw: pytest.fail("should not discover"))

    before_dir = tmp_path / "before_window"
    before_summary = el.archive(
        before_dir, since_year=year, until_year=year, doc_types=("R",), deadline_monotonic=99.0,
    )
    assert before_summary["bounded_or_interrupted"] is True
    assert before_summary["stopped_by_deadline"] is True
    assert before_summary["downloaded_this_run"] == 0
    before_status = json.loads((before_dir / "archive-status.json").read_text(encoding="utf-8"))
    assert before_status["bounded_or_interrupted"] is True
    assert before_status["stopped_by_deadline"] is True
    assert json.loads((before_dir / "archive-progress.json").read_text(encoding="utf-8"))["phase"] == "paused"

    # Case 2: deadline expires mid-window after 1 act, committing completed work and resuming cleanly.
    fetched: list[str] = []

    def fake_discover(self, doc_type: str, y: int) -> list[dict]:
        return entries

    def fake_fetch(self, celex: str) -> bytes:
        fetched.append(celex)
        # Advance past the 105.0 deadline after the first download completes.
        if len(fetched) == 1:
            clock[0] = 110.0
        return ELI_XHTML.encode("utf-8")

    monkeypatch.setattr(el.EurlexClient, "discover_year", fake_discover)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fake_fetch)

    mid_dir = tmp_path / "mid_window"
    paused = el.archive(
        mid_dir, since_year=year, until_year=year, doc_types=("R",), workers=1, deadline_monotonic=105.0,
    )
    assert paused["bounded_or_interrupted"] is True
    assert paused["stopped_by_deadline"] is True
    assert paused["downloaded_this_run"] == 1
    assert fetched == [entries[0]["celex"]]
    mid_status = json.loads((mid_dir / "archive-status.json").read_text(encoding="utf-8"))
    assert mid_status["bounded_or_interrupted"] is True
    assert mid_status["stopped_by_deadline"] is True
    assert json.loads((mid_dir / "archive-progress.json").read_text(encoding="utf-8"))["phase"] == "paused"
    with sqlite3.connect(mid_dir / "archive.sqlite") as db:
        assert db.execute("SELECT celex, status FROM acts").fetchall() == [(entries[0]["celex"], "complete")]
        assert db.execute("SELECT status FROM windows WHERE doc_type='R' AND year=?", (year,)).fetchone()[0] == "pending"

    # Resume without deadline completes remaining 2 acts and marks window complete.
    resumed = el.archive(mid_dir, since_year=year, until_year=year, doc_types=("R",), workers=2)
    assert resumed["bounded_or_interrupted"] is False
    assert resumed["stopped_by_deadline"] is False
    assert resumed["downloaded_this_run"] == 2
    assert sorted(fetched) == sorted(e["celex"] for e in entries)
    with sqlite3.connect(mid_dir / "archive.sqlite") as db:
        assert db.execute("SELECT count(*) FROM acts WHERE status='complete'").fetchone()[0] == 3
        assert db.execute("SELECT status FROM windows WHERE doc_type='R' AND year=?", (year,)).fetchone()[0] == "complete"


def test_pacer_aimd_recovers_after_clean_responses_and_respects_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    clock = [0.0]
    monkeypatch.setattr(el.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(el.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))

    pacer = el.EurlexRequestPacer(interval=0.01, recovery_streak=3, recovery_factor=0.5)
    pacer.backoff()
    assert pacer.interval == 1.0

    # Partial streak does not decay; another backoff resets streak and doubles interval.
    pacer.record_success()
    pacer.record_success()
    assert pacer.interval == 1.0
    pacer.backoff()
    assert pacer.interval == 2.0

    # Consecutive clean responses decay exponentially back to base_interval.
    for expected in (1.0, 0.5, 0.25, 0.125, 0.0625, 0.01):
        for _ in range(3):
            pacer.record_success()
        assert pacer.interval == pytest.approx(expected)

    # Extra successes stay pinned at base_interval.
    for _ in range(5):
        pacer.record_success()
    assert pacer.interval == pytest.approx(0.01)

    # fetch_xhtml drives record_success on 200 and 404 responses, recovering from 429.
    client = el.EurlexClient(tmp_path)
    client.session.mount("https://", el.HTTPAdapter(max_retries=0))
    live_pacer = el.EurlexRequestPacer(interval=0.01, recovery_streak=2, recovery_factor=0.5)
    url = f"{el.CELLAR_CELEX_BASE}/32016R0679"
    responses = iter([
        _http_response(url, 429),
        _http_response(url, 200, ELI_XHTML.encode("utf-8"), headers={"Content-Type": "application/xhtml+xml"}),
        _http_response(url, 404),
    ])
    monkeypatch.setattr(client.session, "get", lambda *a, **kw: next(responses))
    assert b"Articolo 1" in client.fetch_xhtml("32016R0679", pacer=live_pacer)
    assert live_pacer.interval == 1.0
    with pytest.raises(el.NonTextualEurlexAct):
        client.fetch_xhtml("32016R0679", pacer=live_pacer)
    assert live_pacer.interval == pytest.approx(0.5)

    # Deadline-aware pacer aborts wait cleanly instead of sleeping past deadline_monotonic.
    clock[0] = 50.0
    deadline_pacer = el.EurlexRequestPacer(interval=0.01, deadline_monotonic=55.0)
    deadline_pacer.backoff("20")
    with pytest.raises(el._DeadlineReached):
        deadline_pacer.wait()
    assert clock[0] == 50.0


def test_batched_sparql_year_range_discovery_and_per_year_checkpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    type_order = {code: idx for idx, code in enumerate(el.TYPE_LABELS)}
    # Contiguous stale windows are grouped into bounded chunks; gaps split chunks.
    chunks = el._stale_year_chunks(
        [("R", 2024), ("R", 2023), ("R", 2022), ("R", 2021), ("R", 2020), ("R", 2018), ("L", 2024), ("L", 2010)],
        type_order,
    )
    assert chunks == [
        ("R", [2024, 2023, 2022, 2021]),
        ("L", [2024]),
        ("R", [2020]),
        ("R", [2018]),
        ("L", [2010]),
    ]

    # discover_year_range queries a multi-year FILTER range in one SPARQL POST and buckets by year.
    queries: list[str] = []

    def fake_post(self, url, data=None, headers=None, timeout=None):
        queries.append(data["query"])
        payload = {
            "results": {
                "bindings": [
                    {
                        "celex": {"value": "32023R0001"},
                        "year": {"value": "2023"},
                        "title": {"value": "Regolamento 2023"},
                        "latest_cons": {"value": "2024-03-01|02023R0001-20240301"},
                    },
                    {
                        "celex": {"value": "32024R0002"},
                        "year": {"value": "2024"},
                        "title": {"value": "Regolamento 2024"},
                    },
                ],
            },
        }
        return _http_response(
            url, 200, json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/sparql-results+json"},
        )

    monkeypatch.setattr(requests.Session, "post", fake_post)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", lambda self, celex: ELI_XHTML.encode("utf-8"))
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    summary = el.archive(tmp_path, since_year=2022, until_year=2024, doc_types=("R",), workers=2)
    assert len(queries) == 1
    assert 'FILTER(?year >= "2022"^^xsd:gYear && ?year <= "2024"^^xsd:gYear)' in queries[0]
    assert summary["downloaded_this_run"] == 2
    assert summary["bounded_or_interrupted"] is False
    assert summary["stopped_by_deadline"] is False
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        win_statuses = dict(
            db.execute("SELECT year, status FROM windows WHERE doc_type='R' ORDER BY year").fetchall()
        )
        acts = dict(db.execute("SELECT celex, target_celex FROM acts ORDER BY celex").fetchall())
    assert win_statuses == {2022: "complete", 2023: "complete", 2024: "complete"}
    assert acts == {"32023R0001": "02023R0001-20240301", "32024R0002": "32024R0002"}

    # Multi-chunk concurrent SPARQL prefetch across R + L completes all per-year windows.
    multi_queries: list[str] = []
    q_lock = threading.Lock()

    def fake_multi_post(self, url, data=None, headers=None, timeout=None):
        query = data["query"]
        with q_lock:
            multi_queries.append(query)
        bindings = []
        if '"R"^^xsd:string' in query and '"2024"^^xsd:gYear' in query:
            bindings.append({"celex": {"value": "32024R0010"}, "year": {"value": "2024"}, "title": {"value": "R24"}})
        if '"L"^^xsd:string' in query:
            bindings.append({"celex": {"value": "32024L0005"}, "year": {"value": "2024"}, "title": {"value": "L24"}})
        return _http_response(
            url, 200, json.dumps({"results": {"bindings": bindings}}).encode("utf-8"),
            headers={"Content-Type": "application/sparql-results+json"},
        )

    monkeypatch.setattr(requests.Session, "post", fake_multi_post)
    multi_dir = tmp_path / "multi_chunk"
    multi_summary = el.archive(multi_dir, since_year=2020, until_year=2024, doc_types=("R", "L"), workers=2)
    # R 2020..2024 splits into 2 chunks ([2024..2021], [2020]) + L 2020..2024 = 1 chunk -> 3 queries total.
    assert len(multi_queries) == 3
    assert multi_summary["downloaded_this_run"] == 2
    assert multi_summary["bounded_or_interrupted"] is False
    assert multi_summary["stopped_by_deadline"] is False
    with sqlite3.connect(multi_dir / "archive.sqlite") as db:
        assert db.execute("SELECT count(*) FROM windows WHERE status='complete'").fetchone()[0] == 10


def test_pacer_deadline_cutoff_does_not_mark_acts_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entries = [_make_entry("R", year, i) for i in range(1, 3)]
    clock = [10.0]
    monkeypatch.setattr(el.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))
    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: entries)

    url_prefix = f"{el.CELLAR_CELEX_BASE}/"
    calls = 0

    def fake_get(self, url, headers=None, timeout=None):
        nonlocal calls
        calls += 1
        assert url.startswith(url_prefix)
        # First request hits 429 with Retry-After pushing next_request past deadline (15.0).
        return _http_response(url, 429, headers={"Retry-After": "30"})

    monkeypatch.setattr(requests.Session, "get", fake_get)
    summary = el.archive(
        tmp_path, since_year=year, until_year=year, doc_types=("R",),
        workers=1, deadline_monotonic=15.0,
    )
    assert calls == 1
    assert summary["bounded_or_interrupted"] is True
    assert summary["stopped_by_deadline"] is True
    assert summary["downloaded_this_run"] == 0
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT count(*) FROM acts WHERE status='failed'").fetchone()[0] == 0
        assert db.execute("SELECT status FROM windows WHERE doc_type='R' AND year=?", (year,)).fetchone()[0] == "pending"


def test_verify_archive_reopens_damage_across_pages(tmp_path):
    db = el._database(tmp_path)
    try:
        db.execute("INSERT INTO windows(doc_type,year,status) VALUES ('R',2020,'complete')")
        db.executemany(
            "INSERT INTO acts(celex,doc_type,year,status,record) VALUES (?,'R',2020,'complete','{}')",
            ((str(i),) for i in range(1025)),
        )
        assert el.verify_archive(db, tmp_path) == 1025
        assert db.execute("SELECT count(*) FROM acts WHERE status='pending'").fetchone()[0] == 1025
        assert db.execute("SELECT status FROM windows").fetchone()[0] == "pending"
        assert el.verify_archive(db, tmp_path) == 0
    finally:
        db.close()


def test_archive_checksums_span_buffers_and_reopen_only_damaged_windows(tmp_path):
    db = el._database(tmp_path)
    try:
        for i, contents in enumerate((b"a" * 800_001, b"b", b"", b"c" * 300_000)):
            year = 2020 + i
            path = tmp_path / f"{year}.xml"
            path.write_bytes(contents)
            expected = contents if i != 3 else contents[:-1] + b"d"
            record = {"path": path.name, "xml_sha256": hashlib.sha256(expected).hexdigest()}
            db.execute("INSERT INTO windows(doc_type,year,status) VALUES ('R',?,'complete')", (year,))
            db.execute(
                "INSERT INTO acts(celex,doc_type,year,status,record) VALUES (?,'R',?,'complete',?)",
                (str(year), year, json.dumps(record)),
            )
        assert el.verify_archive(db, tmp_path) == 1
        for table in ("acts", "windows"):
            assert dict(db.execute(f"SELECT year,status FROM {table}")) == {
                2020: "complete", 2021: "complete", 2022: "complete", 2023: "pending",
            }
    finally:
        db.close()


def test_sparql_timeout_splits_range_and_restarts_pagination(tmp_path, monkeypatch):
    queries = []
    monkeypatch.setattr(el, "SPARQL_PAGE_SIZE", 1)
    monkeypatch.setattr(el.EurlexRequestPacer, "backoff", lambda self, retry_after=None: None)

    def fake_post(self, url, data, **kwargs):
        query = data["query"]
        queries.append(query)
        if "FILTER(?year" in query:
            if "OFFSET 1" in query:
                raise requests.ReadTimeout("slow range")
            bindings = [{"celex": {"value": "32013R0999"}, "year": {"value": "2013"}}]
        elif '"2014"^^xsd:gYear' in query and "OFFSET 0" in query:
            bindings = [{"celex": {"value": "32014R0001"}}]
        else:
            bindings = []
        return _http_response(url, 200, json.dumps({"results": {"bindings": bindings}}).encode())

    monkeypatch.setattr(requests.Session, "post", fake_post)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", lambda self, celex: ELI_XHTML.encode())
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))
    summary = el.archive(tmp_path, since_year=2013, until_year=2014, doc_types=("R",))
    assert len(queries) == 5
    assert summary["downloaded_this_run"] == 1
    assert not summary["bounded_or_interrupted"]
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT celex FROM acts").fetchall() == [("32014R0001",)]
        assert db.execute("SELECT count(*) FROM windows WHERE status='complete'").fetchone() == (2,)


def test_failed_discovery_keeps_other_windows_and_retries_only_missing(tmp_path, monkeypatch):
    attempts = []
    monkeypatch.setattr(el.EurlexRequestPacer, "backoff", lambda self, retry_after=None: None)

    def fake_post(self, url, data, **kwargs):
        query = data["query"]
        attempts.append(query)
        if '"R"^^xsd:string' in query and '"2014"^^xsd:gYear' in query:
            if "FILTER(?year" in query or len([q for q in attempts if "resource_legal_year \"2014\"" in q]) <= 2:
                raise requests.ReadTimeout("slow year")
        return _http_response(url, 200, b'{"results":{"bindings":[]}}')

    monkeypatch.setattr(requests.Session, "post", fake_post)
    summary = el.archive(tmp_path, since_year=2011, until_year=2014, doc_types=("R", "L"))
    assert summary["bounded_or_interrupted"] and not summary["stopped_by_deadline"]
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT count(*) FROM windows WHERE status='complete'").fetchone() == (7,)
        assert db.execute("SELECT doc_type, year, error FROM windows WHERE status='failed'").fetchall() == [
            ("R", 2014, "slow year"),
        ]
    assert len([q for q in attempts if 'resource_legal_year "2014"' in q]) == 2
    before = len(attempts)
    resumed = el.archive(tmp_path, since_year=2011, until_year=2014, doc_types=("R", "L"))
    assert not resumed["bounded_or_interrupted"]
    assert len(attempts) == before + 1
    assert 'resource_legal_year "2014"' in attempts[-1]


def test_sparql_retry_after_respects_deadline_and_leaves_year_queued(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(el.time, "monotonic", lambda: 10.0)

    def fake_post(self, url, timeout, **kwargs):
        calls.append(timeout)
        return _http_response(url, 429, headers={"Retry-After": "30"})

    monkeypatch.setattr(requests.Session, "post", fake_post)
    summary = el.archive(
        tmp_path, since_year=2014, until_year=2014, doc_types=("R",), deadline_monotonic=15.0,
    )
    assert calls == [(5.0, 5.0)]
    assert summary["bounded_or_interrupted"] and summary["stopped_by_deadline"]
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT status FROM windows").fetchone() == ("queued",)


def test_parse_eurlex_document_captures_recitals_annexes_strips_markers_and_legacy_variants():
    assert el.PARSER_VERSION >= 2
    rich_xhtml = """<?xml version="1.0" encoding="UTF-8"?>
<html xmlns="http://www.w3.org/1999/xhtml">
<body>
  <div class="eli-container">
    <div class="eli-subdivision" id="rct_1"><p>(1) ▼C2 Primo considerando ►M1 aggiornato ◄.</p></div>
    <div class="eli-subdivision" id="rct_2"><p>(2) Secondo considerando.</p></div>
    <div class="eli-subdivision" id="art_1">
      <p class="oj-ti-art">Articolo 1</p>
      <div id="001.001"><p>►M2 1. Oggetto del regolamento. ◄</p></div>
    </div>
    <div id="anx_I">
      <p class="title-annex-1">ALLEGATO I</p>
      <p>▼B Elenco dei sistemi ad alto rischio.</p>
    </div>
    <div id="anx">
      <p class="title-annex-1">ALLEGATO UNICO</p>
      <p>Appendice finale.</p>
    </div>
  </div>
</body>
</html>"""
    articles, recitals, annexes = el.parse_eurlex_document(rich_xhtml)
    assert len(recitals) == 2
    assert "Primo considerando aggiornato" in recitals[0]
    assert all(ch not in recitals[0] for ch in ("▼", "►", "◄", "C2", "M1"))
    assert articles == [("1", "1. Oggetto del regolamento.")]
    assert len(annexes) == 2
    assert annexes[0][0] == "I"
    assert "Elenco dei sistemi ad alto rischio." in annexes[0][1]
    assert "▼" not in annexes[0][1]
    assert annexes[1][0] == "unico"
    assert "Appendice finale." in annexes[1][1]

    meta = {
        "celex": "32024R1689", "urn": "urn:eurlex:celex:32024R1689",
        "type": "REGOLAMENTO UE", "number": "1689", "doc_date": "2024-06-13",
        "publication_date": "2024-07-12", "entry_into_force": "2024-08-01",
        "consolidated_date": "2024-08-01", "title": "AI Act",
        "url": "http://data.europa.eu/eli/reg/2024/1689/oj",
        "acquired_at": "2026-01-03T00:00:00+00:00",
    }
    root = el._build_eurlex_akn(meta, articles, recitals=recitals, annexes=annexes)
    xml_str = el.ET.tostring(root, encoding="unicode")
    _, md, stats = akn_xml_to_markdown(xml_str, {}, "atti/32024R1689.md", "V")
    assert stats.unsupported_tags == set()
    assert "Primo considerando" in md
    assert "Oggetto del regolamento." in md
    assert "Elenco dei sistemi ad alto rischio." in md
    assert all(marker not in md for marker in ("▼C2", "►M1", "►M2", "▼B", "◄"))

    legacy_abbr = (
        "<html><body>"
        "<p>Art. 1</p><p>Prima norma.</p>"
        "<p>Articolo unico</p><p>Norma unica.</p>"
        "</body></html>"
    )
    assert [num for num, _ in el.parse_eurlex_html(legacy_abbr)] == ["1", "unico"]


def test_archive_reacquires_complete_acts_when_parser_version_is_older(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entry = _make_entry("R", year, 1)
    fetches: list[str] = []

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: [entry])
    monkeypatch.setattr(
        el.EurlexClient,
        "fetch_xhtml",
        lambda self, celex: (fetches.append(celex), ELI_XHTML.encode("utf-8"))[1],
    )
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    first = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert first["downloaded_this_run"] == 1
    assert fetches == [entry["celex"]]

    # Simulate an act archived with parser v1 (missing parser_version) while keeping status='complete'.
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        raw_rec = db.execute("SELECT record FROM acts WHERE celex=?", (entry["celex"],)).fetchone()[0]
        legacy_rec = json.loads(raw_rec)
        legacy_rec.pop("parser_version", None)
        db.execute("UPDATE acts SET record=? WHERE celex=?", (json.dumps(legacy_rec), entry["celex"]))
        db.execute("UPDATE windows SET status='queued'")
        db.commit()

    upgraded = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert upgraded["downloaded_this_run"] == 1
    assert fetches == [entry["celex"], entry["celex"]]
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        rec = json.loads(
            db.execute("SELECT record FROM acts WHERE celex=?", (entry["celex"],)).fetchone()[0]
        )
        assert rec["parser_version"] == el.PARSER_VERSION

    # Subsequent run with parser_version == PARSER_VERSION skips cleanly.
    steady = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert steady["downloaded_this_run"] == 0
    assert len(fetches) == 2


def test_clx_consolidated_html_uses_title_article_norm_and_title_annex_1_without_fake_table_articles():
    clx_html = """<html><body>
    <p>considerando quanto segue:</p>
    <p>(1) Primo considerando consolidato</p>
    <p>che continua sulla riga seguente.</p>
    <p>(2) Secondo considerando consolidato.</p>
    <p>HA ADOTTATO IL PRESENTE REGOLAMENTO:</p>
    <p class="title-article-norm">Articolo 1</p>
    <p class="sti-art">Oggetto</p>
    <p class="norm">1. Il presente regolamento si applica in materia civile.</p>
    <p class="title-article-norm">Articolo 2</p>
    <p class="norm">1. Ai fini del presente regolamento si intende per decisione.</p>
    <p class="title-annex-1">ALLEGATO I</p>
    <p class="title-annex-2">Tavola di concordanza</p>
    <table><tr><td>Articolo 75</td><td>Articolo 81</td></tr></table>
    <p class="title-annex-1">ALLEGATO II</p>
    <p class="norm">Attestato relativo alla decisione.</p>
    </body></html>"""
    articles, recitals, annexes = el.parse_eurlex_document(clx_html)
    assert [num for num, _ in articles] == ["1", "2"]
    assert "in materia civile" in articles[0][1]
    assert "decisione" in articles[1][1]
    assert recitals == [
        "(1) Primo considerando consolidato che continua sulla riga seguente.",
        "(2) Secondo considerando consolidato.",
    ]
    assert [anx_id for anx_id, _ in annexes] == ["I", "II"]
    assert "Articolo 75" in annexes[0][1]
    assert "Attestato relativo alla decisione." in annexes[1][1]


def test_pre2014_legacy_recitals_extract_numbered_and_considerando_che():
    numbered_html = """<html><body><div id="TexteOnly">
    <p>Visto il trattato,</p>
    <p>considerando quanto segue:</p>
    <p>(1) Il mercato interno comporta uno spazio senza frontiere.</p>
    <p>Prosegue la frase del primo considerando.</p>
    <p>(2) La direttiva garantisce la certezza del diritto.</p>
    <p>HANNO ADOTTATO LA PRESENTE DIRETTIVA:</p>
    <p>Articolo 1</p>
    <p>Scopo della direttiva.</p>
    </div></body></html>"""
    articles, recitals, _ = el.parse_eurlex_document(numbered_html)
    assert [num for num, _ in articles] == ["1"]
    assert recitals == [
        "(1) Il mercato interno comporta uno spazio senza frontiere. Prosegue la frase del primo considerando.",
        "(2) La direttiva garantisce la certezza del diritto.",
    ]

    classic_html = """<html><body><div id="TexteOnly">
    <p>Considerando che occorre armonizzare le norme nazionali</p>
    <p>per evitare distorsioni;</p>
    <p>considerando che la cooperazione è necessaria;</p>
    <p>HA ADOTTATO LA PRESENTE DIRETTIVA:</p>
    <p>Articolo 1</p>
    <p>Disposizioni generali.</p>
    </div></body></html>"""
    articles2, recitals2, _ = el.parse_eurlex_document(classic_html)
    assert [num for num, _ in articles2] == ["1"]
    assert recitals2 == [
        "Considerando che occorre armonizzare le norme nazionali per evitare distorsioni;",
        "considerando che la cooperazione è necessaria;",
    ]


def test_acquire_act_falls_back_from_consolidated_repeal_stub_to_base_oj(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    client = el.EurlexClient(tmp_path)
    requested: list[str] = []

    def fake_fetch(celex: str) -> bytes:
        requested.append(celex)
        if celex == "02013R1306-20230101":
            return b"<html><body><p>Atto abrogato dal regolamento (UE) 2021/2116.</p></body></html>"
        if celex == "32013R1306":
            return LEGACY_HTML.encode("utf-8")
        raise el.NonTextualEurlexAct("missing")

    monkeypatch.setattr(client, "fetch_xhtml", fake_fetch)
    entry = {
        "celex": "32013R1306", "doc_type": "R", "year": 2013,
        "doc_date": "2013-12-17", "publication_date": "2013-12-20",
        "entry_into_force": "2013-12-20", "eli": None, "number": "1306",
        "title": "Regolamento (UE) n. 1306/2013",
        "consolidated_celex": "02013R1306-20230101", "consolidated_date": "2023-01-01",
        "target_celex": "02013R1306-20230101", "source_format": "V",
    }
    rec = client.acquire_act(entry)
    assert requested == ["02013R1306-20230101", "32013R1306"]
    assert rec["source_format"] == "O"
    assert rec["target_celex"] == "32013R1306"
    assert rec["consolidated_date"] is None
    assert rec["articles"] == 2
    assert rec["parser_version"] == el.PARSER_VERSION == 4


def test_sparql_queries_filter_future_consolidations_accept_plain_ltype_and_merge_recent_unbound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    q_year = el._sparql_year_query("R", 2026, 5000, 0, as_of="2026-12-28")
    assert 'VALUES ?ltype { "R" "R"^^xsd:string }' in q_year
    assert "OPTIONAL { ?expr cdm:expression_title ?title . }" in q_year
    assert 'FILTER(?cons_date <= "2026-12-28"^^xsd:date)' in q_year

    q_range = el._sparql_year_range_query("L", 2020, 2026, 5000, 0, as_of="2026-12-28")
    assert 'VALUES ?ltype { "L" "L"^^xsd:string }' in q_range
    assert "OPTIONAL { ?expr cdm:expression_title ?title . }" in q_range
    assert 'FILTER(?cons_date <= "2026-12-28"^^xsd:date)' in q_range

    client = el.EurlexClient(tmp_path)
    seen_queries: list[str] = []

    def fake_bindings(query: str) -> list[dict]:
        seen_queries.append(query)
        if "FILTER NOT EXISTS { ?work cdm:resource_legal_in-force" in query:
            return [
                {"celex": {"value": "32026R0001"}, "year": {"value": "2026"}},
                {"celex": {"value": "32026R0002"}, "year": {"value": "2026"}},
            ]
        return [{"celex": {"value": "32026R0001"}, "year": {"value": "2026"}}]

    monkeypatch.setattr(client, "_sparql_bindings", fake_bindings)
    entries = client.discover_year("R", 2026, as_of="2026-12-28")
    assert len(seen_queries) == 2
    assert [e["celex"] for e in entries] == ["32026R0001", "32026R0002"]
    assert entries[1]["title"] == "32026R0002"

    seen_queries.clear()
    grouped = client.discover_year_range("R", 2024, 2026, as_of="2026-12-28")
    assert len(seen_queries) == 2
    assert 'FILTER(?year >= "2025"^^xsd:gYear && ?year <= "2026"^^xsd:gYear)' in seen_queries[1]
    assert [e["celex"] for e in grouped[2026]] == ["32026R0001", "32026R0002"]


def test_treaties_type_discovery_work_uri_fetch_and_filename_sanitization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    assert el.TYPE_LABELS["T"] == "TRATTATO UE"
    assert el.DEFAULT_TYPES == ("R", "L")
    assert el._safe_celex("12016M/TXT") == "12016M/TXT"
    for bad in ("12016M/../TXT", "/12016M/TXT", "12016M/TXT/"):
        with pytest.raises(ValueError):
            el._safe_celex(bad)

    client = el.EurlexClient(tmp_path)
    sparql_queries: list[str] = []

    def fake_bindings(query: str) -> list[dict]:
        sparql_queries.append(query)
        return [
            {
                "celex": {"value": "12016M/TXT"},
                "work": {"value": "http://publications.europa.eu/resource/cellar/tue-work"},
                "title": {"value": "Versione consolidata del trattato sull'Unione europea"},
                "doc_date": {"value": "2016-06-07"},
            },
        ]

    monkeypatch.setattr(client, "_sparql_bindings", fake_bindings)
    assert client.discover_year("T", 2015) == []
    assert client.discover_year_range("T", 2014, 2015) == {2015: [], 2014: []}
    assert sparql_queries == []

    found = client.discover_year("T", 2016)
    assert len(sparql_queries) == 1
    assert '"12016M/TXT"^^xsd:string' in sparql_queries[0]
    assert '"12016E/TXT"^^xsd:string' in sparql_queries[0]
    assert '"12016P/TXT"^^xsd:string' in sparql_queries[0]
    assert found[0]["work_uri"] == "http://publications.europa.eu/resource/cellar/tue-work"

    fetched_urls: list[str] = []

    def fake_get(url, headers=None, timeout=None):
        fetched_urls.append(url)
        return _http_response(
            url, 200, ELI_XHTML.encode("utf-8"), headers={"Content-Type": "application/xhtml+xml"},
        )

    monkeypatch.setattr(client.session, "get", fake_get)
    rec = client.acquire_act(found[0])
    assert fetched_urls == ["http://publications.europa.eu/resource/cellar/tue-work"]
    assert rec["path"] == "xml/T/2016/12016M_TXT.xml"
    assert (tmp_path / rec["path"]).is_file()


def test_archive_marks_acts_missing_from_clean_discovery_as_repealed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entry_keep = _make_entry("R", year, 1)
    entry_gone = _make_entry("R", year, 2)
    entry_nt = _make_entry("R", year, 3)
    discovered = [entry_keep, entry_gone, entry_nt]

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: list(discovered))
    monkeypatch.setattr(
        el.EurlexClient,
        "confirm_repealed",
        lambda self, celexes, **kw: {c: f"{year}-06-30" for c in celexes},
    )

    def fake_fetch(self, celex: str) -> bytes:
        if celex == entry_nt["celex"]:
            raise el.NonTextualEurlexAct("pdf only")
        return ELI_XHTML.encode("utf-8")

    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fake_fetch)
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    first = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert first["downloaded_this_run"] == 2

    discovered[:] = [entry_keep]
    second = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert second["downloaded_this_run"] == 0
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        rows = dict(db.execute("SELECT celex, status FROM acts").fetchall())
        errors = dict(db.execute("SELECT celex, error FROM acts").fetchall())
        in_forces = dict(db.execute("SELECT celex, in_force FROM acts").fetchall())
        end_dates = dict(db.execute("SELECT celex, end_of_validity FROM acts").fetchall())
    assert rows == {
        entry_keep["celex"]: "complete",
        entry_gone["celex"]: "repealed",
        entry_nt["celex"]: "repealed",
    }
    assert errors[entry_gone["celex"]] == "no longer in force in CELLAR"
    assert errors[entry_nt["celex"]] == "no longer in force in CELLAR"
    assert in_forces[entry_gone["celex"]] == 0
    assert end_dates[entry_gone["celex"]] == f"{year}-06-30"


def test_partial_discovery_window_does_not_mark_in_force_act_repealed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = datetime.now(timezone.utc).year
    entry_keep = _make_entry("R", year, 1)
    entry_still_in_force = _make_entry("R", year, 2)
    entry_absent_transient = _make_entry("R", year, 3)
    entry_actually_repealed = _make_entry("R", year, 4)
    discovered = [entry_keep, entry_still_in_force, entry_absent_transient, entry_actually_repealed]

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: list(discovered))
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", lambda self, celex: ELI_XHTML.encode("utf-8"))
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024 ** 3))

    first = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert first["downloaded_this_run"] == 4

    # Simulate partial discovery window missing 3 acts:
    # - entry_still_in_force is confirmed in-force=1 in CELLAR
    # - entry_absent_transient is omitted by CELLAR (transient gap)
    # - entry_actually_repealed is confirmed in-force=0 with end_of_validity
    def fake_sparql_bindings(self, query: str) -> list[dict]:
        assert "VALUES ?celex" in query
        return [
            {
                "celex": {"value": entry_still_in_force["celex"]},
                "in_force": {"value": "1"},
                "end_of_validity": {"value": "9999-12-31"},
            },
            {
                "celex": {"value": entry_actually_repealed["celex"]},
                "in_force": {"value": "0"},
                "end_of_validity": {"value": f"{year}-05-01"},
            },
        ]

    monkeypatch.setattr(el.EurlexClient, "_sparql_bindings", fake_sparql_bindings)
    discovered[:] = [entry_keep]
    second = el.archive(tmp_path, since_year=year, until_year=year, doc_types=("R",))
    assert second["downloaded_this_run"] == 0
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        statuses = dict(db.execute("SELECT celex, status FROM acts").fetchall())
        end_dates = dict(db.execute("SELECT celex, end_of_validity FROM acts").fetchall())
    assert statuses == {
        entry_keep["celex"]: "complete",
        entry_still_in_force["celex"]: "complete",
        entry_absent_transient["celex"]: "complete",
        entry_actually_repealed["celex"]: "repealed",
    }
    assert end_dates[entry_actually_repealed["celex"]] == f"{year}-05-01"


def test_sqlite_migration_adds_phase2_columns_idempotently(tmp_path: Path):
    db_path = tmp_path / "archive.sqlite"
    with sqlite3.connect(db_path) as legacy_db:
        legacy_db.executescript("""
            CREATE TABLE windows (
                doc_type TEXT NOT NULL, year INTEGER NOT NULL, status TEXT NOT NULL,
                checked_at TEXT, error TEXT, PRIMARY KEY (doc_type, year)
            );
            CREATE TABLE acts (
                celex TEXT PRIMARY KEY, doc_type TEXT NOT NULL, year INTEGER NOT NULL,
                target_celex TEXT, consolidated_date TEXT, status TEXT NOT NULL DEFAULT 'pending',
                record TEXT, error TEXT
            );
            INSERT INTO acts VALUES ('32016R0679','R',2016,'32016R0679',NULL,'complete','{}',NULL);
        """)
    for _ in range(2):
        with el._database(tmp_path) as db:
            cols = {row["name"] for row in db.execute("PRAGMA table_info(acts)")}
            assert {"in_force", "end_of_validity", "sector", "base_celex", "ecli"} <= cols
            win_cols = {row["name"] for row in db.execute("PRAGMA table_info(windows)")}
            assert "include_repealed" in win_cols
            assert db.execute("SELECT celex FROM acts").fetchall()[0]["celex"] == "32016R0679"


def test_phase2_types_corrigenda_sector5_sector6_and_300_multiple_choice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    client = el.EurlexClient(tmp_path)

    # Check SPARQL builders for include_repealed, COR, PC, CJ
    q_rep = el._sparql_year_query("R", 2023, 5000, 0, as_of="2026-12-29", include_repealed=True)
    assert 'cdm:resource_legal_in-force "true"^^xsd:boolean' not in q_rep
    assert 'FILTER(!CONTAINS(STR(?celex), "R("))' in q_rep
    assert "cdm:resource_legal_date_end-of-validity" in q_rep

    q_cor = el._sparql_corrigenda_query(2024, 2024, 5000, 0)
    assert "resource-type/CORRIGENDUM" in q_cor
    assert "resource_legal_corrects_resource_legal" in q_cor

    q_s5 = el._sparql_sector5_query("PC", 2024, 2024, 5000, 0)
    assert 'VALUES ?sec { "5" "5"^^xsd:string }' in q_s5
    assert 'VALUES ?ltype { "PC" "PC"^^xsd:string }' in q_s5

    q_s6 = el._sparql_sector6_query("CJ", 2024, 2024, 5000, 0)
    assert 'VALUES ?sec { "6" "6"^^xsd:string }' in q_s6
    assert "cdm:case-law_ecli" in q_s6
    assert "cdm:case-law_interpretes_resource_legal" in q_s6

    # Binding parsing for COR and CJ
    cor_entry = el._parse_sparql_binding(
        {"celex": {"value": "32024R2770R(01)"}, "title": {"value": "Rettifica"}},
        "COR", 2024,
    )
    assert cor_entry["sector"] == "3"
    assert cor_entry["base_celex"] == "32024R2770"

    cj_entry = el._parse_sparql_binding(
        {
            "celex": {"value": "62024CJ0758"},
            "ecli": {"value": "ECLI:EU:C:2025:591"},
            "interpreted_celexes": {"value": "32013L0032,32011L0095"},
            "title": {"value": "Sentenza della Corte"},
        },
        "CJ", 2024,
    )
    assert cj_entry["sector"] == "6"
    assert cj_entry["ecli"] == "ECLI:EU:C:2025:591"
    assert cj_entry["interpreted_celexes"] == ["32013L0032", "32011L0095"]

    # HTTP 300 Multiple-Choice follows DOC_1 link
    choice_html = (
        '<html><head><title>300 Multiple-Choice Response</title></head><body>'
        '<a href="http://publications.europa.eu/resource/cellar/abc.01/DOC_1">DOC_1</a>'
        '<a href="http://publications.europa.eu/resource/cellar/abc.01/DOC_2">DOC_2</a>'
        "</body></html>"
    )
    requested_urls: list[str] = []

    def fake_get(url, headers=None, timeout=None):
        requested_urls.append(url)
        if len(requested_urls) == 1:
            return _http_response(
                url, 300, choice_html.encode("utf-8"),
                headers={"Content-Type": "application/xhtml+xml"},
            )
        return _http_response(
            url, 200, b"<html><body><p>Sentenza della Corte.</p><p>Articolo 36</p><p>Dispositivo.</p></body></html>",
            headers={"Content-Type": "text/html"},
        )

    monkeypatch.setattr(client.session, "get", fake_get)
    rec = client.acquire_act(cj_entry)
    assert requested_urls == [
        "https://publications.europa.eu/resource/celex/62024CJ0758",
        "http://publications.europa.eu/resource/cellar/abc.01/DOC_1",
    ]
    assert rec["ecli"] == "ECLI:EU:C:2025:591"
    assert rec["interpreted_celexes"] == ["32013L0032", "32011L0095"]
    # CJEU judgment does not lose text before quoted "Articolo 36"
    xml_text = (tmp_path / rec["path"]).read_text(encoding="utf-8")
    assert "Sentenza della Corte." in xml_text
    assert "Dispositivo." in xml_text
    assert "ECLI:EU:C:2025:591" in xml_text


def test_legacy_recitals_ignore_prose_ha_adottato_and_strip_table_pipes():
    html = """<html><body>
    <p>considerando quanto segue:</p>
    <table>
      <tr><td>(1)</td><td>Il 21 aprile 2009 la Commissione ha adottato una relazione sull'applicazione.</td></tr>
      <tr><td>(2)</td><td>Occorre garantire la certezza del diritto.</td></tr>
    </table>
    <p>HANNO ADOTTATO IL PRESENTE REGOLAMENTO:</p>
    <p class="title-article-norm">Articolo 1</p>
    <p class="norm">Oggetto del regolamento.</p>
    </body></html>"""
    articles, recitals, _ = el.parse_eurlex_document(html)
    assert [num for num, _ in articles] == ["1"]
    assert recitals == [
        "(1) Il 21 aprile 2009 la Commissione ha adottato una relazione sull'applicazione.",
        "(2) Occorre garantire la certezza del diritto.",
    ]


def test_oj_ti_art_and_doc_ti_separate_treaty_articles_from_correspondence_tables():
    treaty_html = """<html><body>
    <p class="doc-ti">TRATTATO SULL'UNIONE EUROPEA</p>
    <p class="ti-art">Articolo 1</p>
    <p class="normal">Con il presente trattato le parti istituiscono l'Unione.</p>
    <p class="doc-ti">PROTOCOLLO (N. 1)</p>
    <p class="ti-art">Articolo 1</p>
    <p class="normal">I documenti sono trasmessi ai parlamenti nazionali.</p>
    <p class="doc-ti">ALLEGATO AL PROTOCOLLO</p>
    <p class="normal">Disposizione allegata al protocollo.</p>
    <p class="doc-ti">DICHIARAZIONI</p>
    <p class="doc-ti">ALLEGATE ALL'ATTO FINALE</p>
    <p class="normal">Dichiarazione sulla Carta.</p>
    <p class="doc-ti">TAVOLE DI CORRISPONDENZA (*1)</p>
    <table><tr><td>Articolo 1</td><td>Articolo 1</td></tr><tr><td>Articolo 2</td><td>Articolo 3</td></tr></table>
    </body></html>"""
    articles, _, annexes = el.parse_eurlex_document(treaty_html)
    assert [num for num, _ in articles] == ["1", "1"]
    assert "PROTOCOLLO" not in articles[0][1]
    assert [anx_id for anx_id, _ in annexes] == [
        "unico", "DICHIARAZIONI", "TAVOLE DI CORRISPONDENZA",
    ]
    assert "Dichiarazione sulla Carta." in annexes[1][1]
    assert "Articolo 2" in annexes[2][1]


def test_isolated_500_progress_cooldown_and_recheck(tmp_path, monkeypatch):
    attempted = []

    def discover(self, dt, year):
        return [_make_entry(dt, year, n) for n in range(1, 6 if year == 2019 else 2)]

    def fetch(self, celex):
        attempted.append(celex)
        if celex.startswith("32019") and int(celex[-1]) % 2:
            response = requests.Response()
            response.status_code = 500
            response.raise_for_status()
        return ELI_XHTML.encode()

    monkeypatch.setattr(el.EurlexClient, "discover_year", discover)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fetch)
    options = dict(since_year=2018, until_year=2019, doc_types=("R",), workers=1)
    summary = el.archive(tmp_path, **options)
    assert not summary["bounded_or_interrupted"]
    assert "32018R0001" in attempted
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute("SELECT COUNT(*) FROM acts WHERE status='failed'").fetchone()[0] == 3
        assert db.execute("SELECT DISTINCT status FROM windows").fetchall() == [("complete",)]
        db.execute("UPDATE windows SET status='partial' WHERE year=2019")
    attempted.clear()
    assert not el.archive(tmp_path, **options)["bounded_or_interrupted"]
    assert not attempted
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        db.execute("UPDATE acts SET retry_at='2000-01-01' WHERE celex='32019R0001'")
    el.archive(tmp_path, **options)
    assert attempted == ["32019R0001"]
    attempted.clear()
    el.archive(tmp_path, verify=True, **options)
    assert len(attempted) == 3


def test_500_outage_across_years_retries_without_cooldown(tmp_path, monkeypatch):
    def fetch(self, celex):
        response = requests.Response()
        response.status_code = 500
        response.raise_for_status()

    monkeypatch.setattr(el.EurlexClient, "discover_year", lambda self, dt, y: [_make_entry(dt, y, 1)])
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", fetch)
    for _ in range(2):
        result = el.archive(tmp_path, since_year=2016, until_year=2019, doc_types=("R",), workers=1)
        assert result["bounded_or_interrupted"]
        with sqlite3.connect(tmp_path / "archive.sqlite") as db:
            assert db.execute("SELECT COUNT(*) FROM acts WHERE retry_at IS NULL").fetchone()[0] == 3
            assert db.execute("SELECT status FROM windows WHERE year=2016").fetchone()[0] == "queued"


def test_archive_requeues_in_force_only_windows_without_reprocessing_treaties(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    year = 2000
    celex = "32000R0001"
    entry = {
        "celex": celex, "target_celex": celex, "doc_type": "R", "year": year,
        "title": "Regolamento", "source_format": "O",
    }
    calls = []

    def discover(self, doc_type, year, *, as_of=None, include_repealed=False):
        calls.append((doc_type, include_repealed))
        if doc_type == "T":
            return []
        return [{**entry, "in_force": 0 if include_repealed else None}]

    monkeypatch.setattr(el.EurlexClient, "discover_year", discover)
    monkeypatch.setattr(el.EurlexClient, "fetch_xhtml", lambda self, celex: ELI_XHTML.encode())
    monkeypatch.setattr(el.shutil, "disk_usage", lambda _: SimpleNamespace(free=50 * 1024**3))
    options = dict(since_year=year, until_year=year, doc_types=("R", "T"))
    el.archive(tmp_path, **options)
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        db.execute("UPDATE acts SET sector=NULL, record=json_remove(record, '$.sector')")
    calls.clear()

    result = el.archive(tmp_path, include_repealed=True, **options)
    assert calls == [("R", True)]
    assert result["downloaded_this_run"] == 0
    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        assert db.execute(
            "SELECT sector, in_force, json_extract(record, '$.sector'), json_extract(record, '$.in_force') "
            "FROM acts WHERE celex=?", (celex,),
        ).fetchone() == ("3", 0, "3", 0)
        assert dict(db.execute("SELECT doc_type, include_repealed FROM windows")) == {"R": 1, "T": 0}

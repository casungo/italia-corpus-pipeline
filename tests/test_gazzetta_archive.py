import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from italia_corpus import gazzetta_archive as ga
from italia_corpus.gazzetta import Collector

pytest.importorskip("fcntl", reason="the historical archive requires POSIX file locking")


def test_form_lists_only_explicitly_available_years():
    form = ga.SearchForm('''<form id="ricercaBean" action="/do/ricerca/pdf/ruan/?resetSearch=true">
        <select name="unrelated"><option value="1999"></select>
        <select name="annoPubblicazione"><option value=""><option value="1861"><option value="2022"></select>''')
    assert form.years == [1861, 2022]
    assert form.action.startswith("https://www.gazzettaufficiale.it/do/")


def test_fascicle_identity_keeps_supplements_signed_copies_and_ruan_editions():
    html = ''.join(f'<a href="{u}">Scarica</a>' for u in [
        '/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta=18610101&tipoSupplemento=GU&estensione=pdf',
        '/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta=18610101&tipoSupplemento=SO&estensione=pdf',
        '/do/ruan/downloadPdf?8896&anno=1861&volume=1&edizione=V&estensione=pdf',
        '/do/ruan/downloadPdf?8895&anno=1861&volume=1&edizione=S&estensione=pdf',
        '/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta=18610101&tipoSupplemento=GU&estensione=pdf.p7m',
    ])
    links = ga.result_links(html, "pdf", 1861)
    assert len(links) == 4 and set(links.values()) == {"pdf"}
    with pytest.raises(ValueError, match="another year"):
        ga.result_links(html, "pdf", 1862)
    with pytest.raises(ValueError, match="coverage not advanced"):
        ga.result_links('<html>site maintenance</html>', 'pdf', 1861)
    assert not ga.result_links('La ricerca effettuata non ha prodotto risultati', 'pdf', 1861)


def test_pagination_is_not_mistaken_for_complete_results():
    with pytest.raises(ValueError, match="pagination"):
        ga.result_links('<a href="/next">pagina successiva</a>', 'text', 2026)


def test_rss_upgrades_official_http_links_and_preserves_series(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    monkeypatch.setattr(c, 'get', lambda url, **kw: b'''<rss><channel>
        <link>http://www.gazzettaufficiale.it/eli/gu/2026/10/22/246/SG/html</link>
        <item><link>http://www.gazzettaufficiale.it/eli/id/2026/10/22/26G00214/SG</link></item>
        </channel></rss>''')
    result = ga.rss_updates(c)
    assert set(result) == set(ga.SERIES)
    assert result['sg']['acts'][0].startswith('https://')
    with pytest.raises(ValueError):
        ga.canonical_url('http://evil.test/a')


def test_archive_discovers_the_four_normative_text_catalogs_by_default(tmp_path, monkeypatch):
    seed_paths = (
        "/ricerca/atto/serie_generale/originario?normativi=true",
        "/ricerca/testuale/serie_generale",
        "/ricerca/testuale/corte_costituzionale",
        "/ricerca/testuale/unione_europea",
        "/ricerca/testuale/regioni",
        "/ricerca/testuale/concorsi",
        "/ricerca/pdf/serie_generale/3/0/0",
    )
    expected_ids = (
        "testuale-serie_generale",
        "testuale-corte_costituzionale",
        "testuale-regioni",
        "atto-serie_generale-originario",
    )
    default_seeds = {ga.BASE + seed_paths[i] for i in (0, 1, 2, 4)}
    year = datetime.now(timezone.utc).year
    requested = []

    def get(self, url, **kwargs):
        requested.append(url)
        if url in {"/homePostLogin", "/homeArchivi"}:
            return "".join(f'<a href="{seed}">catalogo</a>' for seed in seed_paths).encode()
        if url.startswith(ga.BASE + "/rss/"):
            return b"<rss><channel><link>/eli/gu/2026/10/22/246/SG/html</link></channel></rss>"
        if url.removeprefix(ga.BASE) not in seed_paths:
            pytest.fail(f"unexpected GET {url}")
        return (f'<form id="ricercaBean" action="/do/search"><select name="annoPubblicazione">'
                f'<option value="{year}"></select></form>').encode()

    monkeypatch.setattr(Collector, "get", get)
    monkeypatch.setattr(Collector, "request", lambda *a, **kw: b"La ricerca non ha prodotto risultati: nessun risultato")
    monkeypatch.setattr(ga, "normative_links", lambda *a: {})
    result = ga.archive(tmp_path, since_year=year)
    assert ga.NORMATIVE_TEXT_SOURCES == expected_ids
    assert result["requested"]["kinds"] == ["text"]
    assert result["requested"]["sources"] == list(expected_ids)
    assert result["requested"]["source_since_years"] == dict.fromkeys(expected_ids, year)
    assert result["requested_source_years"] == 4
    assert requested[:2] == ["/homePostLogin", "/homeArchivi"]
    assert set(requested[2:6]) == default_seeds
    assert requested[6:] == [ga.BASE + f"/rss/{code}" for code in ("SG", "S1", "S3")]

    requested.clear()
    ga.archive(tmp_path, since_year=year, source_filter=("testuale-concorsi",))
    assert requested == ["/homePostLogin", "/homeArchivi", ga.BASE + seed_paths[5], ga.BASE + "/rss/S4"]

    requested.clear()
    ga.archive(tmp_path, since_year=year - 1, until_year=year - 1)
    assert set(requested[2:]) == default_seeds

    requested.clear()
    all_sources = ga.discover_sources(Collector(tmp_path))
    assert len(all_sources) == len(seed_paths)
    assert set(requested[2:]) == {ga.BASE + seed for seed in seed_paths}


def test_default_normative_profile_applies_per_source_since_years_and_records_status(tmp_path, monkeypatch):
    sources = [
        {"id": "testuale-serie_generale", "kind": "text", "series": "sg", "mode": "issues",
         "url": ga.BASE + "/ricerca/testuale/serie_generale", "action": ga.BASE + "/do/sg",
         "years": [1985, 1986, 2001]},
        {"id": "testuale-corte_costituzionale", "kind": "text", "series": "s1", "mode": "issues",
         "url": ga.BASE + "/ricerca/testuale/corte_costituzionale", "action": ga.BASE + "/do/s1",
         "years": [1955, 1956, 2001]},
        {"id": "testuale-regioni", "kind": "text", "series": "s3", "mode": "issues",
         "url": ga.BASE + "/ricerca/testuale/regioni", "action": ga.BASE + "/do/s3",
         "years": [1987, 1988, 2001]},
        {"id": "atto-serie_generale-originario", "kind": "text", "series": "sg", "mode": "acts",
         "url": ga.BASE + "/ricerca/atto/serie_generale/originario?normativi=true", "action": ga.BASE + "/do/atto",
         "years": [1861, 1955, 2001]},
    ]
    discovered: list[tuple[str, int]] = []
    monkeypatch.setattr(ga, "discover_sources", lambda c, **kw: sources)
    monkeypatch.setattr(ga, "rss_updates", lambda c, **kw: {})
    monkeypatch.setattr(
        ga, "_discover_window",
        lambda collector, source, year, current_year, deadline_monotonic=None: (
            discovered.append((source["id"], year)) or {}
        ),
    )

    result = ga.archive(tmp_path, until_year=2001, text_workers=1)
    expected_since = {
        "testuale-serie_generale": 1986,
        "testuale-corte_costituzionale": 1956,
        "testuale-regioni": 1988,
        "atto-serie_generale-originario": 1861,
    }
    assert ga.NORMATIVE_SOURCE_SINCE_YEARS == expected_since
    assert result["requested"]["since_year"] == 2000
    assert result["requested"]["source_since_years"] == expected_since
    status = json.loads((tmp_path / "archive-status.json").read_text())
    assert status["requested"]["source_since_years"] == expected_since
    assert sorted(discovered) == sorted([
        ("testuale-serie_generale", 1986),
        ("testuale-serie_generale", 2001),
        ("testuale-corte_costituzionale", 1956),
        ("testuale-corte_costituzionale", 2001),
        ("testuale-regioni", 1988),
        ("testuale-regioni", 2001),
        ("atto-serie_generale-originario", 1861),
        ("atto-serie_generale-originario", 1955),
        ("atto-serie_generale-originario", 2001),
    ])

    # Explicit source_since_years overrides selected sources and falls back to since_year.
    discovered.clear()
    override = ga.archive(
        tmp_path / "override",
        since_year=2001,
        until_year=2001,
        source_since_years={"testuale-regioni": 1988},
        text_workers=1,
    )
    assert override["requested"]["source_since_years"] == {
        "testuale-serie_generale": 2001,
        "testuale-corte_costituzionale": 2001,
        "testuale-regioni": 1988,
        "atto-serie_generale-originario": 2001,
    }
    assert ("testuale-regioni", 1988) in discovered
    assert ("testuale-corte_costituzionale", 1956) not in discovered

    with pytest.raises(ValueError, match="invalid source_since_years"):
        ga.archive(tmp_path / "bad", source_since_years={"testuale-regioni": 1860})
    with pytest.raises(ValueError, match="invalid source_since_years"):
        ga.archive(tmp_path / "bad2", source_since_years={"": 2000})
    with pytest.raises(ValueError, match="invalid source_since_years"):
        ga.archive(tmp_path / "bad3", source_since_years={"testuale-regioni": True})  # type: ignore[dict-item]


def test_http_200_rejection_is_never_cached(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    class Response:
        is_redirect = False
        content = b'<html><title>Request Rejected</title></html>'
        def raise_for_status(self):
            pass
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: Response())
    with pytest.raises(ValueError, match='HTTP 200 error page'):
        c.get('/rss')
    assert not list(c.cache.iterdir())


@pytest.mark.parametrize("error", ["truncated", "1 GiB"])
def test_streamed_download_rejects_invalid_size_without_publishing_partial(tmp_path, monkeypatch, error):
    class OversizedBlock(bytes):
        def __len__(self):
            return 1024**3 + 1

    c = Collector(tmp_path)
    class Response:
        is_redirect = False
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def raise_for_status(self):
            pass
        def iter_content(self, size):
            yield OversizedBlock(b'%PDF-1.7') if error == '1 GiB' else b'%PDF-1.7\ntruncated'
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: Response())
    with pytest.raises(ValueError, match=error):
        ga.download_publication(c, ga.BASE+'/do/gazzetta/downloadPdf?a=1', 'pdf')
    assert not list((tmp_path/'publications').iterdir())


def test_signed_download_is_rejected_before_any_request(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: pytest.fail('signed download attempted'))
    with pytest.raises(ValueError, match='unsigned PDF'):
        ga.download_publication(c, ga.BASE+'/do/gazzetta/downloadPdf?estensione=pdf.p7m', 'pdf')


def test_old_pending_signed_copies_do_not_block_or_trigger_downloads(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    db = ga._database(tmp_path)
    signed = ga.BASE+'/do/gazzetta/downloadPdf?estensione=pdf.p7m'
    db.execute("INSERT INTO publications(url,kind) VALUES (?,'p7m')", (signed,))
    db.execute('INSERT INTO window_items VALUES (?,?,?)', ('pdf-test', year, signed))
    db.commit()
    db.close()
    result = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert sorted(calls) == sorted(urls) and result['windows'][0]['status'] == 'complete'
    db = sqlite3.connect(tmp_path/'archive.sqlite')
    assert db.execute('SELECT status FROM publications WHERE url=?', (signed,)).fetchone()[0] == 'excluded'
    db.close()


def setup_archive(tmp_path, monkeypatch, year):
    monkeypatch.setattr(ga.shutil, 'disk_usage', lambda p: SimpleNamespace(free=100 * 1024**3))
    source = {'id': 'pdf-test', 'kind': 'pdf', 'series': 'sg', 'years': [year], 'action': ga.BASE+'/search'}
    urls = [ga.BASE+f'/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={year}010{i}&estensione=pdf' for i in [1, 2]]
    monkeypatch.setattr(ga, 'discover_sources', lambda c, **kwargs: [source])
    monkeypatch.setattr(ga, 'rss_updates', lambda c, **kwargs: {})
    monkeypatch.setattr(Collector, 'request', lambda *a, **kw: ''.join(f'<a href="{u}">PDF</a>' for u in urls).encode())
    calls = []
    def download(c, url, kind, **kwargs):
        calls.append(url)
        path = tmp_path / ('one.pdf' if url == urls[0] else 'two.pdf')
        path.write_bytes(b'%PDF-1.7\n%%EOF')
        return {'path': path.name, 'bytes': path.stat().st_size, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
    monkeypatch.setattr(ga, 'download_publication', download)
    return calls, urls


def test_bounded_run_resumes_without_downloading_saved_assets(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year - 1
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    first = ga.archive(tmp_path, since_year=year, kinds=("pdf",), max_downloads=1)
    assert first['bounded_or_interrupted'] and calls == [urls[0]]
    assert first['windows'][0]['status'] == 'pending'
    second = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert sorted(calls) == sorted(urls) and second['windows'][0]['status'] == 'complete'
    monkeypatch.setattr(Collector, 'request', lambda *a, **kw: pytest.fail('historical year should stay cached'))
    assert ga.archive(tmp_path, since_year=year, kinds=("pdf",))['downloaded_this_run'] == 0


def test_current_year_rechecks_catalogue_but_reuses_downloads(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert ga.archive(tmp_path, since_year=year, kinds=("pdf",))['downloaded_this_run'] == 0
    assert sorted(calls) == sorted(urls)


def test_explicit_verification_repairs_a_damaged_historical_asset(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year - 1
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    (tmp_path/'one.pdf').write_bytes(b'damaged')
    ga.archive(tmp_path, since_year=year, kinds=("pdf",), verify=True)
    assert sorted(calls) == sorted(urls + [urls[0]])


def test_failure_leaves_window_partial_and_retryable(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    setup_archive(tmp_path, monkeypatch, year)
    def fail(*args, **kwargs):
        raise ValueError('HTTP 200 request rejected')
    monkeypatch.setattr(ga, 'download_publication', fail)
    result = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert result['bounded_or_interrupted'] and result['windows'][0]['status'] == 'partial'
    db = sqlite3.connect(tmp_path/'archive.sqlite')
    assert db.execute("select count(*) from publications where status='failed'").fetchone()[0] == 2
    db.close()


def http_response(url, status=200, body=b"", location=None):
    response = requests.Response()
    response.url = url
    response.status_code = status
    response._content = body
    response._content_consumed = True
    if location:
        response.headers["Location"] = location
    return response


def setup_http_archive(monkeypatch, kind, source_id, years):
    source = {"id": source_id, "kind": kind, "series": "s4", "years": years,
              "action": ga.BASE + "/search"}
    monkeypatch.setattr(ga, "discover_sources", lambda c, **kwargs: [source])
    monkeypatch.setattr(ga, "rss_updates", lambda c, **kwargs: {})
    monkeypatch.setattr(ga.shutil, "disk_usage", lambda p: SimpleNamespace(free=100 * 1024**3))
    monkeypatch.setattr(ga.time, "sleep", lambda delay: None)
    monkeypatch.setattr(ga.PDFRequestPacer, "wait", lambda self: None)
    return source


def test_missing_pdfs_do_not_stop_their_window_or_later_years(tmp_path, monkeypatch):
    setup_http_archive(monkeypatch, "pdf", "pdf-concorsi-3-0-0", [2006, 2007])
    redirects = {
        "20070601": "http://www.gazzettaufficiale.it/gazzetta/pdf/notFound",
        "20070602": "/gazzetta/pdf/notFound",
        "20070603": ga.BASE + "/gazzetta/pdf/notFound",
    }
    dates = {2007: [*redirects, "20070604"], 2006: ["20060601"]}

    def get(session, url, **kwargs):
        assert "/downloadPdf?" in url
        published = parse_qs(urlparse(url).query)["dataPubblicazioneGazzetta"][0]
        if published in redirects:
            return http_response(url, 302, location=redirects[published])
        return http_response(url, body=b"%PDF-1.7\n%%EOF")

    def post(session, url, *, data, **kwargs):
        links = "".join(
            f'<a href="/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={day}&estensione=pdf">PDF</a>'
            for day in dates[int(data["annoPubblicazione"])]
        )
        return http_response(url, body=links.encode())

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(requests.Session, "post", post)
    result = ga.archive(tmp_path, since_year=2006, until_year=2007, kinds=("pdf",), pdf_workers=1)
    assert not result["bounded_or_interrupted"]
    assert result["downloaded_this_run"] == 2
    status = json.loads((tmp_path / "archive-status.json").read_text())
    assert {row["status"]: row["count"] for row in status["publications"]} == {
        "complete": 2, "missing": 3,
    }
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        assert db.execute("SELECT year,status FROM windows ORDER BY year").fetchall() == [
            (2006, "complete"), (2007, "partial"),
        ]
        missing = db.execute(
            "SELECT path,sha256,bytes,error FROM publications WHERE status='missing' ORDER BY url"
        ).fetchall()
    assert len(missing) == 3
    for (path, sha256, size, error), redirect in zip(missing, redirects.values(), strict=True):
        assert (path, sha256, size) == (None, None, None)
        assert redirect in error


@pytest.mark.parametrize("mode", ["issues", "acts"])
def test_act_400s_stay_missing_and_later_windows_are_acquired(tmp_path, monkeypatch, mode):
    source = setup_http_archive(monkeypatch, "text", "testuale-concorsi-3-0-0", [2025, 2026])
    source["mode"] = mode
    issue = "/gazzetta/concorsi/caricaDettaglio?dataPubblicazioneGazzetta={year}-04-03&numeroGazzetta=26"
    act = "/atto/concorsi/caricaDettaglioAtto/originario?codice={code}"
    missing_codes = ["26E01833", "26E01834", "26E01835"]
    codes = {2026: [*missing_codes, "26E01836"], 2025: ["25E01836"]}

    def links(year):
        return "".join(f'<a href="{act.format(code=code)}">Atto</a>' for code in codes[year]).encode()

    def get(session, url, **kwargs):
        if "/gazzetta/concorsi/" in url:
            return http_response(url, body=links(2026 if "2026-04-03" in url else 2025))
        if "/caricaArticoloDefault" in url:
            return http_response(url, body=b"<pre>Testo dell'atto</pre>")
        code = url.rsplit("=", 1)[-1]
        if code in missing_codes:
            return http_response(url, 400, b"Bad Request")
        return http_response(url, body=(
            f'<meta property="eli:id_local" content="{code}">'
            f'<meta property="eli:date_publication" content="20{code[:2]}-04-03">'
            '<iframe src="/caricaArticoloDefault"></iframe>'
        ).encode())

    def post(session, url, *, data, **kwargs):
        link = issue.format(year=data["annoPubblicazione"])
        return http_response(url, body=f'<a href="{link}">Fascicolo</a>'.encode())

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(ga, "normative_links", lambda c, s, year: {
        ga.BASE + act.format(code=code): "act" for code in codes[year]
    })
    result = ga.archive(tmp_path, since_year=2025, until_year=2026, source_filter=(source['id'],))
    assert not result["bounded_or_interrupted"]
    assert {row["status"]: row["count"] for row in result["acts"]} == {
        "complete": 2, "missing": 3,
    }
    expected = {"complete": 1, "partial": 1} if mode == "issues" else {"complete": 2, "missing": 3}
    assert {row["status"]: row["count"] for row in result["publications"]} == expected
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        assert db.execute("SELECT year,status FROM windows ORDER BY year").fetchall() == [
            (2025, "complete"), (2026, "partial"),
        ]
        for code in missing_codes:
            error, record = db.execute(
                "SELECT error,record FROM acts WHERE url=? AND status='missing'",
                (ga.BASE + act.format(code=code),),
            ).fetchone()
            assert code in error and "HTTP 400" in error and record is None


@pytest.mark.parametrize("redirect", [
    "https://example.test/gazzetta/pdf/notFound",
    "http://www.gazzettaufficiale.it.example.test/gazzetta/pdf/notFound",
    "http://www.gazzettaufficiale.it/gazzetta/pdf/another-path",
])
def test_missing_pdf_exception_does_not_allow_other_redirects(tmp_path, monkeypatch, redirect):
    collector = Collector(tmp_path)
    url = ga.BASE + "/do/gazzetta/downloadPdf"
    monkeypatch.setattr(collector.session, "get", lambda requested, **kw: (
        http_response(url, 302, location=redirect) if requested == url else
        pytest.fail(f"unexpected request to {requested}")
    ))
    with pytest.raises(ValueError, match="non-official Gazzetta URL"):
        ga.download_publication(collector, url, "pdf")


@pytest.mark.parametrize("failure", ["503", "429", "connection", "foreign", "block-200", "block-400"])
def test_act_upstream_errors_stop_before_later_windows(tmp_path, monkeypatch, failure):
    source = setup_http_archive(monkeypatch, "text", "atti", [2025, 2026])
    source["mode"] = "acts"
    searched = []
    url = ga.BASE + "/atto/concorsi/caricaDettaglioAtto/originario?codice=26E01833"

    def search(collector, source, year):
        searched.append(year)
        return {url: "act"}

    def get(session, requested, **kwargs):
        assert requested == url
        if failure == "foreign":
            return http_response(url, 302, location="https://example.test/atto")
        if failure == "connection":
            raise requests.ConnectionError("connection refused")
        if failure.startswith("block-"):
            return http_response(url, int(failure[-3:]), b"<title>Access Denied</title>")
        return http_response(url, int(failure))

    monkeypatch.setattr(ga, "normative_links", search)
    monkeypatch.setattr(requests.Session, "get", get)
    result = ga.archive(tmp_path, since_year=2025, until_year=2026, source_filter=(source['id'],))
    assert result["bounded_or_interrupted"]
    assert searched == [2026]
    assert result["acts"] == [{"status": "failed", "count": 1}]
    assert result["publications"][0]["status"] == "failed"


@pytest.mark.parametrize("layout", ["pdf", "permalink", "waf", "503", "429", "unknown", "maintenance"])
def test_graphical_issues_do_not_block_older_windows_but_upstream_errors_do(tmp_path, monkeypatch, layout):
    source_id = "testuale-unione_europea"
    setup_http_archive(monkeypatch, "text", source_id, [2006, 2007])["series"] = "s2"
    searched = []
    act = "/atto/unione_europea/caricaDettaglioAtto/originario?codice=06A00001"
    issue = "/gazzetta/unione_europea/caricaDettaglio?dataPubblicazioneGazzetta={year}-01-01&numeroGazzetta={number}"
    pdf_link = '<a href="/do/gazzetta/unione_europea/3/pdfPaginato?numPagina=8">titolo</a>'

    def post(session, url, *, data, **kwargs):
        year = int(data["annoPubblicazione"])
        searched.append(year)
        links = [issue.format(year=year, number=n) for n in range(1, 4 if year == 2007 else 2)]
        return http_response(url, body="".join(f'<a href="{link}">fascicolo</a>' for link in links).encode())

    def get(session, url, **kwargs):
        if "/gazzetta/unione_europea/caricaDettaglio" in url:
            if "2006-01-01" in url:
                return http_response(url, body=f'<a href="{act}">atto</a>'.encode())
            if layout in {"503", "429"}:
                return http_response(url, int(layout))
            if layout == "permalink":
                query = urlparse(url).query
                html = f'<a href="/gu/vediPermalink?{query}&tipoSerie=unione_europea">Permalink</a>'
            elif layout == "pdf":
                html = pdf_link
            elif layout == "waf":
                html = "<title>Request Rejected</title>" + pdf_link
            elif layout == "maintenance":
                html = "<h1>Sito in manutenzione</h1>" + pdf_link
            else:
                html = '<a href="/caricaHtml?nomeTiles=formatoGraficoPdf">Formato Grafico PDF</a>'
            return http_response(url, body=html.encode())
        if url == ga.BASE + act:
            return http_response(url, body=b'<meta property="eli:id_local" content="06A00001">'
                                 b'<meta property="eli:date_publication" content="2006-01-01">'
                                 b'<iframe src="/caricaArticoloDefault"></iframe>')
        if url == ga.BASE + "/caricaArticoloDefault":
            return http_response(url, body=b"<pre>Testo ufficiale</pre>")
        pytest.fail(f"unexpected GET {url}")

    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(requests.Session, "get", get)
    result = ga.archive(tmp_path, since_year=2006, until_year=2007, source_filter=(source_id,))
    counts = {row["status"]: row["count"] for row in result["publications"]}
    if layout in {"pdf", "permalink"}:
        assert searched == [2007, 2006]
        assert not result["bounded_or_interrupted"]
        assert counts == {"complete": 1, "non_textual": 3}
        assert {row["status"]: row["non_textual"] for row in result["windows"]} == {
            "complete": 0, "non_textual": 3,
        }
        with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
            reasons = db.execute("SELECT url,error FROM publications WHERE status='non_textual'").fetchall()
            assert all(url in reason and "no article text links" in reason for url, reason in reasons)
        searched.clear()
        ga.archive(tmp_path, since_year=2006, until_year=2007, source_filter=(source_id,))
        assert searched == []
    else:
        assert searched == [2007]
        assert result["bounded_or_interrupted"]
        assert counts == {"failed": 3}


def test_loading_placeholder_normative_acts_mark_non_textual_and_do_not_block_older_years(
    tmp_path, monkeypatch,
):
    source = setup_http_archive(monkeypatch, "text", "atto-serie_generale-originario", [1939, 1940])
    source["mode"] = "acts"
    stub_act = (
        "/atto/serie_generale/caricaDettaglioAtto/originario"
        "?atto.codiceRedazionale=039U2245&atto.dataPubblicazioneGazzetta=1940-06-15"
    )
    good_act = (
        "/atto/serie_generale/caricaDettaglioAtto/originario"
        "?atto.codiceRedazionale=039U0001&atto.dataPubblicazioneGazzetta=1939-01-10"
    )
    searched = []

    def search(_collector, _source, year, **kwargs):
        searched.append(year)
        return {ga.BASE + (stub_act if year == 1940 else good_act): "act"}

    def post(session, url, *, data=None, **kwargs):
        return http_response(url, body=b"<html><body>non disponibile</body></html>")

    def get(session, url, **kwargs):
        if "039U2245" in url:
            return http_response(
                url,
                body=b'<div id="elenco_hp"><h2>Gazzetta in fase di caricamento</h2></div>',
            )
        if "039U0001" in url:
            return http_response(
                url,
                body=(
                    b'<meta property="eli:id_local" content="039U0001">'
                    b'<meta property="eli:date_publication" content="1939-01-10">'
                    b'<iframe src="/caricaArticoloDefault"></iframe>'
                ),
            )
        if url == ga.BASE + "/caricaArticoloDefault":
            return http_response(url, body=b"<pre>Art. 1\nTesto del regio decreto.</pre>")
        pytest.fail(f"unexpected GET {url}")

    monkeypatch.setattr(ga, "normative_links", search)
    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(requests.Session, "get", get)

    result = ga.archive(tmp_path, since_year=1939, until_year=1940, source_filter=(source["id"],))
    assert not result["bounded_or_interrupted"]
    assert searched == [1940, 1939]
    assert {row["status"]: row["count"] for row in result["publications"]} == {
        "complete": 1, "non_textual": 1,
    }
    assert {row["status"]: row["count"] for row in result["acts"]} == {
        "complete": 1, "non_textual": 1,
    }
    searched.clear()
    ga.archive(tmp_path, since_year=1939, until_year=1940, source_filter=(source["id"],))
    assert searched == []


def test_database_migrates_and_backfills_indexed_act_columns(tmp_path):
    record = {"urn": "urn:gu:sg:2025-01-02;25A00001", "series": "sg", "articles": 4,
              "path": "act.xml", "resources": [{"url": "https://example.test"}]}
    url = ga.BASE + "/atto/serie_generale/caricaDettaglioAtto/originario?id=25A00001"
    source = "atto-serie_generale-originario"
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db, db:
        db.executescript("""
            CREATE TABLE acts (url TEXT PRIMARY KEY, status TEXT NOT NULL, record TEXT, error TEXT);
            CREATE TABLE window_items (source TEXT NOT NULL, year INTEGER NOT NULL, url TEXT NOT NULL,
                PRIMARY KEY(source,year,url));
            CREATE TABLE publications (url TEXT PRIMARY KEY, kind TEXT NOT NULL,
                status TEXT NOT NULL, path TEXT, sha256 TEXT, bytes INTEGER, metadata TEXT, error TEXT);
        """)
        db.execute("INSERT INTO acts VALUES (?,'complete',?,NULL)", (url, json.dumps(record)))
        db.execute("INSERT INTO acts VALUES ('unavailable','missing',NULL,'HTTP 400')")
        db.execute("INSERT INTO window_items VALUES (?,2025,?)", (source, url))
        db.execute("INSERT INTO publications(url,kind,status,metadata) VALUES (?,'act','complete',?)",
                   (url, json.dumps({"act": record, "path": record["path"]})))

    for _ in range(2):
        with closing(ga._database(tmp_path)) as db:
            indexed = db.execute("SELECT series,urn,articles,source_id FROM acts WHERE url=?", (url,))
            assert tuple(indexed.fetchone()) == ("sg", record["urn"], 4, source)
            assert db.execute("SELECT error FROM acts WHERE url='unavailable'").fetchone()[0] == "HTTP 400"
            assert [row["name"] for row in db.execute("PRAGMA index_info(acts_export)")] == [
                "status", "series", "articles", "urn", "url",
            ]
            metadata = db.execute("SELECT metadata FROM publications WHERE url=?", (url,)).fetchone()[0]
            assert json.loads(metadata) == {key: record[key] for key in ("urn", "series", "articles")}


@pytest.mark.parametrize("legacy", [False, True])
def test_verify_reopens_an_issue_with_same_size_damaged_xml(tmp_path, monkeypatch, legacy):
    c = Collector(tmp_path)
    issue = ga.BASE + "/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta=2024-01-03&numeroGazzetta=2"
    act = ga.BASE + "/atto/serie_generale/caricaDettaglioAtto/originario?id=24A00001"
    source = "testuale-serie_generale"
    xml = tmp_path / "act.xml"
    original = b"<act>Originale</act>"
    xml.write_bytes(original)
    record = {
        "path": xml.name, "urn": "urn:gu:sg:2024-01-03;24A00001", "series": "sg",
        "articles": 1, "publication_date": "2024-01-03",
        "xml_sha256": hashlib.sha256(original).hexdigest(),
    }
    if not legacy:
        record["xml_bytes"] = len(original)
    monkeypatch.setattr(c, "get", lambda url: f'<a href="{act}">atto</a>'.encode())
    monkeypatch.setattr(c, "acquire_act", lambda url, series: record)
    with closing(ga._database(tmp_path)) as db:
        ga.acquire_issue(c, db, issue, "sg", source_id=source)
        db.execute("INSERT INTO publications(url,kind,status) VALUES (?,'issue','complete')", (issue,))
        db.execute("INSERT INTO window_items VALUES (?,2024,?)", (source, issue))
        db.execute("INSERT INTO windows(source,year,status) VALUES (?,2024,'complete')", (source,))
        if legacy:
            db.execute("DELETE FROM issue_acts")
        db.commit()
        assert ga.verify_archive(db, tmp_path) == 0
        xml.write_bytes(original.replace(b"Originale", b"Corrotto!"))
        monkeypatch.setattr(c, "acquire_act", lambda *args: pytest.fail("ordinary run read the XML checksum"))
        assert ga._acquire_archived_act(c, db, act, "sg", source) == record
        assert ga.verify_archive(db, tmp_path) == 1
        for table in ("acts", "publications", "windows"):
            assert db.execute(f"SELECT status FROM {table}").fetchone()[0] == "pending"


def test_archive_batches_commits_and_progress_and_saves_on_interrupt(tmp_path, monkeypatch):
    source_id = "atto-serie_generale-originario"
    setup_http_archive(monkeypatch, "text", source_id, [2006]).update(series="sg", mode="acts")
    urls = [f"{ga.BASE}/atto/serie_generale/caricaDettaglioAtto/originario?id={n:02}" for n in range(53)]
    monkeypatch.setattr(ga, "normative_links", lambda *args: dict.fromkeys(urls, "act"))
    xml = tmp_path / "act.xml"
    xml.write_bytes(b"<act/>")
    record = {
        "path": xml.name, "urn": "urn:gu:sg:2006-01-03;06A00001", "series": "sg",
        "articles": 1, "xml_sha256": hashlib.sha256(xml.read_bytes()).hexdigest(),
    }

    def acquire(self, url, series):
        if url == urls[-1]:
            raise KeyboardInterrupt
        return record

    db = ga._database(tmp_path)
    commits = []
    progress = []
    db.set_trace_callback(lambda statement: commits.append(statement) if statement == "COMMIT" else None)
    original_write = ga.write_json

    def write(path, data):
        if path.name == "archive-progress.json":
            progress.append((data["phase"], data["downloaded_this_run"]))
        original_write(path, data)

    monkeypatch.setattr(ga, "_database", lambda destination: db)
    monkeypatch.setattr(ga, "write_json", write)
    monkeypatch.setattr(Collector, "acquire_act", acquire)
    with pytest.raises(KeyboardInterrupt):
        ga.archive(tmp_path, since_year=2006, until_year=2006, source_filter=(source_id,))
    assert len(commits) == 5
    assert progress == [
        ("initializing", 0), ("discovery", 0), ("acquiring", 0),
        ("acquiring", 25), ("acquiring", 50), ("interrupted", 52),
    ]
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as saved:
        assert saved.execute("SELECT status,count(*) FROM publications GROUP BY status").fetchall() == [
            ("complete", 52), ("pending", 1),
        ]
        assert saved.execute("SELECT source_id,count(*) FROM acts GROUP BY source_id").fetchall() == [
            (source_id, 52),
        ]
        metadata = saved.execute("SELECT metadata FROM publications WHERE url=?", (urls[0],)).fetchone()[0]
        assert json.loads(metadata) == {key: record[key] for key in ("urn", "series", "articles")}


def test_issue_includes_supplement_acts_and_preserves_successful_checkpoints(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    issue = ga.BASE+'/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta=2026-10-22&numeroGazzetta=246'
    supplement = issue+'&supplemento=1'
    a = ga.BASE+'/atto/serie_generale/caricaDettaglioAtto/originario?id=A'
    b = ga.BASE+'/atto/serie_generale/caricaDettaglioAtto/originario?id=B'
    monkeypatch.setattr(c, 'get', lambda u: (f'<a href="{b}">atto</a>' if 'supplemento=' in u else
                                           f'<a href="{a}">atto</a><a href="{supplement}">supplemento</a>').encode())
    def acquire(url, series):
        if 'id=B' in url:
            raise ValueError('unavailable')
        return {'path': 'A.xml', 'xml_sha256': 'test'}
    monkeypatch.setattr(c, 'acquire_act', acquire)
    db = ga._database(tmp_path)
    with pytest.raises(ValueError, match='Act failed in'):
        ga.acquire_issue(c, db, issue, 'sg')
    assert db.execute("select count(*) from acts where status='complete'").fetchone()[0] == 1
    assert db.execute("select count(*) from acts where status='failed'").fetchone()[0] == 1
    db.close()


def test_normative_pagination_replays_filters_and_checks_total(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    monkeypatch.setattr(c, 'get', lambda *a, **kw: b'form')
    action = ga.BASE+'/do/ricerca/atto/serie_generale/originario/0'
    def fetch(url, *, data, **kwargs):
        assert data['attiNumerati'] == 'true' and data['annoPubblicazioneDa'] == '1861'
        number = 'B' if '/2?' in url else 'A'
        return (f'Risultati della ricerca: 2 atti <a href="/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=1861-04-22&amp;atto.codiceRedazionale={number}">atto</a>'
                '<a href="/do/ricerca/atto/serie_generale/originario/2?cerca">2</a>'
                '<a href="https://external.test/footer">footer</a>').encode()
    monkeypatch.setattr(c, 'request', fetch)
    assert len(ga.normative_links(c, {'action': action, 'url': '/form'}, 1861)) == 2
    monkeypatch.setattr(c, 'request', lambda *a, **kw: b'Risultati della ricerca: 2 atti')
    with pytest.raises(ValueError, match='pagination incomplete'):
        ga.normative_links(c, {'action': action, 'url': '/form'}, 1861)


def test_normative_search_splits_the_official_500_hit_limit(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    monkeypatch.setattr(c, 'get', lambda *a, **kw: b'form')
    def fetch(url, *, data, **kwargs):
        if data['mesePubblicazioneDa'] == '1' and data['mesePubblicazioneA'] == '12':
            return b'Sono stati trovati 501 atti. Possibile visualizzare solo i primi 500'
        late = int(data['mesePubblicazioneDa']) > 1
        count, published = (251, '1861-12-31') if late else (250, '1861-01-01')
        links = ''.join(f'<a href="/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta={published}&amp;atto.codiceRedazionale={i}">atto</a>' for i in range(count))
        return (f'Risultati della ricerca: {count} atti'+links).encode()
    monkeypatch.setattr(c, 'request', fetch)
    assert len(ga.normative_links(c, {'action': ga.BASE+'/do/ricerca/atto/serie_generale/originario/0', 'url': '/form'}, 1861)) == 501


def test_pdf_threads_overlap_with_separate_sessions_and_shared_pacer(tmp_path, monkeypatch):
    import threading
    from types import SimpleNamespace
    monkeypatch.setattr(ga.shutil, 'disk_usage', lambda p: SimpleNamespace(free=100*1024**3))
    barrier = threading.Barrier(2)
    sessions = []
    pacer = ga.PDFRequestPacer()
    def download(c, url, kind, **kw):
        assert kw['pacer'] is pacer
        sessions.append(id(c.session))
        barrier.wait(timeout=3)
        return {'url': url}
    monkeypatch.setattr(ga, 'download_publication', download)
    result = list(ga.pdf_download_results(tmp_path, [{'url': 'a'}, {'url': 'b'}], 2, pacer))
    assert len(set(sessions)) == 2
    assert all(error is None for _, _, error, _ in result)
    assert sorted(r[1]['url'] for r in result) == ['a', 'b']


def test_shared_pacer_spaces_requests_and_respects_retry_after(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(ga.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(ga.time, 'sleep', lambda seconds: clock.__setitem__(0, clock[0]+seconds))
    p = ga.PDFRequestPacer()
    p.wait()
    p.wait()
    assert clock[0] == 1.0
    p.backoff('10')
    p.wait()
    assert clock[0] == 11.0 and p.interval == 2.0


def test_http_429_retries_pass_through_shared_pacer(tmp_path, monkeypatch):
    c = Collector(tmp_path)
    class Response:
        is_redirect = False
        def __init__(self, code):
            self.status_code = code
            self.headers = {'Retry-After': '3'}
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def raise_for_status(self):
            assert self.status_code == 200
        def iter_content(self, size):
            yield b'%PDF-1.7\n%%EOF'
    responses = iter([Response(429), Response(200)])
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: next(responses))
    monkeypatch.setattr(ga.time, 'sleep', lambda seconds: None)
    p = ga.PDFRequestPacer()
    calls = []
    monkeypatch.setattr(p, 'wait', lambda: calls.append('wait'))
    monkeypatch.setattr(p, 'backoff', lambda header: calls.append(header))
    result = ga.download_publication(c, ga.BASE+'/do/gazzetta/downloadPdf?id=1', 'pdf', pacer=p)
    assert result['bytes'] == len(b'%PDF-1.7\n%%EOF')
    assert calls == ['wait', '3', 'wait']


def test_historical_pdf_precedes_current_year_text(tmp_path, monkeypatch):
    current = datetime.now(timezone.utc).year
    calls, _ = setup_archive(tmp_path, monkeypatch, current-1)
    sources = [
        {'id': 'text-test', 'kind': 'text', 'series': 'sg', 'years': [current], 'action': ga.BASE+'/text-search'},
        {'id': 'pdf-test', 'kind': 'pdf', 'series': 'sg', 'years': [current-1], 'action': ga.BASE+'/pdf-search'},
    ]
    monkeypatch.setattr(ga, 'discover_sources', lambda c, **kwargs: sources)
    def request(c, url, **kw):
        if 'text-search' in url:
            return f'<a href="/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta={current}-01-01&numeroGazzetta=1">issue</a>'.encode()
        return f'<a href="/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={current-1}0101&estensione=pdf">pdf</a>'.encode()
    monkeypatch.setattr(Collector, 'request', request)
    monkeypatch.setattr(ga, 'acquire_issue', lambda *a, **kwargs: calls.append('text') or {'acts': 1})
    result = ga.archive(tmp_path, since_year=current-1, kinds=("pdf", "text"))
    assert 'downloadPdf' in calls[0] and calls[1] == 'text'
    assert result['downloaded_this_run'] == 2


def test_error_stop_commits_the_other_inflight_result(tmp_path, monkeypatch):
    import threading
    year = datetime.now(timezone.utc).year
    setup_archive(tmp_path, monkeypatch, year)
    urls = [ga.BASE+f'/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={year}010{i}&estensione=pdf' for i in range(1, 5)]
    monkeypatch.setattr(Collector, 'request', lambda *a, **kw: ''.join(f'<a href="{u}">PDF</a>' for u in urls).encode())
    calls = []
    other_started = threading.Event()
    def download(c, url, kind, **kwargs):
        calls.append(url)
        if url == urls[2]:
            assert other_started.wait(timeout=3)
        if url in urls[:3]:
            raise ValueError('invalid PDF')
        other_started.set()
        target = tmp_path/'saved.pdf'
        target.write_bytes(b'%PDF-1.7\n%%EOF')
        return {'path': target.name, 'bytes': target.stat().st_size, 'sha256': 'checksum'}
    monkeypatch.setattr(ga, 'download_publication', download)
    result = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert sorted(calls) == sorted(urls)
    assert result['downloaded_this_run'] == 1
    db = sqlite3.connect(tmp_path/'archive.sqlite')
    assert db.execute('SELECT status FROM publications WHERE url=?', (urls[3],)).fetchone()[0] == 'complete'
    db.close()


def test_slow_pdf_does_not_hold_up_the_next_download(tmp_path, monkeypatch):
    import threading
    monkeypatch.setattr(ga.shutil, 'disk_usage', lambda p: SimpleNamespace(free=100*1024**3))
    third_started = threading.Event()
    def download(c, url, kind, **kwargs):
        if url == 'a':
            assert third_started.wait(timeout=3)
        if url == 'c':
            third_started.set()
        return {'url': url}
    monkeypatch.setattr(ga, 'download_publication', download)
    result = list(ga.pdf_download_results(tmp_path, [{'url': u} for u in ['a','b','c']], 2, ga.PDFRequestPacer()))
    assert all(error is None for _, _, error, _ in result)
    assert sorted(info['url'] for _, info, _, _ in result) == ['a','b','c']


def test_atomic_pdf_without_database_checkpoint_is_reused(tmp_path, monkeypatch):
    url = ga.BASE+'/do/gazzetta/downloadPdf?id=1'
    target = tmp_path/'publications'/(hashlib.sha256(url.encode()).hexdigest()+'.pdf')
    target.parent.mkdir()
    data = b'%PDF-1.7\n%%EOF'
    target.write_bytes(data)
    c = Collector(tmp_path)
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: pytest.fail('completed PDF downloaded again'))
    result = ga.download_publication(c,url,'pdf')
    assert result['sha256'] == hashlib.sha256(data).hexdigest() and result['bytes'] == len(data)


def test_text_issue_skips_normattiva_acts_and_fetches_remaining_in_parallel(tmp_path, monkeypatch):
    import threading

    normattiva_ref = tmp_path / "normattiva-ref"
    (normattiva_ref / "atti").mkdir(parents=True)
    (normattiva_ref / "atti" / "26G00001.md").write_text(
        "---\nurn: urn:nir:stato:legge:2026-01-10;1\ncodice_redazionale: 26G00001\n"
        "data_pubblicazione: 2026-01-15\nfonte: Normattiva\n---\nTesto.\n",
        encoding="utf-8",
    )
    acq = tmp_path / "acq"
    acq.mkdir()
    issue_url = ga.BASE + "/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta=2026-01-15&numeroGazzetta=12"
    skipped_act = ga.BASE + "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2026-01-15&atto.codiceRedazionale=26G00001"
    act_a = ga.BASE + "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2026-01-15&atto.codiceRedazionale=26A00002"
    act_b = ga.BASE + "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2026-01-15&atto.codiceRedazionale=26A00003"
    issue_html = (
        f'<a href="{skipped_act}">Legge</a>'
        f'<a href="{act_a}">DM A</a>'
        f'<a href="{act_b}">DM B</a>'
    ).encode()

    fetched: list[str] = []
    barrier = threading.Barrier(2, timeout=3)

    def fake_acquire(self, url, series):
        fetched.append(url)
        barrier.wait()
        code = parse_qs(urlparse(url).query)["atto.codiceRedazionale"][0]
        xml = self.destination / f"{code}.xml"
        xml.write_bytes(b"<akn/>")
        return {
            "path": xml.name, "urn": f"urn:gu:{series}:2026-01-15;{code}",
            "series": series, "articles": 1, "xml_bytes": 6, "xml_sha256": "a" * 64,
        }

    c = Collector(acq)
    monkeypatch.setattr(c, "get", lambda url, **kw: issue_html)
    monkeypatch.setattr(Collector, "acquire_act", fake_acquire)
    db = ga._database(acq)
    try:
        from italia_corpus.hf_publish import normattiva_identity_index
        skip = set(normattiva_identity_index(normattiva_ref))
        info = ga.acquire_issue(
            c, db, issue_url, "sg", source_id="testuale-serie_generale",
            text_workers=2, skip_normattiva=skip,
        )
        assert info["skipped_normattiva"] == 1
        assert sorted(fetched) == sorted([ga.canonical_url(act_a), ga.canonical_url(act_b)])
        statuses = dict(db.execute("SELECT url, status FROM acts").fetchall())
        assert statuses[ga.canonical_url(skipped_act)] == "covered_by_normattiva"
        assert statuses[ga.canonical_url(act_a)] == "complete"
        assert statuses[ga.canonical_url(act_b)] == "complete"
    finally:
        db.close()


def test_archive_pauses_cleanly_at_deadline_monotonic(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    monkeypatch.setattr(
        ga, "discover_sources",
        lambda *a, **kw: [{"id": "testuale-regioni", "url": ga.BASE + "/ricerca/testuale/regioni",
                           "action": ga.BASE + "/do/search", "years": [year],
                           "kind": "text", "series": "s3", "mode": "issues"}],
    )
    monkeypatch.setattr(ga, "rss_updates", lambda *a, **kw: {})
    monkeypatch.setattr(Collector, "request", lambda *a, **kw: pytest.fail("should stop before discovery"))
    result = ga.archive(
        tmp_path, since_year=year, source_filter=("testuale-regioni",), deadline_monotonic=0.0,
    )
    assert result["bounded_or_interrupted"] is True
    assert result["stopped_by_deadline"] is True
    assert result["downloaded_this_run"] == 0


def test_pacer_recovers_gradually_after_backoff_and_respects_deadline(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(ga.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ga.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))

    p = ga.PDFRequestPacer(interval=0.1, recovery_window=3, recovery_factor=0.5)
    p.backoff()
    assert p.interval == pytest.approx(0.2)
    p.on_success()
    p.on_success()
    assert p.interval == pytest.approx(0.2)
    p.on_success()
    assert p.interval == pytest.approx(0.1)
    # Never decays below min_interval.
    for _ in range(5):
        p.on_success()
    assert p.interval == pytest.approx(0.1)

    p.next_request = 10.0
    clock[0] = 2.0
    with pytest.raises(ga.DeadlineReached):
        p.wait(deadline_monotonic=5.0)
    assert clock[0] == 2.0  # Did not sleep past deadline.


def test_pipelined_multi_issue_acquisition_uses_fast_stampa_and_skips_http_cache(tmp_path, monkeypatch):
    setup_http_archive(monkeypatch, "text", "testuale-serie_generale", [2025])
    source = {
        "id": "testuale-serie_generale", "kind": "text", "series": "sg",
        "years": [2025], "action": ga.BASE + "/do/search", "mode": "issues",
    }
    monkeypatch.setattr(ga, "discover_sources", lambda c, **kwargs: [source])

    normattiva_ref = tmp_path / "norm-ref"
    (normattiva_ref / "atti").mkdir(parents=True)
    (normattiva_ref / "atti" / "25G00001.md").write_text(
        "---\nurn: urn:nir:stato:legge:2025-01-01;1\ncodice_redazionale: 25G00001\n"
        "data_pubblicazione: 2025-01-02\nfonte: Normattiva\n---\nTesto.\n",
        encoding="utf-8",
    )
    (normattiva_ref / "manifest.json").write_text('{"counts":{"acts":1}}', encoding="utf-8")

    issue1 = "/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta=2025-01-02&numeroGazzetta=1"
    issue2 = "/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta=2025-01-03&numeroGazzetta=2"
    act_skip = "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2025-01-02&atto.codiceRedazionale=25G00001"
    act_a = "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2025-01-02&atto.codiceRedazionale=25A00002"
    act_b = "/atto/serie_generale/caricaDettaglioAtto/originario?atto.dataPubblicazioneGazzetta=2025-01-03&atto.codiceRedazionale=25A00003"

    stampa_posts: list[str] = []

    def post(session, url, *, data, **kwargs):
        if "/do/search" in url:
            body = f'<a href="{issue1}">I1</a><a href="{issue2}">I2</a>'.encode()
            return http_response(url, body=body)
        if "/atto/stampa/serie_generale/originario" in url:
            code = data["codiceRedazionale"]
            pub = data["dataPubblicazioneGazzetta"]
            stampa_posts.append(code)
            y, m, d = pub.split("-")
            html = (
                f'<div id="testa_atto_preview"><p class="grassetto">DECRETO 1 gennaio 2025</p>'
                f'<pre>Atto {code}</pre><span class="riferimento">(GU n.1 del {int(d)}-{int(m)}-{y})</span>'
                f'</div><div class="wrapper_pre"><PRE>Art. 1\nContenuto {code}.</PRE><PRE></PRE></div>'
            )
            return http_response(url, body=html.encode("utf-8"))
        pytest.fail(f"unexpected POST {url}")

    def get(session, url, **kwargs):
        if "numeroGazzetta=1" in url:
            return http_response(url, body=f'<a href="{act_skip}">L</a><a href="{act_a}">A</a>'.encode())
        if "numeroGazzetta=2" in url:
            return http_response(url, body=f'<a href="{act_b}">B</a>'.encode())
        pytest.fail(f"unexpected GET {url}")

    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(requests.Session, "get", get)

    acq = tmp_path / "acq"
    result = ga.archive(
        acq, since_year=2025, until_year=2025,
        source_filter=("testuale-serie_generale",),
        text_workers=4, normattiva_reference=normattiva_ref,
    )
    assert result["bounded_or_interrupted"] is False
    assert result["stopped_by_deadline"] is False
    assert result["downloaded_this_run"] == 2
    assert sorted(stampa_posts) == ["25A00002", "25A00003"]
    assert {row["status"]: row["count"] for row in result["acts"]} == {
        "complete": 2, "covered_by_normattiva": 1,
    }
    # Only the yearly discovery POST should have been cached in http/, NOT the issues or acts!
    assert len(list((acq / "http").iterdir())) == 1
    assert (acq / ".normattiva-identities-cache.json").is_file()


def test_normattiva_identity_cache_reuses_manifest_fingerprint(tmp_path, monkeypatch):
    ref = tmp_path / "norm-ref"
    (ref / "atti").mkdir(parents=True)
    (ref / "atti" / "25G00001.md").write_text(
        "---\nurn: urn:nir:stato:legge:2025-01-01;1\ncodice_redazionale: 25G00001\n"
        "data_pubblicazione: 2025-01-02\nfonte: Normattiva\n---\nTesto.\n",
        encoding="utf-8",
    )
    (ref / "manifest.json").write_text('{"counts":{"acts":1}}', encoding="utf-8")
    dest = tmp_path / "dest"
    first = ga._load_normattiva_skip_set(ref, dest)
    assert first == {("25G00001", "2025-01-02")}

    import italia_corpus.hf_publish as hf_publish

    monkeypatch.setattr(
        hf_publish, "normattiva_identity_index",
        lambda *a, **kw: pytest.fail("should load from cached identities json"),
    )
    second = ga._load_normattiva_skip_set(ref, dest)
    assert second == first


@pytest.mark.parametrize("status,body", [
    (200, b"<title>Just a moment...</title>"),
    (400, b"<title>Request Rejected</title>"),
    (403, b"Forbidden"),
])
def test_block_stops_other_archive_workers(tmp_path, monkeypatch, status, body):
    pacer = ga.PDFRequestPacer(interval=0.01)
    first = Collector(tmp_path, pacer=pacer, cache_http=False)
    other = Collector(tmp_path, pacer=pacer, cache_http=False)
    monkeypatch.setattr(first.session, "get", lambda url, **kw: http_response(url, status, body))
    monkeypatch.setattr(other.session, "get", lambda *a, **kw: pytest.fail("request after block"))
    with pytest.raises((ValueError, requests.HTTPError)):
        first.get("/issue")
    assert pacer.interval == pytest.approx(0.02)
    with pytest.raises(ValueError, match="stopped"):
        other.get("/act")


@pytest.mark.parametrize("status", [429, 500, 507])
def test_archive_retries_respect_shared_backoff_and_stop(tmp_path, monkeypatch, status):
    clock = [0.0]
    monkeypatch.setattr(ga.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ga.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    pacer = ga.PDFRequestPacer(interval=0.01)
    collector = Collector(tmp_path, pacer=pacer, cache_http=False, fast_full_act=True)
    attempts = []

    def post(url, **kwargs):
        attempts.append(clock[0])
        response = http_response(url, status)
        response.headers["Retry-After"] = "4"
        return response

    monkeypatch.setattr(collector.session, "post", post)
    with pytest.raises(requests.HTTPError):
        collector.acquire_act("/eli/id/2026/10/22/26A00001/sg", "sg")
    assert attempts == [0, 4, 8]
    assert pacer.blocked


def test_archive_tls_pool_reuses_verified_store_only_for_default_trust(tmp_path):
    import ssl

    collector = Collector(tmp_path, cache_http=False, fast_full_act=True)
    adapter = collector.session.get_adapter(ga.BASE)
    request = requests.Request("GET", ga.BASE).prepare()
    pool = adapter.get_connection_with_tls_context(request, True)
    adapter.cert_verify(pool, ga.BASE, True, None)
    context = pool.conn_kw["ssl_context"]
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    assert context.cert_store_stats()["x509_ca"] > 0
    assert pool.ca_certs is None
    assert adapter.get_connection_with_tls_context(request, True) is pool
    custom = adapter.get_connection_with_tls_context(request, "/custom/ca.pem")
    assert custom.ca_certs == "/custom/ca.pem"
    assert custom.conn_kw.get("ssl_context") is not context


def test_text_rate_halves_then_adds_one_request_per_second_per_clean_window():
    pacer = ga.PDFRequestPacer(interval=0.01, rate_increment=1.0)
    pacer.backoff()
    assert 1 / pacer.interval == pytest.approx(50)
    for _ in range(40):
        pacer.on_success()
    assert 1 / pacer.interval == pytest.approx(52)


def test_verify_groups_shared_xml_and_reopens_all_damaged_urls(tmp_path):
    (tmp_path / "shared.xml").write_bytes(b"ok")
    digest = hashlib.sha256(b"ok").hexdigest()
    with closing(ga._database(tmp_path)) as db:
        for url, path, sha in (
            ("a", "missing.xml", digest), ("b", "missing.xml", digest),
            ("c", "shared.xml", "old"), ("d", "shared.xml", digest),
            ("e", "other.xml", digest),
        ):
            db.execute("INSERT INTO acts(url,status,record) VALUES (?,'complete',?)",
                       (url, json.dumps({"path": path, "xml_sha256": sha})))
        assert ga.verify_archive(db, tmp_path) == 2
        assert dict(db.execute("SELECT url,status FROM acts")) == {
            "a": "pending", "b": "pending", "c": "complete", "d": "complete", "e": "pending",
        }


def test_verify_mixed_issue_links_only_falls_back_for_unlinked_acts(tmp_path):
    prefix = f"{ga.BASE}/gazzetta/serie_generale/caricaDettaglio?"
    date = "dataPubblicazioneGazzetta=2024-01-03"
    first = prefix + date + "&numero=1"
    last = prefix + "numero=2&" + date
    repeated = prefix + "dataPubblicazioneGazzetta=2024-01-01&" + date
    modern = prefix + "dataPubblicazioneGazzetta=2024-01-04"
    absent = prefix + "dataPubblicazioneGazzetta=2024-01-05"
    unrelated = [modern, absent, first.replace("serie_generale", "regioni"),
                 prefix + date + "0", prefix + date.replace("=", "=%20")]
    with closing(ga._database(tmp_path)) as db:
        db.executemany(
            "INSERT INTO publications(url,kind,status) VALUES (?,'issue','complete')",
            ((url,) for url in [first, last, repeated, "linked1", "linked2", *unrelated]),
        )
        db.execute("INSERT INTO publications(url,kind,status) VALUES ('direct','act','complete')")
        db.execute(
            "INSERT INTO publications(url,kind,status) VALUES (?,'issue','non_textual')",
            (prefix + date,),
        )
        for url, day in (("direct", "03"), ("alternate", "03"), ("modern", "04"), ("lost", "05")):
            record = {"path": "missing.xml", "publication_date": f"2024-01-{day}"}
            db.execute("INSERT INTO acts(url,status,series,record) VALUES (?,'complete','sg',?)",
                       (url, json.dumps(record)))
        db.executemany("INSERT INTO issue_acts VALUES (?,?)",
                       [("linked1", "modern"), ("linked2", "modern"), ("missing", "lost")])
        assert ga.verify_archive(db, tmp_path) == 1
        assert dict(db.execute("SELECT url,status FROM publications")) == {
            **dict.fromkeys(unrelated, "complete"),
            **dict.fromkeys([first, last, repeated, "linked1", "linked2", "direct"], "pending"),
            prefix + date: "non_textual",
        }
        assert ga.verify_archive(db, tmp_path) == 0


def test_verify_checks_standalone_files_and_reopens_only_affected_windows(tmp_path):
    (tmp_path / "intact").write_bytes(b"ok")
    digest = hashlib.sha256(b"ok").hexdigest()
    with closing(ga._database(tmp_path)) as db:
        for url, kind, path in (("a", "pdf", "missing"), ("b", "act", "missing"),
                                ("c", "pdf", "intact"), ("d", "p7m", "missing")):
            db.execute(
                "INSERT INTO publications(url,kind,status,path,sha256) VALUES (?,?,'complete',?,?)",
                (url, kind, path, digest),
            )
            db.execute("INSERT INTO windows(source,year,status) VALUES (?,2024,'complete')", (url,))
            db.execute("INSERT INTO window_items VALUES (?,2024,?)", (url, url))
        assert ga.verify_archive(db, tmp_path) == 2
        expected = {"a": "pending", "b": "pending", "c": "complete", "d": "complete"}
        assert dict(db.execute("SELECT url,status FROM publications")) == expected
        assert dict(db.execute("SELECT source,status FROM windows")) == expected


def test_verify_rolls_back_if_window_reopen_fails(tmp_path):
    with closing(ga._database(tmp_path)) as db:
        db.executescript("""
            INSERT INTO acts(url,status,record) VALUES ('a','complete','{"path":"missing.xml"}');
            INSERT INTO publications(url,kind,status) VALUES ('a','act','complete');
            INSERT INTO windows(source,year,status) VALUES ('sg',2024,'complete');
            INSERT INTO window_items VALUES ('sg',2024,'a');
            CREATE TRIGGER interrupt_repair BEFORE UPDATE ON windows
            BEGIN SELECT RAISE(FAIL,'interrupted'); END;
        """)
        with pytest.raises(sqlite3.IntegrityError, match="interrupted"):
            ga.verify_archive(db, tmp_path)
        db.commit()
        for table in ("acts", "publications", "windows"):
            assert db.execute(f"SELECT status FROM {table}").fetchone()[0] == "complete"


def test_prune_http_cache_and_compact_archive_db(tmp_path):
    import os
    import time

    http_dir = tmp_path / "http"
    http_dir.mkdir()
    old_file = http_dir / "old.html"
    new_file = http_dir / "new.html"
    old_file.write_bytes(b"<html>old</html>")
    new_file.write_bytes(b"<html>new</html>")
    stale_ts = time.time() - 48 * 3600
    os.utime(old_file, (stale_ts, stale_ts))

    pruned = ga.prune_http_cache(tmp_path, min_age_hours=24)
    assert pruned["removed_files"] == 1
    assert pruned["reclaimed_bytes"] == len(b"<html>old</html>")
    assert not old_file.exists() and new_file.exists()

    pruned_all = ga.prune_http_cache(tmp_path, min_age_hours=0)
    assert pruned_all["removed_files"] == 1
    assert not new_file.exists()

    # compact_archive_db trims redundant non-PDF resources and vacuums.
    with closing(ga._database(tmp_path)) as db:
        bloated_record = {
            "urn": "urn:gu:sg:2025-01-02;25A00001",
            "series": "sg",
            "articles": 3,
            "resources": [
                {"url": "https://www.gazzettaufficiale.it/a", "format": "html"},
                {"url": "https://www.gazzettaufficiale.it/b", "format": "html"},
                {"url": "https://www.gazzettaufficiale.it/c.pdf", "format": "pdf"},
            ],
        }
        db.execute(
            "INSERT INTO acts(url,status,record,series,urn,articles) VALUES (?,'complete',?,'sg',?,3)",
            ("https://www.gazzettaufficiale.it/a", json.dumps(bloated_record), bloated_record["urn"]),
        )
        db.commit()

    compacted = ga.compact_archive_db(tmp_path)
    assert compacted["updated_rows"] == 1
    assert compacted["bytes_after"] > 0
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        saved = json.loads(
            db.execute("SELECT record FROM acts WHERE url='https://www.gazzettaufficiale.it/a'").fetchone()[0]
        )
        assert saved["resources"] == [
            {"url": "https://www.gazzettaufficiale.it/c.pdf", "format": "pdf"}
        ]


def test_low_space_pauses_before_download(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    calls, _ = setup_archive(tmp_path, monkeypatch, year)
    monkeypatch.setattr(ga.shutil, "disk_usage", lambda p: SimpleNamespace(free=20 * 1024**3 - 1))
    result = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    assert result["bounded_or_interrupted"] and result["windows"][0]["status"] == "failed"
    assert not calls
    assert (tmp_path / "archive.sqlite").is_file()
    assert (tmp_path / "SOURCE_CONDITIONS.md").read_bytes() == ga.SOURCE_CONDITIONS_BYTES


def test_redirect_cannot_download_signed_publication(tmp_path, monkeypatch):
    collector = Collector(tmp_path)
    url = ga.BASE + "/do/gazzetta/downloadPdf?estensione=pdf"

    def redirect(request_url, **kwargs):
        assert request_url == url
        return http_response(url, 302, location=url + "&estensione=pdf.P7M")

    monkeypatch.setattr(collector.session, "get", redirect)
    with pytest.raises(ValueError, match="unsigned PDF"):
        ga.download_publication(collector, url, "pdf")


def test_backfill_s3_metadata_dry_run_apply_and_idempotent(tmp_path):
    xml_rel = "xml/s3/2021-03-27-21R00035.xml"
    xml_path = tmp_path / xml_rel
    xml_path.parent.mkdir(parents=True, exist_ok=True)
    xml_path.write_text(
        "<akomaNtoso><act><body><article><p>"
        "(Pubblicata nel Bollettino Ufficiale della Regione Toscana n. 132 del 18 dicembre 2020) "
        "Firenze, 15 dicembre 2020"
        "</p></article></body></act></akomaNtoso>",
        encoding="utf-8",
    )
    record = {
        "code": "21R00035",
        "date": "",
        "publication_date": "2021-03-27",
        "number": "97",
        "type": "LEGGE REGIONALE",
        "title": "Misure straordinarie.",
        "urn": "urn:gu:s3:2021-03-27;21R00035",
        "path": xml_rel,
        "articles": 1,
        "series": "s3",
    }
    with closing(ga._database(tmp_path)) as db:
        db.execute(
            "INSERT INTO acts(url,status,record,series,urn,articles,source_id) "
            "VALUES (?,'complete',?,'s3',?,1,'testuale-regioni')",
            ("https://www.gazzettaufficiale.it/eli/id/2021/03/27/21R00035/s3", json.dumps(record), record["urn"]),
        )
        db.commit()

    dry = ga.backfill_s3_metadata(tmp_path, apply=False)
    assert dry["applied"] is False
    assert dry["total"] == 1
    assert dry["is_normative_backfilled"] == 1
    assert dry["with_ente"] == 1
    assert dry["doc_date_recovered"] == 1
    assert dry["with_nir_urn_candidate"] == 1
    assert dry["updated_rows"] == 1

    # Dry-run must not mutate the database.
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        raw = json.loads(db.execute("SELECT record FROM acts").fetchone()[0])
        assert "is_normative" not in raw and "s3_metadata" not in raw

    applied = ga.backfill_s3_metadata(tmp_path, apply=True)
    assert applied["applied"] is True and applied["updated_rows"] == 1

    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        saved = json.loads(db.execute("SELECT record FROM acts").fetchone()[0])
        assert saved["urn"] == "urn:gu:s3:2021-03-27;21R00035"
        assert saved["is_normative"] is True
        assert saved["date"] == "2020-12-15"
        assert saved["s3_metadata"]["ente_slug"] == "toscana"
        assert saved["s3_metadata"]["nir_urn_candidate"] == "urn:nir:regione.toscana:legge:2020-12-15;97"

    # Second apply is a no-op (idempotent).
    again = ga.backfill_s3_metadata(tmp_path, apply=True)
    assert again["updated_rows"] == 0
    assert again["is_normative_backfilled"] == 0


def test_drain_pending_acts_drains_orphan_pending_without_windows(tmp_path, monkeypatch):
    act_url = "https://www.gazzettaufficiale.it/eli/id/2025/01/10/25A00001/sg"
    with closing(ga._database(tmp_path)) as db:
        db.execute(
            "INSERT INTO acts(url,status,error,series,source_id) "
            "VALUES (?,'pending','requeued for act number extraction','sg',NULL)",
            (act_url,),
        )
        db.commit()

    def fake_fetch(collector, url, series, *, deadline_monotonic=None):
        assert url == act_url and series == "sg"
        xml_path = collector.destination / "xml" / "sg" / "2025-01-10-25A00001.xml"
        xml_path.parent.mkdir(parents=True, exist_ok=True)
        payload = b"<akomaNtoso/>"
        xml_path.write_bytes(payload)
        return {
            "urn": "urn:gu:sg:2025-01-10;25A00001",
            "series": "sg",
            "articles": 1,
            "path": "xml/sg/2025-01-10-25A00001.xml",
            "xml_bytes": len(payload),
            "xml_sha256": hashlib.sha256(payload).hexdigest(),
        }

    monkeypatch.setattr(ga, "_fetch_act_record", fake_fetch)
    result = ga.drain_pending_acts(tmp_path)
    assert result == {
        "found": 1,
        "completed": 1,
        "non_textual": 0,
        "missing": 0,
        "failed": 0,
        "remaining": 0,
        "stopped_by_deadline": False,
    }
    with closing(sqlite3.connect(tmp_path / "archive.sqlite")) as db:
        status, urn = db.execute("SELECT status, urn FROM acts WHERE url=?", (act_url,)).fetchone()
        assert status == "complete" and urn == "urn:gu:sg:2025-01-10;25A00001"


def test_archive_status_explicitly_records_excluded_non_normative_sources(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    setup_archive(tmp_path, monkeypatch, year)
    result = ga.archive(tmp_path, since_year=year, kinds=("pdf",))
    excluded = {item["source"]: item["series"] for item in result["excluded_sources"]}
    assert excluded == {
        "testuale-concorsi": "s4",
        "testuale-parte_seconda": "p2",
        "testuale-contratti": "s5",
    }
    status_file = json.loads((tmp_path / "archive-status.json").read_text(encoding="utf-8"))
    assert status_file["excluded_sources"] == result["excluded_sources"]


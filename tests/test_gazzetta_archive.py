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


def test_streamed_download_rejects_truncation_without_publishing_partial(tmp_path, monkeypatch):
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
            yield b'%PDF-1.7\ntruncated'
    monkeypatch.setattr(c.session, 'get', lambda *a, **kw: Response())
    with pytest.raises(ValueError, match='truncated'):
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
    result = ga.archive(tmp_path, since_year=year)
    assert sorted(calls) == sorted(urls) and result['windows'][0]['status'] == 'complete'
    db = sqlite3.connect(tmp_path/'archive.sqlite')
    assert db.execute('SELECT status FROM publications WHERE url=?', (signed,)).fetchone()[0] == 'excluded'
    db.close()


def setup_archive(tmp_path, monkeypatch, year):
    monkeypatch.setattr(ga.shutil, 'disk_usage', lambda p: SimpleNamespace(free=100 * 1024**3))
    source = {'id': 'pdf-test', 'kind': 'pdf', 'series': 'sg', 'years': [year], 'action': ga.BASE+'/search'}
    urls = [ga.BASE+f'/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={year}010{i}&estensione=pdf' for i in [1, 2]]
    monkeypatch.setattr(ga, 'discover_sources', lambda c: [source])
    monkeypatch.setattr(ga, 'rss_updates', lambda c: {})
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
    first = ga.archive(tmp_path, since_year=year, max_downloads=1)
    assert first['bounded_or_interrupted'] and calls == [urls[0]]
    assert first['windows'][0]['status'] == 'pending'
    second = ga.archive(tmp_path, since_year=year)
    assert sorted(calls) == sorted(urls) and second['windows'][0]['status'] == 'complete'
    monkeypatch.setattr(Collector, 'request', lambda *a, **kw: pytest.fail('historical year should stay cached'))
    assert ga.archive(tmp_path, since_year=year)['downloaded_this_run'] == 0


def test_current_year_rechecks_catalogue_but_reuses_downloads(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    ga.archive(tmp_path, since_year=year)
    assert ga.archive(tmp_path, since_year=year)['downloaded_this_run'] == 0
    assert sorted(calls) == sorted(urls)


def test_explicit_verification_repairs_a_damaged_historical_asset(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year - 1
    calls, urls = setup_archive(tmp_path, monkeypatch, year)
    ga.archive(tmp_path, since_year=year)
    (tmp_path/'one.pdf').write_bytes(b'damaged')
    ga.archive(tmp_path, since_year=year, verify=True)
    assert sorted(calls) == sorted(urls + [urls[0]])


def test_failure_leaves_window_partial_and_retryable(tmp_path, monkeypatch):
    year = datetime.now(timezone.utc).year
    setup_archive(tmp_path, monkeypatch, year)
    def fail(*args, **kwargs):
        raise ValueError('HTTP 200 request rejected')
    monkeypatch.setattr(ga, 'download_publication', fail)
    result = ga.archive(tmp_path, since_year=year)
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
    monkeypatch.setattr(ga, "discover_sources", lambda c: [source])
    monkeypatch.setattr(ga, "rss_updates", lambda c: {})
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
    result = ga.archive(tmp_path, since_year=2006, until_year=2007, pdf_workers=1)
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
    result = ga.archive(tmp_path, since_year=2025, until_year=2026)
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
    result = ga.archive(tmp_path, since_year=2025, until_year=2026)
    assert result["bounded_or_interrupted"]
    assert searched == [2026]
    assert result["acts"] == [{"status": "failed", "count": 1}]
    assert result["publications"][0]["status"] == "failed"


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
    monkeypatch.setattr(ga, 'discover_sources', lambda c: sources)
    def request(c, url, **kw):
        if 'text-search' in url:
            return f'<a href="/gazzetta/serie_generale/caricaDettaglio?dataPubblicazioneGazzetta={current}-01-01&numeroGazzetta=1">issue</a>'.encode()
        return f'<a href="/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta={current-1}0101&estensione=pdf">pdf</a>'.encode()
    monkeypatch.setattr(Collector, 'request', request)
    monkeypatch.setattr(ga, 'acquire_issue', lambda *a: calls.append('text') or {'acts': 1})
    result = ga.archive(tmp_path, since_year=current-1)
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
    result = ga.archive(tmp_path, since_year=year)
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

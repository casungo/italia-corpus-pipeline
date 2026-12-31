from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path

from italia_corpus import cli, giurisprudenza_archive as ga


def _make_nested_zip(inner_zip_name: str, filename: str, payload: bytes) -> bytes:
    inner_buf = io.BytesIO()
    with zipfile.ZipFile(inner_buf, "w", zipfile.ZIP_DEFLATED) as z_in:
        z_in.writestr(filename, payload)
    outer_buf = io.BytesIO()
    with zipfile.ZipFile(outer_buf, "w", zipfile.ZIP_DEFLATED) as z_out:
        z_out.writestr(inner_zip_name, inner_buf.getvalue())
    return outer_buf.getvalue()


def _make_flat_zip(filename: str, payload: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, payload)
    return buf.getvalue()


SAMPLE_PRONUNCE_JSON = json.dumps(
    {
        "elenco_pronunce": [
            {
                "anno_pronuncia": "2024",
                "numero_pronuncia": "42",
                "tipologia_pronuncia": "S",
                "data_decisione": "20/02/2024",
                "data_deposito": "15/03/2024",
                "ecli": "ECLI:IT:COST:2024:42",
                "presidente": "BARBERA",
                "relatore_pronuncia": "AMOROSO",
                "redattore_pronuncia": "AMOROSO",
                "epigrafe": "Nel giudizio di legittimità costituzionale",
                "dispositivo": (
                    "dichiara l'illegittimità costituzionale dell'art. 1, comma 115, "
                    "della legge 29 dicembre 2022, n. 197."
                ),
                "testo": "Testo integrale della sentenza 42/2024.",
            }
        ]
    }
).encode("cp1252")

SAMPLE_MASSIME_XML = """<?xml version="1.0" encoding="UTF-8"?>
<corte_costituzionale_archiviomassime>
  <pronuncia>
    <pronuncia_testata>
      <anno_pronuncia>2024</anno_pronuncia>
      <numero_pronuncia>42</numero_pronuncia>
      <tipologia_pronuncia>S</tipologia_pronuncia>
    </pronuncia_testata>
    <massime>
      <massima>
        <numero>47001</numero>
        <titolo>Titolo massima di prova</titolo>
        <testo>Testo della massima di prova.</testo>
      </massima>
    </massime>
  </pronuncia>
</corte_costituzionale_archiviomassime>
""".encode("utf-8")

SAMPLE_ORDINANZE_JSON = json.dumps(
    {
        "descrizione": "Atti pendenti",
        "registro_ordinanze": [
            {
                "anno": "2025",
                "numero": "12",
                "parti": {
                    "numero_parte": "1",
                    "norme": [
                        {
                            "descrizione": "legge",
                            "data": "29/12/2022",
                            "numero": "197",
                            "articolo": "1",
                            "comma": "116",
                        }
                    ],
                },
            }
        ],
    }
).encode("utf-8")

SAMPLE_OPENGA_JSON = json.dumps(
    [
        {
            "TIPO_PROVVEDIMENTO": "SENTENZA",
            "NOME_SEDE": "CdS GIURISDIZIONALE - ROMA",
            "NUMERO_PROVVEDIMENTO": 202600233,
            "ANNO_PUBBLICAZIONE": 2026,
            "DATA_PUBBLICAZIONE": "2026-01-12",
            "DATA_DEPOSITO_RICORSO": "2025-04-30",
            "ESITO_PROVVEDIMENTO": "RESPINGE",
            "OGGETTO_RICORSO": "APPELLO SU CONCESSIONE DEMANIALE",
        }
    ]
).encode("utf-8")


class FakeGiurisprudenzaClient(ga.GiurisprudenzaClient):
    def __init__(self) -> None:
        super().__init__(request_interval=0.0)

    def download_bytes(self, url: str) -> bytes:
        if "P_json" in url:
            return _make_nested_zip("Cc_2024_json.zip", "Cc_2024.json", SAMPLE_PRONUNCE_JSON)
        if "CC_OpenMassime" in url:
            return _make_nested_zip("Cc_M_2024.zip", "Cc_M_2024.xml", SAMPLE_MASSIME_XML)
        if "NormeImpugnate" in url:
            if "Ordinanze" in url:
                return _make_flat_zip("ord.json", SAMPLE_ORDINANZE_JSON)
            return _make_flat_zip("empty.json", b"{}")
        if "cds-sentenze-2026.json" in url:
            return SAMPLE_OPENGA_JSON
        raise AssertionError(f"unexpected download URL: {url}")

    def openga_search_packages(self, *, rows: int = 20, start: int = 0):
        return [
            {
                "name": "cds-sentenze",
                "title": "CDS - Sentenze",
                "resources": [
                    {
                        "name": "CDS - Sentenze - 2026 PDF",
                        "format": "PDF",
                        "url": "https://openga.giustizia-amministrativa.it/should-not-download.pdf",
                    },
                    {
                        "name": "CDS - Sentenze - 2026",
                        "format": "JSON",
                        "url": "https://openga.giustizia-amministrativa.it/cds-sentenze-2026.json",
                    },
                ],
            }
        ]

    def hudoc_search(self, *, respondent="ITA", doctype="HEJUD", language=None, start=0, length=20):
        return 2, [
            {
                "itemid": "001-254049",
                "docname": "CASE OF CAMMARATA AND OTHERS v. ITALY",
                "doctype": "HEJUD",
                "appno": "17660/20",
                "conclusion": "Violation of Article 8",
                "kpdate": "2026-12-17T00:00:00",
                "ecli": "ECLI:CE:ECHR:2026:1217JUD001766020",
                "languageisocode": "ENG",
                "respondent": "ITA",
            },
            {
                "itemid": "001-254321",
                "docname": "CASE OF PRO.MO.MAR S.P.A v. ITALY",
                "doctype": "HEJUD",
                "appno": "33503/18",
                "conclusion": "Violation of Article 6-1",
                "kpdate": "2026-12-10T00:00:00",
                "ecli": "ECLI:CE:ECHR:2026:1210JUD003350318",
                "languageisocode": "ENG",
                "respondent": "ITA",
            },
        ]

    def hudoc_fetch_html_text(self, itemid: str) -> str | None:
        if itemid == "001-254049":
            return "FIRST SECTION\nCASE OF CAMMARATA AND OTHERS v. ITALY"
        return None


def test_norm_struct_to_urn_and_extract_unconstitutional():
    assert ga.norm_struct_to_urn("legge", "29/12/2022", "197") == "urn:nir:stato:legge:2022-12-29;197"
    assert ga.norm_struct_to_urn("d.lgs.", "30/03/2001", "165") == (
        "urn:nir:stato:decreto.legislativo:2001-03-30;165"
    )
    extracted = ga.extract_unconstitutional_norms(
        "dichiara l'illegittimità costituzionale dell'art. 1, comma 115, della legge 29 dicembre 2022, n. 197."
    )
    assert len(extracted) == 1
    assert extracted[0]["normattiva_urn"] == "urn:nir:stato:legge:2022-12-29;197"
    assert extracted[0]["article"] == "1"
    assert extracted[0]["comma"] == "115"


def test_giurisprudenza_archive_all_sources_and_impacts(tmp_path: Path):
    ref_dir = tmp_path / "normattiva-ref"
    ref_dir.mkdir()
    (ref_dir / "urn-index.json").write_text(
        json.dumps({"documents": {"urn:nir:stato:legge:2022-12-29;197": {"path": "atti/l197.md"}}}),
        encoding="utf-8",
    )

    dest = tmp_path / "giurisprudenza"
    summary = ga.archive(
        dest,
        sources=("corte-costituzionale", "openga", "hudoc"),
        corte_partitions=("2001_oggi",),
        max_items=5,
        verify=True,
        normattiva_reference=ref_dir,
        client=FakeGiurisprudenzaClient(),
    )
    assert not summary["errors"]
    assert summary["integrity_check"] == "ok"
    assert summary["totals"]["decisions"] == 4  # 1 cortecost + 1 openga + 2 hudoc
    assert summary["totals"]["massime"] == 1
    assert summary["totals"]["norm_links"] == 2  # 1 pendente + 1 illegittima
    assert summary["totals"]["norm_links_with_urn"] == 2
    assert (dest / "SOURCE_CONDITIONS.md").is_file()
    assert (dest / "archive-status.json").is_file()

    impacts = ga.query_constitutional_impacts(dest, urn="urn:nir:stato:legge:2022-12-29;197")
    assert len(impacts) == 2
    assert {row["impact_status"] for row in impacts} == {"illegittima", "pendente"}
    assert all(row["normattiva_in_corpus"] == 1 for row in impacts)

    records = list(ga.iter_records(dest))
    assert len(records) == 4
    by_id = {r["record_id"]: r for r in records}
    assert by_id["cortecost:2024:S:42"]["text_complete"] is True
    assert by_id["openga:cds-sentenze:202600233"]["text_complete"] is False
    assert by_id["openga:cds-sentenze:202600233"]["format"] == "json"
    assert by_id["hudoc:001-254049"]["text_complete"] is True
    assert by_id["hudoc:001-254321"]["text_complete"] is False


def test_cli_giurisprudenza_parser():
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "giurisprudenza",
            "/tmp/out-giur",
            "--sources",
            "corte-costituzionale",
            "openga",
            "hudoc",
            "--corte-partitions",
            "2001_oggi",
            "--max-items",
            "3",
            "--reset-cursor",
            "--verify",
        ]
    )
    assert args.command == "giurisprudenza"
    assert args.sources == ["corte-costituzionale", "openga", "hudoc"]
    assert args.corte_partitions == ["2001_oggi"]
    assert args.max_items == 3
    assert args.reset_cursor is True
    assert args.verify is True


def test_hudoc_cursor_persistence_429_pause_and_reset(tmp_path: Path):
    import sqlite3
    import requests

    all_items = [
        {
            "itemid": f"001-10000{i}",
            "docname": f"CASE {i} v. ITALY",
            "doctype": "HEJUD",
            "appno": f"{i}/24",
            "conclusion": "No violation",
            "kpdate": f"2026-12-0{i}T00:00:00",
            "ecli": f"ECLI:CE:ECHR:2026:120{i}JUD000000{i}24",
            "languageisocode": "ENG",
            "respondent": "ITA",
        }
        for i in range(1, 5)
    ]

    class _PagedHudocClient(ga.GiurisprudenzaClient):
        def __init__(self) -> None:
            super().__init__(request_interval=0.0, sleep_fn=lambda _s: None)
            self.starts: list[int] = []
            self.fetched_ids: list[str] = []
            self.fail_429_on: str | None = None

        def hudoc_search(self, *, respondent="ITA", doctype="HEJUD", language=None, start=0, length=20):
            self.starts.append(start)
            return len(all_items), all_items[start : start + length]

        def hudoc_fetch_html_text(self, itemid: str) -> str | None:
            self.fetched_ids.append(itemid)
            if itemid == self.fail_429_on:
                raise ga.RateLimitError(
                    f"429 Client Error: Too Many Requests for url: ...id={itemid}",
                    url=f"https://hudoc.echr.coe.int/app/conversion/docx/html/body?library=ECHR&id={itemid}",
                    retry_after=30.0,
                )
            return f"BODY {itemid}"

    dest = tmp_path / "giur-resume"
    dest.mkdir()
    # Seed legacy sync_state table WITHOUT cursor column to verify backward-compatible migration.
    with sqlite3.connect(dest / "archive.sqlite") as db:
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
        db.commit()

    client = _PagedHudocClient()
    client.fail_429_on = "001-100003"

    # Run 1: saves 001-100001 and 001-100002, then pauses cleanly on 001-100003 (offset=2).
    s1 = ga.archive(dest, sources=("hudoc",), max_items=4, client=client)
    assert s1["errors"] == []
    assert len(s1["paused"]) == 1
    assert s1["paused"][0]["offset"] == 2
    assert s1["paused"][0]["itemid"] == "001-100003"
    assert s1["acquired_this_run"]["hudoc"] == 2
    assert s1["totals"]["decisions"] == 2
    hudoc_state = next(r for r in s1["sync_state"] if r["source"] == "hudoc")
    assert hudoc_state["status"] == "paused"
    assert json.loads(hudoc_state["cursor"])["offset"] == 2

    # Run 2: clears 429 condition and resumes at offset=2 without re-fetching 001-100001/2.
    client.fail_429_on = None
    client.starts.clear()
    client.fetched_ids.clear()
    s2 = ga.archive(dest, sources=("hudoc",), max_items=1, client=client)
    assert client.starts == [2]
    assert client.fetched_ids == ["001-100003"]
    assert s2["totals"]["decisions"] == 3
    hudoc_state2 = next(r for r in s2["sync_state"] if r["source"] == "hudoc")
    assert hudoc_state2["status"] == "partial"
    assert json.loads(hudoc_state2["cursor"])["offset"] == 3

    # Run 3: finishes item 4 (offset=3 -> 4 == total) and marks complete.
    client.starts.clear()
    client.fetched_ids.clear()
    s3 = ga.archive(dest, sources=("hudoc",), client=client)
    assert client.starts == [3]
    assert client.fetched_ids == ["001-100004"]
    assert s3["totals"]["decisions"] == 4
    hudoc_state3 = next(r for r in s3["sync_state"] if r["source"] == "hudoc")
    assert hudoc_state3["status"] == "complete"

    # Run 4: reset_cursor=True restarts from offset=0 even if paused.
    with sqlite3.connect(dest / "archive.sqlite") as db:
        db.execute(
            "UPDATE sync_state SET status='paused', cursor=? WHERE source='hudoc'",
            (json.dumps({"offset": 2}),),
        )
        db.commit()
    client.starts.clear()
    ga.archive(dest, sources=("hudoc",), max_items=1, reset_cursor=True, client=client)
    assert client.starts == [0]

    # Verify Retry-After + backoff inside GiurisprudenzaClient._hudoc_get
    slept: list[float] = []
    responses: list[requests.Response] = []
    for code, hdr in ((429, {"Retry-After": "3"}), (429, {}), (200, {})):
        resp = requests.Response()
        resp.status_code = code
        resp.url = ga.HUDOC_HTML_BODY_URL
        resp.headers.update(hdr)
        resp._content = b"<p>ok</p>" if code == 200 else b""
        responses.append(resp)

    class _FakeSession:
        def get(self, url, **kwargs):
            return responses.pop(0)

    http_client = ga.GiurisprudenzaClient(
        session=_FakeSession(),  # type: ignore[arg-type]
        request_interval=0.0,
        hudoc_max_429_retries=2,
        hudoc_backoff_base=5.0,
        sleep_fn=slept.append,
    )
    assert http_client.hudoc_fetch_html_text("001-1") == "ok"
    assert slept == [3.0, 10.0]

    # When Retry-After exceeds max backoff, raise RateLimitError immediately without sleeping.
    slept.clear()
    big_429 = requests.Response()
    big_429.status_code = 429
    big_429.url = ga.HUDOC_HTML_BODY_URL
    big_429.headers["Retry-After"] = "3600"
    big_429._content = b""

    class _AlwaysBig429Session:
        def get(self, url, **kwargs):
            return big_429

    big_client = ga.GiurisprudenzaClient(
        session=_AlwaysBig429Session(),  # type: ignore[arg-type]
        request_interval=0.0,
        hudoc_max_429_retries=3,
        hudoc_backoff_max=60.0,
        sleep_fn=slept.append,
    )
    try:
        big_client.hudoc_fetch_html_text("001-2")
        raise AssertionError("expected RateLimitError")
    except ga.RateLimitError as exc:
        assert exc.retry_after == 3600.0
    assert slept == []


def test_corte_cost_ordinanza_fallback_and_openga_pagination(tmp_path: Path):
    ordinanza_json = json.dumps(
        {
            "elenco_pronunce": [
                {
                    "anno_pronuncia": "2026",
                    "numero_pronuncia": "229",
                    "tipologia_pronuncia": "O",
                    "data_decisione": "03/11/2026",
                    "data_deposito": "05/11/2026",
                    "ecli": "ECLI:IT:COST:2026:229",
                    "epigrafe": "Considerato che il ricorrente ha rinunciato&#13;\r\nal ricorso.",
                    "dispositivo": "dichiara estinto il processo.",
                    "testo": "",
                }
            ]
        }
    ).encode("utf-8")

    class _PagedClient:
        def __init__(self) -> None:
            self.pages_called: list[int] = []
            self.downloaded: list[str] = []

        def download_bytes(self, url: str) -> bytes:
            self.downloaded.append(url)
            if "P_json2001_oggi.zip" in url:
                return _make_flat_zip("ord.json", ordinanza_json)
            if "CC_OpenMassime" in url:
                return _make_flat_zip("empty.xml", b"<massime/>")
            if "NormeImpugnate" in url:
                return _make_flat_zip("empty.json", b"{}")
            if "cds-sentenze-2026.json" in url:
                return json.dumps(
                    [
                        {
                            "TIPO_PROVVEDIMENTO": "SENTENZA",
                            "NOME_SEDE": "CdS ROMA",
                            "CODICE_SEZIONE": "7",
                            "NUMERO_PROVVEDIMENTO": "101",
                            "ANNO_PUBBLICAZIONE": 2026,
                            "DATA_PUBBLICAZIONE": "2026-01-12",
                            "ESITO_PROVVEDIMENTO": "RESPINGE",
                            "OGGETTO_RICORSO": "Appello 2026",
                        }
                    ]
                ).encode("utf-8")
            if "cds-sentenze-2020.json" in url:
                return json.dumps(
                    [
                        {
                            "TIPO_PROVVEDIMENTO": "SENTENZA",
                            "NOME_SEDE": "CdS ROMA",
                            "CODICE_SEZIONE": "4",
                            "NUMERO_PROVVEDIMENTO": "101",
                            "ANNO_PUBBLICAZIONE": 2020,
                            "DATA_PUBBLICAZIONE": "2020-02-10",
                            "ESITO_PROVVEDIMENTO": "ACCOGLIE",
                            "OGGETTO_RICORSO": "Appello 2020",
                        }
                    ]
                ).encode("utf-8")
            raise AssertionError(f"unexpected download URL: {url}")

        def openga_search_page(self, *, rows: int = 200, start: int = 0):
            self.pages_called.append(start)
            if start == 0:
                return 2, [
                    {
                        "name": "cds-ricorsi-pendenti-per-periodo",
                        "title": "Aggregato",
                        "resources": [
                            {
                                "id": "agg-1",
                                "name": "Aggregato 2026",
                                "format": "JSON",
                                "url": "https://openga.giustizia-amministrativa.it/agg.json",
                            }
                        ],
                    }
                ]
            return 2, [
                {
                    "name": "cds-sentenze",
                    "title": "CdS Sentenze",
                    "resources": [
                        {
                            "id": "r-2026-csv",
                            "name": "CDS - Sentenze - 2026",
                            "format": "CSV",
                            "url": "https://openga.giustizia-amministrativa.it/cds-sentenze-2026.csv",
                        },
                        {
                            "id": "r-2026-json",
                            "name": "CDS - Sentenze - 2026",
                            "format": "JSON",
                            "url": "https://openga.giustizia-amministrativa.it/cds-sentenze-2026.json",
                        },
                        {
                            "id": "r-2020-json",
                            "name": "CDS - Sentenze - 2020",
                            "format": "JSON",
                            "url": "https://openga.giustizia-amministrativa.it/cds-sentenze-2020.json",
                        },
                    ],
                }
            ]

    client = _PagedClient()
    dest = tmp_path / "giur"
    summary = ga.archive(
        dest,
        sources=("corte-costituzionale", "openga"),
        corte_partitions=("2001_oggi",),
        client=client,  # type: ignore[arg-type]
    )
    assert not summary["errors"]
    assert client.pages_called == [0, 1]
    records = {r["record_id"]: r for r in ga.iter_records(dest)}
    ord_rec = records["cortecost:2026:O:229"]
    assert ord_rec["text_complete"] is True
    assert "ha rinunciato\n\nal ricorso." in ord_rec["text"] or "ha rinunciato\nal ricorso." in ord_rec["text"]
    assert "dichiara estinto il processo." in ord_rec["text"]
    assert "&#13;" not in ord_rec["text"]
    # Collision-free IDs across years/sections + JSON preferred over CSV + aggregate skipped
    assert "openga:cds-sentenze:2026:7:101" in records
    assert "openga:cds-sentenze:2020:4:101" in records
    assert not any("agg.json" in u or u.endswith(".csv") for u in client.downloaded)

    # Re-running skips immutable historical resource (2020) once complete.
    client.downloaded.clear()
    ga.archive(
        dest,
        sources=("openga",),
        client=client,  # type: ignore[arg-type]
    )
    assert any("2026.json" in u for u in client.downloaded)
    assert not any("2020.json" in u for u in client.downloaded)


def test_normattiva_identities_refresh_existing_links(tmp_path: Path):
    client = FakeGiurisprudenzaClient()
    ga.archive(tmp_path, sources=("corte-costituzionale",), max_items=5, client=client)
    urn = "urn:nir:stato:legge:2022-12-29;197"
    assert all(not row["normattiva_in_corpus"] for row in ga.query_constitutional_impacts(tmp_path, urn=urn))
    reference = tmp_path / "normattiva-identities.json"
    reference.write_text(json.dumps([["22G00211", "2022-12-29", urn]]))
    ga.archive(tmp_path, sources=(), normattiva_reference=reference, client=client)
    links = ga.query_constitutional_impacts(tmp_path, urn=urn)
    assert len(links) == 2 and all(row["normattiva_in_corpus"] for row in links)


def test_hudoc_missing_page_and_retained_text(tmp_path: Path):
    class HudocClient(FakeGiurisprudenzaClient):
        text = "Corpo della decisione"
        broken = False

        def hudoc_search(self, *, start=0, **kwargs):
            if self.broken:
                return 2, []
            return 1, [{"itemid": "001-123456"}]

        def hudoc_fetch_html_text(self, itemid):
            return self.text

    client = HudocClient()
    ga.archive(tmp_path, sources=("hudoc",), client=client)
    client.text = ""
    summary = ga.archive(tmp_path, sources=("hudoc",), client=client)
    assert summary["sync_state"][0]["status"] == "complete"
    assert next(ga.iter_records(tmp_path))["text"] == "Corpo della decisione"
    client.broken = True
    summary = ga.archive(tmp_path, sources=("hudoc",), client=client)
    assert summary["sync_state"][0]["status"] == "failed"
    assert "offset 0 of 2" in summary["errors"][0]["error"]

from __future__ import annotations

import json
from pathlib import Path

from italia_corpus import cli, parlamento_archive as pa


SAMPLE_AKN_XML = b"""<?xml version="1.0" encoding="utf-8"?>
<an:akomaNtoso xmlns:an="http://docs.oasis-open.org/legaldocml/ns/akn/3.0/CSD03">
  <an:bill contains="originalVersion">
    <an:meta>
      <an:identification source="#redattore">
        <an:FRBRWork>
          <an:FRBRuri value="http://dati.senato.it/osr/Ddl/2022-10-13/1"/>
        </an:FRBRWork>
      </an:identification>
    </an:meta>
    <an:body>
      <an:article id="art1">
        <an:num>Art. 1.</an:num>
        <an:paragraph><an:content><an:p>Disposizioni generali di prova.</an:p></an:content></an:paragraph>
      </an:article>
    </an:body>
  </an:bill>
</an:akomaNtoso>
"""


class FakeParlamentoClient(pa.ParlamentoClient):
    def __init__(self) -> None:
        super().__init__(request_interval=0.0)
        self.akn_downloads = 0

    def fetch_camera_elidl_processes(self, legislature: int, *, limit: int | None = None, offset: int = 0):
        return [
            {
                "bill_id": f"camera-elidl:{legislature}:C.1502",
                "proc_uri": f"https://dati.camera.it/eli/dl/pdl/{legislature}/c1502",
                "legislature": legislature,
                "chamber": "B",
                "act_number": "C.1502",
                "id_fase": "55177",
                "title": "Ratifica Atto di Ginevra",
                "status": "concluso-successo",
                "nature": "governativa",
                "normattiva_urn": "urn:nir:stato:legge:2024-07-24;105",
                "official_url": "http://www.camera.it/uri-res/N2Ls?urn:camera-it:parlamento:scheda.progetto.legge:camera;19.legislatura;1502",
                "related_urls": ["http://dati.senato.it/ddl/55177"],
            }
        ][:limit]

    def fetch_camera_elidl_decisions(self, legislature: int, *, limit: int | None = None, offset: int = 0):
        return [
            {
                "vote_id": "camera-elidl:dec-1",
                "legislature": legislature,
                "bill_id": f"camera-elidl:{legislature}:C.1502",
                "vote_date": "2024-07-10",
                "label": "decisione-finale",
                "vote_type": "decisione-finale",
                "outcome": "adottato",
                "session_uri": "https://dati.camera.it/eli/dl/lettura/19/c1502",
                "metadata": {},
            }
        ][:limit]

    def fetch_senato_ddls(self, legislature: int, *, limit: int | None = None, offset: int = 0):
        return [
            {
                "bill_id": f"senato:{legislature}:55177",
                "legislature": legislature,
                "chamber": "S",
                "act_number": "S.1",
                "id_fase": "55177",
                "id_ddl": "50001",
                "title": "Disposizioni di prova",
                "short_title": "Prova",
                "status": "approvato",
                "nature": "ordinaria",
                "initiative": "Sen. Rossi",
                "presentation_date": "2022-10-13",
                "status_date": "2024-07-24",
                "approved_law_number": "105",
                "approved_law_date": "2024-07-24",
                "normattiva_urn": "urn:nir:stato:legge:2024-07-24;105",
                "official_url": f"https://www.senato.it/leg/{legislature}/BGT/Schede/Ddliter/50001.htm",
                "related_urls": ["http://dati.senato.it/ddl/55177"],
                "dossiers": [
                    {
                        "kind": "dossier_servizio_studi_senato",
                        "format": "pdf",
                        "text_complete": False,
                        "url": "https://www.senato.it/leg/19/BGT/Schede/Ddliter/dossier/55177_dossier.htm",
                    }
                ],
                "metadata": {},
            }
        ][:limit]

    def fetch_senato_votes(self, legislature: int, *, limit: int | None = None, offset: int = 0):
        return [
            {
                "vote_id": "senato:vot-1",
                "legislature": legislature,
                "bill_id": None,
                "vote_date": "2024-07-20",
                "label": "Votazione finale",
                "vote_type": "elettronica",
                "outcome": None,
                "present_count": 150,
                "voters_count": 148,
                "favor_count": 100,
                "against_count": 48,
                "majority_threshold": 75,
                "session_uri": "http://dati.senato.it/sedutaassemblea/1",
                "metadata": {},
            }
        ][:limit]

    def list_senato_akn_files(self, legislature: int, id_fase: str, *, doc_types=pa.DEFAULT_AKN_DOC_TYPES):
        if id_fase != "55177":
            return []
        return [
            {
                "legislature": str(legislature),
                "id_fase": id_fase,
                "doc_type": "ddlpres",
                "filename": "01360967-ft.akn.xml",
                "download_url": "https://raw.githubusercontent.com/SenatoDellaRepubblica/AkomaNtosoBulkData/master/Leg19/Atto00055177/ddlpres/01360967-ft.akn.xml",
            }
        ]

    def download_bytes(self, url: str) -> bytes:
        self.akn_downloads += 1
        return SAMPLE_AKN_XML


def test_build_law_urn_and_normattiva_reference(tmp_path: Path):
    assert pa.build_law_urn("2024-07-24", "105") == "urn:nir:stato:legge:2024-07-24;105"
    assert pa.build_law_urn("24/07/2024", "105") == "urn:nir:stato:legge:2024-07-24;105"
    assert pa.build_law_urn("bad", "105") is None

    ref_dir = tmp_path / "normattiva-ref"
    ref_dir.mkdir()
    (ref_dir / "urn-index.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "documents": {"urn:nir:stato:legge:2024-07-24;105": {"path": "atti/l.md"}},
            }
        ),
        encoding="utf-8",
    )
    urns = pa.load_normattiva_urns(ref_dir)
    assert "urn:nir:stato:legge:2024-07-24;105" in urns


def test_parlamento_archive_resumable_verify_and_iter_records(tmp_path: Path):
    ref_dir = tmp_path / "normattiva-ref"
    ref_dir.mkdir()
    (ref_dir / "urn-index.json").write_text(
        json.dumps({"documents": {"urn:nir:stato:legge:2024-07-24;105": {"path": "atti/l.md"}}}),
        encoding="utf-8",
    )

    dest = tmp_path / "parlamento"
    client = FakeParlamentoClient()
    summary = pa.archive(
        dest,
        legislatures=(19,),
        sources=("camera-elidl", "senato-sparql", "senato-akn"),
        max_items=5,
        normattiva_reference=ref_dir,
        client=client,
    )
    assert not summary["errors"]
    assert summary["totals"]["bills"] == 2
    assert summary["totals"]["bills_with_normattiva_urn"] == 2
    assert summary["totals"]["votes"] == 2
    assert summary["totals"]["akn_documents"] == 1
    assert client.akn_downloads == 1
    assert (dest / "SOURCE_CONDITIONS.md").is_file()
    assert (dest / "archive-status.json").is_file()

    # Re-run: AKN file already exists and matches size, so should not re-download
    summary2 = pa.archive(
        dest,
        legislatures=(19,),
        sources=("senato-akn",),
        max_items=5,
        client=client,
    )
    assert summary2["acquired_this_run"]["akn_documents"] == 0
    assert client.akn_downloads == 1

    # Corrupt AKN file -> verify detects and requeues -> next archive re-downloads
    akn_path = dest / "akn/Leg19/Atto00055177/ddlpres/01360967-ft.akn.xml"
    akn_path.write_bytes(b"corrupted")
    verify_res = pa.verify_archive(dest)
    assert verify_res["damaged"] == 1
    pa.archive(dest, legislatures=(19,), sources=("senato-akn",), client=client)
    assert client.akn_downloads == 2
    assert akn_path.read_bytes() == SAMPLE_AKN_XML

    records = list(pa.iter_records(dest))
    assert len(records) == 3
    bill_records = [r for r in records if r["record_type"] == "bill"]
    assert all(r["normattiva_in_corpus"] for r in bill_records)
    akn_records = [r for r in records if r["record_type"] == "akn_document"]
    assert len(akn_records) == 1
    assert akn_records[0]["text_complete"] is True
    assert akn_records[0]["format"] == "akn-xml"


def test_cli_parlamento_parser():
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "parlamento",
            "/tmp/out-parl",
            "--legislatures",
            "18",
            "19",
            "--sources",
            "camera-elidl",
            "senato-sparql",
            "--max-items",
            "3",
            "--resume-from-id-fase",
            "55267",
            "--reset-cursor",
            "--verify",
        ]
    )
    assert args.command == "parlamento"
    assert args.legislatures == [18, 19]
    assert args.sources == ["camera-elidl", "senato-sparql"]
    assert args.max_items == 3
    assert args.resume_from_id_fase == "55267"
    assert args.reset_cursor is True
    assert args.verify is True


def test_list_senato_akn_files_uses_git_trees_over_1000(monkeypatch, tmp_path):
    import subprocess

    import pytest

    repo = tmp_path / "senato"
    subprocess.run(["git", "init", "-q", "-b", "master", str(repo)], check=True)
    directory = repo / "Leg19/Atto00055205/emendc"
    (directory / "nested").mkdir(parents=True)
    for i in range(1326):
        (directory / f"{i:08d}-em.akn.xml").touch()
    (directory / "nested/sub-em.akn.xml").touch()
    second = repo / "Leg19/Atto00055206/ddlpres"
    second.mkdir(parents=True)
    (second / "ddl.akn.xml").touch()
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.org",
         "commit", "-qm", "inventory"], cwd=repo, check=True,
    )
    monkeypatch.setattr(pa, "SENATO_AKN_REPO", str(repo))
    client = pa.ParlamentoClient(request_interval=0.0)
    files = client.list_senato_akn_files(19, "55205", doc_types=("emendc",))
    assert len(files) == 1327
    assert any(f["filename"] == "nested/sub-em.akn.xml" for f in files)
    monkeypatch.setattr(pa, "SENATO_AKN_REPO", str(tmp_path / "missing"))
    assert not client.list_senato_akn_files(19, "55206", doc_types=("emendc",))
    (item,) = client.list_senato_akn_files(19, "55206", doc_types=("ddlpres",))
    assert item["download_url"] == f"{pa.SENATO_AKN_RAW_BASE}/Leg19/Atto00055206/ddlpres/ddl.akn.xml"
    with pytest.raises(subprocess.CalledProcessError):
        pa.ParlamentoClient().list_senato_akn_files(19, "55205")


def test_parlamento_akn_cursor_resume_and_sparql_pagination(tmp_path: Path):
    import sqlite3

    dest = tmp_path / "parl-resume"
    dest.mkdir()
    # Create legacy sync_state without cursor column + 3 bills with id_fase 100, 200, 300.
    with pa._init_db(dest / "archive.sqlite") as db:
        for fid in ("100", "200", "300"):
            db.execute(
                """
                INSERT INTO bills (
                    bill_id, source, legislature, id_fase, normattiva_in_corpus, updated_at
                ) VALUES (?,?,?,?,0,'2026-12-29T00:00:00Z')
                """,
                (f"senato:19:{fid}", "senato-sparql", 19, fid),
            )
        db.commit()
    with sqlite3.connect(dest / "archive.sqlite") as db:
        db.execute("DROP TABLE sync_state")
        db.execute(
            """
            CREATE TABLE sync_state (
                source TEXT NOT NULL,
                legislature INTEGER NOT NULL,
                status TEXT NOT NULL,
                checked_at TEXT NOT NULL,
                items_count INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                PRIMARY KEY (source, legislature)
            )
            """
        )
        db.commit()

    class _MultiFaseClient(pa.ParlamentoClient):
        def __init__(self) -> None:
            super().__init__(request_interval=0.0)
            self.listed_fases: list[str] = []

        def list_senato_akn_files(self, legislature: int, id_fase: str, *, doc_types=pa.DEFAULT_AKN_DOC_TYPES):
            self.listed_fases.append(id_fase)
            return [
                {
                    "legislature": str(legislature),
                    "id_fase": id_fase,
                    "doc_type": "ddlpres",
                    "filename": f"{id_fase}.akn.xml",
                    "download_url": f"https://example.invalid/{id_fase}.akn.xml",
                }
            ]

        def download_bytes(self, url: str) -> bytes:
            return SAMPLE_AKN_XML

    client = _MultiFaseClient()
    # Explicit resume_from_id_fase skips 100 and stops after 200 (max_items=1).
    s1 = pa.archive(
        dest,
        legislatures=(19,),
        sources=("senato-akn",),
        resume_from_id_fase=200,
        max_items=1,
        client=client,
    )
    assert client.listed_fases == ["200"]
    st1 = next(r for r in s1["sync_state"] if r["source"] == "senato-akn")
    assert st1["status"] == "partial"
    assert json.loads(st1["cursor"])["resume_from_id_fase"] == "300"

    # Next run resumes automatically at 300 without repeating 100 or 200.
    client.listed_fases.clear()
    s2 = pa.archive(dest, legislatures=(19,), sources=("senato-akn",), client=client)
    assert client.listed_fases == ["300"]
    st2 = next(r for r in s2["sync_state"] if r["source"] == "senato-akn")
    assert st2["status"] == "complete"

    # reset_cursor=True scans from 100 again.
    client.listed_fases.clear()
    pa.archive(dest, legislatures=(19,), sources=("senato-akn",), reset_cursor=True, client=client)
    assert client.listed_fases == ["100", "200", "300"]

    # Explicit SPARQL pagination when limit=None.
    class _PagedSparqlClient(pa.ParlamentoClient):
        def __init__(self) -> None:
            super().__init__(request_interval=0.0)
            self.queries: list[str] = []

        def sparql_query(self, endpoint: str, query: str) -> list[dict[str, str]]:
            self.queries.append(query)
            if "osr:Ddl" in query:
                if "FILTER (?idFase > 2)" in query:
                    return [{"idFase": "3", "titolo": "C"}]
                return [
                    {"idFase": "1", "titolo": "A"},
                    {"idFase": "2", "titolo": "B"},
                ]
            if "osr:Votazione" in query:
                if 'FILTER (STR(?vot) > "v2")' in query:
                    return [{"vot": "v3"}]
                return [{"vot": "v1"}, {"vot": "v2"}]
            if "OFFSET 0" in query:
                if "eli-dl:Decision" in query:
                    return [{"dec": "d1", "proc": "p1"}, {"dec": "d2", "proc": "p2"}]
                return [{"proc": "p1", "procId": "C.1"}, {"proc": "p2", "procId": "C.2"}]
            if "OFFSET 2" in query:
                if "eli-dl:Decision" in query:
                    return [{"dec": "d3", "proc": "p3"}]
                return [{"proc": "p3", "procId": "C.3"}]
            return []

    sp = _PagedSparqlClient()
    assert len(sp.fetch_senato_ddls(19, limit=None, page_size=2)) == 3
    assert len(sp.fetch_senato_votes(19, limit=None, page_size=2)) == 3
    assert len(sp.fetch_camera_elidl_processes(19, limit=None, page_size=2)) == 3
    assert len(sp.fetch_camera_elidl_decisions(19, limit=None, page_size=2)) == 3
    assert len(sp.queries) == 8


def test_normattiva_identities_refresh_existing_bills(tmp_path: Path):
    import sqlite3

    dest = tmp_path / "parlamento"
    client = FakeParlamentoClient()
    pa.archive(dest, legislatures=(19,), sources=("camera-elidl",), client=client)
    urn = "urn:nir:stato:legge:2024-07-24;105"
    reference = tmp_path / "normattiva-identities.json"
    reference.write_text(json.dumps([["24G00105", "2024-07-24", urn]]))
    assert pa.load_normattiva_urns(reference) == {urn}
    for ref, expected in [(reference.parent, 1), (None, 1), (reference, 1)]:
        pa.archive(dest, sources=(), normattiva_reference=ref, client=client)
        with sqlite3.connect(dest / "archive.sqlite") as db:
            assert db.execute("SELECT normattiva_in_corpus FROM bills").fetchone() == (expected,)
    reference.write_text(json.dumps([["24G00106", "2024-07-24", urn.replace(";105", ";106")]]))
    pa.archive(dest, sources=(), normattiva_reference=reference, client=client)
    with sqlite3.connect(dest / "archive.sqlite") as db:
        assert db.execute("SELECT normattiva_in_corpus FROM bills").fetchone() == (0,)


def test_camera_empty_legislature_and_first_reading_date(tmp_path: Path):
    class ElidlClient(pa.ParlamentoClient):
        def sparql_query(self, endpoint, query):
            if "legislatura/18>" in query or "eli-dl:Decision" in query:
                return []
            assert "eli-dl:activity_start_date ?presentationDate" in query
            assert "FILTER (?readingOrder = 1)" in query
            return [{"proc": "example/1", "procId": "C.1", "presentationDate": "2023-10-19"}]

    summary = pa.archive(
        tmp_path, legislatures=(18, 19), sources=("camera-elidl",), client=ElidlClient(),
    )
    status = {row["legislature"]: row for row in summary["sync_state"]}
    assert status[18]["status"] == "partial"
    assert "no legislative processes" in status[18]["error"]
    assert status[19]["status"] == "complete"
    assert next(pa.iter_records(tmp_path))["presentation_date"] == "2023-10-19"

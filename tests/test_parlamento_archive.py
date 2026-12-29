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
            "--verify",
        ]
    )
    assert args.command == "parlamento"
    assert args.legislatures == [18, 19]
    assert args.sources == ["camera-elidl", "senato-sparql"]
    assert args.max_items == 3
    assert args.verify is True

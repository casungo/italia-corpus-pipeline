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
            "--verify",
        ]
    )
    assert args.command == "giurisprudenza"
    assert args.sources == ["corte-costituzionale", "openga", "hudoc"]
    assert args.corte_partitions == ["2001_oggi"]
    assert args.max_items == 3
    assert args.verify is True
